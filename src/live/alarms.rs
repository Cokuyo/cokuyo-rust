//! Following the alarms of a folder.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use futures_util::future::BoxFuture;

use super::feed::{Feed, Taker, feed};
use super::latest::another_answer;
use super::{Followed, Follows, PATIENCE};
use crate::alarms::ActiveAlarm;
use crate::client::Client;
use crate::error::Error;
use crate::events::AlarmPriority;
use crate::value::FolderRef;
use crate::wire;
use crate::wire::reply::Result as Answer;
use crate::wire::request::Body;
use crate::wire::server_message::Message as Received;

/// What [`Client::follow_alarms`] is about to follow. It begins when it is awaited.
#[must_use = "it does nothing until it is awaited"]
pub struct FollowAlarms<'a> {
    client: &'a Client,
    request: wire::SubscribeAlarmsRequest,
    patience: Duration,
}

impl<'a> FollowAlarms<'a> {
    pub(crate) fn new(client: &'a Client, folder: &FolderRef) -> Self {
        use wire::folder_ref::Folder;

        let folder = match folder {
            FolderRef::Id(id) => Folder::Id(*id),
            FolderRef::Path(path) => Folder::Path(path.to_string()),
        };
        let folder = wire::FolderRef {
            folder: Some(folder),
        };
        Self {
            client,
            request: wire::SubscribeAlarmsRequest {
                folder: Some(folder),
                ..Default::default()
            },
            patience: PATIENCE,
        }
    }

    /// Only alarms with this priority or a higher one.
    pub fn at_least(mut self, priority: AlarmPriority) -> Self {
        self.request.min_priority = priority.into();
        self
    }

    /// Also those that are shelved or out of service.
    pub fn with_hidden(mut self) -> Self {
        self.request.include_hidden = true;
        self
    }

    /// How long to insist on beginning, while there is no connection: 10 seconds
    /// unless it is given.
    pub fn give_up_after(mut self, patience: Duration) -> Self {
        self.patience = patience;
        self
    }
}

impl<'a> IntoFuture for FollowAlarms<'a> {
    type Output = Result<FollowingAlarms, Error>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let (feed, taker) = feed(Pending::default());
            let subscription = Subscription {
                feed,
                request: self.request,
                known: HashSet::new(),
                arriving: Vec::new(),
                gone: Vec::new(),
                is_first: true,
            };
            let live = self.client.live();
            let followed = live.follow(Box::new(subscription), self.patience).await?;
            Ok(FollowingAlarms {
                taker,
                alarms: HashMap::new(),
                is_current: false,
                _followed: followed,
            })
        })
    }
}

/// The alarms of a folder that are not normal, kept up to date until this is
/// dropped.
///
/// It never falls behind: when an alarm changes several times before the program
/// takes it, only how it is at the end is given.
pub struct FollowingAlarms {
    taker: Taker<Pending>,
    alarms: HashMap<u64, ActiveAlarm>,
    is_current: bool,
    _followed: Followed,
}

/// News of [`FollowingAlarms`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct AlarmNews {
    /// How each alarm that changed is now, the most urgent first. The first news
    /// have the whole list, also when it is empty.
    pub changed: Vec<ActiveAlarm>,
    /// Those that left the list, as they were: they are normal now, or somebody
    /// shelved them or took them out of service, or they are no longer in the folder.
    pub gone: Vec<ActiveAlarm>,
    /// Whether the list is kept up to date. It is not while there is no connection,
    /// which is told once. When the connection is back, the news have what changed
    /// meanwhile.
    pub is_current: bool,
}

impl FollowingAlarms {
    /// Waits for the next news. Nothing is lost when it is no longer waited for.
    ///
    /// The connection may be lost and come back many times without any error
    /// here.
    ///
    /// # Errors
    ///
    /// When there will be no more news: the session ended, the server refused it, or
    /// the folder was removed.
    pub async fn next(&mut self) -> Result<AlarmNews, Error> {
        loop {
            let taken = self.taker.next(Pending::take).await?;
            let was_current = std::mem::replace(&mut self.is_current, taken.is_current);
            let mut news = AlarmNews {
                changed: Vec::new(),
                gone: Vec::new(),
                is_current: taken.is_current,
            };
            for (id, now) in taken.alarms {
                match now {
                    Some(now) => {
                        if self.alarms.get(&id) != Some(&now) {
                            self.alarms.insert(id, now.clone());
                            news.changed.push(now);
                        }
                    }
                    None => news.gone.extend(self.alarms.remove(&id)),
                }
            }
            let is_same = news.changed.is_empty() && news.gone.is_empty();
            if is_same && was_current == taken.is_current {
                continue;
            }
            news.changed.sort_by_cached_key(ActiveAlarm::order);
            news.gone.sort_by_cached_key(ActiveAlarm::order);
            return Ok(news);
        }
    }

    /// The whole list, as the last [`next`](Self::next) left it: first the alarms
    /// that nobody has acknowledged, then the most urgent ones, and then the newest.
    pub fn list(&self) -> Vec<&ActiveAlarm> {
        let mut list: Vec<_> = self.alarms.values().collect();
        list.sort_by_cached_key(|alarm| alarm.order());
        list
    }

    /// Whether the list was up to date at the last [`next`](Self::next).
    pub const fn is_current(&self) -> bool {
        self.is_current
    }
}

/// What the program has not taken yet.
#[derive(Default)]
struct Pending {
    /// How each alarm that changed is now. `None` when it left the list.
    alarms: HashMap<u64, Option<ActiveAlarm>>,
    is_current: bool,
    has_news: bool,
}

impl Pending {
    fn take(&mut self) -> Option<Self> {
        if !std::mem::take(&mut self.has_news) {
            return None;
        }
        Some(Self {
            alarms: std::mem::take(&mut self.alarms),
            is_current: self.is_current,
            has_news: true,
        })
    }
}

/// The other side, which the connection uses.
struct Subscription {
    feed: Feed<Pending>,
    request: wire::SubscribeAlarmsRequest,
    /// The ids of those on the list.
    known: HashSet<u64>,
    /// The parts of an update that is not whole yet.
    arriving: Vec<ActiveAlarm>,
    gone: Vec<u64>,
    /// Whether what arrives is the whole list, as on a new connection.
    is_first: bool,
}

impl Subscription {
    /// Gives the program an update that is whole.
    fn give(&mut self) {
        let changed = std::mem::take(&mut self.arriving);
        let mut gone = std::mem::take(&mut self.gone);
        if std::mem::take(&mut self.is_first) {
            let there: HashSet<u64> = changed.iter().map(|alarm| alarm.id).collect();
            gone = self.known.difference(&there).copied().collect();
        }
        for id in &gone {
            self.known.remove(id);
        }
        self.known.extend(changed.iter().map(|alarm| alarm.id));
        self.feed.change(|pending| {
            pending.alarms.extend(gone.into_iter().map(|id| (id, None)));
            let changed = changed.into_iter().map(|alarm| (alarm.id, Some(alarm)));
            pending.alarms.extend(changed);
            pending.is_current = true;
            pending.has_news = true;
        });
    }
}

impl Follows for Subscription {
    fn subscribe(&mut self, number: u32) -> Body {
        self.is_first = true;
        self.arriving.clear();
        self.gone.clear();
        self.request.subscription = number;
        Body::SubscribeAlarms(self.request.clone())
    }

    fn answered(&mut self, answer: Answer) -> Result<(), Error> {
        match answer {
            Answer::SubscribeAlarms(_) => Ok(()),
            _ => Err(another_answer()),
        }
    }

    fn opened(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn receive(&mut self, message: Received) {
        let Received::AlarmUpdate(update) = message else {
            return;
        };
        let changed = update.changed.into_iter().map(ActiveAlarm::read);
        self.arriving.extend(changed);
        self.gone.extend(update.removed);
        if update.more {
            return;
        }
        if update.folder_removed {
            self.gone = self.known.iter().copied().collect();
        }
        self.give();
        if update.folder_removed {
            self.feed.end(Error::NothingLeft);
        }
    }

    fn lost(&mut self) {
        self.feed.change(|pending| {
            // Before the first list there is nothing to tell.
            pending.has_news |= pending.is_current;
            pending.is_current = false;
        });
    }

    fn end(&mut self, why: Error) {
        self.feed.end(why);
    }
}
