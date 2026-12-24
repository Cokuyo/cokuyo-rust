//! Following every change of some variables.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, SystemTime};

use futures_util::future::BoxFuture;

use super::feed::{Feed, Taker, feed};
use super::latest::{another_answer, each, removed};
use super::{Followed, Follows, MAX_ITEMS, Names, PATIENCE, some};
use crate::client::Client;
use crate::error::{Error, ServerError};
use crate::value::{Reading, Value, VariableRef, time};
use crate::wire;
use crate::wire::reply::Result as Answer;
use crate::wire::request::Body;
use crate::wire::server_message::Message as Received;
use crate::wire::subscribe_request::Mode;

/// How many changes may wait for the program. With more, the server is told to
/// stop, and goes on once the program has taken half of them.
#[cfg(not(test))]
const MAX_WAITING: usize = 50_000;
#[cfg(test)]
pub(crate) const MAX_WAITING: usize = 100;

/// What [`Client::follow_every`] is about to follow. It begins when it is
/// awaited.
#[must_use = "it does nothing until it is awaited"]
pub struct FollowEvery<'a> {
    client: &'a Client,
    variables: Vec<VariableRef>,
    after: Option<u64>,
    patience: Duration,
}

impl<'a> FollowEvery<'a> {
    pub(crate) fn new(client: &'a Client, variables: Vec<VariableRef>) -> Self {
        Self {
            client,
            variables,
            after: None,
            patience: PATIENCE,
        }
    }

    /// Begins with the changes after this batch, instead of those from now on. It
    /// is what [`FollowingEvery::last_seq`] gave before the program was stopped.
    pub fn after(mut self, seq: u64) -> Self {
        self.after = Some(seq);
        self
    }

    /// How long to insist on beginning, while there is no connection: 10 seconds
    /// unless it is given.
    pub fn give_up_after(mut self, patience: Duration) -> Self {
        self.patience = patience;
        self
    }
}

impl<'a> IntoFuture for FollowEvery<'a> {
    type Output = Result<FollowingEvery, Error>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            some(&self.variables)?;
            // Two subscriptions would give the batches out of order.
            if self.variables.len() > MAX_ITEMS {
                return Err(Error::invalid(format!(
                    "every change of at most {MAX_ITEMS} variables can be followed at once"
                )));
            }
            let (feed, taker) = feed(Queue::default());
            let entries = self.variables.into_iter().map(|name| Entry {
                name,
                id: None,
                is_lost: false,
            });
            let subscription = Subscription {
                feed,
                entries: entries.collect(),
                names: HashMap::new(),
                asked: Vec::new(),
                after: self.after,
                batch: Vec::new(),
                is_first: true,
            };
            let live = self.client.live();
            let followed = live.follow(Box::new(subscription), self.patience).await?;
            Ok(FollowingEvery {
                taker,
                followed,
                last_seq: self.after.unwrap_or_default(),
            })
        })
    }
}

/// Every change of some variables, in order and already stored, until this is
/// dropped.
///
/// After losing the connection, it goes on where it was. A program that is slow
/// for a while misses nothing either: the server keeps the changes.
pub struct FollowingEvery {
    taker: Taker<Queue>,
    followed: Followed,
    last_seq: u64,
}

/// News of [`FollowingEvery`].
#[derive(Debug, Clone, PartialEq)]
pub enum EveryNews {
    /// What each variable had at the beginning, in the order the program named
    /// them. It is the first news, unless the program gave where to begin.
    Start(Vec<(VariableRef, Reading)>),
    /// Changes that happened together.
    Batch(Batch),
    /// The server may no longer keep some changes, because the program was away
    /// for too long or is too slow. It goes on after them. What is missing is in
    /// the history.
    #[non_exhaustive]
    Gap {
        /// The last batch that may be missing.
        through_seq: u64,
    },
    /// A variable is no longer followed.
    #[non_exhaustive]
    Lost {
        /// The variable, as the program named it.
        name: VariableRef,
        /// Why, such as `NOT_FOUND` when it was removed.
        error: ServerError,
    },
}

/// The changes of one batch.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Batch {
    /// Its number. It only grows, but may skip some.
    pub seq: u64,
    /// When the server closed it.
    pub server_time: SystemTime,
    /// The changes, in the order they happened.
    pub changes: Vec<Change>,
}

/// A change of a variable.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Change {
    /// The variable, as the program named it.
    pub name: VariableRef,
    /// Its id.
    pub id: u64,
    /// The value. `None` when it is of a type that this version does not know.
    pub value: Option<Value>,
    /// The number of the write, when a person or a program wrote it. It is that
    /// of [`Stored::write_id`](crate::Stored::write_id).
    pub write_id: Option<u64>,
    /// Whether it is an old value that arrives late, such as after an outage of a
    /// plant gateway. What the variable has now does not change.
    pub is_late: bool,
}

impl FollowingEvery {
    /// Waits for the next news. Nothing is lost when it is no longer waited for.
    ///
    /// The connection may be lost and come back many times without any error
    /// here.
    ///
    /// # Errors
    ///
    /// When there will be no more news: the session ended, the server refused it,
    /// or every variable is lost. It is `OUT_OF_RANGE` when the server never had
    /// the batch to go on after, as when an older copy of it was restored.
    pub async fn next(&mut self) -> Result<EveryNews, Error> {
        let ((news, seq), is_enough) = self.taker.next(Queue::take).await?;
        if is_enough {
            self.followed.resume();
        }
        self.last_seq = self.last_seq.max(seq);
        news.ok_or(Error::NothingLeft)
    }

    /// The last batch that [`FollowingEvery::next`] has given. A program that
    /// wants to go on after a restart keeps it with its own data, once it has
    /// done its work with that batch, and gives it to [`FollowEvery::after`].
    pub fn last_seq(&self) -> u64 {
        self.last_seq
    }
}

/// What the program has not taken yet, each with the batch that it has in full
/// after it.
#[derive(Default)]
struct Queue {
    news: VecDeque<(EveryNews, u64)>,
    /// How many changes there are in them.
    changes: usize,
    /// Whether the server was told to wait.
    is_paused: bool,
    /// Whether no variable is left.
    is_over: bool,
}

impl Queue {
    /// The next news, or none when there will be no more, and whether the server
    /// may go on.
    fn take(&mut self) -> Option<((Option<EveryNews>, u64), bool)> {
        let Some((news, seq)) = self.news.pop_front() else {
            return self.is_over.then_some(((None, 0), false));
        };
        if let EveryNews::Batch(batch) = &news {
            self.changes = self.changes.saturating_sub(batch.changes.len());
        }
        let is_enough = self.is_paused && self.changes <= MAX_WAITING / 2;
        if is_enough {
            self.is_paused = false;
        }
        Some(((Some(news), seq), is_enough))
    }
}

struct Entry {
    name: VariableRef,
    id: Option<u64>,
    is_lost: bool,
}

/// The other side, which the connection uses.
struct Subscription {
    feed: Feed<Queue>,
    entries: Vec<Entry>,
    /// How the program named each variable.
    names: HashMap<u64, VariableRef>,
    /// The positions of those in the last request, in the order of its answer.
    asked: Vec<usize>,
    /// The last batch that is here in full.
    after: Option<u64>,
    /// The changes of the batch that is arriving.
    batch: Vec<Change>,
    is_first: bool,
}

impl Subscription {
    fn add(&self, news: EveryNews) {
        let seq = self.after.unwrap_or_default();
        self.feed.change(|queue| {
            if let EveryNews::Batch(batch) = &news {
                queue.changes += batch.changes.len();
            }
            queue.news.push_back((news, seq));
        });
    }

    fn lose(&mut self, position: usize, error: ServerError) {
        if let Some(entry) = self.entries.get_mut(position)
            && !entry.is_lost
        {
            entry.is_lost = true;
            let name = entry.name.clone();
            self.add(EveryNews::Lost { name, error });
        }
        if self.entries.iter().all(|entry| entry.is_lost) {
            self.feed.change(|queue| queue.is_over = true);
        }
    }
}

impl Follows for Subscription {
    fn subscribe(&mut self, number: u32) -> Body {
        let mut names = Names::default();
        for (position, entry) in self.entries.iter().enumerate() {
            if !entry.is_lost {
                names.add(position, entry.id.or(entry.name.id()), entry.name.path());
            }
        }
        self.asked = names.take_positions();
        Body::Subscribe(wire::SubscribeRequest {
            subscription: number,
            ids: names.ids,
            paths: names.paths,
            mode: Some(Mode::Every(wire::Every {
                after_seq: self.after,
            })),
        })
    }

    fn answered(&mut self, answer: Answer) -> Result<(), Error> {
        let Answer::Subscribe(answer) = answer else {
            return Err(another_answer());
        };
        let asked = std::mem::take(&mut self.asked);
        let results = each(asked, answer.variables)?;
        if self.is_first {
            let mut refused = Vec::new();
            for (position, result) in &results {
                if let (Some(entry), Err(error)) = (self.entries.get(*position), result) {
                    refused.push((entry.name.clone(), error.clone()));
                }
            }
            if !refused.is_empty() {
                return Err(Error::Variables(refused));
            }
        }
        let is_from_now = self.after.is_none();
        self.after = self.after.max(Some(answer.after_seq));
        let mut start = Vec::new();
        for (position, result) in results {
            match result {
                Ok(current) => {
                    if let Some(entry) = self.entries.get_mut(position) {
                        entry.id = Some(current.variable);
                        let name = entry.name.clone();
                        self.names.entry(current.variable).or_insert(name.clone());
                        start.push((position, name, Reading::from(current)));
                    }
                }
                Err(error) => self.lose(position, error),
            }
        }
        if self.is_first && is_from_now {
            start.sort_by_key(|(position, ..)| *position);
            let start = start.into_iter().map(|(_, name, reading)| (name, reading));
            self.add(EveryNews::Start(start.collect()));
        }
        self.is_first = false;
        Ok(())
    }

    fn opened(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn receive(&mut self, message: Received) {
        match message {
            Received::Update(update) => {
                for change in update.changes {
                    let name = self.names.get(&change.variable).cloned();
                    self.batch.push(Change {
                        name: name.unwrap_or(VariableRef::Id(change.variable)),
                        id: change.variable,
                        value: change.value.and_then(Value::read),
                        write_id: change.write_id,
                        is_late: change.backfill,
                    });
                }
                let batch = update.batch.unwrap_or_default();
                if !batch.more {
                    self.after = self.after.max(Some(batch.seq));
                    let changes = std::mem::take(&mut self.batch);
                    if !changes.is_empty() {
                        self.add(EveryNews::Batch(Batch {
                            seq: batch.seq,
                            server_time: time(batch.server_time_us),
                            changes,
                        }));
                    }
                }
                for id in update.removed {
                    for position in 0..self.entries.len() {
                        let entry = self.entries.get(position);
                        if entry.is_some_and(|entry| entry.id == Some(id)) {
                            self.lose(position, removed());
                        }
                    }
                }
            }
            Received::Gap(gap) => {
                self.batch.clear();
                self.after = self.after.max(Some(gap.through_seq));
                self.add(EveryNews::Gap {
                    through_seq: gap.through_seq,
                });
            }
            _ => {}
        }
    }

    fn is_full(&mut self) -> bool {
        let is_full = self.feed.change(|queue| {
            queue.is_paused |= queue.changes > MAX_WAITING;
            queue.is_paused
        });
        if is_full {
            self.batch.clear();
        }
        is_full
    }

    fn lost(&mut self) {
        // It arrives again from its beginning.
        self.batch.clear();
    }

    fn end(&mut self, why: Error) {
        self.feed.end(why);
    }
}
