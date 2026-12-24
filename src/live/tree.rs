//! Following the folders and variables of some folders.

use std::collections::VecDeque;
use std::time::Duration;

use futures_util::future::BoxFuture;

use super::feed::{Feed, Taker, feed};
use super::latest::{another_answer, removed};
use super::{Followed, Follows, MAX_ITEMS, Names, PATIENCE, some};
use crate::client::Client;
use crate::error::{Error, ServerError};
use crate::value::FolderRef;
use crate::wire::reply::Result as Answer;
use crate::wire::request::Body;
use crate::wire::server_message::Message as Received;
use crate::wire::tree_change::Change;
use crate::wire::{self, TreeChange};

/// How many changes may wait for the program. With more, it is better to list
/// the folders again.
const MAX_WAITING: usize = 10_000;

/// What [`Client::follow_tree`] is about to follow. It begins when it is awaited.
#[must_use = "it does nothing until it is awaited"]
pub struct FollowTree<'a> {
    client: &'a Client,
    folders: Vec<FolderRef>,
    patience: Duration,
}

impl<'a> FollowTree<'a> {
    pub(crate) fn new(client: &'a Client, folders: Vec<FolderRef>) -> Self {
        Self {
            client,
            folders,
            patience: PATIENCE,
        }
    }

    /// How long to insist on beginning, while there is no connection: 10 seconds
    /// unless it is given.
    pub fn give_up_after(mut self, patience: Duration) -> Self {
        self.patience = patience;
        self
    }
}

impl<'a> IntoFuture for FollowTree<'a> {
    type Output = Result<FollowingTree, Error>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            some(&self.folders)?;
            if self.folders.len() > MAX_ITEMS {
                return Err(Error::invalid(format!(
                    "at most {MAX_ITEMS} folders can be followed at once"
                )));
            }
            let (feed, taker) = feed(VecDeque::new());
            let entries = self.folders.into_iter().map(|name| Entry {
                name,
                id: None,
                is_lost: false,
            });
            let subscription = Subscription {
                feed,
                entries: entries.collect(),
                asked: Vec::new(),
                is_first: true,
            };
            let live = self.client.live();
            let followed = live.follow(Box::new(subscription), self.patience).await?;
            Ok(FollowingTree {
                taker,
                _followed: followed,
            })
        })
    }
}

/// What changes directly in some folders, until this is dropped.
///
/// List the folders after getting it, so that nothing is missed. What arrives may
/// repeat what the list had.
pub struct FollowingTree {
    taker: Taker<VecDeque<TreeNews>>,
    _followed: Followed,
}

/// News of [`FollowingTree`].
#[derive(Debug, Clone, PartialEq)]
pub enum TreeNews {
    /// Something changed.
    Change(TreeChange),
    /// Some changes may be missing, as after losing the connection: list the
    /// folders again.
    ListAgain,
    /// A folder is no longer followed.
    #[non_exhaustive]
    Lost {
        /// The folder, as the program named it.
        name: FolderRef,
        /// Why, such as `NOT_FOUND` when it was removed.
        error: ServerError,
    },
}

impl FollowingTree {
    /// Waits for the next news. Nothing is lost when it is no longer waited for.
    ///
    /// # Errors
    ///
    /// When there will be no more news: the session ended, the server refused it,
    /// or every folder is lost.
    pub async fn next(&mut self) -> Result<TreeNews, Error> {
        self.taker.next(VecDeque::pop_front).await
    }
}

struct Entry {
    name: FolderRef,
    /// The root has none.
    id: Option<u64>,
    is_lost: bool,
}

/// The other side, which the connection uses.
struct Subscription {
    feed: Feed<VecDeque<TreeNews>>,
    entries: Vec<Entry>,
    /// The positions of those in the last request, in the order of its answer.
    asked: Vec<usize>,
    is_first: bool,
}

impl Subscription {
    fn lose(&mut self, position: usize, error: ServerError) {
        if let Some(entry) = self.entries.get_mut(position)
            && !entry.is_lost
        {
            entry.is_lost = true;
            let name = entry.name.clone();
            self.feed
                .change(|news| news.push_back(TreeNews::Lost { name, error }));
        }
        if self.entries.iter().all(|entry| entry.is_lost) {
            self.feed.end(Error::NothingLeft);
        }
    }

    fn list_again(&self) {
        self.feed.change(|news| {
            news.retain(|news| matches!(news, TreeNews::Lost { .. }));
            news.push_back(TreeNews::ListAgain);
        });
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
        Body::SubscribeTree(wire::SubscribeTreeRequest {
            subscription: number,
            ids: names.ids,
            paths: names.paths,
        })
    }

    fn answered(&mut self, answer: Answer) -> Result<(), Error> {
        let Answer::SubscribeTree(answer) = answer else {
            return Err(another_answer());
        };
        let asked = std::mem::take(&mut self.asked);
        if asked.len() != answer.folders.len() {
            return Err(Error::not_understood("some folders have no answer"));
        }
        let mut refused = Vec::new();
        for (position, result) in asked.into_iter().zip(answer.folders) {
            match result.error {
                Some(error) if self.is_first => {
                    if let Some(entry) = self.entries.get(position) {
                        refused.push((entry.name.clone(), error.into()));
                    }
                }
                Some(error) => self.lose(position, error.into()),
                None => {
                    if let Some(entry) = self.entries.get_mut(position) {
                        entry.id = result.id;
                    }
                }
            }
        }
        if !refused.is_empty() {
            return Err(Error::Folders(refused));
        }
        if !self.is_first {
            self.list_again();
        }
        self.is_first = false;
        Ok(())
    }

    fn opened(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn receive(&mut self, message: Received) {
        let Received::TreeUpdate(update) = message else {
            if let Received::Gap(_) = message {
                self.list_again();
            }
            return;
        };
        for change in update.changes {
            let gone = match change.change {
                Some(Change::FolderRemoved(id)) => Some(id),
                _ => None,
            };
            let waiting = self.feed.change(|news| {
                news.push_back(TreeNews::Change(change));
                news.len()
            });
            if waiting > MAX_WAITING {
                self.list_again();
            }
            if let Some(gone) = gone {
                for position in 0..self.entries.len() {
                    let entry = self.entries.get(position);
                    if entry.is_some_and(|entry| entry.id == Some(gone)) {
                        self.lose(position, removed());
                    }
                }
            }
        }
    }

    fn end(&mut self, why: Error) {
        self.feed.end(why);
    }
}
