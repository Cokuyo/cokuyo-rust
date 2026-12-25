//! The live channel: what the program follows, and what it reads and writes.

mod alarms;
mod commands;
mod every;
mod feed;
mod latest;
mod manager;
mod publisher;
mod socket;
mod tree;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;

pub use alarms::{AlarmNews, FollowAlarms, FollowingAlarms};
pub use commands::{Command, CommandNews, Commands, TakingCommands};
pub use every::{Batch, Change, EveryNews, FollowEvery, FollowingEvery};
pub use latest::{Follow, Following, News};
pub(crate) use latest::{another_answer, each};
pub use tree::{FollowTree, FollowingTree, TreeNews};

use crate::auth::Auth;
use crate::error::Error;
use crate::wire;
use crate::wire::reply::Result as Answer;
use crate::wire::request::Body;
use crate::wire::server_message::Message as Received;
use manager::{Command as Wanted, Manager};
use publisher::Published;

#[cfg(test)]
pub(crate) use every::MAX_WAITING as EVERY_MAX_WAITING;

/// How long something is insisted on, when the program does not say.
pub(crate) const PATIENCE: Duration = Duration::from_secs(10);

/// The most variables or folders that a request may name.
pub(crate) const MAX_ITEMS: usize = 10_000;

/// How many bytes of paths go in a request. The server takes several times more.
const MAX_PATHS: usize = 1024 * 1024;

/// How the live connection of a client is.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Connection {
    /// There is none, because nothing needs it.
    Idle,
    /// It is being opened for the first time.
    Connecting,
    /// It works.
    Open,
    /// It is lost, for this reason. The SDK keeps trying while something needs
    /// it.
    Lost(Error),
}

/// The variables or folders that a request names, each with its position among
/// those of the program.
#[derive(Default)]
pub(crate) struct Names {
    pub(crate) ids: Vec<u64>,
    pub(crate) paths: Vec<String>,
    with_id: Vec<usize>,
    with_path: Vec<usize>,
    /// How many bytes the paths have.
    bytes: usize,
}

impl Names {
    /// The id goes first: what has moved is still the same, and another may have
    /// its path.
    pub(crate) fn add(&mut self, position: usize, id: Option<u64>, path: Option<&str>) {
        if let Some(id) = id {
            self.ids.push(id);
            self.with_id.push(position);
        } else if let Some(path) = path {
            self.bytes += path.len();
            self.paths.push(path.to_owned());
            self.with_path.push(position);
        }
    }

    pub(crate) fn is_full(&self) -> bool {
        self.ids.len() + self.paths.len() >= MAX_ITEMS || self.bytes >= MAX_PATHS
    }

    /// The positions in the order of the answer, which is first the ids and then
    /// the paths.
    pub(crate) fn take_positions(&mut self) -> Vec<usize> {
        let mut positions = std::mem::take(&mut self.with_id);
        positions.append(&mut self.with_path);
        positions
    }
}

/// Something that the program follows, seen from the connection.
trait Follows: Send {
    /// What to ask for, from the beginning, on a new connection.
    fn subscribe(&mut self, number: u32) -> Body;

    /// What to ask for next, when one request was not enough.
    fn more(&mut self, _number: u32) -> Option<Body> {
        None
    }

    /// The answer to one of those.
    fn answered(&mut self, answer: Answer) -> Result<(), Error>;

    /// Everything was asked for. It fails when the program has just asked for it
    /// and part of it cannot be followed.
    fn opened(&mut self) -> Result<(), Error>;

    /// Something that the server sent of it.
    fn receive(&mut self, message: Received);

    /// Whether the program has so much to take that the server should wait.
    fn is_full(&mut self) -> bool {
        false
    }

    /// The connection is lost.
    fn lost(&mut self) {}

    /// It is no longer followed.
    fn end(&mut self, why: Error);
}

/// The live channel of a client. Its connection opens the first time that
/// something needs it.
pub(crate) struct Live {
    auth: Arc<Auth>,
    /// Whether it is of an External driver, whose connection is open all the time.
    is_driver: bool,
    manager: Mutex<Option<mpsc::UnboundedSender<Wanted>>>,
    connection: watch::Sender<Connection>,
    last_id: AtomicU64,
}

impl Live {
    pub(crate) fn new(auth: Arc<Auth>, is_driver: bool) -> Self {
        let live = Self {
            auth,
            is_driver,
            manager: Mutex::new(None),
            connection: watch::Sender::new(Connection::Idle),
            last_id: AtomicU64::new(0),
        };
        if is_driver {
            live.manager();
        }
        live
    }

    pub(crate) fn connection(&self) -> Connection {
        self.connection.borrow().clone()
    }

    fn manager(&self) -> mpsc::UnboundedSender<Wanted> {
        let mut manager = self.manager.lock().unwrap_or_else(PoisonError::into_inner);
        match &*manager {
            Some(manager) if !manager.is_closed() => manager.clone(),
            // The runtime where it was may have ended.
            _ => {
                let (sender, commands) = mpsc::unbounded_channel();
                let (auth, connection) = (Arc::clone(&self.auth), self.connection.clone());
                let manager_of = Manager::new(auth, commands, connection, self.is_driver);
                tokio::spawn(manager_of.run());
                manager.insert(sender).clone()
            }
        }
    }

    /// Asks something once, and insists on it for a while if the connection is
    /// lost.
    pub(crate) async fn ask(
        &self,
        body: Body,
        is_write: bool,
        patience: Duration,
    ) -> Result<Answer, Error> {
        let (answer, answered) = oneshot::channel();
        // It fails when the runtime ends, and then so does the answer.
        let _ = self.manager().send(Wanted::Ask {
            body,
            is_write,
            until: after(patience),
            answer,
        });
        answered.await.unwrap_or(Err(Error::Closed))
    }

    /// Publishes what a driver has, and gives the variables that no longer exist
    /// once the rest is stored.
    pub(crate) async fn publish(
        &self,
        readings: Vec<wire::Reading>,
        is_late: bool,
        until: Instant,
    ) -> Result<Vec<u64>, Error> {
        let (answer, answered) = oneshot::channel();
        let _ = self.manager().send(Wanted::Publish(Published {
            readings,
            is_late,
            until,
            answer,
        }));
        answered.await.unwrap_or(Err(Error::Closed))
    }

    /// Follows something, until what it gives is dropped.
    async fn follow(&self, what: Box<dyn Follows>, patience: Duration) -> Result<Followed, Error> {
        let (answer, answered) = oneshot::channel();
        let followed = Followed {
            id: self.last_id.fetch_add(1, Ordering::Relaxed),
            manager: self.manager(),
        };
        let _ = followed.manager.send(Wanted::Follow {
            id: followed.id,
            what,
            until: after(patience),
            answer,
        });
        answered.await.unwrap_or(Err(Error::Closed))?;
        Ok(followed)
    }
}

/// The time after a wait, which the program may have made endless.
pub(crate) fn after(patience: Duration) -> Instant {
    const FAR: Duration = Duration::from_secs(365 * 24 * 60 * 60);
    Instant::now() + patience.min(FAR)
}

/// Following nothing would wait for ever.
fn some<T>(named: &[T]) -> Result<(), Error> {
    if named.is_empty() {
        return Err(Error::invalid("there is nothing to follow"));
    }
    Ok(())
}

/// Keeps something followed until it is dropped.
struct Followed {
    id: u64,
    manager: mpsc::UnboundedSender<Wanted>,
}

impl Followed {
    /// The program took enough of what the server was told to wait with.
    fn resume(&self) {
        let _ = self.manager.send(Wanted::Resume(self.id));
    }
}

impl Drop for Followed {
    fn drop(&mut self) {
        let _ = self.manager.send(Wanted::Unfollow(self.id));
    }
}
