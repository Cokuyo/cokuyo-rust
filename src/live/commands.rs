//! What a driver takes to its device.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime};

use futures_util::future::BoxFuture;

use super::feed::{Feed, Taker, feed};
use super::latest::{another_answer, each, removed};
use super::{Followed, Follows, Live, MAX_ITEMS, Names, PATIENCE, after, some};
use crate::driver::Driver;
use crate::error::{Error, ServerError};
use crate::value::{Value, VariableRef, micros};
use crate::wire;
use crate::wire::reply::Result as Answer;
use crate::wire::request::Body;
use crate::wire::server_message::Message as Received;
use crate::wire::subscribe_request::Mode;

/// How many commands may wait for the program.
const MAX_WAITING: usize = 50_000;

/// What [`Driver::commands`] is about to take. It begins when it is awaited.
#[must_use = "it does nothing until it is awaited"]
pub struct Commands<'a> {
    driver: &'a Driver,
    variables: Vec<VariableRef>,
    patience: Duration,
}

impl<'a> Commands<'a> {
    pub(crate) fn new(driver: &'a Driver, variables: Vec<VariableRef>) -> Self {
        Self {
            driver,
            variables,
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

impl<'a> IntoFuture for Commands<'a> {
    type Output = Result<TakingCommands, Error>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            some(&self.variables)?;
            // Two subscriptions would give them out of order.
            if self.variables.len() > MAX_ITEMS {
                return Err(Error::invalid(format!(
                    "the commands of at most {MAX_ITEMS} variables can be taken at once"
                )));
            }
            let live = self.driver.live();
            let (feed, taker) = feed(Queue::default());
            let entries = self.variables.into_iter().map(|name| Entry {
                name,
                id: None,
                is_lost: false,
            });
            let subscription = Subscription {
                feed,
                live: Arc::downgrade(live),
                entries: entries.collect(),
                names: HashMap::new(),
                asked: Vec::new(),
                is_first: true,
                is_too_slow: false,
            };
            let followed = live.follow(Box::new(subscription), self.patience).await?;
            Ok(TakingCommands {
                taker,
                _followed: followed,
            })
        })
    }
}

/// The new values that the program takes to its device, whoever gave them, until
/// this is dropped.
///
/// They arrive in order, none is skipped, and none is given twice. What somebody
/// writes while the program is not connected is refused, and never arrives late.
pub struct TakingCommands {
    taker: Taker<Queue>,
    _followed: Followed,
}

/// News of [`TakingCommands`].
#[derive(Debug)]
pub enum CommandNews {
    /// A new value for the device.
    Command(Command),
    /// The program no longer takes a variable.
    #[non_exhaustive]
    Lost {
        /// The variable, as the program named it.
        name: VariableRef,
        /// Why, such as `NOT_FOUND` when it was removed.
        error: ServerError,
    },
}

/// A new value for the device. Answer it with [`Command::applied`] or
/// [`Command::failed`], so that whoever wrote it knows.
#[must_use = "whoever wrote it waits for an answer"]
pub struct Command {
    /// The variable, as the program named it.
    pub name: VariableRef,
    /// Its id.
    pub id: u64,
    /// The value.
    pub value: Value,
    live: Weak<Live>,
    write_id: Option<u64>,
    seq: u64,
}

impl fmt::Debug for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Command")
            .field("name", &self.name)
            .field("id", &self.id)
            .field("value", &self.value)
            .finish_non_exhaustive()
    }
}

impl Command {
    /// The device took it.
    ///
    /// # Errors
    ///
    /// When the server could not be told in 10 seconds.
    pub async fn applied(self) -> Result<(), Error> {
        self.answer(None).await
    }

    /// The device did not take it, for this reason, which whoever wrote it sees.
    ///
    /// # Errors
    ///
    /// When the server could not be told in 10 seconds.
    pub async fn failed(self, why: impl fmt::Display) -> Result<(), Error> {
        self.answer(Some(why.to_string())).await
    }

    async fn answer(self, failure: Option<String>) -> Result<(), Error> {
        let live = self.live.upgrade().ok_or(Error::Closed)?;
        let result = wire::WriteResult {
            write_id: self.write_id,
            seq: self.seq,
            source_time_us: micros(SystemTime::now()),
            applied: failure.is_none(),
            failure: failure.unwrap_or_default(),
        };
        let reading = wire::Reading {
            variable: self.id,
            reading: Some(wire::reading::Reading::WriteResult(result)),
        };
        // If the variable was removed, there is nobody to tell.
        live.publish(vec![reading], false, after(PATIENCE)).await?;
        Ok(())
    }
}

impl TakingCommands {
    /// Waits for the next command. Nothing is lost when it is no longer waited
    /// for.
    ///
    /// The connection may be lost and come back many times without any error
    /// here.
    ///
    /// # Errors
    ///
    /// When there will be no more: another program took the place of this one, the
    /// server refused it, every variable is lost, or 50,000 commands were waiting
    /// for the program.
    pub async fn next(&mut self) -> Result<CommandNews, Error> {
        self.taker
            .next(Queue::take)
            .await?
            .ok_or(Error::NothingLeft)
    }
}

#[derive(Default)]
struct Queue {
    news: VecDeque<CommandNews>,
    /// Whether no variable is left.
    is_over: bool,
}

impl Queue {
    /// The next news, or none when there will be no more.
    fn take(&mut self) -> Option<Option<CommandNews>> {
        match self.news.pop_front() {
            None => self.is_over.then_some(None),
            news => Some(news),
        }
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
    live: Weak<Live>,
    entries: Vec<Entry>,
    /// How the program named each variable.
    names: HashMap<u64, VariableRef>,
    /// The positions of those in the last request, in the order of its answer.
    asked: Vec<usize>,
    is_first: bool,
    is_too_slow: bool,
}

impl Subscription {
    fn lose(&mut self, position: usize, error: ServerError) {
        if let Some(entry) = self.entries.get_mut(position)
            && !entry.is_lost
        {
            entry.is_lost = true;
            let name = entry.name.clone();
            let lost = CommandNews::Lost { name, error };
            self.feed.change(|queue| queue.news.push_back(lost));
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
            mode: Some(Mode::Commands(wire::Commands {})),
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
        for (position, result) in results {
            match result {
                Ok(current) => {
                    if let Some(entry) = self.entries.get_mut(position) {
                        entry.id = Some(current.variable);
                        let name = entry.name.clone();
                        self.names.entry(current.variable).or_insert(name);
                    }
                }
                Err(error) => self.lose(position, error),
            }
        }
        self.is_first = false;
        Ok(())
    }

    fn opened(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn receive(&mut self, message: Received) {
        let Received::Update(update) = message else {
            return;
        };
        let seq = update.batch.unwrap_or_default().seq;
        let mut commands = Vec::with_capacity(update.changes.len());
        for change in update.changes {
            let id = change.variable;
            let name = self.names.get(&id).cloned();
            let Some(value) = change.value.and_then(Value::read) else {
                tracing::warn!(variable = id, "a command has a value of an unknown type");
                continue;
            };
            commands.push(CommandNews::Command(Command {
                name: name.unwrap_or(VariableRef::Id(id)),
                id,
                value,
                live: self.live.clone(),
                write_id: change.write_id,
                seq,
            }));
        }
        if !self.is_too_slow {
            self.is_too_slow = self.feed.change(|queue| {
                queue.news.extend(commands);
                queue.news.len() > MAX_WAITING
            });
            if self.is_too_slow {
                let why = "the program is too slow for the commands that arrive";
                self.feed.end(Error::invalid(why));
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

    fn end(&mut self, why: Error) {
        self.feed.end(why);
    }
}
