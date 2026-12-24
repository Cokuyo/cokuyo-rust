//! Following the last value of some variables.

use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use futures_util::future::BoxFuture;

use super::feed::{Feed, Taker, feed};
use super::{Followed, Follows, Names, PATIENCE, some};
use crate::client::Client;
use crate::error::{Error, ServerError};
use crate::value::{Reading, Value, VariableRef};
use crate::wire::reply::Result as Answer;
use crate::wire::request::Body;
use crate::wire::server_message::Message as Received;
use crate::wire::subscribe_request::Mode;
use crate::wire::{self, ErrorCode};

/// What [`Client::follow`] is about to follow. It begins when it is awaited.
#[must_use = "it does nothing until it is awaited"]
pub struct Follow<'a> {
    client: &'a Client,
    variables: Vec<VariableRef>,
    interval: Option<Duration>,
    patience: Duration,
}

impl<'a> Follow<'a> {
    pub(crate) fn new(client: &'a Client, variables: Vec<VariableRef>) -> Self {
        Self {
            client,
            variables,
            interval: None,
            patience: PATIENCE,
        }
    }

    /// The shortest time between two values of a variable: 100 ms unless it is
    /// given.
    pub fn interval(mut self, interval: Duration) -> Self {
        self.interval = Some(interval);
        self
    }

    /// How long to insist on beginning, while there is no connection: 10 seconds
    /// unless it is given.
    pub fn give_up_after(mut self, patience: Duration) -> Self {
        self.patience = patience;
        self
    }
}

impl<'a> IntoFuture for Follow<'a> {
    type Output = Result<Following, Error>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            some(&self.variables)?;
            let entries = self.variables.into_iter().map(Entry::new);
            let (feed, taker) = feed(Latest {
                entries: entries.collect(),
                changed: VecDeque::new(),
            });
            let subscription = Subscription {
                feed,
                interval: self.interval,
                by_id: HashMap::new(),
                to_ask: VecDeque::new(),
                asked: Vec::new(),
                refused: Some(Vec::new()),
            };
            let live = self.client.live();
            let followed = live.follow(Box::new(subscription), self.patience).await?;
            Ok(Following {
                taker,
                _followed: followed,
            })
        })
    }
}

/// The last value of some variables, kept up to date until this is dropped.
///
/// It never falls behind: when a variable changes several times before the
/// program takes it, only the last value is given.
pub struct Following {
    taker: Taker<Latest>,
    _followed: Followed,
}

/// News of [`Following`].
#[derive(Debug, Clone, PartialEq)]
pub enum News {
    /// What a variable has now. The first news are what each one had at the
    /// beginning.
    #[non_exhaustive]
    Value {
        /// The variable, as the program named it.
        name: VariableRef,
        /// Its value.
        reading: Reading,
        /// Whether it is kept up to date. It is not while there is no connection:
        /// then each variable is given once more, with what was known. When the
        /// connection is back, each one is given with what it has then.
        is_current: bool,
    },
    /// A variable is no longer followed.
    #[non_exhaustive]
    Lost {
        /// The variable, as the program named it.
        name: VariableRef,
        /// Why, such as `NOT_FOUND` when it was removed. Another variable with
        /// the same path is a different one.
        error: ServerError,
    },
}

impl Following {
    /// Waits for the next news. Nothing is lost when it is no longer waited for.
    ///
    /// The connection may be lost and come back many times without any error
    /// here.
    ///
    /// # Errors
    ///
    /// When there will be no more news: the session ended, the server refused it,
    /// or every variable is lost.
    pub async fn next(&mut self) -> Result<News, Error> {
        self.taker.next(Latest::take).await?
    }
}

/// What the program has not taken yet.
struct Latest {
    entries: Vec<Entry>,
    /// The positions of those with news, in the order they changed.
    changed: VecDeque<usize>,
}

struct Entry {
    name: VariableRef,
    /// It is known after the first answer.
    id: Option<u64>,
    value: Option<Value>,
    is_current: bool,
    /// Why it is not followed.
    lost: Option<ServerError>,
    /// Whether it is among those that changed.
    is_changed: bool,
}

impl Entry {
    fn new(name: VariableRef) -> Self {
        Self {
            name,
            id: None,
            value: None,
            is_current: false,
            lost: None,
            is_changed: false,
        }
    }
}

impl Latest {
    fn take(&mut self) -> Option<Result<News, Error>> {
        let Some(position) = self.changed.pop_front() else {
            let is_over = self.entries.iter().all(|entry| entry.lost.is_some());
            return is_over.then_some(Err(Error::NothingLeft));
        };
        let entry = self.entries.get_mut(position)?;
        entry.is_changed = false;
        let name = entry.name.clone();
        Some(Ok(match &entry.lost {
            Some(error) => News::Lost {
                name,
                error: error.clone(),
            },
            None => News::Value {
                name,
                reading: Reading {
                    id: entry.id.unwrap_or_default(),
                    value: entry.value.clone(),
                },
                is_current: entry.is_current,
            },
        }))
    }

    fn change(&mut self, position: usize, change: impl FnOnce(&mut Entry)) {
        let Some(entry) = self.entries.get_mut(position) else {
            return;
        };
        if entry.lost.is_some() {
            return;
        }
        change(entry);
        if !entry.is_changed {
            entry.is_changed = true;
            self.changed.push_back(position);
        }
    }
}

/// The other side, which the connection uses.
struct Subscription {
    feed: Feed<Latest>,
    interval: Option<Duration>,
    /// The positions of each variable, which the program may name twice.
    by_id: HashMap<u64, Vec<usize>>,
    /// The positions of those to ask for on this connection.
    to_ask: VecDeque<usize>,
    /// The positions of those in the last request, in the order of its answer.
    asked: Vec<usize>,
    /// Those that cannot be followed, until it is open for the first time.
    refused: Option<Vec<(VariableRef, ServerError)>>,
}

impl Subscription {
    /// The variables of the next request.
    fn next_ones(&mut self) -> Names {
        let mut names = Names::default();
        let to_ask = &mut self.to_ask;
        self.feed.change(|latest| {
            while !names.is_full()
                && let Some(position) = to_ask.pop_front()
            {
                if let Some(entry) = latest.entries.get(position) {
                    names.add(position, entry.id.or(entry.name.id()), entry.name.path());
                }
            }
        });
        self.asked = names.take_positions();
        names
    }

    fn lose(&mut self, position: usize, error: ServerError) {
        let refused = &mut self.refused;
        self.feed.change(|latest| {
            if let Some(refused) = refused
                && let Some(entry) = latest.entries.get(position)
            {
                refused.push((entry.name.clone(), error.clone()));
            }
            latest.change(position, |entry| {
                entry.is_current = false;
                entry.lost = Some(error);
            });
        });
    }
}

impl Follows for Subscription {
    fn subscribe(&mut self, number: u32) -> Body {
        self.to_ask = self.feed.change(|latest| {
            let entries = latest.entries.iter().enumerate();
            let followed = entries.filter(|(_, entry)| entry.lost.is_none());
            followed.map(|(position, _)| position).collect()
        });
        let names = self.next_ones();
        let interval = self.interval.map(|interval| interval.as_millis());
        Body::Subscribe(wire::SubscribeRequest {
            subscription: number,
            ids: names.ids,
            paths: names.paths,
            mode: Some(Mode::Latest(wire::Latest {
                interval_ms: interval.map(|millis| u32::try_from(millis).unwrap_or(u32::MAX)),
            })),
        })
    }

    fn more(&mut self, number: u32) -> Option<Body> {
        if self.to_ask.is_empty() {
            return None;
        }
        let names = self.next_ones();
        Some(Body::AddVariables(wire::AddVariablesRequest {
            subscription: number,
            ids: names.ids,
            paths: names.paths,
        }))
    }

    fn answered(&mut self, answer: Answer) -> Result<(), Error> {
        let results = match answer {
            Answer::Subscribe(answer) => answer.variables,
            Answer::AddVariables(answer) => answer.variables,
            _ => return Err(another_answer()),
        };
        let asked = std::mem::take(&mut self.asked);
        for (position, result) in each(asked, results)? {
            match result {
                Ok(current) => {
                    let positions = self.by_id.entry(current.variable).or_default();
                    if !positions.contains(&position) {
                        positions.push(position);
                    }
                    self.feed.change(|latest| {
                        latest.change(position, |entry| {
                            entry.id = Some(current.variable);
                            entry.value = current.value.and_then(Value::read);
                            entry.is_current = true;
                        });
                    });
                }
                Err(error) => self.lose(position, error),
            }
        }
        Ok(())
    }

    fn opened(&mut self) -> Result<(), Error> {
        match self.refused.take() {
            Some(refused) if !refused.is_empty() => Err(Error::Variables(refused)),
            _ => Ok(()),
        }
    }

    fn receive(&mut self, message: Received) {
        let Received::Update(update) = message else {
            return;
        };
        let by_id = &self.by_id;
        self.feed.change(|latest| {
            for change in update.changes {
                let value = change.value.and_then(Value::read);
                for position in by_id.get(&change.variable).into_iter().flatten() {
                    latest.change(*position, |entry| entry.value.clone_from(&value));
                }
            }
        });
        for id in update.removed {
            for position in self.by_id.remove(&id).unwrap_or_default() {
                self.lose(position, removed());
            }
        }
    }

    fn lost(&mut self) {
        self.feed.change(|latest| {
            for position in 0..latest.entries.len() {
                let is_current = latest.entries.get(position);
                if is_current.is_some_and(|entry| entry.is_current) {
                    latest.change(position, |entry| entry.is_current = false);
                }
            }
        });
    }

    fn end(&mut self, why: Error) {
        self.lost();
        self.feed.end(why);
    }
}

pub(crate) fn another_answer() -> Error {
    Error::not_understood("it answers something else")
}

/// Why a variable or a folder that was removed is not followed.
pub(super) fn removed() -> ServerError {
    ServerError::new(ErrorCode::NotFound, "it was removed")
}

/// What the server says of one variable.
pub(crate) type OfOne = Result<wire::CurrentValue, ServerError>;

/// What was asked with what the server says of it, one by one.
pub(crate) fn each<T>(
    asked: Vec<T>,
    results: Vec<wire::VariableResult>,
) -> Result<Vec<(T, OfOne)>, Error> {
    use wire::variable_result::Result as Wire;
    if asked.len() != results.len() {
        return Err(Error::not_understood("some variables have no answer"));
    }
    let results = results.into_iter().map(|result| match result.result {
        Some(Wire::Current(current)) => Ok(Ok(current)),
        Some(Wire::Error(error)) => Ok(Err(error.into())),
        None => Err(Error::not_understood("a variable has no answer")),
    });
    let each = asked.into_iter().zip(results);
    each.map(|(one, result)| Ok((one, result?))).collect()
}
