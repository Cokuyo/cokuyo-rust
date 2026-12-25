//! What the program of an External driver publishes, numbered one by one so that
//! nothing is stored twice.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, SystemTime};

use tokio::sync::oneshot;
use tokio::time::Instant;

use super::MAX_ITEMS;
use crate::error::{Error, Target};
use crate::value::micros;
use crate::wire::reading::Reading as Said;
use crate::wire::{self, ErrorCode};

/// How many may wait for an answer at the same time, so that there is room for
/// the requests too.
const MAX_SENT: usize = 40;

/// How long to wait before sending again what the server could not store.
const AGAIN: Duration = Duration::from_secs(1);

/// What some variables have now, or what became of a command.
pub(super) struct Published {
    pub(super) readings: Vec<wire::Reading>,
    pub(super) is_late: bool,
    pub(super) until: Instant,
    pub(super) answer: Answer,
}

/// Where the answer goes: the variables that no longer exist, once the rest is
/// stored.
type Answer = oneshot::Sender<Result<Vec<u64>, Error>>;

/// Who waits for the answer.
enum Waiting {
    /// The program, until this time.
    Program(Instant, Answer),
    /// Nobody any more: the program gave up.
    Nobody,
    /// Nobody, because the SDK sends it by itself.
    Sdk,
}

struct Item {
    readings: Vec<wire::Reading>,
    is_late: bool,
    waiting: Waiting,
    /// The number it was sent with, while nobody knows whether it is stored.
    number: Option<u64>,
    /// Why the server did not store it the last time.
    refused: Option<Error>,
}

impl Item {
    /// Whether nobody needs it any more.
    fn is_given_up(&self) -> bool {
        match &self.waiting {
            Waiting::Program(_, answer) => answer.is_closed(),
            Waiting::Nobody => true,
            Waiting::Sdk => false,
        }
    }

    fn until(&self) -> Option<Instant> {
        match self.waiting {
            Waiting::Program(until, _) => Some(until),
            Waiting::Nobody | Waiting::Sdk => None,
        }
    }

    fn is_of_the_sdk(&self) -> bool {
        matches!(self.waiting, Waiting::Sdk)
    }

    fn finish(self, answer: Result<Vec<u64>, Error>) {
        if let Waiting::Program(_, waiting) = self.waiting {
            // Whoever asked may be gone.
            let _ = waiting.send(answer);
        }
    }

    /// It will not be sent again, and this is why.
    fn give_up(self, why: Error) {
        let why = match self.number {
            Some(_) => Error::WriteUnknown,
            None => self.refused.clone().unwrap_or(why),
        };
        self.finish(Err(why));
    }
}

#[derive(Default)]
pub(super) struct Publisher {
    /// Those to send, in order.
    to_send: VecDeque<Item>,
    /// Those that wait for their answer on this connection, in order.
    sent: VecDeque<Item>,
    /// How many answers are still to come of those that have to be sent again.
    /// Until then a number could be of two of them.
    void: usize,
    /// The number of the next one.
    next: u64,
    /// When to go on, after the server could not store one.
    pause: Option<Instant>,
    /// The quality that this program gave to each variable. When it is away, the
    /// server marks them as bad.
    given: HashMap<u64, (i32, i32)>,
}

impl Publisher {
    pub(super) fn add(&mut self, published: Published) {
        self.to_send.push_back(Item {
            readings: published.readings,
            is_late: published.is_late,
            waiting: Waiting::Program(published.until, published.answer),
            number: None,
            refused: None,
        });
    }

    /// How many answers are to come.
    pub(super) fn in_flight(&self) -> usize {
        self.sent.len() + self.void
    }

    /// A connection opened, whose server stored them until `last`.
    pub(super) fn opened(&mut self, last: u64) {
        self.next = last + 1;
        for mut item in std::mem::take(&mut self.to_send) {
            if item.number.is_some_and(|number| number <= last) {
                self.stored(item, Vec::new());
            } else {
                item.number = None;
                self.to_send.push_back(item);
            }
        }
        self.restore();
    }

    /// Gives back the quality of what this program gave, before anything else.
    fn restore(&mut self) {
        let now = micros(SystemTime::now());
        let readings = self.given.iter().map(|(variable, (quality, reason))| {
            let quality = wire::QualityChange {
                source_time_us: now,
                quality: *quality,
                reason: *reason,
            };
            wire::Reading {
                variable: *variable,
                reading: Some(Said::Quality(quality)),
            }
        });
        let readings: Vec<_> = readings.collect();
        for readings in readings.chunks(MAX_ITEMS) {
            self.to_send.push_front(Item {
                readings: readings.to_vec(),
                is_late: false,
                waiting: Waiting::Sdk,
                number: None,
                refused: None,
            });
        }
    }

    /// The connection is lost: nobody knows which ones are stored until the next
    /// one says it.
    pub(super) fn lost(&mut self) {
        self.sent.append(&mut self.to_send);
        // The one that opens has its own of the SDK.
        self.sent
            .retain(|item| !item.is_of_the_sdk() && (item.number.is_some() || !item.is_given_up()));
        std::mem::swap(&mut self.sent, &mut self.to_send);
        self.void = 0;
        self.pause = None;
    }

    /// Sends what fits, with `send`.
    pub(super) fn send(
        &mut self,
        room: usize,
        mut send: impl FnMut(wire::Publish) -> Result<(), Error>,
    ) {
        if self.void > 0 || self.pause.is_some_and(|until| Instant::now() < until) {
            return;
        }
        self.pause = None;
        let room = room.min(MAX_SENT.saturating_sub(self.sent.len()));
        for _ in 0..room {
            let Some(mut item) = self.to_send.pop_front() else {
                return;
            };
            if item.is_given_up() {
                continue;
            }
            let publish = wire::Publish {
                number: self.next,
                backfill: item.is_late,
                integrations: vec![wire::IntegrationReadings {
                    integration: 0,
                    readings: item.readings.clone(),
                    memory: None,
                }],
                lost: None,
            };
            match send(publish) {
                Ok(()) => {
                    item.number = Some(self.next);
                    self.next += 1;
                    self.sent.push_back(item);
                }
                Err(error) => item.finish(Err(error)),
            }
        }
    }

    /// The answer to one of them.
    pub(super) fn answered(&mut self, number: u64, answer: Result<Vec<u64>, Error>) {
        let position = self
            .sent
            .iter()
            .position(|item| item.number == Some(number));
        let Some(position) = position else {
            self.void = self.void.saturating_sub(1);
            return;
        };
        let error = match answer {
            Ok(unknown) => {
                if let Some(item) = self.sent.remove(position) {
                    self.stored(item, unknown);
                }
                return;
            }
            Err(error) => error,
        };
        let mut again = self.sent.split_off(position);
        self.void += again.len().saturating_sub(1);
        self.next = number;
        for item in &mut again {
            item.number = None;
        }
        match &error {
            Error::Server(refused) if refused.is_retryable => {
                self.pause = Some(Instant::now() + refused.retry_after.unwrap_or(AGAIN));
                tracing::debug!(%error, "the server could not store what was published");
                for item in &mut again {
                    item.refused = Some(error.clone());
                }
            }
            _ => {
                if let Some(first) = again.pop_front()
                    && let Some(first) = self.refused(first, error)
                {
                    again.push_front(first);
                }
            }
        }
        again.append(&mut self.to_send);
        self.to_send = again;
    }

    fn stored(&mut self, item: Item, unknown: Vec<u64>) {
        if !item.is_late {
            for reading in &item.readings {
                let quality = match &reading.reading {
                    Some(Said::Value(value)) => (value.quality, value.reason),
                    Some(Said::Quality(now)) => (now.quality, now.reason),
                    _ => continue,
                };
                self.given.insert(reading.variable, quality);
            }
        }
        for variable in &unknown {
            self.given.remove(variable);
        }
        item.finish(Ok(unknown));
    }

    /// What to send instead of one that the server does not take.
    fn refused(&mut self, mut item: Item, error: Error) -> Option<Item> {
        let of = match &error {
            Error::Server(refused) => match refused.target {
                Some(Target::Variable(variable)) => Some(variable),
                _ => None,
            },
            _ => None,
        };
        let is_not_its_own = error.code() == Some(ErrorCode::PermissionDenied);
        if let Some(variable) = of.filter(|_| is_not_its_own) {
            self.given.remove(&variable);
        }
        if !item.is_of_the_sdk() {
            item.finish(Err(error));
            return None;
        }
        // Without the variable that it may no longer write, the others go on.
        let before = item.readings.len();
        item.readings.retain(|reading| Some(reading.variable) != of);
        if item.readings.is_empty() {
            return None;
        }
        if item.readings.len() < before {
            return Some(item);
        }
        tracing::warn!(%error, "some variables stay as they were without this program");
        None
    }

    /// When something has to be sent, or has waited too long.
    pub(super) fn next_time(&self) -> Option<Instant> {
        let waiting = self.sent.iter().chain(&self.to_send);
        let waiting = waiting.filter_map(Item::until);
        let pause = self.pause.filter(|until| *until > Instant::now());
        waiting.chain(pause).min()
    }

    /// Gives up on what has waited too long, because of `why`.
    pub(super) fn expire(&mut self, why: &Error) {
        let now = Instant::now();
        let is_late = |item: &Item| item.until().is_some_and(|until| until <= now);
        // The answer of those that were sent is still to come.
        for item in self.sent.iter_mut().filter(|item| is_late(item)) {
            let waiting = std::mem::replace(&mut item.waiting, Waiting::Nobody);
            if let Waiting::Program(_, waiting) = waiting {
                let _ = waiting.send(Err(Error::WriteUnknown));
            }
        }
        let items = std::mem::take(&mut self.to_send).into_iter();
        let (late, on_time): (Vec<_>, _) = items.partition(is_late);
        self.to_send = on_time.into();
        for item in late {
            item.give_up(why.clone());
        }
    }

    /// Nothing more will be sent.
    pub(super) fn stop(&mut self, why: &Error) {
        self.lost();
        for item in std::mem::take(&mut self.to_send) {
            item.give_up(why.clone());
        }
    }
}
