//! The alarms that need attention, and what is done with them.

use std::cmp::Reverse;
use std::time::{Duration, SystemTime};

use futures_util::future::BoxFuture;

use crate::client::Client;
use crate::error::{Error, ServerError};
use crate::events::{AlarmPriority, EventAuthor, some};
use crate::live::{MAX_ITEMS, PATIENCE, another_answer};
use crate::value::{Value, time};
use crate::wire::act_on_alarms_request::Action;
use crate::wire::reply::Result as Answer;
use crate::wire::request::Body;
use crate::wire::{self, SeenAlarm};

/// An alarm that is not normal: it is active, or it returned to normal and nobody
/// has acknowledged it, or it is shelved or out of service.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ActiveAlarm {
    /// Its id, which never changes.
    pub id: u64,
    /// The id of its variable.
    pub variable: u64,
    /// The path of its variable.
    pub path: String,
    /// How soon somebody must act. `Unspecified` when this version does not know it.
    pub priority: AlarmPriority,
    /// What operators read.
    pub message: String,
    /// What the operator should do.
    pub response: Option<String>,
    /// The last time that it became active. `None` when it is here only because it
    /// is shelved or out of service.
    pub activation: Option<AlarmActivation>,
    /// Why it is hidden for a while.
    pub shelved: Option<AlarmShelving>,
    /// Why it is turned off.
    pub out_of_service: Option<AlarmOutOfService>,
}

/// One time that an alarm became active.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct AlarmActivation {
    /// Its number. It says which one somebody saw when they acknowledge it.
    pub seq: u64,
    /// The value that caused it, with its time.
    pub value: Option<Value>,
    /// Whether it is over.
    pub is_over: bool,
    /// The value it returned to normal with.
    pub returned: Option<Value>,
    /// Who has seen it. `None` when nobody has.
    pub acknowledged: Option<AlarmAcknowledgement>,
}

/// Who acknowledged an activation.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct AlarmAcknowledgement {
    /// Who.
    pub by: EventAuthor,
    /// What they wrote.
    pub comment: Option<String>,
}

/// An alarm that somebody hid for a while.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct AlarmShelving {
    /// Who.
    pub by: EventAuthor,
    /// When it comes back by itself.
    pub until: SystemTime,
    /// Why.
    pub reason: String,
}

/// An alarm that somebody turned off.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct AlarmOutOfService {
    /// Who.
    pub by: EventAuthor,
    /// Why.
    pub reason: String,
}

impl ActiveAlarm {
    pub(crate) fn read(alarm: wire::ActiveAlarm) -> Self {
        Self {
            priority: alarm.priority(),
            id: alarm.alarm,
            variable: alarm.variable,
            path: alarm.path,
            message: alarm.message,
            response: some(alarm.response),
            activation: alarm.activation.map(|activation| AlarmActivation {
                seq: activation.seq,
                value: activation.value.and_then(Value::read),
                is_over: activation.returned.is_some(),
                returned: activation.returned.and_then(Value::read),
                acknowledged: activation.acknowledged.map(|one| AlarmAcknowledgement {
                    by: EventAuthor::read(one.by.unwrap_or_default()),
                    comment: some(one.comment),
                }),
            }),
            shelved: alarm.shelved.map(|shelved| AlarmShelving {
                by: EventAuthor::read(shelved.by.unwrap_or_default()),
                until: time(shelved.until_us),
                reason: shelved.reason,
            }),
            out_of_service: alarm.out_of_service.map(|out| AlarmOutOfService {
                by: EventAuthor::read(out.by.unwrap_or_default()),
                reason: out.reason,
            }),
        }
    }

    /// Whether it is active now.
    pub fn is_active(&self) -> bool {
        let activation = self.activation.as_ref();
        activation.is_some_and(|activation| !activation.is_over)
    }

    /// Whether it waits for somebody to acknowledge it.
    pub fn is_unacknowledged(&self) -> bool {
        let activation = self.activation.as_ref();
        activation.is_some_and(|activation| activation.acknowledged.is_none())
    }

    /// Whether somebody shelved it or took it out of service.
    pub fn is_hidden(&self) -> bool {
        self.shelved.is_some() || self.out_of_service.is_some()
    }

    /// The order in which operators need them: first those that nobody has
    /// acknowledged, then the most urgent ones, and then the newest.
    pub(crate) fn order(&self) -> impl Ord + use<> {
        let seq = self.activation.as_ref().map(|activation| activation.seq);
        (
            !self.is_unacknowledged(),
            Reverse(i32::from(self.priority)),
            Reverse(seq),
            self.id,
        )
    }
}

/// An alarm as somebody saw it, to acknowledge it.
impl From<&ActiveAlarm> for SeenAlarm {
    fn from(alarm: &ActiveAlarm) -> Self {
        let activation = alarm.activation.as_ref();
        Self {
            alarm: alarm.id,
            seq: activation.map_or(0, |activation| activation.seq),
        }
    }
}

/// What came of something asked of an alarm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Acted {
    /// It is done.
    Now,
    /// It was so already, such as an alarm that somebody else acknowledged.
    Before,
}

/// What a method of [`Client`], such as [`Client::acknowledge`], is about to do to
/// some alarms. It is done when it is awaited.
///
/// If the connection is lost before the answer, it is asked again for a while:
/// doing it twice changes nothing.
#[must_use = "it does nothing until it is awaited"]
pub struct ActOnAlarms<'a> {
    client: &'a Client,
    action: Action,
    alarms: usize,
    patience: Duration,
}

/// What [`Client::acknowledge`] is about to do. It is done when it is awaited, as
/// [`ActOnAlarms`].
#[must_use = "it does nothing until it is awaited"]
pub struct Acknowledge<'a> {
    client: &'a Client,
    alarms: Vec<SeenAlarm>,
    comment: Option<String>,
    patience: Duration,
}

impl<'a> ActOnAlarms<'a> {
    pub(crate) fn new(client: &'a Client, alarms: Vec<u64>, make: fn(Vec<u64>) -> Action) -> Self {
        Self::with(client, alarms.len(), make(alarms))
    }

    pub(crate) fn with(client: &'a Client, alarms: usize, action: Action) -> Self {
        Self {
            client,
            action,
            alarms,
            patience: PATIENCE,
        }
    }

    /// How long to insist until the server answers: 10 seconds unless it is given.
    pub fn give_up_after(mut self, patience: Duration) -> Self {
        self.patience = patience;
        self
    }
}

impl<'a> Acknowledge<'a> {
    pub(crate) fn new(client: &'a Client, alarms: Vec<SeenAlarm>) -> Self {
        Self {
            client,
            alarms,
            comment: None,
            patience: PATIENCE,
        }
    }

    /// What to add, for the others to read.
    pub fn comment(mut self, comment: impl Into<String>) -> Self {
        self.comment = Some(comment.into());
        self
    }

    /// How long to insist until the server answers: 10 seconds unless it is given.
    pub fn give_up_after(mut self, patience: Duration) -> Self {
        self.patience = patience;
        self
    }
}

impl<'a> IntoFuture for Acknowledge<'a> {
    /// One for each alarm, in the order the program named them.
    type Output = Result<Vec<Result<Acted, ServerError>>, Error>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        let count = self.alarms.len();
        let action = Action::Acknowledge(wire::AcknowledgeAlarms {
            alarms: self.alarms,
            comment: self.comment,
        });
        ActOnAlarms::with(self.client, count, action)
            .give_up_after(self.patience)
            .into_future()
    }
}

impl<'a> IntoFuture for ActOnAlarms<'a> {
    /// One for each alarm, in the order the program named them.
    type Output = Result<Vec<Result<Acted, ServerError>>, Error>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            if self.alarms == 0 {
                return Ok(Vec::new());
            }
            if self.alarms > MAX_ITEMS {
                return Err(Error::invalid(format!(
                    "something can be asked of {MAX_ITEMS} alarms at once at most"
                )));
            }
            let body = Body::ActOnAlarms(wire::ActOnAlarmsRequest {
                action: Some(self.action),
            });
            let answer = self.client.live().ask(body, true, self.patience).await?;
            let Answer::ActOnAlarms(answer) = answer else {
                return Err(another_answer());
            };
            if answer.results.len() != self.alarms {
                return Err(Error::not_understood("some alarms have no answer"));
            }
            let result = |result: wire::AlarmActionResult| match result.error {
                Some(error) => Err(error.into()),
                None if result.already_done => Ok(Acted::Before),
                None => Ok(Acted::Now),
            };
            Ok(answer.results.into_iter().map(result).collect())
        })
    }
}
