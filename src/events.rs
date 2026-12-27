//! What happened in the plant: alarms, the state of the server and the audit trail.

use std::time::SystemTime;

use futures_util::future::BoxFuture;

use crate::client::Client;
use crate::error::Error;
use crate::history::{HistoryFile, HistoryFormat, Moment};
use crate::rest::Paged;
use crate::value::time;
use crate::wire;

pub use crate::wire::{
    AlarmPriority, ErrorCode, EventAuthorKind, EventCategory, EventChainProblemKind, EventJournal,
    EventPlace,
};

/// How many events a search gives when the program does not say.
const LIMIT: usize = 100;

/// How many events a page has at most.
const PAGE: usize = 1_000;

/// Something that happened.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Event {
    /// What it is about. `Unspecified` when this version does not know it.
    pub category: EventCategory,
    /// What happened, such as `alarm_active`, `write`, `variable_changed`,
    /// `integration_failed` or `login`. A server may have more than those that a
    /// version of the SDK knows.
    pub kind: String,
    /// When the server stored it.
    pub time: SystemTime,
    /// When it happened, if that is not the same.
    pub happened: Option<SystemTime>,
    /// Who did it.
    pub author: EventAuthor,
    /// The path that it is about, as it was then.
    pub path: Option<String>,
    /// The id of the variable.
    pub variable: Option<u64>,
    /// The id of the folder.
    pub folder: Option<u64>,
    /// The id of the alarm.
    pub alarm: Option<u64>,
    /// The priority of the alarm.
    pub priority: Option<AlarmPriority>,
    /// What people read of the alarm.
    pub message: Option<String>,
    /// What it is about, when it is not in the tree, such as an integration.
    pub object: Option<EventObject>,
    /// What there was before, as JSON: the value of a write, such as `21.5`, or the
    /// variable or the settings that were changed.
    pub before: Option<String>,
    /// What there is after it, in the same way.
    pub after: Option<String>,
    /// The rest, as a JSON object that depends on `kind`.
    pub details: Option<String>,
    /// Why it was refused, if it was.
    pub refused: Option<ErrorCode>,
    /// How many times the same was refused, when it is told only once.
    pub times: u32,
    /// Why the device did not take a write.
    pub failure: Option<String>,
    /// The seq of its batch, which says what came first.
    pub seq: u64,
    /// The journal that keeps it.
    pub journal: EventJournal,
    /// Its place in the chain of its journal, from 1.
    pub number: u64,
    /// Its hash there: SHA-256, in hexadecimal.
    pub hash: String,
}

/// Who did something, and from where.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct EventAuthor {
    /// Who it is. `Unspecified` when this version does not know it.
    pub kind: EventAuthorKind,
    /// The id of the account or of the integration.
    pub id: Option<u64>,
    /// The name of the account then, that of the integration now, or the user of the
    /// machine.
    pub name: Option<String>,
    /// From where.
    pub place: EventPlace,
    /// The network address.
    pub address: Option<String>,
    /// The id of the screen or of the plant gateway.
    pub place_id: Option<u64>,
    /// The name of the screen then.
    pub place_name: Option<String>,
}

/// Something that is not in the tree, such as an integration or a setting.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct EventObject {
    /// What it is, such as `integration`, `conversion_profile` or `setting`.
    pub kind: String,
    /// Its id. A setting has none.
    pub id: Option<u64>,
    /// Its name then, or the key of the setting, such as `history.raw_retention`.
    pub name: String,
}

pub(crate) fn some(text: String) -> Option<String> {
    Some(text).filter(|text| !text.is_empty())
}

impl EventAuthor {
    pub(crate) fn read(author: wire::EventAuthor) -> Self {
        Self {
            kind: author.kind(),
            place: author.place(),
            id: author.id,
            name: some(author.name),
            address: some(author.address),
            place_id: author.place_id,
            place_name: some(author.place_name),
        }
    }
}

impl Event {
    fn read(event: wire::Event) -> Self {
        Self {
            category: event.category(),
            priority: Some(event.priority())
                .filter(|priority| *priority != AlarmPriority::Unspecified),
            refused: event.refused.map(|_| event.refused()),
            journal: event.journal(),
            time: time(event.time_us),
            happened: event.happened_us.map(time),
            author: EventAuthor::read(event.author.unwrap_or_default()),
            kind: event.kind,
            path: some(event.path),
            variable: event.variable,
            folder: event.folder,
            alarm: event.alarm,
            message: some(event.message),
            object: event.object.map(|object| EventObject {
                kind: object.kind,
                id: object.id,
                name: object.name,
            }),
            before: some(event.before),
            after: some(event.after),
            details: some(event.details),
            times: event.times,
            failure: some(event.failure),
            seq: event.seq,
            number: event.number,
            hash: event.hash,
        }
    }
}

/// What [`Client::events`] is about to ask.
///
/// When it is awaited, it gives the newest events that match, 100 unless
/// [`limit`](Self::limit) says how many. [`pages`](Self::pages) gives all of them,
/// however many there are, and [`download`](Self::download) a file.
#[must_use = "it does nothing until it is awaited"]
pub struct Events<'a> {
    client: &'a Client,
    request: wire::ReadEventsRequest,
    limit: usize,
}

impl<'a> Events<'a> {
    pub(crate) fn new(client: &'a Client) -> Self {
        Self {
            client,
            request: wire::ReadEventsRequest::default(),
            limit: LIMIT,
        }
    }

    /// Only from this moment on.
    pub fn since(mut self, from: impl Into<Moment>) -> Self {
        self.request.from = from.into().into_text();
        self
    }

    /// Only before this moment.
    pub fn until(mut self, to: impl Into<Moment>) -> Self {
        self.request.to = to.into().into_text();
        self
    }

    /// The time zone of the moments that do not say theirs, such as
    /// `America/Bogota`. It is that of the plant unless it is given.
    pub fn time_zone(mut self, name: impl Into<String>) -> Self {
        self.request.time_zone = name.into();
        self
    }

    /// Only of these categories. Without it, all those that the account may read:
    /// `Action`, `Configuration` and `Access` are the audit trail and need the
    /// permission `Audit`.
    pub fn categories(mut self, categories: impl IntoIterator<Item = EventCategory>) -> Self {
        let categories = categories.into_iter().map(i32::from);
        self.request.categories = categories.collect();
        self
    }

    /// Only of these kinds, such as `write` or `login`.
    pub fn kinds<K: Into<String>>(mut self, kinds: impl IntoIterator<Item = K>) -> Self {
        self.request.kinds = kinds.into_iter().map(Into::into).collect();
        self
    }

    /// Only about a variable, or about a folder and everything in it.
    pub fn about(mut self, path: impl Into<String>) -> Self {
        self.request.path = path.into();
        self
    }

    /// Only alarms with this priority or a higher one.
    pub fn at_least(mut self, priority: AlarmPriority) -> Self {
        self.request.min_priority = priority.into();
        self
    }

    /// Only what the account with this id did.
    pub fn by_account(mut self, id: u64) -> Self {
        self.request.account = Some(id);
        self
    }

    /// Only what the integration with this id did.
    pub fn by_integration(mut self, id: u64) -> Self {
        self.request.integration = Some(id);
        self
    }

    /// The oldest first, instead of the newest.
    pub fn oldest_first(mut self) -> Self {
        self.request.order = wire::EventOrder::OldestFirst.into();
        self
    }

    /// How many events it gives at most when it is awaited.
    pub const fn limit(mut self, events: usize) -> Self {
        self.limit = events;
        self
    }

    /// Every event that matches, in pages.
    pub fn pages(self) -> EventPages {
        let request = wire::ReadEventsRequest {
            page_size: u32::try_from(PAGE).unwrap_or(0),
            ..self.request
        };
        EventPages {
            client: self.client.clone(),
            next: Some(request),
        }
    }

    /// Downloads every event that matches as one file of any size, the oldest first.
    /// It leaves an entry in the audit trail.
    ///
    /// What each column has is in the
    /// [definitions of the protocol](https://github.com/LiRAYS-Automation/lirays-proto).
    ///
    /// # Errors
    ///
    /// Why the server refused it, or why it could not be asked.
    pub async fn download(self, format: HistoryFormat) -> Result<HistoryFile, Error> {
        let request = wire::ExportEventsRequest {
            from: self.request.from,
            to: self.request.to,
            time_zone: self.request.time_zone,
            categories: self.request.categories,
            kinds: self.request.kinds,
            path: self.request.path,
            min_priority: self.request.min_priority,
            account: self.request.account,
            integration: self.request.integration,
            format: format.into(),
        };
        let body = self.client.auth().download(&request).await?;
        Ok(HistoryFile::new(body))
    }
}

impl<'a> IntoFuture for Events<'a> {
    type Output = Result<Vec<Event>, Error>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let limit = self.limit;
            let mut pages = self.pages();
            let mut found = Vec::new();
            while found.len() < limit {
                pages.ask_for(limit - found.len());
                let Some(page) = pages.next().await? else {
                    break;
                };
                found.extend(page);
            }
            Ok(found)
        })
    }
}

/// Every event of a search, page by page. It comes from [`Events::pages`].
#[must_use = "it does nothing until its pages are asked for"]
pub struct EventPages {
    client: Client,
    /// `None` after the last page.
    next: Option<wire::ReadEventsRequest>,
}

impl EventPages {
    fn ask_for(&mut self, events: usize) {
        if let Some(request) = &mut self.next {
            request.page_size = u32::try_from(events.min(PAGE)).unwrap_or(0);
        }
    }

    /// The next page, or `None` after the last one. A page may have few events, or
    /// none, and not be the last.
    ///
    /// # Errors
    ///
    /// Why the server refused it, or why it could not be asked. The same page may be
    /// asked again.
    pub async fn next(&mut self) -> Result<Option<Vec<Event>>, Error> {
        let Some(request) = &mut self.next else {
            return Ok(None);
        };
        let answer = self.client.auth().call(request).await?;
        match wire::ReadEventsRequest::next_of(&answer) {
            "" => self.next = None,
            cursor => {
                let cursor = cursor.to_owned();
                request.go_to(cursor);
            }
        }
        let events = answer.events.into_iter().map(Event::read);
        Ok(Some(events.collect()))
    }
}

/// What [`Client::verify_events`] is about to ask.
#[must_use = "it does nothing until it is awaited"]
pub struct VerifyEvents<'a> {
    client: &'a Client,
    request: wire::VerifyEventsRequest,
}

/// What was found in the chain of a journal.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Verified {
    /// From which entry it was checked, in the form of `last`. When it is not the one
    /// that [`VerifyEvents::since`] gave, that one is no longer kept.
    pub since: String,
    /// How many entries were checked.
    pub entries: u64,
    /// The last one that is good: its number, `_` and its hash. Whoever keeps it
    /// outside the server can give it to [`VerifyEvents::since`] another day.
    pub last: String,
    /// When the server stored it. `None` when no entry was checked.
    pub last_time: Option<SystemTime>,
    /// The first thing that is wrong, if there is any. Nothing after it was checked.
    pub problem: Option<ChainProblem>,
}

/// Something wrong in the chain of a journal.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ChainProblem {
    /// What it is.
    pub kind: EventChainProblemKind,
    /// The number of the first entry that has it.
    pub first: u64,
    /// The number of the last one.
    pub last: u64,
    /// An explanation in English, for people.
    pub message: String,
}

impl<'a> VerifyEvents<'a> {
    pub(crate) fn new(client: &'a Client, journal: EventJournal) -> Self {
        let request = wire::VerifyEventsRequest {
            journal: journal.into(),
            ..Default::default()
        };
        Self { client, request }
    }

    /// An entry that the chain must have, as [`Verified::last`] told it. It is checked
    /// from there. Without it, from the first entry that is kept.
    pub fn since(mut self, last: impl Into<String>) -> Self {
        self.request.after = last.into();
        self
    }
}

impl<'a> IntoFuture for VerifyEvents<'a> {
    type Output = Result<Verified, Error>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(mut self) -> Self::IntoFuture {
        Box::pin(async move {
            let mut whole: Option<Verified> = None;
            loop {
                let part = self.client.auth().call(&self.request).await?;
                let verified = whole.get_or_insert_with(|| Verified {
                    since: part.after,
                    entries: 0,
                    last: String::new(),
                    last_time: None,
                    problem: None,
                });
                verified.entries += part.entries;
                verified.last.clone_from(&part.last);
                verified.last_time = part.last_us.map(time).or(verified.last_time);
                verified.problem = part.problem.map(|problem| ChainProblem {
                    kind: problem.kind(),
                    first: problem.first,
                    last: problem.last,
                    message: problem.message,
                });
                if part.complete || verified.problem.is_some() {
                    return Ok(verified.clone());
                }
                self.request.after = part.last;
            }
        })
    }
}
