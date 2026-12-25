//! Keeps one connection for everything that the program asks and follows, and
//! opens another when it is lost.

use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, sleep, sleep_until};

use super::publisher::{Published, Publisher};
use super::socket::{Failure, Socket, Then};
use super::{Connection, Follows};
use crate::auth::{Auth, Token};
use crate::error::{Error, ServerError};
use crate::wire::client_message::Message as Sent;
use crate::wire::reply::Result as Answer;
use crate::wire::request::Body;
use crate::wire::server_message::Message as Received;
use crate::wire::{self, ErrorCode};

/// How many requests wait for an answer at the same time. The server does not
/// read more than 64.
const MAX_REQUESTS: usize = 60;

/// The longest wait before connecting again.
const MAX_WAIT: Duration = Duration::from_secs(30);

/// How long a connection lasts to be a good one, after which the waits start
/// from the shortest again.
const STEADY: Duration = Duration::from_secs(30);

/// How long to wait before asking again for a subscription or a token that the
/// server could not give.
const AGAIN: Duration = Duration::from_secs(5);

/// What the program wants.
pub(super) enum Command {
    Ask {
        body: Body,
        is_write: bool,
        until: Instant,
        answer: oneshot::Sender<Result<Answer, Error>>,
    },
    Follow {
        id: u64,
        what: Box<dyn Follows>,
        until: Instant,
        answer: oneshot::Sender<Result<(), Error>>,
    },
    Unfollow(u64),
    Resume(u64),
    /// Only for a driver.
    Publish(Published),
}

/// Something asked once.
struct Ask {
    body: Body,
    is_write: bool,
    until: Instant,
    answer: oneshot::Sender<Result<Answer, Error>>,
    /// Whether it was sent on this connection.
    is_sent: bool,
    /// On how many it was sent. After the first, the server may have done it.
    times_sent: u32,
}

impl Ask {
    fn finish(self, answer: Result<Answer, Error>) {
        let is_fault = |error: &Error| {
            let code = error.code();
            !matches!(error, Error::Server(_))
                || matches!(code, Some(ErrorCode::Unavailable | ErrorCode::Internal))
        };
        let answer = match answer {
            // The server looks first at whether it did it before, but in a fault
            // it says nothing of the first time.
            Err(error) if self.is_write && self.times_sent > 1 && is_fault(&error) => {
                Err(Error::WriteUnknown)
            }
            answer => answer,
        };
        // Whoever asked may be gone.
        let _ = self.answer.send(answer);
    }

    /// It will not be sent again, and this is why.
    fn give_up(self, why: Error) {
        let why = if self.is_write && self.times_sent > 0 {
            Error::WriteUnknown
        } else {
            why
        };
        let _ = self.answer.send(Err(why));
    }
}

/// Something followed.
struct Followed {
    what: Box<dyn Follows>,
    place: Place,
    /// Whoever waits for it to be open for the first time, and until when.
    opening: Option<(Instant, oneshot::Sender<Result<(), Error>>)>,
}

/// Where a subscription is on this connection.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Place {
    /// It has to be asked for, after this time.
    Wanted(Instant),
    /// It was asked for, with this number.
    Asked(u32),
    /// It is open, with this number.
    Open(u32),
    /// The program has too much to take, so it is closed for now.
    Paused,
}

impl Followed {
    fn end(mut self, why: Error) {
        if let Some((_, answer)) = self.opening.take() {
            let _ = answer.send(Err(why.clone()));
        }
        self.what.end(why);
    }
}

/// What an answer is for.
enum Waiting {
    Ask,
    /// Something followed, by its id, and the number of its subscription.
    Follow(u64, u32),
    Token,
    Unsubscribe,
}

type Renewing = Pin<Box<dyn Future<Output = Result<Token, Error>> + Send>>;

/// What there is while a connection lasts.
struct Line {
    socket: Socket,
    waiting: HashMap<u64, Waiting>,
    /// What each subscription is of, by its number.
    subscriptions: HashMap<u32, u64>,
    last_number: u32,
    /// Gives the next token, when it is time.
    renewing: Renewing,
    /// How many of what was published have no answer yet.
    published: usize,
}

impl Line {
    fn new(socket: Socket, auth: &Arc<Auth>) -> Self {
        Self {
            renewing: renew(auth, socket.token.renew_at),
            socket,
            waiting: HashMap::new(),
            subscriptions: HashMap::new(),
            last_number: 0,
            published: 0,
        }
    }

    fn room(&self) -> usize {
        MAX_REQUESTS.saturating_sub(self.waiting.len() + self.published)
    }

    fn has_room(&self) -> bool {
        self.room() > 0
    }

    fn ask(&mut self, id: u64, body: Body, waiting: Waiting) -> Result<(), Error> {
        let request = wire::Request {
            request_id: id,
            trace: None,
            body: Some(body),
        };
        self.socket.send_if_fits(Sent::Request(request))?;
        self.waiting.insert(id, waiting);
        Ok(())
    }
}

/// The next token, once it is time to ask for it.
fn renew(auth: &Arc<Auth>, at: Instant) -> Renewing {
    let auth = Arc::clone(auth);
    Box::pin(async move {
        sleep_until(at).await;
        auth.token(None).await
    })
}

/// The program no longer has the client.
struct Gone;

pub(super) struct Manager {
    auth: Arc<Auth>,
    commands: mpsc::UnboundedReceiver<Command>,
    connection: watch::Sender<Connection>,
    /// In the order they were asked, which is also that of their numbers.
    asks: BTreeMap<u64, Ask>,
    followed: BTreeMap<u64, Followed>,
    /// What a driver publishes. A client of an account has none.
    publisher: Option<Publisher>,
    last_request: u64,
    /// Why there is no connection.
    failed: Option<Error>,
}

impl Manager {
    pub(super) fn new(
        auth: Arc<Auth>,
        commands: mpsc::UnboundedReceiver<Command>,
        connection: watch::Sender<Connection>,
        is_driver: bool,
    ) -> Self {
        Self {
            auth,
            commands,
            connection,
            asks: BTreeMap::new(),
            followed: BTreeMap::new(),
            publisher: is_driver.then(Publisher::default),
            last_request: 0,
            failed: None,
        }
    }

    /// Works until the program drops the client and all that it follows.
    pub(super) async fn run(mut self) {
        let Err(Gone) = self.work().await;
        self.connection.send_replace(Connection::Idle);
    }

    async fn work(&mut self) -> Result<Infallible, Gone> {
        let mut attempts = 0;
        let mut refused = None;
        loop {
            // A driver is connected also when it says nothing.
            while self.publisher.is_none() && self.asks.is_empty() && self.followed.is_empty() {
                attempts = 0;
                self.failed = None;
                self.connection.send_replace(Connection::Idle);
                let command = self.commands.recv().await.ok_or(Gone)?;
                self.take(command, None);
            }
            if self.failed.is_none() {
                self.connection.send_replace(Connection::Connecting);
            }
            let auth = Arc::clone(&self.auth);
            let token = refused.take();
            let opened = self
                .meanwhile(async move { Socket::open(&auth, token).await })
                .await?;
            let failure = match opened {
                Err(failure) => failure,
                Ok(socket) => {
                    let since = Instant::now();
                    self.failed = None;
                    self.connection.send_replace(Connection::Open);
                    if let Some(publisher) = &mut self.publisher {
                        publisher.opened(socket.last_publish);
                    }
                    let mut line = Line::new(socket, &self.auth);
                    let failure = match self.serve(&mut line).await {
                        End::Gone => return Err(Gone),
                        End::Failed(failure) => failure,
                    };
                    if failure.then == Then::WithAnotherToken {
                        refused = Some(line.socket.token.clone());
                    }
                    if since.elapsed() >= STEADY {
                        attempts = 0;
                    }
                    failure
                }
            };
            self.lost(&failure.error);
            let wait = match failure.then {
                Then::Stop => {
                    tracing::warn!(error = %failure.error, "the server cannot be used");
                    self.stop(&failure.error);
                    if self.publisher.is_some() {
                        return self.refuse_all(&failure.error).await;
                    }
                    continue;
                }
                Then::AtOnce | Then::WithAnotherToken if attempts == 0 => Duration::ZERO,
                Then::Later(at_least) => wait(attempts).max(at_least),
                _ => wait(attempts),
            };
            attempts += 1;
            tracing::warn!(error = %failure.error, ?wait, "there is no connection with the server");
            self.meanwhile(sleep(wait)).await?;
        }
    }

    /// The program of a driver has nothing more to do here: if it was replaced, it
    /// would take the place of the other one.
    async fn refuse_all(&mut self, why: &Error) -> Result<Infallible, Gone> {
        loop {
            let command = self.commands.recv().await.ok_or(Gone)?;
            self.take(command, None);
            self.stop(why);
        }
    }

    /// Does something without a connection, while it takes what the program asks
    /// and gives up on what waits for too long.
    async fn meanwhile<T>(&mut self, action: impl Future<Output = T>) -> Result<T, Gone> {
        let mut action = pin!(action);
        loop {
            let next = self.next_time();
            tokio::select! {
                done = &mut action => return Ok(done),
                command = self.commands.recv() => self.take(command.ok_or(Gone)?, None),
                () = sleep_until_some(next) => self.expire(),
            }
        }
    }

    /// Uses a connection until it fails.
    async fn serve(&mut self, line: &mut Line) -> End {
        loop {
            self.send_what_waits(line);
            let next = self.next_time();
            let done = tokio::select! {
                message = line.socket.next() => match message {
                    Ok(message) => self.receive(line, message),
                    Err(failure) => Err(failure),
                },
                command = self.commands.recv() => match command {
                    None => return End::Gone,
                    Some(command) => {
                        self.take(command, Some(line));
                        Ok(())
                    }
                },
                token = &mut line.renewing => {
                    self.use_token(line, token);
                    Ok(())
                }
                () = sleep_until_some(next) => {
                    self.expire();
                    Ok(())
                }
            };
            if let Err(failure) = done {
                return End::Failed(failure);
            }
        }
    }

    fn take(&mut self, command: Command, line: Option<&mut Line>) {
        match command {
            Command::Ask {
                body,
                is_write,
                until,
                answer,
            } => {
                let ask = Ask {
                    body,
                    is_write,
                    until,
                    answer,
                    is_sent: false,
                    times_sent: 0,
                };
                self.asks.insert(self.last_request + 1, ask);
                self.last_request += 1;
            }
            Command::Follow {
                id,
                what,
                until,
                answer,
            } => {
                let followed = Followed {
                    what,
                    place: Place::Wanted(Instant::now()),
                    opening: Some((until, answer)),
                };
                self.followed.insert(id, followed);
            }
            Command::Unfollow(id) => {
                if let Some(followed) = self.followed.remove(&id)
                    && let (Place::Open(number), Some(line)) = (followed.place, line)
                {
                    self.unsubscribe(line, number);
                }
            }
            Command::Publish(published) => match &mut self.publisher {
                Some(publisher) => publisher.add(published),
                None => {
                    let _ = published.answer.send(Err(Error::Closed));
                }
            },
            Command::Resume(id) => {
                if let Some(followed) = self.followed.get_mut(&id)
                    && followed.place == Place::Paused
                {
                    followed.place = Place::Wanted(Instant::now());
                }
            }
        }
    }

    fn next_request(&mut self) -> u64 {
        self.last_request += 1;
        self.last_request
    }

    fn unsubscribe(&mut self, line: &mut Line, number: u32) {
        line.subscriptions.remove(&number);
        let request = wire::UnsubscribeRequest {
            subscription: number,
            ids: Vec::new(),
        };
        let id = self.next_request();
        let asked = line.ask(id, Body::Unsubscribe(request), Waiting::Unsubscribe);
        if let Err(error) = asked {
            tracing::warn!(%error, "a subscription could not be closed");
        }
    }

    /// Sends what is not on this connection yet, as far as there is room.
    fn send_what_waits(&mut self, line: &mut Line) {
        let now = Instant::now();
        let mut too_large = Vec::new();
        for (id, followed) in &mut self.followed {
            if !line.has_room() {
                return;
            }
            if matches!(followed.place, Place::Wanted(at) if at <= now) {
                line.last_number += 1;
                let number = line.last_number;
                line.subscriptions.insert(number, *id);
                followed.place = Place::Asked(number);
                self.last_request += 1;
                let waiting = Waiting::Follow(*id, number);
                let asked = line.ask(self.last_request, followed.what.subscribe(number), waiting);
                if let Err(error) = asked {
                    too_large.push((*id, error));
                }
            }
        }
        for (id, error) in too_large {
            if let Some(followed) = self.followed.remove(&id) {
                followed.end(error);
            }
        }
        let mut done = Vec::new();
        for (id, ask) in &mut self.asks {
            if !line.has_room() {
                break;
            }
            if ask.is_sent {
                continue;
            }
            if ask.answer.is_closed() {
                done.push((*id, Error::Closed));
                continue;
            }
            match line.ask(*id, ask.body.clone(), Waiting::Ask) {
                Ok(()) => {
                    ask.is_sent = true;
                    ask.times_sent += 1;
                }
                Err(error) => done.push((*id, error)),
            }
        }
        for (id, why) in done {
            if let Some(ask) = self.asks.remove(&id) {
                ask.give_up(why);
            }
        }
        if let Some(publisher) = &mut self.publisher {
            let socket = &line.socket;
            publisher.send(line.room(), |publish| {
                socket.send_if_fits(Sent::Publish(publish))
            });
            line.published = publisher.in_flight();
        }
    }

    fn receive(&mut self, line: &mut Line, message: Received) -> Result<(), Failure> {
        let number = match &message {
            Received::Reply(_) => None,
            Received::Update(update) => Some(update.subscription),
            Received::TreeUpdate(update) => Some(update.subscription),
            Received::AlarmUpdate(update) => Some(update.subscription),
            Received::Gap(gap) => Some(gap.subscription),
            Received::Stored(stored) => {
                self.published(line, stored.number, Ok(stored.unknown_variables.clone()));
                return Ok(());
            }
            Received::NotStored(refused) => {
                let error = refused.error.clone().map(ServerError::from);
                let error = error.map_or_else(
                    || Error::not_understood("it did not store something without a reason"),
                    |error| Error::Server(Box::new(error)),
                );
                self.published(line, refused.number, Err(error));
                return Ok(());
            }
            other => {
                tracing::debug!(?other, "the server said something that is not used");
                return Ok(());
            }
        };
        if let Received::Reply(reply) = message {
            return self.answered(line, reply);
        }
        let id = number.and_then(|number| line.subscriptions.get(&number));
        // It may be of a subscription that has just been closed.
        let Some(followed) = id.and_then(|id| self.followed.get_mut(id)) else {
            return Ok(());
        };
        followed.what.receive(message);
        if let Place::Open(number) = followed.place
            && followed.what.is_full()
        {
            followed.place = Place::Paused;
            self.unsubscribe(line, number);
        }
        Ok(())
    }

    fn published(&mut self, line: &mut Line, number: u64, answer: Result<Vec<u64>, Error>) {
        if let Some(publisher) = &mut self.publisher {
            publisher.answered(number, answer);
            line.published = publisher.in_flight();
        }
    }

    fn answered(&mut self, line: &mut Line, reply: wire::Reply) -> Result<(), Failure> {
        let Some(waiting) = line.waiting.remove(&reply.request_id) else {
            return Err(Error::not_understood("an answer to nothing that was asked").into());
        };
        let answer = match reply.result {
            Some(Answer::Error(error)) => Err(Error::from(error)),
            Some(answer) => Ok(answer),
            None => Err(Error::not_understood("an answer without a result")),
        };
        match waiting {
            Waiting::Ask => {
                // It may have been given up on.
                if let Some(ask) = self.asks.remove(&reply.request_id) {
                    ask.finish(answer);
                }
            }
            Waiting::Follow(id, number) => self.follow_answered(line, id, number, answer),
            Waiting::Token => {
                if let Err(error) = answer {
                    let then = Then::WithAnotherToken;
                    return Err(Failure { error, then });
                }
            }
            Waiting::Unsubscribe => {
                if let Err(error) = answer {
                    tracing::debug!(%error, "a subscription could not be closed");
                }
            }
        }
        Ok(())
    }

    fn follow_answered(
        &mut self,
        line: &mut Line,
        id: u64,
        number: u32,
        answer: Result<Answer, Error>,
    ) {
        let Some(followed) = self.followed.get_mut(&id) else {
            // The program stopped following it meanwhile.
            self.unsubscribe(line, number);
            return;
        };
        let done = answer.and_then(|answer| {
            followed.what.answered(answer)?;
            if let Some(body) = followed.what.more(number) {
                self.last_request += 1;
                line.ask(self.last_request, body, Waiting::Follow(id, number))?;
                return Ok(());
            }
            followed.what.opened()?;
            followed.place = Place::Open(number);
            if let Some((_, answer)) = followed.opening.take() {
                let _ = answer.send(Ok(()));
            }
            Ok(())
        });
        let Err(error) = done else {
            return;
        };
        self.unsubscribe(line, number);
        if let Error::Server(refused) = &error
            && refused.is_retryable
        {
            tracing::warn!(%error, "a subscription has to wait");
            let wait = refused.retry_after.unwrap_or(AGAIN);
            if let Some(followed) = self.followed.get_mut(&id) {
                followed.what.lost();
                followed.place = Place::Wanted(Instant::now() + wait);
            }
        } else if let Some(followed) = self.followed.remove(&id) {
            followed.end(error);
        }
    }

    fn use_token(&mut self, line: &mut Line, token: Result<Token, Error>) {
        match token {
            Ok(token) => {
                let request = wire::RefreshSessionRequest {
                    access_token: token.secret().to_owned(),
                };
                line.renewing = renew(&self.auth, token.renew_at);
                line.socket.token = token;
                let id = self.next_request();
                let asked = line.ask(id, Body::RefreshSession(request), Waiting::Token);
                if let Err(error) = asked {
                    tracing::warn!(%error, "the token is too large");
                }
            }
            // The connection goes on until the one it has ends.
            Err(error) => {
                tracing::warn!(%error, "there is no new token yet");
                line.renewing = renew(&self.auth, Instant::now() + AGAIN);
            }
        }
    }

    /// When something has to be sent, or has waited too long.
    fn next_time(&self) -> Option<Instant> {
        let asks = self.asks.values().map(|ask| ask.until);
        let followed = self.followed.values().flat_map(|followed| {
            let opening = followed.opening.as_ref().map(|(until, _)| *until);
            let wanted = match followed.place {
                Place::Wanted(at) if at > Instant::now() => Some(at),
                _ => None,
            };
            [opening, wanted].into_iter().flatten()
        });
        let published = self.publisher.as_ref().and_then(Publisher::next_time);
        asks.chain(followed).chain(published).min()
    }

    /// Gives up on what has waited too long.
    fn expire(&mut self) {
        let now = Instant::now();
        let why = self.failed.clone();
        let not_sent = || Error::NotConnected("the server takes too long".into());
        let late = self.asks.extract_if(.., |_, ask| ask.until <= now);
        for (_, ask) in late.collect::<Vec<_>>() {
            let why = why.clone().map(as_not_connected);
            let why = match why {
                None if ask.is_sent => Error::Timeout,
                why => why.unwrap_or_else(not_sent),
            };
            ask.give_up(why);
        }
        if let Some(publisher) = &mut self.publisher {
            publisher.expire(&why.clone().map_or_else(not_sent, as_not_connected));
        }
        let is_late = |followed: &Followed| {
            let opening = followed.opening.as_ref();
            opening.is_some_and(|(until, _)| *until <= now)
        };
        let late: Vec<_> = self
            .followed
            .extract_if(.., |_, followed| is_late(followed))
            .collect();
        for (_, followed) in late {
            // If it opens later, there is nobody to follow it, so it is closed.
            followed.end(why.clone().map_or(Error::Timeout, as_not_connected));
        }
    }

    /// The connection is lost, or there was none.
    fn lost(&mut self, why: &Error) {
        self.failed = Some(why.clone());
        self.connection.send_replace(Connection::Lost(why.clone()));
        self.asks.retain(|_, ask| {
            ask.is_sent = false;
            !ask.answer.is_closed()
        });
        for followed in self.followed.values_mut() {
            if followed.place != Place::Paused {
                followed.place = Place::Wanted(Instant::now());
            }
            followed.what.lost();
        }
        if let Some(publisher) = &mut self.publisher {
            publisher.lost();
        }
    }

    /// Connecting again would be useless.
    fn stop(&mut self, why: &Error) {
        for ask in std::mem::take(&mut self.asks).into_values() {
            ask.give_up(why.clone());
        }
        for followed in std::mem::take(&mut self.followed).into_values() {
            followed.end(why.clone());
        }
        if let Some(publisher) = &mut self.publisher {
            publisher.stop(why);
        }
    }
}

/// How a connection ends.
enum End {
    Failed(Failure),
    Gone,
}

/// What a request that was never sent gives when it waits too long.
fn as_not_connected(why: Error) -> Error {
    match why {
        why @ Error::NotConnected(_) => why,
        why => Error::NotConnected(why.to_string().into()),
    }
}

/// How long to wait before connecting again: about 1 second, 2, 4, and so on, but
/// not all the clients at the same time.
fn wait(attempts: u32) -> Duration {
    let wait = Duration::from_secs(1)
        .saturating_mul(1 << attempts.min(5))
        .min(MAX_WAIT);
    // Without randomness, the wait is the same for all.
    let random = getrandom::u32().unwrap_or(u32::MAX / 2);
    wait.mul_f64(0.75 + f64::from(random) / f64::from(u32::MAX) / 2.0)
}

async fn sleep_until_some(at: Option<Instant>) {
    match at {
        Some(at) => sleep_until(at).await,
        None => std::future::pending().await,
    }
}
