//! Logging in, and keeping the session alive.

use std::any::Any;
use std::io;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use prost::Message;
use secrecy::{ExposeSecret, SecretString};
use tokio::sync::Mutex;
use tokio::time::Instant;

use crate::error::{Error, ServerError};
use crate::rest::{Answered, Body, Call, Http};
use crate::value::time;
use crate::wire::{self, ClientKind, ErrorCode};

/// How long before it ends an access token is changed for another, at most.
const MARGIN: Duration = Duration::from_secs(60);

/// Longer than any token lasts, but not so long that the clock cannot count it.
const FAR: Duration = Duration::from_secs(365 * 24 * 60 * 60);

/// How a program or a person logs in.
#[derive(Clone)]
pub struct Login(How);

#[derive(Clone)]
enum How {
    Service(SecretString),
    Driver(SecretString),
    Person {
        proof: Proof,
        store: Option<Arc<dyn SessionStore>>,
    },
}

/// What a person logs in with.
#[derive(Clone)]
enum Proof {
    Password {
        email: String,
        password: SecretString,
        /// Of their second factor.
        code: String,
    },
    /// A session that the server has just given, and the clock that it had then.
    Given(Session, Option<SystemTime>),
    /// The session in the store.
    Kept,
}

impl Login {
    /// With the token of a service account, as programs do.
    pub fn service_token(token: impl Into<String>) -> Self {
        Self(How::Service(token.into().into()))
    }

    /// With the token of an External driver.
    pub(crate) fn driver(token: impl Into<String>) -> Self {
        Self(How::Driver(token.into().into()))
    }

    /// With the email and the password of a person.
    pub fn password(email: impl Into<String>, password: impl Into<String>) -> Self {
        Self(How::Person {
            proof: Proof::Password {
                email: email.into(),
                password: password.into().into(),
                code: String::new(),
            },
            store: None,
        })
    }

    /// The code that the authenticator app of the person shows now, or one of their
    /// recovery codes. It goes with [`Login::password`] when the server refuses it with
    /// the reason [`SecondFactorNeeded`](crate::ErrorReason::SecondFactorNeeded).
    #[must_use]
    pub fn code(mut self, given: impl Into<String>) -> Self {
        if let How::Person {
            proof: Proof::Password { code, .. },
            ..
        } = &mut self.0
        {
            *code = given.into();
        }
        self
    }

    /// With the session that the server has just given in another way.
    pub(crate) fn given(
        session: Option<wire::Session>,
        server_time: Option<SystemTime>,
    ) -> Result<Self, Error> {
        Ok(Self(How::Person {
            proof: Proof::Given(Session(given(session)?), server_time),
            store: None,
        }))
    }

    /// With the session of a person that an earlier login left in a store.
    pub fn kept_in(store: impl SessionStore) -> Self {
        Self(How::Person {
            proof: Proof::Kept,
            store: Some(Arc::new(store)),
        })
    }

    /// Keeps the session of a [`Login::password`] in a store, for
    /// [`Login::kept_in`] later. A service account has nothing to keep.
    #[must_use]
    pub fn keep_in(mut self, kept: impl SessionStore) -> Self {
        if let How::Person { store, .. } = &mut self.0 {
            *store = Some(Arc::new(kept));
        }
        self
    }
}

/// The session of a person, which is a secret.
#[derive(Clone)]
pub struct Session(wire::Session);

impl Session {
    /// What to keep. It is not text.
    pub fn to_bytes(&self) -> Vec<u8> {
        self.0.encode_to_vec()
    }

    /// Reads what [`Session::to_bytes`] gave.
    ///
    /// # Errors
    ///
    /// When it is something else.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, Error> {
        match wire::Session::decode(bytes) {
            Ok(session) if !session.refresh_token.is_empty() => Ok(Self(session)),
            _ => Err(Error::invalid("what was kept is not a session")),
        }
    }
}

/// Where a program keeps the session of a person, such as the keychain of the
/// operating system. Several processes may share one.
///
/// A refresh token works only once, so only one process at a time may use it.
/// The SDK takes the lock, loads the session, asks for the next one, saves it and
/// lets the lock go. The calls may take their time: they run in a thread of
/// their own.
pub trait SessionStore: Send + Sync + 'static {
    /// Waits until no other process has the lock, and takes it until what it
    /// gives is dropped. A locked [`std::fs::File`] is enough.
    ///
    /// # Errors
    ///
    /// When it cannot be taken.
    fn lock(&self) -> io::Result<Box<dyn Any + Send>>;

    /// The session, or `None` when there is none.
    ///
    /// # Errors
    ///
    /// When it cannot be read.
    fn load(&self) -> io::Result<Option<Session>>;

    /// Keeps a session instead of the one there was, or none after logging out.
    ///
    /// # Errors
    ///
    /// When it cannot be kept.
    fn save(&self, session: Option<&Session>) -> io::Result<()>;
}

/// An access token.
#[derive(Clone)]
pub(crate) struct Token {
    secret: SecretString,
    /// When to change it for another, before it ends.
    pub(crate) renew_at: Instant,
}

impl Token {
    /// `now` is the clock of the server when it gave it.
    fn new(session: &wire::Session, now: SystemTime) -> Self {
        let left = time(session.expires_us).duration_since(now);
        let left = left.unwrap_or_default().min(FAR);
        Self {
            secret: session.access_token.clone().into(),
            renew_at: Instant::now() + left - MARGIN.min(left / 3),
        }
    }

    pub(crate) fn secret(&self) -> &str {
        self.secret.expose_secret()
    }

    /// Whether it is still good, unless it is the one that the server refused.
    fn is_good(&self, refused: Option<&str>) -> bool {
        refused != Some(self.secret()) && Instant::now() < self.renew_at
    }
}

/// Who is logged in at a server.
pub(crate) struct Auth {
    http: Http,
    kind: ClientKind,
    login: How,
    /// It is locked while another token is asked for, so that it is asked for
    /// only once.
    current: Mutex<Current>,
}

#[derive(Default)]
struct Current {
    token: Option<Token>,
    /// The session of a person.
    session: Option<Session>,
    /// Whether the store has an older session, because this one could not be kept.
    is_only_here: bool,
}

impl Current {
    /// Of a program, which logs in again with its token.
    fn use_session(
        &mut self,
        session: Option<wire::Session>,
        server_time: Option<SystemTime>,
    ) -> Result<Token, Error> {
        let now = server_time.unwrap_or_else(SystemTime::now);
        let token = Token::new(&given(session)?, now);
        self.token = Some(token.clone());
        Ok(token)
    }
}

impl Auth {
    /// Logs in.
    pub(crate) async fn new(
        http: Http,
        kind: ClientKind,
        login: Login,
    ) -> Result<Arc<Self>, Error> {
        let auth = Arc::new(Self {
            http,
            kind,
            login: login.0,
            current: Mutex::default(),
        });
        let How::Person { proof, .. } = &auth.login else {
            auth.token(None).await?;
            return Ok(auth);
        };
        let (session, server_time) = match proof {
            Proof::Kept => {
                auth.token(None).await?;
                return Ok(auth);
            }
            Proof::Given(session, server_time) => (session.clone(), *server_time),
            Proof::Password {
                email,
                password,
                code,
            } => {
                let request = wire::LoginRequest {
                    email: email.clone(),
                    password: password.expose_secret().to_owned(),
                    code: code.clone(),
                    client: kind.into(),
                };
                let answered = auth.http.send(&request, None).await?;
                (
                    Session(given(answered.answer.session)?),
                    answered.server_time,
                )
            }
        };
        {
            let mut current = auth.current.lock().await;
            let _lock = auth.lock_store().await?;
            auth.keep(&mut current, session, server_time).await?;
        }
        Ok(auth)
    }

    pub(crate) fn http(&self) -> &Http {
        &self.http
    }

    pub(crate) fn kind(&self) -> ClientKind {
        self.kind
    }

    /// A token that is good, which is another one when the server refused
    /// `refused`.
    pub(crate) async fn token(self: &Arc<Self>, refused: Option<&str>) -> Result<Token, Error> {
        if let Some(token) = &self.current.lock().await.token
            && token.is_good(refused)
        {
            return Ok(token.clone());
        }
        let (auth, refused) = (Arc::clone(self), refused.map(SecretString::from));
        to_the_end(async move {
            let refused = refused.as_ref().map(ExposeSecret::expose_secret);
            auth.next_token(refused).await
        })
        .await
    }

    async fn next_token(&self, refused: Option<&str>) -> Result<Token, Error> {
        let mut current = self.current.lock().await;
        // Another task may have asked for it meanwhile.
        if let Some(token) = &current.token
            && token.is_good(refused)
        {
            return Ok(token.clone());
        }
        // If no other is given, this one is not tried again.
        current.token = None;
        match &self.login {
            How::Service(token) => {
                let request = wire::LoginServiceRequest {
                    token: token.expose_secret().to_owned(),
                    client: self.kind.into(),
                };
                let answered = self.http.send(&request, None).await?;
                current.use_session(answered.answer.session, answered.server_time)
            }
            How::Driver(token) => {
                let request = wire::LoginDriverRequest {
                    token: token.expose_secret().to_owned(),
                    client: self.kind.into(),
                };
                let answered = self.http.send(&request, None).await?;
                current.use_session(answered.answer.session, answered.server_time)
            }
            How::Person { .. } => self.next_session(&mut current, refused).await,
        }
    }

    /// The next session of a person, unless another process already asked for it.
    async fn next_session(
        &self,
        current: &mut Current,
        refused: Option<&str>,
    ) -> Result<Token, Error> {
        let _lock = self.lock_store().await?;
        if self.store().is_some() && !current.is_only_here {
            let kept = self.with_store(|store| store.load()).await?.flatten();
            let is_another = kept.as_ref().is_some_and(|kept| {
                let mine = current.session.as_ref();
                mine.is_none_or(|mine| mine.0.access_token != kept.0.access_token)
            });
            if is_another || kept.is_none() {
                current.token = kept
                    .as_ref()
                    .map(|kept| Token::new(&kept.0, SystemTime::now()));
                current.session = kept;
            }
            if let Some(token) = &current.token
                && token.is_good(refused)
            {
                return Ok(token.clone());
            }
        }
        let Some(session) = &current.session else {
            let why = "there is no session: nobody logged in, or they logged out";
            let error = ServerError::new(ErrorCode::Unauthenticated, why);
            return Err(Error::SessionEnded(error.into()));
        };
        let request = wire::RefreshLoginRequest {
            refresh_token: session.0.refresh_token.clone(),
        };
        let answered = match self.http.send(&request, None).await {
            Err(Error::Server(error)) if error.code == ErrorCode::Unauthenticated => {
                return Err(Error::SessionEnded(error));
            }
            answered => answered?,
        };
        let session = Session(given(answered.answer.session)?);
        self.keep(current, session, answered.server_time).await
    }

    /// Keeps a new session. The caller has the lock of the store.
    async fn keep(
        &self,
        current: &mut Current,
        session: Session,
        server_time: Option<SystemTime>,
    ) -> Result<Token, Error> {
        let token = Token::new(&session.0, server_time.unwrap_or_else(SystemTime::now));
        // The one before no longer works, so this one is used even if it cannot
        // be kept.
        current.token = Some(token.clone());
        current.session = Some(session.clone());
        current.is_only_here = true;
        self.with_store(move |store| store.save(Some(&session)))
            .await?;
        current.is_only_here = false;
        Ok(token)
    }

    fn store(&self) -> Option<&Arc<dyn SessionStore>> {
        match &self.login {
            How::Person { store, .. } => store.as_ref(),
            How::Service(_) | How::Driver(_) => None,
        }
    }

    async fn lock_store(&self) -> Result<Option<Box<dyn Any + Send>>, Error> {
        self.with_store(|store| store.lock()).await
    }

    /// Does something with the store, in a thread that may wait. `None` when
    /// there is no store.
    async fn with_store<T: Send + 'static>(
        &self,
        action: impl FnOnce(&dyn SessionStore) -> io::Result<T> + Send + 'static,
    ) -> Result<Option<T>, Error> {
        let Some(store) = self.store().map(Arc::clone) else {
            return Ok(None);
        };
        let done = tokio::task::spawn_blocking(move || action(&*store)).await;
        let done = done.unwrap_or_else(|error| Err(io::Error::other(error)));
        done.map(Some).map_err(|error| Error::Store(error.into()))
    }

    /// Asks something as whoever is logged in.
    pub(crate) async fn call<T: Call>(self: &Arc<Self>, request: &T) -> Result<T::Answer, Error> {
        Ok(self.send(request).await?.answer)
    }

    /// Asks for a file as whoever is logged in.
    pub(crate) async fn download<T: Call>(self: &Arc<Self>, request: &T) -> Result<Body, Error> {
        let token = self.token(None).await?;
        match self.http.download(request, Some(token.secret())).await {
            Err(error) if error.is_of_the_token() => {
                let token = self.token(Some(token.secret())).await?;
                self.http.download(request, Some(token.secret())).await
            }
            started => started,
        }
    }

    async fn send<T: Call>(self: &Arc<Self>, request: &T) -> Result<Answered<T::Answer>, Error> {
        let token = self.token(None).await?;
        match self.http.send(request, Some(token.secret())).await {
            // It was not done, so it may be asked again.
            Err(error) if error.is_of_the_token() => {
                let token = self.token(Some(token.secret())).await?;
                self.http.send(request, Some(token.secret())).await
            }
            answered => answered,
        }
    }

    pub(crate) async fn change_password(
        self: &Arc<Self>,
        old: &str,
        new: &str,
    ) -> Result<(), Error> {
        let request = wire::ChangePasswordRequest {
            old_password: old.to_owned(),
            password: new.to_owned(),
        };
        let auth = Arc::clone(self);
        to_the_end(async move {
            let answered = auth.send(&request).await?;
            let session = Session(given(answered.answer.session)?);
            let mut current = auth.current.lock().await;
            let _lock = auth.lock_store().await?;
            auth.keep(&mut current, session, answered.server_time)
                .await?;
            Ok(())
        })
        .await
    }

    /// Logs out, and forgets the session also when it had already ended.
    pub(crate) async fn log_out(self: &Arc<Self>) -> Result<(), Error> {
        match self.send(&wire::LogoutRequest {}).await {
            Err(error) if !error.needs_login() => return Err(error),
            _ => {}
        }
        let mut current = self.current.lock().await;
        let _lock = self.lock_store().await?;
        *current = Current::default();
        self.with_store(|store| store.save(None)).await?;
        Ok(())
    }
}

/// Does something that must not be left halfway, also when whoever waits for it
/// stops waiting: the server gives each new session only once.
async fn to_the_end<T: Send + 'static>(
    action: impl Future<Output = Result<T, Error>> + Send + 'static,
) -> Result<T, Error> {
    let done = tokio::spawn(action).await;
    done.unwrap_or(Err(Error::Closed))
}

fn given(session: Option<wire::Session>) -> Result<wire::Session, Error> {
    let session = session.filter(|session| !session.access_token.is_empty());
    session.ok_or_else(|| Error::not_understood("it has no session"))
}
