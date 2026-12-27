//! What can go wrong.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use crate::tls::Fingerprint;
use crate::value::{FolderRef, VariableRef};
use crate::wire::{self, ErrorCode, ErrorReason};

/// Why something was not done.
#[derive(Debug, Clone, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The server refused it.
    #[error("{0}")]
    Server(Box<ServerError>),
    /// Some variables cannot be followed, so none is.
    #[error("{} cannot be followed: {}", of_variables(.0.len()), first(.0))]
    Variables(Vec<(VariableRef, ServerError)>),
    /// Some folders cannot be followed, so none is.
    #[error("{} cannot be followed: {}", of_folders(.0.len()), first(.0))]
    Folders(Vec<(FolderRef, ServerError)>),
    /// The write, what a driver published or what was asked of some alarms was sent and
    /// no answer came in time: it may be done or not.
    /// Look at the variable, or at the machine, before writing again.
    #[error("nobody knows whether it was done: the connection was lost before the answer")]
    WriteUnknown,
    /// It could not be asked, so it was not done. It has the reason, such as a
    /// network that is down.
    #[error("there is no connection with the server: {0}")]
    NotConnected(Arc<str>),
    /// The server did not answer in time something that changes nothing, or a
    /// request of [`Client::api`](crate::Client::api), which may be done.
    #[error("the server did not answer in time")]
    Timeout,
    /// The certificate of the server is not trusted. Whoever knows the server can
    /// compare the fingerprint of its key with the one that `lirays-server init`
    /// showed, and trust it with
    /// [`ClientBuilder::trust_key`](crate::ClientBuilder::trust_key).
    #[error("the certificate of the server is not trusted; the fingerprint of its key is {0}")]
    Untrusted(Fingerprint),
    /// The session ended, and the program has to log in again. It has the answer
    /// of the server.
    #[error("the session ended: {0}")]
    SessionEnded(Box<ServerError>),
    /// The program asked for something that cannot be, such as an address that is
    /// not one.
    #[error("{0}")]
    Invalid(Arc<str>),
    /// What answers is not a LiRAYS server, or is one that this version does not
    /// understand.
    #[error("the answer of the server cannot be understood: {0}")]
    NotUnderstood(Arc<str>),
    /// The session could not be read from where the program keeps it, or kept
    /// there.
    #[error("the session store failed: {0}")]
    Store(Arc<std::io::Error>),
    /// Another program connected with the token of the same External driver, which
    /// takes one at a time. This one does not try again, or both would do it for
    /// ever.
    #[error("another program connected with the token of the same External driver")]
    Replaced,
    /// None of the variables or folders is followed any more, because they were
    /// removed or the account may no longer view them.
    #[error("there is nothing left to follow")]
    NothingLeft,
    /// The Tokio runtime where the client was working has ended.
    #[error("the runtime of the client has ended")]
    Closed,
}

fn of_variables(count: usize) -> String {
    match count {
        1 => "a variable".to_owned(),
        count => format!("{count} variables"),
    }
}

fn of_folders(count: usize) -> String {
    match count {
        1 => "a folder".to_owned(),
        count => format!("{count} folders"),
    }
}

fn first(refused: &[(impl fmt::Display, ServerError)]) -> String {
    refused
        .first()
        .map(|(name, error)| format!("{name}: {error}"))
        .unwrap_or_default()
}

impl Error {
    pub(crate) fn invalid(why: impl fmt::Display) -> Self {
        Self::Invalid(why.to_string().into())
    }

    pub(crate) fn not_understood(why: impl fmt::Display) -> Self {
        Self::NotUnderstood(why.to_string().into())
    }

    /// The connection failed. The causes of `error` are told too, since the first
    /// one rarely says much.
    pub(crate) fn not_connected(error: &dyn std::error::Error) -> Self {
        let mut why = error.to_string();
        let mut cause = error.source();
        while let Some(error) = cause {
            let text = error.to_string();
            if !why.contains(&text) {
                why = format!("{why}: {text}");
            }
            cause = error.source();
        }
        Self::NotConnected(why.into())
    }

    /// Whether the server refused the token, and not something in the request, such
    /// as the old password.
    pub(crate) fn is_of_the_token(&self) -> bool {
        matches!(self, Self::Server(error)
            if error.code == ErrorCode::Unauthenticated && error.target.is_none())
    }

    /// Whether the program has to log in again.
    pub(crate) fn needs_login(&self) -> bool {
        matches!(self, Self::SessionEnded(_)) || self.code() == Some(ErrorCode::Unauthenticated)
    }

    /// The code of the server, when it is the server who refused it.
    pub fn code(&self) -> Option<ErrorCode> {
        match self {
            Self::Server(error) | Self::SessionEnded(error) => Some(error.code),
            _ => None,
        }
    }
}

/// Why the server refused something.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ServerError {
    /// What programs look at.
    pub code: ErrorCode,
    /// An explanation in English, for people.
    pub message: String,
    /// What exactly is wrong, for a program that explains it in the language of its user.
    /// `None` when the server gave no reason, or one that is newer than the client: the
    /// message is what there is to show then.
    pub reason: Option<ErrorReason>,
    /// What explains the reason, such as `most` with `32`. The comment of each reason
    /// says which it has.
    pub details: BTreeMap<String, String>,
    /// What it is about, when it is about one thing.
    pub target: Option<Target>,
    /// Whether the same may simply be asked again. The SDK never does it by
    /// itself with a write: another one may have followed it, and the old value
    /// would win.
    pub is_retryable: bool,
    /// How long to wait before that, when the server knows.
    pub retry_after: Option<Duration>,
    /// What is wrong with each item, by its position from 0, when several were
    /// asked at once. In the import of a YAML, it is the line, from 1.
    pub items: Vec<(u32, ServerError)>,
}

/// What an error is about.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Target {
    /// A variable, by its id.
    Variable(u64),
    /// A folder or a variable, by its path.
    Path(String),
    /// A field of the request, such as `after_seq`.
    Field(String),
}

impl fmt::Display for ServerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.target {
            Some(Target::Variable(id)) => write!(formatter, "variable {id}: ")?,
            Some(Target::Path(text) | Target::Field(text)) => write!(formatter, "{text}: ")?,
            None => {}
        }
        write!(formatter, "{} ({})", self.message, self.code.as_str_name())?;
        if let Some((position, error)) = self.items.first() {
            write!(formatter, "; item {position}: {error}")?;
        }
        Ok(())
    }
}

impl std::error::Error for ServerError {}

impl From<wire::Error> for ServerError {
    fn from(error: wire::Error) -> Self {
        let target = error.target.map(|target| match target {
            wire::error::Target::Variable(id) => Target::Variable(id),
            wire::error::Target::Path(path) => Target::Path(path),
            wire::error::Target::Field(field) => Target::Field(field),
        });
        let items = error.items.into_iter().map(|item| {
            let error = item.error.unwrap_or_default();
            (item.position, error.into())
        });
        Self {
            // The protocol says so of a code that is newer than the client.
            code: match ErrorCode::try_from(error.code) {
                Ok(ErrorCode::Unspecified) | Err(_) => ErrorCode::Internal,
                Ok(code) => code,
            },
            message: error.message,
            reason: match ErrorReason::try_from(error.reason) {
                Ok(ErrorReason::Unspecified) | Err(_) => None,
                Ok(reason) => Some(reason),
            },
            details: error.details,
            target,
            is_retryable: error.retryable,
            retry_after: error
                .retry_after_ms
                .map(|wait| Duration::from_millis(wait.into())),
            items: items.collect(),
        }
    }
}

impl ServerError {
    /// One that the SDK gives by itself, of something that the server told in
    /// another way.
    pub(crate) fn new(code: ErrorCode, message: &str) -> Self {
        Self {
            code,
            message: message.to_owned(),
            reason: None,
            details: BTreeMap::new(),
            target: None,
            is_retryable: false,
            retry_after: None,
            items: Vec::new(),
        }
    }
}

impl From<wire::Error> for Error {
    fn from(error: wire::Error) -> Self {
        Self::Server(Box::new(error.into()))
    }
}
