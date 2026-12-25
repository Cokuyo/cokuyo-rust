//! One connection of the live channel.

use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::SplitStream;
use futures_util::{SinkExt, StreamExt};
use prost::Message as _;
use reqwest::Url;
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::{Instant, timeout, timeout_at};
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::{self, Message};
use tokio_tungstenite::{WebSocketStream, client_async};

use crate::auth::{Auth, Token};
use crate::error::{Error, ServerError};
use crate::rest::CONNECTING;
use crate::wire::client_message::Message as Sent;
use crate::wire::server_message::Message as Received;
use crate::wire::{self, ErrorCode, GoodbyeReason};

const PATH: &str = "/api/v1/live";

/// The version of the protocol that the SDK speaks.
const PROTOCOL: wire::ProtocolVersion = wire::ProtocolVersion { major: 1, minor: 0 };

/// What the close codes of the server start from.
const CLOSE_CODES: u16 = 4000;

/// How many times the interval between two pings may pass without hearing
/// anything.
const MISSED_PINGS: u32 = 3;

/// What the server asks for when it does not say.
const PING_INTERVAL: Duration = Duration::from_secs(10);

/// How long the network may take nothing. The silence of the server is noticed
/// long before.
const STUCK: Duration = Duration::from_secs(60);

trait Io: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Io for T {}

/// Why there is no connection.
pub(super) struct Failure {
    pub(super) error: Error,
    pub(super) then: Then,
}

/// What to do after a failure.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Then {
    /// Connect again at once.
    AtOnce,
    /// The same, with another token.
    WithAnotherToken,
    /// Connect again after some time, which is at least this.
    Later(Duration),
    /// The program has to do something.
    Stop,
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        let then = match &error {
            Error::Server(refused) => match refused.code {
                ErrorCode::Unavailable | ErrorCode::RateLimited | ErrorCode::Internal => {
                    Then::Later(refused.retry_after.unwrap_or_default())
                }
                _ if refused.is_retryable => Then::Later(refused.retry_after.unwrap_or_default()),
                _ => Then::Stop,
            },
            Error::NotConnected(_) | Error::Timeout | Error::NotUnderstood(_) | Error::Store(_) => {
                Then::Later(Duration::ZERO)
            }
            _ => Then::Stop,
        };
        Self { error, then }
    }
}

impl Failure {
    /// The server closed the connection, and may have said why.
    fn closed(reason: GoodbyeReason, error: Option<wire::Error>) -> Self {
        let said = error.map(ServerError::from);
        let told = said.clone();
        let because = |why: &str| {
            let detail = told.map(|error| format!(": {error}")).unwrap_or_default();
            Error::NotConnected(format!("{why}{detail}").into())
        };
        let (error, then) = match reason {
            GoodbyeReason::Refused => {
                let unknown = || Error::not_understood("it refused the session without a reason");
                return Self::from(said.map_or_else(unknown, |said| Error::Server(said.into())));
            }
            GoodbyeReason::TokenExpired => {
                (because("the access token expired"), Then::WithAnotherToken)
            }
            GoodbyeReason::Revoked => (
                because("the session or its token was revoked"),
                Then::WithAnotherToken,
            ),
            GoodbyeReason::PermissionsChanged => (
                because("the permissions of the account or of the driver changed"),
                Then::AtOnce,
            ),
            GoodbyeReason::Replaced => (Error::Replaced, Then::Stop),
            GoodbyeReason::ShuttingDown => (because("the server is stopping"), Then::AtOnce),
            GoodbyeReason::TooSlow => (
                because("this program did not take what the server sent"),
                Then::Later(Duration::ZERO),
            ),
            _ => {
                let wait = said.and_then(|error| error.retry_after);
                let error = because("the server closed the connection");
                (error, Then::Later(wait.unwrap_or_default()))
            }
        };
        Self { error, then }
    }
}

/// An open session.
pub(super) struct Socket {
    /// What to send, encoded. A task of its own sends it, so that a network that
    /// takes nothing does not stop the rest.
    outgoing: mpsc::UnboundedSender<Message>,
    incoming: SplitStream<WebSocketStream<Box<dyn Io>>>,
    heard: Instant,
    /// How long the server may say nothing.
    silence: Duration,
    /// The largest message that the server takes, in bytes.
    max_message: usize,
    pub(super) token: Token,
    /// The last of what a driver published that is stored.
    pub(super) last_publish: u64,
}

impl Socket {
    /// Connects, and opens a session. `refused` is a token that the server no
    /// longer takes.
    pub(super) async fn open(auth: &Arc<Auth>, refused: Option<Token>) -> Result<Self, Failure> {
        let refused = refused.as_ref().map(Token::secret);
        let token = auth.token(refused).await?;
        match Self::enter(auth, token.clone()).await {
            Err(failure) if failure.error.is_of_the_token() => {
                let token = auth.token(Some(token.secret())).await?;
                Self::enter(auth, token).await
            }
            entered => entered,
        }
    }

    async fn enter(auth: &Auth, token: Token) -> Result<Self, Failure> {
        let connecting = timeout(CONNECTING, connect(auth));
        let took_too_long =
            |what: &str| Error::NotConnected(format!("{what} took too long").into());
        let stream = connecting
            .await
            .map_err(|_| took_too_long("the connection"))??;
        let (mut sink, incoming) = stream.split();
        let (outgoing, mut to_send) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(message) = to_send.recv().await {
                // Whoever reads finds out too, and why.
                let sent = timeout(STUCK, sink.send(message)).await;
                if !matches!(sent, Ok(Ok(()))) {
                    return;
                }
            }
            let _ = timeout(CONNECTING, sink.close()).await;
        });
        let mut socket = Self {
            outgoing,
            incoming,
            heard: Instant::now(),
            silence: CONNECTING,
            max_message: usize::MAX,
            token,
            last_publish: 0,
        };
        socket.send(Sent::Hello(wire::Hello {
            protocol: Some(PROTOCOL),
            client: auth.kind().into(),
            client_version: env!("CARGO_PKG_VERSION").to_owned(),
            access_token: socket.token.secret().to_owned(),
            gateway: None,
        }));
        let welcome = loop {
            match socket.next().await? {
                Received::Welcome(welcome) => break welcome,
                _ => tracing::debug!("the server said something before Welcome"),
            }
        };
        socket.last_publish = welcome.last_publish.unwrap_or_default();
        let limits = welcome.limits.unwrap_or_default();
        let interval = match limits.ping_interval_ms {
            0 => PING_INTERVAL,
            interval => Duration::from_millis(interval.into()),
        };
        socket.silence = interval * MISSED_PINGS;
        if let Ok(max @ 1..) = usize::try_from(limits.max_message_bytes) {
            socket.max_message = max;
        }
        tracing::info!(
            server_version = welcome.server_version,
            "connected to the server"
        );
        Ok(socket)
    }

    pub(super) fn send(&self, message: Sent) {
        // A message that is too large is only of a request, which is checked.
        let _ = self.send_if_fits(message);
    }

    /// Sends a message, unless the server would not take one so large.
    pub(super) fn send_if_fits(&self, message: Sent) -> Result<(), Error> {
        let message = wire::ClientMessage {
            message: Some(message),
        };
        let size = message.encoded_len();
        if size > self.max_message {
            return Err(Error::invalid(format!(
                "the request has {size} bytes, and the server takes {} at most",
                self.max_message
            )));
        }
        // It fails when the connection failed, which `next` gives.
        let _ = self
            .outgoing
            .send(Message::Binary(message.encode_to_vec().into()));
        Ok(())
    }

    /// The next message of the server, or why there will be no more. Nothing is
    /// lost when it is no longer waited for.
    pub(super) async fn next(&mut self) -> Result<Received, Failure> {
        loop {
            let message = timeout_at(self.heard + self.silence, self.incoming.next()).await;
            let Ok(message) = message else {
                let why = "the server has said nothing for too long";
                return Err(Error::NotConnected(why.into()).into());
            };
            self.heard = Instant::now();
            match message {
                Some(Ok(Message::Binary(bytes))) => {
                    let message = wire::ServerMessage::decode(bytes);
                    match message.map_err(Error::not_understood)?.message {
                        Some(Received::Ping(wire::Ping {})) => {
                            self.send(Sent::Pong(wire::Pong {}));
                        }
                        Some(Received::Goodbye(goodbye)) => {
                            return Err(Failure::closed(goodbye.reason(), goodbye.error));
                        }
                        Some(message) => return Ok(message),
                        // It is of a newer server.
                        None => {}
                    }
                }
                Some(Ok(Message::Close(frame))) => {
                    let code = frame.map_or(0, |frame| frame.code.into());
                    let reason = i32::from(code.saturating_sub(CLOSE_CODES));
                    let reason = GoodbyeReason::try_from(reason).unwrap_or_default();
                    return Err(Failure::closed(reason, None));
                }
                Some(Ok(_)) => {}
                Some(Err(error)) => return Err(Error::not_connected(&error).into()),
                None => return Err(Failure::closed(GoodbyeReason::Unspecified, None)),
            }
        }
    }
}

async fn connect(auth: &Auth) -> Result<WebSocketStream<Box<dyn Io>>, Error> {
    let http = auth.http();
    let server: &Url = http.server();
    let is_plain = server.scheme() == "http";
    let host = server.host_str().unwrap_or_default();
    // Only the addresses of IPv6 have them.
    let name = host.trim_start_matches('[').trim_end_matches(']');
    let port = server.port_or_known_default().unwrap_or(443);
    let stream = TcpStream::connect((name, port)).await;
    let stream = stream.map_err(|error| Error::not_connected(&error))?;
    if let Err(error) = stream.set_nodelay(true) {
        tracing::debug!(%error, "small messages may wait");
    }
    let stream: Box<dyn Io> = if is_plain {
        Box::new(stream)
    } else {
        let config = Arc::new(http.tls().config());
        let name = ServerName::try_from(name.to_owned()).map_err(Error::invalid)?;
        let stream = TlsConnector::from(config).connect(name, stream).await;
        Box::new(stream.map_err(|error| match http.tls().take_refused() {
            Some(fingerprint) => Error::Untrusted(fingerprint),
            None => Error::not_connected(&error),
        })?)
    };
    let scheme = if is_plain { "ws" } else { "wss" };
    let address = format!("{scheme}://{host}:{port}{PATH}");
    match client_async(address, stream).await {
        Ok((stream, _)) => Ok(stream),
        Err(tungstenite::Error::Http(response)) => Err(Error::not_understood(format!(
            "HTTP {} instead of a live connection",
            response.status()
        ))),
        Err(error) => Err(Error::not_connected(&error)),
    }
}
