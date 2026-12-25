//! The simulated server.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use axum::serve::Listener;
use prost::Message as _;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;

use crate::value::micros;
use crate::wire::client_message::Message as Received;
use crate::wire::reply::Result as Answer;
use crate::wire::request::Body;
use crate::wire::server_message::Message as Sent;
use crate::wire::{self, ErrorCode, GoodbyeReason};
use crate::{Client, Driver, Login};

/// How long a test waits for what must happen.
pub(super) const PATIENCE: Duration = Duration::from_secs(10);

/// What a test waits for, or it fails.
pub(super) async fn soon<T>(action: impl IntoFuture<Output = T>) -> T {
    timeout(PATIENCE, action).await.expect("it took too long")
}

/// A request that arrived.
#[derive(Debug, Clone)]
pub(super) struct Asked {
    pub(super) method: Method,
    pub(super) uri: Uri,
    pub(super) headers: HeaderMap,
    pub(super) body: Bytes,
}

impl Asked {
    /// The token it came with.
    pub(super) fn token(&self) -> &str {
        let header = self.headers.get("authorization");
        let header = header.and_then(|value| value.to_str().ok());
        header
            .and_then(|value| value.strip_prefix("Bearer "))
            .unwrap_or_default()
    }

    pub(super) fn read<T: prost::Message + Default>(&self) -> T {
        T::decode(self.body.clone()).expect("it is another message")
    }
}

type Answers = Box<dyn FnMut(&Asked) -> Option<Response> + Send>;

struct Shared {
    lines: mpsc::UnboundedSender<WebSocket>,
    asked: Mutex<Vec<Asked>>,
    /// What a test answers by itself, before the rest.
    answers: Mutex<Answers>,
    sessions: Mutex<Sessions>,
}

struct Sessions {
    /// How many there were. Each one has a number.
    given: u32,
    /// How long an access token lasts. Without any time, it is already over.
    last: Duration,
    /// The refresh token that still works.
    refresh: Option<String>,
}

impl Sessions {
    fn next(&mut self, is_person: bool) -> wire::Session {
        self.given += 1;
        let refresh = is_person.then(|| format!("refresh-{}", self.given));
        self.refresh.clone_from(&refresh);
        let expires = if self.last.is_zero() {
            // The clock that the client sees has only seconds.
            SystemTime::now() - Duration::from_secs(5)
        } else {
            SystemTime::now() + self.last
        };
        wire::Session {
            access_token: format!("access-{}", self.given),
            expires_us: micros(expires),
            refresh_token: refresh.unwrap_or_default(),
            must_change_password: false,
        }
    }
}

/// The server.
pub(super) struct Plant {
    pub(super) address: String,
    lines: mpsc::UnboundedReceiver<WebSocket>,
    shared: Arc<Shared>,
    serving: JoinHandle<()>,
}

impl Drop for Plant {
    fn drop(&mut self) {
        self.serving.abort();
    }
}

pub(super) fn protobuf(status: StatusCode, message: &impl prost::Message) -> Response {
    let kind = [("content-type", "application/x-protobuf")];
    (status, kind, message.encode_to_vec()).into_response()
}

pub(super) fn ok(message: &impl prost::Message) -> Option<Response> {
    Some(protobuf(StatusCode::OK, message))
}

pub(super) fn error(code: ErrorCode, message: &str) -> wire::Error {
    wire::Error {
        code: code.into(),
        message: message.to_owned(),
        ..Default::default()
    }
}

async fn answer(
    State(shared): State<Arc<Shared>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let asked = Asked {
        method,
        uri,
        headers,
        body,
    };
    shared.asked.lock().unwrap().push(asked.clone());
    let own = (shared.answers.lock().unwrap())(&asked);
    if let Some(own) = own {
        return own;
    }
    let mut sessions = shared.sessions.lock().unwrap();
    match asked.uri.path() {
        "/api/v1/auth/login" => ok(&wire::LoginResponse {
            session: Some(sessions.next(true)),
        }),
        "/api/v1/auth/service-login" => ok(&wire::LoginServiceResponse {
            session: Some(sessions.next(false)),
        }),
        "/api/v1/auth/driver-login" => ok(&wire::LoginDriverResponse {
            session: Some(sessions.next(false)),
        }),
        "/api/v1/auth/refresh" => {
            let request: wire::RefreshLoginRequest = asked.read();
            if Some(request.refresh_token) == sessions.refresh {
                ok(&wire::RefreshLoginResponse {
                    session: Some(sessions.next(true)),
                })
            } else {
                Some(protobuf(
                    StatusCode::UNAUTHORIZED,
                    &error(ErrorCode::Unauthenticated, "it was used already"),
                ))
            }
        }
        "/api/v1/auth/password" => ok(&wire::ChangePasswordResponse {
            session: Some(sessions.next(true)),
        }),
        "/api/v1/auth/logout" => ok(&wire::LogoutResponse {}),
        "/api/v1/auth/me" => ok(&wire::GetCurrentAccountResponse {
            tenant_name: "North plant".to_owned(),
            ..Default::default()
        }),
        _ => None,
    }
    .unwrap_or_else(|| StatusCode::NOT_FOUND.into_response())
}

impl Plant {
    pub(super) async fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        Self::serve(format!("http://127.0.0.1:{port}"), listener)
    }

    pub(super) async fn with_tls(config: rustls::ServerConfig) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let listener = TlsListener {
            listener,
            acceptor: TlsAcceptor::from(Arc::new(config)),
        };
        Self::serve(format!("https://localhost:{port}"), listener)
    }

    fn serve<L: Listener<Addr = SocketAddr>>(address: String, listener: L) -> Self {
        let (sender, lines) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            lines: sender,
            asked: Mutex::default(),
            answers: Mutex::new(Box::new(|_| None)),
            sessions: Mutex::new(Sessions {
                given: 0,
                last: Duration::from_secs(900),
                refresh: None,
            }),
        });
        let live = |State(shared): State<Arc<Shared>>, upgrade: WebSocketUpgrade| async move {
            upgrade.on_upgrade(async move |socket| {
                let _ = shared.lines.send(socket);
            })
        };
        let router = Router::new()
            .route("/api/v1/live", get(live))
            .fallback(any(answer))
            .with_state(Arc::clone(&shared));
        let serving = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        Self {
            address,
            lines,
            shared,
            serving,
        }
    }

    /// What it answers to requests, before what it does by itself.
    pub(super) fn answer(&self, answers: impl FnMut(&Asked) -> Option<Response> + Send + 'static) {
        *self.shared.answers.lock().unwrap() = Box::new(answers);
    }

    /// How long the next access tokens last.
    pub(super) fn tokens_last(&self, last: Duration) {
        self.shared.sessions.lock().unwrap().last = last;
    }

    /// The requests of a path until now.
    pub(super) fn asked(&self, path: &str) -> Vec<Asked> {
        let asked = self.shared.asked.lock().unwrap();
        let of_path = asked.iter().filter(|asked| asked.uri.path() == path);
        of_path.cloned().collect()
    }

    pub(super) async fn client(&self) -> Client {
        let login = Login::service_token("token of the line");
        soon(Client::connect(&self.address, login)).await.unwrap()
    }

    pub(super) async fn driver(&self) -> Driver {
        let connected = Driver::connect(&self.address, "token of the robot");
        soon(connected).await.unwrap()
    }

    /// The next connection of a driver, whose last message stored is this one.
    pub(super) async fn enter_driver(&mut self, last_publish: u64) -> Line {
        let mut line = self.next_line().await;
        line.hello().await;
        line.say(Sent::Welcome(wire::Welcome {
            last_publish: Some(last_publish),
            ..Default::default()
        }))
        .await;
        line
    }

    /// The next connection, before Hello.
    pub(super) async fn next_line(&mut self) -> Line {
        Line(soon(self.lines.recv()).await.unwrap())
    }

    /// The next connection, with its session open, and the token it came with.
    pub(super) async fn enter(&mut self) -> (Line, String) {
        let mut line = self.next_line().await;
        let token = line.hello().await;
        line.welcome(Duration::from_secs(10)).await;
        (line, token)
    }

    /// Whether nobody connects for a while.
    pub(super) async fn is_left_alone(&mut self, wait: Duration) -> bool {
        timeout(wait, self.lines.recv()).await.is_err()
    }
}

/// A live connection, on the side of the server. Dropping it cuts the connection
/// without a word.
pub(super) struct Line(WebSocket);

impl Line {
    pub(super) async fn say(&mut self, message: Sent) {
        let message = wire::ServerMessage {
            message: Some(message),
        };
        let bytes = message.encode_to_vec().into();
        self.0.send(Message::Binary(bytes)).await.unwrap();
    }

    /// The next message, or `None` when the client left.
    pub(super) async fn hear(&mut self) -> Option<Received> {
        match soon(self.0.recv()).await {
            Some(Ok(Message::Binary(bytes))) => {
                let message = wire::ClientMessage::decode(bytes).unwrap();
                Some(message.message.unwrap())
            }
            _ => None,
        }
    }

    pub(super) async fn hello(&mut self) -> String {
        match self.hear().await {
            Some(Received::Hello(hello)) => hello.access_token,
            _ => panic!("it is not Hello"),
        }
    }

    pub(super) async fn welcome(&mut self, ping_interval: Duration) {
        self.say(Sent::Welcome(wire::Welcome {
            limits: Some(wire::ConnectionLimits {
                max_message_bytes: 4 * 1024 * 1024,
                ping_interval_ms: ping_interval.as_millis().try_into().unwrap(),
                max_variables: None,
            }),
            ..Default::default()
        }))
        .await;
    }

    /// The next request.
    pub(super) async fn asked(&mut self) -> (u64, Body) {
        match self.hear().await {
            Some(Received::Request(request)) => (request.request_id, request.body.unwrap()),
            _ => panic!("it is not a request"),
        }
    }

    pub(super) async fn reply(&mut self, request_id: u64, result: Answer) {
        self.say(Sent::Reply(wire::Reply {
            request_id,
            result: Some(result),
        }))
        .await;
    }

    pub(super) async fn subscribe(&mut self) -> (u64, wire::SubscribeRequest) {
        match self.asked().await {
            (id, Body::Subscribe(request)) => (id, request),
            _ => panic!("it is not a subscription"),
        }
    }

    pub(super) async fn write(&mut self) -> (u64, wire::WriteValuesRequest) {
        match self.asked().await {
            (id, Body::WriteValues(request)) => (id, request),
            _ => panic!("it is not a write"),
        }
    }

    pub(super) async fn publish(&mut self) -> wire::Publish {
        match self.hear().await {
            Some(Received::Publish(publish)) => publish,
            _ => panic!("nothing was published"),
        }
    }

    pub(super) async fn stored(&mut self, number: u64) {
        let unknown_variables = Vec::new();
        self.say(Sent::Stored(wire::Stored {
            number,
            seq: 1,
            unknown_variables,
        }))
        .await;
    }

    pub(super) async fn not_stored(&mut self, number: u64, error: wire::Error) {
        let error = Some(error);
        self.say(Sent::NotStored(wire::NotStored { number, error }))
            .await;
    }

    pub(super) async fn unsubscribe(&mut self) -> u32 {
        match self.asked().await {
            (id, Body::Unsubscribe(request)) => {
                let answer = Answer::Unsubscribe(wire::UnsubscribeResponse {});
                self.reply(id, answer).await;
                request.subscription
            }
            _ => panic!("it does not end a subscription"),
        }
    }

    /// Opens a subscription whose variables have these ids and values.
    pub(super) async fn open(&mut self, id: u64, variables: &[(u64, i64)], after_seq: u64) {
        let variables = variables.iter().map(|(id, value)| current(*id, *value));
        let answer = Answer::Subscribe(wire::SubscribeResponse {
            variables: variables.collect(),
            after_seq,
        });
        self.reply(id, answer).await;
    }

    pub(super) async fn goodbye(&mut self, reason: GoodbyeReason, error: Option<wire::Error>) {
        self.say(Sent::Goodbye(wire::Goodbye {
            reason: reason.into(),
            error,
        }))
        .await;
    }
}

pub(super) fn value(data: i64) -> wire::Value {
    wire::Value {
        data: Some(wire::Data {
            data: Some(wire::data::Data::IntValue(data)),
        }),
        source_time_us: 1_000_000,
        quality: wire::Quality::Good.into(),
        reason: 0,
    }
}

pub(super) fn current(id: u64, data: i64) -> wire::VariableResult {
    use wire::variable_result::Result;
    wire::VariableResult {
        result: Some(Result::Current(wire::CurrentValue {
            variable: id,
            value: Some(value(data)),
            seq: 1,
        })),
    }
}

pub(super) fn missing() -> wire::VariableResult {
    use wire::variable_result::Result;
    wire::VariableResult {
        result: Some(Result::Error(error(ErrorCode::NotFound, "there is none"))),
    }
}

struct TlsListener {
    listener: TcpListener,
    acceptor: TlsAcceptor,
}

impl Listener for TlsListener {
    type Io = Box<dyn Io>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let (stream, address) = self.listener.accept().await.unwrap();
            // Whoever does not trust it leaves here.
            if let Ok(stream) = self.acceptor.accept(stream).await {
                return (Box::new(stream), address);
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.listener.local_addr()
    }
}

pub(super) trait Io: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Io for T {}
