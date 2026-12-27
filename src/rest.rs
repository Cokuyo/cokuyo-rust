//! The request channel: one answer for each request, over HTTP.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use prost::Message;
use prost::encoding::{WireType, decode_key, decode_varint};
use reqwest::header::{ACCEPT, CONTENT_TYPE, DATE};
use reqwest::{Method, Response, Url, redirect};

use crate::error::Error;
use crate::tls::Tls;
use crate::wire;

const PROTOBUF: &str = "application/x-protobuf";
const YAML: &str = "application/yaml";

/// How long to wait for the connection.
pub(crate) const CONNECTING: Duration = Duration::from_secs(10);

/// How long the server may say nothing while an answer is awaited.
const SILENCE: Duration = Duration::from_secs(60);

/// The request of a call, as [`Client::api`](crate::Client::api) makes them.
pub trait Call: Message + Default + 'static {
    /// The answer.
    type Answer: Message + Default + 'static;
    #[doc(hidden)]
    const METHOD: Method;
    #[doc(hidden)]
    const PATH: &'static str;
    /// Whether the body is the message.
    #[doc(hidden)]
    const HAS_MESSAGE: bool;
    #[doc(hidden)]
    const PARAMETERS: &'static [Parameter];

    /// The body, when it is a YAML.
    #[doc(hidden)]
    fn yaml(&self) -> Option<&str> {
        None
    }

    /// The answer, when its body is a YAML.
    #[doc(hidden)]
    fn of_yaml(_: String) -> Option<Self::Answer> {
        None
    }
}

/// The request of a call that gives a list, page by page.
pub trait Paged: Call {
    #[doc(hidden)]
    fn go_to(&mut self, cursor: String);
    #[doc(hidden)]
    fn next_of(answer: &Self::Answer) -> &str;
}

/// A field of a request that goes in the path or in the query.
#[doc(hidden)]
#[derive(Debug)]
pub struct Parameter {
    /// Its name, such as `folder.path`.
    pub(crate) name: &'static str,
    /// The number of the field, after those of the fields it is inside of.
    pub(crate) numbers: &'static [u32],
    pub(crate) kind: Kind,
    pub(crate) is_in_path: bool,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Kind {
    Number,
    Boolean,
    Text,
    /// The names of an enum, each with its number.
    Name(&'static [(i32, &'static str)]),
}

impl Kind {
    /// A number as it is written.
    fn write(self, value: u64) -> String {
        let name = match self {
            Self::Name(names) => names
                .iter()
                .find(|(number, _)| i64::from(*number) == value.cast_signed()),
            Self::Boolean => return (value != 0).to_string(),
            Self::Number | Self::Text => None,
        };
        name.map_or_else(|| value.to_string(), |(_, name)| (*name).to_owned())
    }
}

impl Parameter {
    /// The values that the field has in a message, given in Protobuf. There is
    /// none when the message leaves it out.
    fn values(&self, message: &[u8]) -> Result<Vec<String>, Error> {
        let mut found = Vec::new();
        find(self.numbers, self.kind, message, &mut found)
            .map_err(|error| Error::invalid(format!("{}: {error}", self.name)))?;
        Ok(found)
    }
}

fn find(
    numbers: &[u32],
    kind: Kind,
    mut message: &[u8],
    found: &mut Vec<String>,
) -> Result<(), prost::DecodeError> {
    let Some((wanted, inside)) = numbers.split_first() else {
        return Ok(());
    };
    while !message.is_empty() {
        let (number, wire_type) = decode_key(&mut message)?;
        let is_it = number == *wanted;
        match wire_type {
            WireType::Varint => {
                let value = decode_varint(&mut message)?;
                if is_it {
                    found.push(kind.write(value));
                }
            }
            WireType::LengthDelimited => {
                let length = decode_varint(&mut message)?;
                let length = usize::try_from(length).unwrap_or(usize::MAX);
                let (mut content, rest) = message.split_at(length.min(message.len()));
                message = rest;
                match kind {
                    _ if !is_it => {}
                    _ if !inside.is_empty() => find(inside, kind, content, found)?,
                    Kind::Text => found.push(String::from_utf8_lossy(content).into_owned()),
                    // Several numbers go one after the other.
                    Kind::Number | Kind::Boolean | Kind::Name(_) => {
                        while !content.is_empty() {
                            found.push(kind.write(decode_varint(&mut content)?));
                        }
                    }
                }
            }
            WireType::SixtyFourBit => message = message.get(8..).unwrap_or_default(),
            WireType::ThirtyTwoBit => message = message.get(4..).unwrap_or_default(),
            WireType::StartGroup | WireType::EndGroup => {}
        }
    }
    Ok(())
}

/// Where a request goes: its path, with what the request puts in it, and its
/// query.
pub(crate) fn url<T: Call>(server: &Url, request: &T) -> Result<Url, Error> {
    let message = request.encode_to_vec();
    let mut url = server.clone();
    let not_a_base = || Error::invalid("the address of the server has no place for a path");
    let mut path = url.path_segments_mut().map_err(|()| not_a_base())?;
    path.clear();
    for part in T::PATH.split('/').skip(1) {
        let Some(name) = part
            .strip_prefix('{')
            .and_then(|part| part.strip_suffix('}'))
        else {
            path.push(part);
            continue;
        };
        let parameter = T::PARAMETERS.iter().find(|one| one.name == name);
        let values = parameter.map(|one| one.values(&message)).transpose()?;
        let value = values.and_then(|values| values.into_iter().next());
        let value = value.ok_or_else(|| Error::invalid(format!("{name}: it is missing")))?;
        // These two would be another path.
        if value == "." || value == ".." {
            return Err(Error::invalid(format!("{name}: it cannot be {value}")));
        }
        path.push(&value);
    }
    drop(path);
    for parameter in T::PARAMETERS.iter().filter(|one| !one.is_in_path) {
        for value in parameter.values(&message)? {
            url.query_pairs_mut().append_pair(parameter.name, &value);
        }
    }
    Ok(url)
}

/// What the server answered, and its clock then.
pub(crate) struct Answered<A> {
    pub(crate) answer: A,
    pub(crate) server_time: Option<SystemTime>,
}

/// Sends requests to one server.
pub(crate) struct Http {
    client: reqwest::Client,
    server: Url,
    tls: Arc<Tls>,
}

impl Http {
    pub(crate) fn new(server: Url, tls: Arc<Tls>) -> Result<Self, Error> {
        let client = reqwest::Client::builder()
            .tls_backend_preconfigured(tls.config())
            // The live channel does not go through a proxy either.
            .no_proxy()
            // A token goes only to the server it is of.
            .redirect(redirect::Policy::none())
            .connect_timeout(CONNECTING)
            .read_timeout(SILENCE)
            .user_agent(concat!("lirays-rust/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|error| Error::not_connected(&error))?;
        Ok(Self {
            client,
            server,
            tls,
        })
    }

    pub(crate) fn server(&self) -> &Url {
        &self.server
    }

    pub(crate) fn tls(&self) -> &Arc<Tls> {
        &self.tls
    }

    /// Sends a request, and waits until its answer starts.
    async fn start<T: Call>(&self, request: &T, token: Option<&str>) -> Result<Response, Error> {
        let mut http = self.client.request(T::METHOD, url(&self.server, request)?);
        http = http.header(ACCEPT, PROTOBUF);
        if let Some(token) = token {
            http = http.bearer_auth(token);
        }
        if let Some(yaml) = request.yaml() {
            http = http.header(CONTENT_TYPE, YAML).body(yaml.to_owned());
        } else if T::HAS_MESSAGE {
            http = http.header(CONTENT_TYPE, PROTOBUF);
            http = http.body(request.encode_to_vec());
        }
        let response = http
            .send()
            .await
            .map_err(|error| failed(&self.tls, &error))?;
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        let is_message = kind_of(&response).starts_with(PROTOBUF);
        let body = response.bytes().await;
        let body = body.map_err(|error| failed(&self.tls, &error))?;
        Err(match wire::Error::decode(body) {
            Ok(error) if is_message => error.into(),
            _ => Error::not_understood(format!("HTTP {status}, without an error of LiRAYS")),
        })
    }

    /// Asks for a file.
    pub(crate) async fn download<T: Call>(
        &self,
        request: &T,
        token: Option<&str>,
    ) -> Result<Body, Error> {
        let response = self.start(request, token).await?;
        let kind = kind_of(&response);
        // The page of something on the way that is not the server.
        if ["text/html", PROTOBUF]
            .iter()
            .any(|other| kind.starts_with(other))
        {
            return Err(Error::not_understood(format!(
                "it is of the type {kind:?}, and not a file"
            )));
        }
        Ok(Body {
            tls: Arc::clone(&self.tls),
            response,
        })
    }

    pub(crate) async fn send<T: Call>(
        &self,
        request: &T,
        token: Option<&str>,
    ) -> Result<Answered<T::Answer>, Error> {
        let response = self.start(request, token).await?;
        let date = response.headers().get(DATE);
        let date = date.and_then(|date| date.to_str().ok());
        let server_time = date.and_then(|date| httpdate::parse_http_date(date).ok());
        let kind = kind_of(&response).to_owned();
        let body = response.bytes().await;
        let body = body.map_err(|error| failed(&self.tls, &error))?;
        let of_kind = |wanted: &str| kind.starts_with(wanted);
        let answer = if of_kind(PROTOBUF) {
            T::Answer::decode(body).map_err(Error::not_understood)?
        } else if of_kind(YAML) {
            let text = String::from_utf8(body.into()).map_err(Error::not_understood)?;
            T::of_yaml(text).ok_or_else(|| Error::not_understood("a YAML that nobody asked for"))?
        } else {
            return Err(Error::not_understood(format!(
                "it is of the type {kind:?}, and not a message of LiRAYS"
            )));
        };
        Ok(Answered {
            answer,
            server_time,
        })
    }
}

/// Why a request had no answer, or not a whole one.
fn failed(tls: &Tls, error: &reqwest::Error) -> Error {
    match tls.take_refused() {
        Some(fingerprint) => Error::Untrusted(fingerprint),
        None if error.is_timeout() && !error.is_connect() => Error::Timeout,
        None => Error::not_connected(error),
    }
}

/// The media type of an answer.
fn kind_of(response: &Response) -> &str {
    let kind = response.headers().get(CONTENT_TYPE);
    kind.and_then(|kind| kind.to_str().ok()).unwrap_or_default()
}

/// A file that arrives.
pub(crate) struct Body {
    tls: Arc<Tls>,
    response: Response,
}

impl Body {
    /// The next part, or `None` at the end.
    pub(crate) async fn next(&mut self) -> Result<Option<Vec<u8>>, Error> {
        let part = self.response.chunk().await;
        let part = part.map_err(|error| failed(&self.tls, &error))?;
        Ok(part.map(Into::into))
    }
}

/// The address of a server, as people write it. Without `https://`, it is
/// understood.
pub(crate) fn server(address: &str) -> Result<Url, Error> {
    let wrong = |why: &str| Error::invalid(format!("the address {address:?} {why}"));
    let address_or_name = if address.contains("://") {
        address.to_owned()
    } else {
        format!("https://{address}")
    };
    let url = Url::parse(&address_or_name).map_err(|error| wrong(&format!("is wrong: {error}")))?;
    let host = url.host_str().ok_or_else(|| wrong("has no name"))?;
    let is_this_machine = ["localhost", "127.0.0.1", "[::1]"].contains(&host);
    match url.scheme() {
        "https" => {}
        "http" if is_this_machine => {}
        "http" => {
            return Err(wrong(
                "must be https, so that nobody on the way reads the token",
            ));
        }
        _ => return Err(wrong("must be https")),
    }
    let has_user = !url.username().is_empty() || url.password().is_some();
    if has_user || url.path() != "/" || url.query().is_some() || url.fragment().is_some() {
        return Err(wrong("must have only the name of the server, and its port"));
    }
    Ok(url)
}
