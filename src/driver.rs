//! The program of an External driver.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};

use futures_util::future::BoxFuture;

use crate::client::{Client, Read};
use crate::error::{Error, ServerError, Target};
use crate::live::{Commands, Connection, Follow, FollowEvery, Live, MAX_ITEMS, PATIENCE, after};
use crate::value::{Data, Quality, VariableRef, micros};
use crate::wire::reading::Reading as Said;
use crate::wire::{self, ErrorCode};

/// The program of an External driver at work: it gives Cokuyo the values that it
/// reads from a machine or a system, and takes there what people and other
/// programs write.
///
/// It uses only the variables in the table of its driver. For the rest there is
/// [`Client`], with an account.
///
/// It stays connected until it and what it gave are dropped. While no program is
/// connected, the variables of the driver are marked as not trusted; when this one
/// connects again, it gives them back the quality they had. A driver has one
/// program at a time: another one with the same token replaces this one, which
/// then gives [`Error::Replaced`].
///
/// ```no_run
/// use cokuyo::{CommandNews, Driver};
///
/// # async fn read_oven() -> f64 { 0.0 }
/// # async fn heat_to(value: &cokuyo::Data) -> Result<(), String> { Ok(()) }
/// # async fn example(token: &str) -> Result<(), cokuyo::Error> {
/// let oven = Driver::connect("https://planta-norte", token).await?;
/// oven.publish("/north/oven/temperature", read_oven().await).await?;
///
/// let mut commands = oven.commands(["/north/oven/target"]).await?;
/// while let CommandNews::Command(command) = commands.next().await? {
///     match heat_to(&command.value.data).await {
///         Ok(()) => command.applied().await?,
///         Err(why) => command.failed(why).await?,
///     }
/// }
/// # Ok(())
/// # }
/// ```
///
/// It is cheap to clone, and the clones share one connection.
#[derive(Clone)]
pub struct Driver {
    client: Client,
    /// The id of each path that was published.
    ids: Arc<Mutex<HashMap<Arc<str>, u64>>>,
}

impl Driver {
    pub(crate) fn new(client: Client) -> Self {
        Self {
            client,
            ids: Arc::default(),
        }
    }

    /// Connects to the server of an address, such as `https://planta-norte`, with
    /// the token that creating the External driver gave. For a server that the
    /// operating system does not trust, there is
    /// [`ClientBuilder::connect_driver`](crate::ClientBuilder::connect_driver).
    ///
    /// # Errors
    ///
    /// When the server cannot be reached, is not trusted or refuses the token. It
    /// is `UNAVAILABLE` while the driver is disabled.
    pub async fn connect(
        address: impl Into<String>,
        token: impl Into<String>,
    ) -> Result<Self, Error> {
        Client::builder(address).connect_driver(token).await
    }

    pub(crate) fn live(&self) -> &Arc<Live> {
        self.client.live()
    }

    /// For the Python SDK, which reads and follows with it.
    #[doc(hidden)]
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Gives a variable the value that its device has now.
    pub fn publish(&self, variable: impl Into<VariableRef>, value: impl Into<Data>) -> Publish<'_> {
        self.publish_all([(variable, value)])
    }

    /// Gives several values at once, in their order: all of them, or none. At most
    /// 10,000.
    pub fn publish_all<V: Into<VariableRef>, D: Into<Data>>(
        &self,
        values: impl IntoIterator<Item = (V, D)>,
    ) -> Publish<'_> {
        let values = values.into_iter();
        let values = values.map(|(variable, value)| (variable.into(), Some(value.into())));
        Publish::new(self, values.collect())
    }

    /// Changes only the quality of some variables, which keep the data they have,
    /// such as when their device does not answer.
    pub fn set_quality<V: Into<VariableRef>>(
        &self,
        variables: impl IntoIterator<Item = V>,
        quality: Quality,
    ) -> Publish<'_> {
        let variables = variables.into_iter();
        let variables = variables.map(|variable| (variable.into(), None));
        Publish::new(self, variables.collect()).quality(quality)
    }

    /// Takes to the device the new values of some variables, whoever gives them: at
    /// most 10,000 at once. While the program is away, whoever writes one of them
    /// is told at once that the driver is not connected.
    ///
    /// The values that this driver gives do not come back.
    pub fn commands<V: Into<VariableRef>>(
        &self,
        variables: impl IntoIterator<Item = V>,
    ) -> Commands<'_> {
        Commands::new(self, variables.into_iter().map(Into::into).collect())
    }

    /// Reads what some variables have now, as [`Client::read`].
    pub fn read<V: Into<VariableRef>>(&self, variables: impl IntoIterator<Item = V>) -> Read<'_> {
        self.client.read(variables)
    }

    /// Follows the last value of some variables, as [`Client::follow`].
    pub fn follow<V: Into<VariableRef>>(
        &self,
        variables: impl IntoIterator<Item = V>,
    ) -> Follow<'_> {
        self.client.follow(variables)
    }

    /// Follows every change of some variables, as [`Client::follow_every`].
    pub fn follow_every<V: Into<VariableRef>>(
        &self,
        variables: impl IntoIterator<Item = V>,
    ) -> FollowEvery<'_> {
        self.client.follow_every(variables)
    }

    /// How the connection is, which programs show or log.
    pub fn connection(&self) -> Connection {
        self.client.connection()
    }

    fn ids(&self) -> MutexGuard<'_, HashMap<Arc<str>, u64>> {
        self.ids.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The id of each variable. The paths that were not published before are asked
    /// to the server.
    async fn find(&self, named: &[VariableRef], patience: Duration) -> Result<Vec<u64>, Error> {
        let known = |named: &VariableRef| match named {
            VariableRef::Id(id) => Some(*id),
            VariableRef::Path(path) => self.ids().get(path).copied(),
        };
        let mut found: Vec<Option<u64>> = named.iter().map(known).collect();
        let missing = || named.iter().zip(&found).filter(|(_, id)| id.is_none());
        let missing: Vec<&VariableRef> = missing().map(|(named, _)| named).collect();
        if !missing.is_empty() {
            let read = self.read(missing.iter().copied()).give_up_after(patience);
            for (named, reading) in missing.iter().zip(read.await?) {
                let id = reading.map_err(|error| of_path(named, error))?.id;
                if let VariableRef::Path(path) = named {
                    self.ids().insert(Arc::clone(path), id);
                }
            }
            found = named.iter().map(known).collect();
        }
        let found: Option<Vec<u64>> = found.into_iter().collect();
        found.ok_or_else(|| Error::not_understood("a variable has no answer"))
    }
}

fn of_path(named: &VariableRef, mut error: ServerError) -> Error {
    if let (None, Some(path)) = (&error.target, named.path()) {
        error.target = Some(Target::Path(path.to_owned()));
    }
    Error::Server(error.into())
}

/// What a [`Driver`] is about to publish. It is done when it is awaited.
///
/// If the connection is lost before the answer, it is sent again for a while, in
/// the same order, and never stored twice.
#[must_use = "it does nothing until it is awaited"]
pub struct Publish<'a> {
    driver: &'a Driver,
    /// Those without data only change their quality.
    values: Vec<(VariableRef, Option<Data>)>,
    time: SystemTime,
    quality: Quality,
    is_late: bool,
    patience: Duration,
}

impl<'a> Publish<'a> {
    fn new(driver: &'a Driver, values: Vec<(VariableRef, Option<Data>)>) -> Self {
        Self {
            driver,
            values,
            time: SystemTime::now(),
            quality: Quality::Good,
            is_late: false,
            patience: PATIENCE,
        }
    }

    /// When the device produced them. It is now unless it is given.
    pub fn at(mut self, time: SystemTime) -> Self {
        self.time = time;
        self
    }

    /// Whether they can be trusted. They are good unless it is given.
    pub fn quality(mut self, quality: Quality) -> Self {
        self.quality = quality;
        self
    }

    /// They are old values, such as those that the program kept while there was no
    /// connection. They only go to the history, and what the variables have now
    /// does not change.
    pub fn late(mut self) -> Self {
        self.is_late = true;
        self
    }

    /// How long to insist until the server answers: 10 seconds unless it is given.
    /// After it, it is [`Error::WriteUnknown`] if it may be stored, or the reason
    /// if it is not.
    pub fn give_up_after(mut self, patience: Duration) -> Self {
        self.patience = patience;
        self
    }

    fn reading(&self, variable: u64, data: Option<Data>) -> wire::Reading {
        let source_time_us = micros(self.time);
        let (quality, reason) = self.quality.parts();
        wire::Reading {
            variable,
            reading: Some(match data {
                Some(data) => Said::Value(wire::Value {
                    data: Some(data.into()),
                    source_time_us,
                    quality,
                    reason,
                }),
                None => Said::Quality(wire::QualityChange {
                    source_time_us,
                    quality,
                    reason,
                }),
            }),
        }
    }
}

impl<'a> IntoFuture for Publish<'a> {
    /// All of it is stored.
    type Output = Result<(), Error>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(mut self) -> Self::IntoFuture {
        Box::pin(async move {
            let values = std::mem::take(&mut self.values);
            if values.is_empty() {
                return Ok(());
            }
            if values.len() > MAX_ITEMS {
                return Err(Error::invalid(format!(
                    "at most {MAX_ITEMS} values can be published at once"
                )));
            }
            let until = after(self.patience);
            let (names, data): (Vec<_>, Vec<_>) = values.into_iter().unzip();
            let ids = self.driver.find(&names, self.patience).await?;
            let readings = ids.iter().zip(data);
            let readings = readings.map(|(id, data)| self.reading(*id, data)).collect();
            let live = self.driver.live();
            let stored = live.publish(readings, self.is_late, until).await;
            let is_refused = matches!(stored, Err(Error::Server(_)));
            let unknown = stored.as_ref().map_or(&[][..], |unknown| unknown);
            if is_refused || !unknown.is_empty() {
                // Their paths may be of other variables now.
                let mut known = self.driver.ids();
                for path in names.iter().filter_map(VariableRef::path) {
                    known.remove(path);
                }
            }
            let gone = names.iter().zip(&ids).find(|(_, id)| unknown.contains(id));
            if let Some((name, _)) = gone {
                let why = "it was removed; the others are stored";
                return Err(of_path(name, ServerError::new(ErrorCode::NotFound, why)));
            }
            stored.map(drop)
        })
    }
}
