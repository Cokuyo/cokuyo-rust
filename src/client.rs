//! The client of a server.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use futures_util::future::BoxFuture;

use crate::alarms::{Acknowledge, ActOnAlarms};
use crate::api::{Api, GetCurrentAccountResponse, Preferences};
use crate::auth::{Auth, Login};
use crate::driver::Driver;
use crate::error::{Error, ServerError};
use crate::events::{EventJournal, Events, VerifyEvents};
use crate::history::{History, Moment};
use crate::live::{
    Connection, Follow, FollowAlarms, FollowEvery, FollowTree, Live, Names, PATIENCE,
    another_answer, each,
};
use crate::rest::{self, Http};
use crate::tls::{Fingerprint, Tls, Trust};
use crate::value::{Data, FolderRef, Reading, Stored, VariableRef, micros};
use crate::wire::act_on_alarms_request::Action;
use crate::wire::reply::Result as Answer;
use crate::wire::request::Body;
use crate::wire::{self, ClientKind, SeenAlarm};

/// How long the server remembers a write, so that sending it again does nothing.
const REMEMBERED: Duration = Duration::from_secs(10 * 60);

/// An account at work in a server.
///
/// It is cheap to clone, and the clones share one connection.
#[derive(Clone)]
pub struct Client {
    auth: Arc<Auth>,
    live: Arc<Live>,
}

/// How to connect, for what [`Client::connect`] does not ask.
#[must_use = "it does nothing until `connect`"]
pub struct ClientBuilder {
    pub(crate) address: String,
    pub(crate) trust: Trust,
    kind: ClientKind,
}

impl ClientBuilder {
    /// Trusts the servers whose certificate one of these authorities signed, in
    /// PEM, instead of those that the operating system trusts.
    pub fn trust_authorities(mut self, pem: impl Into<Vec<u8>>) -> Self {
        self.trust = Trust::Authorities(pem.into());
        self
    }

    /// Trusts only the server that has this key, whatever its certificate says.
    /// `lirays-server init` shows its fingerprint, and so does
    /// [`Error::Untrusted`].
    pub fn trust_key(mut self, fingerprint: Fingerprint) -> Self {
        self.trust = Trust::Key(fingerprint);
        self
    }

    /// The `lirays` command, for the audit trail.
    #[doc(hidden)]
    pub fn is_cli(mut self) -> Self {
        self.kind = ClientKind::Cli;
        self
    }

    /// Logs in.
    ///
    /// # Errors
    ///
    /// When the server cannot be reached, is not trusted or refuses the login.
    pub async fn connect(self, login: Login) -> Result<Client, Error> {
        self.log_in(login, false).await
    }

    /// Connects the program of an External driver, with the token that creating it
    /// gave.
    ///
    /// # Errors
    ///
    /// When the server cannot be reached, is not trusted or refuses the token. It
    /// is `UNAVAILABLE` while the driver is disabled.
    pub async fn connect_driver(self, token: impl Into<String>) -> Result<Driver, Error> {
        let client = self.log_in(Login::driver(token), true).await?;
        Ok(Driver::new(client))
    }

    async fn log_in(self, login: Login, is_driver: bool) -> Result<Client, Error> {
        let tls = Arc::new(Tls::new(self.trust)?);
        let http = Http::new(rest::server(&self.address)?, tls)?;
        let auth = Auth::new(http, self.kind, login).await?;
        Ok(Client {
            live: Arc::new(Live::new(Arc::clone(&auth), is_driver)),
            auth,
        })
    }
}

impl Client {
    /// Logs in at the server of an address, such as `https://planta-norte` or
    /// `planta-norte:8443`, whose certificate the operating system trusts.
    ///
    /// # Errors
    ///
    /// When the server cannot be reached, is not trusted or refuses the login.
    pub async fn connect(address: impl Into<String>, login: Login) -> Result<Self, Error> {
        Self::builder(address).connect(login).await
    }

    /// For a server that the operating system does not trust.
    pub fn builder(address: impl Into<String>) -> ClientBuilder {
        ClientBuilder {
            address: address.into(),
            trust: Trust::default(),
            kind: ClientKind::Sdk,
        }
    }

    pub(crate) fn auth(&self) -> &Arc<Auth> {
        &self.auth
    }

    pub(crate) fn live(&self) -> &Arc<Live> {
        &self.live
    }

    /// Follows the last value of some variables, by path or by id.
    pub fn follow<V: Into<VariableRef>>(
        &self,
        variables: impl IntoIterator<Item = V>,
    ) -> Follow<'_> {
        Follow::new(self, variables.into_iter().map(Into::into).collect())
    }

    /// Follows every change of some variables, in order: at most 10,000 at once.
    pub fn follow_every<V: Into<VariableRef>>(
        &self,
        variables: impl IntoIterator<Item = V>,
    ) -> FollowEvery<'_> {
        FollowEvery::new(self, variables.into_iter().map(Into::into).collect())
    }

    /// Follows what is created, changed, moved and removed directly in some
    /// folders. It never gives values.
    pub fn follow_tree<F: Into<FolderRef>>(
        &self,
        folders: impl IntoIterator<Item = F>,
    ) -> FollowTree<'_> {
        FollowTree::new(self, folders.into_iter().map(Into::into).collect())
    }

    /// Follows the alarms of a folder and of everything in it that are not normal. The
    /// root is `/`.
    ///
    /// ```no_run
    /// # async fn example(plant: lirays::Client) -> Result<(), lirays::Error> {
    /// let mut alarms = plant.follow_alarms("/north").await?;
    /// loop {
    ///     let news = alarms.next().await?;
    ///     for alarm in news.changed.iter().filter(|alarm| alarm.is_unacknowledged()) {
    ///         println!("{:?}: {}", alarm.priority, alarm.message);
    ///     }
    /// }
    /// # }
    /// ```
    pub fn follow_alarms(&self, folder: impl Into<FolderRef>) -> FollowAlarms<'_> {
        FollowAlarms::new(self, &folder.into())
    }

    /// Says that somebody has seen some alarms and takes care of them: at most 10,000
    /// at once. It needs the permission `Acknowledge`.
    ///
    /// It is of the activation that they saw. If an alarm became active again after
    /// that, it is refused with `CONFLICT`.
    ///
    /// ```no_run
    /// # async fn example(plant: lirays::Client) -> Result<(), lirays::Error> {
    /// let mut alarms = plant.follow_alarms("/north/oven").await?;
    /// alarms.next().await?;
    /// plant.acknowledge(alarms.list()).comment("On my way").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn acknowledge<A: Into<SeenAlarm>>(
        &self,
        alarms: impl IntoIterator<Item = A>,
    ) -> Acknowledge<'_> {
        Acknowledge::new(self, alarms.into_iter().map(Into::into).collect())
    }

    /// Hides some alarms for a while, by id, and says why. They are still watched, but
    /// notify nobody. It needs the permission `Shelve`.
    pub fn shelve(
        &self,
        alarms: impl IntoIterator<Item = u64>,
        lasts: Duration,
        reason: impl Into<String>,
    ) -> ActOnAlarms<'_> {
        let alarms: Vec<_> = alarms.into_iter().collect();
        let count = alarms.len();
        let action = Action::Shelve(wire::ShelveAlarms {
            alarms,
            duration_ms: u64::try_from(lasts.as_millis()).unwrap_or(u64::MAX),
            reason: reason.into(),
        });
        ActOnAlarms::with(self, count, action)
    }

    /// Shows some alarms that were shelved before their time. It needs the permission
    /// `Shelve`.
    pub fn unshelve(&self, alarms: impl IntoIterator<Item = u64>) -> ActOnAlarms<'_> {
        ActOnAlarms::new(self, alarms.into_iter().collect(), |alarms| {
            Action::Unshelve(wire::UnshelveAlarms { alarms })
        })
    }

    /// Turns some alarms off until somebody puts them back in service, such as while a
    /// machine is repaired. It needs the permission `EditAlarms`.
    pub fn take_out_of_service(
        &self,
        alarms: impl IntoIterator<Item = u64>,
        reason: impl Into<String>,
    ) -> ActOnAlarms<'_> {
        let alarms: Vec<_> = alarms.into_iter().collect();
        let count = alarms.len();
        let action = Action::TakeOutOfService(wire::TakeAlarmsOutOfService {
            alarms,
            reason: reason.into(),
        });
        ActOnAlarms::with(self, count, action)
    }

    /// Turns some alarms on again. It needs the permission `EditAlarms`.
    pub fn put_back_in_service(&self, alarms: impl IntoIterator<Item = u64>) -> ActOnAlarms<'_> {
        ActOnAlarms::new(self, alarms.into_iter().collect(), |alarms| {
            Action::PutBackInService(wire::PutAlarmsBackInService { alarms })
        })
    }

    /// Reads what some variables have now, once.
    pub fn read<V: Into<VariableRef>>(&self, variables: impl IntoIterator<Item = V>) -> Read<'_> {
        Read {
            client: self,
            variables: variables.into_iter().map(Into::into).collect(),
            patience: PATIENCE,
        }
    }

    /// Asks what some variables had in the past, from a moment on: a time, or a text
    /// such as `2026-12-19`, which is then the start of that day at the plant. There
    /// can be 100 variables at once.
    ///
    /// ```no_run
    /// # async fn example(plant: lirays::Client) -> Result<(), lirays::Error> {
    /// let speed = plant.history(["/north/pump1/speed"], "2026-12-01").every("1d").await?;
    /// for day in &speed.series[0].intervals {
    ///     println!("{:?}: up to {:?}", day.start, day.max);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn history<V: Into<VariableRef>>(
        &self,
        variables: impl IntoIterator<Item = V>,
        from: impl Into<Moment>,
    ) -> History<'_> {
        let variables = variables.into_iter().map(Into::into);
        History::new(self, variables.collect(), from.into())
    }

    /// Searches what happened in the plant: alarms, the state of the server and its
    /// integrations, and the audit trail, which says who did what.
    ///
    /// ```no_run
    /// # async fn example(plant: lirays::Client) -> Result<(), lirays::Error> {
    /// let writes = plant.events().kinds(["write"]).about("/north").since("2026-12-01");
    /// for event in writes.await? {
    ///     println!("{:?}: {:?} wrote {:?}", event.time, event.author.name, event.after);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn events(&self) -> Events<'_> {
        Events::new(self)
    }

    /// Checks that nobody changed or took out an entry of a journal of events, such as
    /// the audit trail.
    ///
    /// Each entry has the hash of the one before, so a change breaks the chain. Whoever
    /// can write on the disk of the server could make the whole chain again: that is
    /// found only with a [`Verified::last`](crate::Verified::last) that was kept
    /// somewhere else, given to [`since`](VerifyEvents::since).
    ///
    /// ```no_run
    /// # async fn example(plant: lirays::Client) -> Result<(), lirays::Error> {
    /// let trail = plant.verify_events(lirays::EventJournal::Audit).await?;
    /// match trail.problem {
    ///     None => println!("{} entries are good, up to {}", trail.entries, trail.last),
    ///     Some(problem) => println!("entry {}: {}", problem.first, problem.message),
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn verify_events(&self, journal: EventJournal) -> VerifyEvents<'_> {
        VerifyEvents::new(self, journal)
    }

    /// Writes a value to a variable.
    pub fn write(&self, variable: impl Into<VariableRef>, value: impl Into<Data>) -> Write<'_> {
        self.write_all([(variable, value)])
    }

    /// Writes several values at once: all of them, or none.
    pub fn write_all<V: Into<VariableRef>, D: Into<Data>>(
        &self,
        values: impl IntoIterator<Item = (V, D)>,
    ) -> Write<'_> {
        let values = values.into_iter();
        Write {
            client: self,
            values: values
                .map(|(variable, value)| (variable.into(), value.into()))
                .collect(),
            time: None,
            patience: PATIENCE,
        }
    }

    /// The rest of the API: the tree, users, roles, service accounts and settings.
    pub fn api(&self) -> Api<'_> {
        Api::new(self)
    }

    /// How the live connection is, which programs show or log. They do not need
    /// it to work.
    pub fn connection(&self) -> Connection {
        self.live.connection()
    }

    /// Who is logged in, and what they may do.
    ///
    /// # Errors
    ///
    /// Why the server refused it, or why it could not be asked.
    pub async fn account(&self) -> Result<GetCurrentAccountResponse, Error> {
        self.auth.call(&wire::GetCurrentAccountRequest {}).await
    }

    /// Changes the password of the person who is logged in. All their other
    /// sessions end, and this one goes on.
    ///
    /// # Errors
    ///
    /// Why the server refused it, or why it could not be asked.
    pub async fn change_password(&self, old: &str, new: &str) -> Result<(), Error> {
        self.auth.change_password(old, new).await
    }

    /// Changes how the person who is logged in wants to see LiRAYS: the language and
    /// the theme. What is left out is that of their browser from now on.
    ///
    /// # Errors
    ///
    /// Why the server refused it, or why it could not be asked.
    pub async fn change_preferences(&self, preferences: Preferences) -> Result<(), Error> {
        let request = wire::ChangePreferencesRequest {
            preferences: Some(preferences),
        };
        self.auth.call(&request).await.map(drop)
    }

    /// Ends the session, and removes it from its store.
    ///
    /// # Errors
    ///
    /// When the server could not be told. The session is then still in the store.
    pub async fn log_out(&self) -> Result<(), Error> {
        self.auth.log_out().await
    }
}

/// What [`Client::read`] is about to read. It is done when it is awaited.
#[must_use = "it does nothing until it is awaited"]
pub struct Read<'a> {
    client: &'a Client,
    variables: Vec<VariableRef>,
    patience: Duration,
}

impl Read<'_> {
    /// How long to insist while there is no connection: 10 seconds unless it is
    /// given.
    pub fn give_up_after(mut self, patience: Duration) -> Self {
        self.patience = patience;
        self
    }
}

impl<'a> IntoFuture for Read<'a> {
    /// One for each variable, in the order the program named them.
    type Output = Result<Vec<Result<Reading, ServerError>>, Error>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let mut all = Vec::with_capacity(self.variables.len());
            let mut variables = self.variables.iter().enumerate().peekable();
            while variables.peek().is_some() {
                let mut names = Names::default();
                while !names.is_full()
                    && let Some((position, variable)) = variables.next()
                {
                    names.add(position, variable.id(), variable.path());
                }
                let positions = names.take_positions();
                let body = Body::ReadValues(wire::ReadValuesRequest {
                    ids: names.ids,
                    paths: names.paths,
                });
                let answer = self.client.live.ask(body, false, self.patience).await?;
                let Answer::ReadValues(answer) = answer else {
                    return Err(another_answer());
                };
                let mut read = each(positions, answer.variables)?;
                read.sort_by_key(|(position, _)| *position);
                all.extend(read.into_iter().map(|(_, read)| read.map(Reading::from)));
            }
            Ok(all)
        })
    }
}

/// What [`Client::write`] is about to write. It is done when it is awaited.
///
/// If the connection is lost before the answer, the same write is sent again for
/// a while, and never done twice. A write that the server refused is not sent
/// again: another one may have followed it, and the old value would win.
#[must_use = "it does nothing until it is awaited"]
pub struct Write<'a> {
    client: &'a Client,
    values: Vec<(VariableRef, Data)>,
    time: Option<SystemTime>,
    patience: Duration,
}

impl Write<'_> {
    /// When the values were produced. It is the time of the server unless it is
    /// given.
    pub fn at(mut self, time: SystemTime) -> Self {
        self.time = Some(time);
        self
    }

    /// How long to insist until the server answers: 10 seconds unless it is given,
    /// and 10 minutes at most. After it, the write is [`Error::WriteUnknown`], or
    /// [`Error::NotConnected`] if it was never sent.
    pub fn give_up_after(mut self, patience: Duration) -> Self {
        self.patience = patience;
        self
    }
}

impl<'a> IntoFuture for Write<'a> {
    /// The write is stored.
    type Output = Result<Stored, Error>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            if self.patience > REMEMBERED {
                return Err(Error::invalid(
                    "a write can be insisted on for 10 minutes at most, which is how long the \
                     server remembers it",
                ));
            }
            let write_id = getrandom::u64()
                .map_err(|error| Error::invalid(format!("there are no random numbers: {error}")))?;
            let source_time_us = self.time.map(micros);
            let values = self
                .values
                .into_iter()
                .map(|(variable, data)| wire::NewValue {
                    variable: Some((&variable).into()),
                    data: Some(data.into()),
                    source_time_us,
                });
            let body = Body::WriteValues(wire::WriteValuesRequest {
                write_id: Some(write_id),
                values: values.collect(),
            });
            let Answer::WriteValues(answer) =
                self.client.live.ask(body, true, self.patience).await?
            else {
                return Err(another_answer());
            };
            Ok(Stored {
                seq: answer.seq,
                write_id,
            })
        })
    }
}
