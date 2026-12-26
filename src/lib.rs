//! Client of the Cokuyo SCADA platform.
//!
//! A program connects once, and the SDK takes care of the cuts of the network:
//! it connects again, follows the same variables and catches up.
//!
//! ```no_run
//! use cokuyo::{Client, Login, News};
//!
//! # async fn example(token: &str) -> Result<(), cokuyo::Error> {
//! let plant = Client::connect("https://planta-norte", Login::service_token(token)).await?;
//! plant.write("/north/pump1/start", true).await?;
//!
//! let mut line = plant.follow(["/north/line1/temperature"]).await?;
//! loop {
//!     match line.next().await? {
//!         News::Value { name, reading, is_current, .. } => {
//!             println!("{name}: {:?}, up to date: {is_current}", reading.value);
//!         }
//!         News::Lost { name, error, .. } => println!("{name} is no longer followed: {error}"),
//!     }
//! }
//! # }
//! ```
//!
//! - [`Client::follow`] gives the last value of each variable, as screens need.
//! - [`Client::follow_every`] gives every change, in order, as programs that count
//!   or copy need.
//! - [`Client::read`] and [`Client::write`] do it once.
//! - [`Client::history`] gives what they had in the past, for a chart, a report or a
//!   file.
//! - [`Client::events`] searches what happened: alarms, what the server and its
//!   integrations did, and who changed what.
//! - [`Client::follow_alarms`] gives the alarms that need attention, and
//!   [`Client::acknowledge`] says that somebody takes care of them.
//! - [`Client::api`] has the rest of the API: the tree, users, roles, service
//!   accounts, integrations and settings.
//!
//! A program that reads a machine or a system by itself and gives its values to
//! Cokuyo is a [`Driver`] instead, with the token of its External driver.

mod alarms;
pub mod api;
mod auth;
mod client;
mod command_login;
mod driver;
mod error;
mod events;
mod history;
mod live;
mod opaque;
mod rest;
mod tls;
mod value;

#[cfg(test)]
mod tests;

/// The messages of the protocol, as the `.proto` files define them.
#[allow(
    clippy::all,
    dead_code,
    missing_docs,
    unreachable_pub,
    reason = "it is generated, and only what `api` gives a name to is public"
)]
mod wire {
    include!(concat!(env!("OUT_DIR"), "/cokuyo.v1.rs"));
    include!(concat!(env!("OUT_DIR"), "/secrets.rs"));
    #[cfg(feature = "json")]
    include!(concat!(env!("OUT_DIR"), "/cokuyo.v1.serde.rs"));
}

pub use alarms::{
    Acknowledge, ActOnAlarms, Acted, ActiveAlarm, AlarmAcknowledgement, AlarmActivation,
    AlarmOutOfService, AlarmShelving,
};
pub use auth::{Login, Session, SessionStore};
pub use client::{Client, ClientBuilder, Read, Write};
#[doc(hidden)]
pub use command_login::CommandLogin;
pub use driver::{Driver, Publish};
pub use error::{Error, ServerError, Target};
pub use events::{
    AlarmPriority, ChainProblem, Event, EventAuthor, EventAuthorKind, EventCategory,
    EventChainProblemKind, EventJournal, EventObject, EventPages, EventPlace, Events, Verified,
    VerifyEvents,
};
pub use history::{
    History, HistoryFile, HistoryFormat, HistoryGap, HistoryInterval, HistorySeries, HistoryValues,
    Moment, Past,
};
pub use live::{
    AlarmNews, Batch, Change, Command, CommandNews, Commands, Connection, EveryNews, Follow,
    FollowAlarms, FollowEvery, FollowTree, Following, FollowingAlarms, FollowingEvery,
    FollowingTree, News, TakingCommands, TreeNews,
};
pub use tls::Fingerprint;
pub use value::{Data, FolderRef, Quality, Reading, Stored, Value, VariableRef};
pub use wire::{ErrorCode, ErrorReason, Reason, SeenAlarm};
