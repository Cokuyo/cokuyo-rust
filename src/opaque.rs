//! The `Debug` of what has nothing to show, or has secrets.

use std::fmt;

use crate::api::{Api, Pages};
use crate::{
    Client, ClientBuilder, Commands, Driver, Follow, FollowEvery, FollowTree, Following,
    FollowingEvery, FollowingTree, History, HistoryFile, HistoryValues, Login, Publish, Read,
    Session, TakingCommands, Write,
};

macro_rules! opaque {
    ($($name:ident $(<$life:lifetime>)?),* $(,)?) => {$(
        impl fmt::Debug for $name $(<$life>)? {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.debug_struct(stringify!($name)).finish_non_exhaustive()
            }
        }
    )*};
}

opaque!(
    Api<'_>,
    Client,
    ClientBuilder,
    Commands<'_>,
    Driver,
    Follow<'_>,
    FollowEvery<'_>,
    FollowTree<'_>,
    Following,
    FollowingEvery,
    FollowingTree,
    History<'_>,
    HistoryFile,
    HistoryValues,
    Login,
    Publish<'_>,
    Read<'_>,
    Session,
    TakingCommands,
    Write<'_>,
);

impl<T> fmt::Debug for Pages<'_, T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Pages").finish_non_exhaustive()
    }
}
