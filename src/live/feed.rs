//! What a subscription gives to the program: one side adds news and the other
//! takes them.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::Notify;

use crate::error::Error;

/// The news that the program has not taken yet.
struct Shared<S> {
    state: Mutex<Waiting<S>>,
    /// Only one waits for them.
    added: Notify,
}

struct Waiting<S> {
    news: S,
    /// Why there will be no more.
    end: Option<Error>,
}

impl<S> Shared<S> {
    fn lock(&self) -> MutexGuard<'_, Waiting<S>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Where news are added.
pub(super) struct Feed<S>(Arc<Shared<S>>);

/// Where the program takes them.
pub(super) struct Taker<S>(Arc<Shared<S>>);

pub(super) fn feed<S>(news: S) -> (Feed<S>, Taker<S>) {
    let shared = Arc::new(Shared {
        state: Mutex::new(Waiting { news, end: None }),
        added: Notify::new(),
    });
    (Feed(Arc::clone(&shared)), Taker(shared))
}

impl<S> Feed<S> {
    pub(super) fn change<T>(&self, change: impl FnOnce(&mut S) -> T) -> T {
        let changed = change(&mut self.0.lock().news);
        self.0.added.notify_one();
        changed
    }

    /// There will be no more, for the first reason that is given.
    pub(super) fn end(&self, why: Error) {
        self.0.lock().end.get_or_insert(why);
        self.0.added.notify_one();
    }
}

impl<S> Drop for Feed<S> {
    fn drop(&mut self) {
        self.end(Error::Closed);
    }
}

impl<S> Taker<S> {
    /// Waits until `take` gives something. After the last news, it gives why
    /// there are no more.
    pub(super) async fn next<T>(
        &mut self,
        mut take: impl FnMut(&mut S) -> Option<T>,
    ) -> Result<T, Error> {
        loop {
            {
                let mut waiting = self.0.lock();
                if let Some(taken) = take(&mut waiting.news) {
                    return Ok(taken);
                }
                if let Some(why) = &waiting.end {
                    return Err(why.clone());
                }
            }
            self.0.added.notified().await;
        }
    }
}
