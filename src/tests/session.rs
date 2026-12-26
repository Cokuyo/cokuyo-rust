//! Logging in, and keeping the session.

use std::any::Any;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, SystemTime};

use axum::http::StatusCode;

use super::plant::{Plant, error, protobuf, soon};
use crate::value::micros;
use crate::wire::{self, ErrorCode};
use crate::{Client, Error, Login, Session, SessionStore};

const REFRESH: &str = "/api/v1/auth/refresh";
const ME: &str = "/api/v1/auth/me";

/// A store that several clients share, as processes do.
#[derive(Clone, Default)]
struct Drawer(Arc<Inside>);

#[derive(Default)]
struct Inside {
    kept: Mutex<Option<Vec<u8>>>,
    is_locked: Mutex<bool>,
    unlocked: Condvar,
    is_broken: AtomicBool,
}

struct Lock(Drawer);

impl Drop for Lock {
    fn drop(&mut self) {
        *self.0.0.is_locked.lock().unwrap() = false;
        self.0.0.unlocked.notify_one();
    }
}

impl SessionStore for Drawer {
    fn lock(&self) -> io::Result<Box<dyn Any + Send>> {
        let locked = self.0.is_locked.lock().unwrap();
        let mut locked = self
            .0
            .unlocked
            .wait_while(locked, |locked| *locked)
            .unwrap();
        *locked = true;
        Ok(Box::new(Lock(self.clone())))
    }

    fn load(&self) -> io::Result<Option<Session>> {
        let kept = self.0.kept.lock().unwrap();
        let session = kept.as_deref().map(Session::from_bytes).transpose();
        session.map_err(io::Error::other)
    }

    fn save(&self, session: Option<&Session>) -> io::Result<()> {
        assert!(*self.0.is_locked.lock().unwrap());
        if self.0.is_broken.load(Ordering::SeqCst) {
            return Err(io::Error::other("the drawer is broken"));
        }
        *self.0.kept.lock().unwrap() = session.map(Session::to_bytes);
        Ok(())
    }
}

fn person() -> Login {
    Login::password("ana@example.com", "correct horse")
}

async fn connect(plant: &Plant, login: Login) -> Client {
    soon(Client::connect(&plant.address, login)).await.unwrap()
}

#[tokio::test]
async fn a_token_that_is_refused_is_changed_for_another_once() {
    let plant = Plant::new().await;
    let client = plant.client().await;
    plant.answer(|asked| {
        let is_old = asked.uri.path() == ME && asked.token() == "access-1";
        let refused = error(ErrorCode::Unauthenticated, "it expired");
        is_old.then(|| protobuf(StatusCode::UNAUTHORIZED, &refused))
    });
    soon(client.account()).await.unwrap();
    let tokens: Vec<_> = plant
        .asked(ME)
        .iter()
        .map(|one| one.token().to_owned())
        .collect();
    assert_eq!(tokens, ["access-1", "access-2"]);

    plant.answer(|asked| {
        let refused = error(ErrorCode::Unauthenticated, "never");
        (asked.uri.path() == ME).then(|| protobuf(StatusCode::UNAUTHORIZED, &refused))
    });
    let refused = soon(client.account()).await.unwrap_err();
    assert_eq!(refused.code(), Some(ErrorCode::Unauthenticated));
    assert_eq!(plant.asked(ME).len(), 4);
}

#[tokio::test]
async fn many_at_once_ask_for_the_next_session_only_once() {
    let plant = Plant::new().await;
    plant.tokens_last(Duration::ZERO);
    let client = connect(&plant, person()).await;
    plant.tokens_last(Duration::from_secs(900));
    let all = (0..20).map(|_| {
        let client = client.clone();
        tokio::spawn(async move { client.account().await })
    });
    for one in all.collect::<Vec<_>>() {
        soon(one).await.unwrap().unwrap();
    }
    assert_eq!(plant.asked(REFRESH).len(), 1);
}

#[tokio::test]
async fn the_next_session_is_kept_although_nobody_waits_for_it() {
    let plant = Plant::new().await;
    plant.tokens_last(Duration::ZERO);
    let client = connect(&plant, person()).await;
    plant.tokens_last(Duration::from_secs(900));
    plant.answer(|asked| {
        if asked.uri.path() == REFRESH {
            std::thread::sleep(Duration::from_millis(200));
        }
        None
    });
    let waited = tokio::time::timeout(Duration::from_millis(50), client.account()).await;
    assert!(waited.is_err());
    soon(client.account()).await.unwrap();
    assert_eq!(plant.asked(REFRESH).len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn two_processes_share_a_session_without_using_a_token_twice() {
    let plant = Plant::new().await;
    let drawer = Drawer::default();
    plant.tokens_last(Duration::ZERO);
    let first = connect(&plant, person().keep_in(drawer.clone())).await;
    plant.tokens_last(Duration::from_secs(900));
    let second = connect(&plant, Login::kept_in(drawer.clone())).await;
    let (one, other) = tokio::join!(first.account(), second.account());
    one.unwrap();
    other.unwrap();
    assert_eq!(plant.asked(REFRESH).len(), 1);

    // Nobody can go on after logging out.
    soon(first.log_out()).await.unwrap();
    assert!(drawer.load().unwrap().is_none());
    let late = soon(Client::connect(&plant.address, Login::kept_in(drawer))).await;
    assert!(matches!(late, Err(Error::SessionEnded(_))));
}

#[tokio::test]
async fn a_session_that_cannot_be_kept_still_works_here() {
    let plant = Plant::new().await;
    let drawer = Drawer::default();
    plant.tokens_last(Duration::ZERO);
    let client = connect(&plant, person().keep_in(drawer.clone())).await;
    drawer.0.is_broken.store(true, Ordering::SeqCst);
    let failed = soon(client.account()).await;
    assert!(matches!(failed, Err(Error::Store(_))), "{failed:?}");
    drawer.0.is_broken.store(false, Ordering::SeqCst);
    plant.tokens_last(Duration::from_secs(900));
    soon(client.account()).await.unwrap();
    assert_eq!(plant.asked(REFRESH).len(), 2);
}

#[tokio::test]
async fn a_session_that_ended_needs_another_login() {
    let plant = Plant::new().await;
    plant.tokens_last(Duration::ZERO);
    let client = connect(&plant, person()).await;
    plant.answer(|asked| {
        let ended = error(ErrorCode::Unauthenticated, "the session ended");
        (asked.uri.path() == REFRESH).then(|| protobuf(StatusCode::UNAUTHORIZED, &ended))
    });
    let ended = soon(client.account()).await;
    assert!(matches!(ended, Err(Error::SessionEnded(_))), "{ended:?}");
}

#[tokio::test]
async fn a_new_password_gives_a_new_session() {
    let plant = Plant::new().await;
    let drawer = Drawer::default();
    let client = connect(&plant, person().keep_in(drawer.clone())).await;
    soon(client.change_password("correct horse", "battery staple"))
        .await
        .unwrap();
    soon(client.account()).await.unwrap();
    assert_eq!(plant.asked(ME)[0].token(), "access-2");

    // A wrong password is not a token that ended, so it is tried only once.
    plant.answer(|asked| {
        let wrong = wire::Error {
            target: Some(wire::error::Target::Field("old_password".to_owned())),
            ..error(ErrorCode::Unauthenticated, "it is not the password")
        };
        (asked.uri.path() == "/api/v1/auth/password")
            .then(|| protobuf(StatusCode::UNAUTHORIZED, &wrong))
    });
    let refused = soon(client.change_password("wrong", "other")).await;
    assert!(matches!(refused, Err(Error::Server(_))));
    assert_eq!(plant.asked("/api/v1/auth/password").len(), 2);
}

#[test]
fn what_was_kept_must_be_a_session() {
    assert!(Session::from_bytes(b"").is_err());
    assert!(Session::from_bytes(b"something else").is_err());
}

#[tokio::test]
async fn the_command_logs_in_with_the_code_of_the_page() {
    let plant = Plant::new().await;
    let started = wire::StartCommandLoginResponse {
        request: "7QK2-M4XD".to_owned(),
        secret: "cky_secret".to_owned(),
        ..Default::default()
    };
    plant.answer(move |asked| match asked.uri.path() {
        "/api/v1/auth/command" => {
            let asked: wire::StartCommandLoginRequest = asked.read();
            assert_eq!(asked.port, Some(53_682));
            Some(protobuf(StatusCode::OK, &started))
        }
        "/api/v1/auth/command/7QK2-M4XD/finish" => {
            let asked: wire::FinishCommandLoginRequest = asked.read();
            assert_eq!((&*asked.secret, &*asked.code), ("cky_secret", "K4T7-9QXM"));
            let finished = wire::FinishCommandLoginResponse {
                session: Some(wire::Session {
                    access_token: "access-9".to_owned(),
                    refresh_token: "refresh-9".to_owned(),
                    expires_us: micros(SystemTime::now() + Duration::from_secs(600)),
                    must_change_password: false,
                }),
                email: "ana@example.com".to_owned(),
            };
            Some(protobuf(StatusCode::OK, &finished))
        }
        _ => None,
    });
    let builder = Client::builder(&plant.address).is_cli();
    let login = soon(builder.start_command_login(Some(53_682)))
        .await
        .unwrap();
    assert_eq!(login.request(), "7QK2-M4XD");
    assert_eq!(login.page(), format!("{}/command/7QK2-M4XD", plant.address));
    assert!(!format!("{login:?}").contains("cky_secret"));
    let (email, login) = soon(login.finish(" K4T7-9QXM\n")).await.unwrap();
    assert_eq!(email, "ana@example.com");

    let drawer = Drawer::default();
    let client = connect(&plant, login.keep_in(drawer.clone())).await;
    soon(client.account()).await.unwrap();
    assert_eq!(plant.asked(ME)[0].token(), "access-9");
    let kept = drawer.load().unwrap().unwrap().to_bytes();
    assert!(kept.windows(9).any(|part| part == b"refresh-9"));
}
