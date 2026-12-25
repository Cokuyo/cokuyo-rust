//! What a driver publishes and takes, when the connection is cut.

use std::time::Duration;

use tokio::task::JoinHandle;

use super::plant::{Line, Plant, current, error, missing, soon, value};
use crate::wire::reading::Reading as Said;
use crate::wire::reply::Result as Answer;
use crate::wire::request::Body;
use crate::wire::server_message::Message as Sent;
use crate::wire::subscribe_request::Mode;
use crate::wire::{self, ErrorCode, GoodbyeReason};
use crate::{CommandNews, Connection, Data, Driver, Error, Quality, Reason, Target, VariableRef};

/// Publishes a value of variable 7 without waiting for the answer.
fn publish(driver: &Driver, value: i64) -> JoinHandle<Result<(), Error>> {
    let driver = driver.clone();
    tokio::spawn(async move { driver.publish(7, value).await })
}

/// The number and the value of what arrives, or its quality when it has no value.
async fn next(line: &mut Line) -> (u64, Result<Data, i32>) {
    let publish = line.publish().await;
    let reading = publish.integrations[0].readings[0].reading.clone();
    let said = match reading.unwrap() {
        Said::Value(value) => Ok(crate::Value::read(value).unwrap().data),
        Said::Quality(quality) => Err(quality.quality),
        Said::WriteResult(_) => panic!("it is the result of a write"),
    };
    (publish.number, said)
}

fn unavailable() -> wire::Error {
    wire::Error {
        retryable: true,
        retry_after_ms: Some(10),
        ..error(ErrorCode::Unavailable, "the disk does not answer")
    }
}

const GOOD: i32 = wire::Quality::Good as i32;

#[tokio::test]
async fn what_was_cut_is_sent_again_only_if_it_is_not_stored() {
    let mut plant = Plant::new().await;
    let driver = plant.driver().await;
    let mut line = plant.enter_driver(4).await;
    let mut published = Vec::new();
    for number in 5_u64..=8 {
        published.push(publish(&driver, number.cast_signed()));
        let (sent, value) = next(&mut line).await;
        assert_eq!((sent, value), (number, Ok(Data::Int(number.cast_signed()))));
    }
    line.stored(5).await;
    soon(published.remove(0)).await.unwrap().unwrap();
    drop(line);

    // It stored one more before the cut.
    let mut line = plant.enter_driver(6).await;
    soon(published.remove(0)).await.unwrap().unwrap();
    assert_eq!(
        next(&mut line).await,
        (7, Err(GOOD)),
        "the server marked it"
    );
    assert_eq!(next(&mut line).await, (8, Ok(Data::Int(7))));
    assert_eq!(next(&mut line).await, (9, Ok(Data::Int(8))));
    for number in 7..=9 {
        line.stored(number).await;
    }
    for published in published {
        soon(published).await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn one_that_is_refused_gives_its_number_to_the_next() {
    let mut plant = Plant::new().await;
    let driver = plant.driver().await;
    let mut line = plant.enter_driver(0).await;
    let mut published = Vec::new();
    for number in 1..=4 {
        published.push(publish(&driver, number));
        let _ = next(&mut line).await;
    }
    line.stored(1).await;
    line.not_stored(2, error(ErrorCode::PermissionDenied, "not in the table"))
        .await;
    line.not_stored(3, unavailable()).await;
    line.not_stored(4, unavailable()).await;
    assert_eq!(next(&mut line).await, (2, Ok(Data::Int(3))));
    assert_eq!(next(&mut line).await, (3, Ok(Data::Int(4))));
    // The disk fails now, and nothing is lost.
    line.not_stored(2, unavailable()).await;
    line.not_stored(3, unavailable()).await;
    assert_eq!(next(&mut line).await, (2, Ok(Data::Int(3))));
    assert_eq!(next(&mut line).await, (3, Ok(Data::Int(4))));
    line.stored(2).await;
    line.stored(3).await;
    let mut results = Vec::new();
    for published in published {
        results.push(soon(published).await.unwrap().map_err(|error| error.code()));
    }
    let denied = Err(Some(ErrorCode::PermissionDenied));
    assert_eq!(results, [Ok(()), denied, Ok(()), Ok(())]);
}

#[tokio::test]
async fn what_waits_too_long_says_whether_it_may_be_stored() {
    let mut plant = Plant::new().await;
    let driver = plant.driver().await;
    let mut line = plant.enter_driver(0).await;
    let wait = Duration::from_millis(200);
    let (unknown, _) = tokio::join!(driver.publish(7, 1).give_up_after(wait), next(&mut line));
    assert!(matches!(unknown, Err(Error::WriteUnknown)));
    let refused = async {
        let (number, _) = next(&mut line).await;
        line.not_stored(1, unavailable()).await;
        line.not_stored(number, unavailable()).await;
        loop {
            let (number, _) = next(&mut line).await;
            line.not_stored(number, unavailable()).await;
        }
    };
    let published = async { driver.publish(7, 2).give_up_after(wait).await };
    tokio::select! {
        () = refused => {}
        published = published => {
            assert_eq!(published.unwrap_err().code(), Some(ErrorCode::Unavailable));
        }
    }
    drop(line);
    while !matches!(driver.connection(), Connection::Lost(_)) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let not_sent = soon(driver.publish(7, 3).give_up_after(wait)).await;
    assert!(
        matches!(not_sent, Err(Error::NotConnected(_))),
        "{not_sent:?}"
    );
}

#[tokio::test]
async fn a_path_is_asked_once_and_again_when_its_variable_is_gone() {
    let mut plant = Plant::new().await;
    let driver = plant.driver().await;
    let mut line = plant.enter_driver(0).await;
    let read = async |line: &mut Line, results| match line.asked().await {
        (id, Body::ReadValues(request)) => {
            let answer = wire::ReadValuesResponse { variables: results };
            line.reply(id, Answer::ReadValues(answer)).await;
            request.paths
        }
        _ => panic!("it does not ask for the paths"),
    };
    let values = || [("/a", 1), ("/b", 2)];
    let bad = Quality::Bad(Some(Reason::DriverDisconnected));
    let first = async { driver.publish_all(values()).quality(bad).late().await };
    let (stored, ()) = tokio::join!(first, async {
        let paths = read(&mut line, vec![current(7, 0), current(8, 0)]).await;
        assert_eq!(paths, ["/a", "/b"]);
        let publish = line.publish().await;
        assert!(publish.backfill);
        let readings = &publish.integrations[0].readings;
        let ids: Vec<u64> = readings.iter().map(|reading| reading.variable).collect();
        assert_eq!(ids, [7, 8]);
        let Some(Said::Value(value)) = &readings[1].reading else {
            panic!("it has no value");
        };
        assert_eq!(value.quality(), wire::Quality::Bad);
        assert_eq!(value.reason(), Reason::DriverDisconnected);
        line.stored(1).await;
    });
    stored.unwrap();
    let (removed, ()) = tokio::join!(async { driver.publish_all(values()).await }, async {
        line.publish().await;
        line.say(Sent::Stored(wire::Stored {
            number: 2,
            seq: 1,
            unknown_variables: vec![8],
        }))
        .await;
    });
    let Err(Error::Server(removed)) = removed else {
        panic!("one was removed");
    };
    assert_eq!(removed.target, Some(Target::Path("/b".to_owned())));
    let (not_found, ()) = tokio::join!(async { driver.publish("/b", 1).await }, async {
        assert_eq!(read(&mut line, vec![missing()]).await, ["/b"]);
    });
    assert_eq!(not_found.unwrap_err().code(), Some(ErrorCode::NotFound));
}

#[tokio::test]
async fn commands_are_taken_answered_and_taken_again_after_a_cut() {
    let mut plant = Plant::new().await;
    let driver = plant.driver().await;
    let mut line = plant.enter_driver(0).await;
    let commands = async { driver.commands(["/target", "/other"]).await };
    let (commands, ()) = tokio::join!(commands, async {
        let (id, request) = line.subscribe().await;
        assert!(matches!(request.mode, Some(Mode::Commands(_))));
        line.open(id, &[(7, 0), (8, 0)], 3).await;
    });
    let mut commands = commands.unwrap();
    let order = |variable, data, write_id| wire::Change {
        variable,
        value: Some(value(data)),
        write_id,
        backfill: false,
    };
    let update = |seq, changes, removed| {
        Sent::Update(wire::Update {
            subscription: 1,
            batch: Some(wire::BatchInfo {
                seq,
                ..Default::default()
            }),
            changes,
            removed,
        })
    };
    let changes = vec![order(7, 30, Some(99)), order(7, 40, None)];
    line.say(update(4, changes, Vec::new())).await;
    let mut taken = async || match soon(commands.next()).await.unwrap() {
        CommandNews::Command(command) => command,
        lost => panic!("it is not a command: {lost:?}"),
    };
    let (first, second) = (taken().await, taken().await);
    assert_eq!(first.name, VariableRef::from("/target"));
    assert_eq!(first.value.data, Data::Int(30));
    let answered = tokio::spawn(first.applied());
    let result = async |line: &mut Line| {
        let publish = line.publish().await;
        match publish.integrations[0].readings[0].reading.clone() {
            Some(Said::WriteResult(result)) => (publish.number, result),
            other => panic!("it is not a result: {other:?}"),
        }
    };
    let (number, applied) = result(&mut line).await;
    assert_eq!((number, applied.write_id, applied.seq), (1, Some(99), 4));
    assert!(applied.applied);
    drop(line);

    let failed = tokio::spawn(second.failed("the arm is blocked"));
    let mut line = plant.enter_driver(0).await;
    let (id, again) = line.subscribe().await;
    assert_eq!(again.ids, [7, 8]);
    line.open(id, &[(7, 0), (8, 0)], 5).await;
    assert_eq!(result(&mut line).await, (1, applied), "it was not stored");
    let (number, refused) = result(&mut line).await;
    assert_eq!((number, refused.write_id), (2, None));
    assert_eq!(refused.failure, "the arm is blocked");
    line.stored(1).await;
    line.stored(2).await;
    soon(answered).await.unwrap().unwrap();
    soon(failed).await.unwrap().unwrap();

    line.say(update(6, Vec::new(), vec![7, 8])).await;
    for _ in 0..2 {
        let lost = soon(commands.next()).await.unwrap();
        assert!(matches!(lost, CommandNews::Lost { .. }));
    }
    assert!(matches!(
        soon(commands.next()).await,
        Err(Error::NothingLeft)
    ));
}

#[tokio::test]
async fn one_that_is_replaced_leaves_its_place() {
    let mut plant = Plant::new().await;
    let driver = plant.driver().await;
    let mut line = plant.enter_driver(0).await;
    let pending = publish(&driver, 1);
    let _ = next(&mut line).await;
    line.goodbye(GoodbyeReason::Replaced, None).await;
    let pending = soon(pending).await.unwrap();
    assert!(matches!(pending, Err(Error::WriteUnknown)));
    let later = soon(driver.publish(7, 2)).await;
    assert!(matches!(later, Err(Error::Replaced)));
    let connection = driver.connection();
    assert!(matches!(connection, Connection::Lost(Error::Replaced)));
    assert!(plant.is_left_alone(Duration::from_secs(2)).await);
}

#[tokio::test]
async fn one_whose_driver_is_disabled_waits_and_one_that_is_revoked_stops() {
    let mut plant = Plant::new().await;
    let driver = plant.driver().await;
    let mut line = plant.enter_driver(0).await;
    let stored = publish(&driver, 1);
    let _ = next(&mut line).await;
    line.stored(1).await;
    soon(stored).await.unwrap().unwrap();
    line.goodbye(GoodbyeReason::Unavailable, Some(unavailable()))
        .await;
    // It connects again by itself, with nothing to say but what it had given.
    let mut line = plant.enter_driver(1).await;
    assert_eq!(next(&mut line).await, (2, Err(GOOD)));
    plant.answer(|asked| {
        let refused = error(ErrorCode::Unauthenticated, "it was revoked");
        let is_login = asked.uri.path() == "/api/v1/auth/driver-login";
        is_login.then(|| super::plant::protobuf(axum::http::StatusCode::UNAUTHORIZED, &refused))
    });
    line.goodbye(GoodbyeReason::Revoked, None).await;
    // This one may leave just before the server says goodbye.
    soon(publish(&driver, 2)).await.unwrap().unwrap_err();
    let revoked = soon(publish(&driver, 3)).await.unwrap().unwrap_err();
    assert_eq!(revoked.code(), Some(ErrorCode::Unauthenticated));
    assert!(plant.is_left_alone(Duration::from_secs(2)).await);
}
