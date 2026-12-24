//! Following, when the connection is cut.

use std::time::{Duration, Instant};

use super::plant::{Line, Plant, current, error, missing, soon, value};
use crate::live::EVERY_MAX_WAITING;
use crate::wire::reply::Result as Answer;
use crate::wire::request::Body;
use crate::wire::server_message::Message as Sent;
use crate::wire::subscribe_request::Mode;
use crate::wire::{self, ErrorCode, GoodbyeReason};
use crate::{
    Client, Connection, Error, EveryNews, Following, FollowingEvery, Login, News, TreeNews,
};

const TEMPERATURE: &str = "/north/line1/temperature";

fn update(subscription: u32, changes: &[(u64, i64)]) -> Sent {
    let changes = changes.iter().map(|(id, data)| wire::Change {
        variable: *id,
        value: Some(value(*data)),
        ..Default::default()
    });
    Sent::Update(wire::Update {
        subscription,
        batch: None,
        changes: changes.collect(),
        removed: Vec::new(),
    })
}

fn batch(subscription: u32, seq: u64, more: bool, changes: &[(u64, i64)]) -> Sent {
    let Sent::Update(mut update) = update(subscription, changes) else {
        unreachable!();
    };
    update.batch = Some(wire::BatchInfo {
        seq,
        server_time_us: 1,
        more,
    });
    Sent::Update(update)
}

/// The value of the next news, and whether it is current.
async fn next(following: &mut Following) -> (Option<i64>, bool) {
    match soon(following.next()).await.unwrap() {
        News::Value {
            reading,
            is_current,
            ..
        } => (
            reading.value.and_then(|value| value.data.as_i64()),
            is_current,
        ),
        lost @ News::Lost { .. } => panic!("{lost:?}"),
    }
}

/// Follows a variable, whose id is 7 and has 20.
async fn follow(plant: &mut Plant, client: &Client) -> (Following, Line, u32) {
    let (following, (line, number)) = tokio::join!(client.follow([TEMPERATURE]), async {
        let (mut line, _) = plant.enter().await;
        let (id, request) = line.subscribe().await;
        assert_eq!(request.paths, [TEMPERATURE]);
        line.open(id, &[(7, 20)], 0).await;
        (line, request.subscription)
    });
    let mut following = following.unwrap();
    assert_eq!(next(&mut following).await, (Some(20), true));
    (following, line, number)
}

#[tokio::test]
async fn what_is_followed_survives_a_cut() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let (mut following, mut line, number) = follow(&mut plant, &client).await;
    line.say(update(number, &[(7, 21)])).await;
    assert_eq!(next(&mut following).await, (Some(21), true));
    assert!(matches!(client.connection(), Connection::Open));

    drop(line);
    assert_eq!(next(&mut following).await, (Some(21), false));
    assert!(matches!(client.connection(), Connection::Lost(_)));

    let (mut line, _) = plant.enter().await;
    let (id, request) = line.subscribe().await;
    // It may have moved meanwhile, so it is asked for by its id.
    assert_eq!((request.ids, request.paths.len()), (vec![7], 0));
    line.open(id, &[(7, 30)], 0).await;
    assert_eq!(next(&mut following).await, (Some(30), true));
}

#[tokio::test]
async fn a_slow_program_gets_only_the_last_value() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let (mut following, mut line, number) = follow(&mut plant, &client).await;
    for data in 0..1_000 {
        line.say(update(number, &[(7, data)])).await;
    }
    let reading = client.read([7]);
    let (read, ()) = tokio::join!(reading, async {
        let (id, _) = line.asked().await;
        let variables = vec![current(7, 999)];
        let answer = Answer::ReadValues(wire::ReadValuesResponse { variables });
        line.reply(id, answer).await;
    });
    read.unwrap();
    assert_eq!(next(&mut following).await, (Some(999), true));
}

#[tokio::test]
async fn the_interval_is_asked_for_each_time() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let following = client.follow([7]).interval(Duration::from_millis(500));
    let (following, _line) = tokio::join!(following, async {
        let (mut line, _) = plant.enter().await;
        line.subscribe().await;
        drop(line);
        let (mut line, _) = plant.enter().await;
        let (id, request) = line.subscribe().await;
        let latest = wire::Latest {
            interval_ms: Some(500),
        };
        assert_eq!(request.mode, Some(Mode::Latest(latest)));
        line.open(id, &[(7, 1)], 0).await;
        line
    });
    following.unwrap();
}

#[tokio::test]
async fn nothing_is_followed_when_a_variable_does_not_exist() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let (following, _line) = tokio::join!(client.follow(["/a", "/b"]), async {
        let (mut line, _) = plant.enter().await;
        let (id, request) = line.subscribe().await;
        let variables = vec![current(1, 1), missing()];
        let answer = wire::SubscribeResponse {
            variables,
            after_seq: 0,
        };
        line.reply(id, Answer::Subscribe(answer)).await;
        assert_eq!(line.unsubscribe().await, request.subscription);
        line
    });
    let Err(Error::Variables(refused)) = following else {
        panic!("it is followed");
    };
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].0, "/b".into());
    let nothing = soon(client.follow(Vec::<u64>::new())).await;
    assert!(matches!(nothing, Err(Error::Invalid(_))));
}

#[tokio::test]
async fn a_variable_that_is_removed_is_lost() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let (following, (mut line, number)) = tokio::join!(client.follow(["/a", "/b"]), async {
        let (mut line, _) = plant.enter().await;
        let (id, request) = line.subscribe().await;
        line.open(id, &[(1, 1), (2, 2)], 0).await;
        (line, request.subscription)
    });
    let mut following = following.unwrap();
    next(&mut following).await;
    next(&mut following).await;
    line.say(Sent::Update(wire::Update {
        subscription: number,
        removed: vec![1],
        ..Default::default()
    }))
    .await;
    let News::Lost { name, error, .. } = soon(following.next()).await.unwrap() else {
        panic!("it is not lost");
    };
    assert_eq!((name, error.code), ("/a".into(), ErrorCode::NotFound));

    // The other one was removed during a cut.
    drop(line);
    assert_eq!(next(&mut following).await, (Some(2), false));
    let (mut line, _) = plant.enter().await;
    let (id, request) = line.subscribe().await;
    assert_eq!(request.ids, [2]);
    let answer = wire::SubscribeResponse {
        variables: vec![missing()],
        after_seq: 0,
    };
    line.reply(id, Answer::Subscribe(answer)).await;
    let news = soon(following.next()).await.unwrap();
    assert!(matches!(news, News::Lost { .. }));
    let over = soon(following.next()).await;
    assert!(matches!(over, Err(Error::NothingLeft)));
}

#[tokio::test]
async fn many_variables_are_asked_for_in_parts() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let (following, _line) = tokio::join!(client.follow(1..=20_001_u64), async {
        let (mut line, _) = plant.enter().await;
        let (id, request) = line.subscribe().await;
        assert_eq!(request.ids.len(), 10_000);
        let values: Vec<_> = request.ids.iter().map(|id| (*id, 0)).collect();
        line.open(id, &values, 0).await;
        for size in [10_000, 1] {
            let (id, Body::AddVariables(add)) = line.asked().await else {
                panic!("it does not add variables");
            };
            assert_eq!(add.subscription, request.subscription);
            assert_eq!(add.ids.len(), size);
            let variables = add.ids.iter().map(|id| current(*id, 0)).collect();
            let answer = wire::AddVariablesResponse { variables };
            line.reply(id, Answer::AddVariables(answer)).await;
        }
        line
    });
    let mut following = following.unwrap();
    for _ in 0..20_001 {
        assert_eq!(next(&mut following).await, (Some(0), true));
    }
}

#[tokio::test]
async fn it_stops_when_nobody_follows() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let (following, mut line, number) = follow(&mut plant, &client).await;
    drop(following);
    assert_eq!(line.unsubscribe().await, number);
    // Nothing needs the connection, so it is not opened again.
    drop(line);
    assert!(plant.is_left_alone(Duration::from_millis(1_500)).await);
    assert!(matches!(client.connection(), Connection::Idle));

    let (following, mut line, _) = follow(&mut plant, &client).await;
    drop(client);
    drop(following);
    // It says so, or simply leaves.
    while line.hear().await.is_some() {}
}

/// Follows every change of a variable, whose id is 7.
async fn follow_every(plant: &mut Plant, client: &Client) -> (FollowingEvery, Line, u32) {
    let (following, (line, number)) = tokio::join!(client.follow_every([TEMPERATURE]), async {
        let (mut line, _) = plant.enter().await;
        let (id, request) = line.subscribe().await;
        assert_eq!(request.mode, Some(Mode::Every(wire::Every::default())));
        line.open(id, &[(7, 20)], 100).await;
        (line, request.subscription)
    });
    let mut following = following.unwrap();
    let EveryNews::Start(start) = soon(following.next()).await.unwrap() else {
        panic!("it does not begin with what there is");
    };
    assert_eq!((start.len(), start[0].1.id), (1, 7));
    assert_eq!(following.last_seq(), 100);
    (following, line, number)
}

async fn next_batch(following: &mut FollowingEvery) -> (u64, Vec<i64>) {
    match soon(following.next()).await.unwrap() {
        EveryNews::Batch(batch) => {
            let values = batch.changes.into_iter();
            let values = values.filter_map(|change| change.value?.data.as_i64());
            (batch.seq, values.collect())
        }
        other => panic!("it is not a batch: {other:?}"),
    }
}

async fn asked_after(line: &mut Line) -> (u64, u32, Option<u64>) {
    let (id, request) = line.subscribe().await;
    match request.mode {
        Some(Mode::Every(every)) => (id, request.subscription, every.after_seq),
        other => panic!("it is of another mode: {other:?}"),
    }
}

#[tokio::test]
async fn every_change_arrives_once_although_a_batch_is_cut() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let (mut following, mut line, number) = follow_every(&mut plant, &client).await;
    line.say(batch(number, 101, false, &[(7, 1)])).await;
    line.say(batch(number, 105, true, &[(7, 2)])).await;
    assert_eq!(next_batch(&mut following).await, (101, vec![1]));
    // Half of the batch is not a batch.
    drop(line);

    let (mut line, _) = plant.enter().await;
    let (id, number, after) = asked_after(&mut line).await;
    assert_eq!(after, Some(101));
    line.open(id, &[(7, 0)], 101).await;
    line.say(batch(number, 105, true, &[(7, 2)])).await;
    line.say(batch(number, 105, false, &[(7, 3)])).await;
    assert_eq!(next_batch(&mut following).await, (105, vec![2, 3]));
    assert_eq!(following.last_seq(), 105);

    line.say(Sent::Gap(wire::Gap {
        subscription: number,
        through_seq: 200,
    }))
    .await;
    let news = soon(following.next()).await.unwrap();
    assert!(matches!(news, EveryNews::Gap { through_seq: 200 }));
    drop(line);
    let (mut line, _) = plant.enter().await;
    assert_eq!(asked_after(&mut line).await.2, Some(200));
}

#[tokio::test]
async fn a_program_goes_on_where_it_was_before_it_stopped() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let (following, mut line) = tokio::join!(client.follow_every([7]).after(40), async {
        let (mut line, _) = plant.enter().await;
        let (id, number, after) = asked_after(&mut line).await;
        assert_eq!(after, Some(40));
        line.open(id, &[(7, 0)], 40).await;
        line.say(batch(number, 41, false, &[(7, 5)])).await;
        line
    });
    let mut following = following.unwrap();
    assert_eq!(following.last_seq(), 40);
    assert_eq!(next_batch(&mut following).await, (41, vec![5]));

    let (refused, ()) = tokio::join!(client.follow_every([7]).after(1_000), async {
        let (id, ..) = asked_after(&mut line).await;
        let never = error(ErrorCode::OutOfRange, "it never happened");
        line.reply(id, Answer::Error(never)).await;
    });
    assert_eq!(refused.err().unwrap().code(), Some(ErrorCode::OutOfRange));
}

#[tokio::test]
async fn a_slow_program_makes_the_server_wait_and_misses_nothing() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let (mut following, mut line, number) = follow_every(&mut plant, &client).await;
    let most = u64::try_from(EVERY_MAX_WAITING).unwrap();
    // The one too many is kept, and those that were on their way are not.
    let one = |number, seq: u64| batch(number, seq, false, &[(7, seq.try_into().unwrap())]);
    for seq in 101..=(101 + most + 10) {
        line.say(one(number, seq)).await;
    }
    assert_eq!(line.unsubscribe().await, number);
    for seq in 101..(101 + most / 2) {
        assert_eq!(next_batch(&mut following).await.0, seq);
    }
    let silent = tokio::time::timeout(Duration::from_millis(100), line.hear()).await;
    assert!(silent.is_err(), "it went on too early");
    next_batch(&mut following).await;
    let (id, number, after) = asked_after(&mut line).await;
    assert_eq!(after, Some(101 + most));
    line.open(id, &[(7, 0)], 101 + most).await;
    line.say(one(number, 102 + most)).await;
    for seq in (102 + most / 2)..=(102 + most) {
        assert_eq!(next_batch(&mut following).await.0, seq);
    }
}

#[tokio::test]
async fn a_server_that_stops_is_looked_for_at_once() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let (_following, mut line, _) = follow(&mut plant, &client).await;
    for reason in [
        GoodbyeReason::ShuttingDown,
        GoodbyeReason::PermissionsChanged,
    ] {
        let begun = Instant::now();
        line.goodbye(reason, None).await;
        let (next, _) = plant.enter().await;
        line = next;
        line.subscribe().await;
        if reason == GoodbyeReason::ShuttingDown {
            assert!(begun.elapsed() < Duration::from_millis(500));
        }
    }
}

#[tokio::test]
async fn a_token_that_ends_is_changed_before_and_after() {
    let mut plant = Plant::new().await;
    plant.tokens_last(Duration::from_secs(3));
    let client = plant.client().await;
    plant.tokens_last(Duration::from_secs(900));
    let (_following, mut line, _) = follow(&mut plant, &client).await;
    let (id, Body::RefreshSession(request)) = line.asked().await else {
        panic!("it does not bring another token");
    };
    assert_eq!(request.access_token, "access-2");
    let answer = wire::RefreshSessionResponse::default();
    line.reply(id, Answer::RefreshSession(answer)).await;

    line.goodbye(GoodbyeReason::TokenExpired, None).await;
    let (mut line, token) = plant.enter().await;
    assert_eq!(token, "access-3");
    line.goodbye(GoodbyeReason::Revoked, None).await;

    // Hello may be what finds it out.
    let mut line = plant.next_line().await;
    assert_eq!(line.hello().await, "access-4");
    let expired = error(ErrorCode::Unauthenticated, "it expired");
    line.goodbye(GoodbyeReason::Refused, Some(expired)).await;
    assert_eq!(plant.enter().await.1, "access-5");
}

#[tokio::test]
async fn a_session_that_ended_ends_what_is_followed() {
    let mut plant = Plant::new().await;
    let login = Login::password("ana@example.com", "correct horse");
    let client = soon(Client::connect(&plant.address, login)).await.unwrap();
    let (mut following, mut line, _) = follow(&mut plant, &client).await;
    plant.answer(|_| {
        let ended = error(ErrorCode::Unauthenticated, "the session was revoked");
        Some(super::plant::protobuf(
            axum::http::StatusCode::UNAUTHORIZED,
            &ended,
        ))
    });
    line.goodbye(GoodbyeReason::Revoked, None).await;
    assert_eq!(next(&mut following).await, (Some(20), false));
    for _ in 0..2 {
        let ended = soon(following.next()).await;
        assert!(matches!(ended, Err(Error::SessionEnded(_))), "{ended:?}");
    }
    let refused = soon(client.write("/pump/start", true)).await;
    assert!(matches!(refused, Err(Error::SessionEnded(_))));
}

#[tokio::test]
async fn a_server_that_says_nothing_is_taken_for_dead() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let reading = client.clone();
    let _reading = tokio::spawn(async move { reading.read([7]).await });
    let mut line = plant.next_line().await;
    line.hello().await;
    line.welcome(Duration::from_millis(100)).await;
    line.asked().await;
    for _ in 0..8 {
        line.say(Sent::Ping(wire::Ping {})).await;
        let pong = line.hear().await;
        assert!(matches!(pong, Some(wire::client_message::Message::Pong(_))));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let begun = Instant::now();
    let (_other, _) = plant.enter().await;
    assert!(begun.elapsed() > Duration::from_millis(200));
}

#[tokio::test]
async fn a_server_that_is_starting_is_waited_for() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let (following, _line) = tokio::join!(client.follow([7]), async {
        let mut line = plant.next_line().await;
        line.hello().await;
        let starting = error(ErrorCode::Unavailable, "the tenant is starting");
        line.goodbye(GoodbyeReason::Unavailable, Some(starting))
            .await;
        let (mut line, _) = plant.enter().await;
        let (id, _) = line.subscribe().await;
        let later = wire::Error {
            retryable: true,
            retry_after_ms: Some(50),
            ..error(ErrorCode::Unavailable, "not yet")
        };
        line.reply(id, Answer::Error(later)).await;
        line.unsubscribe().await;
        let (id, _) = line.subscribe().await;
        line.open(id, &[(7, 1)], 0).await;
        line
    });
    assert_eq!(next(&mut following.unwrap()).await, (Some(1), true));
}

#[tokio::test]
async fn following_begins_in_time_or_not_at_all() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let following = client.follow([7]).give_up_after(Duration::from_millis(300));
    let (following, mut line) = tokio::join!(following, async {
        let (mut line, _) = plant.enter().await;
        line.subscribe().await;
        line
    });
    assert!(matches!(following, Err(Error::Timeout)));
    // It opens late, when nobody wants it.
    line.open(1, &[(7, 1)], 0).await;
    line.unsubscribe().await;
}

#[tokio::test]
async fn the_folders_are_listed_again_after_a_cut() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    async fn open(line: &mut Line, folders: Vec<wire::FolderResult>) -> wire::SubscribeTreeRequest {
        let (id, Body::SubscribeTree(request)) = line.asked().await else {
            panic!("it does not follow the tree");
        };
        let answer = wire::SubscribeTreeResponse { folders };
        line.reply(id, Answer::SubscribeTree(answer)).await;
        request
    }
    let folder = |id| wire::FolderResult { id, error: None };
    let (following, (mut line, number)) =
        tokio::join!(client.follow_tree(["/", "/north"]), async {
            let (mut line, _) = plant.enter().await;
            let request = open(&mut line, vec![folder(None), folder(Some(5))]).await;
            (line, request.subscription)
        });
    let mut following = following.unwrap();
    let removed = |id| wire::TreeChange {
        change: Some(wire::tree_change::Change::FolderRemoved(id)),
    };
    let update = |subscription, id| {
        Sent::TreeUpdate(wire::TreeUpdate {
            subscription,
            batch: None,
            changes: vec![removed(id)],
        })
    };
    line.say(update(number, 9)).await;
    let news = soon(following.next()).await.unwrap();
    assert_eq!(news, TreeNews::Change(removed(9)));
    drop(line);

    let (mut line, _) = plant.enter().await;
    let request = open(&mut line, vec![folder(Some(5)), folder(None)]).await;
    assert_eq!(
        (request.ids, request.paths),
        (vec![5], vec!["/".to_owned()])
    );
    assert_eq!(soon(following.next()).await.unwrap(), TreeNews::ListAgain);
    line.say(update(request.subscription, 5)).await;
    soon(following.next()).await.unwrap();
    let news = soon(following.next()).await.unwrap();
    assert!(matches!(news, TreeNews::Lost { name, .. } if name == "/north".into()));
}
