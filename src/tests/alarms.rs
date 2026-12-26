//! The alarms, when the connection is cut.

use std::time::Duration;

use super::plant::{Line, Plant, error, soon, value};
use crate::wire::act_on_alarms_request::Action;
use crate::wire::reply::Result as Answer;
use crate::wire::request::Body;
use crate::wire::server_message::Message as Sent;
use crate::wire::{self, ErrorCode};
use crate::{Acted, AlarmPriority, Client, Error, FollowingAlarms, SeenAlarm};

/// An alarm that is active since a batch.
fn active(id: u64, priority: AlarmPriority, seq: u64) -> wire::ActiveAlarm {
    wire::ActiveAlarm {
        alarm: id,
        path: format!("/north/{id}"),
        priority: priority.into(),
        activation: Some(wire::AlarmActivation {
            seq,
            value: Some(value(90)),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn high(id: u64, seq: u64) -> wire::ActiveAlarm {
    active(id, AlarmPriority::High, seq)
}

fn acknowledged(mut alarm: wire::ActiveAlarm) -> wire::ActiveAlarm {
    if let Some(activation) = &mut alarm.activation {
        activation.acknowledged = Some(wire::AlarmAcknowledgement {
            by: Some(wire::EventAuthor {
                name: "Ana".to_owned(),
                ..Default::default()
            }),
            comment: "on my way".to_owned(),
        });
    }
    alarm
}

fn update(subscription: u32, changed: &[wire::ActiveAlarm], removed: &[u64]) -> wire::AlarmUpdate {
    wire::AlarmUpdate {
        subscription,
        changed: changed.to_vec(),
        removed: removed.to_vec(),
        ..Default::default()
    }
}

/// Opens the subscription of the next connection.
async fn open(plant: &mut Plant) -> (Line, wire::SubscribeAlarmsRequest) {
    let (mut line, _) = plant.enter().await;
    let (id, body) = line.asked().await;
    let Body::SubscribeAlarms(request) = body else {
        panic!("it does not follow the alarms");
    };
    let answer = Answer::SubscribeAlarms(wire::SubscribeAlarmsResponse::default());
    line.reply(id, answer).await;
    (line, request)
}

async fn follow(plant: &mut Plant, client: &Client) -> (FollowingAlarms, Line, u32) {
    let (following, (line, request)) = tokio::join!(client.follow_alarms("/north"), open(plant));
    (following.unwrap(), line, request.subscription)
}

fn ids(following: &FollowingAlarms) -> Vec<u64> {
    following.list().iter().map(|alarm| alarm.id).collect()
}

#[tokio::test]
async fn the_list_is_given_whole_and_then_what_changes() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let (mut following, mut line, number) = follow(&mut plant, &client).await;
    let part = wire::AlarmUpdate {
        more: true,
        ..update(number, &[acknowledged(high(1, 5)), high(2, 6)], &[])
    };
    line.say(Sent::AlarmUpdate(part)).await;
    let news = tokio::time::timeout(Duration::from_millis(100), following.next());
    assert!(news.await.is_err(), "the list is not whole yet");
    let rest = [active(3, AlarmPriority::Critical, 4), high(4, 9)];
    line.say(Sent::AlarmUpdate(update(number, &rest, &[])))
        .await;
    let news = soon(following.next()).await.unwrap();
    assert!(news.is_current && news.gone.is_empty());
    assert_eq!(news.changed.len(), 4);
    assert_eq!(ids(&following), [3, 4, 2, 1]);

    line.say(Sent::AlarmUpdate(update(number, &[high(2, 20)], &[3])))
        .await;
    let news = soon(following.next()).await.unwrap();
    assert_eq!(news.changed[0].activation.as_ref().unwrap().seq, 20);
    assert_eq!(news.gone[0].path, "/north/3");
    assert_eq!(ids(&following), [2, 4, 1]);
    let last = following.list()[2].clone();
    assert!(last.is_active() && !last.is_unacknowledged());
    let by = last.activation.unwrap().acknowledged.unwrap();
    assert_eq!(by.by.name.as_deref(), Some("Ana"));
    assert_eq!(by.comment.as_deref(), Some("on my way"));
}

#[tokio::test]
async fn after_a_cut_only_what_is_different_is_told() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let (mut following, mut line, number) = follow(&mut plant, &client).await;
    let list = [high(1, 5), high(2, 6), high(3, 7)];
    line.say(Sent::AlarmUpdate(update(number, &list, &[])))
        .await;
    soon(following.next()).await.unwrap();
    drop(line);
    let news = soon(following.next()).await.unwrap();
    assert!(!news.is_current && news.changed.is_empty() && news.gone.is_empty());
    assert!(!following.is_current());
    assert_eq!(ids(&following).len(), 3, "what was known stays");

    let (mut line, request) = open(&mut plant).await;
    let list = [high(1, 5), acknowledged(high(3, 7)), high(4, 8)];
    let number = request.subscription;
    line.say(Sent::AlarmUpdate(update(number, &list, &[])))
        .await;
    let news = soon(following.next()).await.unwrap();
    assert!(news.is_current);
    let changed: Vec<_> = news.changed.iter().map(|alarm| alarm.id).collect();
    assert_eq!(changed, [4, 3]);
    assert_eq!(news.gone.len(), 1);
    assert_eq!(ids(&following), [4, 1, 3]);

    let over = wire::AlarmUpdate {
        folder_removed: true,
        ..update(number, &[], &[])
    };
    line.say(Sent::AlarmUpdate(over)).await;
    let news = soon(following.next()).await.unwrap();
    assert_eq!(news.gone.len(), 3);
    let end = soon(following.next()).await;
    assert!(matches!(end, Err(Error::NothingLeft)));
}

#[tokio::test]
async fn a_slow_program_gets_how_it_is_at_the_end() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let followed = client
        .follow_alarms(12)
        .at_least(AlarmPriority::Medium)
        .with_hidden();
    let (following, (mut line, request)) = tokio::join!(followed, open(&mut plant));
    let mut following = following.unwrap();
    let folder = request.folder.unwrap().folder;
    assert_eq!(folder, Some(wire::folder_ref::Folder::Id(12)));
    assert_eq!(request.min_priority, i32::from(AlarmPriority::Medium));
    assert!(request.include_hidden);
    let number = request.subscription;
    line.say(Sent::AlarmUpdate(update(number, &[], &[]))).await;
    assert!(soon(following.next()).await.unwrap().changed.is_empty());
    for seq in 1..=500 {
        line.say(Sent::AlarmUpdate(update(number, &[high(1, seq)], &[])))
            .await;
        line.say(Sent::AlarmUpdate(update(number, &[], &[1]))).await;
    }
    line.say(Sent::AlarmUpdate(update(number, &[high(2, 501)], &[])))
        .await;
    // The answer comes after all of that.
    let (read, ()) = tokio::join!(client.read([7]), async {
        let (id, _) = line.asked().await;
        let variables = vec![super::plant::current(7, 1)];
        let answer = wire::ReadValuesResponse { variables };
        line.reply(id, Answer::ReadValues(answer)).await;
    });
    read.unwrap();
    let news = soon(following.next()).await.unwrap();
    assert_eq!((news.changed.len(), news.gone.len()), (1, 0));
    assert_eq!(ids(&following), [2]);
}

async fn action(line: &mut Line) -> (u64, Action) {
    match line.asked().await {
        (id, Body::ActOnAlarms(request)) => (id, request.action.unwrap()),
        _ => panic!("nothing is asked of the alarms"),
    }
}

fn acted(results: Vec<wire::AlarmActionResult>) -> Answer {
    Answer::ActOnAlarms(wire::ActOnAlarmsResponse { seq: 9, results })
}

#[tokio::test]
async fn what_is_asked_of_the_alarms_is_asked_again_after_a_cut() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let seen = [
        SeenAlarm { alarm: 1, seq: 5 },
        SeenAlarm { alarm: 2, seq: 6 },
        SeenAlarm { alarm: 3, seq: 7 },
    ];
    let acknowledge = client.acknowledge(seen).comment("On my way");
    let (done, mut line) = tokio::join!(acknowledge, async {
        let (mut line, _) = plant.enter().await;
        let (_, first) = action(&mut line).await;
        drop(line);
        let (mut line, _) = plant.enter().await;
        let (id, again) = action(&mut line).await;
        assert_eq!(again, first);
        let expected = wire::AcknowledgeAlarms {
            alarms: seen.to_vec(),
            comment: Some("On my way".to_owned()),
        };
        assert_eq!(again, Action::Acknowledge(expected));
        let conflict = error(ErrorCode::Conflict, "it is active again");
        let results = vec![
            wire::AlarmActionResult::default(),
            wire::AlarmActionResult {
                already_done: true,
                ..Default::default()
            },
            wire::AlarmActionResult {
                error: Some(conflict),
                already_done: false,
            },
        ];
        line.reply(id, acted(results)).await;
        line
    });
    let done = done.unwrap();
    assert_eq!(done[..2], [Ok(Acted::Now), Ok(Acted::Before)]);
    assert_eq!(done[2].as_ref().unwrap_err().code, ErrorCode::Conflict);

    let shelve = client.shelve([4, 5], Duration::from_secs(60), "Cleaning");
    let (done, ()) = tokio::join!(shelve, async {
        let (id, asked) = action(&mut line).await;
        let expected = wire::ShelveAlarms {
            alarms: vec![4, 5],
            duration_ms: 60_000,
            reason: "Cleaning".to_owned(),
        };
        assert_eq!(asked, Action::Shelve(expected));
        line.reply(id, acted(vec![wire::AlarmActionResult::default()]))
            .await;
    });
    assert!(
        matches!(done, Err(Error::NotUnderstood(_))),
        "one is missing"
    );

    let patience = Duration::from_millis(200);
    let unshelve = client.unshelve([4]).give_up_after(patience);
    let (done, ()) = tokio::join!(unshelve, async {
        action(&mut line).await;
    });
    assert!(matches!(done, Err(Error::WriteUnknown)));
    assert_eq!(client.put_back_in_service([]).await.unwrap(), []);
    let many = client.take_out_of_service(0..10_001, "Repair").await;
    assert!(matches!(many, Err(Error::Invalid(_))));
}
