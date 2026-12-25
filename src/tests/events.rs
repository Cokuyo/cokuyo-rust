//! What happened in the plant.

use std::time::Duration;

use axum::response::IntoResponse;

use super::plant::{Asked, Plant, error, ok, protobuf, soon};
use crate::wire::{self, ErrorCode};
use crate::{
    AlarmPriority, EventAuthorKind, EventCategory, EventChainProblemKind, EventJournal, EventPlace,
    HistoryFormat,
};

const PATH: &str = "/api/v1/events";
const FILE: &str = "/api/v1/events/export";
const CHECK: &str = "/api/v1/events/verification";

fn query(asked: &Asked) -> Vec<(String, String)> {
    let url = reqwest::Url::parse(&format!("http://plant{}", asked.uri)).unwrap();
    let mut pairs: Vec<_> = url.query_pairs().into_owned().collect();
    pairs.sort();
    pairs
}

fn pairs(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    let pairs = pairs.iter();
    pairs
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect()
}

fn write(number: u64) -> wire::Event {
    wire::Event {
        category: wire::EventCategory::Action.into(),
        kind: "write".to_owned(),
        time_us: 2_000_000,
        author: Some(wire::EventAuthor {
            kind: wire::EventAuthorKind::User.into(),
            id: Some(4),
            name: "Ana".to_owned(),
            place: wire::EventPlace::Web.into(),
            ..Default::default()
        }),
        path: "/north/speed".to_owned(),
        variable: Some(7),
        before: "20.5".to_owned(),
        after: "21.5".to_owned(),
        refused: Some(wire::ErrorCode::PermissionDenied.into()),
        journal: wire::EventJournal::Audit.into(),
        number,
        ..Default::default()
    }
}

#[tokio::test]
async fn a_search_says_what_it_wants_and_reads_who_did_what() {
    let plant = Plant::new().await;
    let client = plant.client().await;
    plant.answer(|asked| {
        let answer = wire::ReadEventsResponse {
            events: vec![write(9)],
            next_cursor: String::new(),
            time_zone: "UTC".to_owned(),
        };
        (asked.uri.path() == PATH).then(|| ok(&answer))?
    });
    let search = client
        .events()
        .since("2026-12-01")
        .until("2026-12-02")
        .time_zone("America/Bogota")
        .categories([EventCategory::Alarm, EventCategory::Action])
        .kinds(["write", "alarm_active"])
        .about("/north")
        .at_least(AlarmPriority::High)
        .by_account(4)
        .oldest_first()
        .limit(5);
    let found = soon(search).await.unwrap();
    assert_eq!(found.len(), 1);
    let event = &found[0];
    assert_eq!(event.category, EventCategory::Action);
    assert_eq!(event.author.kind, EventAuthorKind::User);
    assert_eq!(event.author.name.as_deref(), Some("Ana"));
    assert_eq!(event.author.place, EventPlace::Web);
    assert_eq!(event.author.address, None);
    assert_eq!(event.path.as_deref(), Some("/north/speed"));
    assert_eq!(event.before.as_deref(), Some("20.5"));
    assert_eq!(event.after.as_deref(), Some("21.5"));
    assert_eq!(event.details, None);
    assert_eq!(event.priority, None);
    assert_eq!(event.refused, Some(ErrorCode::PermissionDenied));
    assert_eq!((event.journal, event.number), (EventJournal::Audit, 9));

    let expected = [
        ("account", "4"),
        ("categories", "EVENT_CATEGORY_ACTION"),
        ("categories", "EVENT_CATEGORY_ALARM"),
        ("from", "2026-12-01"),
        ("kinds", "alarm_active"),
        ("kinds", "write"),
        ("min_priority", "ALARM_PRIORITY_HIGH"),
        ("order", "EVENT_ORDER_OLDEST_FIRST"),
        ("page_size", "5"),
        ("path", "/north"),
        ("time_zone", "America/Bogota"),
        ("to", "2026-12-02"),
    ];
    assert_eq!(query(&plant.asked(PATH)[0]), pairs(&expected));
}

/// Three pages of two events, with none in the second.
fn pages(asked: &Asked) -> Option<axum::response::Response> {
    if asked.uri.path() != PATH {
        return None;
    }
    let asked = asked.uri.query().unwrap_or_default();
    let (events, next) = if asked.contains("cursor=b") {
        (vec![write(2), write(1)], "")
    } else if asked.contains("cursor=a") {
        (Vec::new(), "b")
    } else {
        (vec![write(4), write(3)], "a")
    };
    ok(&wire::ReadEventsResponse {
        events,
        next_cursor: next.to_owned(),
        time_zone: "UTC".to_owned(),
    })
}

#[tokio::test]
async fn a_page_without_events_is_not_the_end() {
    let plant = Plant::new().await;
    let client = plant.client().await;
    plant.answer(pages);
    let found = soon(client.events()).await.unwrap();
    let numbers: Vec<_> = found.iter().map(|event| event.number).collect();
    assert_eq!(numbers, [4, 3, 2, 1]);
    let sizes = plant.asked(PATH).iter().map(query).collect::<Vec<_>>();
    assert_eq!(sizes[0], pairs(&[("page_size", "100")]));
    assert_eq!(sizes[2], pairs(&[("cursor", "b"), ("page_size", "98")]));

    let found = soon(client.events().limit(2)).await.unwrap();
    assert_eq!(found.len(), 2);
    assert_eq!(plant.asked(PATH).len(), 4, "it asks no more than it needs");

    let mut all = client.events().pages();
    let mut lengths = Vec::new();
    while let Some(page) = soon(all.next()).await.unwrap() {
        lengths.push(page.len());
    }
    assert_eq!(lengths, [2, 0, 2]);
}

#[tokio::test]
async fn the_events_come_as_a_file() {
    let plant = Plant::new().await;
    let client = plant.client().await;
    plant.answer(|asked| {
        let file = ([("content-type", "text/csv")], "time,kind\n").into_response();
        (asked.uri.path() == FILE).then_some(file)
    });
    let search = client.events().kinds(["login"]).by_integration(3);
    let mut file = soon(search.download(HistoryFormat::Csv)).await.unwrap();
    let mut text = Vec::new();
    while let Some(part) = soon(file.next()).await.unwrap() {
        text.extend(part);
    }
    assert_eq!(text, b"time,kind\n");
    let expected = [
        ("format", "HISTORY_FORMAT_CSV"),
        ("integration", "3"),
        ("kinds", "login"),
    ];
    assert_eq!(query(&plant.asked(FILE)[0]), pairs(&expected));
}

#[tokio::test]
async fn a_chain_is_checked_part_by_part_to_its_end() {
    let plant = Plant::new().await;
    let client = plant.client().await;
    plant.answer(|asked| {
        if asked.uri.path() != CHECK {
            return None;
        }
        let is_second = asked.uri.query().unwrap_or_default().contains("after=5_ab");
        ok(&wire::VerifyEventsResponse {
            after: if is_second { "5_ab" } else { "0_00" }.to_owned(),
            entries: if is_second { 2 } else { 5 },
            last: if is_second { "7_cd" } else { "5_ab" }.to_owned(),
            last_us: Some(1_000_000),
            complete: is_second,
            problem: None,
        })
    });
    let found = soon(client.verify_events(EventJournal::Audit)).await;
    let found = found.unwrap();
    assert_eq!((found.since.as_str(), found.entries), ("0_00", 7));
    assert_eq!(found.last, "7_cd");
    let second = std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(1);
    assert_eq!(found.last_time, Some(second));
    assert_eq!(found.problem, None);
    let asked = plant.asked(CHECK);
    let journal = ("journal", "EVENT_JOURNAL_AUDIT");
    assert_eq!(query(&asked[0]), pairs(&[journal]));
    assert_eq!(query(&asked[1]), pairs(&[("after", "5_ab"), journal]));

    plant.answer(|asked| {
        let answer = wire::VerifyEventsResponse {
            entries: 3,
            last: "3_ab".to_owned(),
            problem: Some(wire::EventChainProblem {
                kind: wire::EventChainProblemKind::Changed.into(),
                first: 4,
                last: 4,
                message: "changed".to_owned(),
            }),
            ..Default::default()
        };
        (asked.uri.path() == CHECK).then(|| ok(&answer))?
    });
    let check = client.verify_events(EventJournal::Audit).since("1_ab");
    let problem = soon(check).await.unwrap().problem.expect("one");
    assert_eq!(problem.kind, EventChainProblemKind::Changed);
    assert_eq!((problem.first, problem.last), (4, 4));

    plant.answer(|_| {
        let error = error(ErrorCode::PermissionDenied, "no");
        Some(protobuf(axum::http::StatusCode::FORBIDDEN, &error))
    });
    let refused = soon(client.verify_events(EventJournal::Audit)).await;
    let code = refused.expect_err("refused").code();
    assert_eq!(code, Some(ErrorCode::PermissionDenied));
}
