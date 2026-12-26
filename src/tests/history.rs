//! What variables had in the past.

use std::time::{Duration, SystemTime};

use axum::body::Body;
use axum::response::{IntoResponse, Response};
use futures_util::{StreamExt, stream};

use super::plant::{Asked, Plant, error, ok, protobuf, soon};
use crate::wire::{self, ErrorCode};
use crate::{Data, Error, HistoryFormat, Quality, api};

const PATH: &str = "/api/v1/history";
const FILE: &str = "/api/v1/history/export";

fn query(asked: &Asked) -> Vec<(String, String)> {
    let url = reqwest::Url::parse(&format!("http://plant{}", asked.uri)).unwrap();
    url.query_pairs().into_owned().collect()
}

fn pairs(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    let pairs = pairs.iter();
    pairs
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect()
}

fn float(value: f64, time: i64) -> wire::Value {
    wire::Value {
        data: Some(Data::Float(value).into()),
        source_time_us: time,
        quality: wire::Quality::Good.into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn a_range_is_cut_into_intervals() {
    let plant = Plant::new().await;
    let client = plant.client().await;
    plant.answer(|asked| {
        let interval = wire::HistoryInterval {
            start_us: 1_000_000,
            end_us: 3_000_000,
            changes: 4,
            valued_us: 2_000_000,
            good_us: 1_000_000,
            average: Some(1.5),
            max: Some(Data::Float(2.0).into()),
            last: Some(Data::Float(1.0).into()),
            last_quality: wire::Quality::Bad.into(),
            last_reason: wire::Reason::Stale.into(),
            ..Default::default()
        };
        let answer = wire::ReadHistoryResponse {
            series: vec![wire::HistorySeries {
                variable: 7,
                path: "/north/speed".to_owned(),
                intervals: vec![interval],
                ..Default::default()
            }],
            interval: "1d".to_owned(),
            since_us: Some(1_000_000),
            gaps: vec![wire::HistoryGap {
                from_us: 0,
                to_us: 1,
            }],
            time_zone: "America/Bogota".to_owned(),
            ..Default::default()
        };
        (asked.uri.path() == PATH).then(|| ok(&answer))?
    });
    let to = SystemTime::UNIX_EPOCH + Duration::from_micros(1_797_654_600_000_001);
    let past = client
        .history(["/north/speed"], "2026-12-01")
        .until(to)
        .every("1d")
        .time_zone("America/Bogota");
    let past = soon(past).await.unwrap();
    assert_eq!(past.interval.as_deref(), Some("1d"));
    assert_eq!(past.gaps.len(), 1);
    let day = &past.series[0].intervals[0];
    assert_eq!(day.end, day.start + Duration::from_secs(2));
    assert_eq!((day.changes, day.average), (4, Some(1.5)));
    assert_eq!((&day.min, &day.max), (&None, &Some(Data::Float(2.0))));
    assert_eq!(day.quality, Quality::Bad(Some(crate::Reason::Stale)));

    let asked = &plant.asked(PATH)[0];
    let mut asked = query(asked);
    asked.sort();
    let expected = [
        ("from", "2026-12-01"),
        ("interval", "1d"),
        ("paths", "/north/speed"),
        ("time_zone", "America/Bogota"),
        ("to", "2026-12-19T04:30:00.000001Z"),
    ];
    assert_eq!(asked, pairs(&expected));
}

#[tokio::test]
async fn every_value_comes_in_pages_of_the_same_range() {
    let plant = Plant::new().await;
    let client = plant.client().await;
    plant.answer(|asked| {
        if asked.uri.path() != PATH {
            return None;
        }
        let is_second = asked.uri.query().unwrap_or_default().contains("cursor=two");
        ok(&wire::ReadHistoryResponse {
            series: vec![wire::HistorySeries {
                variable: 7,
                before: (!is_second).then(|| float(0.5, 0)),
                values: vec![float(if is_second { 2.0 } else { 1.0 }, 1_000_000)],
                ..Default::default()
            }],
            next_cursor: if is_second { "" } else { "two" }.to_owned(),
            from_us: 0,
            to_us: 9_000_000,
            ..Default::default()
        })
    });
    let mut pages = client.history([7], "2026-12-01").values();
    let mut found = Vec::new();
    while let Some(page) = soon(pages.next()).await.unwrap() {
        for series in page.series {
            let all = series.before.into_iter().chain(series.values);
            found.extend(all.filter_map(|value| value.data.as_f64()));
        }
    }
    assert_eq!(found, [0.5, 1.0, 2.0]);
    let asked = plant.asked(PATH);
    assert_eq!(asked.len(), 2);
    assert!(query(&asked[0]).contains(&pairs(&[("mode", "HISTORY_READ_MODE_RAW")])[0]));
    let mut second = query(&asked[1]);
    second.sort();
    let expected = [
        ("cursor", "two"),
        ("from", "1970-01-01T00:00:00.000000Z"),
        ("ids", "7"),
        ("mode", "HISTORY_READ_MODE_RAW"),
        ("to", "1970-01-01T00:00:09.000000Z"),
    ];
    assert_eq!(second, pairs(&expected));
}

fn file(parts: Vec<Result<&'static str, std::io::Error>>) -> Response {
    let body = Body::from_stream(stream::iter(parts).then(async |part| {
        // So that what was before it has already left.
        if part.is_err() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        part
    }));
    ([("content-type", "text/csv; charset=utf-8")], body).into_response()
}

#[tokio::test]
async fn a_file_that_is_cut_is_never_taken_for_whole() {
    let plant = Plant::new().await;
    let client = plant.client().await;
    let whole = |asked: &Asked| {
        let is_it = asked.uri.path() == FILE;
        is_it.then(|| file(vec![Ok("time,id\n"), Ok("1,7\n")]))
    };
    plant.answer(whole);
    let history = || client.history(["/a", "/b"], "2026-12-01").every("1h");
    let mut download = soon(history().download(HistoryFormat::Csv)).await.unwrap();
    let mut text = Vec::new();
    while let Some(part) = soon(download.next()).await.unwrap() {
        text.extend(part);
    }
    assert_eq!(text, b"time,id\n1,7\n");
    let asked = query(&plant.asked(FILE)[0]);
    assert!(asked.contains(&pairs(&[("format", "HISTORY_FORMAT_CSV")])[0]));
    assert!(asked.contains(&pairs(&[("paths", "/b")])[0]));

    plant.answer(|asked| {
        let cut = || Err(std::io::Error::other("the server stopped"));
        (asked.uri.path() == FILE).then(|| file(vec![Ok("time,id\n"), cut()]))
    });
    let mut download = soon(history().download(HistoryFormat::Csv)).await.unwrap();
    let ended = loop {
        match soon(download.next()).await {
            Ok(Some(_)) => {}
            ended => break ended,
        }
    };
    assert!(matches!(ended, Err(Error::NotConnected(_))), "{ended:?}");

    plant.answer(|_| {
        let error = error(ErrorCode::PermissionDenied, "no");
        Some(protobuf(axum::http::StatusCode::FORBIDDEN, &error))
    });
    let refused = soon(history().download(HistoryFormat::Parquet)).await;
    let refused = refused.expect_err("refused");
    assert_eq!(refused.code(), Some(ErrorCode::PermissionDenied));
}

#[tokio::test]
async fn the_administration_sees_how_the_history_is() {
    let plant = Plant::new().await;
    let client = plant.client().await;
    plant.answer(|asked| {
        let status = wire::GetHistoryStatusResponse {
            bytes: 5,
            ..Default::default()
        };
        (asked.uri.path() == "/api/v1/history/status").then(|| ok(&status))?
    });
    let request = api::GetHistoryStatusRequest {};
    let status = soon(client.api().get_history_status(request)).await;
    assert_eq!(status.unwrap().bytes, 5);
}

#[tokio::test]
async fn the_file_of_an_image_comes_whole() {
    let plant = Plant::new().await;
    let client = plant.client().await;
    plant.answer(|asked| {
        let is_it = asked.uri.path() == "/api/v1/graphics/7/file";
        is_it.then(|| file(vec![Ok("<svg"), Ok("/>")]))
    });
    let image = soon(client.api().get_graphic_file(7)).await.unwrap();
    assert_eq!(image, b"<svg/>");
    plant.answer(|_| {
        let error = error(ErrorCode::NotFound, "no");
        Some(protobuf(axum::http::StatusCode::NOT_FOUND, &error))
    });
    let refused = soon(client.api().get_graphic_file(7)).await;
    let refused = refused.expect_err("refused");
    assert_eq!(refused.code(), Some(ErrorCode::NotFound));
}
