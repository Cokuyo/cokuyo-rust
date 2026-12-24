//! Writing and reading, when the connection is cut.

use std::time::{Duration, Instant};

use super::plant::{Line, Plant, current, error, missing, soon};
use crate::wire::reply::Result as Answer;
use crate::wire::request::Body;
use crate::wire::{self, ErrorCode};
use crate::{Client, Data, Error, Stored};

fn stored(seq: u64) -> Answer {
    Answer::WriteValues(wire::WriteValuesResponse {
        seq,
        already_stored: false,
    })
}

fn write(client: &Client, value: i64) -> tokio::task::JoinHandle<Result<Stored, Error>> {
    let client = client.clone();
    tokio::spawn(async move { client.write("/pump/speed", value).await })
}

async fn written(line: &mut Line) -> (u64, u64, Option<wire::data::Data>) {
    let (id, request) = line.write().await;
    let data = request.values[0].data.clone().unwrap().data;
    (id, request.write_id.unwrap(), data)
}

#[tokio::test]
async fn a_write_that_was_cut_is_sent_again_with_its_number_and_in_order() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let first = write(&client, 50);
    let (mut line, _) = plant.enter().await;
    let (_, number_of_first, _) = written(&mut line).await;
    let second = write(&client, 60);
    let (_, number_of_second, _) = written(&mut line).await;
    assert_ne!(number_of_first, number_of_second);
    drop(line);

    let (mut line, _) = plant.enter().await;
    for (number, value, seq) in [(number_of_first, 50, 7), (number_of_second, 60, 8)] {
        let (id, again, data) = written(&mut line).await;
        assert_eq!(again, number);
        assert_eq!(data, Some(wire::data::Data::IntValue(value)));
        line.reply(id, stored(seq)).await;
    }
    let first = soon(first).await.unwrap().unwrap();
    assert_eq!((first.seq, first.write_id), (7, number_of_first));
    assert_eq!(soon(second).await.unwrap().unwrap().seq, 8);
}

#[tokio::test]
async fn a_write_that_was_refused_is_not_sent_again() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let refused = write(&client, 50);
    let (mut line, _) = plant.enter().await;
    let (id, ..) = written(&mut line).await;
    let error = wire::Error {
        retryable: true,
        ..error(ErrorCode::Unavailable, "the disk does not answer")
    };
    line.reply(id, Answer::Error(error)).await;
    let refused = soon(refused).await.unwrap().unwrap_err();
    assert_eq!(refused.code(), Some(ErrorCode::Unavailable));
    let _next = write(&client, 60);
    let (_, _, data) = written(&mut line).await;
    assert_eq!(data, Some(wire::data::Data::IntValue(60)));
}

#[tokio::test]
async fn nobody_knows_of_a_write_without_an_answer() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let give_up = Duration::from_millis(300);
    let unanswered = client.write("/pump/start", true).give_up_after(give_up);
    let (result, line) = tokio::join!(unanswered, async {
        let (mut line, _) = plant.enter().await;
        line.write().await;
        line
    });
    assert!(matches!(result, Err(Error::WriteUnknown)), "{result:?}");
    drop(line);

    // The second time, a fault says nothing of the first.
    let cut = write(&client, 1);
    let (mut line, _) = plant.enter().await;
    line.write().await;
    drop(line);
    let (mut line, _) = plant.enter().await;
    let (id, _) = line.write().await;
    let fault = error(ErrorCode::Unavailable, "the server is starting");
    line.reply(id, Answer::Error(fault)).await;
    let cut = soon(cut).await.unwrap();
    assert!(matches!(cut, Err(Error::WriteUnknown)), "{cut:?}");
}

#[tokio::test]
async fn a_write_that_never_left_was_not_done() {
    let plant = Plant::new().await;
    let client = plant.client().await;
    drop(plant);
    let begun = Instant::now();
    let give_up = Duration::from_millis(300);
    let result = soon(client.write("/pump/start", true).give_up_after(give_up)).await;
    assert!(matches!(result, Err(Error::NotConnected(_))), "{result:?}");
    assert!(begun.elapsed() < Duration::from_secs(2));
    let endless = client.read([7]).give_up_after(Duration::MAX);
    let waiting = tokio::time::timeout(Duration::from_millis(50), endless).await;
    assert!(waiting.is_err());
    let too_long = Duration::from_secs(601);
    let result = soon(client.write("/pump/start", true).give_up_after(too_long)).await;
    assert!(matches!(result, Err(Error::Invalid(_))));
}

#[tokio::test]
async fn a_write_that_nobody_waits_for_is_not_sent_again() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let left = write(&client, 50);
    let (mut line, _) = plant.enter().await;
    written(&mut line).await;
    left.abort();
    assert!(left.await.is_err());
    drop(line);
    let _next = write(&client, 60);
    let (mut line, _) = plant.enter().await;
    let (_, _, data) = written(&mut line).await;
    assert_eq!(data, Some(wire::data::Data::IntValue(60)));
}

#[tokio::test]
async fn several_values_are_written_at_once() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let time = std::time::UNIX_EPOCH + Duration::from_secs(5);
    let values = [("/a", Data::from(1.5)), ("/b", "auto".into())];
    let writing = client.write_all(values).at(time);
    let (result, request) = tokio::join!(writing, async {
        let (mut line, _) = plant.enter().await;
        let (id, request) = line.write().await;
        line.reply(id, stored(3)).await;
        (line, request)
    });
    assert_eq!(result.unwrap().seq, 3);
    let (_line, request) = request;
    assert_eq!(request.values.len(), 2);
    assert!(
        request
            .values
            .iter()
            .all(|value| value.source_time_us == Some(5_000_000))
    );
}

#[tokio::test]
async fn a_read_is_asked_again_and_keeps_the_order() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let names = [crate::VariableRef::from("/a"), 2.into(), "/none".into()];
    let reading = client.read(names);
    let (read, _line) = tokio::join!(reading, async {
        let (mut line, _) = plant.enter().await;
        line.asked().await;
        drop(line);
        let (mut line, _) = plant.enter().await;
        let (id, Body::ReadValues(request)) = line.asked().await else {
            panic!("it is not a read");
        };
        assert_eq!((request.ids, request.paths.len()), (vec![2], 2));
        // First the ids and then the paths.
        let variables = vec![current(2, 20), current(1, 10), missing()];
        let answer = Answer::ReadValues(wire::ReadValuesResponse { variables });
        line.reply(id, answer).await;
        line
    });
    let read = read.unwrap();
    let ids: Vec<_> = read
        .iter()
        .map(|one| one.as_ref().map(|one| one.id).ok())
        .collect();
    assert_eq!(ids, [Some(1), Some(2), None]);
    let value = read[0].as_ref().unwrap().value.as_ref().unwrap();
    assert_eq!(
        (value.data.as_i64(), value.quality.is_good()),
        (Some(10), true)
    );
}

#[tokio::test]
async fn a_large_read_is_several_requests() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let (read, _line) = tokio::join!(client.read(1..=25_000_u64), async {
        let (mut line, _) = plant.enter().await;
        for size in [10_000, 10_000, 5_000] {
            let (id, Body::ReadValues(request)) = line.asked().await else {
                panic!("it is not a read");
            };
            assert_eq!(request.ids.len(), size);
            let variables = request.ids.iter().map(|id| current(*id, 0)).collect();
            let answer = Answer::ReadValues(wire::ReadValuesResponse { variables });
            line.reply(id, answer).await;
        }
        line
    });
    let read = read.unwrap();
    assert!(
        read.iter()
            .zip(1..)
            .all(|(one, id)| one.as_ref().unwrap().id == id)
    );
    assert_eq!(read.len(), 25_000);
}

#[tokio::test]
async fn only_so_many_requests_wait_at_the_same_time() {
    let mut plant = Plant::new().await;
    let client = plant.client().await;
    let writes: Vec<_> = (0..200).map(|value| write(&client, value)).collect();
    let (mut line, _) = plant.enter().await;
    let mut waiting = std::collections::VecDeque::new();
    for _ in 0..60 {
        waiting.push_back(line.write().await.0);
    }
    let silent = tokio::time::timeout(Duration::from_millis(200), line.hear()).await;
    assert!(silent.is_err(), "there were more");
    for done in 0..200 {
        let id = waiting.pop_front().unwrap();
        line.reply(id, stored(done + 1)).await;
        if done < 140 {
            waiting.push_back(line.write().await.0);
        }
    }
    for write in writes {
        soon(write).await.unwrap().unwrap();
    }
}
