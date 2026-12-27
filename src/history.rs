//! What variables had in the past.

use std::time::{Duration, SystemTime};

use futures_util::future::BoxFuture;

use crate::client::Client;
use crate::error::Error;
use crate::rest::{Body, Paged};
use crate::value::{Data, Quality, Value, VariableRef, micros, time};
use crate::wire;

pub use crate::wire::HistoryFormat;

/// A moment of the history, as a program gives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Moment {
    /// A moment in time.
    Time(SystemTime),
    /// A text as in RFC 3339, such as `2026-12-19T14:30:00Z`. Without the `Z` or
    /// its offset, as in `2026-12-19T14:30` or `2026-12-19`, it is of the time zone
    /// of the plant.
    Text(String),
}

impl From<SystemTime> for Moment {
    fn from(time: SystemTime) -> Self {
        Self::Time(time)
    }
}

impl From<&str> for Moment {
    fn from(text: &str) -> Self {
        Self::Text(text.to_owned())
    }
}

impl From<String> for Moment {
    fn from(text: String) -> Self {
        Self::Text(text)
    }
}

impl Moment {
    pub(crate) fn into_text(self) -> String {
        match self {
            Self::Time(time) => in_utc(micros(time)),
            Self::Text(text) => text,
        }
    }
}

/// A time of the protocol as in RFC 3339.
fn in_utc(micros: i64) -> String {
    const SECOND: i64 = 1_000_000;
    const DAY: i64 = 86_400 * SECOND;
    let (day, rest) = (micros.div_euclid(DAY), micros.rem_euclid(DAY));
    // The calendar repeats every 400 years, which are counted here from March, so
    // that the day of a leap year is the last one.
    let day = day + 719_468;
    let (era, day) = (day.div_euclid(146_097), day.rem_euclid(146_097));
    let year = (day - day / 1_460 + day / 36_524 - day / 146_096) / 365;
    let day = day - (365 * year + year / 4 - year / 100);
    let month = (5 * day + 2) / 153;
    let day = day - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    let year = year + era * 400 + i64::from(month <= 2);
    let (seconds, part) = (rest / SECOND, rest % SECOND);
    let (hour, minute, second) = (seconds / 3_600, seconds / 60 % 60, seconds % 60);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{part:06}Z")
}

/// What some variables did in a time range.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Past {
    /// One for each variable: first those named by id and then those named by path,
    /// each in the order of the program.
    pub series: Vec<HistorySeries>,
    /// How long each interval is, such as `15m`, if there is any.
    pub interval: Option<String>,
    /// From when there is history as detailed as this one, when that is after the
    /// start of the range.
    pub since: Option<SystemTime>,
    /// The times in which the server could not keep the history. What the variables
    /// show in them is not to be trusted.
    pub gaps: Vec<HistoryGap>,
    /// The first moment that was read.
    pub from: SystemTime,
    /// The moment after the last one.
    pub to: SystemTime,
    /// The time zone of the days, such as `America/Bogota`.
    pub time_zone: String,
}

/// What one variable did.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct HistorySeries {
    /// The id of the variable.
    pub id: u64,
    /// Its path now.
    pub path: String,
    /// The value that it had when the range starts, or the first that is known when
    /// its history starts later. Only with `values`, and in the first page.
    pub before: Option<Value>,
    /// The values that it took, in order. Each one holds until the next.
    pub values: Vec<Value>,
    /// Or what it did in each interval in which it had some value, in order.
    pub intervals: Vec<HistoryInterval>,
}

/// What a variable did in one interval. The first and the last one are whole, even
/// if the range starts or ends inside them.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct HistoryInterval {
    /// When it starts.
    pub start: SystemTime,
    /// When it ends, which is when the next one starts.
    pub end: SystemTime,
    /// How many values the variable took in it.
    pub changes: u64,
    /// For how long it had a value that can be used: not a bad one.
    pub valued: Duration,
    /// For how long its quality was good.
    pub good: Duration,
    /// The average of a number over `valued`, by how long it had each value, or the
    /// share of that time that a boolean was true.
    pub average: Option<f64>,
    /// The lowest value of a number.
    pub min: Option<Data>,
    /// The highest value of a number.
    pub max: Option<Data>,
    /// The value at the end, or now. `None` when it is of a type that this version
    /// does not know.
    pub last: Option<Data>,
    /// The quality at the end, or now.
    pub quality: Quality,
}

/// A time in which the server could not keep the history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct HistoryGap {
    /// The last moment that is known before it.
    pub from: SystemTime,
    /// The first one that is known after it.
    pub to: SystemTime,
}

impl Past {
    fn read(answer: wire::ReadHistoryResponse) -> Self {
        let gaps = answer.gaps.into_iter().map(|gap| HistoryGap {
            from: time(gap.from_us),
            to: time(gap.to_us),
        });
        Self {
            series: answer.series.into_iter().map(HistorySeries::read).collect(),
            interval: Some(answer.interval).filter(|length| !length.is_empty()),
            since: answer.since_us.map(time),
            gaps: gaps.collect(),
            from: time(answer.from_us),
            to: time(answer.to_us),
            time_zone: answer.time_zone,
        }
    }
}

impl HistorySeries {
    fn read(series: wire::HistorySeries) -> Self {
        Self {
            id: series.variable,
            path: series.path,
            before: series.before.and_then(Value::read),
            values: series.values.into_iter().filter_map(Value::read).collect(),
            intervals: series
                .intervals
                .into_iter()
                .map(HistoryInterval::read)
                .collect(),
        }
    }
}

impl HistoryInterval {
    fn read(interval: wire::HistoryInterval) -> Self {
        let lasting = |micros: i64| Duration::from_micros(u64::try_from(micros).unwrap_or(0));
        Self {
            start: time(interval.start_us),
            end: time(interval.end_us),
            changes: interval.changes,
            valued: lasting(interval.valued_us),
            good: lasting(interval.good_us),
            average: interval.average,
            min: interval.min.and_then(Data::read),
            max: interval.max.and_then(Data::read),
            last: interval.last.and_then(Data::read),
            quality: Quality::read(interval.last_quality, interval.last_reason),
        }
    }
}

/// What [`Client::history`] is about to ask.
///
/// When it is awaited, it gives what a chart needs: each value of the variables that
/// have few, and intervals of the others. With [`every`](Self::every), it gives
/// intervals of that length. [`values`](Self::values) gives each value, however many
/// there are, and [`download`](Self::download) a file.
#[must_use = "it does nothing until it is awaited"]
pub struct History<'a> {
    client: &'a Client,
    request: wire::ReadHistoryRequest,
}

impl<'a> History<'a> {
    pub(crate) fn new(client: &'a Client, variables: Vec<VariableRef>, from: Moment) -> Self {
        let mut request = wire::ReadHistoryRequest {
            from: from.into_text(),
            ..Default::default()
        };
        for variable in variables {
            match variable {
                VariableRef::Id(id) => request.ids.push(id),
                VariableRef::Path(path) => request.paths.push(path.to_string()),
            }
        }
        Self { client, request }
    }

    /// The moment after the last one. It is now unless it is given.
    pub fn until(mut self, to: impl Into<Moment>) -> Self {
        self.request.to = to.into().into_text();
        self
    }

    /// Cuts the range into intervals: seconds, minutes or hours that divide a day
    /// exactly, such as `10s`, `15m` or `6h`, or one of `1d`, `1w`, `1mo` and `1y`.
    pub fn every(mut self, interval: impl Into<String>) -> Self {
        self.request.interval = interval.into();
        self
    }

    /// How many points of each variable a chart can show, such as its width in
    /// pixels: 1,000 unless it is given, and 10,000 at most.
    pub fn points(mut self, points: u32) -> Self {
        self.request.max_points = points;
        self
    }

    /// The time zone that says when each day starts, and of the moments that do not
    /// say theirs, such as `America/Bogota`. It is that of the plant unless it is
    /// given.
    pub fn time_zone(mut self, name: impl Into<String>) -> Self {
        self.request.time_zone = name.into();
        self
    }

    /// Every value, in pages. They come by days of UTC, and in each day by variables,
    /// so those of one variable are always in order.
    pub fn values(self) -> HistoryValues {
        let request = wire::ReadHistoryRequest {
            mode: wire::HistoryReadMode::Raw.into(),
            interval: String::new(),
            max_points: 0,
            ..self.request
        };
        HistoryValues {
            client: self.client.clone(),
            next: Some(request),
        }
    }

    /// Downloads every value, or the intervals of [`every`](Self::every), as one file
    /// of any size. It leaves an entry in the audit trail.
    ///
    /// What each column has is in the
    /// [definitions of the protocol](https://github.com/LiRAYS-Automation/lirays-proto).
    ///
    /// # Errors
    ///
    /// Why the server refused it, or why it could not be asked.
    pub async fn download(self, format: HistoryFormat) -> Result<HistoryFile, Error> {
        let request = wire::ExportHistoryRequest {
            ids: self.request.ids,
            paths: self.request.paths,
            from: self.request.from,
            to: self.request.to,
            interval: self.request.interval,
            time_zone: self.request.time_zone,
            format: format.into(),
        };
        Ok(HistoryFile::new(
            self.client.auth().download(&request).await?,
        ))
    }
}

impl<'a> IntoFuture for History<'a> {
    type Output = Result<Past, Error>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let answer = self.client.auth().call(&self.request).await?;
            Ok(Past::read(answer))
        })
    }
}

/// Every value of some variables, page by page. It comes from [`History::values`].
#[must_use = "it does nothing until its pages are asked for"]
pub struct HistoryValues {
    client: Client,
    /// `None` after the last page.
    next: Option<wire::ReadHistoryRequest>,
}

impl HistoryValues {
    /// The next page, or `None` after the last one. A page may have no values of some
    /// variables.
    ///
    /// # Errors
    ///
    /// Why the server refused it, or why it could not be asked. The same page may be
    /// asked again.
    pub async fn next(&mut self) -> Result<Option<Past>, Error> {
        let Some(request) = &mut self.next else {
            return Ok(None);
        };
        let answer = self.client.auth().call(request).await?;
        match wire::ReadHistoryRequest::next_of(&answer) {
            "" => self.next = None,
            cursor => {
                // Every page is of the same range, also when it ends now.
                request.from = in_utc(answer.from_us);
                request.to = in_utc(answer.to_us);
                let cursor = cursor.to_owned();
                request.go_to(cursor);
            }
        }
        Ok(Some(Past::read(answer)))
    }
}

/// A file that is being downloaded. It comes from [`History::download`],
/// [`Events::download`](crate::Events::download) and
/// [`Api::export_tenant`](crate::api::Api::export_tenant).
pub struct HistoryFile {
    body: Body,
}

impl HistoryFile {
    pub(crate) const fn new(body: Body) -> Self {
        Self { body }
    }

    /// The next part of the file, or `None` at its end. Until then, the file is not
    /// whole.
    ///
    /// # Errors
    ///
    /// When the connection is lost, or the server could not go on. The file has to be
    /// downloaded again.
    pub async fn next(&mut self) -> Result<Option<Vec<u8>>, Error> {
        self.body.next().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_time_is_written_as_in_the_calendar() {
        for (seconds, text) in [
            (0, "1970-01-01T00:00:00.000000Z"),
            (-1, "1969-12-31T23:59:59.000000Z"),
            (951_782_399, "2000-02-28T23:59:59.000000Z"),
            (951_782_400, "2000-02-29T00:00:00.000000Z"),
            (951_868_800, "2000-03-01T00:00:00.000000Z"),
            (1_798_761_599, "2026-12-31T23:59:59.000000Z"),
            (1_798_761_600, "2027-01-01T00:00:00.000000Z"),
            (4_107_542_400, "2100-03-01T00:00:00.000000Z"),
        ] {
            assert_eq!(in_utc(seconds * 1_000_000), text);
        }
        assert_eq!(in_utc(1_500_001), "1970-01-01T00:00:01.500001Z");
    }
}
