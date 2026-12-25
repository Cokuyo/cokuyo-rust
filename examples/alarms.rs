//! Shows the alarms of a folder that need attention, each time they change.

mod common;

use std::error::Error;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let plant = common::connect().await?;
    let folder = std::env::args().nth(1).unwrap_or_else(|| "/".to_owned());
    let mut alarms = plant.follow_alarms(folder).await?;
    loop {
        let news = alarms.next().await?;
        for alarm in &news.changed {
            println!("{:?}: {}", alarm.priority, alarm.message);
        }
        for alarm in &news.gone {
            println!("Over: {}", alarm.message);
        }
        let note = if news.is_current {
            ""
        } else {
            " (no connection)"
        };
        println!("{} need attention{note}", alarms.list().len());
    }
}
