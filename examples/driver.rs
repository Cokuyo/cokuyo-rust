//! A simulated oven, as a driver of your own.

mod common;

use std::error::Error;
use std::time::Duration;

use cokuyo::CommandNews;
use tokio::time::{interval, timeout};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let folder = std::env::args().nth(1).ok_or("give the path of a folder")?;
    let (temperature, target) = (format!("{folder}/temperature"), format!("{folder}/target"));
    let oven = common::builder()?.connect_driver(common::token()?).await?;
    let mut commands = oven.commands([&target]).await?;
    let (mut now, mut wanted) = (20.0, 20.0);
    let mut seconds = interval(Duration::from_secs(1));
    loop {
        seconds.tick().await;
        now += (wanted - now) / 10.0;
        match oven.publish(&temperature, now).await {
            Ok(()) => println!("{temperature}: {now:.1}"),
            Err(error @ cokuyo::Error::Replaced) => return Err(error.into()),
            Err(error) => println!("not published: {error}"),
        }
        while let Ok(news) = timeout(Duration::from_millis(10), commands.next()).await {
            let command = match news? {
                CommandNews::Command(command) => command,
                CommandNews::Lost { name, error, .. } => {
                    println!("{name} is no longer taken: {error}");
                    continue;
                }
            };
            println!("{}: {}", command.name, command.value.data);
            match command.value.data.as_f64() {
                Some(value) if value <= 300.0 => {
                    wanted = value;
                    command.applied().await?;
                }
                _ => command.failed("the oven reaches 300 °C").await?,
            }
        }
    }
}
