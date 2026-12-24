//! Shows what some variables have, each time they change.

mod common;

use std::error::Error;

use cokuyo::News;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let plant = common::connect().await?;
    let mut following = plant.follow(std::env::args().skip(1)).await?;
    loop {
        match following.next().await? {
            News::Value {
                name,
                reading,
                is_current,
                ..
            } => {
                let note = if is_current { "" } else { " (no connection)" };
                match reading.value {
                    Some(value) => println!("{name}: {} {:?}{note}", value.data, value.quality),
                    None => println!("{name}: no value yet{note}"),
                }
            }
            News::Lost { name, error, .. } => println!("{name} is no longer followed: {error}"),
        }
    }
}
