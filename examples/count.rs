//! Counts the changes of a variable. It goes on where it was when it starts again,
//! because it keeps the last batch next to the count.

mod common;

use std::error::Error;
use std::fs;

use cokuyo::EveryNews;

const FILE: &str = "count.txt";

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let variable = std::env::args()
        .nth(1)
        .ok_or("give the path of a variable")?;
    let plant = common::connect().await?;
    let mut following = plant.follow_every([variable]);
    let mut count = 0;
    if let Ok(kept) = fs::read_to_string(FILE) {
        let (before, last_seq) = kept.split_once(' ').ok_or("count.txt is not of a count")?;
        count = before.parse()?;
        following = following.after(last_seq.parse()?);
    }
    let mut following = following.await?;
    loop {
        match following.next().await? {
            EveryNews::Batch(batch) => count += batch.changes.len(),
            EveryNews::Gap { through_seq, .. } => println!("some may be missing to {through_seq}"),
            EveryNews::Start(_) | EveryNews::Lost { .. } => {}
        }
        // Both together, so that a power cut never leaves one without the other.
        let next = format!("{FILE}.next");
        fs::write(&next, format!("{count} {}", following.last_seq()))?;
        fs::rename(next, FILE)?;
        println!("{count}");
    }
}
