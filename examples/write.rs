//! Writes a number to a variable.

mod common;

use std::error::Error;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut arguments = std::env::args().skip(1);
    let (Some(variable), Some(value)) = (arguments.next(), arguments.next()) else {
        return Err("give the path of a variable and a number".into());
    };
    let value: f64 = value.parse()?;
    let plant = common::connect().await?;
    match plant.write(variable, value).await {
        Ok(stored) => println!("stored in the batch {}", stored.seq),
        Err(cokuyo::Error::WriteUnknown) => println!("look at the machine: it may be done or not"),
        Err(error) => return Err(error.into()),
    }
    Ok(())
}
