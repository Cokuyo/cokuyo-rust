//! How the examples connect.

use std::env::{VarError, var};
use std::error::Error;

use cokuyo::{Client, Login};

pub(crate) async fn connect() -> Result<Client, Box<dyn Error>> {
    let address = var("COKUYO_ADDRESS").map_err(|_| "COKUYO_ADDRESS is missing")?;
    let token = var("COKUYO_TOKEN").map_err(|_| "COKUYO_TOKEN is missing")?;
    let mut client = Client::builder(address);
    match var("COKUYO_KEY") {
        Ok(fingerprint) => client = client.trust_key(fingerprint.parse()?),
        Err(VarError::NotPresent) => {}
        Err(error) => return Err(error.into()),
    }
    Ok(client.connect(Login::service_token(token)).await?)
}
