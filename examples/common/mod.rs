//! How the examples connect.
#![allow(dead_code, reason = "each example uses a part")]

use std::env::{VarError, var};
use std::error::Error;

use lirays::{Client, ClientBuilder, Login};

pub(crate) async fn connect() -> Result<Client, Box<dyn Error>> {
    Ok(builder()?.connect(Login::service_token(token()?)).await?)
}

pub(crate) fn token() -> Result<String, Box<dyn Error>> {
    Ok(var("LIRAYS_TOKEN").map_err(|_| "LIRAYS_TOKEN is missing")?)
}

pub(crate) fn builder() -> Result<ClientBuilder, Box<dyn Error>> {
    let address = var("LIRAYS_ADDRESS").map_err(|_| "LIRAYS_ADDRESS is missing")?;
    let client = Client::builder(address);
    match var("LIRAYS_KEY") {
        Ok(fingerprint) => Ok(client.trust_key(fingerprint.parse()?)),
        Err(VarError::NotPresent) => Ok(client),
        Err(error) => Err(error.into()),
    }
}
