//! The rest of the API: the tree, users, roles, service accounts, integrations, plant
//! gateways and settings.
//!
//! The messages are those of the protocol, written from its `.proto` files. Many
//! will have more fields in later versions, so it is better to create them with
//! `..Default::default()`. The `Debug` of those with a password or a token shows
//! nothing, so that they do not end up in a log.

use reqwest::Method;

use crate::client::Client;
use crate::rest::{Kind, Parameter};
use crate::wire;

pub use crate::rest::{Call, Paged};

include!(concat!(env!("OUT_DIR"), "/api.rs"));
include!(concat!(env!("OUT_DIR"), "/calls.rs"));

/// The calls of the API, each with its request and its answer. It comes from
/// [`Client::api`].
///
/// They are sent once. If the connection fails, what was asked may be done or
/// not.
#[derive(Clone, Copy)]
pub struct Api<'a> {
    client: &'a Client,
}

impl<'a> Api<'a> {
    pub(crate) fn new(client: &'a Client) -> Self {
        Self { client }
    }

    async fn call<T: Call>(self, request: T) -> Result<T::Answer, crate::Error> {
        self.ask(&request).await
    }

    async fn ask<T: Call>(self, request: &T) -> Result<T::Answer, crate::Error> {
        self.client.auth().call(request).await
    }

    /// The file of the image or the symbol of the tenant with this id, as the server keeps it.
    ///
    /// # Errors
    ///
    /// Why the server refused it, or why it could not be asked.
    pub async fn get_graphic_file(self, id: u64) -> Result<Vec<u8>, crate::Error> {
        let request = wire::GetGraphicFileRequest { id };
        let mut body = self.client.auth().download(&request).await?;
        let mut file = Vec::new();
        while let Some(part) = body.next().await? {
            file.extend(part);
        }
        Ok(file)
    }

    /// Everything that the tenant has in one file, encrypted with a password of 12
    /// characters or more, without which nobody can open it. It leaves an entry in the
    /// audit trail.
    ///
    /// The server makes it while it is read, and it is not whole until its end.
    /// [`start_tenant_import`](Self::start_tenant_import) and the two calls after it put it
    /// in the place of what a tenant has.
    ///
    /// # Errors
    ///
    /// Why the server refused it, or why it could not be asked.
    pub async fn export_tenant(
        self,
        password: impl Into<String>,
    ) -> Result<crate::HistoryFile, crate::Error> {
        let password = password.into();
        let request = wire::ExportTenantRequest { password };
        let body = self.client.auth().download(&request).await?;
        Ok(crate::HistoryFile::new(body))
    }

    /// Asks for a list page by page. `request` is the request of any call that
    /// gives lists, such as [`ListUsersRequest`].
    pub fn pages<T: Paged>(self, request: T) -> Pages<'a, T> {
        Pages {
            api: self,
            next: Some(request),
        }
    }
}

/// The pages of a list.
pub struct Pages<'a, T> {
    api: Api<'a>,
    /// `None` after the last page.
    next: Option<T>,
}

impl<T: Paged> Pages<'_, T> {
    /// The next page, or `None` after the last one.
    ///
    /// # Errors
    ///
    /// Why the server refused it, or why it could not be asked. The same page may
    /// be asked again.
    pub async fn next(&mut self) -> Result<Option<T::Answer>, crate::Error> {
        let Some(request) = &mut self.next else {
            return Ok(None);
        };
        let answer = self.api.ask(request).await?;
        match T::next_of(&answer) {
            "" => self.next = None,
            cursor => {
                let cursor = cursor.to_owned();
                request.go_to(cursor);
            }
        }
        Ok(Some(answer))
    }
}
