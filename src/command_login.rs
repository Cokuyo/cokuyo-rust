//! Logging in the `lirays` command from a browser, where the person allows it.

use std::fmt;
use std::sync::Arc;

use reqwest::Url;

use crate::auth::Login;
use crate::client::ClientBuilder;
use crate::error::Error;
use crate::rest::{self, Http};
use crate::tls::Tls;
use crate::wire;

/// A request to log in that waits until a person allows it in the web app.
pub struct CommandLogin {
    http: Http,
    page: Url,
    request: String,
    secret: String,
}

impl fmt::Debug for CommandLogin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommandLogin")
            .field("request", &self.request)
            .finish_non_exhaustive()
    }
}

impl ClientBuilder {
    /// Asks the server for a page where a person lets the command in. With a port, the page
    /// goes back to it on this computer, and gives it the code by itself.
    #[doc(hidden)]
    pub async fn start_command_login(self, port: Option<u16>) -> Result<CommandLogin, Error> {
        let server = rest::server(&self.address)?;
        let http = Http::new(server.clone(), Arc::new(Tls::new(self.trust)?))?;
        let request = wire::StartCommandLoginRequest {
            port: port.map(u32::from),
        };
        let started = http.send(&request, None).await?.answer;
        let page = server.join(&format!("/command/{}", started.request));
        Ok(CommandLogin {
            http,
            page: page.map_err(|_| Error::not_understood("the request has no address"))?,
            request: started.request,
            secret: started.secret,
        })
    }
}

impl CommandLogin {
    /// What names the request, which the person sees in the page too.
    pub fn request(&self) -> &str {
        &self.request
    }

    /// The address of the page.
    pub fn page(&self) -> &str {
        self.page.as_str()
    }

    /// Logs in with the code that the page gave, which works once. It gives the email of the
    /// person, and what [`ClientBuilder::connect`] takes.
    ///
    /// # Errors
    ///
    /// When the server refuses the code, such as with
    /// [`WrongCommandCode`](crate::ErrorReason::WrongCommandCode).
    pub async fn finish(&self, code: &str) -> Result<(String, Login), Error> {
        let request = wire::FinishCommandLoginRequest {
            request: self.request.clone(),
            secret: self.secret.clone(),
            code: code.trim().to_owned(),
        };
        let answered = self.http.send(&request, None).await?;
        let login = Login::given(answered.answer.session, answered.server_time)?;
        Ok((answered.answer.email, login))
    }
}
