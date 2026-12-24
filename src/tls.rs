//! Which servers are trusted.

use std::fmt;
use std::str::FromStr;
use std::sync::{Arc, Mutex, PoisonError};

use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, aws_lc_rs, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::server::ParsedCertificate;
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
};
use sha2::{Digest, Sha256};

use crate::error::Error;

/// The fingerprint of the public key of a server: its SHA-256, which stays the
/// same when its certificate is renewed. `cokuyo-server init` shows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Fingerprint([u8; 32]);

impl fmt::Display for Fingerprint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (position, byte) in self.0.iter().enumerate() {
            let colon = if position == 0 { "" } else { ":" };
            write!(formatter, "{colon}{byte:02X}")?;
        }
        Ok(())
    }
}

impl FromStr for Fingerprint {
    type Err = Error;

    /// Reads 64 hexadecimal digits, with colons or without them.
    fn from_str(text: &str) -> Result<Self, Error> {
        let digits: Option<Vec<u8>> = text
            .chars()
            .filter(|letter| *letter != ':')
            .map(|letter| letter.to_digit(16)?.try_into().ok())
            .collect();
        let bytes: Option<Vec<u8>> = digits.map(|digits| {
            let pairs = digits.chunks(2);
            pairs
                .map(|pair| pair.iter().fold(0, |byte, digit| byte << 4 | digit))
                .collect()
        });
        let is_whole = text.chars().filter(|letter| *letter != ':').count() == 64;
        bytes
            .filter(|_| is_whole)
            .and_then(|bytes| bytes.try_into().ok())
            .map(Self)
            .ok_or_else(|| Error::invalid("a fingerprint has 64 hexadecimal digits"))
    }
}

/// Whom to trust.
#[derive(Debug, Clone, Default)]
pub(crate) enum Trust {
    /// Whom the operating system trusts.
    #[default]
    System,
    /// Whoever these authorities signed, in PEM.
    Authorities(Vec<u8>),
    /// Only the server that has this key.
    Key(Fingerprint),
}

/// How a client speaks TLS.
pub(crate) struct Tls {
    config: ClientConfig,
    verifier: Arc<Verifier>,
}

impl Tls {
    pub(crate) fn new(trust: Trust) -> Result<Self, Error> {
        let provider = Arc::new(aws_lc_rs::default_provider());
        let failed = |error: &dyn fmt::Display| Error::invalid(format!("TLS: {error}"));
        let trusted = match trust {
            Trust::System => {
                let verifier = rustls_platform_verifier::Verifier::new(Arc::clone(&provider));
                Trusted::Signed(Arc::new(verifier.map_err(|error| failed(&error))?))
            }
            Trust::Authorities(pem) => {
                let mut roots = RootCertStore::empty();
                for certificate in CertificateDer::pem_slice_iter(&pem) {
                    let certificate = certificate.map_err(|error| failed(&error))?;
                    roots.add(certificate).map_err(|error| failed(&error))?;
                }
                let provider = Arc::clone(&provider);
                let verifier =
                    WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider);
                Trusted::Signed(verifier.build().map_err(|error| failed(&error))?)
            }
            Trust::Key(fingerprint) => Trusted::Key(fingerprint),
        };
        let verifier = Arc::new(Verifier {
            trusted,
            provider: Arc::clone(&provider),
            refused: Mutex::new(None),
        });
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|error| failed(&error))?
            .dangerous()
            .with_custom_certificate_verifier(Arc::<Verifier>::clone(&verifier))
            .with_no_client_auth();
        Ok(Self { config, verifier })
    }

    pub(crate) fn config(&self) -> ClientConfig {
        self.config.clone()
    }

    /// The key of the last server that was not trusted, once.
    pub(crate) fn take_refused(&self) -> Option<Fingerprint> {
        let mut refused = self.verifier.refused.lock();
        refused
            .as_mut()
            .map_or_else(|error| error.get_mut().take(), |refused| refused.take())
    }
}

#[derive(Debug)]
enum Trusted {
    Signed(Arc<dyn ServerCertVerifier>),
    Key(Fingerprint),
}

#[derive(Debug)]
struct Verifier {
    trusted: Trusted,
    provider: Arc<CryptoProvider>,
    /// The key of the last server that was refused.
    refused: Mutex<Option<Fingerprint>>,
}

fn key_of(certificate: &CertificateDer<'_>) -> Result<Fingerprint, rustls::Error> {
    let certificate = ParsedCertificate::try_from(certificate)?;
    let key = certificate.subject_public_key_info();
    Ok(Fingerprint(Sha256::digest(key.as_ref()).into()))
}

impl ServerCertVerifier for Verifier {
    fn verify_server_cert(
        &self,
        certificate: &CertificateDer<'_>,
        others: &[CertificateDer<'_>],
        name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let key = key_of(certificate)?;
        let verified = match &self.trusted {
            Trusted::Signed(verifier) => {
                verifier.verify_server_cert(certificate, others, name, ocsp, now)
            }
            // As in SSH, the key alone says who it is. A machine without a
            // battery may believe that any certificate has expired.
            Trusted::Key(trusted) if *trusted == key => Ok(ServerCertVerified::assertion()),
            Trusted::Key(_) => Err(CertificateError::ApplicationVerificationFailure.into()),
        };
        if verified.is_err() {
            *self.refused.lock().unwrap_or_else(PoisonError::into_inner) = Some(key);
        }
        verified
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let algorithms = &self.provider.signature_verification_algorithms;
        verify_tls12_signature(message, certificate, signed, algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let algorithms = &self.provider.signature_verification_algorithms;
        verify_tls13_signature(message, certificate, signed, algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}
