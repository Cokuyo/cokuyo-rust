//! Which servers are trusted.

use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair, PublicKeyData};
use rustls::ServerConfig;
use rustls::pki_types::PrivateKeyDer;
use sha2::{Digest, Sha256};

use super::plant::{Plant, soon};
use crate::{Client, Error, Fingerprint, Login};

/// A server with its own authority, and the fingerprint of its key.
async fn plant() -> (Plant, String, Fingerprint) {
    let mut authority = CertificateParams::default();
    authority.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let authority = CertifiedIssuer::self_signed(authority, KeyPair::generate().unwrap()).unwrap();
    let key = KeyPair::generate().unwrap();
    let certificate = CertificateParams::new(["localhost".to_owned()]).unwrap();
    let certificate = certificate.signed_by(&key, &authority).unwrap();
    let digest = Sha256::digest(key.subject_public_key_info());
    let digits: Vec<_> = digest.iter().map(|byte| format!("{byte:02X}")).collect();
    let provider = std::sync::Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![certificate.der().clone()],
            PrivateKeyDer::try_from(key.serialize_der()).unwrap(),
        )
        .unwrap();
    let plant = Plant::with_tls(config).await;
    (plant, authority.pem(), digits.join(":").parse().unwrap())
}

fn login() -> Login {
    Login::service_token("token")
}

#[tokio::test]
async fn a_server_is_trusted_by_its_key_or_by_its_authority() {
    let (mut plant, authority, key) = plant().await;
    let address = plant.address.clone();

    let refused = soon(Client::connect(&address, login())).await;
    let Err(Error::Untrusted(shown)) = refused else {
        panic!("it was trusted");
    };
    assert_eq!(shown, key);

    let by_key = Client::builder(&address).trust_key(shown).connect(login());
    let by_authority = Client::builder(&address).trust_authorities(authority);
    for client in [
        soon(by_key).await.unwrap(),
        soon(by_authority.connect(login())).await.unwrap(),
    ] {
        soon(client.account()).await.unwrap();
        let (_line, ()) = tokio::join!(plant.enter(), async {
            let _ = client
                .read(["/north"])
                .give_up_after(super::plant::PATIENCE / 50)
                .await;
        });
    }
}

#[tokio::test]
async fn a_server_with_another_key_is_refused() {
    let (plant, _, key) = plant().await;
    let other: Fingerprint = "00".repeat(32).parse().unwrap();
    let client = Client::builder(&plant.address).trust_key(other);
    let refused = soon(client.connect(login())).await;
    assert!(matches!(refused, Err(Error::Untrusted(shown)) if shown == key));
    assert!(plant.asked("/api/v1/auth/service-login").is_empty());
}

#[test]
fn a_fingerprint_is_read_as_it_is_written() {
    let text = vec!["0A"; 32].join(":");
    let fingerprint: Fingerprint = text.parse().unwrap();
    assert_eq!(fingerprint.to_string(), text);
    assert_eq!("0a".repeat(32).parse::<Fingerprint>().unwrap(), fingerprint);
    for wrong in ["", "0A", &"0A".repeat(33), &"0G".repeat(32)] {
        assert!(wrong.parse::<Fingerprint>().is_err(), "{wrong}");
    }
}
