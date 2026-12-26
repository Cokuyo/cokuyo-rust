//! The request channel.

use axum::http::{Method, StatusCode};
use axum::response::IntoResponse;

use super::plant::{Plant, error, ok, protobuf, soon};
use crate::wire::{self, ErrorCode};
use crate::{Client, Error, Login, Target, api, rest};

#[tokio::test]
async fn a_request_goes_in_the_path_in_the_query_and_in_the_body() {
    let plant = Plant::new().await;
    let client = plant.client().await;
    plant.answer(|asked| match asked.uri.path() {
        "/api/v1/namespace" => ok(&wire::BrowseResponse::default()),
        "/api/v1/tenant/settings/pass%2Fw%20rd" => {
            ok(&wire::UpdateTenantSettingsResponse::default())
        }
        _ => None,
    });

    let request = api::BrowseRequest {
        folder: Some(api::FolderRef {
            folder: Some(api::folder_ref::Folder::Path("/north & south/é".to_owned())),
        }),
        page_size: 20,
        only_folders: true,
        ..Default::default()
    };
    soon(client.api().browse(request)).await.unwrap();
    let request = api::UpdateTenantSettingsRequest {
        group: "pass/w rd".to_owned(),
        ..Default::default()
    };
    let sent = request.clone();
    soon(client.api().update_tenant_settings(request))
        .await
        .unwrap();

    let browse = &plant.asked("/api/v1/namespace")[0];
    assert_eq!(browse.method, Method::GET);
    assert_eq!(browse.token(), "access-1");
    let query: Vec<_> = reqwest::Url::parse(&format!("http://plant{}", browse.uri))
        .unwrap()
        .query_pairs()
        .into_owned()
        .collect();
    let pair = |name: &str, value: &str| (name.to_owned(), value.to_owned());
    assert_eq!(query.len(), 3);
    assert!(query.contains(&pair("folder.path", "/north & south/é")));
    assert!(query.contains(&pair("page_size", "20")));
    assert!(query.contains(&pair("only_folders", "true")));
    let update = &plant.asked("/api/v1/tenant/settings/pass%2Fw%20rd")[0];
    assert_eq!(update.method, Method::PATCH);
    assert_eq!(update.read::<api::UpdateTenantSettingsRequest>(), sent);
}

#[test]
fn a_path_cannot_be_changed_by_what_goes_in_it() {
    let server = rest::server("https://plant").unwrap();
    for group in ["..", ".", ""] {
        let request = api::UpdateTenantSettingsRequest {
            group: group.to_owned(),
            ..Default::default()
        };
        let url = rest::url(&server, &request);
        assert!(matches!(url, Err(Error::Invalid(_))), "{group}: {url:?}");
    }
}

#[tokio::test]
async fn a_list_comes_page_by_page() {
    let plant = Plant::new().await;
    let client = plant.client().await;
    plant.answer(|asked| {
        if asked.uri.path() != "/api/v1/users" {
            return None;
        }
        let is_second = asked.uri.query().unwrap_or_default().contains("cursor=two");
        ok(&wire::ListUsersResponse {
            users: vec![wire::User::default(); if is_second { 1 } else { 2 }],
            next_cursor: if is_second { "" } else { "two" }.to_owned(),
        })
    });
    let mut pages = client.api().pages(api::ListUsersRequest::default());
    let mut sizes = Vec::new();
    while let Some(page) = soon(pages.next()).await.unwrap() {
        sizes.push(page.users.len());
    }
    assert_eq!(sizes, [2, 1]);
}

#[tokio::test]
async fn a_yaml_goes_and_comes_as_it_is() {
    let plant = Plant::new().await;
    let client = plant.client().await;
    plant.answer(|asked| match (&asked.method, asked.uri.path()) {
        (&Method::GET, "/api/v1/namespace/export") => {
            Some(([("content-type", "application/yaml")], "folders: {}\n").into_response())
        }
        (&Method::POST, "/api/v1/namespace/import") => {
            ok(&wire::ImportNamespaceResponse::default())
        }
        _ => None,
    });
    let exported = client
        .api()
        .export_namespace(api::ExportNamespaceRequest::default());
    assert_eq!(soon(exported).await.unwrap().yaml, "folders: {}\n");
    let request = api::ImportNamespaceRequest {
        yaml: "folders: {north: {}}\n".to_owned(),
        only_check: true,
        ..Default::default()
    };
    soon(client.api().import_namespace(request)).await.unwrap();
    let asked = &plant.asked("/api/v1/namespace/import")[0];
    assert_eq!(asked.body, "folders: {north: {}}\n");
    assert_eq!(asked.headers["content-type"], "application/yaml");
    assert_eq!(asked.uri.query(), Some("only_check=true"));
}

#[tokio::test]
async fn what_the_server_refuses_is_told_whole() {
    let plant = Plant::new().await;
    let client = plant.client().await;
    plant.answer(|_| {
        let error = wire::Error {
            target: Some(wire::error::Target::Field("name".to_owned())),
            retryable: true,
            retry_after_ms: Some(1500),
            items: vec![wire::ItemError {
                position: 3,
                error: Some(error(ErrorCode::NotFound, "there is no such folder")),
            }],
            reason: wire::ErrorReason::TextTooLong.into(),
            details: [("most".to_owned(), "128".to_owned())].into(),
            ..error(ErrorCode::AlreadyExists, "there is one already")
        };
        Some(protobuf(StatusCode::CONFLICT, &error))
    });
    let Err(Error::Server(refused)) = soon(client.account()).await else {
        panic!("it was not refused");
    };
    assert_eq!(refused.code, ErrorCode::AlreadyExists);
    assert_eq!(refused.target, Some(Target::Field("name".to_owned())));
    assert_eq!(refused.retry_after.unwrap().as_millis(), 1500);
    assert_eq!(refused.reason, Some(wire::ErrorReason::TextTooLong));
    assert_eq!(refused.details["most"], "128");
    assert_eq!(refused.items[0].1.reason, None);
    assert_eq!(
        refused.to_string(),
        "name: there is one already (ALREADY_EXISTS); item 3: there is no such folder (NOT_FOUND)"
    );
}

#[tokio::test]
async fn a_server_that_is_another_thing_is_not_understood() {
    let plant = Plant::new().await;
    let client = plant.client().await;
    let page = || ([("content-type", "text/html")], "<h1>Hello</h1>").into_response();
    plant.answer(move |_| Some(page()));
    let answered = soon(client.account()).await;
    assert!(matches!(answered, Err(Error::NotUnderstood(_))));
    plant.answer(move |_| Some((StatusCode::BAD_GATEWAY, page()).into_response()));
    let answered = soon(client.account()).await;
    assert!(matches!(answered, Err(Error::NotUnderstood(_))));
    plant.answer(|_| {
        let there = [("location", "/api/v1/auth/logout")];
        Some((StatusCode::TEMPORARY_REDIRECT, there).into_response())
    });
    let answered = soon(client.account()).await;
    assert!(matches!(answered, Err(Error::NotUnderstood(_))));
    assert!(plant.asked("/api/v1/auth/logout").is_empty());
}

#[tokio::test]
async fn a_server_that_is_not_there_is_not_connected() {
    let plant = Plant::new().await;
    let address = plant.address.clone();
    drop(plant);
    tokio::task::yield_now().await;
    let connected = soon(Client::connect(address, Login::service_token("token"))).await;
    assert!(matches!(connected, Err(Error::NotConnected(_))));
}

#[test]
fn an_address_is_only_that_of_a_server() {
    for (address, url) in [
        ("planta-norte", "https://planta-norte/"),
        ("planta-norte:8443", "https://planta-norte:8443/"),
        ("https://10.0.0.7", "https://10.0.0.7/"),
        ("http://localhost:8080", "http://localhost:8080/"),
        ("http://[::1]:8080", "http://[::1]:8080/"),
    ] {
        assert_eq!(rest::server(address).unwrap().as_str(), url);
    }
    for wrong in [
        "",
        "http://planta-norte",
        "ftp://planta-norte",
        "https://ana:secret@planta-norte",
        "https://planta-norte/scada",
        "https://planta-norte?tenant=2",
    ] {
        assert!(
            matches!(rest::server(wrong), Err(Error::Invalid(_))),
            "{wrong}"
        );
    }
}

#[cfg(feature = "json")]
#[test]
fn a_message_has_the_json_of_the_api() {
    let page = api::ListUsersResponse {
        users: Vec::new(),
        next_cursor: "two".to_owned(),
    };
    let json = serde_json::to_string(&page).unwrap();
    assert_eq!(json, r#"{"nextCursor":"two"}"#);
    let read: api::ListUsersResponse = serde_json::from_str(&json).unwrap();
    assert_eq!(read, page);
}

#[test]
fn a_secret_is_not_shown() {
    let request = api::CreateUserRequest {
        password: "correct horse".to_owned(),
        ..Default::default()
    };
    assert_eq!(format!("{request:?}"), "CreateUserRequest { .. }");
}

#[tokio::test]
async fn a_person_chooses_how_to_see_it() {
    let plant = Plant::new().await;
    let client = plant.client().await;
    plant.answer(|_| ok(&wire::ChangePreferencesResponse::default()));
    let chosen = api::Preferences {
        language: Some("es".to_owned()),
        theme: api::Theme::Dark.into(),
    };
    soon(client.change_preferences(chosen.clone()))
        .await
        .unwrap();
    let asked = &plant.asked("/api/v1/auth/preferences")[0];
    assert_eq!(asked.method, Method::PATCH);
    let request = asked.read::<wire::ChangePreferencesRequest>();
    assert_eq!(request.preferences, Some(chosen));
}
