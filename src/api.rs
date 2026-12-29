use std::time::{Duration, Instant};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{
        DefaultBodyLimit, FromRequest, MatchedPath, OriginalUri, Query, Request, State,
        rejection::{JsonRejection, MissingJsonContentType, QueryRejection},
    },
    http::{Method, StatusCode, Uri, header},
    middleware::{self, Next},
    response::{IntoResponse, Redirect, Response},
    routing::{get, post},
};
use log::{Level, debug, log, trace};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::timeout,
};

use crate::{
    election::Status,
    node::{ClientError, Inbound},
    replication::{MAX_BATCH_BYTES, MAX_COMMAND_BYTES, command_size},
    state_machine::KeyValueCommand,
};

const CLIENT_TIMEOUT: Duration = Duration::from_secs(5);
const LARGE_WRITE_TIMEOUT: Duration = Duration::from_secs(360);

#[derive(Clone)]
struct ApiState {
    status: watch::Receiver<Status>,
    sender: mpsc::Sender<Inbound>,
}

pub fn router(status: watch::Receiver<Status>, sender: mpsc::Sender<Inbound>) -> Router {
    let node_id = status.borrow().node_id;
    routes(MAX_COMMAND_BYTES)
        .route_layer(middleware::from_fn_with_state(node_id, log_request))
        .with_state(ApiState { status, sender })
}

async fn log_request(
    State(node_id): State<u64>,
    method: Method,
    path: MatchedPath,
    request: Request,
    next: Next,
) -> Response {
    let start = Instant::now();
    let response = next.run(request).await;
    // Log the route only: query strings and bodies can contain keys and lease tokens.
    let level = if method == Method::POST {
        Level::Info
    } else {
        Level::Debug
    };
    log!(
        level,
        "node={node_id} {method} {} status={} elapsed_us={}",
        path.as_str(),
        response.status().as_u16(),
        start.elapsed().as_micros()
    );
    response
}

fn routes(body_limit: usize) -> Router<ApiState> {
    Router::new()
        .route("/query", get(get_query).post(write))
        .route("/cas", post(write))
        .route("/lock", post(write))
        .route("/release", post(write))
        .route("/log", get(get_log))
        .layer(DefaultBodyLimit::max(body_limit))
}

enum ApiError {
    Json(StatusCode, Value),
    Redirect(String),
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        match self {
            Self::Json(status, body) => (status, Json(body)).into_response(),
            Self::Redirect(location) => Redirect::temporary(&location).into_response(),
        }
    }
}

fn validation_error(location: &[&str], code: &str, message: &str) -> ApiError {
    ApiError::Json(
        StatusCode::UNPROCESSABLE_ENTITY,
        json!({ "detail": [{ "loc": location, "type": code, "msg": message }] }),
    )
}

fn json_error(error: JsonRejection) -> ApiError {
    if error.status() == StatusCode::PAYLOAD_TOO_LARGE {
        return ApiError::Json(
            StatusCode::PAYLOAD_TOO_LARGE,
            json!({ "error": "payload_too_large" }),
        );
    }
    validation_error(&["body"], "json_invalid", &error.body_text())
}

#[derive(Deserialize)]
struct KeyQuery {
    key: Option<String>,
}

async fn get_query(
    State(state): State<ApiState>,
    OriginalUri(uri): OriginalUri,
    query: Result<Query<KeyQuery>, QueryRejection>,
) -> Result<Response, ApiError> {
    let location = ["query", "key"];
    let Query(query) =
        query.map_err(|error| validation_error(&location, "value_error", &error.body_text()))?;
    let key = query
        .key
        .ok_or_else(|| validation_error(&location, "missing", "Field required"))?;
    if key.is_empty() {
        return Err(validation_error(
            &location,
            "string_too_short",
            "Key must have at least 1 character",
        ));
    }
    trace!("node={} GET /query", state.status.borrow().node_id);
    let value = timeout(CLIENT_TIMEOUT, async {
        let (reply, receiver) = oneshot::channel();
        state
            .sender
            .send(Inbound::ReadKey {
                key: key.clone(),
                reply,
            })
            .await
            .map_err(|_| ClientError::Unavailable)?;
        receiver.await.map_err(|_| ClientError::Unavailable)?
    })
    .await
    .unwrap_or(Err(ClientError::Unavailable))
    .map_err(|error| client_error(error, &uri))?
    .ok_or_else(|| error_body(StatusCode::NOT_FOUND, "not_found"))?;
    tokio::task::spawn_blocking(move || {
        Json(KeyValue {
            key: &key,
            value: &value,
        })
        .into_response()
    })
    .await
    .map_err(|_| error_body(StatusCode::SERVICE_UNAVAILABLE, "leader_unknown"))
}

#[derive(Serialize)]
struct KeyValue<'a> {
    key: &'a str,
    value: &'a Value,
}

async fn get_log(State(state): State<ApiState>) -> Result<Response, ApiError> {
    trace!("node={} GET /log", state.status.borrow().node_id);
    let unavailable = || error_body(StatusCode::SERVICE_UNAVAILABLE, "unavailable");
    let commands = timeout(CLIENT_TIMEOUT, async {
        let (reply, receiver) = oneshot::channel();
        state
            .sender
            .send(Inbound::ReadCommands(reply))
            .await
            .map_err(|_| unavailable())?;
        receiver.await.map_err(|_| unavailable())
    })
    .await
    .map_err(|_| unavailable())??;
    tokio::task::spawn_blocking(move || {
        // Plain writes can be untagged or explicitly tagged "query". Only
        // expose their key and value, in local log order, including repeats.
        let entries: Vec<_> = commands
            .into_iter()
            .filter(|command| command.get("op").is_none_or(|op| op == "query"))
            .filter_map(|command| KeyValueCommand::normalize("query", command).ok())
            .collect();
        ([(header::CACHE_CONTROL, "no-store")], Json(entries)).into_response()
    })
    .await
    .map_err(|_| unavailable())
}

// Buffer with the route's limit so large JSON bodies can be parsed off the runtime.
pub(crate) async fn json_bytes(request: Request) -> Result<Bytes, JsonRejection> {
    let content_type = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<mime::Mime>().ok());
    if !content_type.is_some_and(|media_type| {
        media_type.type_() == mime::APPLICATION
            && (media_type.subtype() == mime::JSON || media_type.suffix() == Some(mime::JSON))
    }) {
        return Err(MissingJsonContentType::default().into());
    }
    Bytes::from_request(request, &()).await.map_err(Into::into)
}

async fn write(
    State(state): State<ApiState>,
    OriginalUri(uri): OriginalUri,
    request: Request,
) -> Result<Json<Value>, ApiError> {
    let bytes = json_bytes(request).await.map_err(json_error)?;
    let op = uri.path().trim_start_matches('/').to_owned();
    let (size, command) = tokio::task::spawn_blocking(move || {
        let Json(body) = Json::<Value>::from_bytes(&bytes).map_err(json_error)?;
        drop(bytes);
        let command = KeyValueCommand::normalize(&op, body).map_err(|error| {
            let mut location = vec!["body"];
            location.extend(error.field);
            validation_error(&location, error.code, error.message)
        })?;
        let size = command_size(&command)
            .map_err(|error| validation_error(&["body"], "value_error", &error.to_string()))?;
        Ok::<_, ApiError>((size, command))
    })
    .await
    .map_err(|_| client_error(ClientError::Unavailable, &uri))??;
    trace!(
        "node={} POST {} command_bytes={size}",
        state.status.borrow().node_id,
        uri.path()
    );
    let limit = if size > MAX_BATCH_BYTES {
        LARGE_WRITE_TIMEOUT
    } else {
        CLIENT_TIMEOUT
    };
    let index = timeout(limit, async {
        let (reply, receiver) = oneshot::channel();
        state
            .sender
            .send(Inbound::ProposeWrite(command, reply))
            .await
            .map_err(|_| ClientError::Unavailable)?;
        receiver.await.map_err(|_| ClientError::Busy)?
    })
    .await
    .unwrap_or(Err(ClientError::Busy))
    .map_err(|error| client_error(error, &uri))?;
    debug!(
        "node={} POST {} applied index={index}",
        state.status.borrow().node_id,
        uri.path()
    );
    Ok(Json(json!({ "leader_log_index": index })))
}

fn error_body(status: StatusCode, code: &str) -> ApiError {
    ApiError::Json(status, json!({ "error": code }))
}

fn client_error(error: ClientError, uri: &Uri) -> ApiError {
    match error {
        ClientError::NotLeader {
            leader_url: Some(url),
            ..
        } => ApiError::Redirect(format!("{url}{}", uri.path_and_query().unwrap())),
        ClientError::NotLeader { .. } | ClientError::Unavailable => {
            error_body(StatusCode::SERVICE_UNAVAILABLE, "leader_unknown")
        }
        ClientError::Busy => error_body(StatusCode::SERVICE_UNAVAILABLE, "apply_timeout"),
        ClientError::OutcomeUnknown => error_body(StatusCode::CONFLICT, "entry_lost"),
        ClientError::InvalidCommand => {
            validation_error(&["body"], "value_error", "Invalid command")
        }
        ClientError::Rejected(error) | ClientError::Application { error, .. } => {
            let status = match error.code {
                "not_found" => StatusCode::NOT_FOUND,
                "leader_not_ready" => StatusCode::SERVICE_UNAVAILABLE,
                "mismatch" | "lease_held" | "owner_retired" | "lease_changed" => {
                    StatusCode::PRECONDITION_FAILED
                }
                _ => return validation_error(&["body"], error.code, &error.message),
            };
            error_body(status, error.code)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::election::Role;
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use tower::ServiceExt;

    fn app() -> (Router, mpsc::Receiver<Inbound>) {
        test_app(MAX_COMMAND_BYTES)
    }

    fn test_app(body_limit: usize) -> (Router, mpsc::Receiver<Inbound>) {
        let (_, status) = watch::channel(Status {
            node_id: 1,
            role: Role::Follower,
            current_term: 3,
            leader_id: Some(2),
            last_log_index: 5,
            commit_index: 4,
            last_applied: 4,
        });
        let (sender, receiver) = mpsc::channel(8);
        (
            routes(body_limit).with_state(ApiState { status, sender }),
            receiver,
        )
    }

    async fn body(response: Response) -> Value {
        serde_json::from_slice(
            &to_bytes(response.into_body(), 4 * 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn query_requires_a_nonempty_key_and_distinguishes_absence() {
        let (app, mut receiver) = app();
        for uri in ["/query", "/query?key="] {
            let response = app
                .clone()
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
            assert_eq!(
                body(response).await["detail"][0]["loc"],
                json!(["query", "key"])
            );
        }
        let call = tokio::spawn(
            app.oneshot(
                Request::builder()
                    .uri("/query?key=a%2Bb%20c")
                    .body(Body::empty())
                    .unwrap(),
            ),
        );
        let Inbound::ReadKey { key, reply } = receiver.recv().await.unwrap() else {
            panic!("expected key lookup")
        };
        assert_eq!(key, "a+b c");
        reply.send(Ok(None)).unwrap();
        let response = call.await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(body(response).await, json!({"error":"not_found"}));
    }

    #[tokio::test]
    async fn log_matches_openapi_examples_and_excludes_other_commands() {
        let spec: Value =
            serde_json::from_str(include_str!("../openapi/client_openapi.json")).unwrap();
        let media =
            &spec["paths"]["/log"]["get"]["responses"]["200"]["content"]["application/json"];
        let writes = vec![
            json!({"key":"counter","value":1}),
            json!({"op":"cas","key":"counter","expected":1,"new":3}),
            json!({"op":"lock","key":"k","owner_id":"token","ttl":2.5}),
            json!({"op":"query","key":"counter","value":2,"extra":false}),
            json!({"op":"release","key":"k","owner_id":"token"}),
        ];
        for (uri, commands, example) in [
            ("/log", vec![], "empty"),
            ("/log", writes.clone(), "writes"),
            ("/log?view=commands", writes, "writes"),
        ] {
            let (app, mut receiver) = app();
            let call =
                tokio::spawn(app.oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap()));
            let Inbound::ReadCommands(reply) = receiver.recv().await.unwrap() else {
                panic!("expected local log request")
            };
            reply.send(commands).unwrap();
            let response = call.await.unwrap().unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
            assert_eq!(body(response).await, media["examples"][example]["value"]);
        }
    }

    #[tokio::test]
    async fn proposal_preserves_null_and_returns_known_leader_on_follower() {
        let (app, mut receiver) = app();
        let call = tokio::spawn(
            app.oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/query")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"key":"test","value":null}"#))
                    .unwrap(),
            ),
        );
        let Inbound::ProposeWrite(command, reply) = receiver.recv().await.unwrap() else {
            panic!("expected proposal")
        };
        assert_eq!(command, json!({"key":"test","value":null}));
        reply
            .send(Err(ClientError::NotLeader {
                leader_id: Some(2),
                leader_url: Some("http://server:8082".into()),
            }))
            .unwrap();
        let response = call.await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::TEMPORARY_REDIRECT);
        assert_eq!(response.headers()["location"], "http://server:8082/query");
    }

    #[tokio::test(start_paused = true)]
    async fn proposal_timeout_is_unknown_and_does_not_claim_rollback() {
        let (app, mut receiver) = app();
        let call = tokio::spawn(
            app.oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/query")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"key":"test","value":"example"}"#))
                    .unwrap(),
            ),
        );
        let Inbound::ProposeWrite(_, reply) = receiver.recv().await.unwrap() else {
            panic!("expected proposal")
        };
        let response = call.await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body(response).await["error"], "apply_timeout");
        assert!(reply.is_closed());
    }

    #[tokio::test]
    async fn rejects_oversized_proposals_and_reports_stopped_actor() {
        let (app, _receiver) = test_app(1024);
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/query")
                    .header("content-type", "application/json")
                    .body(Body::from("x".repeat(1025)))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(body(response).await, json!({"error":"payload_too_large"}));
        let (app, receiver) = self::app();
        drop(receiver);
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/query?key=example")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn successful_proposal_returns_applied_index_and_accepts_empty_keys_and_extra_fields() {
        let (app, mut receiver) = app();
        let call = tokio::spawn(
            app.oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/query")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"key":"","value":{"nested":true},"extra":1,"op":"release"}"#,
                    ))
                    .unwrap(),
            ),
        );
        let Inbound::ProposeWrite(command, reply) = receiver.recv().await.unwrap() else {
            panic!("expected proposal")
        };
        let expected = json!({"key":"","value":{"nested":true}});
        assert_eq!(command, expected);
        reply.send(Ok(11)).unwrap();
        let response = call.await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(body(response).await, json!({"leader_log_index":11}));
    }

    #[tokio::test]
    async fn invalid_post_requests_return_structured_validation_errors() {
        let (app, mut receiver) = app();
        for (path, input, location) in [
            ("/query", "{", json!(["body"])),
            ("/query", "[]", json!(["body"])),
            ("/query", r#"{"value":1}"#, json!(["body", "key"])),
            (
                "/query",
                r#"{"key":42,"value":null}"#,
                json!(["body", "key"]),
            ),
            ("/query", r#"{"key":"test"}"#, json!(["body", "value"])),
            (
                "/cas",
                r#"{"key":"k","expected":null}"#,
                json!(["body", "new"]),
            ),
            (
                "/cas",
                r#"{"key":"k","new":null}"#,
                json!(["body", "expected"]),
            ),
            ("/cas", r#"{"expected":1,"new":2}"#, json!(["body", "key"])),
            (
                "/lock",
                r#"{"key":"","owner_id":"a","ttl":1}"#,
                json!(["body", "key"]),
            ),
            (
                "/lock",
                r#"{"key":"k","owner_id":"a"}"#,
                json!(["body", "ttl"]),
            ),
            (
                "/lock",
                r#"{"key":"k","owner_id":"a","ttl":0}"#,
                json!(["body", "ttl"]),
            ),
            (
                "/lock",
                r#"{"key":"k","owner_id":"a","ttl":-1}"#,
                json!(["body", "ttl"]),
            ),
            (
                "/lock",
                r#"{"key":"k","owner_id":"a","ttl":86400.1}"#,
                json!(["body", "ttl"]),
            ),
            (
                "/lock",
                r#"{"key":"k","owner_id":"a","ttl":true}"#,
                json!(["body", "ttl"]),
            ),
            (
                "/lock",
                r#"{"key":"k","owner_id":"a","ttl":"1"}"#,
                json!(["body", "ttl"]),
            ),
            (
                "/release",
                r#"{"key":"k","owner_id":""}"#,
                json!(["body", "owner_id"]),
            ),
            ("/release", r#"{"key":"k"}"#, json!(["body", "owner_id"])),
        ] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(path)
                        .header("content-type", "application/json")
                        .body(Body::from(input))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
            let error = &body(response).await["detail"][0];
            assert_eq!(error["loc"], location);
            assert!(error["type"].is_string());
            assert!(error["msg"].is_string());
        }
        assert!(receiver.try_recv().is_err());
    }
}
