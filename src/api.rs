use std::time::Duration;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{
        DefaultBodyLimit, FromRequest, Query, Request, State,
        rejection::{JsonRejection, MissingJsonContentType, QueryRejection},
    },
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use log::trace;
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
    Router::new()
        .route("/query", get(get_query).post(post_query))
        .route("/log", get(get_log))
        .layer(DefaultBodyLimit::max(MAX_COMMAND_BYTES))
        .with_state(ApiState { status, sender })
}

struct ApiError(StatusCode, Value);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(self.1)).into_response()
    }
}

fn validation_error(location: &[&str], code: &str, message: &str) -> ApiError {
    ApiError(
        StatusCode::UNPROCESSABLE_ENTITY,
        json!({ "detail": [{ "loc": location, "type": code, "msg": message }] }),
    )
}

fn json_error(error: JsonRejection) -> ApiError {
    if error.status() == StatusCode::PAYLOAD_TOO_LARGE {
        return ApiError(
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
        receiver.await.map_err(|_| ClientError::Unavailable)
    })
    .await
    .map_err(|_| ClientError::Busy)??;
    #[derive(Serialize)]
    struct KeyValue {
        key: String,
        value: Option<Value>,
    }

    tokio::task::spawn_blocking(move || Json(KeyValue { key, value }).into_response())
        .await
        .map_err(|_| ClientError::Unavailable.into())
}

async fn get_log(State(state): State<ApiState>) -> Result<Response, ApiError> {
    trace!("node={} GET /log", state.status.borrow().node_id);
    let commands = timeout(CLIENT_TIMEOUT, async {
        let (reply, receiver) = oneshot::channel();
        state
            .sender
            .send(Inbound::ReadCommands(reply))
            .await
            .map_err(|_| ClientError::Unavailable)?;
        receiver.await.map_err(|_| ClientError::Unavailable)
    })
    .await
    .map_err(|_| ClientError::Busy)??;
    tokio::task::spawn_blocking(move || {
        // The local suffix can contain commands from a different state machine.
        let entries: Vec<_> = commands
            .iter()
            .filter_map(|command| KeyValueCommand::parse(command).ok())
            .collect();
        Json(entries).into_response()
    })
    .await
    .map_err(|_| ClientError::Unavailable.into())
}

async fn post_query(State(state): State<ApiState>, request: Request) -> Result<Response, ApiError> {
    let content_type = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<mime::Mime>().ok());
    if !content_type.is_some_and(|media_type| {
        media_type.type_() == mime::APPLICATION
            && (media_type.subtype() == mime::JSON || media_type.suffix() == Some(mime::JSON))
    }) {
        return Err(json_error(MissingJsonContentType::default().into()));
    }
    let bytes = Bytes::from_request(request, &state)
        .await
        .map_err(|error| json_error(error.into()))?;
    let (size, command, echo) = tokio::task::spawn_blocking(move || {
        // Parsing and sizing GiB-scale JSON must not occupy a network worker.
        let Json(mut body) = Json::<Value>::from_bytes(&bytes).map_err(json_error)?;
        drop(bytes);
        KeyValueCommand::parse(&body).map_err(|error| {
            let mut location = vec!["body"];
            location.extend(error.field);
            validation_error(&location, error.code, error.message)
        })?;
        body.as_object_mut()
            .unwrap()
            .retain(|field, _| field == "key" || field == "value");
        let size = command_size(&body)
            .map_err(|error| validation_error(&["body"], "value_error", &error.to_string()))?;
        Ok::<_, ApiError>((size, body.clone(), body))
    })
    .await
    .map_err(|_| ClientError::Unavailable)??;
    let limit = if size > MAX_BATCH_BYTES {
        LARGE_WRITE_TIMEOUT
    } else {
        CLIENT_TIMEOUT
    };
    timeout(limit, async {
        let (reply, receiver) = oneshot::channel();
        state
            .sender
            .send(Inbound::ProposeWrite(command, reply))
            .await
            .map_err(|_| ClientError::Unavailable)?;
        receiver.await.map_err(|_| ClientError::OutcomeUnknown)?
    })
    .await
    .map_err(|_| ClientError::OutcomeUnknown)??;
    tokio::task::spawn_blocking(move || Json(echo).into_response())
        .await
        .map_err(|_| ClientError::Unavailable.into())
}

impl IntoResponse for ClientError {
    fn into_response(self) -> Response {
        ApiError::from(self).into_response()
    }
}

impl From<ClientError> for ApiError {
    fn from(error: ClientError) -> Self {
        match error {
            ClientError::NotLeader { leader_id } => Self(
                StatusCode::CONFLICT,
                json!({ "error": "not_leader", "leader_id": leader_id }),
            ),
            ClientError::Busy => Self(StatusCode::SERVICE_UNAVAILABLE, json!({ "error": "busy" })),
            ClientError::InvalidCommand => {
                validation_error(&["body"], "value_error", "Invalid command")
            }
            ClientError::Rejected(error) => validation_error(&["body"], error.code, &error.message),
            ClientError::Application {
                index,
                term,
                error,
                state,
            } => Self(
                StatusCode::UNPROCESSABLE_ENTITY,
                json!({
                    "detail": [{ "loc": ["body"], "type": error.code, "msg": error.message }],
                    "error": error.code, "message": error.message, "index": index,
                    "term": term, "committed": true, "state": state,
                }),
            ),
            ClientError::OutcomeUnknown => Self(
                StatusCode::GATEWAY_TIMEOUT,
                json!({ "error": "outcome_unknown", "message": "The entry may still commit; retrying can duplicate the command." }),
            ),
            ClientError::Unavailable => Self(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({ "error": "unavailable" }),
            ),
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
        (router(status, sender), receiver)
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
    async fn query_requires_a_nonempty_key_and_returns_null_when_missing() {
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
        reply.send(None).unwrap();
        let response = call.await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(body(response).await, json!({"key":"a+b c","value":null}));
    }

    #[tokio::test]
    async fn log_returns_only_key_value_pairs_in_the_order_supplied_by_the_node() {
        let (app, mut receiver) = app();
        let call =
            tokio::spawn(app.oneshot(Request::builder().uri("/log").body(Body::empty()).unwrap()));
        let Inbound::ReadCommands(reply) = receiver.recv().await.unwrap() else {
            panic!("expected log query")
        };
        reply
            .send(vec![
                json!({"key":"z","value":null,"extra":1}),
                json!({"op":"inc"}),
                json!({"key":"a","value":[true]}),
            ])
            .unwrap();
        let response = call.await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            body(response).await,
            json!([{"key":"z","value":null},{"key":"a","value":[true]}])
        );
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
            .send(Err(ClientError::NotLeader { leader_id: Some(2) }))
            .unwrap();
        let response = call.await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let value = body(response).await;
        assert_eq!(value["error"], "not_leader");
        assert_eq!(value["leader_id"], 2);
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
        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
        assert_eq!(body(response).await["error"], "outcome_unknown");
        assert!(reply.is_closed());
    }

    #[tokio::test]
    async fn rejects_oversized_proposals_and_reports_stopped_actor() {
        let (app, _receiver) = app();
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/query")
                    .header("content-type", "application/json")
                    .body(Body::from_stream(tokio_stream::iter(
                        std::iter::repeat_n(
                            Bytes::from(vec![b'x'; 64 * 1024]),
                            MAX_COMMAND_BYTES / (64 * 1024) + 1,
                        )
                        .map(Ok::<_, std::convert::Infallible>),
                    )))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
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
    async fn successful_proposal_echoes_the_pair_and_accepts_empty_keys_and_extra_fields() {
        let (app, mut receiver) = app();
        let call = tokio::spawn(
            app.oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/query")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"key":"","value":{"nested":true},"extra":1}"#,
                    ))
                    .unwrap(),
            ),
        );
        let Inbound::ProposeWrite(command, reply) = receiver.recv().await.unwrap() else {
            panic!("expected proposal")
        };
        let expected = json!({"key":"","value":{"nested":true}});
        assert_eq!(command, expected);
        reply.send(Ok(())).unwrap();
        let response = call.await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(body(response).await, expected);
    }

    #[tokio::test]
    async fn invalid_post_requests_return_structured_validation_errors() {
        let (app, mut receiver) = app();
        for (input, location) in [
            ("{", json!(["body"])),
            ("[]", json!(["body"])),
            (r#"{"value":1}"#, json!(["body", "key"])),
            (r#"{"key":42,"value":null}"#, json!(["body", "key"])),
            (r#"{"key":"test"}"#, json!(["body", "value"])),
        ] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/query")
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

    #[tokio::test]
    async fn application_rejection_reports_committed_index_and_unchanged_state() {
        let response = ClientError::Application {
            index: 6,
            term: 3,
            error: crate::state_machine::CommandError::new("counter_overflow", "out of range"),
            state: json!({"value": i64::MAX}),
        }
        .into_response();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let value = body(response).await;
        assert_eq!(value["error"], "counter_overflow");
        assert_eq!(value["committed"], true);
        assert_eq!(value["index"], 6);
        assert_eq!(value["state"], json!({"value":i64::MAX}));
    }
}
