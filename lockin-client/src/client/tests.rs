//! Tests for the `LockinClient` namespace methods.
//!
//! Place this file at `lockin-client/src/client/tests.rs` and add
//!
//! ```ignore
//! #[cfg(test)]
//! mod tests;
//! ```
//!
//! at the bottom of `client.rs`. Being a child module of `client`, it can call the
//! private methods (`open`, `mkdir`, ...) and touch private fields.
//!
//! How it works: each test starts a tiny fake server on a loopback port, points a real
//! `LockinClient` at it, and calls `connect()`. So requests travel through the real
//! transport, dispatcher and net layers; only the server is fake. The fake server:
//!   * answers `Session(Create)` with a fixed session,
//!   * answers every keepalive with `KeepAliveOk` after a short delay (like the real
//!     server, which parks a keepalive before replying), so the session keeps renewing
//!     and stays Safe for the whole test,
//!   * answers every namespace request using a closure given by the test, and records
//!     each namespace request it receives so tests can inspect what was sent.

use super::*;

use std::time::Duration;

use futures::{SinkExt, StreamExt};
use lockin_proto::{
    codec::Codec,
    error::NamespaceError,
    message::{Message, MessageId, SessionRequest, SessionResponse},
};
use tokio::net::TcpListener;
use tokio_util::codec::Framed;

use crate::config::SessionConfig;

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

/// Handle to the running fake server.
struct FakeServer {
    addr: String,
    /// Every namespace request the server received, in order.
    namespace_requests: mpsc::UnboundedReceiver<NamespaceRequest>,
}

/// How long the fake server holds a keepalive before answering it. The real server parks
/// a keepalive for roughly `lease - slack`; this is kept short so tests stay fast, but
/// non-zero so the client does not spin in a tight keepalive loop.
const KEEPALIVE_REPLY_DELAY: Duration = Duration::from_millis(300);

fn response_envelope(id: MessageId, resp: LockinResponse) -> Envelope {
    Envelope {
        id,
        msg: Message::Response(resp),
    }
}

/// The reply to `Session(Create)`.
///
/// NOTE: if your `CreateOk.session_id` is a `SessionId` newtype instead of a `u64`,
/// wrap the value here (for example `SessionId::from(1)`).
fn create_ok() -> LockinResponse {
    LockinResponse::Session(SessionResponse::CreateOk {
        session_id: 1,
        lease_timeout_ms: 12_000,
    })
}

async fn start_fake_server(
    handler: impl Fn(&NamespaceRequest) -> LockinResponse + Send + Sync + 'static,
) -> FakeServer {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake server");
    let addr = listener.local_addr().unwrap().to_string();
    let (seen_tx, seen_rx) = mpsc::unbounded_channel::<NamespaceRequest>();
    let handler = Arc::new(handler);

    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let handler = handler.clone();
            let seen_tx = seen_tx.clone();

            tokio::spawn(async move {
                let (mut sink, mut stream) = Framed::new(stream, Codec::new()).split::<Envelope>();

                // All replies, immediate or delayed, go through one writer task, so a
                // delayed keepalive reply never blocks the read loop below.
                let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Envelope>();
                tokio::spawn(async move {
                    while let Some(env) = out_rx.recv().await {
                        if sink.send(env).await.is_err() {
                            break;
                        }
                    }
                });

                while let Some(Ok(Envelope { id, msg })) = stream.next().await {
                    let Message::Request(req) = msg else {
                        continue;
                    };

                    match req {
                        LockinRequest::Session(SessionRequest::Create) => {
                            let _ = out_tx.send(response_envelope(id, create_ok()));
                        }
                        LockinRequest::Session(SessionRequest::KeepAlive {
                            session_id, ..
                        }) => {
                            // Answer after a delay, like the real server's parked keepalive.
                            let out_tx = out_tx.clone();
                            tokio::spawn(async move {
                                tokio::time::sleep(KEEPALIVE_REPLY_DELAY).await;
                                let resp = LockinResponse::Session(SessionResponse::KeepAliveOk {
                                    session_id,
                                    lease_timeout_ms: 12_000,
                                });
                                let _ = out_tx.send(response_envelope(id, resp));
                            });
                        }
                        LockinRequest::Namespace(ns) => {
                            let resp = handler(&ns);
                            // Record before replying, so that once the client call has
                            // returned, the request is guaranteed to be visible here.
                            let _ = seen_tx.send(ns);
                            let _ = out_tx.send(response_envelope(id, resp));
                        }
                        // Any other request (for example Close) is ignored.
                        #[allow(unreachable_patterns)]
                        _ => {}
                    }
                }
            });
        }
    });

    FakeServer {
        addr,
        namespace_requests: seen_rx,
    }
}

/// NOTE: if your config structs have different fields, this is the only place to edit.
fn test_config(addr: String) -> LockinClientConfig {
    LockinClientConfig {
        addresses: vec![addr],
        max_retries: 3,
        session_config: SessionConfig {
            grace: Duration::from_secs(5),
            margin: Duration::from_secs(1),
            retry_delay: Duration::from_millis(200),
            max_create_attempts: 3,
            close_timeout: Duration::from_secs(1),
        },
    }
}

/// Starts a fake server, builds a real client, and connects it (creates a session).
async fn connected_client(
    handler: impl Fn(&NamespaceRequest) -> LockinResponse + Send + Sync + 'static,
) -> (LockinClient, FakeServer) {
    let server = start_fake_server(handler).await;
    let mut client = LockinClient::new(test_config(server.addr.clone()));
    client
        .connect()
        .await
        .expect("connect should succeed against the fake server");

    // Guard: the session must already be Safe the moment `connect()` returns. Creating a
    // session is what makes it Safe; no keepalive is needed. There is deliberately no
    // `.await` between `connect()` and this check, so no keepalive reply (the fake delays
    // them) can have arrived yet. If this fails, the Safe update made during creation was
    // lost, and every namespace call would block in `ensure_usable` until the first
    // keepalive reply.
    let state = client
        .session_state_watcher
        .clone()
        .expect("connect() should set the state watcher");
    assert_eq!(
        *state.borrow(),
        SessionState::Safe,
        "session must be Safe as soon as connect() returns"
    );

    (client, server)
}

fn ns(resp: NamespaceResponse) -> LockinResponse {
    LockinResponse::Namespace(resp)
}

fn contents_ok() -> LockinResponse {
    ns(NamespaceResponse::GetContentsOk {
        data: Bytes::from_static(b"hello"),
        content_gen: 5,
        instance: 2,
    })
}

// ---------------------------------------------------------------------------
// Happy paths: each method sends the right request and parses the right reply
// ---------------------------------------------------------------------------

#[tokio::test]
async fn open_returns_handle_and_sends_open_request() {
    let (mut client, mut server) = connected_client(|_| {
        ns(NamespaceResponse::OpenOk {
            id: 7,
            content_gen: 0,
            instance: 3,
        })
    })
    .await;

    let handle = client.open("/a/file", true).await.expect("open succeeds");
    assert_eq!(handle.id, 7);
    assert_eq!(handle.instance, 3);

    match server.namespace_requests.recv().await.unwrap() {
        NamespaceRequest::Write {
            req: NamespaceWriteRequest::Open { path, create },
            ..
        } => {
            assert_eq!(path, "/a/file");
            assert!(create);
        }
        other => panic!("unexpected request: {other:?}"),
    }
}

#[tokio::test]
async fn mkdir_returns_handle_and_sends_mkdir_request() {
    let (mut client, mut server) = connected_client(|_| {
        ns(NamespaceResponse::MkdirOk {
            id: 4,
            content_gen: 0,
            instance: 1,
        })
    })
    .await;

    let handle = client.mkdir("/dir").await.expect("mkdir succeeds");
    assert_eq!(handle.id, 4);
    assert_eq!(handle.instance, 1);

    match server.namespace_requests.recv().await.unwrap() {
        NamespaceRequest::Write {
            req: NamespaceWriteRequest::Mkdir { path },
            ..
        } => assert_eq!(path, "/dir"),
        other => panic!("unexpected request: {other:?}"),
    }
}

#[tokio::test]
async fn get_contents_returns_data_and_generation() {
    let (mut client, mut server) = connected_client(|_| contents_ok()).await;

    let content = client.get_contents(9).await.expect("get succeeds");
    assert_eq!(content.data, Bytes::from_static(b"hello"));
    assert_eq!(content.content_gen, 5);
    assert_eq!(content.instance, 2);

    match server.namespace_requests.recv().await.unwrap() {
        NamespaceRequest::Read {
            req: NamespaceReadRequest::GetContents { id },
            ..
        } => assert_eq!(id, 9),
        other => panic!("unexpected request: {other:?}"),
    }
}

#[tokio::test]
async fn set_contents_sends_expected_gen_and_returns_new_gen() {
    let (mut client, mut server) = connected_client(|_| {
        ns(NamespaceResponse::SetContentsOk {
            content_gen: 6,
            instance: 2,
        })
    })
    .await;

    let ok = client
        .set_contents(Bytes::from_static(b"new"), 5, 9)
        .await
        .expect("set succeeds");
    assert_eq!(ok.content_gen, 6);
    assert_eq!(ok.instance, 2);

    match server.namespace_requests.recv().await.unwrap() {
        NamespaceRequest::Write {
            req:
                NamespaceWriteRequest::SetContents {
                    id,
                    expected_gen,
                    data,
                },
            ..
        } => {
            assert_eq!(id, 9);
            assert_eq!(expected_gen, 5);
            assert_eq!(data, Bytes::from_static(b"new"));
        }
        other => panic!("unexpected request: {other:?}"),
    }
}

#[tokio::test]
async fn delete_succeeds_and_sends_delete_request() {
    let (mut client, mut server) = connected_client(|_| ns(NamespaceResponse::DeleteOk)).await;

    client.delete(9).await.expect("delete succeeds");

    match server.namespace_requests.recv().await.unwrap() {
        NamespaceRequest::Write {
            req: NamespaceWriteRequest::Delete { id },
            ..
        } => assert_eq!(id, 9),
        other => panic!("unexpected request: {other:?}"),
    }
}

#[tokio::test]
async fn requests_carry_the_session_id() {
    // NOTE: needs `SessionId: PartialEq`. Delete this test if it does not derive it.
    let (mut client, mut server) = connected_client(|_| ns(NamespaceResponse::DeleteOk)).await;

    let sid = client.session_id().expect("session id after connect");
    client.delete(1).await.expect("delete succeeds");

    match server.namespace_requests.recv().await.unwrap() {
        NamespaceRequest::Write { id, .. } => assert!(id == sid),
        other => panic!("unexpected request: {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Error mapping
// ---------------------------------------------------------------------------

#[tokio::test]
async fn namespace_error_is_returned_as_client_namespace_error() {
    let (mut client, _server) = connected_client(|_| {
        LockinResponse::Error(LockinServerError::NamespaceError(NamespaceError::NotFound))
    })
    .await;

    let res = client.get_contents(1).await;
    assert!(matches!(
        res,
        Err(ClientError::Namespace(NamespaceError::NotFound))
    ));
}

#[tokio::test]
async fn internal_server_error_is_returned_as_server_error() {
    let (mut client, _server) =
        connected_client(|_| LockinResponse::Error(LockinServerError::Internal("boom".into())))
            .await;

    let res = client.delete(1).await;
    assert!(matches!(
        res,
        Err(ClientError::Server(ServerError::Internal(_)))
    ));
}

#[tokio::test]
async fn wrong_success_variant_is_a_protocol_error() {
    // Server answers a get_contents with a DeleteOk.
    let (mut client, _server) = connected_client(|_| ns(NamespaceResponse::DeleteOk)).await;

    let res = client.get_contents(1).await;
    assert!(matches!(
        res,
        Err(ClientError::Protocol(ProtocolError::UnexpectedResponse))
    ));
}

// ---------------------------------------------------------------------------
// Compare-and-swap flow (stateful fake server)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn stale_generation_is_rejected_with_cas_mismatch() {
    // Tiny in-memory "file generation" held by the fake server.
    let generation = Arc::new(std::sync::Mutex::new(5u64));

    let g = generation.clone();
    let (mut client, _server) = connected_client(move |req| match req {
        NamespaceRequest::Write {
            req: NamespaceWriteRequest::SetContents { expected_gen, .. },
            ..
        } => {
            let mut current = g.lock().unwrap();
            if *expected_gen != *current {
                LockinResponse::Error(LockinServerError::NamespaceError(
                    NamespaceError::CasMismatch {
                        expected: *expected_gen,
                        current: *current,
                    },
                ))
            } else {
                *current += 1;
                ns(NamespaceResponse::SetContentsOk {
                    content_gen: *current,
                    instance: 1,
                })
            }
        }
        _ => LockinResponse::Error(LockinServerError::Internal("unexpected request".into())),
    })
    .await;

    // 1. Correct generation: succeeds and moves the file to generation 6.
    let ok = client
        .set_contents(Bytes::from_static(b"one"), 5, 1)
        .await
        .expect("first write succeeds");
    assert_eq!(ok.content_gen, 6);

    // 2. Same (now stale) generation again: rejected, and the error says what it is now.
    let res = client.set_contents(Bytes::from_static(b"two"), 5, 1).await;
    assert!(matches!(
        res,
        Err(ClientError::Namespace(NamespaceError::CasMismatch {
            expected: 5,
            current: 6
        }))
    ));

    // 3. Using the current generation works again.
    let ok = client
        .set_contents(Bytes::from_static(b"three"), 6, 1)
        .await
        .expect("write with current generation succeeds");
    assert_eq!(ok.content_gen, 7);
}

// ---------------------------------------------------------------------------
// Session-state gate (`ensure_usable`)
//
// These tests replace the client's state watcher with a channel the test controls,
// so each state can be forced without waiting for real timers.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn expired_and_closed_sessions_are_rejected_without_sending() {
    let (mut client, mut server) = connected_client(|_| contents_ok()).await;

    let (_tx_expired, rx_expired) = watch::channel(SessionState::Expired);
    client.session_state_watcher = Some(rx_expired);
    let res = client.get_contents(1).await;
    assert!(matches!(
        res,
        Err(ClientError::Session(SessionError::SessionExpired))
    ));

    let (_tx_closed, rx_closed) = watch::channel(SessionState::Closed);
    client.session_state_watcher = Some(rx_closed);
    let res = client.get_contents(1).await;
    assert!(matches!(
        res,
        Err(ClientError::Session(SessionError::Closed))
    ));

    // Nothing may have reached the server.
    assert!(server.namespace_requests.try_recv().is_err());
}

#[tokio::test]
async fn jeopardy_blocks_calls_until_session_is_safe() {
    let (mut client, _server) = connected_client(|_| contents_ok()).await;

    let (tx, rx) = watch::channel(SessionState::Jeopardy);
    client.session_state_watcher = Some(rx);

    let call = client.get_contents(1);
    tokio::pin!(call);

    // While in Jeopardy the call must stay pending.
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut call)
            .await
            .is_err(),
        "call should block while the session is in Jeopardy"
    );

    // Recovery: the same call now completes.
    tx.send(SessionState::Safe).unwrap();
    let content = call.await.expect("call completes once Safe");
    assert_eq!(content.content_gen, 5);
}

#[tokio::test]
async fn jeopardy_that_ends_in_expiry_fails_the_blocked_call() {
    let (mut client, _server) = connected_client(|_| contents_ok()).await;

    let (tx, rx) = watch::channel(SessionState::Jeopardy);
    client.session_state_watcher = Some(rx);

    let call = client.get_contents(1);
    tokio::pin!(call);

    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut call)
            .await
            .is_err()
    );

    tx.send(SessionState::Expired).unwrap();
    let res = call.await;
    assert!(matches!(
        res,
        Err(ClientError::Session(SessionError::SessionExpired))
    ));
}
