//! What the driver does when the server goes silent, closes or refuses, against a scripted Bolt peer.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::{sleep, timeout},
};

use crate::{ConfigBuilder, Graph, errors::Error, query};

const HELLO: u8 = 0x01;
const RESET: u8 = 0x0f;
const ROLLBACK: u8 = 0x13;
const RUN: u8 = 0x10;
const BEGIN: u8 = 0x11;
const DISCARD: u8 = 0x2f;
const SUCCESS: &[u8] = &[0x00, 0x03, 0xb1, 0x70, 0xa0, 0x00, 0x00];

fn config(port: u16, connection_timeout: Duration) -> ConfigBuilder {
    ConfigBuilder::default()
        .uri(format!("127.0.0.1:{port}"))
        .user("")
        .password("")
        .connection_timeout(connection_timeout)
}

fn graph(port: u16, connection_timeout: Duration) -> Graph {
    Graph::connect(config(port, connection_timeout).build().unwrap()).unwrap()
}

/// Serves one connection: HELLO is answered by `hello`, every other message by `answer`, or not if it is `None`.
async fn serve(
    listener: TcpListener,
    hello: &'static [u8],
    answer: impl Fn(u8) -> Option<&'static [u8]>,
) {
    let mut socket = accept(&listener).await;
    while let Some(message) = next_message(&mut socket).await {
        let reply = if message == HELLO {
            Some(hello)
        } else {
            answer(message)
        };
        if let Some(reply) = reply {
            socket.write_all(reply).await.unwrap();
        }
    }
}

async fn listen() -> (TcpListener, u16) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    (listener, port)
}

/// Accepts one connection and negotiates Bolt 4.4.
async fn accept(listener: &TcpListener) -> TcpStream {
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut offer = [0; 20];
    socket.read_exact(&mut offer).await.unwrap();
    socket.write_all(&[0, 0, 4, 4]).await.unwrap();
    socket
}

/// The signature of the next message, `None` once the client closed.
async fn next_message(socket: &mut TcpStream) -> Option<u8> {
    let mut message = Vec::new();
    loop {
        let size = usize::from(socket.read_u16().await.ok()?);
        if size == 0 {
            return Some(message[1]);
        }
        let start = message.len();
        message.resize(start + size, 0);
        socket.read_exact(&mut message[start..]).await.ok()?;
    }
}

#[tokio::test]
async fn a_begin_that_is_given_up_closes_its_connection() {
    let (listener, port) = listen().await;
    let (begun, has_begun) = oneshot::channel();
    let peer = tokio::spawn(async move {
        let mut socket = accept(&listener).await;
        assert_eq!(next_message(&mut socket).await, Some(HELLO));
        socket.write_all(SUCCESS).await.unwrap();
        while next_message(&mut socket).await != Some(BEGIN) {
            socket.write_all(SUCCESS).await.unwrap();
        }
        begun.send(()).unwrap();
        next_message(&mut socket).await
    });
    let graph = graph(port, Duration::from_secs(30));
    tokio::select! {
        _ = graph.start_txn() => panic!("BEGIN was never answered"),
        started = has_begun => started.unwrap(),
    }
    let after = timeout(Duration::from_secs(5), peer)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after, None, "the connection stayed open");
}

#[tokio::test]
async fn a_refused_begin_keeps_its_connection() {
    const FAILURE: &[u8] = &[
        0x00, 0x14, 0xb1, 0x7f, 0xa2, 0x84, b'c', b'o', b'd', b'e', 0x81, b'A', 0x87, b'm', b'e',
        b's', b's', b'a', b'g', b'e', 0x81, b'B', 0x00, 0x00,
    ];
    let (listener, port) = listen().await;
    let peer = tokio::spawn(async move {
        let mut socket = accept(&listener).await;
        assert_eq!(next_message(&mut socket).await, Some(HELLO));
        socket.write_all(SUCCESS).await.unwrap();
        assert_eq!(next_message(&mut socket).await, Some(BEGIN));
        socket.write_all(FAILURE).await.unwrap();
        // The next transaction comes on the same connection, after a RESET.
        assert_eq!(next_message(&mut socket).await, Some(RESET));
        socket.write_all(SUCCESS).await.unwrap();
        assert_eq!(next_message(&mut socket).await, Some(BEGIN));
        socket.write_all(SUCCESS).await.unwrap();
    });
    let graph = graph(port, Duration::from_secs(5));
    assert!(matches!(graph.start_txn().await, Err(Error::Neo4j(_))));
    let next = timeout(Duration::from_secs(5), graph.start_txn()).await;
    assert!(matches!(next, Ok(Ok(_))));
    timeout(Duration::from_secs(5), peer)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn a_server_that_never_answers_the_version_negotiation_times_out() {
    let (listener, port) = listen().await;
    let graph = graph(port, Duration::from_millis(200));
    let started = timeout(Duration::from_secs(5), graph.start_txn()).await;
    assert!(matches!(
        started.expect("the negotiation has no timeout"),
        Err(Error::ConnectionTimedOut)
    ));
    drop(listener);
}

#[tokio::test]
async fn a_server_that_stops_reading_times_out() {
    let (listener, port) = listen().await;
    let peer = tokio::spawn(async move {
        let mut socket = accept(&listener).await;
        assert_eq!(next_message(&mut socket).await, Some(HELLO));
        socket.write_all(SUCCESS).await.unwrap();
        assert_eq!(next_message(&mut socket).await, Some(BEGIN));
        socket.write_all(SUCCESS).await.unwrap();
        sleep(Duration::from_secs(60)).await;
    });
    let graph = graph(port, Duration::from_millis(500));
    let mut transaction = graph.start_txn().await.unwrap();
    let statement = query("RETURN $text").param("text", "x".repeat(64 << 20));
    let ran = timeout(Duration::from_secs(20), transaction.run(statement)).await;
    assert!(matches!(
        ran.expect("the send has no timeout"),
        Err(Error::ConnectionTimedOut)
    ));
    peer.abort();
}

#[tokio::test]
async fn a_query_whose_answer_is_lost_is_not_sent_again() {
    let (listener, port) = listen().await;
    let (runs, discards) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (seen, discarded) = (runs.clone(), discards.clone());
    let peer = tokio::spawn(async move {
        loop {
            let mut socket = accept(&listener).await;
            while let Some(message) = next_message(&mut socket).await {
                if message == DISCARD {
                    // RUN was answered; the answer to the pipelined DISCARD is lost.
                    discarded.fetch_add(1, Ordering::SeqCst);
                    break;
                }
                if message == RUN {
                    seen.fetch_add(1, Ordering::SeqCst);
                }
                socket.write_all(SUCCESS).await.unwrap();
            }
        }
    });
    let graph = graph(port, Duration::from_secs(5));
    let ran = timeout(Duration::from_secs(5), graph.run("CREATE (:Once)")).await;
    assert!(matches!(ran, Ok(Err(Error::IOError { .. }))));
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_eq!(discards.load(Ordering::SeqCst), 1);
    peer.abort();
}

#[tokio::test]
async fn a_query_waits_for_a_server_that_refuses_connections_for_a_moment() {
    let (listener, port) = listen().await;
    drop(listener);
    let peer = tokio::spawn(async move {
        sleep(Duration::from_millis(300)).await;
        let listener = TcpListener::bind(("127.0.0.1", port)).await.unwrap();
        let mut socket = accept(&listener).await;
        while next_message(&mut socket).await.is_some() {
            socket.write_all(SUCCESS).await.unwrap();
        }
    });
    let graph = graph(port, Duration::from_secs(5));
    let ran = timeout(Duration::from_secs(10), graph.run("RETURN 1")).await;
    assert!(matches!(ran, Ok(Ok(_))));
    drop(graph);
    peer.abort();
}

#[tokio::test]
async fn a_reply_may_take_longer_than_connecting() {
    let (listener, port) = listen().await;
    let peer = tokio::spawn(async move {
        let mut socket = accept(&listener).await;
        while let Some(message) = next_message(&mut socket).await {
            if message == RUN {
                sleep(Duration::from_millis(700)).await;
            }
            socket.write_all(SUCCESS).await.unwrap();
        }
    });
    let config = ConfigBuilder::default()
        .uri(format!("127.0.0.1:{port}"))
        .user("")
        .password("")
        .connection_timeout(Duration::from_millis(200))
        .response_timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let ran = Graph::connect(config).unwrap().run("RETURN 1").await;
    assert!(ran.is_ok());
    peer.abort();
}

#[tokio::test]
async fn a_server_that_never_answers_the_login_times_out() {
    let (listener, port) = listen().await;
    let peer = tokio::spawn(async move {
        let _socket = accept(&listener).await;
        sleep(Duration::from_secs(60)).await;
    });
    let config = config(port, Duration::from_millis(200)).response_timeout(Duration::from_secs(60));
    let graph = Graph::connect(config.build().unwrap()).unwrap();
    let started = timeout(Duration::from_secs(5), graph.start_txn()).await;
    assert!(matches!(started, Ok(Err(Error::ConnectionTimedOut))));
    peer.abort();
}

#[tokio::test]
async fn a_query_is_retried_while_connecting_stalls_or_the_login_is_refused() {
    const REFUSED: &[u8] = &[
        0x00, 0x14, 0xb1, 0x7f, 0xa2, 0x84, b'c', b'o', b'd', b'e', 0x81, b'A', 0x87, b'm', b'e',
        b's', b's', b'a', b'g', b'e', 0x81, b'B', 0x00, 0x00,
    ];
    let (listener, port) = listen().await;
    let peer = tokio::spawn(async move {
        // The first connection is never negotiated, the second one's login is refused.
        let (_stalled, _) = listener.accept().await.unwrap();
        let mut refused = accept(&listener).await;
        assert_eq!(next_message(&mut refused).await, Some(HELLO));
        refused.write_all(REFUSED).await.unwrap();
        let mut socket = accept(&listener).await;
        while next_message(&mut socket).await.is_some() {
            socket.write_all(SUCCESS).await.unwrap();
        }
    });
    let graph = graph(port, Duration::from_millis(300));
    let ran = timeout(Duration::from_secs(10), graph.run("RETURN 1")).await;
    assert!(matches!(ran, Ok(Ok(_))));
    drop(graph);
    peer.abort();
}

#[tokio::test]
async fn a_server_that_never_answers_begin_or_rollback_times_out() {
    for silent in [BEGIN, ROLLBACK] {
        let (listener, port) = listen().await;
        let peer = tokio::spawn(serve(listener, SUCCESS, move |message| {
            (message != silent).then_some(SUCCESS)
        }));
        let config = config(port, Duration::from_secs(60))
            .response_timeout(Duration::from_secs(60))
            .acquire_timeout(Duration::from_millis(300));
        let graph = Graph::connect(config.build().unwrap()).unwrap();
        let ended = timeout(Duration::from_secs(5), async {
            let mut transaction = graph.start_txn().await?;
            transaction.run(query("CREATE (:Once)")).await?;
            transaction.rollback().await
        })
        .await;
        assert!(matches!(ended, Ok(Err(Error::ConnectionTimedOut))));
        peer.abort();
    }
}

#[tokio::test]
async fn a_login_refused_with_no_message_is_an_error() {
    const REFUSED: &[u8] = &[
        0x00, 0x0a, 0xb1, 0x7f, 0xa1, 0x84, b'c', b'o', b'd', b'e', 0x81, b'A', 0x00, 0x00,
    ];
    let (listener, port) = listen().await;
    let peer = tokio::spawn(serve(listener, REFUSED, |_| None));
    let graph = graph(port, Duration::from_secs(5));
    let started = timeout(Duration::from_secs(5), graph.start_txn()).await;
    assert!(matches!(started, Ok(Err(Error::AuthenticationError(_)))));
    peer.abort();
}

#[tokio::test]
async fn a_connection_past_its_lifetime_is_replaced() {
    let (listener, port) = listen().await;
    let accepted = Arc::new(AtomicUsize::new(0));
    let seen = accepted.clone();
    let peer = tokio::spawn(async move {
        loop {
            let mut socket = accept(&listener).await;
            seen.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                while next_message(&mut socket).await.is_some() {
                    socket.write_all(SUCCESS).await.unwrap();
                }
            });
        }
    });
    let config = config(port, Duration::from_secs(5)).max_lifetime(Duration::from_millis(400));
    let graph = Graph::connect(config.build().unwrap()).unwrap();
    for (pause, connections) in [(0, 1), (0, 1), (600, 2), (0, 2)] {
        sleep(Duration::from_millis(pause)).await;
        let transaction = graph.start_txn().await.unwrap();
        transaction.rollback().await.unwrap();
        assert_eq!(accepted.load(Ordering::SeqCst), connections);
    }
    peer.abort();
}

#[tokio::test]
async fn a_caller_waits_for_the_pool_for_no_longer_than_the_acquire_timeout() {
    let (listener, port) = listen().await;
    let peer = tokio::spawn(serve(listener, SUCCESS, |_| Some(SUCCESS)));
    let config = config(port, Duration::from_secs(5))
        .max_connections(1)
        .acquire_timeout(Duration::from_millis(300));
    let graph = Graph::connect(config.build().unwrap()).unwrap();
    let mut held = graph.start_txn().await.unwrap();
    let waited = timeout(Duration::from_secs(5), graph.start_txn()).await;
    assert!(matches!(waited, Ok(Err(Error::ConnectionError))));
    // The connection that is in use is not touched.
    held.run(query("RETURN 1")).await.unwrap();
    held.rollback().await.unwrap();
    assert!(graph.start_txn().await.is_ok());
    peer.abort();
}

#[test]
fn only_a_failure_to_connect_stops_being_retried_after_a_while() {
    use crate::retry::Retry;

    for (retry, early, late) in [
        (Retry::Yes(()), true, true),
        (Retry::Connect(()), true, false),
        (Retry::No(()), false, false),
    ] {
        assert_eq!(retry.is_retried(false), early);
        assert_eq!(retry.is_retried(true), late);
    }
}

#[tokio::test]
async fn execute_waits_for_a_server_that_refuses_connections_for_a_moment() {
    let (listener, port) = listen().await;
    drop(listener);
    let peer = tokio::spawn(async move {
        sleep(Duration::from_millis(300)).await;
        let listener = TcpListener::bind(("127.0.0.1", port)).await.unwrap();
        let mut socket = accept(&listener).await;
        while next_message(&mut socket).await.is_some() {
            socket.write_all(SUCCESS).await.unwrap();
        }
    });
    let graph = graph(port, Duration::from_secs(5));
    let read = timeout(Duration::from_secs(10), async {
        let mut rows = graph.execute("RETURN 1").await?;
        while rows.next().await?.is_some() {}
        Ok::<_, Error>(())
    })
    .await;
    assert!(matches!(read, Ok(Ok(()))));
    peer.abort();
}
