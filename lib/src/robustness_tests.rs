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
const RUN: u8 = 0x10;
const BEGIN: u8 = 0x11;
const SUCCESS: &[u8] = &[0x00, 0x03, 0xb1, 0x70, 0xa0, 0x00, 0x00];

fn graph(port: u16, connection_timeout: Duration) -> Graph {
    let config = ConfigBuilder::default()
        .uri(format!("127.0.0.1:{port}"))
        .user("")
        .password("")
        .connection_timeout(connection_timeout)
        .build()
        .unwrap();
    Graph::connect(config).unwrap()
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
    let after = timeout(Duration::from_secs(5), peer).await.unwrap().unwrap();
    assert_eq!(after, None, "the connection stayed open");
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
