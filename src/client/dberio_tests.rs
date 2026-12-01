//! Server-free tests for the DBerio fork's cancel and error surfaces:
//!
//! - **Attention after a dropped stream** — `Client::cancel_query` resumes at
//!   the first byte of a token whose decode was abandoned, drains whole tokens
//!   up to DONE_ATTN (also when the acknowledgement comes in a later message),
//!   and leaves the connection usable for the next request.
//! - **Every ERROR token as `QueryEvent::Error`** in wire order, with the event
//!   stream ending normally afterwards.
//!
//! The transport is a scripted in-memory socket: bytes queued in `readable`
//! are served now; bytes in `on_attention` become readable only once the
//! client has written an Attention packet (type `0x06`), the way a server
//! answers. An empty `readable` parks the reader (`Pending`) — a server that is
//! still working — so the tests can drop a stream mid-token deterministically.

use super::{Client, Connection};
use crate::tds::codec::{Encode, Packet, PacketHeader, PacketStatus};
use crate::{QueryEvent, QueryItem};
use bytes::BytesMut;
use futures_util::io::{AsyncRead, AsyncWrite};
use futures_util::{FutureExt, StreamExt, TryStreamExt};
use std::collections::VecDeque;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

// ---------------------------------------------------------------------------
// Scripted transport
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Wire {
    readable: VecDeque<u8>,
    on_attention: Vec<u8>,
    written: Vec<u8>,
    /// Offset in `written` of the next packet header not yet inspected.
    parsed: usize,
    attentions: usize,
    reader: Option<Waker>,
}

#[derive(Clone, Default)]
struct FakeServer(Arc<Mutex<Wire>>);

impl FakeServer {
    fn serve(&self, bytes: &[u8]) {
        let mut wire = self.0.lock().unwrap();
        wire.readable.extend(bytes);
        if let Some(waker) = wire.reader.take() {
            waker.wake();
        }
    }

    fn answer_attention_with(&self, bytes: &[u8]) {
        self.0.lock().unwrap().on_attention.extend_from_slice(bytes);
    }

    fn attentions(&self) -> usize {
        self.0.lock().unwrap().attentions
    }
}

impl AsyncRead for FakeServer {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let mut wire = self.0.lock().unwrap();
        if wire.readable.is_empty() {
            wire.reader = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let n = buf.len().min(wire.readable.len());
        for (slot, byte) in buf.iter_mut().zip(wire.readable.drain(..n)) {
            *slot = byte;
        }
        Poll::Ready(Ok(n))
    }
}

impl AsyncWrite for FakeServer {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut wire = self.0.lock().unwrap();
        wire.written.extend_from_slice(buf);
        // Walk the complete packets written so far (8-byte header, big-endian
        // length at bytes 2..4 including the header).
        loop {
            let at = wire.parsed;
            if wire.written.len() < at + 8 {
                break;
            }
            let len = u16::from_be_bytes([wire.written[at + 2], wire.written[at + 3]]) as usize;
            if wire.written.len() < at + len {
                break;
            }
            if wire.written[at] == 0x06 {
                wire.attentions += 1;
                let answer = std::mem::take(&mut wire.on_attention);
                wire.readable.extend(answer);
                if let Some(waker) = wire.reader.take() {
                    waker.wake();
                }
            }
            wire.parsed = at + len.max(8);
        }
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

fn client() -> (Client<FakeServer>, FakeServer) {
    let server = FakeServer::default();
    let mut connection = Connection::test_over(server.clone(), false);
    connection.test_mark_idle();
    let client = Client { connection };
    (client, server)
}

// ---------------------------------------------------------------------------
// TDS bytes
// ---------------------------------------------------------------------------

const DONE_MORE: u16 = 0x0001;
const DONE_ERROR: u16 = 0x0002;
const DONE_COUNT: u16 = 0x0010;
const DONE_ATTN: u16 = 0x0020;

fn packet(payload: &[u8], last: bool) -> Vec<u8> {
    let mut header = PacketHeader::batch(1);
    header.set_status(if last {
        PacketStatus::EndOfMessage
    } else {
        PacketStatus::NormalMessage
    });
    let mut buf = BytesMut::new();
    Packet::new(header, BytesMut::from(payload))
        .encode(&mut buf)
        .unwrap();
    buf.to_vec()
}

fn b_varchar(out: &mut Vec<u8>, s: &str) {
    let utf16: Vec<u16> = s.encode_utf16().collect();
    out.push(utf16.len() as u8);
    for unit in utf16 {
        out.extend_from_slice(&unit.to_le_bytes());
    }
}

fn us_varchar(out: &mut Vec<u8>, s: &str) {
    let utf16: Vec<u16> = s.encode_utf16().collect();
    out.extend_from_slice(&(utf16.len() as u16).to_le_bytes());
    for unit in utf16 {
        out.extend_from_slice(&unit.to_le_bytes());
    }
}

/// COLMETADATA with one `int` column.
fn int_metadata(name: &str) -> Vec<u8> {
    let mut v = vec![0x81, 1, 0];
    v.extend_from_slice(&0u32.to_le_bytes()); // user type
    v.extend_from_slice(&0u16.to_le_bytes()); // flags
    v.push(0x38); // INT4
    b_varchar(&mut v, name);
    v
}

fn int_row(value: i32) -> Vec<u8> {
    let mut v = vec![0xD1];
    v.extend_from_slice(&value.to_le_bytes());
    v
}

/// COLMETADATA with one `varbinary(8000)` column.
fn varbinary_metadata(name: &str) -> Vec<u8> {
    let mut v = vec![0x81, 1, 0];
    v.extend_from_slice(&0u32.to_le_bytes());
    v.extend_from_slice(&0u16.to_le_bytes());
    v.push(0xA5); // BIGVARBINARY
    v.extend_from_slice(&8000u16.to_le_bytes());
    b_varchar(&mut v, name);
    v
}

fn varbinary_row(value: &[u8]) -> Vec<u8> {
    let mut v = vec![0xD1];
    v.extend_from_slice(&(value.len() as u16).to_le_bytes());
    v.extend_from_slice(value);
    v
}

fn done(status: u16, rows: u64) -> Vec<u8> {
    let mut v = vec![0xFD];
    v.extend_from_slice(&status.to_le_bytes());
    v.extend_from_slice(&0xC1u16.to_le_bytes()); // cur_cmd: SELECT
    v.extend_from_slice(&rows.to_le_bytes());
    v
}

fn error(code: u32, message: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&code.to_le_bytes());
    body.push(1); // state
    body.push(16); // class
    us_varchar(&mut body, message);
    b_varchar(&mut body, "srv");
    b_varchar(&mut body, "");
    body.extend_from_slice(&1u32.to_le_bytes()); // line
    let mut v = vec![0xAA];
    v.extend_from_slice(&(body.len() as u16).to_le_bytes());
    v.extend_from_slice(&body);
    v
}

fn concat(parts: &[&[u8]]) -> Vec<u8> {
    parts.iter().flat_map(|p| p.iter().copied()).collect()
}

/// A complete answer to `SELECT 42 AS n` — used after a cancel to prove the
/// connection is in sync: if the drain stopped anywhere but the exact end of
/// the Attention acknowledgement, this decodes to garbage or an error.
fn select_42() -> Vec<u8> {
    packet(
        &concat(&[&int_metadata("n"), &int_row(42), &done(DONE_COUNT, 1)]),
        true,
    )
}

async fn expect_42(client: &mut Client<FakeServer>) {
    let stream = client.simple_query_events("SELECT 42 AS n").await.unwrap();
    let events: Vec<QueryEvent> = stream.try_collect().await.unwrap();
    let rows: Vec<i32> = events
        .iter()
        .filter_map(|event| match event {
            QueryEvent::Item(QueryItem::Row(row)) => row.get::<i32, _>(0),
            _ => None,
        })
        .collect();
    assert_eq!(rows, vec![42], "the next request must read its own answer");
}

/// Polls the next event once without waiting.
fn poll_now<S: futures_util::Stream + Unpin>(stream: &mut S) -> Option<Option<S::Item>> {
    stream.next().now_or_never()
}

// ---------------------------------------------------------------------------
// Fork ④ — Attention after dropping a stream
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cancel_before_the_first_token_reuses_the_connection() {
    let (mut client, server) = client();
    // The server is still working (nothing to read yet); it answers the
    // Attention with DONE(ATTN), and later answers the next query.
    server.answer_attention_with(&packet(&done(DONE_ATTN, 0), true));

    let mut stream = client.simple_query_events("WAITFOR DELAY '01:00'").await.unwrap();
    assert!(poll_now(&mut stream).is_none(), "nothing has arrived yet");
    drop(stream);

    client.cancel_query().await.unwrap();
    assert_eq!(server.attentions(), 1);

    server.serve(&select_42());
    expect_42(&mut client).await;
}

#[tokio::test]
async fn cancel_in_the_middle_of_a_row_resumes_at_the_token_start() {
    let (mut client, server) = client();
    // Row 2's value is a byte-perfect DONE(ATTN) token. A drain that resumed
    // where the dropped decode stopped (right after the row's length prefix)
    // would take it for the acknowledgement, return early and leave the real
    // tail on the wire for the next query to misread.
    let fake_ack = done(DONE_ATTN | DONE_COUNT, 777);
    let row2 = varbinary_row(&fake_ack);
    let (row2_head, row2_tail) = row2.split_at(3); // 0xD1 + u16 length

    server.serve(&packet(
        &concat(&[&varbinary_metadata("b"), &varbinary_row(b"one"), row2_head]),
        false,
    ));
    // The rest of the response, cut short by the Attention, then the ack.
    server.answer_attention_with(&packet(
        &concat(&[row2_tail, &varbinary_row(b"three"), &done(DONE_ATTN, 0)]),
        true,
    ));

    let mut stream = client.simple_query_events("SELECT b FROM t").await.unwrap();
    assert!(matches!(
        poll_now(&mut stream),
        Some(Some(Ok(QueryEvent::Item(QueryItem::Metadata(_)))))
    ));
    assert!(matches!(
        poll_now(&mut stream),
        Some(Some(Ok(QueryEvent::Item(QueryItem::Row(_)))))
    ));
    // Row 2 is now half-decoded: the decoder holds its header and waits.
    assert!(poll_now(&mut stream).is_none());
    drop(stream);
    assert!(
        client.connection.is_mid_token(),
        "the stream was dropped inside a token"
    );

    let ack = client.connection.cancel_request().await.unwrap();
    assert_eq!(
        ack.row_count(),
        None,
        "the real acknowledgement, not the DONE(ATTN) bytes inside row 2"
    );
    assert!(!client.connection.is_mid_token());

    server.serve(&select_42());
    expect_42(&mut client).await;
}

#[tokio::test]
async fn a_plain_done_before_the_acknowledgement_does_not_end_the_drain() {
    let (mut client, server) = client();
    server.serve(&packet(
        &concat(&[&int_metadata("n"), &int_row(1)]),
        false,
    ));
    // The server finished the batch (a final DONE, an error and end of
    // message) before it saw the Attention, then acknowledges it in a message
    // of its own.
    let finished = packet(
        &concat(&[
            &int_row(2),
            &done(DONE_MORE | DONE_COUNT, 2),
            &error(8134, "Divide by zero error encountered."),
            &done(DONE_ERROR, 0),
        ]),
        true,
    );
    let ack = packet(&done(DONE_ATTN, 0), true);
    server.answer_attention_with(&concat(&[&finished, &ack]));

    let mut stream = client.simple_query_events("SELECT n FROM t").await.unwrap();
    assert!(poll_now(&mut stream).is_some()); // metadata
    assert!(poll_now(&mut stream).is_some()); // row 1
    assert!(poll_now(&mut stream).is_none()); // waiting between tokens
    drop(stream);

    client.cancel_query().await.unwrap();

    server.serve(&select_42());
    expect_42(&mut client).await;
}

/// Regression guard only: this passes with or without the fork's drain change,
/// because writing the Attention already clears `flushed`. The case the change
/// fixes — the cancelled response's end-of-message read *during* the drain —
/// is `a_plain_done_before_the_acknowledgement_does_not_end_the_drain`.
#[tokio::test]
async fn cancel_after_the_whole_response_was_read_still_gets_the_acknowledgement() {
    let (mut client, server) = client();
    server.serve(&select_42());
    server.answer_attention_with(&packet(&done(DONE_ATTN, 0), true));

    // The whole response was read (end of message) before the cancel was sent.
    let stream = client.simple_query_events("SELECT 42 AS n").await.unwrap();
    let _: Vec<QueryEvent> = stream.try_collect().await.unwrap();

    client.cancel_query().await.unwrap();
    assert_eq!(server.attentions(), 1);

    server.serve(&select_42());
    expect_42(&mut client).await;
}

#[tokio::test]
async fn an_unanswered_attention_keeps_waiting_so_the_caller_must_bound_it() {
    let (mut client, server) = client();
    server.serve(&packet(&concat(&[&int_metadata("n"), &int_row(1)]), false));
    // No answer to the Attention at all.

    let mut stream = client.simple_query_events("SELECT n FROM t").await.unwrap();
    assert!(poll_now(&mut stream).is_some());
    assert!(poll_now(&mut stream).is_some());
    drop(stream);

    let waited = tokio::time::timeout(Duration::from_millis(50), client.cancel_query()).await;
    assert!(waited.is_err(), "no acknowledgement -> the drain does not return");
    assert_eq!(server.attentions(), 1, "the Attention itself was sent");
}

// ---------------------------------------------------------------------------
// Fork ③ — every ERROR token as an event
// ---------------------------------------------------------------------------

#[tokio::test]
async fn every_error_of_a_batch_is_an_event_in_wire_order() {
    let (mut client, server) = client();
    // SELECT 1/0; SELECT 42 AS n; SELECT * FROM missing
    server.serve(&packet(
        &concat(&[
            &error(8134, "Divide by zero error encountered."),
            &done(DONE_MORE | DONE_ERROR, 0),
            &int_metadata("n"),
            &int_row(42),
            &done(DONE_MORE | DONE_COUNT, 1),
            &error(208, "Invalid object name 'missing'."),
            &done(DONE_ERROR, 0),
        ]),
        true,
    ));

    let stream = client.simple_query_events("…").await.unwrap();
    let events: Vec<QueryEvent> = stream
        .try_collect()
        .await
        .expect("server errors are events; the stream itself ends cleanly");

    let shape: Vec<String> = events
        .iter()
        .map(|event| match event {
            QueryEvent::Error(error) => format!("error {}", error.code()),
            QueryEvent::Item(QueryItem::Metadata(_)) => "meta".into(),
            QueryEvent::Item(QueryItem::Row(_)) => "row".into(),
            QueryEvent::Done(..) => "done".into(),
            QueryEvent::Message(_) => "message".into(),
        })
        .collect();
    assert_eq!(
        shape,
        ["error 8134", "done", "meta", "row", "done", "error 208", "done"]
    );
}

#[tokio::test]
async fn the_plain_stream_still_ends_with_only_the_first_error() {
    let (mut client, server) = client();
    server.serve(&packet(
        &concat(&[
            &error(8134, "Divide by zero error encountered."),
            &done(DONE_MORE | DONE_ERROR, 0),
            &int_metadata("n"),
            &int_row(42),
            &done(DONE_MORE | DONE_COUNT, 1),
            &error(208, "Invalid object name 'missing'."),
            &done(DONE_ERROR, 0),
        ]),
        true,
    ));

    let result = client.simple_query("…").await;
    let error = match result {
        Ok(stream) => stream.into_results().await.expect_err("first error at the end"),
        Err(error) => error,
    };
    assert_eq!(error.code(), Some(8134));
}

/// A `query`/`simple_query` stream skipped the tokens before the first result
/// set — including an early ERROR — before `with_messages()`. That error must
/// still surface (as the trailing `Err`) even though a later error was yielded
/// as an event.
#[tokio::test]
async fn an_error_skipped_before_with_messages_still_surfaces() {
    let (mut client, server) = client();
    server.serve(&packet(
        &concat(&[
            &error(8134, "Divide by zero error encountered."),
            &done(DONE_MORE | DONE_ERROR, 0),
            &int_metadata("n"),
            &int_row(42),
            &done(DONE_MORE | DONE_COUNT, 1),
            &error(208, "Invalid object name 'missing'."),
            &done(DONE_ERROR, 0),
        ]),
        true,
    ));

    let mut stream = client.simple_query("…").await.unwrap().with_messages();
    let mut event_errors = Vec::new();
    let mut trailing = None;
    while let Some(item) = stream.next().await {
        match item {
            Ok(QueryEvent::Error(error)) => event_errors.push(error.code()),
            Ok(_) => {}
            Err(error) => trailing = error.code(),
        }
    }
    assert_eq!(event_errors, vec![208]);
    assert_eq!(trailing, Some(8134), "the skipped first error is not lost");
}

/// `SELECT 1/0; SELECT 42; SELECT 1/0` on one line: the skipped first error and
/// the later event are byte-for-byte the same ERROR token. The trailing `Err`
/// is still the skipped one and must not be taken for the event (T001-r2
/// L-r2-1 — a value comparison dropped it, losing one of the two errors).
#[tokio::test]
async fn a_skipped_error_identical_to_a_later_event_still_surfaces() {
    let (mut client, server) = client();
    let divide = error(8134, "Divide by zero error encountered.");
    server.serve(&packet(
        &concat(&[
            &divide,
            &done(DONE_MORE | DONE_ERROR, 0),
            &int_metadata("n"),
            &int_row(42),
            &done(DONE_MORE | DONE_COUNT, 1),
            &divide,
            &done(DONE_ERROR, 0),
        ]),
        true,
    ));

    let mut stream = client.simple_query("…").await.unwrap().with_messages();
    let mut event_errors = Vec::new();
    let mut trailing = None;
    while let Some(item) = stream.next().await {
        match item {
            Ok(QueryEvent::Error(error)) => event_errors.push(error.code()),
            Ok(_) => {}
            Err(error) => trailing = error.code(),
        }
    }
    assert_eq!(event_errors, vec![8134]);
    assert_eq!(trailing, Some(8134), "both divide-by-zero errors are reported");
}

/// The same identical pair through `simple_query_events`, which skips nothing:
/// the trailing repeat of the first event is dropped as before.
#[tokio::test]
async fn identical_errors_without_skipping_are_two_events_and_no_trailing_err() {
    let (mut client, server) = client();
    let divide = error(8134, "Divide by zero error encountered.");
    server.serve(&packet(
        &concat(&[
            &divide,
            &done(DONE_MORE | DONE_ERROR, 0),
            &divide,
            &done(DONE_ERROR, 0),
        ]),
        true,
    ));

    let stream = client.simple_query_events("…").await.unwrap();
    let items: Vec<_> = stream.collect().await;
    let errors: Vec<_> = items
        .iter()
        .filter_map(|item| match item {
            Ok(QueryEvent::Error(error)) => Some(error.code()),
            _ => None,
        })
        .collect();
    assert_eq!(errors, vec![8134, 8134]);
    assert!(items.iter().all(Result::is_ok), "no trailing Err: {items:?}");
}

// ---------------------------------------------------------------------------
// Large values (PLP) spanning many packets
// ---------------------------------------------------------------------------

/// COLMETADATA with one `varbinary(max)` column (PLP).
fn varbinary_max_metadata(name: &str) -> Vec<u8> {
    let mut v = vec![0x81, 1, 0];
    v.extend_from_slice(&0u32.to_le_bytes());
    v.extend_from_slice(&0u16.to_le_bytes());
    v.push(0xA5);
    v.extend_from_slice(&0xFFFFu16.to_le_bytes());
    b_varchar(&mut v, name);
    v
}

/// A ROW with a PLP value sent as `chunk`-sized chunks.
fn plp_row(value: &[u8], chunk: usize) -> Vec<u8> {
    let mut v = vec![0xD1];
    v.extend_from_slice(&(value.len() as u64).to_le_bytes());
    for part in value.chunks(chunk) {
        v.extend_from_slice(&(part.len() as u32).to_le_bytes());
        v.extend_from_slice(part);
    }
    v.extend_from_slice(&0u32.to_le_bytes());
    v
}

/// Splits a message payload into packets of at most `size` payload bytes.
fn packets(payload: &[u8], size: usize, last: bool) -> Vec<u8> {
    let parts: Vec<&[u8]> = payload.chunks(size).collect();
    let n = parts.len();
    parts
        .iter()
        .enumerate()
        .flat_map(|(i, part)| packet(part, last && i + 1 == n))
        .collect()
}

const MIB: usize = 1024 * 1024;
const BIG: usize = 4 * MIB;

/// Value sizes for the buffer-release tests. `capacity()` after `split_to` is
/// only the room left behind the read position, so a value ending near the end
/// of its (power-of-two) allocation used to look small and keep the whole
/// allocation: 7 MiB, 7.5 MiB, 3.88 MiB and 1.86 MiB all did (T001-r2 M-r2-1).
const SIZES: [usize; 5] = [BIG, 7 * MIB, 7 * MIB + MIB / 2, 4_068_474, 1_950_351];

/// The connection's read buffer no longer holds a multi-megabyte allocation.
/// Looks at the whole allocation (`try_reclaim`), not at `capacity()`.
fn assert_released(client: &mut Client<FakeServer>, what: &str) {
    assert!(
        !client.connection.buffer_holds(MIB),
        "{what}: the read buffer still holds a large allocation"
    );
}

#[tokio::test]
async fn cancel_in_the_middle_of_a_value_spanning_many_packets() {
    for size in SIZES {
        let (mut client, server) = client();
        let value: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
        let row = plp_row(&value, 8000);
        let message = concat(&[&varbinary_max_metadata("blob"), &row, &done(DONE_ATTN, 0)]);
        let all = packets(&message, 4088, true);
        // About a third of the packets now: the row is cut many chunks in.
        let packet_len = 4088 + 8;
        let cut = (all.len() / packet_len / 3) * packet_len;
        server.serve(&all[..cut]);
        server.answer_attention_with(&all[cut..]);

        let mut stream = client.simple_query_events("SELECT blob FROM t").await.unwrap();
        assert!(matches!(
            poll_now(&mut stream),
            Some(Some(Ok(QueryEvent::Item(QueryItem::Metadata(_)))))
        ));
        assert!(poll_now(&mut stream).is_none(), "the value is still arriving");
        drop(stream);
        assert!(client.connection.is_mid_token());

        let ack = client.connection.cancel_request().await.unwrap();
        assert!(ack.row_count().is_none());
        assert_released(&mut client, &format!("{size} bytes, after the cancel"));

        server.serve(&select_42());
        expect_42(&mut client).await;
    }
}

/// A stream dropped in the middle of a huge value and *not* cancelled: the next
/// request's `flush_stream` drains the rest of the response and must also let
/// the grown buffer go (no token boundary is reached on this path).
#[tokio::test]
async fn dropping_a_huge_value_without_cancel_does_not_keep_its_buffer() {
    for size in SIZES {
        let (mut client, server) = client();
        let value: Vec<u8> = (0..size).map(|i| (i % 249) as u8).collect();
        let message = concat(&[
            &varbinary_max_metadata("blob"),
            &plp_row(&value, 8000),
            &done(DONE_COUNT, 1),
        ]);
        let all = packets(&message, 4088, true);
        let packet_len = 4088 + 8;
        let cut = (all.len() / packet_len * 2 / 3) * packet_len;
        server.serve(&all[..cut]);

        let mut stream = client.simple_query_events("SELECT blob FROM t").await.unwrap();
        assert!(matches!(
            poll_now(&mut stream),
            Some(Some(Ok(QueryEvent::Item(QueryItem::Metadata(_)))))
        ));
        assert!(poll_now(&mut stream).is_none(), "the value is still arriving");
        drop(stream);

        server.serve(&all[cut..]);
        client.connection.flush_stream().await.unwrap();
        assert_released(&mut client, &format!("{size} bytes, after flush_stream"));

        server.serve(&select_42());
        expect_42(&mut client).await;
    }
}

#[tokio::test]
async fn reading_a_huge_value_does_not_keep_its_buffer() {
    for size in SIZES {
        let (mut client, server) = client();
        let value: Vec<u8> = (0..size).map(|i| (i % 253) as u8).collect();
        let message = concat(&[
            &varbinary_max_metadata("blob"),
            &plp_row(&value, 8000),
            &done(DONE_COUNT, 1),
        ]);
        server.serve(&packets(&message, 4088, true));

        let stream = client.simple_query_events("SELECT blob FROM t").await.unwrap();
        let events: Vec<QueryEvent> = stream.try_collect().await.unwrap();
        let got = events.iter().find_map(|event| match event {
            QueryEvent::Item(QueryItem::Row(row)) => row.get::<&[u8], _>(0).map(<[u8]>::len),
            _ => None,
        });
        assert_eq!(got, Some(size));
        assert_released(&mut client, &format!("{size} bytes, right after the value"));

        // Small requests afterwards fit in whatever is left and never grow the
        // buffer again — the release must not depend on a later reallocation.
        for _ in 0..20 {
            server.serve(&select_42());
            expect_42(&mut client).await;
        }
        assert_released(&mut client, &format!("{size} bytes, after 20 small queries"));
    }
}

/// The release check itself sees a kept allocation (guards `assert_released`
/// against passing vacuously).
#[tokio::test]
async fn a_buffer_that_held_a_huge_token_is_seen_as_held_until_released() {
    use crate::SqlReadBytes;

    let server = FakeServer::default();
    let payload = vec![7u8; 3 * MIB];
    server.serve(&packets(&payload, 4088, true));
    let mut conn = Connection::test_over(server, false);

    conn.begin_token();
    let mut sink = vec![0u8; 3 * MIB - 16];
    futures_util::AsyncReadExt::read_exact(&mut conn, &mut sink).await.unwrap();
    assert!(conn.buffer_holds(MIB), "mid-token the allocation is large");
    conn.end_token();
    assert!(!conn.buffer_holds(MIB), "the token ended: released");
    assert_eq!(conn.read_u8().await.unwrap(), 7, "the rest is kept");
}

// ---------------------------------------------------------------------------
// The bookmark itself
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_rewound_token_is_read_again_from_its_first_byte() {
    use crate::SqlReadBytes;

    let server = FakeServer::default();
    server.serve(&packet(&[1, 2, 3, 4, 5, 6], true));
    let mut conn = Connection::test_over(server, false);

    conn.begin_token();
    assert_eq!(conn.read_u8().await.unwrap(), 1);
    assert_eq!(conn.read_u16_le().await.unwrap(), u16::from_le_bytes([2, 3]));
    assert!(conn.rewind_partial_token());

    conn.begin_token();
    assert_eq!(conn.read_u8().await.unwrap(), 1, "same token, from its start");
    conn.read_u16_le().await.unwrap();
    conn.end_token();
    assert!(!conn.rewind_partial_token(), "nothing to rewind at a boundary");

    assert_eq!(conn.read_u8().await.unwrap(), 4, "the committed bytes are gone");
}

// ---------------------------------------------------------------------------
// Transaction and database state from ENVCHANGE (no round trip)
// ---------------------------------------------------------------------------

const DESC: [u8; 8] = [0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88];

fn envchange(ty: u8, value: &[u8]) -> Vec<u8> {
    let mut v = vec![0xE3];
    v.extend_from_slice(&((1 + value.len()) as u16).to_le_bytes());
    v.push(ty);
    v.extend_from_slice(value);
    v
}

/// `BeginTransaction` (8): new value = the 8-byte descriptor, old value empty.
fn begin_tran() -> Vec<u8> {
    let mut value = vec![8];
    value.extend_from_slice(&DESC);
    value.push(0);
    envchange(8, &value)
}

/// `CommitTransaction` (9) / `RollbackTransaction` (10) / `TransactionEnded`
/// (17): new value empty, old value = the descriptor.
fn end_tran(ty: u8) -> Vec<u8> {
    let mut value = vec![0, 8];
    value.extend_from_slice(&DESC);
    envchange(ty, &value)
}

fn database_change(new: &str, old: &str) -> Vec<u8> {
    let mut value = Vec::new();
    b_varchar(&mut value, new);
    b_varchar(&mut value, old);
    envchange(1, &value)
}

async fn run_to_end(client: &mut Client<FakeServer>, sql: &str) -> Vec<QueryEvent> {
    let stream = client.simple_query_events(sql).await.unwrap();
    stream.try_collect().await.unwrap()
}

#[tokio::test]
async fn begin_and_commit_are_tracked_without_a_round_trip() {
    let (mut client, server) = client();
    assert!(!client.in_transaction());

    server.serve(&packet(&concat(&[&begin_tran(), &done(0, 0)]), true));
    run_to_end(&mut client, "BEGIN TRANSACTION").await;
    assert!(client.in_transaction());

    // A nested BEGIN/COMMIT pair (@@TRANCOUNT 1 -> 2 -> 1) sends no ENVCHANGE.
    server.serve(&packet(&concat(&[&done(DONE_MORE, 0), &done(0, 0)]), true));
    run_to_end(&mut client, "BEGIN TRAN; COMMIT").await;
    assert!(client.in_transaction(), "still inside the outer transaction");

    server.serve(&packet(&concat(&[&end_tran(9), &done(0, 0)]), true));
    run_to_end(&mut client, "COMMIT").await;
    assert!(!client.in_transaction());
}

/// `SET IMPLICIT_TRANSACTIONS ON` — the server opens the transaction itself
/// when the first statement runs and announces it the same way.
#[tokio::test]
async fn an_implicit_transaction_is_tracked_like_an_explicit_one() {
    let (mut client, server) = client();
    server.serve(&packet(
        &concat(&[
            &begin_tran(),
            &int_metadata("n"),
            &int_row(1),
            &done(DONE_COUNT, 1),
        ]),
        true,
    ));
    run_to_end(&mut client, "SELECT n FROM t").await;
    assert!(client.in_transaction());
}

/// `XACT_ABORT ON` (or a batch-aborting error such as a deadlock): the server
/// rolls the transaction back inside the failing batch.
#[tokio::test]
async fn a_rollback_the_server_does_inside_a_failing_batch_is_seen() {
    let (mut client, server) = client();
    server.serve(&packet(&concat(&[&begin_tran(), &done(0, 0)]), true));
    run_to_end(&mut client, "BEGIN TRANSACTION").await;
    assert!(client.in_transaction());

    server.serve(&packet(
        &concat(&[
            &done(DONE_MORE | DONE_COUNT, 1),
            &error(8134, "Divide by zero error encountered."),
            &end_tran(10),
            &done(DONE_ERROR, 0),
        ]),
        true,
    ));
    let events = run_to_end(&mut client, "UPDATE t SET a = 1; SELECT 1/0").await;
    assert!(events.iter().any(|e| matches!(e, QueryEvent::Error(_))));
    assert!(!client.in_transaction(), "the server rolled back");
}

/// A statement-level error with `XACT_ABORT OFF` leaves the transaction open:
/// no ENVCHANGE, the state stays.
#[tokio::test]
async fn a_statement_error_without_a_rollback_keeps_the_transaction() {
    let (mut client, server) = client();
    server.serve(&packet(&concat(&[&begin_tran(), &done(0, 0)]), true));
    run_to_end(&mut client, "BEGIN TRANSACTION").await;

    server.serve(&packet(
        &concat(&[
            &error(208, "Invalid object name 'missing'."),
            &done(DONE_ERROR, 0),
        ]),
        true,
    ));
    run_to_end(&mut client, "SELECT * FROM missing").await;
    assert!(client.in_transaction());
}

/// The ENVCHANGE can sit in the part of the response that only the Attention
/// drain reads (the stream was dropped before it): the drain still applies it.
#[tokio::test]
async fn a_rollback_read_by_the_attention_drain_is_seen() {
    let (mut client, server) = client();
    server.serve(&packet(&concat(&[&begin_tran(), &done(0, 0)]), true));
    run_to_end(&mut client, "BEGIN TRANSACTION").await;

    server.serve(&packet(&concat(&[&int_metadata("n"), &int_row(1)]), false));
    // XACT_ABORT ON: the Attention aborts the transaction.
    server.answer_attention_with(&packet(
        &concat(&[&int_row(2), &end_tran(10), &done(DONE_ATTN, 0)]),
        true,
    ));
    let mut stream = client.simple_query_events("SELECT n FROM t").await.unwrap();
    assert!(poll_now(&mut stream).is_some()); // metadata
    assert!(poll_now(&mut stream).is_some()); // row 1
    drop(stream);
    assert!(client.in_transaction(), "not read yet");

    client.cancel_query().await.unwrap();
    assert!(!client.in_transaction(), "the drain applied the rollback");

    server.serve(&select_42());
    expect_42(&mut client).await;
}

#[tokio::test]
async fn an_attention_without_a_rollback_keeps_the_transaction() {
    let (mut client, server) = client();
    server.serve(&packet(&concat(&[&begin_tran(), &done(0, 0)]), true));
    run_to_end(&mut client, "BEGIN TRANSACTION").await;

    server.serve(&packet(&concat(&[&int_metadata("n"), &int_row(1)]), false));
    server.answer_attention_with(&packet(&done(DONE_ATTN, 0), true));
    let mut stream = client.simple_query_events("SELECT n FROM t").await.unwrap();
    assert!(poll_now(&mut stream).is_some());
    drop(stream);
    client.cancel_query().await.unwrap();
    assert!(client.in_transaction(), "XACT_ABORT OFF: the transaction stays");
}

#[tokio::test]
async fn transaction_ended_clears_the_transaction() {
    let (mut client, server) = client();
    server.serve(&packet(&concat(&[&begin_tran(), &done(0, 0)]), true));
    run_to_end(&mut client, "BEGIN TRANSACTION").await;

    server.serve(&packet(&concat(&[&end_tran(17), &done(0, 0)]), true));
    run_to_end(&mut client, "COMMIT").await;
    assert!(!client.in_transaction());
}

#[tokio::test]
async fn the_current_database_follows_use() {
    let (mut client, server) = client();
    assert_eq!(client.database(), None);

    server.serve(&packet(
        &concat(&[&database_change("Sales", "master"), &done(0, 0)]),
        true,
    ));
    run_to_end(&mut client, "USE [Sales]").await;
    assert_eq!(client.database(), Some("Sales"));

    // A failing USE sends no ENVCHANGE — the database stays.
    server.serve(&packet(
        &concat(&[&error(911, "Database 'nope' does not exist."), &done(DONE_ERROR, 0)]),
        true,
    ));
    run_to_end(&mut client, "USE [nope]").await;
    assert_eq!(client.database(), Some("Sales"));
}
