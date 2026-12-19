//! A WebSocket frame, as Codex's app-server speaks over its Unix socket,
//! through the public surface of `codex_harness::codex::framing`: what a
//! client writes a server reads, a server's frame needs no mask, a message in
//! fragments is put together, a message longer than its bound is dropped
//! without being held, and an upgrade is told by its status. A server's
//! frames are written by the tests' own fake app-server framing.

use codex_harness::codex::framing::{
    client_text, receive, upgraded, Received, CONTINUATION, FINAL, MASKED, PING, TEXT,
};
use codex_harness_nexus_tests::app_server::{server_frame, server_text};
use signal::MAXIMUM_SIGNAL_BYTES;

#[test]
fn a_client_text_is_read_back_by_the_reader_of_a_server() {
    for length in [0usize, 5, 125, 126, 70_000] {
        let text = "x".repeat(length);
        let frame = client_text(&text, [1, 2, 3, 4]);
        assert_eq!(
            receive(&mut frame.as_slice(), MAXIMUM_SIGNAL_BYTES).expect("a frame"),
            Received::Text(text)
        );
    }
}

#[test]
fn a_server_text_needs_no_mask() {
    let frame = server_text("{}");
    assert_eq!(frame[1] & MASKED, 0);
    assert_eq!(
        receive(&mut frame.as_slice(), MAXIMUM_SIGNAL_BYTES).expect("a frame"),
        Received::Text("{}".into())
    );
}

#[test]
fn a_message_in_fragments_is_put_together_and_a_ping_is_told() {
    let mut bytes = vec![TEXT, 2, b'a', b'b'];
    bytes.extend_from_slice(&[FINAL | CONTINUATION, 1, b'c']);
    assert_eq!(
        receive(&mut bytes.as_slice(), MAXIMUM_SIGNAL_BYTES).expect("a message"),
        Received::Text("abc".into())
    );
    let ping = server_frame(FINAL | PING, b"x");
    assert_eq!(
        receive(&mut ping.as_slice(), MAXIMUM_SIGNAL_BYTES).expect("a ping"),
        Received::Ping(b"x".to_vec())
    );
}

#[test]
fn a_message_longer_than_its_bound_is_dropped_and_the_next_one_is_read() {
    // Whole, in one frame, and in fragments each within the bound but not
    // together: each is dropped, and the message after it is read whole.
    let bound = 64;
    let long = "y".repeat(bound + 1);
    let mut bytes = server_text(&long);
    bytes.extend(server_frame(TEXT, &[b'z'; 40]));
    bytes.extend(server_frame(FINAL | CONTINUATION, &[b'z'; 40]));
    bytes.extend(server_text("{}"));
    let mut reader = bytes.as_slice();
    assert_eq!(
        receive(&mut reader, bound).expect("dropped"),
        Received::Oversized(bound as u64 + 1)
    );
    assert_eq!(
        receive(&mut reader, bound).expect("dropped"),
        Received::Oversized(80)
    );
    assert_eq!(
        receive(&mut reader, bound).expect("the next"),
        Received::Text("{}".into())
    );
}

#[test]
fn a_length_a_peer_states_is_not_allocated() {
    // A frame that states a terabyte and carries a few bytes: nothing of the
    // length stated is held, and the reader ends at the bytes' end.
    let mut bytes = vec![FINAL | TEXT, 127];
    bytes.extend_from_slice(&(1u64 << 40).to_be_bytes());
    bytes.extend_from_slice(b"{}");
    let read = receive(&mut bytes.as_slice(), MAXIMUM_SIGNAL_BYTES);
    assert_eq!(
        read.expect_err("the bytes end").kind(),
        std::io::ErrorKind::UnexpectedEof
    );
}

#[test]
fn an_upgrade_is_told_by_its_status() {
    let mut accepted = b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\r\n".as_slice();
    assert!(upgraded(&mut accepted).expect("a head"));
    let mut refused = b"HTTP/1.1 400 Bad Request\r\n\r\n".as_slice();
    assert!(!upgraded(&mut refused).expect("a head"));
}
