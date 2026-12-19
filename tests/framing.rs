//! A WebSocket frame, as Codex's app-server speaks over its Unix socket,
//! through the public surface of `codex_harness::codex::framing`: what a
//! client writes a server reads, a message in fragments is put together, and
//! an upgrade is told by its status.

use codex_harness::codex::framing::{
    client_text, receive, server_frame, server_text, upgraded, Received, CONTINUATION, FINAL,
    MASKED, PING, TEXT,
};

#[test]
fn a_client_text_is_read_back_by_the_reader_of_a_server() {
    for length in [0usize, 5, 125, 126, 70_000] {
        let text = "x".repeat(length);
        let frame = client_text(&text, [1, 2, 3, 4]);
        assert_eq!(
            receive(&mut frame.as_slice()).expect("a frame"),
            Received::Text(text)
        );
    }
}

#[test]
fn a_server_text_needs_no_mask() {
    let frame = server_text("{}");
    assert_eq!(frame[1] & MASKED, 0);
    assert_eq!(
        receive(&mut frame.as_slice()).expect("a frame"),
        Received::Text("{}".into())
    );
}

#[test]
fn a_message_in_fragments_is_put_together_and_a_ping_is_told() {
    let mut bytes = vec![TEXT, 2, b'a', b'b'];
    bytes.extend_from_slice(&[FINAL | CONTINUATION, 1, b'c']);
    assert_eq!(
        receive(&mut bytes.as_slice()).expect("a message"),
        Received::Text("abc".into())
    );
    let ping = server_frame(PING, b"x");
    assert_eq!(
        receive(&mut ping.as_slice()).expect("a ping"),
        Received::Ping(b"x".to_vec())
    );
}

#[test]
fn an_upgrade_is_told_by_its_status() {
    let mut accepted = b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\r\n".as_slice();
    assert!(upgraded(&mut accepted).expect("a head"));
    let mut refused = b"HTTP/1.1 400 Bad Request\r\n\r\n".as_slice();
    assert!(!upgraded(&mut refused).expect("a head"));
}
