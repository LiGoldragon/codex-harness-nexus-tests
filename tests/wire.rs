//! The Codex Harness Nexus's wire, through the public surface of
//! `codex-harness-nexus-wire`: the names of its sockets and of its Matrix
//! file.

#[test]
fn sockets_are_named_after_the_codex_harness_nexus() {
    let names = codex_harness_nexus_wire::socket_names();
    assert_eq!(names.public_nexus_socket.0, "codex-harness.sock");
    assert_eq!(names.meta_nexus_socket.0, "codex-harness-meta.sock");
    assert_eq!(
        names.public_translator_socket.0,
        "codex-harness-translator.sock"
    );
    assert_eq!(
        names.meta_translator_socket.0,
        "codex-harness-meta-translator.sock"
    );
}

#[test]
fn the_matrix_file_is_named_for_the_codex_harness() {
    assert_eq!(
        codex_harness_nexus_wire::MATRIX_FILE_NAME,
        "codex-harness-matrix.signal"
    );
}
