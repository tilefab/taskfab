//! The generated code in `src/generated/` is the output of the `.proto` files: this test
//! generates it again and compares. Run it with `TASKFAB_BLESS=1` to write the new code
//! after a change of a `.proto` file.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers fail the test on any unexpected value"
)]

use std::path::Path;

#[test]
fn the_generated_code_matches_the_proto_files() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let out = std::env::temp_dir().join(format!("taskfab-protocol-gen-{}", std::process::id()));
    std::fs::create_dir_all(&out).unwrap();
    let files = protox::compile(["taskfab/v1/engine.proto"], [root.join("proto")]).unwrap();
    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .build_transport(false)
        .emit_rerun_if_changed(false)
        .out_dir(&out)
        .compile_fds(files)
        .unwrap();
    let generated = std::fs::read_to_string(out.join("taskfab.v1.rs")).unwrap();
    std::fs::remove_dir_all(&out).unwrap();
    let checked_in = root.join("src/generated/taskfab.v1.rs");
    if std::env::var_os("TASKFAB_BLESS").is_some() {
        std::fs::write(&checked_in, &generated).unwrap();
        return;
    }
    // A checkout on Windows may have turned the line ends into CRLF.
    let current = std::fs::read_to_string(&checked_in)
        .unwrap_or_default()
        .replace("\r\n", "\n");
    assert!(
        current == generated,
        "src/generated/taskfab.v1.rs is out of date: run this test with TASKFAB_BLESS=1"
    );
}
