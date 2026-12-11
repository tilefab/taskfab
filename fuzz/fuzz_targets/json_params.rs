//! Arbitrary text as the JSON parameters of a request: parsed or refused, never a panic.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(text) = std::str::from_utf8(data) {
        let _ = taskfab_protocol::convert::from_json("params_json", text);
    }
});
