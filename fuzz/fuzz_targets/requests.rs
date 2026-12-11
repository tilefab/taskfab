//! Arbitrary bytes, decoded as the messages a server receives and converted to the API's
//! values: a message is refused or converted, never a panic (ENG-033).

#![no_main]

use libfuzzer_sys::fuzz_target;
use taskfab_protocol::fuzzing::convert_request;

fuzz_target!(|data: &[u8]| {
    if let Some((kind, bytes)) = data.split_first() {
        convert_request(*kind, bytes);
    }
});
