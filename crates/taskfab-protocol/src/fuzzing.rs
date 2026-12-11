//! The entry point of the fuzz targets (`fuzz/` at the root of the repository) and of the
//! test that feeds arbitrary bytes to it: not part of the API.

use prost::Message;

use crate::pb;
use crate::request;

/// Decodes `bytes` as the request message number `kind` (modulo the number of request
/// messages) and reads its arguments, as a server does. The result is dropped: what
/// matters is that nothing panics.
pub fn convert_request(kind: u8, bytes: &[u8]) {
    fn decode<M: Message + Default>(bytes: &[u8]) -> Option<M> {
        M::decode(bytes).ok()
    }
    match kind % 11 {
        0 => drop(decode(bytes).map(request::submit)),
        1 => drop(decode(bytes).map(request::cancel)),
        2 => drop(decode::<pb::GetRunRequest>(bytes).map(|m| request::get_run(&m))),
        3 => drop(decode(bytes).map(request::list_runs)),
        4 => drop(decode(bytes).map(request::wait_run)),
        5 => drop(decode(bytes).map(request::run_logs)),
        6 => drop(decode::<pb::GetScheduleRequest>(bytes).map(|m| request::schedule(m.schedule))),
        7 => drop(decode(bytes).map(request::create_schedule)),
        8 => drop(decode(bytes).map(request::update_schedule)),
        9 => drop(decode(bytes).map(request::subscribe)),
        _ => drop(decode(bytes).map(request::shutdown)),
    }
}
