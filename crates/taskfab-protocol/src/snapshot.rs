//! A snapshot cut into `SnapshotChunk` messages, and put back together (TRANSPORT §3.2).
//!
//! The first chunk carries the engine info, the catalogue version and the cursor; the
//! others carry batches of schedules and runs, and the last one is marked `last`. A chunk
//! repeats nothing: the receiver appends the batches. A stream that ends without its
//! `last` chunk is incomplete, and [`Assembler::finish`] refuses it.

use prost::Message;
use taskfab_api::{Cursor, Info, Snapshot};

use crate::convert::{
    ConvertError, ConvertResult, FromProto, ToProto, run_summaries, schedule_list,
};
use crate::pb;

/// The size a chunk aims at: about 256 KiB (API §9.4).
pub const CHUNK_BYTES: usize = 256 * 1024;

/// The chunks of a snapshot, each about `chunk_bytes` at most: a chunk holds at least one
/// item, so a single item larger than `chunk_bytes` makes a larger chunk.
pub fn chunks(snapshot: &Snapshot, chunk_bytes: usize) -> Vec<pb::SnapshotChunk> {
    let mut out = vec![pb::SnapshotChunk {
        info: Some(snapshot.info.to_proto()),
        catalogue_version: snapshot.info.catalogue_version.clone(),
        cursor: Some(snapshot.cursor.to_proto()),
        ..Default::default()
    }];
    let mut size = out[0].encoded_len();
    // Starts a new chunk when `item` does not fit in the current one.
    let mut room = |out: &mut Vec<pb::SnapshotChunk>, item: usize| {
        // The field's tag and length prefix: at most 1 + 10 bytes.
        let item = item + 11;
        if size + item > chunk_bytes && size > 0 {
            out.push(pb::SnapshotChunk::default());
            size = 0;
        }
        size += item;
    };
    for schedule in &snapshot.schedules {
        let message = schedule.to_proto();
        room(&mut out, message.encoded_len());
        if let Some(last) = out.last_mut() {
            last.schedules.push(message);
        }
    }
    for run in &snapshot.active_runs {
        let message = run.to_proto();
        room(&mut out, message.encoded_len());
        if let Some(last) = out.last_mut() {
            last.active_runs.push(message);
        }
    }
    for run in &snapshot.finished_runs {
        let message = run.to_proto();
        room(&mut out, message.encoded_len());
        if let Some(last) = out.last_mut() {
            last.finished_runs.push(message);
        }
    }
    if let Some(last) = out.last_mut() {
        last.last = true;
    }
    out
}

/// Puts the chunks of a snapshot back together.
#[derive(Debug, Default)]
pub struct Assembler {
    head: Option<(Info, Cursor)>,
    schedules: Vec<taskfab_api::ScheduleSummary>,
    active_runs: Vec<taskfab_api::RunSummary>,
    finished_runs: Vec<taskfab_api::RunSummary>,
    done: bool,
}

impl Assembler {
    /// An assembler waiting for the first chunk.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a chunk. Returns `true` once the `last` chunk has arrived.
    pub fn push(&mut self, chunk: pb::SnapshotChunk) -> ConvertResult<bool> {
        if self.done {
            return Err(ConvertError::new(
                "chunk",
                "a chunk came after the last one",
            ));
        }
        if self.head.is_none() {
            let info = Info::from_proto(chunk.info.ok_or_else(|| first_chunk("info"))?)
                .map_err(|e| e.within("info"))?;
            let cursor = Cursor::from_proto(chunk.cursor.ok_or_else(|| first_chunk("cursor"))?)
                .map_err(|e| e.within("cursor"))?;
            self.head = Some((info, cursor));
        } else if chunk.info.is_some() || chunk.cursor.is_some() {
            return Err(ConvertError::new(
                "chunk",
                "only the first chunk carries the info and the cursor",
            ));
        }
        self.schedules
            .extend(schedule_list("schedules", chunk.schedules)?);
        self.active_runs
            .extend(run_summaries("active_runs", chunk.active_runs)?);
        self.finished_runs
            .extend(run_summaries("finished_runs", chunk.finished_runs)?);
        self.done = chunk.last;
        Ok(self.done)
    }

    /// The snapshot, once its `last` chunk has arrived; an incomplete one is refused.
    pub fn finish(self) -> ConvertResult<Snapshot> {
        match (self.done, self.head) {
            (true, Some((info, cursor))) => Ok(Snapshot::new(
                info,
                self.active_runs,
                self.schedules,
                self.finished_runs,
                cursor,
            )),
            _ => Err(ConvertError::new(
                "snapshot",
                "the stream ended before the last chunk",
            )),
        }
    }
}

fn first_chunk(field: &str) -> ConvertError {
    ConvertError::new(field, "is missing from the first chunk")
}
