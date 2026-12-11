//! The exclusive lock file of a persistent store.
//!
//! Recovery assumes that a single engine works on a store: a second engine would take the
//! first one's running runs for crashed ones. A persistent store therefore holds an
//! exclusive advisory lock on a file next to its database, for its whole life, and writes
//! its process id in it, so that a refused opening can name the holder.
//!
//! - On Unix, the lock is `flock` on the whole file (through `rustix`, without `unsafe`).
//! - On Windows, it is `LockFileEx` on one byte far beyond the process id: Windows makes a
//!   locked range unreadable by other processes, and the holder's id must stay readable.
//!
//! The operating system releases the lock when the process ends, so a crash never leaves a
//! stale lock. The file is created with mode `0600` on Unix.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// An exclusive lock held on a lock file; dropping it releases the lock.
#[derive(Debug)]
pub(crate) struct LockFile {
    #[allow(
        dead_code,
        reason = "kept open for its lock, which closing it releases"
    )]
    file: File,
    path: PathBuf,
}

/// Why a lock file could not be locked.
#[derive(Debug, thiserror::Error)]
pub(crate) enum LockError {
    /// Another process (or another store of this process) holds the lock.
    #[error("{path} is locked by {}", holder_text(*holder))]
    Locked {
        path: PathBuf,
        /// The holder's process id, when the file names one.
        holder: Option<u32>,
    },
    /// The lock file could not be opened, read or written.
    #[error("cannot use the lock file {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

impl LockFile {
    /// Opens or creates the lock file at `path` and takes its exclusive lock, without waiting.
    pub(crate) fn acquire(path: &Path) -> Result<Self, LockError> {
        let io_error = |source| LockError::Io {
            path: path.to_path_buf(),
            source,
        };
        let mut file = open(path).map_err(io_error)?;
        if !platform::try_lock_exclusive(&file).map_err(io_error)? {
            let holder = read_holder(&mut file);
            return Err(LockError::Locked {
                path: path.to_path_buf(),
                holder,
            });
        }
        write_holder(&mut file).map_err(io_error)?;
        Ok(Self {
            file,
            path: path.to_path_buf(),
        })
    }

    /// The path of the lock file.
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }
}

fn open(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

/// `process <id>`, or `an unknown process` when the lock file names none.
pub(crate) fn holder_text(holder: Option<u32>) -> String {
    match holder {
        Some(pid) => format!("process {pid}"),
        None => "an unknown process".to_owned(),
    }
}

fn read_holder(file: &mut File) -> Option<u32> {
    let mut text = String::new();
    file.seek(SeekFrom::Start(0))
        .and_then(|_| file.take(32).read_to_string(&mut text))
        .ok()?;
    text.trim().parse::<u32>().ok()
}

fn write_holder(file: &mut File) -> io::Result<()> {
    file.set_len(0)?;
    file.seek(SeekFrom::Start(0))?;
    writeln!(file, "{}", std::process::id())?;
    file.flush()
}

#[cfg(unix)]
mod platform {
    use std::fs::File;
    use std::io;

    use rustix::fs::{FlockOperation, flock};
    use rustix::io::Errno;

    /// Takes the exclusive lock of `file`; `Ok(false)` when another holder has it.
    pub(super) fn try_lock_exclusive(file: &File) -> io::Result<bool> {
        match flock(file, FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => Ok(true),
            Err(Errno::WOULDBLOCK) => Ok(false),
            Err(errno) => Err(errno.into()),
        }
    }
}

#[cfg(windows)]
#[allow(unsafe_code)]
mod platform {
    use std::fs::File;
    use std::io;
    use std::os::windows::io::AsRawHandle;

    use windows_sys::Win32::Foundation::{ERROR_IO_PENDING, ERROR_LOCK_VIOLATION, HANDLE};
    use windows_sys::Win32::Storage::FileSystem::{
        LOCKFILE_EXCLUSIVE_LOCK, LOCKFILE_FAIL_IMMEDIATELY, LockFileEx,
    };
    use windows_sys::Win32::System::IO::{OVERLAPPED, OVERLAPPED_0, OVERLAPPED_0_0};

    /// The locked byte: at 4 GiB, far beyond the process id written at the start of the file.
    const LOCKED_OFFSET_HIGH: u32 = 1;

    /// Takes the exclusive lock of `file`; `Ok(false)` when another holder has it.
    pub(super) fn try_lock_exclusive(file: &File) -> io::Result<bool> {
        let mut overlapped = OVERLAPPED {
            Anonymous: OVERLAPPED_0 {
                Anonymous: OVERLAPPED_0_0 {
                    Offset: 0,
                    OffsetHigh: LOCKED_OFFSET_HIGH,
                },
            },
            ..OVERLAPPED::default()
        };
        let handle = file.as_raw_handle() as HANDLE;
        // SAFETY: `handle` is the open handle of `file`, which outlives the call; the file is
        // not opened for overlapped I/O, so with `LOCKFILE_FAIL_IMMEDIATELY` the call returns
        // before `overlapped`, a valid structure on this stack frame, goes out of scope.
        let locked = unsafe {
            LockFileEx(
                handle,
                LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
                0,
                1,
                0,
                &mut overlapped,
            )
        };
        if locked != 0 {
            return Ok(true);
        }
        let error = io::Error::last_os_error();
        match error.raw_os_error() {
            Some(code)
                if code == ERROR_LOCK_VIOLATION as i32 || code == ERROR_IO_PENDING as i32 =>
            {
                Ok(false)
            }
            _ => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fresh path in the temporary directory, removed when dropped.
    struct TempPath(PathBuf);

    impl TempPath {
        fn new(name: &str) -> Self {
            let path = std::env::temp_dir().join(format!(
                "taskfab-{name}-{}-{}.lock",
                std::process::id(),
                fastrand::u64(..)
            ));
            Self(path)
        }
    }

    impl Drop for TempPath {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    #[test]
    fn a_second_lock_is_refused_and_names_the_holder() {
        let path = TempPath::new("second");
        let first = LockFile::acquire(&path.0).unwrap();
        assert_eq!(first.path(), path.0.as_path());
        match LockFile::acquire(&path.0) {
            Err(LockError::Locked { holder, .. }) => {
                assert_eq!(holder, Some(std::process::id()));
            }
            other => panic!("expected a refused lock, got {other:?}"),
        }
    }

    #[test]
    fn the_lock_is_released_when_dropped() {
        let path = TempPath::new("release");
        drop(LockFile::acquire(&path.0).unwrap());
        LockFile::acquire(&path.0).unwrap();
    }

    #[test]
    fn the_holder_stays_readable_while_locked() {
        let path = TempPath::new("readable");
        let _lock = LockFile::acquire(&path.0).unwrap();
        let text = std::fs::read_to_string(&path.0).unwrap();
        assert_eq!(text.trim(), std::process::id().to_string());
    }

    #[cfg(unix)]
    #[test]
    fn the_lock_file_is_private_to_its_owner() {
        use std::os::unix::fs::PermissionsExt;
        let path = TempPath::new("mode");
        let _lock = LockFile::acquire(&path.0).unwrap();
        let mode = std::fs::metadata(&path.0).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
}
