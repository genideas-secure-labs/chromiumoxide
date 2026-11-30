//! Launching Chrome over an owned pipe instead of a DevTools port (screen-play-rs#1735, C5/C3).
//!
//! **Signatures only.** Every spawn here returns `ErrorKind::Unsupported` until its half lands:
//! the unix half (fds 3/4, `--remote-debugging-pipe`) is C5's, the windows half
//! (`--remote-debugging-io-pipes` with an explicit inherited-handle list) is C3's. The contract
//! both halves fill is the spr plan's (#1999) and ledger 8258.
//!
//! What the finished launcher guarantees, per platform: no `--remote-debugging-port` or
//! `--remote-debugging-address` is ever on the final argv, nothing listens on a network
//! endpoint, and dropping [`PipedChild`]'s two ends closes the pipe.

use std::io;
use std::path::Path;

use super::argument::{Arg, ArgsBuilder};
use crate::async_process::Child;

/// The flags an owned pipe launch refuses in the caller's arguments. The first two would open
/// a network endpoint; the last two are the transport flag, which only the launcher adds.
pub(crate) const REFUSED_FLAGS: [&str; 4] = [
    "remote-debugging-port",
    "remote-debugging-address",
    "remote-debugging-pipe",
    "remote-debugging-io-pipes",
];

/// The first refused flag the caller's arguments carry, if any.
pub(crate) fn refused_flag(args: &[Arg]) -> Option<&'static str> {
    let mut builder = ArgsBuilder::new();
    builder.args(args.iter().cloned());
    REFUSED_FLAGS.into_iter().find(|flag| builder.has(flag))
}

/// A Chrome started over a pipe: the process, its output and its input.
///
/// `child` is the crate's [`Child`] for now. A process from a raw `CreateProcessW` is not a
/// `std::process::Child`, so C3 may replace this field's type with the smallest shape that can
/// kill, wait and report the id on both platforms (ledger 8258, point 2).
#[allow(
    dead_code,
    reason = "screen-play-rs#1735: signatures-only stub; filled by C5 (unix) and C3 (windows)"
)]
pub(crate) struct PipedChild {
    pub child: Child,
    /// Chrome's output.
    pub reader: Box<dyn tokio::io::AsyncRead + Send + Unpin>,
    /// Chrome's input.
    pub writer: Box<dyn tokio::io::AsyncWrite + Send + Unpin>,
}

/// Spawn `program` with `args` (the final argv, without the transport flag) over a pipe.
/// The transport flag is added here.
#[cfg(unix)]
#[allow(
    dead_code,
    reason = "screen-play-rs#1735: signatures-only stub; C5 fills the unix half"
)]
pub(crate) fn spawn_piped(
    _program: &Path,
    _args: Vec<String>,
    _envs: Option<&std::collections::HashMap<String, String>>,
) -> io::Result<PipedChild> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "pipe launch on unix is not implemented yet (screen-play-rs#1735 C5)",
    ))
}

/// Spawn `program` with `args` (the final argv, without the transport flag) over a pipe.
/// The transport flag is added here.
#[cfg(windows)]
#[allow(
    dead_code,
    reason = "screen-play-rs#1735: signatures-only stub; C3 fills the windows half"
)]
pub(crate) fn spawn_piped(
    _program: &Path,
    _args: Vec<String>,
    _envs: Option<&std::collections::HashMap<String, String>>,
) -> io::Result<PipedChild> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "pipe launch on windows is not implemented yet (screen-play-rs#1735 C3)",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_refused_flag_is_named_and_an_ordinary_flag_is_not() {
        for flag in REFUSED_FLAGS {
            assert_eq!(refused_flag(&[Arg::value(flag, "x")]), Some(flag), "{flag}");
        }
        assert_eq!(
            refused_flag(&[Arg::key("headless"), Arg::value("lang", "ko-KR")]),
            None
        );
    }
}
