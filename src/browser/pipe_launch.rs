//! Launching Chrome over an owned pipe instead of a DevTools port (screen-play-rs#1735, C5/C3).
//!
//! The unix half (fds 3/4, `--remote-debugging-pipe`) is C5's and is implemented here. The
//! windows half (`--remote-debugging-io-pipes` with an explicit inherited-handle list) is C3's
//! and still returns `ErrorKind::Unsupported`. The contract both halves fill is the spr plan's
//! (#1999) and ledger 8258.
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
/// The transport flag, `--remote-debugging-pipe`, is added here.
///
/// Chrome reads commands on fd 3 and writes on fd 4. Both pipes are created close-on-exec,
/// and only the child's two ends are placed on 3 and 4 (which `dup2` leaves inheritable), so
/// the child holds no parent end: dropping [`PipedChild::writer`] is an end of input Chrome
/// sees, and Chrome's exit is an end of input [`PipedChild::reader`] sees. stdout and stderr
/// go to `/dev/null`: nobody reads them, and a full pipe would stall Chrome.
///
/// Must be called within a tokio runtime with IO enabled (the parent ends are registered with
/// it).
#[cfg(unix)]
pub(crate) fn spawn_piped(
    program: &Path,
    args: Vec<String>,
    envs: Option<&std::collections::HashMap<String, String>>,
) -> io::Result<PipedChild> {
    use std::os::fd::AsRawFd;
    use std::process::Stdio;

    use tokio::net::unix::pipe;

    // Chrome's input: the child reads `child_in`, the parent writes `parent_out`.
    let (child_in, parent_out) = unix::cloexec_pipe()?;
    // Chrome's output: the child writes `child_out`, the parent reads `parent_in`.
    let (parent_in, child_out) = unix::cloexec_pipe()?;
    let (cin, cout) = (child_in.as_raw_fd(), child_out.as_raw_fd());

    let mut cmd = crate::async_process::Command::new(program);
    cmd.args(args).arg("--remote-debugging-pipe");
    if let Some(envs) = envs {
        cmd.envs(envs);
    }
    cmd.stdout(Stdio::null()).stderr(Stdio::null());
    // SAFETY: `place_child_fds` calls only `fcntl` and `dup2`, which are async-signal-safe, and
    // neither allocates nor locks. `cin` and `cout` stay open in the parent until `spawn`
    // returns: `child_in` and `child_out` are dropped below.
    unsafe {
        cmd.pre_exec(move || unix::place_child_fds(cin, cout));
    }
    let child = cmd.spawn()?;
    // The child has its copies; the parent must not keep the child's ends, or neither side
    // would ever see the other close.
    drop(child_in);
    drop(child_out);

    let reader = pipe::Receiver::from_owned_fd(parent_in)?;
    let writer = pipe::Sender::from_owned_fd(parent_out)?;
    Ok(PipedChild {
        child,
        reader: Box::new(reader),
        writer: Box::new(writer),
    })
}

#[cfg(unix)]
mod unix {
    use std::io;
    use std::os::fd::{FromRawFd, OwnedFd, RawFd};

    /// The fds Chrome's `--remote-debugging-pipe` reads and writes.
    pub(super) const CHROME_IN: RawFd = 3;
    pub(super) const CHROME_OUT: RawFd = 4;

    /// A pipe whose two ends are close-on-exec: `(read end, write end)`.
    pub(super) fn cloexec_pipe() -> io::Result<(OwnedFd, OwnedFd)> {
        let mut fds: [libc::c_int; 2] = [-1, -1];
        // Atomic where the platform has `pipe2`, so no concurrent spawn on another thread can
        // inherit an end between `pipe` and `fcntl`.
        #[cfg(not(any(target_os = "macos", target_os = "ios")))]
        // SAFETY: `fds` is a valid two-element array.
        let rc = unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) };
        #[cfg(any(target_os = "macos", target_os = "ios"))]
        // SAFETY: as above. Apple has no `pipe2`; the window before `FD_CLOEXEC` is the one std
        // itself accepts there.
        let rc = unsafe { libc::pipe(fds.as_mut_ptr()) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: both fds were just returned by `pipe`/`pipe2` and are owned by nobody else.
        let (r, w) = unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
        #[cfg(any(target_os = "macos", target_os = "ios"))]
        for fd in [fds[0], fds[1]] {
            // SAFETY: `fd` is open and owned above.
            if unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } != 0 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok((r, w))
    }

    /// In the child, between `fork` and `exec`: put `child_in` on fd 3 and `child_out` on fd 4.
    ///
    /// Both are first copied to fds of at least 5, so neither `dup2` can overwrite the other's
    /// source when the parent's numbering happens to use 3 or 4. `dup2` clears close-on-exec on
    /// its target, so exactly 3 and 4 survive `exec`; the copies and the originals do not.
    /// Async-signal-safe: `fcntl` and `dup2` only, no allocation.
    pub(super) fn place_child_fds(child_in: RawFd, child_out: RawFd) -> io::Result<()> {
        // SAFETY: plain fd syscalls on fds the parent kept open across `fork`.
        unsafe {
            let a = libc::fcntl(child_in, libc::F_DUPFD_CLOEXEC, CHROME_OUT + 1);
            if a < 0 {
                return Err(io::Error::last_os_error());
            }
            let b = libc::fcntl(child_out, libc::F_DUPFD_CLOEXEC, CHROME_OUT + 1);
            if b < 0 {
                return Err(io::Error::last_os_error());
            }
            if libc::dup2(a, CHROME_IN) < 0 || libc::dup2(b, CHROME_OUT) < 0 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(())
    }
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

    #[cfg(unix)]
    mod unix_spawn {
        use std::collections::HashMap;
        use std::path::PathBuf;
        use std::time::Duration;

        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        use super::super::spawn_piped;

        /// The same role as `crate::HANG_GUARD` in winclaw: shorter than whatever would kill the
        /// run, and its only job is to turn a wedge into a failure.
        const HANG_GUARD: Duration = Duration::from_secs(60);

        /// A stand-in for Chrome: it records its argv, then copies fd 3 to fd 4 until fd 3
        /// reaches its end. `cat` ends only when *every* write end of its input is closed, so it
        /// is also the probe for "the child holds no parent end".
        fn fake_chrome(dir: &std::path::Path) -> PathBuf {
            use std::os::unix::fs::PermissionsExt;
            let path = dir.join("fake-chrome");
            std::fs::write(
                &path,
                "#!/bin/sh\nfor a in \"$@\"; do printf '%s\\n' \"$a\"; done > \"$ARGV_OUT\"\nexec cat <&3 >&4\n",
            )
            .unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            path
        }

        fn scratch(name: &str) -> PathBuf {
            let dir = std::env::temp_dir().join(format!("cdpo-pipe-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            dir
        }

        #[tokio::test]
        async fn a_frame_written_to_fd_3_comes_back_on_fd_4_and_closing_the_writer_ends_the_child()
        {
            let dir = scratch("echo");
            let argv_out = dir.join("argv");
            let envs = HashMap::from([("ARGV_OUT".to_string(), argv_out.display().to_string())]);
            let mut piped = spawn_piped(
                &fake_chrome(&dir),
                vec!["--headless".into(), "--user-data-dir=/x".into()],
                Some(&envs),
            )
            .expect("spawn");

            let frame = b"{\"id\":1,\"method\":\"Browser.getVersion\"}\0";
            piped.writer.write_all(frame).await.unwrap();
            piped.writer.flush().await.unwrap();
            let mut back = vec![0u8; frame.len()];
            tokio::time::timeout(HANG_GUARD, piped.reader.read_exact(&mut back))
                .await
                .expect("the frame did not come back")
                .unwrap();
            assert_eq!(back, frame);

            // Dropping the writer is the end of the child's input only if the child holds no
            // write end of that pipe itself.
            drop(piped.writer);
            let mut rest = Vec::new();
            tokio::time::timeout(HANG_GUARD, piped.reader.read_to_end(&mut rest))
                .await
                .expect("the child's output never ended: it holds a parent end")
                .unwrap();
            assert!(rest.is_empty(), "{rest:?}");
            let status = tokio::time::timeout(HANG_GUARD, piped.child.wait())
                .await
                .expect("the child did not exit")
                .unwrap();
            assert!(status.success(), "{status:?}");

            let argv = std::fs::read_to_string(&argv_out).unwrap();
            let argv: Vec<&str> = argv.lines().collect();
            assert_eq!(
                argv,
                [
                    "--headless",
                    "--user-data-dir=/x",
                    "--remote-debugging-pipe"
                ],
                "the caller's argv, then exactly one transport flag"
            );
            let _ = std::fs::remove_dir_all(&dir);
        }

        /// The spawn's error reaches the caller as it is. The pipe ends it made are `OwnedFd`s
        /// and close on that return; counting `/proc/self/fd` here would race the other tests.
        #[tokio::test]
        async fn a_missing_program_is_reported_as_not_found() {
            let dir = scratch("missing");
            let err = spawn_piped(&dir.join("no-such-chrome"), Vec::new(), None)
                .err()
                .expect("a missing program must fail");
            assert_eq!(err.kind(), std::io::ErrorKind::NotFound, "{err}");
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}
