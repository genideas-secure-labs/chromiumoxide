//! Launching Chrome over an owned pipe instead of a DevTools port (screen-play-rs#1735, C5/C3).
//!
//! The Linux half (fds 3/4, `--remote-debugging-pipe`) is C5's and is implemented here. Other
//! unix targets (macOS) return `ErrorKind::Unsupported` in this revision: their `pipe` is not
//! atomically close-on-exec and they have no `close_range`, so the isolation below cannot be
//! promised there yet (fork PR #12 review R1 F3/F4; screen-play-rs#2067). The windows half
//! (`--remote-debugging-io-pipes` with an explicit inherited-handle list) is C3's, a second fork
//! revision (decision B), and also returns `Unsupported` until then.
//!
//! What the Linux launcher guarantees:
//! - no switch named `remote-debugging-port`, `remote-debugging-address`, `remote-debugging-pipe`
//!   or `remote-debugging-io-pipes` is in the caller's argv, however it is spelled (R1 F1): the
//!   launcher adds exactly one `--remote-debugging-pipe` itself, and nothing listens on a network
//!   endpoint;
//! - Chrome inherits fds 0-2 (`/dev/null`), 3 and 4 (the pipe) and nothing else: every other fd
//!   is close-on-exec by the time `exec` runs (R1 F4), and the pipe's ends never sit on 0-2 where
//!   the stdio set-up would overwrite them (R1 F2);
//! - that isolation is `close_range(CLOSE_RANGE_CLOEXEC)`, Linux 5.11 or later. On an older
//!   kernel, or where a filter denies the call, the launch is refused with a named error before
//!   anything is created; there is no partial fallback (R2 F3);
//! - dropping [`PipedChild`]'s two ends closes the pipe.

use std::io;
use std::path::Path;

use crate::async_process::Child;

/// The switches an owned pipe launch refuses in the caller's argv. The first two would open a
/// network endpoint; the last two are the transport flag, which only the launcher adds.
pub(crate) const REFUSED_FLAGS: [&str; 4] = [
    "remote-debugging-port",
    "remote-debugging-address",
    "remote-debugging-pipe",
    "remote-debugging-io-pipes",
];

/// The switch name Chrome reads from one argv element, or `None` when the element is not a
/// switch (no leading `-`: Chrome takes it as a URL). Leading dashes are stripped and the name
/// ends at the first `=`, so `--x=1`, `-x=1`, `--x` and `----x` all name `x`. Compared
/// case-sensitively: Chrome's switch names are case-sensitive on POSIX.
pub(crate) fn switch_name(arg: &str) -> Option<&str> {
    let bare = arg.strip_prefix('-')?.trim_start_matches('-');
    Some(bare.split_once('=').map_or(bare, |(name, _)| name))
}

/// The first refused switch in `argv` (the final argv, as it will be exec'd), if any.
pub(crate) fn refused_flag(argv: &[String]) -> Option<&'static str> {
    argv.iter().find_map(|arg| {
        let name = switch_name(arg)?;
        REFUSED_FLAGS.into_iter().find(|flag| *flag == name)
    })
}

/// A Chrome started over a pipe: the process, its output and its input.
///
/// `child` is the crate's [`Child`] for now. A process from a raw `CreateProcessW` is not a
/// `std::process::Child`, so C3 may replace this field's type with the smallest shape that can
/// kill, wait and report the id on both platforms (ledger 8258, point 2).
#[allow(
    dead_code,
    reason = "screen-play-rs#1735: read by Browser::launch_pipe on Linux only; C3 fills windows"
)]
pub(crate) struct PipedChild {
    pub child: Child,
    /// Chrome's output.
    pub reader: Box<dyn tokio::io::AsyncRead + Send + Unpin>,
    /// Chrome's input.
    pub writer: Box<dyn tokio::io::AsyncWrite + Send + Unpin>,
}

pub(crate) fn refuse(argv: &[String]) -> io::Result<()> {
    match refused_flag(argv) {
        Some(flag) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "an owned pipe launch refuses `--{flag}`: the launcher adds its own transport and never opens a DevTools port"
            ),
        )),
        None => Ok(()),
    }
}

/// The transport flag the Linux launch adds after the caller's argv.
pub(crate) const TRANSPORT_FLAG: &str = "--remote-debugging-pipe";

/// The argv Chrome is spawned with on Linux: `args`, then [`TRANSPORT_FLAG`]. The one place that
/// composes it: [`spawn_piped`] and the public [`crate::BrowserConfig::pipe_launch_argv`] both call
/// it, so what a caller reads is what Chrome is given.
pub(crate) fn launch_argv(mut args: Vec<String>) -> Vec<String> {
    args.push(TRANSPORT_FLAG.to_string());
    args
}

/// Spawn `program` with `args` (the final argv, without the transport flag) over a pipe.
/// The transport flag, `--remote-debugging-pipe`, is added here, and an argv that already
/// carries a refused switch is refused before anything is created.
///
/// Chrome reads commands on fd 3 and writes on fd 4. stdin, stdout and stderr are `/dev/null`:
/// nobody reads them, and a full pipe would stall Chrome.
///
/// Must be called within a tokio runtime with IO enabled (the parent ends are registered with
/// it).
#[cfg(target_os = "linux")]
pub(crate) fn spawn_piped(
    program: &Path,
    args: Vec<String>,
    envs: Option<&std::collections::HashMap<String, String>>,
) -> io::Result<PipedChild> {
    use std::os::fd::AsRawFd;
    use std::process::Stdio;

    use tokio::net::unix::pipe;

    refuse(&args)?;
    linux::can_isolate()?;
    // Chrome's input: the child reads `child_in`, the parent writes `parent_out`.
    let (child_in, parent_out) = linux::cloexec_pipe()?;
    // Chrome's output: the child writes `child_out`, the parent reads `parent_in`.
    let (parent_in, child_out) = linux::cloexec_pipe()?;
    let (cin, cout) = (child_in.as_raw_fd(), child_out.as_raw_fd());

    let mut cmd = crate::async_process::Command::new(program);
    cmd.args(launch_argv(args));
    if let Some(envs) = envs {
        cmd.envs(envs);
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    // SAFETY: `prepare_child` calls only `dup2` and `syscall(close_range)`,
    // which are async-signal-safe and neither allocate nor lock. `cin` and `cout` stay open in
    // the parent until `spawn` returns: `child_in` and `child_out` are dropped below.
    unsafe {
        cmd.pre_exec(move || linux::prepare_child(cin, cout));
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

#[cfg(target_os = "linux")]
mod linux {
    use std::io;
    use std::os::fd::{FromRawFd, OwnedFd, RawFd};

    /// The fds Chrome's `--remote-debugging-pipe` reads and writes.
    pub(super) const CHROME_IN: RawFd = 3;
    pub(super) const CHROME_OUT: RawFd = 4;
    /// The lowest fd number the pipe's ends may have in the parent, and the first fd the child
    /// marks close-on-exec: everything below it is stdio or the pipe.
    pub(super) const FIRST_FREE: RawFd = CHROME_OUT + 1;

    /// A pipe whose two ends are close-on-exec and numbered at least [`FIRST_FREE`]: `(read end,
    /// write end)`. `pipe2(O_CLOEXEC)` is atomic, so no concurrent spawn on another thread can
    /// inherit an end. The ends are then moved above 4 in the parent (R1 F2): when the caller has
    /// closed stdin, stdout or stderr, `pipe2` hands those numbers out, and the child's stdio
    /// set-up would overwrite them before `prepare_child` runs.
    pub(super) fn cloexec_pipe() -> io::Result<(OwnedFd, OwnedFd)> {
        let mut fds: [libc::c_int; 2] = [-1, -1];
        // SAFETY: `fds` is a valid two-element array.
        if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: both fds were just returned by `pipe2` and are owned by nobody else.
        let (r, w) = unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
        Ok((above_stdio(r)?, above_stdio(w)?))
    }

    /// `fd`, renumbered to at least [`FIRST_FREE`] and close-on-exec; the low number is closed.
    fn above_stdio(fd: OwnedFd) -> io::Result<OwnedFd> {
        use std::os::fd::AsRawFd;
        if fd.as_raw_fd() >= FIRST_FREE {
            return Ok(fd);
        }
        // SAFETY: `fd` is open; F_DUPFD_CLOEXEC returns a new fd we own, or -1.
        let raised = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_DUPFD_CLOEXEC, FIRST_FREE) };
        if raised < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `raised` is a new open fd owned by nobody else.
        Ok(unsafe { OwnedFd::from_raw_fd(raised) })
    }

    /// The error when this kernel cannot mark a range of fds close-on-exec. No fallback: a walk of
    /// the fd table cannot be made complete (a descriptor above a lowered soft limit stays open,
    /// fork PR #12 R2 F3), and a partial isolation would hand Chrome whatever it missed.
    pub(super) fn cannot_isolate(cause: io::Error) -> io::Error {
        io::Error::new(
            io::ErrorKind::Unsupported,
            format!(
                "cannot isolate descriptors on this kernel: close_range(CLOSE_RANGE_CLOEXEC) failed \
                 ({cause}); Linux 5.11 or later is required for a pipe launch"
            ),
        )
    }

    #[cfg(test)]
    thread_local! {
        /// Test hook (R2 F3): make [`can_isolate`] report the kernel as unable, on this thread only.
        pub(super) static FORCE_NO_CLOSE_RANGE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    /// In the parent, before anything is created: does `close_range(CLOSE_RANGE_CLOEXEC)` work here?
    /// Probed on an empty range at the top of the fd space, so it changes nothing. Kernels before
    /// 5.11 answer ENOSYS or EINVAL, and a seccomp filter that denies it answers with its errno.
    pub(super) fn can_isolate() -> io::Result<()> {
        #[cfg(test)]
        if FORCE_NO_CLOSE_RANGE.with(std::cell::Cell::get) {
            return Err(cannot_isolate(io::Error::from_raw_os_error(libc::ENOSYS)));
        }
        let top = libc::c_uint::MAX;
        // SAFETY: close_range on [MAX-1, MAX], where no fd can be open; only the return is read.
        let rc = unsafe {
            libc::syscall(
                libc::SYS_close_range,
                top - 1,
                top,
                libc::CLOSE_RANGE_CLOEXEC,
            )
        };
        if rc != 0 {
            return Err(cannot_isolate(io::Error::last_os_error()));
        }
        Ok(())
    }

    /// In the child, between `fork` and `exec`: put `child_in` on fd 3 and `child_out` on fd 4,
    /// then make every fd from 5 up close-on-exec (R1 F4), so Chrome inherits 0-4 only.
    ///
    /// Both sources are at least 5 ([`cloexec_pipe`]), so neither `dup2` overwrites the other's
    /// source, and `dup2` clears close-on-exec on 3 and 4. Marking (not closing) the rest keeps
    /// std's exec-error pipe working: it is close-on-exec already and must stay open until
    /// `exec`. If `close_range` fails here although [`can_isolate`] passed, the spawn fails (the
    /// parent sees the errno) and Chrome never runs. Async-signal-safe: `dup2` and `syscall` only,
    /// no allocation.
    pub(super) fn prepare_child(child_in: RawFd, child_out: RawFd) -> io::Result<()> {
        // SAFETY: plain fd syscalls on fds the parent kept open across `fork`.
        unsafe {
            if libc::dup2(child_in, CHROME_IN) < 0 || libc::dup2(child_out, CHROME_OUT) < 0 {
                return Err(io::Error::last_os_error());
            }
            let rc = libc::syscall(
                libc::SYS_close_range,
                FIRST_FREE as libc::c_uint,
                libc::c_uint::MAX,
                libc::CLOSE_RANGE_CLOEXEC,
            );
            if rc != 0 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(())
    }
}

/// Unix targets other than Linux: not in this revision (fork PR #12 review R1 F3/F4, screen-play-rs#2067).
#[cfg(all(unix, not(target_os = "linux")))]
#[allow(
    dead_code,
    reason = "screen-play-rs#1735: macOS pipe launch is screen-play-rs#2067 (posix_spawn)"
)]
pub(crate) fn spawn_piped(
    _program: &Path,
    args: Vec<String>,
    _envs: Option<&std::collections::HashMap<String, String>>,
) -> io::Result<PipedChild> {
    refuse(&args)?;
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "pipe launch on this unix target is not implemented: its pipe is not atomically close-on-exec (screen-play-rs#2067)",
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
    args: Vec<String>,
    _envs: Option<&std::collections::HashMap<String, String>>,
) -> io::Result<PipedChild> {
    refuse(&args)?;
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "pipe launch on windows is not implemented yet (screen-play-rs#1735 C3)",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn argv(args: &[&str]) -> Vec<String> {
        args.iter().map(|a| a.to_string()).collect()
    }

    #[test]
    fn each_refused_flag_is_named_however_it_is_spelled_and_an_ordinary_flag_is_not() {
        for flag in REFUSED_FLAGS {
            for spelled in [
                format!("--{flag}"),
                format!("--{flag}=9222"),
                format!("-{flag}=9222"),
                format!("----{flag}=x"),
            ] {
                assert_eq!(
                    refused_flag(std::slice::from_ref(&spelled)),
                    Some(flag),
                    "{spelled}"
                );
            }
        }
        assert_eq!(
            refused_flag(&argv(&[
                "--headless",
                "--lang=ko-KR",
                // A value naming the switch is not the switch.
                "--user-data-dir=/tmp/remote-debugging-port",
                // Not a switch: Chrome reads it as a URL.
                "remote-debugging-port=9222",
                // A longer name that only starts with a refused one.
                "--remote-debugging-portal=1",
            ])),
            None
        );
    }

    /// The bypass R1 F1 found: a whole `key=value` string given as one `Arg` used to be stored as
    /// the key `remote-debugging-port=9222`, which the old key lookup never matched. The check now
    /// reads the argv Chrome gets.
    #[test]
    fn a_refused_flag_given_as_one_string_arg_is_refused_in_the_rendered_argv() {
        use crate::browser::argument::{Arg, ArgsBuilder};
        for (given, flag) in [
            (
                Arg::from("remote-debugging-port=9222"),
                "remote-debugging-port",
            ),
            (
                Arg::from("remote-debugging-address=0.0.0.0"),
                "remote-debugging-address",
            ),
            (Arg::from("remote-debugging-pipe"), "remote-debugging-pipe"),
            (
                Arg::from("remote-debugging-io-pipes=3,4"),
                "remote-debugging-io-pipes",
            ),
            (
                Arg::value("remote-debugging-port", 9222),
                "remote-debugging-port",
            ),
            (Arg::key("remote-debugging-pipe"), "remote-debugging-pipe"),
        ] {
            let mut builder = ArgsBuilder::new();
            builder.args([given.clone()]);
            let rendered: Vec<String> = builder.into_iter().collect();
            assert_eq!(
                refused_flag(&rendered),
                Some(flag),
                "{given:?} -> {rendered:?}"
            );
        }
    }

    #[cfg(target_os = "linux")]
    mod linux_spawn {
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

        /// The public accessor (lead 11273, for the W absence test) returns exactly the argv the
        /// spawned child gets: both come from `launch_argv`. A refused switch errs in both.
        #[tokio::test]
        async fn the_public_pipe_launch_argv_is_the_argv_chrome_is_given() {
            let dir = scratch("accessor");
            let argv_out = dir.join("argv");
            let exe = fake_chrome(&dir);
            let config = crate::BrowserConfig::builder()
                .chrome_executable(&exe)
                .arg("user-data-dir=/x")
                .build()
                .unwrap();
            let read = config.pipe_launch_argv().expect("accessor");
            let envs = HashMap::from([("ARGV_OUT".to_string(), argv_out.display().to_string())]);
            let mut piped = spawn_piped(&exe, config.pipe_argv(), Some(&envs)).expect("spawn");
            drop(piped.writer);
            let _ = tokio::time::timeout(HANG_GUARD, piped.child.wait()).await;
            let given: Vec<String> = std::fs::read_to_string(&argv_out)
                .unwrap()
                .lines()
                .map(str::to_string)
                .collect();
            assert_eq!(read, given, "ACCESSOR_DIFFERS_FROM_SPAWNED_ARGV");
            assert_eq!(
                read.iter()
                    .filter(|a| a.as_str() == "--remote-debugging-pipe")
                    .count(),
                1,
                "{read:?}"
            );
            assert!(
                !read.iter().any(|a| a.contains("remote-debugging-port")),
                "ACCESSOR_HAS_PORT: {read:?}"
            );

            let refused = crate::BrowserConfig::builder()
                .chrome_executable(&exe)
                .arg("remote-debugging-port=9222")
                .build()
                .unwrap();
            let err = refused
                .pipe_launch_argv()
                .expect_err("ACCESSOR_ACCEPTED_A_PORT");
            assert!(err.to_string().contains("remote-debugging-port"), "{err}");
            let _ = std::fs::remove_dir_all(&dir);
        }

        /// R2 F3: where `close_range(CLOSE_RANGE_CLOEXEC)` does not work, the launch is refused
        /// by name before anything is created, and the program never runs. Forced through the
        /// thread-local test hook, since this box's kernel has the call.
        #[tokio::test]
        async fn a_kernel_without_close_range_cloexec_refuses_the_launch_and_runs_nothing() {
            let dir = scratch("noclose");
            let ran = dir.join("ran");
            let exe = dir.join("would-run");
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::write(&exe, "#!/bin/sh\n: > \"$RAN\"\n").unwrap();
                std::fs::set_permissions(&exe, std::fs::Permissions::from_mode(0o755)).unwrap();
            }
            let envs = HashMap::from([("RAN".to_string(), ran.display().to_string())]);
            super::super::linux::FORCE_NO_CLOSE_RANGE.with(|f| f.set(true));
            let result = spawn_piped(&exe, vec!["--headless".into()], Some(&envs));
            super::super::linux::FORCE_NO_CLOSE_RANGE.with(|f| f.set(false));
            let err = match result {
                Ok(_) => panic!("NO_CLOSE_RANGE_NOT_REFUSED"),
                Err(e) => e,
            };
            assert!(
                err.to_string().contains("cannot isolate descriptors"),
                "NO_CLOSE_RANGE_ERROR_TEXT: {err}"
            );
            std::thread::sleep(Duration::from_millis(300));
            assert!(!ran.exists(), "NO_CLOSE_RANGE_PROGRAM_RAN");
            // The real probe passes on this box (a kernel >= 5.11), so the refusal above was the hook.
            super::super::linux::can_isolate().expect("this box's kernel has close_range CLOEXEC");
            let _ = std::fs::remove_dir_all(&dir);
        }

        /// R1 F4: Chrome inherits fds 0-4 and nothing else. A sentinel fd the test opens without
        /// close-on-exec (as a careless library elsewhere in the process could) must not reach
        /// the child. The fake lists its own fds before it becomes `cat`.
        #[tokio::test]
        async fn an_inheritable_fd_of_the_parent_does_not_reach_chrome() {
            const SENTINEL: libc::c_int = 777;
            let dir = scratch("sentinel");
            let fds_out = dir.join("fds");
            let fake = dir.join("fake-chrome");
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::write(
                    &fake,
                    "#!/bin/sh\nls /proc/$$/fd > \"$FDS_OUT\"\nexec cat <&3 >&4\n",
                )
                .unwrap();
                std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
            }
            let null = std::fs::File::open("/dev/null").unwrap();
            // F_DUPFD (not F_DUPFD_CLOEXEC): the new fd is inheritable.
            // SAFETY: `null` is open; the returned fd is closed below.
            let sentinel = unsafe {
                libc::fcntl(
                    std::os::fd::AsRawFd::as_raw_fd(&null),
                    libc::F_DUPFD,
                    SENTINEL,
                )
            };
            assert_eq!(sentinel, SENTINEL, "SENTINEL_NOT_PLACED: got fd {sentinel}");
            let envs = HashMap::from([("FDS_OUT".to_string(), fds_out.display().to_string())]);
            let result = spawn_piped(&fake, Vec::new(), Some(&envs));
            // SAFETY: closes only the fd this test made.
            unsafe { libc::close(sentinel) };
            let mut piped = result.expect("spawn");
            drop(piped.writer);
            let mut rest = Vec::new();
            tokio::time::timeout(HANG_GUARD, piped.reader.read_to_end(&mut rest))
                .await
                .expect("the child's output never ended")
                .unwrap();
            let _ = piped.child.wait().await;

            let listed = std::fs::read_to_string(&fds_out).unwrap();
            let fds: Vec<&str> = listed.split_whitespace().collect();
            for wanted in ["3", "4"] {
                assert!(
                    fds.contains(&wanted),
                    "PIPE_FD_MISSING: {wanted} not in {fds:?}"
                );
            }
            assert!(
                !fds.contains(&SENTINEL.to_string().as_str()),
                "SENTINEL_INHERITED: fd {SENTINEL} reached Chrome: {fds:?}"
            );
            let _ = std::fs::remove_dir_all(&dir);
        }

        /// The environment variable that turns the next test into the child half of
        /// [`the_pipe_survives_a_parent_with_stdin_stdout_and_stderr_closed`].
        const CLOSED_STDIO_RESULT: &str = "CDPO_PIPE_CLOSED_STDIO_RESULT";

        /// R1 F2, child half: run by the test below in a fresh copy of this test binary, never
        /// on its own. With 0, 1 and 2 closed, `pipe2` hands those numbers out to the pipe, and
        /// the child's stdio set-up would overwrite them unless the ends are moved above 4 first.
        /// Writes `ok` or the failure to the file the parent named: stderr is closed here.
        #[tokio::test]
        #[ignore = "child half of the closed-stdio test; the parent runs it"]
        async fn closed_stdio_child() {
            let Ok(result_path) = std::env::var(CLOSED_STDIO_RESULT) else {
                return;
            };
            let dir = scratch("closed-stdio");
            let fake = fake_chrome(&dir);
            let envs = HashMap::from([(
                "ARGV_OUT".to_string(),
                dir.join("argv").display().to_string(),
            )]);
            // SAFETY: this process is a dedicated child of the parent test; nothing else uses
            // its stdio.
            unsafe {
                libc::close(0);
                libc::close(1);
                libc::close(2);
            }
            let outcome: Result<(), String> = async {
                let mut piped = spawn_piped(&fake, Vec::new(), Some(&envs))
                    .map_err(|e| format!("spawn: {e}"))?;
                let frame = b"closed-stdio\0";
                piped
                    .writer
                    .write_all(frame)
                    .await
                    .map_err(|e| format!("write: {e}"))?;
                piped
                    .writer
                    .flush()
                    .await
                    .map_err(|e| format!("flush: {e}"))?;
                let mut back = vec![0u8; frame.len()];
                match tokio::time::timeout(HANG_GUARD, piped.reader.read_exact(&mut back)).await {
                    Err(_) => return Err("ECHO_TIMEOUT".into()),
                    Ok(Err(e)) => return Err(format!("ECHO_READ: {e}")),
                    Ok(Ok(_)) => {}
                }
                if back != frame {
                    return Err(format!("ECHO_MISMATCH: {back:?}"));
                }
                drop(piped.writer);
                let _ = piped.child.wait().await;
                Ok(())
            }
            .await;
            let line = match outcome {
                Ok(()) => "ok".to_string(),
                Err(e) => e,
            };
            std::fs::write(&result_path, line).unwrap();
            let _ = std::fs::remove_dir_all(&dir);
        }

        /// R1 F2: the pipe still carries frames when the parent's stdin, stdout and stderr are
        /// all closed. Runs [`closed_stdio_child`] in a new copy of this test binary.
        #[test]
        fn the_pipe_survives_a_parent_with_stdin_stdout_and_stderr_closed() {
            let dir = scratch("closed-stdio-parent");
            let result = dir.join("result");
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "browser::pipe_launch::tests::linux_spawn::closed_stdio_child",
                    "--ignored",
                    "--test-threads=1",
                ])
                .env(CLOSED_STDIO_RESULT, &result)
                .status()
                .unwrap();
            let got = std::fs::read_to_string(&result).unwrap_or_else(|e| {
                panic!("CHILD_HALF_DID_NOT_RUN: no result file ({e}); child exited {status:?}")
            });
            assert_eq!(got, "ok", "CLOSED_STDIO_PIPE_BROKEN");
            let _ = std::fs::remove_dir_all(&dir);
        }

        /// R1 F1 through the public door: `launch_pipe` with the switch as one string arg
        /// returns an error naming it, and the program never runs.
        #[tokio::test]
        async fn launch_pipe_refuses_a_port_switch_given_as_one_string_and_runs_nothing() {
            use crate::browser::{Browser, BrowserConfig, PipeConfig};
            let dir = scratch("launch-refuse");
            let ran = dir.join("ran");
            let fake = dir.join("fake-chrome");
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::write(&fake, format!("#!/bin/sh\ntouch '{}'\n", ran.display())).unwrap();
                std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
            }
            for given in [
                "remote-debugging-port=9222",
                "remote-debugging-address=0.0.0.0",
                "remote-debugging-pipe",
                "remote-debugging-io-pipes=3,4",
            ] {
                let config = BrowserConfig::builder()
                    .chrome_executable(&fake)
                    .user_data_dir(dir.join("profile"))
                    .arg(given)
                    .build()
                    .unwrap();
                let err = Browser::launch_pipe(config, PipeConfig::default())
                    .await
                    .err()
                    .unwrap_or_else(|| panic!("LAUNCH_NOT_REFUSED: {given}"));
                let name = given.split('=').next().unwrap();
                assert!(
                    err.to_string().contains(&format!("--{name}")),
                    "REFUSAL_DOES_NOT_NAME_THE_SWITCH: {given}: {err}"
                );
            }
            assert!(
                !ran.exists(),
                "PROGRAM_RAN: a refused launch started the program"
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
