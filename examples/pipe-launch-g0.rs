//! G0 for an owned pipe launch (screen-play-rs#1735 C5): a real Chrome over
//! `Browser::launch_pipe`, N runs. Each run navigates, evaluates, sets and reads a cookie, checks
//! that no Chrome process of this run listens on TCP, and then ends the browser: odd runs by
//! `close()` + `wait()`, even runs by dropping `Browser` and the handler. Either way the main
//! Chrome process must be gone (or a zombie) within a bounded wait.
//!
//! `cargo run --example pipe-launch-g0 --features pipe-transport -- [runs] [chrome]`

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use chromiumoxide::browser::{Browser, BrowserConfig, PipeConfig};
use chromiumoxide::cdp::browser_protocol::network::CookieParam;
use futures::StreamExt;

const BOUND: Duration = Duration::from_secs(15);

/// Every pid whose cmdline mentions `marker` (this run's profile dir).
fn pids_of(marker: &str) -> Vec<u32> {
    let mut out = Vec::new();
    for e in std::fs::read_dir("/proc").into_iter().flatten().flatten() {
        let Ok(pid) = e.file_name().to_string_lossy().parse::<u32>() else {
            continue;
        };
        if let Ok(c) = std::fs::read(format!("/proc/{pid}/cmdline")) {
            if String::from_utf8_lossy(&c).contains(marker) {
                out.push(pid);
            }
        }
    }
    out
}

/// `ss -ltnpH` lines owned by any of `pids`. Fails, rather than reporting "nothing listens",
/// when `ss` cannot be run or exits non-zero (fork PR #12 R1 F5).
fn listening(pids: &[u32]) -> Result<Vec<String>, String> {
    let out = std::process::Command::new("ss")
        .args(["-ltnpH"])
        .output()
        .map_err(|e| format!("ORACLE_SS_DID_NOT_RUN: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "ORACLE_SS_FAILED: {:?}: {}",
            out.status,
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter(|l| pids.iter().any(|p| l.contains(&format!("pid={p},"))))
        .map(str::to_string)
        .collect())
}

/// The oracle's positive control: this process listens on a loopback port and `ss` must name
/// this pid on it. Without it, an `ss` that cannot show owners (no `-p` rights) would report
/// every Chrome as "not listening" (fork PR #12 R1 F5).
fn oracle_sees_owners() -> Result<(), String> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
    let me = std::process::id();
    let seen = listening(&[me])?;
    drop(listener);
    if seen.is_empty() {
        return Err(format!(
            "ORACLE_BLIND: ss does not show pid {me} on its own listener"
        ));
    }
    Ok(())
}

/// Gone, or a zombie nobody has reaped yet.
fn ended(pid: u32) -> bool {
    match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Err(_) => true,
        Ok(s) => s
            .rsplit(')')
            .next()
            .is_some_and(|r| r.trim_start().starts_with('Z')),
    }
}

async fn one_run(i: usize, chrome: &Path, root: &Path) -> Result<String, String> {
    let profile = root.join(format!("g0-profile-{i}"));
    let _ = std::fs::remove_dir_all(&profile);
    let marker = profile.display().to_string();
    let config = BrowserConfig::builder()
        .chrome_executable(chrome)
        .new_headless_mode()
        .user_data_dir(&profile)
        .build()
        .map_err(|e| format!("config: {e}"))?;
    let t0 = Instant::now();
    let (mut browser, mut handler) = Browser::launch_pipe(config, PipeConfig::default())
        .await
        .map_err(|e| format!("launch_pipe: {e}"))?;
    let task = tokio::spawn(async move { while let Some(Ok(_)) = handler.next().await {} });
    let pid = browser
        .get_mut_child()
        .and_then(|c| c.as_mut_inner().id())
        .ok_or("no pid")?;

    let page = browser
        .new_page("data:text/html,<title>g0</title><p>pipe</p>")
        .await
        .map_err(|e| format!("new_page: {e}"))?;
    let three: i64 = page
        .evaluate("1 + 2")
        .await
        .map_err(|e| format!("evaluate: {e}"))?
        .into_value()
        .map_err(|e| format!("value: {e}"))?;
    if three != 3 {
        return Err(format!("evaluate gave {three}"));
    }
    let cookie = CookieParam::builder()
        .name("g0")
        .value(format!("run-{i}"))
        .url("https://g0.test/")
        .build()
        .map_err(|e| format!("cookie: {e}"))?;
    browser
        .set_cookies(vec![cookie])
        .await
        .map_err(|e| format!("set_cookies: {e}"))?;
    let got = browser
        .get_cookies()
        .await
        .map_err(|e| format!("get_cookies: {e}"))?;
    if !got
        .iter()
        .any(|c| c.name == "g0" && c.value == format!("run-{i}"))
    {
        return Err(format!("cookie not read back: {got:?}"));
    }

    let pids = pids_of(&marker);
    if !pids.contains(&pid) {
        return Err(format!(
            "ORACLE_PID_SCAN_MISSED: launched pid {pid} not among {pids:?} for {marker}"
        ));
    }
    let tcp = listening(&pids)?;
    if !tcp.is_empty() {
        return Err(format!(
            "{} chrome processes, listening: {tcp:?}",
            pids.len()
        ));
    }
    let worked = t0.elapsed();

    let how = if i % 2 == 1 {
        browser.close().await.map_err(|e| format!("close: {e}"))?;
        tokio::time::timeout(BOUND, browser.wait())
            .await
            .map_err(|_| "wait() did not return".to_string())?
            .map_err(|e| format!("wait: {e}"))?;
        tokio::time::timeout(BOUND, task)
            .await
            .map_err(|_| "handler did not end")?
            .ok();
        "close"
    } else {
        drop(page);
        drop(browser);
        task.abort();
        "drop"
    };
    let t1 = Instant::now();
    while !ended(pid) {
        if t1.elapsed() > BOUND {
            return Err(format!("{how}: chrome {pid} still running after {BOUND:?}"));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let _ = std::fs::remove_dir_all(&profile);
    Ok(format!(
        "work {:?}, {} procs, 0 listening, ended by {how} in {:?}",
        worked,
        pids.len(),
        t1.elapsed()
    ))
}

#[tokio::main]
async fn main() {
    let mut a = std::env::args().skip(1);
    let runs: usize = a.next().and_then(|s| s.parse().ok()).unwrap_or(25);
    let chrome = PathBuf::from(a.next().unwrap_or_else(|| "/usr/bin/google-chrome".into()));
    let root = std::env::temp_dir().join(format!("cdpo-g0-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    if let Err(e) = oracle_sees_owners() {
        println!("G0 linux pipe launch: oracle unusable: {e}");
        std::process::exit(2);
    }
    let mut ok = 0;
    for i in 1..=runs {
        match tokio::time::timeout(Duration::from_secs(120), one_run(i, &chrome, &root)).await {
            Ok(Ok(line)) => {
                ok += 1;
                println!("run {i:>2}: PASS {line}");
            }
            Ok(Err(e)) => println!("run {i:>2}: FAIL {e}"),
            Err(_) => println!("run {i:>2}: FAIL hang guard (120 s)"),
        }
    }
    let _ = std::fs::remove_dir_all(&root);
    println!(
        "G0 linux pipe launch: {ok}/{runs} passed (chrome {})",
        chrome.display()
    );
    if ok != runs {
        std::process::exit(1);
    }
}
