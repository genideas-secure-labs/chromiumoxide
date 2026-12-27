//! The pipe backend against a scripted peer on in-memory byte pipes (screen-play-rs#1735, B1).
//!
//! These drive the [`Connection`] itself, polled by hand with a no-op waker, so every step is
//! explicit: what the connection wrote, what it delivered, when it ended. The handler-level
//! behaviour is `tests/pipe_handler.rs`.

use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use chromiumoxide_cdp::cdp::CdpEventMessage;
use chromiumoxide_cdp::cdp::events::CdpEvent;
use chromiumoxide_types::{CallId, Message, MethodCall};
use futures::Stream;
use futures::task::{AtomicWaker, noop_waker_ref};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf, duplex};

use super::{MAX_ADMITTED, MAX_FRAME_BYTES, PipeSettings};
use crate::cmd::lifecycle::{
    CallContext, CommandLifecycle, DriverWaker, LifecycleClock, ManualClock,
};
use crate::conn::Connection;
use crate::error::{CdpError, PipeClosed, PipeError};

type Conn = Connection<CdpEventMessage>;

const LONG: u64 = 30_000;

/// What one round of polling the connection produced.
#[derive(Default)]
struct Pumped {
    msgs: Vec<Message<CdpEventMessage>>,
    errs: Vec<CdpError>,
    ended: bool,
}

/// Poll the connection until it has nothing ready.
fn pump(conn: &mut Conn) -> Pumped {
    let mut cx = Context::from_waker(noop_waker_ref());
    let mut out = Pumped::default();
    for _ in 0..10_000 {
        match Pin::new(&mut *conn).poll_next(&mut cx) {
            Poll::Ready(Some(Ok(msg))) => out.msgs.push(msg),
            Poll::Ready(Some(Err(err))) => out.errs.push(err),
            Poll::Ready(None) => {
                out.ended = true;
                return out;
            }
            Poll::Pending => return out,
        }
    }
    panic!("the connection never returned Pending");
}

/// Read what is buffered on `stream` without waiting; `true` once it reports end of stream.
fn read_available(stream: &mut (impl AsyncRead + Unpin)) -> (Vec<u8>, bool) {
    let mut cx = Context::from_waker(noop_waker_ref());
    let mut out = Vec::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let mut rb = ReadBuf::new(&mut buf);
        match Pin::new(&mut *stream).poll_read(&mut cx, &mut rb) {
            Poll::Ready(Ok(())) if rb.filled().is_empty() => return (out, true),
            Poll::Ready(Ok(())) => out.extend_from_slice(rb.filled()),
            Poll::Ready(Err(e)) => panic!("peer read failed: {e}"),
            Poll::Pending => return (out, false),
        }
    }
}

/// A connection and the peer's ends of its two pipes.
struct Wire {
    conn: Conn,
    /// What the connection writes.
    to_peer: DuplexStream,
    /// What the connection reads. `None` once the peer closed it.
    from_peer: Option<DuplexStream>,
    clock: ManualClock,
    driver: DriverWaker,
}

fn settings(clock: &ManualClock, driver: &DriverWaker) -> PipeSettings {
    PipeSettings {
        clock: Arc::new(clock.clone()),
        default_timeout: Duration::from_millis(LONG),
        driver: driver.clone(),
    }
}

fn wire(out_capacity: usize) -> Wire {
    let (conn_w, to_peer) = duplex(out_capacity);
    let (from_peer, conn_r) = duplex(4 << 20);
    let clock = ManualClock::new();
    let driver: DriverWaker = Arc::new(AtomicWaker::new());
    let conn = Conn::pipe(conn_r, conn_w, settings(&clock, &driver)).expect("pipe connection");
    Wire {
        conn,
        to_peer,
        from_peer: Some(from_peer),
        clock,
        driver,
    }
}

impl Wire {
    fn lifecycle(&self, ms: u64) -> Arc<CommandLifecycle> {
        CommandLifecycle::new(
            self.clock.now() + Duration::from_millis(ms),
            self.driver.clone(),
        )
    }

    fn submit(&mut self, method: &str, params: Value) -> crate::error::Result<CallId> {
        let lc = self.lifecycle(LONG);
        self.submit_with(method, params, lc)
    }

    fn submit_with(
        &mut self,
        method: &str,
        params: Value,
        lc: Arc<CommandLifecycle>,
    ) -> crate::error::Result<CallId> {
        self.conn
            .submit_command_with(method.to_string().into(), None, params, CallContext::of(lc))
    }

    async fn peer_write(&mut self, bytes: &[u8]) {
        self.from_peer
            .as_mut()
            .expect("peer pipe open")
            .write_all(bytes)
            .await
            .expect("peer write");
    }
}

fn frame(v: &Value) -> Vec<u8> {
    let mut b = serde_json::to_vec(v).unwrap();
    b.push(0);
    b
}

fn id_json(id: CallId) -> Value {
    serde_json::to_value(id).unwrap()
}

fn created_event(title: &str) -> Value {
    json!({
        "method": "Target.targetCreated",
        "params": { "targetInfo": {
            "targetId": "T1", "type": "page", "title": title, "url": "about:blank",
            "attached": false, "canAccessOpener": false,
        }},
    })
}

fn created_title(msg: &Message<CdpEventMessage>) -> Option<String> {
    match msg {
        Message::Event(ev) => match &ev.params {
            CdpEvent::TargetTargetCreated(ev) => Some(ev.target_info.title.clone()),
            _ => None,
        },
        Message::Response(_) => None,
    }
}

fn response_id(msg: &Message<CdpEventMessage>) -> Option<CallId> {
    match msg {
        Message::Response(r) => Some(r.id),
        Message::Event(_) => None,
    }
}

fn closed(err: &CdpError) -> Option<PipeClosed> {
    match err {
        CdpError::Pipe(PipeError::Closed(reason)) => Some(*reason),
        _ => None,
    }
}

/// Fragmented, coalesced, escaped and non-ASCII frames arrive whole; every frame sent carries
/// exactly one NUL.
#[tokio::test]
async fn nul_fragmentation_preserves_event_and_reply() {
    let mut w = wire(1 << 20);
    let a = w
        .submit("Runtime.evaluate", json!({"expression": "a"}))
        .unwrap();
    let b = w
        .submit("Runtime.evaluate", json!({"expression": "b"}))
        .unwrap();
    let p = pump(&mut w.conn);
    assert!(p.errs.is_empty() && !p.ended, "connection failed early");

    // One command in flight: A, delimited by exactly one NUL at its end.
    let (out, _) = read_available(&mut w.to_peer);
    assert_eq!(
        out.iter().filter(|b| **b == 0).count(),
        1,
        "A's frame: {out:?}"
    );
    assert_eq!(out.last(), Some(&0));
    let call: Value = serde_json::from_slice(&out[..out.len() - 1]).expect("A is JSON");
    assert_eq!(call["id"], id_json(a));

    // An event and A's reply, coalesced, then cut inside a multi-byte character and inside an
    // escape sequence.
    let title = "한글 \"인용\" \\ é";
    let mut bytes = frame(&created_event(title));
    bytes.extend(frame(&json!({ "id": a, "result": { "v": "값" } })));
    let cut1 = bytes.windows(3).position(|w| w == "한".as_bytes()).unwrap() + 1;
    let cut2 = bytes.windows(2).position(|w| w == b"\\\"").unwrap() + 1;
    let mut got = Vec::new();
    for chunk in [&bytes[..cut1], &bytes[cut1..cut2], &bytes[cut2..]] {
        w.peer_write(chunk).await;
        let p = pump(&mut w.conn);
        assert!(
            p.errs.is_empty(),
            "a fragment failed the connection: {:?}",
            p.errs
        );
        got.extend(p.msgs);
    }
    assert_eq!(got.len(), 2, "the event and A's reply, each once");
    assert_eq!(created_title(&got[0]).as_deref(), Some(title));
    assert_eq!(response_id(&got[1]), Some(a));

    // A answered: B goes out, again with exactly one NUL.
    let (out, _) = read_available(&mut w.to_peer);
    assert_eq!(
        out.iter().filter(|b| **b == 0).count(),
        1,
        "B's frame: {out:?}"
    );
    let call: Value = serde_json::from_slice(&out[..out.len() - 1]).expect("B is JSON");
    assert_eq!(call["id"], id_json(b));

    // B's reply and an event in one write.
    let mut bytes = frame(&json!({ "id": b, "result": {} }));
    bytes.extend(frame(&created_event("second")));
    w.peer_write(&bytes).await;
    let p = pump(&mut w.conn);
    assert!(p.errs.is_empty());
    assert_eq!(p.msgs.len(), 2, "B's reply and the second event");
    assert_eq!(response_id(&p.msgs[0]), Some(b));
    assert_eq!(created_title(&p.msgs[1]).as_deref(), Some("second"));
}

/// An event arrives while the connection's write is blocked half-way.
#[tokio::test]
async fn blocked_write_still_delivers_events() {
    let mut w = wire(64);
    w.submit("Runtime.evaluate", json!({"expression": "x".repeat(4096)}))
        .unwrap();
    let p = pump(&mut w.conn);
    assert!(p.errs.is_empty());
    let (written, len) = w.conn.active_written().expect("a command being written");
    assert!(written < len, "the write must be blocked: {written}/{len}");

    w.peer_write(&frame(&created_event("during-write"))).await;
    let p = pump(&mut w.conn);
    assert!(p.errs.is_empty());
    assert_eq!(
        p.msgs.iter().filter_map(created_title).collect::<Vec<_>>(),
        vec!["during-write".to_string()],
        "the event must arrive while the write is blocked"
    );
    let (still, _) = w.conn.active_written().expect("still writing");
    assert!(
        still < len,
        "the event was read while the write was blocked"
    );

    // Drain: the write completes once the peer reads.
    let mut seen = Vec::new();
    for _ in 0..1000 {
        let (out, _) = read_available(&mut w.to_peer);
        seen.extend(out);
        if seen.last() == Some(&0) {
            break;
        }
        pump(&mut w.conn);
        // Give the task back to tokio: its cooperative budget would otherwise make the duplex
        // report `Pending` forever inside this one poll of the test task.
        tokio::task::yield_now().await;
    }
    assert_eq!(seen.len(), len, "the whole frame was written once");
}

/// The exact-size frame in each direction is accepted; one byte more is refused before the
/// buffer grows past the limit, or before any byte is written; the 129th command is refused.
#[tokio::test]
async fn frame_and_queue_bounds_refuse_before_growth() {
    // Incoming, exact size.
    let mut w = wire(1 << 20);
    let base = serde_json::to_vec(&created_event("")).unwrap().len();
    let title = "a".repeat(MAX_FRAME_BYTES - base);
    let exact = serde_json::to_vec(&created_event(&title)).unwrap();
    assert_eq!(exact.len(), MAX_FRAME_BYTES);
    let mut bytes = exact;
    bytes.push(0);
    w.peer_write(&bytes).await;
    let mut got = Vec::new();
    for _ in 0..100 {
        let p = pump(&mut w.conn);
        assert!(
            p.errs.is_empty(),
            "the exact-size frame was refused: {:?}",
            p.errs
        );
        got.extend(p.msgs);
        if !got.is_empty() {
            break;
        }
    }
    assert_eq!(got.iter().filter_map(created_title).count(), 1);
    assert_eq!(created_title(&got[0]).map(|t| t.len()), Some(title.len()));

    // Incoming, one byte over, never delimited: refused before the buffer exceeds the limit.
    let over = vec![b'a'; MAX_FRAME_BYTES + 1];
    let mut refused = None;
    for chunk in over.chunks(256 * 1024) {
        w.peer_write(chunk).await;
        let p = pump(&mut w.conn);
        assert!(
            w.conn.buffered_input_len() <= MAX_FRAME_BYTES,
            "buffered {} > {MAX_FRAME_BYTES}",
            w.conn.buffered_input_len()
        );
        if let Some(err) = p.errs.first() {
            refused = closed(err);
            break;
        }
    }
    assert_eq!(refused, Some(PipeClosed::Oversized));

    // Outgoing, exact size: admitted and written whole.
    let mut w = wire(4 << 20);
    let call = |pad: &str, id: usize| MethodCall {
        id: CallId::new(id),
        method: "Runtime.evaluate".into(),
        session_id: None,
        params: json!({ "expression": pad }),
    };
    let base = serde_json::to_vec(&call("", 0)).unwrap().len();
    let pad = "b".repeat(MAX_FRAME_BYTES - base);
    assert_eq!(
        serde_json::to_vec(&call(&pad, 0)).unwrap().len(),
        MAX_FRAME_BYTES
    );
    w.submit("Runtime.evaluate", json!({ "expression": pad }))
        .expect("an exact-size frame is admitted");
    let mut out = Vec::new();
    for _ in 0..1000 {
        pump(&mut w.conn);
        out.extend(read_available(&mut w.to_peer).0);
        if out.last() == Some(&0) {
            break;
        }
    }
    assert_eq!(
        out.len(),
        MAX_FRAME_BYTES + 1,
        "the exact frame plus its NUL"
    );

    // Outgoing, one byte over: refused, zero bytes.
    let pad = "b".repeat(MAX_FRAME_BYTES - base + 1);
    match w.submit("Runtime.evaluate", json!({ "expression": pad })) {
        Err(CdpError::Pipe(PipeError::FrameTooLarge { len, max })) => {
            assert_eq!(len, MAX_FRAME_BYTES + 1);
            assert_eq!(max, MAX_FRAME_BYTES);
        }
        other => panic!("an oversized frame must be refused, got {other:?}"),
    }
    pump(&mut w.conn);
    assert!(
        read_available(&mut w.to_peer).0.is_empty(),
        "no byte of it was written"
    );

    // The queue: 128 admitted, the 129th refused.
    let mut w = wire(1 << 20);
    for n in 0..MAX_ADMITTED {
        w.submit("Runtime.evaluate", json!({ "expression": n }))
            .unwrap_or_else(|e| panic!("command {n} refused: {e:?}"));
    }
    assert_eq!(w.conn.admitted_len(), MAX_ADMITTED);
    match w.submit("Runtime.evaluate", json!({ "expression": "one too many" })) {
        Err(CdpError::Pipe(PipeError::QueueFull(n))) => assert_eq!(n, MAX_ADMITTED),
        other => panic!("the 129th command must be refused, got {other:?}"),
    }
    assert_eq!(w.conn.admitted_len(), MAX_ADMITTED);
}

/// One fixture per way the peer can end or corrupt the stream: the connection reports exactly
/// one terminal error, ends, closes its writer, writes nothing more and admits nothing more.
#[tokio::test]
async fn eof_and_invalid_frame_settle_pending_once() {
    let mut big = vec![b'{'; MAX_FRAME_BYTES + 1];
    big.extend_from_slice(b"}");
    let cases: Vec<(&str, Option<Vec<u8>>, PipeClosed)> = vec![
        ("clean EOF", None, PipeClosed::Eof),
        (
            "truncated",
            Some(b"{\"id\":0,\"res".to_vec()),
            PipeClosed::Truncated,
        ),
        (
            "malformed JSON",
            Some(b"{not json}\0".to_vec()),
            PipeClosed::Malformed,
        ),
        (
            "invalid UTF-8 in event data",
            Some(
                b"{\"method\":\"Runtime.consoleAPICalled\",\"params\":{\"value\":\"\xff\"}}\0"
                    .to_vec(),
            ),
            PipeClosed::Malformed,
        ),
        (
            "raw NUL boundary",
            Some(b"\0".to_vec()),
            PipeClosed::Malformed,
        ),
        ("oversized", Some(big), PipeClosed::Oversized),
        // #1735 C2 (coord 11583): only an id-less object with a string method is an event
        // candidate; every other frame that fails the typed parse still ends the connection.
        // A numeric id would read as a `Response` (it ignores unknown keys) and end the
        // connection as an answer to no command; a non-numeric one fails both readings.
        (
            "unreadable frame with an id",
            Some(frame(&drift_event_with(Some(json!("7"))))),
            PipeClosed::Malformed,
        ),
        (
            "unreadable frame with id null",
            Some(frame(&drift_event_with(Some(Value::Null)))),
            PipeClosed::Malformed,
        ),
        (
            "malformed response (bad id type)",
            Some(frame(&json!({"id": "x", "result": {}}))),
            PipeClosed::Malformed,
        ),
        (
            "non-string method",
            Some(frame(&json!({"method": 5, "params": {}}))),
            PipeClosed::Malformed,
        ),
        (
            "no method, no id",
            Some(frame(&json!({"params": {}}))),
            PipeClosed::Malformed,
        ),
        (
            "a JSON array",
            Some(b"[1,2]\0".to_vec()),
            PipeClosed::Malformed,
        ),
    ];
    for (name, bytes, want) in cases {
        let mut w = wire(1 << 20);
        let a = w
            .submit("Runtime.evaluate", json!({"expression": "A"}))
            .unwrap();
        pump(&mut w.conn);
        let (a_frame, _) = read_available(&mut w.to_peer);
        let _b = w
            .submit("Runtime.evaluate", json!({"expression": "QUEUED-B"}))
            .unwrap();

        let truncate = want == PipeClosed::Truncated;
        if let Some(bytes) = bytes {
            w.peer_write(&bytes).await;
        }
        if bytes_close(want, truncate) {
            w.from_peer = None;
        }
        let mut errs = Vec::new();
        let mut ended = false;
        for _ in 0..1000 {
            let p = pump(&mut w.conn);
            errs.extend(p.errs);
            if p.ended {
                ended = true;
                break;
            }
        }
        assert_eq!(
            errs.iter().map(closed).collect::<Vec<_>>(),
            vec![Some(want)],
            "{name}: exactly one terminal error"
        );
        assert!(ended, "{name}: the connection must end");
        let again = pump(&mut w.conn);
        assert!(
            again.ended && again.errs.is_empty(),
            "{name}: ended stays ended"
        );

        let (rest, eof) = read_available(&mut w.to_peer);
        assert!(rest.is_empty(), "{name}: nothing written after A: {rest:?}");
        assert!(eof, "{name}: the writer must be closed");
        assert!(
            !String::from_utf8_lossy(&a_frame).contains("QUEUED-B"),
            "{name}: B was never sent"
        );
        match w.submit("Runtime.evaluate", json!({"expression": "C"})) {
            Err(e) if closed(&e) == Some(want) => {}
            other => panic!("{name}: a closed connection admits nothing, got {other:?}"),
        }
        let _ = a;
    }
}

/// An event Chrome sends in a shape these types cannot read: `Target.targetCreated` whose
/// `targetInfo` lacks its required fields (the shape of Chrome 157's renamed
/// `clientSecurityState` field, on a type this test can name). `id`: `None` leaves the key out.
fn drift_event_with(id: Option<Value>) -> Value {
    let mut ev = json!({
        "method": "Target.targetCreated",
        "params": { "targetInfo": { "targetId": "T9", "renamedField": "x" } },
    });
    if let Some(id) = id {
        ev["id"] = id;
    }
    ev
}

/// #1735 C2 (coord 11580/11583): an event these types cannot read, arriving between a command's
/// write and its answer, is skipped. The pipe stays open, the next event is delivered, the
/// answer still completes the command on the wire, and the queued command is written after it.
#[tokio::test]
async fn an_unreadable_event_between_write_and_answer_keeps_the_pipe() {
    let mut w = wire(1 << 20);
    let a = w
        .submit("Runtime.evaluate", json!({"expression": "A"}))
        .unwrap();
    pump(&mut w.conn);
    let (a_frame, _) = read_available(&mut w.to_peer);
    assert!(
        String::from_utf8_lossy(&a_frame).contains("\"A\""),
        "A is on the wire"
    );
    let _b = w
        .submit("Runtime.evaluate", json!({"expression": "QUEUED-B"}))
        .unwrap();

    w.peer_write(&frame(&drift_event_with(None))).await;
    w.peer_write(&frame(&created_event("after-drift"))).await;
    let p = pump(&mut w.conn);
    assert!(
        p.errs.is_empty() && !p.ended,
        "the drift event ended nothing: {:?}",
        p.errs
    );
    assert_eq!(
        p.msgs.iter().filter_map(created_title).collect::<Vec<_>>(),
        vec!["after-drift".to_string()],
        "the unreadable event is skipped, the next one delivered"
    );
    assert!(
        p.msgs.iter().all(|m| response_id(m).is_none()),
        "the skipped event answered nothing"
    );
    let (early, _) = read_available(&mut w.to_peer);
    assert!(
        early.is_empty(),
        "B waits for A's answer: the drift event did not clear A"
    );

    w.peer_write(&frame(&json!({"id": id_json(a), "result": {}})))
        .await;
    let p = pump(&mut w.conn);
    assert!(p.errs.is_empty() && !p.ended);
    assert_eq!(
        p.msgs.iter().filter_map(response_id).collect::<Vec<_>>(),
        vec![a],
        "A's answer completes A"
    );
    let (b_frame, _) = read_available(&mut w.to_peer);
    assert!(
        String::from_utf8_lossy(&b_frame).contains("QUEUED-B"),
        "B is written after A's answer"
    );
}

/// #1735 C2 (coord 11583): a skipped event does not move the deadline of the command on the
/// wire. A sent command whose budget passes after one ends the connection as it would without it.
#[tokio::test]
async fn an_unreadable_event_does_not_extend_the_command_deadline() {
    const BUDGET: Duration = Duration::from_millis(100);
    let mut w = wire(1 << 20);
    let lc = w.lifecycle(BUDGET.as_millis() as u64);
    w.submit_with("Runtime.evaluate", json!({"expression": "A"}), lc)
        .unwrap();
    pump(&mut w.conn);
    let (a_frame, _) = read_available(&mut w.to_peer);
    assert_eq!(a_frame.last(), Some(&0), "A written whole");

    w.clock.advance(BUDGET / 2);
    w.peer_write(&frame(&drift_event_with(None))).await;
    let p = pump(&mut w.conn);
    assert!(
        p.errs.is_empty() && !p.ended,
        "still open after the skipped event"
    );

    w.clock.advance(BUDGET / 2 + Duration::from_millis(1));
    let errs = pump_until_end(&mut w.conn);
    assert_eq!(
        errs.iter().map(closed).collect::<Vec<_>>(),
        vec![Some(PipeClosed::ActiveExpired)],
        "A expires at its original deadline"
    );
}

/// Review R4 F1: a reader that is always ready with unreadable events cannot hold one poll. The
/// poll yields (waking itself) after a bounded number of skips; the frames after them are still
/// delivered in order on later polls, and the command on the wire keeps its deadline.
#[tokio::test]
async fn a_flood_of_unreadable_events_yields_between_polls() {
    use futures::task::{ArcWake, waker};
    struct Count(AtomicUsize);
    impl ArcWake for Count {
        fn wake_by_ref(arc_self: &Arc<Self>) {
            arc_self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    const BUDGET: Duration = Duration::from_millis(100);
    let mut w = wire(1 << 20);
    let lc = w.lifecycle(BUDGET.as_millis() as u64);
    w.submit_with("Runtime.evaluate", json!({"expression": "A"}), lc)
        .unwrap();
    pump(&mut w.conn);
    let (a_frame, _) = read_available(&mut w.to_peer);
    assert_eq!(a_frame.last(), Some(&0), "A written whole");

    // A fixed size, not one derived from the bound: the mutant that lifts the bound
    // (`usize::MAX`) must reach poll_next and fail there, not overflow here (review R5 F1).
    let flood = 192;
    let mut bytes = Vec::new();
    for _ in 0..flood {
        bytes.extend(frame(&drift_event_with(None)));
    }
    bytes.extend(frame(&created_event("after-flood")));
    w.peer_write(&bytes).await;

    let count = Arc::new(Count(AtomicUsize::new(0)));
    let wk = waker(count.clone());
    let mut cx = Context::from_waker(&wk);
    match Pin::new(&mut w.conn).poll_next(&mut cx) {
        Poll::Pending => {}
        Poll::Ready(other) => panic!("one poll ran through the whole flood: {other:?}"),
    }
    assert!(
        count.0.load(Ordering::SeqCst) >= 1,
        "a poll that yields on its budget wakes itself"
    );

    // `pump` stops at the first Pending, and each budgeted yield is one: poll a few more times.
    let mut p = Pumped::default();
    for _ in 0..8 {
        let more = pump(&mut w.conn);
        p.msgs.extend(more.msgs);
        p.errs.extend(more.errs);
        p.ended |= more.ended;
    }
    assert!(p.errs.is_empty() && !p.ended, "the flood ended nothing");
    assert_eq!(
        p.msgs.iter().filter_map(created_title).collect::<Vec<_>>(),
        vec!["after-flood".to_string()],
        "the event after the flood is delivered"
    );

    w.clock.advance(BUDGET + Duration::from_millis(1));
    let errs = pump_until_end(&mut w.conn);
    assert_eq!(
        errs.iter().map(closed).collect::<Vec<_>>(),
        vec![Some(PipeClosed::ActiveExpired)],
        "A still expires at its original deadline"
    );
}

/// Whether the case ends by the peer closing its writer.
fn bytes_close(want: PipeClosed, truncate: bool) -> bool {
    want == PipeClosed::Eof || truncate
}

#[derive(Clone, Default)]
struct WriterLog {
    bytes: Arc<Mutex<Vec<u8>>>,
    dropped: Arc<AtomicBool>,
    flushes: Arc<AtomicUsize>,
    limit: Arc<AtomicUsize>,
    flush_ready: Arc<AtomicBool>,
}

#[derive(Clone, Copy, PartialEq)]
enum Flush {
    PendingThenErr,
    AlwaysPending,
    Controlled,
}

/// A writer that accepts `chunk` bytes per call up to `limit`, and flushes as told.
struct ScriptedWriter {
    log: WriterLog,
    chunk: usize,
    flush: Flush,
}

impl AsyncWrite for ScriptedWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut bytes = self.log.bytes.lock().unwrap();
        let room = self
            .log
            .limit
            .load(Ordering::SeqCst)
            .saturating_sub(bytes.len());
        if room == 0 {
            return Poll::Pending;
        }
        let n = buf.len().min(self.chunk).min(room);
        bytes.extend_from_slice(&buf[..n]);
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let n = self.log.flushes.fetch_add(1, Ordering::SeqCst);
        match self.flush {
            Flush::PendingThenErr if n == 0 => {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            Flush::PendingThenErr => Poll::Ready(Err(io::ErrorKind::BrokenPipe.into())),
            Flush::AlwaysPending => Poll::Pending,
            Flush::Controlled if self.log.flush_ready.load(Ordering::SeqCst) => Poll::Ready(Ok(())),
            Flush::Controlled => Poll::Pending,
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl Drop for ScriptedWriter {
    fn drop(&mut self) {
        self.log.dropped.store(true, Ordering::SeqCst);
    }
}

/// A connection whose writer is scripted; returns the peer's write end (kept open).
fn scripted(
    chunk: usize,
    limit: usize,
    flush: Flush,
) -> (Conn, WriterLog, DuplexStream, ManualClock, DriverWaker) {
    let log = WriterLog {
        limit: Arc::new(AtomicUsize::new(limit)),
        ..WriterLog::default()
    };
    let writer = ScriptedWriter {
        log: log.clone(),
        chunk,
        flush,
    };
    let (peer, conn_r) = duplex(1 << 20);
    let clock = ManualClock::new();
    let driver: DriverWaker = Arc::new(AtomicWaker::new());
    let conn = Conn::pipe(conn_r, writer, settings(&clock, &driver)).expect("pipe connection");
    (conn, log, peer, clock, driver)
}

fn pump_until_end(conn: &mut Conn) -> Vec<CdpError> {
    let mut errs = Vec::new();
    for _ in 0..1000 {
        let p = pump(conn);
        errs.extend(p.errs);
        if p.ended {
            return errs;
        }
    }
    errs
}

/// A flush that fails, and a cancellation while a flush is pending or a write is partial, end
/// the connection: the writer is released, the command is never written again, and nothing more
/// is admitted.
#[tokio::test]
async fn flush_error_and_cancel_cannot_replay() {
    let submit = |conn: &mut Conn, lc: Arc<CommandLifecycle>, expr: &str| {
        conn.submit_command_with(
            "Runtime.evaluate".to_string().into(),
            None,
            json!({ "expression": expr }),
            CallContext::of(lc),
        )
    };
    let lifecycle = |clock: &ManualClock, driver: &DriverWaker| {
        CommandLifecycle::new(clock.now() + Duration::from_millis(LONG), driver.clone())
    };

    // (a) The flush fails after a write in 7-byte pieces.
    let (mut conn, log, _peer, clock, driver) = scripted(7, usize::MAX, Flush::PendingThenErr);
    submit(&mut conn, lifecycle(&clock, &driver), "A").unwrap();
    let errs = pump_until_end(&mut conn);
    assert_eq!(
        errs.iter().map(closed).collect::<Vec<_>>(),
        vec![Some(PipeClosed::Flush(io::ErrorKind::BrokenPipe))],
        "a failed flush ends the connection"
    );
    let written = log.bytes.lock().unwrap().clone();
    assert_eq!(
        written.iter().filter(|b| **b == 0).count(),
        1,
        "A written exactly once"
    );
    assert!(log.dropped.load(Ordering::SeqCst), "the writer is released");
    assert!(
        submit(&mut conn, lifecycle(&clock, &driver), "B").is_err(),
        "nothing more is admitted"
    );
    assert_eq!(
        *log.bytes.lock().unwrap(),
        written,
        "nothing more is written"
    );

    // (b) Cancelled while its flush is pending.
    let (mut conn, log, _peer, clock, driver) = scripted(1 << 20, usize::MAX, Flush::AlwaysPending);
    let lc = lifecycle(&clock, &driver);
    submit(&mut conn, lc.clone(), "A").unwrap();
    let p = pump(&mut conn);
    assert!(
        p.errs.is_empty() && !p.ended,
        "a pending flush is not an error"
    );
    let written = log.bytes.lock().unwrap().clone();
    assert_eq!(written.last(), Some(&0), "A fully written, flush pending");
    lc.cancel();
    let errs = pump_until_end(&mut conn);
    assert_eq!(
        errs.iter().map(closed).collect::<Vec<_>>(),
        vec![Some(PipeClosed::ActiveCancelled)],
        "cancelling a sent command ends the connection"
    );
    assert!(log.dropped.load(Ordering::SeqCst), "the writer is released");
    assert!(submit(&mut conn, lifecycle(&clock, &driver), "B").is_err());
    assert_eq!(*log.bytes.lock().unwrap(), written, "nothing replayed");

    // (c) Cancelled with a strict prefix written.
    let (mut conn, log, _peer, clock, driver) = scripted(1 << 20, 10, Flush::AlwaysPending);
    let lc = lifecycle(&clock, &driver);
    submit(&mut conn, lc.clone(), "A").unwrap();
    let p = pump(&mut conn);
    assert!(p.errs.is_empty() && !p.ended);
    assert_eq!(
        log.bytes.lock().unwrap().len(),
        10,
        "a strict prefix written"
    );
    lc.cancel();
    let errs = pump_until_end(&mut conn);
    assert_eq!(
        errs.iter().map(closed).collect::<Vec<_>>(),
        vec![Some(PipeClosed::ActiveCancelled)]
    );
    assert!(log.dropped.load(Ordering::SeqCst));
    assert_eq!(
        log.bytes.lock().unwrap().len(),
        10,
        "no byte after the cancel"
    );
}

/// Ids are allocated with a checked increment: the last id is used once, then admission refuses
/// without writing, and no id wraps to one already used. (The plan places this row in
/// `tests/pipe_handler.rs`; the near-exhaustion seam is crate-private, so it lives here.)
#[tokio::test]
async fn pipe_id_exhaustion_refuses_without_bytes() {
    let mut w = wire(1 << 20);
    w.conn.set_next_call_id(usize::MAX - 1);
    let a = w
        .submit("Runtime.evaluate", json!({"expression": "A"}))
        .unwrap();
    let b = w
        .submit("Runtime.evaluate", json!({"expression": "B"}))
        .unwrap();
    assert_eq!(a, CallId::new(usize::MAX - 1));
    assert_eq!(b, CallId::new(usize::MAX));
    match w.submit("Runtime.evaluate", json!({"expression": "WRAPPED-C"})) {
        Err(CdpError::Pipe(PipeError::IdsExhausted)) => {}
        other => panic!("ids are exhausted, got {other:?}"),
    }

    let mut ids = Vec::new();
    for reply_to in [a, b] {
        pump(&mut w.conn);
        let (out, _) = read_available(&mut w.to_peer);
        for f in out.split(|b| *b == 0).filter(|f| !f.is_empty()) {
            let call: Value = serde_json::from_slice(f).unwrap();
            ids.push(call["id"].clone());
        }
        w.peer_write(&frame(&json!({ "id": reply_to, "result": {} })))
            .await;
        let p = pump(&mut w.conn);
        assert!(p.errs.is_empty(), "{:?}", p.errs);
    }
    pump(&mut w.conn);
    let (rest, _) = read_available(&mut w.to_peer);
    assert!(rest.is_empty(), "nothing after the two admitted commands");
    assert_eq!(
        ids,
        vec![id_json(a), id_json(b)],
        "exactly the two ids, no wrap"
    );
}

/// A writer that accepts `first` bytes on its first write and then runs `trip` (the deadline
/// passes, or the caller cancels) before returning; every later write is accepted whole and
/// every flush succeeds at once. So the connection sees only `Ready` I/O after the trip, and
/// nothing outside its own write loop gets a chance to look at the lifecycle in between.
struct TripWriter {
    log: WriterLog,
    first: usize,
    trip: Option<Box<dyn FnOnce() + Send>>,
}

impl AsyncWrite for TripWriter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let n = match self.trip.take() {
            Some(trip) => {
                let n = buf.len().min(self.first);
                self.log.bytes.lock().unwrap().extend_from_slice(&buf[..n]);
                trip();
                return Poll::Ready(Ok(n));
            }
            None => buf.len(),
        };
        self.log.bytes.lock().unwrap().extend_from_slice(&buf[..n]);
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.log.flushes.fetch_add(1, Ordering::SeqCst);
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl Drop for TripWriter {
    fn drop(&mut self) {
        self.log.dropped.store(true, Ordering::SeqCst);
    }
}

/// The deadline (or a cancel) that arrives between two `Ready` writes of the same frame stops the
/// frame where it is: no further byte of it, and no flush, reaches the browser, and the
/// connection ends with the typed reason. A NUL-delimited pipe cannot resynchronise after half a
/// frame, so the frame is not abandoned with the connection kept: the connection ends. Finishing
/// the frame instead would hand the browser a complete, executable command after its caller's
/// deadline (codex R1 F1 on chromiumoxide#10).
#[tokio::test]
async fn a_deadline_between_ready_writes_stops_the_frame() {
    const BUDGET: Duration = Duration::from_millis(100);
    // (first bytes accepted, cancel instead of expire, the reason the connection must end with)
    let cases = [
        (1, false, PipeClosed::ActiveExpired),
        (1, true, PipeClosed::ActiveCancelled),
        // The whole frame in one write, then the deadline passes before the flush.
        (usize::MAX, false, PipeClosed::ActiveExpired),
    ];
    for (first, cancel, want) in cases {
        let case = format!("first={first} cancel={cancel}");
        let log = WriterLog::default();
        let clock = ManualClock::new();
        let driver: DriverWaker = Arc::new(AtomicWaker::new());
        let lc = CommandLifecycle::new(clock.now() + BUDGET, driver.clone());
        let trip: Box<dyn FnOnce() + Send> = if cancel {
            let lc = lc.clone();
            Box::new(move || lc.cancel())
        } else {
            let clock = clock.clone();
            Box::new(move || clock.advance(BUDGET + Duration::from_millis(1)))
        };
        let writer = TripWriter {
            log: log.clone(),
            first,
            trip: Some(trip),
        };
        let (_peer, conn_r) = duplex(1 << 20);
        let mut conn =
            Conn::pipe(conn_r, writer, settings(&clock, &driver)).expect("pipe connection");
        conn.submit_command_with(
            "Runtime.evaluate".to_string().into(),
            None,
            json!({ "expression": "LATE-MARK" }),
            CallContext::of(lc),
        )
        .unwrap();

        let errs = pump_until_end(&mut conn);
        let written = log.bytes.lock().unwrap().clone();
        let full = first == usize::MAX;
        if full {
            assert_eq!(
                written.last(),
                Some(&0),
                "{case}: the frame was written whole"
            );
            assert_eq!(
                log.flushes.load(Ordering::SeqCst),
                0,
                "{case}: no flush after the deadline"
            );
        } else {
            assert_eq!(
                written.len(),
                first,
                "{case}: no byte after the deadline (the frame's rest and its NUL stay unsent)"
            );
        }
        assert_eq!(
            errs.iter().map(closed).collect::<Vec<_>>(),
            vec![Some(want)],
            "{case}: the connection ends once, with the typed reason"
        );
        assert!(
            log.dropped.load(Ordering::SeqCst),
            "{case}: the writer is released"
        );
    }
}

/// The essential command dropped unsent inside the write loop, not by `check_lifecycles`, also
/// ends the connection before the command behind it is written. That is the second of the two
/// places the transport drops a command unsent (codex R4 on chromiumoxide#13). `poll_write` is
/// called directly, so `check_lifecycles` cannot drop the command first: its deadline passes
/// between admission and the write.
#[test]
fn an_essential_command_dropped_in_the_write_loop_ends_before_the_next_is_written() {
    const BUDGET: Duration = Duration::from_millis(100);
    let log = WriterLog::default();
    let writer = TripWriter {
        log: log.clone(),
        first: usize::MAX,
        trip: None,
    };
    let clock = ManualClock::new();
    let driver: DriverWaker = Arc::new(AtomicWaker::new());
    let (_peer, conn_r) = duplex(1 << 20);
    let mut io = super::PipeIo::new(conn_r, writer, settings(&clock, &driver));
    let ctx = |budget: Duration| {
        CallContext::of(CommandLifecycle::new(clock.now() + budget, driver.clone()))
    };
    let essential = io
        .admit(
            "Target.setDiscoverTargets".to_string().into(),
            None,
            json!({ "discover": true }),
            ctx(BUDGET),
        )
        .unwrap();
    io.essential = Some((essential, PipeClosed::DiscoveryExpired));
    let behind = io
        .admit(
            "Target.createTarget".to_string().into(),
            None,
            json!({ "url": "about:blank" }),
            ctx(Duration::from_millis(LONG)),
        )
        .unwrap();
    clock.advance(BUDGET + Duration::from_millis(1));

    let mut cx = Context::from_waker(noop_waker_ref());
    assert_eq!(
        io.poll_write(&mut cx),
        Err(PipeClosed::DiscoveryExpired),
        "the essential command dropped in the write loop ends the connection with its reason"
    );
    assert_eq!(
        io.retired,
        vec![essential],
        "it was dropped unsent, inside the write loop"
    );
    assert!(
        log.bytes.lock().unwrap().is_empty(),
        "nothing behind it was written"
    );
    assert!(
        io.queue.iter().any(|out| out.id == behind),
        "the command behind it is still queued, unwritten"
    );
}

fn surrogate_answer(id: CallId) -> Vec<u8> {
    let mut bytes =
        format!(r#"{{"id":{},"result":{{"value":"\uD800"}}}}"#, id_json(id)).into_bytes();
    bytes.push(0);
    bytes
}

#[tokio::test]
async fn a_surrogate_console_event_is_skipped_and_the_answer_still_arrives() {
    let mut w = wire(1 << 20);
    let id = w
        .submit("Runtime.evaluate", json!({"expression":"A"}))
        .unwrap();
    pump(&mut w.conn);
    assert_eq!(read_available(&mut w.to_peer).0.last(), Some(&0));
    w.peer_write(
        br#"{"method":"Runtime.consoleAPICalled","params":{"type":"log","args":[{"type":"string","value":"\ud83d"}],"executionContextId":1,"timestamp":1}}"#,
    )
    .await;
    w.peer_write(&[0]).await;
    let p = pump(&mut w.conn);
    assert!(p.errs.is_empty() && !p.ended, "{:?}", p.errs);
    assert!(p.msgs.is_empty(), "the console event was skipped");
    assert_eq!(
        w.conn.admitted_len(),
        1,
        "the event did not answer the command"
    );

    w.peer_write(&frame(&json!({"id":id_json(id),"result":{}})))
        .await;
    let p = pump(&mut w.conn);
    assert!(p.errs.is_empty() && !p.ended, "{:?}", p.errs);
    assert_eq!(
        p.msgs.iter().filter_map(response_id).collect::<Vec<_>>(),
        vec![id]
    );
}

#[tokio::test]
async fn invalid_event_envelopes_with_surrogates_still_end_the_pipe() {
    for text in [
        r#"{"method":"Runtime.consoleAPICalled","params":{"value":"\ud83d"}"#,
        r#"["Runtime.consoleAPICalled", "\ud83d"]"#,
        r#"{"method":"Runtime.consoleAPICalled","params":{"value":"\ud83d"},"id":null}"#,
        r#"{"method":"Runtime.consoleAPICalled","params":{"value":"\ud83d"},"id":"1"}"#,
        r#"{"params":{"value":"\ud83d"}}"#,
        r#"{"method":null,"params":{"value":"\ud83d"}}"#,
        r#"{"method":5,"params":{"value":"\ud83d"}}"#,
        r#"{"method":"Runtime.\ud83d","params":{}}"#,
        r#"{"method":"Runtime.consoleAPICalled","method":"Runtime.consoleAPICalled","params":{"value":"\ud83d"}}"#,
        r#"{"method":"Runtime.consoleAPICalled","params":{},"params":{"value":"\ud83d"}}"#,
        r#"{"method":"Runtime.consoleAPICalled","params":{"value":"\ud83d"},"extra":1,"extra":2}"#,
        r#"{"method":"Runtime.consoleAPICalled","params":{"value":"\ud83d\uZZZZ"}}"#,
        r#"{"method":"Runtime.consoleAPICalled","params":{"value":"\ud83d"}} false"#,
    ] {
        let mut w = wire(1 << 20);
        let mut bytes = text.as_bytes().to_vec();
        bytes.push(0);
        w.peer_write(&bytes).await;
        let errs = pump_until_end(&mut w.conn);
        assert_eq!(
            errs.iter().map(closed).collect::<Vec<_>>(),
            vec![Some(PipeClosed::Malformed)],
            "{text}",
        );
    }
}

#[tokio::test]
async fn a_surrogate_result_fails_one_command_and_allows_the_next() {
    let mut w = wire(1 << 20);
    let a = w
        .submit("Runtime.evaluate", json!({"expression":"A"}))
        .unwrap();
    let b = w
        .submit("Runtime.evaluate", json!({"expression":"B"}))
        .unwrap();
    pump(&mut w.conn);
    assert_eq!(read_available(&mut w.to_peer).0.last(), Some(&0));
    w.peer_write(&surrogate_answer(a)).await;
    let p = pump(&mut w.conn);
    assert!(p.errs.is_empty() && !p.ended);
    let [Message::Response(response)] = p.msgs.as_slice() else {
        panic!("expected an answer")
    };
    assert_eq!(response.id, a);
    assert!(
        response
            .error
            .as_ref()
            .unwrap()
            .message
            .contains("surrogate")
    );
    assert_eq!(read_available(&mut w.to_peer).0.last(), Some(&0));
    w.peer_write(&frame(&json!({"id":id_json(b),"result":{}})))
        .await;
    let p = pump(&mut w.conn);
    assert!(p.errs.is_empty() && !p.ended);
    assert_eq!(
        p.msgs.iter().filter_map(response_id).collect::<Vec<_>>(),
        vec![b]
    );
}

#[tokio::test]
async fn a_surrogate_result_cannot_answer_a_queued_command() {
    let mut w = wire(1 << 20);
    w.submit("Runtime.evaluate", json!({"expression":"A"}))
        .unwrap();
    let b = w
        .submit("Runtime.evaluate", json!({"expression":"B"}))
        .unwrap();
    pump(&mut w.conn);
    w.peer_write(&surrogate_answer(b)).await;
    let errs = pump_until_end(&mut w.conn);
    assert_eq!(
        errs.iter().map(closed).collect::<Vec<_>>(),
        vec![Some(PipeClosed::UnexpectedResponse)]
    );
}

// screen-play-rs#1995: a dialog answer is the only command allowed past a waiting command.
const DIALOG: &str = "Page.handleJavaScriptDialog";

fn sent_ids(bytes: &[u8]) -> Vec<CallId> {
    assert_eq!(bytes.last(), Some(&0), "only complete, delimited frames");
    bytes
        .split(|b| *b == 0)
        .filter(|f| !f.is_empty())
        .map(|f| {
            let call: Value = serde_json::from_slice(f).expect("frames do not interleave");
            serde_json::from_value(call["id"].clone()).unwrap()
        })
        .collect()
}

fn replies(p: Pumped, ids: &[CallId]) {
    assert!(p.errs.is_empty() && !p.ended, "{:?}", p.errs);
    assert_eq!(
        p.msgs.iter().filter_map(response_id).collect::<Vec<_>>(),
        ids
    );
}

fn submit_lifecycle(conn: &mut Conn, method: &str, lc: Arc<CommandLifecycle>) -> CallId {
    conn.submit_command_with(
        method.to_string().into(),
        None,
        json!({}),
        CallContext::of(lc),
    )
    .unwrap()
}

fn io_mut(conn: &mut Conn) -> &mut super::PipeIo {
    match &mut conn.io {
        super::Io::Pipe(io) => io,
        _ => panic!("pipe expected"),
    }
}

#[tokio::test]
async fn dialog_answer_overtakes_and_both_replies_complete() {
    for method in [
        "Runtime.evaluate",
        "Input.dispatchMouseEvent",
        "Page.navigate",
    ] {
        for error in [false, true] {
            let mut w = wire(1 << 20);
            let a = w.submit(method, json!({})).unwrap();
            replies(pump(&mut w.conn), &[]);
            assert_eq!(sent_ids(&read_available(&mut w.to_peer).0), vec![a]);
            let dialog_caller = w.lifecycle(LONG);
            let d = w
                .submit_with(DIALOG, json!({"accept":true}), dialog_caller.clone())
                .unwrap();
            replies(pump(&mut w.conn), &[]);
            assert_eq!(sent_ids(&read_available(&mut w.to_peer).0), vec![d]);
            let answer = if error {
                json!({"id":d,"error":{"code":-32602,"message":"No dialog is showing"}})
            } else {
                json!({"id":d,"result":{}})
            };
            w.peer_write(&frame(&answer)).await;
            let p = pump(&mut w.conn);
            let [Message::Response(response)] = p.msgs.as_slice() else {
                panic!("one dialog answer expected")
            };
            assert_eq!(response.error.is_some(), error);
            replies(p, &[d]);
            assert_eq!(w.conn.admitted_len(), 1);
            // A completed command's caller may leave without affecting the remaining slot.
            dialog_caller.cancel();
            w.peer_write(&frame(&json!({"id":a,"result":{}}))).await;
            replies(pump(&mut w.conn), &[a]);
            assert_eq!(w.conn.admitted_len(), 0);
        }
    }
}

#[tokio::test]
async fn only_dialog_overtakes_and_ordinary_order_stays() {
    let mut w = wire(1 << 20);
    let a = w.submit("Runtime.evaluate", json!({})).unwrap();
    let b = w.submit("Page.navigate", json!({})).unwrap();
    let c = w
        .submit("Page.handleJavaScriptDialogExtra", json!({}))
        .unwrap();
    let d = w.submit(DIALOG, json!({})).unwrap();
    let e = w.submit("Input.dispatchMouseEvent", json!({})).unwrap();
    replies(pump(&mut w.conn), &[]);
    assert_eq!(sent_ids(&read_available(&mut w.to_peer).0), vec![a, d]);
    w.peer_write(&frame(&json!({"id":d,"result":{}}))).await;
    replies(pump(&mut w.conn), &[d]);
    assert!(read_available(&mut w.to_peer).0.is_empty());
    for (id, next) in [(a, Some(b)), (b, Some(c)), (c, Some(e)), (e, None)] {
        w.peer_write(&frame(&json!({"id":id,"result":{}}))).await;
        replies(pump(&mut w.conn), &[id]);
        let out = read_available(&mut w.to_peer).0;
        if let Some(next) = next {
            assert_eq!(sent_ids(&out), vec![next]);
        } else {
            assert!(out.is_empty());
        }
    }
}

#[tokio::test]
async fn dialog_waits_for_original_frame_and_flush() {
    let (mut conn, log, _peer, clock, driver) = scripted(7, 1, Flush::Controlled);
    let lc = || CommandLifecycle::new(clock.now() + Duration::from_millis(LONG), driver.clone());
    let a = submit_lifecycle(&mut conn, "Runtime.evaluate", lc());
    let d = submit_lifecycle(&mut conn, DIALOG, lc());
    replies(pump(&mut conn), &[]);
    assert_eq!(conn.active_written().unwrap().0, 1);
    assert!(conn.pipe_io().dialog_in_flight.is_none());
    log.limit.store(usize::MAX, Ordering::SeqCst);
    replies(pump(&mut conn), &[]);
    assert!(matches!(
        conn.pipe_io().in_flight.as_ref().unwrap().phase,
        super::Phase::Flushing
    ));
    assert!(conn.pipe_io().dialog_in_flight.is_none());
    assert_eq!(sent_ids(&log.bytes.lock().unwrap()), vec![a]);
    log.flush_ready.store(true, Ordering::SeqCst);
    replies(pump(&mut conn), &[]);
    assert_eq!(sent_ids(&log.bytes.lock().unwrap()), vec![a, d]);
}

#[tokio::test]
async fn second_dialog_waits_for_first_in_either_reply_order() {
    for original_first in [false, true] {
        let mut w = wire(1 << 20);
        let a = w.submit("Runtime.evaluate", json!({})).unwrap();
        let d = w.submit(DIALOG, json!({})).unwrap();
        let second = w.submit(DIALOG, json!({})).unwrap();
        replies(pump(&mut w.conn), &[]);
        assert_eq!(sent_ids(&read_available(&mut w.to_peer).0), vec![a, d]);
        let first_reply = if original_first { a } else { d };
        w.peer_write(&frame(&json!({"id":first_reply,"result":{}})))
            .await;
        replies(pump(&mut w.conn), &[first_reply]);
        let out = read_available(&mut w.to_peer).0;
        if original_first {
            assert!(
                out.is_empty(),
                "the second dialog waits even after the original answers"
            );
        } else {
            assert_eq!(sent_ids(&out), vec![second]);
        }
        let other = if original_first { d } else { a };
        w.peer_write(&frame(&json!({"id":other,"result":{}}))).await;
        replies(pump(&mut w.conn), &[other]);
        let out = read_available(&mut w.to_peer).0;
        if original_first {
            assert_eq!(sent_ids(&out), vec![second]);
        } else {
            assert!(out.is_empty());
        }
        w.peer_write(&frame(&json!({"id":second,"result":{}})))
            .await;
        replies(pump(&mut w.conn), &[second]);
        assert_eq!(w.conn.admitted_len(), 0);
    }
}

#[tokio::test]
async fn a_dialog_in_the_ordinary_slot_also_blocks_a_second_dialog() {
    let mut w = wire(1 << 20);
    let first = w.submit(DIALOG, json!({})).unwrap();
    let second = w.submit(DIALOG, json!({})).unwrap();
    replies(pump(&mut w.conn), &[]);
    assert_eq!(sent_ids(&read_available(&mut w.to_peer).0), vec![first]);
    w.peer_write(&frame(&json!({"id":first,"result":{}}))).await;
    replies(pump(&mut w.conn), &[first]);
    assert_eq!(sent_ids(&read_available(&mut w.to_peer).0), vec![second]);
}

#[tokio::test]
async fn original_reply_during_each_dialog_phase_preserves_frames() {
    for phase in ["writing", "flushing", "awaiting"] {
        let (mut conn, log, mut peer, clock, driver) = scripted(7, usize::MAX, Flush::Controlled);
        log.flush_ready.store(true, Ordering::SeqCst);
        let lc =
            || CommandLifecycle::new(clock.now() + Duration::from_millis(LONG), driver.clone());
        let a = submit_lifecycle(&mut conn, "Runtime.evaluate", lc());
        replies(pump(&mut conn), &[]);
        let base = log.bytes.lock().unwrap().len();
        if phase == "writing" {
            log.limit.store(base + 1, Ordering::SeqCst);
        }
        log.flush_ready.store(phase == "awaiting", Ordering::SeqCst);
        let d = submit_lifecycle(&mut conn, DIALOG, lc());
        let b = submit_lifecycle(&mut conn, "Page.navigate", lc());
        replies(pump(&mut conn), &[]);
        let f = conn.pipe_io().dialog_in_flight.as_ref().unwrap();
        assert!(match phase {
            "writing" => matches!(f.phase, super::Phase::Writing(1)),
            "flushing" => matches!(f.phase, super::Phase::Flushing),
            _ => matches!(f.phase, super::Phase::Awaiting),
        });
        if phase != "awaiting" {
            assert_eq!(
                conn.active_written(),
                Some((f.written(), f.out.bytes.len()))
            );
        }
        peer.write_all(&frame(&json!({"id":a,"result":{}})))
            .await
            .unwrap();
        replies(pump(&mut conn), &[a]);
        assert!(conn.pipe_io().in_flight.is_none() || phase == "awaiting");
        if phase != "awaiting" {
            assert_eq!(conn.pipe_io().queue.len(), 1, "ordinary frame stays queued");
        }
        log.limit.store(usize::MAX, Ordering::SeqCst);
        log.flush_ready.store(true, Ordering::SeqCst);
        replies(pump(&mut conn), &[]);
        assert_eq!(sent_ids(&log.bytes.lock().unwrap()), vec![a, d, b]);
        assert!(
            conn.pipe_io().dialog_in_flight.is_some(),
            "ordinary work resumed before its reply"
        );
        for id in [d, b] {
            peer.write_all(&frame(&json!({"id":id,"result":{}})))
                .await
                .unwrap();
            replies(pump(&mut conn), &[id]);
        }
        assert_eq!(conn.admitted_len(), 0);
    }
}

#[tokio::test]
async fn both_callers_cancel_or_expire_in_every_phase() {
    for dialog in [false, true] {
        for phase in ["queued", "zero", "partial", "flushing", "awaiting"] {
            for cancel in [false, true] {
                let (mut conn, log, _peer, clock, driver) =
                    scripted(7, usize::MAX, Flush::Controlled);
                log.flush_ready.store(true, Ordering::SeqCst);
                let short =
                    CommandLifecycle::new(clock.now() + Duration::from_millis(100), driver.clone());
                let long = CommandLifecycle::new(
                    clock.now() + Duration::from_millis(LONG),
                    driver.clone(),
                );
                let a = submit_lifecycle(
                    &mut conn,
                    "Runtime.evaluate",
                    if dialog { long.clone() } else { short.clone() },
                );
                if dialog {
                    replies(pump(&mut conn), &[]);
                }
                let base = log.bytes.lock().unwrap().len();
                if phase == "zero" || phase == "partial" {
                    log.limit
                        .store(base + usize::from(phase == "partial"), Ordering::SeqCst);
                }
                if phase == "flushing" {
                    log.flush_ready.store(false, Ordering::SeqCst);
                }
                let d =
                    submit_lifecycle(&mut conn, DIALOG, if dialog { short.clone() } else { long });
                if phase != "queued" {
                    replies(pump(&mut conn), &[]);
                    let slot = if dialog {
                        &conn.pipe_io().dialog_in_flight
                    } else {
                        &conn.pipe_io().in_flight
                    };
                    let f = slot.as_ref().unwrap();
                    assert!(match phase {
                        "zero" => matches!(f.phase, super::Phase::Writing(0)),
                        "partial" => matches!(f.phase, super::Phase::Writing(1)),
                        "flushing" => matches!(f.phase, super::Phase::Flushing),
                        _ => matches!(f.phase, super::Phase::Awaiting),
                    });
                    assert_eq!(conn.pipe_io().timer.as_ref().unwrap().0, short.deadline());
                }
                let written = log.bytes.lock().unwrap().clone();
                if cancel {
                    short.cancel();
                } else {
                    clock.advance(Duration::from_millis(101));
                    short.cancel(); // An expired caller also cancelling still reports expiry.
                }
                let p = pump(&mut conn);
                if phase == "queued" || phase == "zero" {
                    replies(p, &[]);
                    assert_eq!(conn.take_retired(), vec![if dialog { d } else { a }]);
                    assert!(
                        conn.take_retired().is_empty(),
                        "retirement is reported once"
                    );
                    assert_eq!(conn.admitted_len(), 1);
                } else {
                    let reason = if cancel {
                        PipeClosed::ActiveCancelled
                    } else {
                        PipeClosed::ActiveExpired
                    };
                    assert!(p.ended);
                    assert_eq!(
                        p.errs.iter().map(closed).collect::<Vec<_>>(),
                        vec![Some(reason)]
                    );
                    assert_eq!(
                        *log.bytes.lock().unwrap(),
                        written,
                        "no bytes after cancellation or expiry"
                    );
                    assert!(log.dropped.load(Ordering::SeqCst));
                    assert_eq!(conn.admitted_len(), 0);
                    assert!(conn.take_retired().is_empty());
                }
            }
        }
    }
}

#[tokio::test]
async fn an_essential_unsent_dialog_ends_in_both_lifecycle_checks() {
    for direct in [false, true] {
        let (mut conn, log, mut peer, clock, driver) = scripted(7, usize::MAX, Flush::Controlled);
        log.flush_ready.store(true, Ordering::SeqCst);
        let lc =
            || CommandLifecycle::new(clock.now() + Duration::from_millis(LONG), driver.clone());
        let a = submit_lifecycle(&mut conn, "Runtime.evaluate", lc());
        replies(pump(&mut conn), &[]);
        let base = log.bytes.lock().unwrap().len();
        log.limit.store(base, Ordering::SeqCst);
        let caller = lc();
        let d = submit_lifecycle(&mut conn, DIALOG, caller.clone());
        replies(pump(&mut conn), &[]);
        assert!(matches!(
            conn.pipe_io().dialog_in_flight.as_ref().unwrap().phase,
            super::Phase::Writing(0)
        ));
        conn.end_if_dropped_unsent(d, PipeClosed::DiscoveryExpired);
        peer.write_all(&frame(&json!({"id":a,"result":{}})))
            .await
            .unwrap();
        caller.cancel();
        if direct {
            let mut cx = Context::from_waker(noop_waker_ref());
            assert_eq!(
                io_mut(&mut conn).poll_write(&mut cx),
                Err(PipeClosed::DiscoveryExpired)
            );
        } else {
            let p = pump(&mut conn);
            assert!(
                p.msgs.is_empty() && p.ended,
                "no reply is read after the essential command is lost"
            );
            assert_eq!(
                p.errs.iter().map(closed).collect::<Vec<_>>(),
                vec![Some(PipeClosed::DiscoveryExpired)]
            );
        }
        assert_eq!(conn.take_retired(), vec![d]);
        assert_eq!(log.bytes.lock().unwrap().len(), base);
    }
}

#[tokio::test]
async fn dialog_checks_lifecycle_between_ready_writes_and_flush() {
    for (first, cancel, original) in [1, usize::MAX].into_iter().flat_map(|first| {
        [false, true].into_iter().flat_map(move |cancel| {
            [false, true]
                .into_iter()
                .map(move |original| (first, cancel, original))
        })
    }) {
        let mut w = wire(1 << 20);
        let lc = w.lifecycle(100);
        let primary = if original {
            lc.clone()
        } else {
            w.lifecycle(LONG)
        };
        w.submit_with("Runtime.evaluate", json!({}), primary)
            .unwrap();
        replies(pump(&mut w.conn), &[]);
        let dialog = if original {
            w.lifecycle(LONG)
        } else {
            lc.clone()
        };
        w.submit_with(DIALOG, json!({}), dialog).unwrap();
        let clock = w.clock.clone();
        let log = WriterLog::default();
        io_mut(&mut w.conn).writer = Some(Box::new(TripWriter {
            log: log.clone(),
            first,
            trip: Some(Box::new(move || {
                if cancel {
                    lc.cancel();
                } else {
                    clock.advance(Duration::from_millis(101));
                }
            })),
        }));
        let p = pump(&mut w.conn);
        assert!(p.ended);
        assert_eq!(
            p.errs.iter().map(closed).collect::<Vec<_>>(),
            vec![Some(if cancel {
                PipeClosed::ActiveCancelled
            } else {
                PipeClosed::ActiveExpired
            })]
        );
        let bytes = log.bytes.lock().unwrap();
        if first == 1 {
            assert_eq!(bytes.len(), 1);
        } else {
            assert_eq!(bytes.last(), Some(&0));
        }
        assert_eq!(log.flushes.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn two_slots_still_reject_unknown_queued_and_partial_reply_ids() {
    for kind in ["unknown", "queued", "partial"] {
        let (mut conn, log, mut peer, clock, driver) = scripted(7, usize::MAX, Flush::Controlled);
        log.flush_ready.store(true, Ordering::SeqCst);
        let lc =
            || CommandLifecycle::new(clock.now() + Duration::from_millis(LONG), driver.clone());
        submit_lifecycle(&mut conn, "Runtime.evaluate", lc());
        replies(pump(&mut conn), &[]);
        if kind == "partial" {
            log.limit
                .store(log.bytes.lock().unwrap().len() + 1, Ordering::SeqCst);
        }
        let d = submit_lifecycle(&mut conn, DIALOG, lc());
        let queued = submit_lifecycle(&mut conn, "Page.navigate", lc());
        replies(pump(&mut conn), &[]);
        let id = match kind {
            "partial" => d,
            "queued" => queued,
            _ => CallId::new(999),
        };
        peer.write_all(&frame(&json!({"id":id,"result":{}})))
            .await
            .unwrap();
        let p = pump(&mut conn);
        assert!(p.ended);
        assert_eq!(
            p.errs.iter().map(closed).collect::<Vec<_>>(),
            vec![Some(PipeClosed::UnexpectedResponse)]
        );
    }
}

#[tokio::test]
async fn a_dialog_reply_may_overtake_its_flush() {
    let (mut conn, log, mut peer, clock, driver) = scripted(7, usize::MAX, Flush::Controlled);
    log.flush_ready.store(true, Ordering::SeqCst);
    let lc = || CommandLifecycle::new(clock.now() + Duration::from_millis(LONG), driver.clone());
    let a = submit_lifecycle(&mut conn, "Runtime.evaluate", lc());
    replies(pump(&mut conn), &[]);
    log.flush_ready.store(false, Ordering::SeqCst);
    let d = submit_lifecycle(&mut conn, DIALOG, lc());
    replies(pump(&mut conn), &[]);
    assert!(matches!(
        conn.pipe_io().dialog_in_flight.as_ref().unwrap().phase,
        super::Phase::Flushing
    ));
    peer.write_all(&frame(&json!({"id":d,"result":{}})))
        .await
        .unwrap();
    replies(pump(&mut conn), &[d]);
    assert!(conn.pipe_io().dialog_in_flight.is_none());
    peer.write_all(&frame(&json!({"id":a,"result":{}})))
        .await
        .unwrap();
    replies(pump(&mut conn), &[a]);
}

#[tokio::test]
async fn admission_debug_and_end_include_both_slots() {
    for peer_eof in [false, true] {
        let mut w = wire(1 << 20);
        w.submit("Runtime.evaluate", json!({})).unwrap();
        let d = w.submit(DIALOG, json!({})).unwrap();
        replies(pump(&mut w.conn), &[]);
        assert!(
            format!("{:?}", w.conn.pipe_io()).contains(&format!("dialog_in_flight: {:?}", Some(d)))
        );
        for _ in 2..MAX_ADMITTED {
            w.submit("Page.navigate", json!({})).unwrap();
        }
        assert_eq!(w.conn.admitted_len(), MAX_ADMITTED);
        assert!(matches!(
            w.submit(DIALOG, json!({})),
            Err(CdpError::Pipe(PipeError::QueueFull(MAX_ADMITTED)))
        ));
        assert!(w.conn.take_retired().is_empty());
        if peer_eof {
            w.from_peer = None;
        } else {
            assert_eq!(w.conn.end_pipe(PipeClosed::Eof), PipeClosed::Eof);
        }
        let p = pump(&mut w.conn);
        assert!(p.ended && p.msgs.is_empty());
        assert_eq!(
            p.errs.iter().map(closed).collect::<Vec<_>>(),
            vec![Some(PipeClosed::Eof)]
        );
        let io = w.conn.pipe_io();
        assert!(io.in_flight.is_none() && io.dialog_in_flight.is_none());
        assert!(io.reader.is_none() && io.writer.is_none() && io.timer.is_none());
        assert_eq!(w.conn.admitted_len(), 0);
        assert!(
            w.conn.take_retired().is_empty(),
            "sent commands are not retired unsent"
        );
        assert!(read_available(&mut w.to_peer).1);
        assert!(
            pump(&mut w.conn).errs.is_empty(),
            "the end is reported once"
        );
        assert!(w.submit(DIALOG, json!({})).is_err());
    }
}
