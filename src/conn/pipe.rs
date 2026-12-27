//! A CDP connection over an owned byte pipe (screen-play-rs#1735, increment B1).
//!
//! Chrome's `--remote-debugging-pipe` speaks CDP JSON delimited by one NUL byte per message, over
//! two inherited handles. This backend speaks the same over any owned Tokio reader and writer, so
//! the existing handler, targets and sessions run unchanged on top of it, without a URL, a
//! listener or a network endpoint.
//!
//! What it guarantees, and how:
//!
//! * **Bounded.** A frame is at most [`MAX_FRAME_BYTES`] (without its NUL) in both directions;
//!   an outgoing frame over it is refused before a byte is written, an incoming one is refused
//!   before the buffer holding it grows past the limit. At most [`MAX_ADMITTED`] commands are held
//!   (both commands on the wire plus the queued); the next is refused at admission.
//! * **One command on the wire, except a dialog answer** (screen-play-rs#1995). Once the command
//!   is flushed, one queued `Page.handleJavaScriptDialog` may pass the others in its own slot.
//!   The browser processes it while the renderer waits for the dialog. Frames never interleave.
//!   If the original command answers first, ordinary commands resume once the dialog frame is
//!   flushed, even while its answer is pending. A second dialog answer waits for the first, and
//!   so do the ordinary commands queued behind that second one: the queue keeps its order. The
//!   limit on held commands applies to a dialog answer too, so it is refused when the queue is
//!   full, and the command it would have freed then runs into its own deadline.
//!   Events flow in both directions of that: reading never waits for a write.
//! * **Absolute deadlines, honest cancellation.** Each command carries the lifecycle its caller
//!   stamped ([`crate::cmd::lifecycle`]). A queued command whose caller expired or stopped waiting
//!   is dropped with zero bytes written and reported through [`Connection::take_retired`]; one the
//!   owner marked essential ([`Connection::end_if_dropped_unsent`]) ends the connection instead. Once
//!   any byte of a command was written, its effect cannot be taken back: if its caller expires or
//!   stops waiting before the answer, the connection ends ([`PipeClosed::ActiveExpired`],
//!   [`PipeClosed::ActiveCancelled`]) instead of pretending nothing happened.
//! * **Terminal, never silent.** End of stream, a truncated, empty, malformed or oversized frame,
//!   a read, write or flush error, or an answer to no command ends the connection: both endpoints
//!   are dropped, nothing more is admitted or written, and the stream yields that reason once and
//!   then `None` for ever. Nothing is retried or replayed.
//! * **A CDP error answer is an answer** (screen-play-rs#2154). It answers its command on the
//!   wire, so it goes to that command's caller as `CdpError::Chrome` and the connection goes on,
//!   as on the WebSocket transport. Chrome answers this way on ordinary pages: `DOM.describeNode`
//!   on the node 0 that `DOM.querySelector` returns for an absent selector ("Could not find node
//!   with given id"), and a call that races a navigation ("Cannot find context with specified
//!   id"). Ending the connection there killed the browser at the first missing element.
//! * **An event this crate's types cannot read** (screen-play-rs#1735 C2, coord
//!   11580/11583). Chrome renames event fields between releases (Chrome 157 sends
//!   `clientSecurityState.localNetworkAccessRequestPolicy` where the generated type requires
//!   `privateNetworkRequestPolicy`, on an ordinary favicon fetch), so closing on such a frame
//!   ended every owned session on ordinary pages. A frame that is a valid JSON object with a
//!   string `method` and **no `id` key** but fails the typed parse is skipped and logged (method
//!   name, size and parse position only), and reading goes on, as the WebSocket transport does.
//!   Event data containing an unpaired UTF-16 surrogate is skipped this way too. A skipped event
//!   never touches the command on the wire: it does not answer it, clear it, or move its deadline.
//! * **Unpaired UTF-16 in a result** (screen-play-rs#2364). A well-formed response
//!   envelope with this decoding failure becomes an error answer. The same ID and
//!   write-completion checks apply as for an answer sent by Chrome.
//! * **Other parse failures end the connection.** This includes invalid JSON, a non-object,
//!   duplicate top-level keys, a missing, non-string or unreadable `method`, and any unreadable
//!   frame with an `id` key, `"id": null` included (it may be the answer to the command on the wire,
//!   and dropping it would leave that command unanswered).
//!
//! Diagnostics name methods, ids and sizes only, never payloads.

use std::collections::{HashSet, VecDeque};
use std::fmt;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use chromiumoxide_cdp::cdp::browser_protocol::target::SessionId;
use chromiumoxide_types::{CallId, EventMessage, Message, MethodCall, MethodId};
use serde::de::{self, IgnoredAny, MapAccess, Visitor};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::cmd::lifecycle::{CallContext, CommandLifecycle, DriverWaker, LifecycleClock, Sleep};
use crate::conn::{Connection, Io};
use crate::error::{PipeClosed, PipeError, Result};

/// The largest frame, excluding its NUL delimiter, a pipe connection sends or accepts.
pub const MAX_FRAME_BYTES: usize = 1 << 20;

/// The most commands a pipe connection holds at once, including both slots and the queue.
pub const MAX_ADMITTED: usize = 128;

/// How much is read from the pipe at once.
const READ_CHUNK: usize = 64 * 1024;

/// The most unreadable events one poll skips before it yields (and wakes itself), so a reader
/// that is always ready with them cannot keep the task from the handler's sweeps and every other
/// task on its thread (review R4 F1). The same number as the handler's per-pass read budget.
const MAX_SKIPPED_PER_POLL: usize = 64;

const DIALOG_ANSWER: &str = "Page.handleJavaScriptDialog";

/// What a pipe connection is built with.
#[derive(Debug, Clone)]
pub(crate) struct PipeSettings {
    pub(crate) clock: Arc<dyn LifecycleClock>,
    /// The budget of a command submitted without a lifecycle of its own.
    pub(crate) default_timeout: Duration,
    pub(crate) driver: DriverWaker,
}

/// A command and its frame.
struct Outgoing {
    id: CallId,
    method: MethodId,
    /// The JSON and its NUL.
    bytes: Vec<u8>,
    lifecycle: Arc<CommandLifecycle>,
}

enum Phase {
    /// `written` of its bytes are written.
    Writing(usize),
    /// Written; the flush has not completed.
    Flushing,
    /// Written and flushed; its answer has not arrived.
    Awaiting,
}

struct InFlight {
    out: Outgoing,
    phase: Phase,
}

impl InFlight {
    fn written(&self) -> usize {
        match self.phase {
            Phase::Writing(n) => n,
            Phase::Flushing | Phase::Awaiting => self.out.bytes.len(),
        }
    }

    /// Whether the command on the wire may go on, at `now`.
    fn verdict(&self, now: Instant) -> Verdict {
        let lifecycle = &self.out.lifecycle;
        if lifecycle.is_live(now) {
            Verdict::Live
        } else if self.written() == 0 {
            Verdict::Unsent
        } else if lifecycle.is_expired(now) {
            // Checked first: a caller whose deadline passed also cancels on its way out, and the
            // reason is still the deadline.
            Verdict::End(PipeClosed::ActiveExpired)
        } else {
            Verdict::End(PipeClosed::ActiveCancelled)
        }
    }
}

/// What becomes of the command on the wire.
enum Verdict {
    Live,
    /// Its caller is gone or late and no byte of it was written: drop it, nothing else changes.
    Unsent,
    /// Its caller is gone or late after some of its bytes were written. A NUL-delimited pipe
    /// cannot resynchronise after part of a frame, and its effect is unknown: the connection
    /// ends.
    End(PipeClosed),
}

enum State {
    Open,
    /// Ended; the reason has not been reported yet.
    Ending(PipeClosed),
    /// Ended and reported: `None` from now on.
    Done(PipeClosed),
}

pub(crate) struct PipeIo {
    reader: Option<Box<dyn AsyncRead + Send + Unpin>>,
    writer: Option<Box<dyn AsyncWrite + Send + Unpin>>,
    settings: PipeSettings,
    queue: VecDeque<Outgoing>,
    in_flight: Option<InFlight>,
    dialog_in_flight: Option<InFlight>,
    /// Incoming bytes not yet delivered: complete frames, then at most one partial frame.
    rbuf: Vec<u8>,
    scratch: Box<[u8]>,
    /// Commands dropped with zero bytes written, for the owner to settle.
    retired: Vec<CallId>,
    /// A command the connection cannot go on without, and the reason it ends with the moment that
    /// command is dropped unsent ([`Connection::end_if_dropped_unsent`]).
    essential: Option<(CallId, PipeClosed)>,
    /// The next id to allocate; `None` once every id was used.
    next_id: Option<usize>,
    timer: Option<(Instant, Sleep)>,
    state: State,
}

impl fmt::Debug for PipeIo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PipeIo")
            .field("queued", &self.queue.len())
            .field("in_flight", &self.in_flight.as_ref().map(|f| f.out.id))
            .field(
                "dialog_in_flight",
                &self.dialog_in_flight.as_ref().map(|f| f.out.id),
            )
            .field("buffered", &self.rbuf.len())
            .field("open", &matches!(self.state, State::Open))
            .finish()
    }
}

impl PipeIo {
    fn new<R, W>(reader: R, writer: W, settings: PipeSettings) -> Self
    where
        R: AsyncRead + Send + Unpin + 'static,
        W: AsyncWrite + Send + Unpin + 'static,
    {
        Self {
            reader: Some(Box::new(reader)),
            writer: Some(Box::new(writer)),
            settings,
            queue: VecDeque::new(),
            in_flight: None,
            dialog_in_flight: None,
            rbuf: Vec::new(),
            scratch: vec![0u8; READ_CHUNK].into_boxed_slice(),
            retired: Vec::new(),
            essential: None,
            next_id: Some(0),
            timer: None,
            state: State::Open,
        }
    }

    fn admitted(&self) -> usize {
        self.queue.len()
            + usize::from(self.in_flight.is_some())
            + usize::from(self.dialog_in_flight.is_some())
    }

    fn closed_reason(&self) -> Option<PipeClosed> {
        match self.state {
            State::Open => None,
            State::Ending(reason) | State::Done(reason) => Some(reason),
        }
    }

    pub(crate) fn admit(
        &mut self,
        method: MethodId,
        session_id: Option<SessionId>,
        params: serde_json::Value,
        ctx: CallContext,
    ) -> Result<CallId> {
        if let Some(reason) = self.closed_reason() {
            return Err(PipeError::Closed(reason).into());
        }
        if self.admitted() >= MAX_ADMITTED {
            return Err(PipeError::QueueFull(self.admitted()).into());
        }
        let lifecycle = ctx.lifecycle.unwrap_or_else(|| {
            CommandLifecycle::new(
                self.settings.clock.now() + self.settings.default_timeout,
                self.settings.driver.clone(),
            )
        });
        self.check_admissible(&lifecycle)?;
        let id = self.next_id.ok_or(PipeError::IdsExhausted)?;
        let call = MethodCall {
            id: CallId::new(id),
            method: method.clone(),
            session_id: session_id.map(Into::into),
            params,
        };
        let mut bytes = serde_json::to_vec(&call)?;
        if bytes.len() > MAX_FRAME_BYTES {
            return Err(PipeError::FrameTooLarge {
                len: bytes.len(),
                max: MAX_FRAME_BYTES,
            }
            .into());
        }
        // Serializing is not preemptible: check again rather than queue what is already late.
        self.check_admissible(&lifecycle)?;
        bytes.push(0);
        self.next_id = id.checked_add(1);
        self.queue.push_back(Outgoing {
            id: call.id,
            method,
            bytes,
            lifecycle,
        });
        self.settings.driver.wake();
        Ok(call.id)
    }

    fn check_admissible(&self, lifecycle: &CommandLifecycle) -> Result<(), PipeError> {
        if lifecycle.is_cancelled() {
            return Err(PipeError::CancelledBeforeSend);
        }
        if lifecycle.is_expired(self.settings.clock.now()) {
            return Err(PipeError::ExpiredBeforeSend);
        }
        Ok(())
    }

    /// End the connection: drop both endpoints and every command.
    fn end(&mut self, reason: PipeClosed) {
        if !matches!(self.state, State::Open) {
            return;
        }
        for f in self.in_flight.iter().chain(self.dialog_in_flight.iter()) {
            tracing::debug!(
                target: "chromiumoxide::conn::pipe",
                method = %f.out.method,
                id = %f.out.id,
                written = f.written(),
                %reason,
                "pipe connection ends with a command on the wire"
            );
        }
        if self.in_flight.is_none() && self.dialog_in_flight.is_none() {
            tracing::debug!(target: "chromiumoxide::conn::pipe", %reason, "pipe connection ends");
        }
        self.reader = None;
        self.writer = None;
        self.queue.clear();
        self.in_flight = None;
        self.dialog_in_flight = None;
        self.rbuf = Vec::new();
        self.timer = None;
        self.state = State::Ending(reason);
    }

    /// Drop queued commands whose caller is gone or late (zero bytes written), and end the
    /// connection if either command on the wire is.
    fn check_lifecycles(&mut self) -> Result<(), PipeClosed> {
        let now = self.settings.clock.now();
        let retired = &mut self.retired;
        self.queue.retain(|out| {
            let live = out.lifecycle.is_live(now);
            if !live {
                retired.push(out.id);
            }
            live
        });
        for slot in
            std::iter::once(&mut self.in_flight).chain(std::iter::once(&mut self.dialog_in_flight))
        {
            match slot.as_ref().map(|f| f.verdict(now)) {
                None | Some(Verdict::Live) => {}
                Some(Verdict::Unsent) => {
                    let f = slot.take().expect("unsent command");
                    self.retired.push(f.out.id);
                }
                Some(Verdict::End(reason)) => return Err(reason),
            }
        }
        Self::essential_dropped(self.essential, &self.retired)
    }

    /// `Err` with its reason once the essential command is among those dropped unsent, checked
    /// wherever a command is dropped: the connection then ends before any later command is
    /// written or any frame read, so nothing that depends on that command reaches the owner
    /// (codex R3 F1 on chromiumoxide#13). It takes the two fields it reads, not `&self`:
    /// `poll_write` holds its writer, a mutable borrow of another field, across the call (codex
    /// R4 F1 on chromiumoxide#13: a `&self` method there does not compile).
    fn essential_dropped(
        essential: Option<(CallId, PipeClosed)>,
        retired: &[CallId],
    ) -> Result<(), PipeClosed> {
        match essential {
            Some((id, reason)) if retired.contains(&id) => Err(reason),
            _ => Ok(()),
        }
    }

    /// Write and flush one frame at a time, allowing only a dialog answer past a waiting command.
    fn poll_write(&mut self, cx: &mut Context<'_>) -> Result<(), PipeClosed> {
        let Some(writer) = self.writer.as_mut() else {
            return Ok(());
        };
        loop {
            if self
                .in_flight
                .as_ref()
                .filter(|f| matches!(f.phase, Phase::Awaiting))
                .filter(|f| f.out.method != DIALOG_ANSWER)
                .filter(|_| self.dialog_in_flight.is_none())
                .is_some()
            {
                if let Some(pos) = self
                    .queue
                    .iter()
                    .position(|out| out.method == DIALOG_ANSWER)
                {
                    self.dialog_in_flight = self.queue.remove(pos).map(|out| InFlight {
                        out,
                        phase: Phase::Writing(0),
                    });
                }
            }
            let dialog_pending = self.dialog_in_flight.is_some();
            // Finish a dialog frame before starting an ordinary one, even if the original
            // command answered while this frame was still being written or flushed.
            let (slot, other) = if self
                .dialog_in_flight
                .as_ref()
                .filter(|f| !matches!(f.phase, Phase::Awaiting))
                .is_some()
            {
                (&mut self.dialog_in_flight, &self.in_flight)
            } else {
                (&mut self.in_flight, &self.dialog_in_flight)
            };
            if let Some(Verdict::End(reason)) =
                other.as_ref().map(|f| f.verdict(self.settings.clock.now()))
            {
                return Err(reason);
            }
            if slot.is_none() {
                if dialog_pending
                    && self
                        .queue
                        .front()
                        .is_some_and(|out| out.method == DIALOG_ANSWER)
                {
                    return Ok(());
                }
                let Some(out) = self.queue.pop_front() else {
                    return Ok(());
                };
                tracing::trace!(method = %out.method, id = %out.id, "Sending");
                *slot = Some(InFlight {
                    out,
                    phase: Phase::Writing(0),
                });
            }
            let f = slot.as_mut().expect("set above");
            // Before every write and flush, not once per pass: a writer can be ready again and
            // again while the deadline passes (or the caller leaves) between two of its calls,
            // and the rest of the frame, with its NUL, would then hand the browser a complete
            // command after its caller's deadline (codex R1 F1 on chromiumoxide#10).
            match f.verdict(self.settings.clock.now()) {
                Verdict::Live => {}
                Verdict::Unsent => {
                    let id = f.out.id;
                    *slot = None;
                    self.retired.push(id);
                    Self::essential_dropped(self.essential, &self.retired)?;
                    continue;
                }
                Verdict::End(reason) => return Err(reason),
            }
            match f.phase {
                Phase::Writing(written) => {
                    match Pin::new(&mut **writer).poll_write(cx, &f.out.bytes[written..]) {
                        Poll::Ready(Ok(0)) => {
                            return Err(PipeClosed::Write(io::ErrorKind::WriteZero));
                        }
                        Poll::Ready(Ok(n)) => {
                            let written = written + n;
                            f.phase = if written == f.out.bytes.len() {
                                Phase::Flushing
                            } else {
                                Phase::Writing(written)
                            };
                        }
                        Poll::Ready(Err(e)) => return Err(PipeClosed::Write(e.kind())),
                        Poll::Pending => return Ok(()),
                    }
                }
                Phase::Flushing => match Pin::new(&mut **writer).poll_flush(cx) {
                    Poll::Ready(Ok(())) => f.phase = Phase::Awaiting,
                    Poll::Ready(Err(e)) => return Err(PipeClosed::Flush(e.kind())),
                    Poll::Pending => return Ok(()),
                },
                Phase::Awaiting => return Ok(()),
            }
        }
    }

    /// The next complete frame, reading more when none is buffered.
    fn poll_frame(&mut self, cx: &mut Context<'_>) -> Poll<Result<Vec<u8>, PipeClosed>> {
        loop {
            if let Some(pos) = self.rbuf.iter().position(|b| *b == 0) {
                let mut frame: Vec<u8> = self.rbuf.drain(..=pos).collect();
                frame.pop();
                if frame.is_empty() {
                    return Poll::Ready(Err(PipeClosed::Malformed));
                }
                return Poll::Ready(Ok(frame));
            }
            let Some(reader) = self.reader.as_mut() else {
                return Poll::Pending;
            };
            let mut buf = ReadBuf::new(&mut self.scratch);
            match Pin::new(&mut **reader).poll_read(cx, &mut buf) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(PipeClosed::Read(e.kind()))),
                Poll::Ready(Ok(())) => {
                    let data = buf.filled();
                    if data.is_empty() {
                        return Poll::Ready(Err(if self.rbuf.is_empty() {
                            PipeClosed::Eof
                        } else {
                            PipeClosed::Truncated
                        }));
                    }
                    // The buffer holds no complete frame here, only (part of) the current one.
                    // Refuse before appending if that frame would exceed the limit. Later frames in
                    // this chunk are each shorter than the chunk, which is shorter than the limit.
                    let first = data.iter().position(|b| *b == 0).unwrap_or(data.len());
                    if self.rbuf.len() + first > MAX_FRAME_BYTES {
                        return Poll::Ready(Err(PipeClosed::Oversized));
                    }
                    self.rbuf.extend_from_slice(data);
                }
            }
        }
    }

    /// Wake the driver at the earliest deadline of any held command.
    fn poll_timer(&mut self, cx: &mut Context<'_>) -> bool {
        let earliest = self
            .queue
            .iter()
            .map(|o| o.lifecycle.deadline())
            .chain(self.in_flight.iter().map(|f| f.out.lifecycle.deadline()))
            .chain(
                self.dialog_in_flight
                    .iter()
                    .map(|f| f.out.lifecycle.deadline()),
            )
            .min();
        let Some(deadline) = earliest else {
            self.timer = None;
            return false;
        };
        if self.timer.as_ref().is_none_or(|(at, _)| *at != deadline) {
            self.timer = Some((deadline, self.settings.clock.sleep_until(deadline)));
        }
        let (_, sleep) = self.timer.as_mut().expect("set above");
        if sleep.as_mut().poll(cx).is_ready() {
            self.timer = None;
            return true;
        }
        false
    }

    pub(crate) fn poll_next<T: EventMessage>(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Message<T>>>> {
        match self.state {
            State::Done(_) => return Poll::Ready(None),
            State::Ending(reason) => {
                self.state = State::Done(reason);
                return Poll::Ready(Some(Err(PipeError::Closed(reason).into())));
            }
            State::Open => {}
        }
        self.settings.driver.register(cx.waker());
        let mut skipped = 0;
        loop {
            if let Err(reason) = self.check_lifecycles() {
                self.end(reason);
                return self.poll_next(cx);
            }
            if let Err(reason) = self.poll_write(cx) {
                self.end(reason);
                return self.poll_next(cx);
            }
            match self.poll_frame(cx) {
                Poll::Ready(Ok(frame)) => match self.deliver::<T>(&frame) {
                    Ok(Some(msg)) => return Poll::Ready(Some(Ok(msg))),
                    // An event these types cannot read was skipped (module docs); read on, up to
                    // a bound per poll.
                    Ok(None) => {
                        skipped += 1;
                        if skipped >= MAX_SKIPPED_PER_POLL {
                            cx.waker().wake_by_ref();
                            return Poll::Pending;
                        }
                        continue;
                    }
                    Err(reason) => {
                        self.end(reason);
                        return self.poll_next(cx);
                    }
                },
                Poll::Ready(Err(reason)) => {
                    self.end(reason);
                    return self.poll_next(cx);
                }
                Poll::Pending => {}
            }
            if self.poll_timer(cx) {
                continue;
            }
            return Poll::Pending;
        }
    }

    /// Parse a frame and account for an answer. `Ok(None)`: an event these types cannot read,
    /// skipped (module docs).
    fn deliver<T: EventMessage>(&mut self, frame: &[u8]) -> Result<Option<Message<T>>, PipeClosed> {
        let msg = match serde_json::from_slice::<Message<T>>(frame).or_else(|err| {
            super::surrogate::failure(frame)
                .map(Message::Response)
                .ok_or(err)
        }) {
            Ok(msg) => msg,
            Err(err) => {
                // Never the frame, and not serde's message either: it can quote what it rejected.
                // The method name is a protocol identifier, never page content.
                let Some(method) = unreadable_event_method(frame) else {
                    tracing::debug!(
                        target: "chromiumoxide::conn::pipe",
                        category = ?err.classify(),
                        line = err.line(),
                        column = err.column(),
                        len = frame.len(),
                        "Failed to parse pipe frame"
                    );
                    return Err(PipeClosed::Malformed);
                };
                tracing::debug!(
                    target: "chromiumoxide::conn::pipe",
                    method = %method,
                    category = ?err.classify(),
                    line = err.line(),
                    column = err.column(),
                    len = frame.len(),
                    "Skipped an event these protocol types cannot read"
                );
                return Ok(None);
            }
        };
        match &msg {
            Message::Response(resp) => {
                // The answer to either command on the wire, once all its bytes are out (an answer
                // can overtake the flush that confirms them).
                let slot = std::iter::once(&mut self.in_flight)
                    .chain(std::iter::once(&mut self.dialog_in_flight))
                    .find(|slot| {
                        slot.as_ref()
                            .filter(|f| f.out.id == resp.id)
                            .filter(|f| f.written() == f.out.bytes.len())
                            .is_some()
                    });
                let Some(slot) = slot else {
                    tracing::debug!(id = %resp.id, "pipe answer to no command on the wire");
                    return Err(PipeClosed::UnexpectedResponse);
                };
                *slot = None;
                // An error answer goes to its caller like any other answer (module docs).
                tracing::trace!(id = %resp.id, error = resp.error.is_some(), "Received response");
            }
            Message::Event(event) => {
                tracing::trace!(method = %event.identifier(), "Received event");
            }
        }
        Ok(Some(msg))
    }
}

/// The method of a frame that failed the typed parse, when that frame is an event candidate: a
/// valid JSON object with a string `method` and no `id` key at all (`"id": null` counts as an id).
/// `None` for anything else, which ends the connection. The data is checked for valid syntax only,
/// so an event is skipped too when it holds half of a surrogate pair, is nested deeper than
/// `serde_json` reads into values, or has a number out of range.
fn unreadable_event_method(frame: &[u8]) -> Option<String> {
    struct EventMethod;

    impl<'de> Visitor<'de> for EventMethod {
        type Value = String;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an event object with a string method and no id")
        }

        fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<String, M::Error> {
            let mut keys = HashSet::new();
            let mut method = None;
            while let Some(key) = map.next_key::<String>()? {
                if key == "id" || !keys.insert(key.clone()) {
                    return Err(de::Error::custom("id or duplicate event key"));
                }
                if key == "method" {
                    method = Some(map.next_value::<String>()?);
                } else {
                    // Validate syntax without converting page text into Rust strings.
                    map.next_value::<IgnoredAny>()?;
                }
            }
            method.ok_or_else(|| de::Error::missing_field("method"))
        }
    }

    let text = std::str::from_utf8(frame).ok()?;
    let mut json = serde_json::Deserializer::from_str(text);
    let method = de::Deserializer::deserialize_map(&mut json, EventMethod).ok()?;
    json.end().ok()?;
    Some(method)
}

impl<T: EventMessage + Unpin> Connection<T> {
    /// A connection that owns `reader` and `writer`.
    pub(crate) fn pipe<R, W>(reader: R, writer: W, settings: PipeSettings) -> Result<Self>
    where
        R: AsyncRead + Send + Unpin + 'static,
        W: AsyncWrite + Send + Unpin + 'static,
    {
        Ok(Self::from_io(Io::Pipe(Box::new(PipeIo::new(
            reader, writer, settings,
        )))))
    }
}

impl<T: EventMessage> Connection<T> {
    /// Admit a command with the lifecycle its caller stamped. On a WebSocket connection the
    /// lifecycle is ignored and this is [`Connection::submit_command`].
    pub(crate) fn submit_command_with(
        &mut self,
        method: MethodId,
        session_id: Option<SessionId>,
        params: serde_json::Value,
        ctx: CallContext,
    ) -> Result<CallId> {
        match &mut self.io {
            Io::Pipe(pipe) => pipe.admit(method, session_id, params, ctx),
            Io::Ws(_) => Ok(self.submit_command(method, session_id, params)?),
        }
    }

    /// End a pipe connection now, for a reason of the handler's own (the browser was closed):
    /// drop both endpoints and every command. An end that already happened wins over `reason`.
    /// Returns the reason the connection ended with. On a WebSocket connection this does nothing.
    pub(crate) fn end_pipe(&mut self, reason: PipeClosed) -> PipeClosed {
        match &mut self.io {
            Io::Pipe(pipe) => {
                if let Some(ended) = pipe.closed_reason() {
                    return ended;
                }
                pipe.end(reason);
                reason
            }
            Io::Ws(_) => reason,
        }
    }

    /// End the connection with `reason` the moment the command `id` is dropped unsent (zero bytes
    /// written), before any later command is written or any frame read. For a command nothing
    /// else works without: target discovery (codex R3 F1 on chromiumoxide#13). On a WebSocket
    /// connection this does nothing.
    pub(crate) fn end_if_dropped_unsent(&mut self, id: CallId, reason: PipeClosed) {
        if let Io::Pipe(pipe) = &mut self.io {
            pipe.essential = Some((id, reason));
        }
    }

    /// Commands dropped with zero bytes written since the last call.
    pub(crate) fn take_retired(&mut self) -> Vec<CallId> {
        match &mut self.io {
            Io::Pipe(pipe) => std::mem::take(&mut pipe.retired),
            Io::Ws(_) => Vec::new(),
        }
    }

    /// Whether this is a pipe connection.
    pub(crate) fn is_pipe(&self) -> bool {
        matches!(self.io, Io::Pipe(_))
    }

    #[cfg(test)]
    fn pipe_io(&self) -> &PipeIo {
        match &self.io {
            Io::Pipe(pipe) => pipe,
            Io::Ws(_) => panic!("not a pipe connection"),
        }
    }

    /// Test seam: the next command id to allocate.
    #[cfg(test)]
    pub(crate) fn set_next_call_id(&mut self, id: usize) {
        if let Io::Pipe(pipe) = &mut self.io {
            pipe.next_id = Some(id);
        }
    }

    /// How many commands are admitted (awaiting an answer or queued).
    #[cfg(test)]
    pub(crate) fn admitted_len(&self) -> usize {
        self.pipe_io().admitted()
    }

    /// How many incoming bytes are buffered.
    #[cfg(test)]
    pub(crate) fn buffered_input_len(&self) -> usize {
        self.pipe_io().rbuf.len()
    }

    /// Bytes of the command being written that have been written, and its length.
    #[cfg(test)]
    pub(crate) fn active_written(&self) -> Option<(usize, usize)> {
        self.pipe_io()
            .dialog_in_flight
            .as_ref()
            .filter(|f| !matches!(f.phase, Phase::Awaiting))
            .or(self.pipe_io().in_flight.as_ref())
            .or(self.pipe_io().dialog_in_flight.as_ref())
            .map(|f| (f.written(), f.out.bytes.len()))
    }
}

#[cfg(test)]
mod tests;
