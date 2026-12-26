mod surrogate;

use std::collections::VecDeque;
use std::marker::PhantomData;
use std::pin::Pin;
use std::task::ready;

use async_tungstenite::tungstenite::Message as WsMessage;
use async_tungstenite::{WebSocketStream, tungstenite::protocol::WebSocketConfig};
use futures::stream::Stream;
use futures::task::{Context, Poll};
use futures::{SinkExt, StreamExt};

use async_tungstenite::tokio::ConnectStream;
use chromiumoxide_cdp::cdp::browser_protocol::target::SessionId;
use chromiumoxide_types::{CallId, EventMessage, Message, MethodCall, MethodId};

use crate::error::CdpError;
use crate::error::Result;

#[cfg(feature = "pipe-transport")]
pub mod pipe;

/// What a [`Connection`] exchanges its messages over.
#[derive(Debug)]
enum Io {
    /// The DevTools WebSocket of the chromium instance.
    Ws(Box<WebSocketStream<ConnectStream>>),
    /// An owned byte pipe (screen-play-rs#1735).
    #[cfg(feature = "pipe-transport")]
    Pipe(Box<pipe::PipeIo>),
}

/// Exchanges the messages with the websocket
#[must_use = "streams do nothing unless polled"]
#[derive(Debug)]
pub struct Connection<T: EventMessage> {
    /// Queue of commands to send.
    pending_commands: VecDeque<MethodCall>,
    /// The websocket of the chromium instance, or the pipe
    io: Io,
    /// The identifier for a specific command
    next_id: usize,
    needs_flush: bool,
    /// The message that is currently being proceessed
    pending_flush: Option<MethodCall>,
    _marker: PhantomData<T>,
}

impl<T: EventMessage + Unpin> Connection<T> {
    pub async fn connect(debug_ws_url: impl AsRef<str>) -> Result<Self> {
        let config = WebSocketConfig::default()
            .max_message_size(None)
            .max_frame_size(None);

        let (ws, _) = async_tungstenite::tokio::connect_async_with_config(
            debug_ws_url.as_ref(),
            Some(config),
        )
        .await?;

        Ok(Self::from_io(Io::Ws(Box::new(ws))))
    }

    fn from_io(io: Io) -> Self {
        Self {
            pending_commands: Default::default(),
            io,
            next_id: 0,
            needs_flush: false,
            pending_flush: None,
            _marker: Default::default(),
        }
    }
}

impl<T: EventMessage> Connection<T> {
    fn next_call_id(&mut self) -> CallId {
        let id = CallId::new(self.next_id);
        self.next_id = self.next_id.wrapping_add(1);
        id
    }

    /// Queue in the command to send over the socket and return the id for this
    /// command
    pub fn submit_command(
        &mut self,
        method: MethodId,
        session_id: Option<SessionId>,
        params: serde_json::Value,
    ) -> serde_json::Result<CallId> {
        #[cfg(feature = "pipe-transport")]
        if let Io::Pipe(pipe) = &mut self.io {
            // Only the handler submits, and on a pipe it uses `submit_command_with`, whose
            // refusals are typed. This keeps the signature for the WebSocket path.
            return pipe
                .admit(method, session_id, params, Default::default())
                .map_err(|e| serde_json::Error::io(std::io::Error::other(e.to_string())));
        }
        let id = self.next_call_id();
        let call = MethodCall {
            id,
            method,
            session_id: session_id.map(Into::into),
            params,
        };
        self.pending_commands.push_back(call);
        Ok(id)
    }

    /// flush any processed message and start sending the next over the conn
    /// sink
    fn start_send_next(&mut self, cx: &mut Context<'_>) -> Result<()> {
        #[allow(irrefutable_let_patterns)]
        let Io::Ws(ws) = &mut self.io else {
            return Ok(());
        };
        if self.needs_flush {
            if let Poll::Ready(Ok(())) = ws.poll_flush_unpin(cx) {
                self.needs_flush = false;
            }
        }
        if self.pending_flush.is_none() && !self.needs_flush {
            if let Some(cmd) = self.pending_commands.pop_front() {
                // Method name and call id only: the params can carry page content and secrets.
                tracing::trace!(method = %cmd.method, id = %cmd.id, "Sending");
                let msg = serde_json::to_string(&cmd)?;
                ws.start_send_unpin(msg.into())?;
                self.pending_flush = Some(cmd);
            }
        }
        Ok(())
    }
}

impl<T: EventMessage> Connection<T> {
    /// The WebSocket; only the WebSocket paths call this.
    fn ws(&mut self) -> &mut WebSocketStream<ConnectStream> {
        match &mut self.io {
            Io::Ws(ws) => ws,
            #[cfg(feature = "pipe-transport")]
            Io::Pipe(_) => unreachable!("the pipe returns before any WebSocket path"),
        }
    }
}

impl<T: EventMessage + Unpin> Stream for Connection<T> {
    type Item = Result<Message<T>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let pin = self.get_mut();

        #[cfg(feature = "pipe-transport")]
        if let Io::Pipe(pipe) = &mut pin.io {
            return pipe.poll_next(cx);
        }

        loop {
            // queue in the next message if not currently flushing
            if let Err(err) = pin.start_send_next(cx) {
                return Poll::Ready(Some(Err(err)));
            }

            // send the message
            if let Some(call) = pin.pending_flush.take() {
                if pin.ws().poll_ready_unpin(cx).is_ready() {
                    pin.needs_flush = true;
                    // try another flush
                    continue;
                } else {
                    pin.pending_flush = Some(call);
                }
            }

            break;
        }

        // read from the ws
        match ready!(pin.ws().poll_next_unpin(cx)) {
            Some(Ok(WsMessage::Text(text))) => {
                let ready = match serde_json::from_str::<Message<T>>(&text).or_else(|err| {
                    surrogate::failure(text.as_bytes())
                        .map(Message::Response)
                        .ok_or(err)
                }) {
                    Ok(msg) => {
                        // Call id or event method only: results and event params can carry page
                        // content and secrets.
                        match &msg {
                            Message::Response(resp) => tracing::trace!(
                                id = %resp.id,
                                error = resp.error.is_some(),
                                "Received response"
                            ),
                            Message::Event(event) => {
                                tracing::trace!(method = %event.identifier(), "Received event")
                            }
                        }
                        Ok(msg)
                    }
                    Err(err) => {
                        // Never the raw text, and not serde's message either: it can quote the value
                        // it rejected. Its category and position are enough to diagnose.
                        tracing::debug!(
                            target: "chromiumoxide::conn::raw_ws::parse_errors",
                            category = ?err.classify(),
                            line = err.line(),
                            column = err.column(),
                            len = text.len(),
                            "Failed to parse raw WS message"
                        );
                        Err(CdpError::InvalidMessage(text.as_str().to_string(), err))
                    }
                };
                Poll::Ready(Some(ready))
            }
            Some(Ok(WsMessage::Close(_))) => Poll::Ready(None),
            // ignore ping and pong
            Some(Ok(WsMessage::Ping(_))) | Some(Ok(WsMessage::Pong(_))) => {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            Some(Ok(msg)) => Poll::Ready(Some(Err(CdpError::UnexpectedWsMessage(msg)))),
            Some(Err(err)) => Poll::Ready(Some(Err(CdpError::Ws(err)))),
            None => {
                // ws connection closed
                Poll::Ready(None)
            }
        }
    }
}
