use futures::FutureExt;
use futures::channel::mpsc;
use futures::future::{Fuse, FusedFuture};
use pin_project_lite::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::handler::commandfuture::CommandFuture;
use crate::handler::target::TargetMessage;
use crate::handler::target_message_future::TargetMessageFuture;
use crate::{ArcHttpRequest, Result};
use chromiumoxide_types::Command;

type ArcRequest = ArcHttpRequest;

pin_project! {
    pub struct HttpFuture<T: Command> {
        #[pin]
        command: Fuse<CommandFuture<T>>,
        #[pin]
        navigation: TargetMessageFuture<ArcHttpRequest>,
        // The caller's deadline, carried from the command into the navigation wait (pipe pages
        // only; empty on a WebSocket page, whose behaviour is unchanged).
        deadline: StageTwoDeadline,
    }
}

impl<T: Command> HttpFuture<T> {
    pub fn new(sender: mpsc::Sender<TargetMessage>, mut command: CommandFuture<T>) -> Self {
        let deadline = StageTwoDeadline::of(&mut command);
        Self {
            command: command.fuse(),
            navigation: TargetMessageFuture::<T>::wait_for_navigation(sender),
            deadline,
        }
    }
}

impl<T> Future for HttpFuture<T>
where
    T: Command,
{
    type Output = Result<ArcRequest>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();

        // 1. First complete command request future
        // 2. Switch polls navigation, until the command's deadline (pipe pages)
        if this.command.is_terminated() {
            if this.deadline.expired(cx) {
                return Poll::Ready(Err(crate::error::CdpError::Timeout));
            }
            this.navigation.poll(cx)
        } else {
            match this.command.poll(cx) {
                Poll::Ready(Ok(_command_response)) => {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
                Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
                Poll::Pending => Poll::Pending,
            }
        }
    }
}

/// The deadline of a pipe page's call, kept for the navigation wait that follows its command
/// (#1914 gap 2): the same absolute deadline, on the connection's clock, never a fresh budget.
#[cfg(feature = "pipe-transport")]
struct StageTwoDeadline {
    shared: Option<crate::handler::commandfuture::SharedLifecycle>,
    sleep: Option<crate::cmd::lifecycle::Sleep>,
}

#[cfg(feature = "pipe-transport")]
impl StageTwoDeadline {
    fn of<T: Command>(command: &mut CommandFuture<T>) -> Self {
        Self {
            shared: command.share_lifecycle(),
            sleep: None,
        }
    }

    /// Whether the deadline has passed; arms a wake for it otherwise.
    fn expired(&mut self, cx: &mut Context<'_>) -> bool {
        let Some((clock, lifecycle)) = self.shared.as_ref().and_then(|s| s.get()) else {
            return false;
        };
        let sleep = self
            .sleep
            .get_or_insert_with(|| clock.sleep_until(lifecycle.deadline()));
        let woke = sleep.as_mut().poll(cx).is_ready();
        woke || lifecycle.is_expired(clock.now())
    }
}

/// Without the pipe transport there is no deadline to carry: the WebSocket path is unchanged.
#[cfg(not(feature = "pipe-transport"))]
struct StageTwoDeadline;

#[cfg(not(feature = "pipe-transport"))]
impl StageTwoDeadline {
    fn of<T: Command>(_command: &mut CommandFuture<T>) -> Self {
        Self
    }

    fn expired(&mut self, _cx: &mut Context<'_>) -> bool {
        false
    }
}

#[cfg(all(test, feature = "pipe-transport"))]
mod stage_two_tests_1914 {
    //! screen-play-rs#1914 gap 2: the navigation wait after a pipe page's command carries the
    //! caller's deadline, stamped on the connection's clock at the command's first poll.
    use super::*;
    use crate::cmd::lifecycle::{ManualClock, PipeContext};
    use crate::error::CdpError;
    use chromiumoxide_cdp::cdp::browser_protocol::page::NavigateParams;
    use chromiumoxide_types::{CallId, Response};
    use futures::channel::oneshot;
    use std::sync::Arc;
    use std::time::Duration;

    const BUDGET: Duration = Duration::from_secs(30);

    fn http_future(
        clock: &ManualClock,
    ) -> (
        Pin<Box<HttpFuture<NavigateParams>>>,
        mpsc::Receiver<TargetMessage>,
    ) {
        let ctx = PipeContext {
            clock: Arc::new(clock.clone()),
            budget: BUDGET,
            driver: Arc::new(futures::task::AtomicWaker::new()),
        };
        let (tx, rx) = mpsc::channel(8);
        let cmd = CommandFuture::deferred(
            NavigateParams::new("about:blank"),
            tx.clone(),
            None,
            ctx,
            None,
        );
        (Box::pin(HttpFuture::new(tx, cmd)), rx)
    }

    /// Drive the future through stage 1 (the command is sent and answered) until stage 2 has
    /// parked its navigation waiter with the handler; return that waiter.
    fn into_stage_two(
        fut: &mut Pin<Box<HttpFuture<NavigateParams>>>,
        rx: &mut mpsc::Receiver<TargetMessage>,
    ) -> oneshot::Sender<ArcRequest> {
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        for _ in 0..8 {
            assert!(
                fut.as_mut().poll(&mut cx).is_pending(),
                "settled before stage 2"
            );
            // `try_next`, not `try_recv`, for the reason at `Handler`'s drain (handler/mod.rs):
            // `try_recv` only exists from futures-channel 0.3.32 on.
            #[allow(deprecated)]
            let next = rx.try_next();
            match next {
                Ok(Some(TargetMessage::Command(msg))) => {
                    let _ = msg.sender.send(Ok(Response {
                        id: CallId::new(1),
                        result: Some(serde_json::json!({"frameId": "F"})),
                        error: None,
                    }));
                }
                Ok(Some(TargetMessage::WaitForNavigation(tx))) => return tx,
                _ => {}
            }
        }
        panic!("stage 2 never parked a navigation waiter");
    }

    #[test]
    fn the_navigation_wait_ends_at_the_callers_deadline_on_the_connections_clock() {
        let clock = ManualClock::new();
        let (mut fut, mut rx) = http_future(&clock);
        let _waiter = into_stage_two(&mut fut, &mut rx);
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);

        clock.advance(BUDGET - Duration::from_millis(1));
        assert!(
            fut.as_mut().poll(&mut cx).is_pending(),
            "1 ms before the deadline the navigation is still awaited"
        );
        clock.advance(Duration::from_millis(2));
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(Err(CdpError::Timeout)) => {}
            other => panic!("past the deadline the wait ends with Timeout, got {other:?}"),
        }
    }
}
