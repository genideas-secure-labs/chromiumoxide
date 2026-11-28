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
    }
}

impl<T: Command> HttpFuture<T> {
    pub fn new(sender: mpsc::Sender<TargetMessage>, command: CommandFuture<T>) -> Self {
        Self {
            command: command.fuse(),
            navigation: TargetMessageFuture::<T>::wait_for_navigation(sender),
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
        // 2. Switch polls navigation
        if this.command.is_terminated() {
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
            match rx.try_next() {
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
