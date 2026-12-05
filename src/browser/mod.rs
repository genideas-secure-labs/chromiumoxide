use std::future::Future;
use std::io;

use futures::SinkExt;
use futures::channel::mpsc::{Sender, channel, unbounded};
use futures::channel::oneshot::channel as oneshot_channel;
use futures::select;

use chromiumoxide_cdp::cdp::browser_protocol::browser::{
    BrowserContextId, CloseReturns, GetVersionParams, GetVersionReturns,
};
use chromiumoxide_cdp::cdp::browser_protocol::network::{Cookie, CookieParam};
use chromiumoxide_cdp::cdp::browser_protocol::storage::{
    ClearCookiesParams, GetCookiesParams, SetCookiesParams,
};
use chromiumoxide_cdp::cdp::browser_protocol::target::{
    CreateBrowserContextParams, CreateTargetParams, DisposeBrowserContextParams, TargetId,
    TargetInfo,
};
use chromiumoxide_cdp::cdp::{CdpEventMessage, IntoEventKind};
use chromiumoxide_types::*;

pub use self::config::{BrowserConfig, BrowserConfigBuilder, LAUNCH_TIMEOUT};
use crate::async_process::{Child, ExitStatus};
use crate::cmd::{CommandMessage, to_command_response};
use crate::conn::Connection;
use crate::error::{BrowserStderr, CdpError, Result};
use crate::handler::browser::BrowserContext;
use crate::handler::{Handler, HandlerConfig, HandlerMessage};
use crate::listeners::{EventListenerRequest, EventStream};
use crate::page::Page;
use crate::utils;

mod argument;
mod config;
#[cfg(feature = "pipe-transport")]
mod pipe_launch;

/// A [`Browser`] is created when chromiumoxide connects to a Chromium instance.
#[derive(Debug)]
pub struct Browser {
    /// The `Sender` to send messages to the connection handler that drives the
    /// websocket
    sender: Sender<HandlerMessage>,
    /// How the spawned chromium instance was configured, if any
    config: Option<BrowserConfig>,
    /// The spawned chromium instance
    child: Option<Child>,
    /// The debug web socket url of the chromium instance
    debug_ws_url: String,
    /// The context of the browser
    browser_context: BrowserContext,
    /// Set when this browser is driven over an owned pipe (screen-play-rs#1735).
    #[cfg(feature = "pipe-transport")]
    pipe: Option<crate::cmd::lifecycle::PipeContext>,
}

/// See [`Browser::page_lookup`].
#[derive(Debug, Clone)]
pub struct PageLookup {
    sender: Sender<HandlerMessage>,
}

impl PageLookup {
    /// The page of `target_id` on its current session.
    pub async fn get_page(&self, target_id: TargetId) -> Result<Page> {
        let (tx, rx) = oneshot_channel();
        self.sender
            .clone()
            .send(HandlerMessage::GetPage(target_id, tx))
            .await?;
        rx.await?.ok_or(CdpError::NotFound)
    }
}

/// How a [`Browser`] reaches its browser.
#[cfg(feature = "pipe-transport")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    /// A DevTools WebSocket (`Browser::connect`, `Browser::launch`).
    WebSocket,
    /// An owned byte pipe ([`Browser::connect_pipe`]): no URL, no listener, no network endpoint.
    Pipe,
}

/// How [`Browser::connect_pipe`] builds its handler.
#[cfg(feature = "pipe-transport")]
#[derive(Debug, Clone)]
pub struct PipeConfig {
    /// The handler's configuration. Its `request_timeout` is the budget every command gets,
    /// counted from the first poll of the call that makes it; a step of a target's setup that no
    /// caller bounds gets `setup_timeout` instead (or this budget, if longer), counted from when
    /// it is issued.
    pub handler: HandlerConfig,
    /// The clock deadlines are stamped and checked with.
    pub clock: std::sync::Arc<dyn crate::cmd::lifecycle::LifecycleClock>,
}

#[cfg(feature = "pipe-transport")]
impl Default for PipeConfig {
    fn default() -> Self {
        Self {
            handler: HandlerConfig::default(),
            clock: std::sync::Arc::new(crate::cmd::lifecycle::SystemClock),
        }
    }
}

/// Browser connection information.
#[derive(serde::Deserialize, Debug, Default)]
pub struct BrowserConnection {
    #[serde(rename = "Browser")]
    /// The browser name
    pub browser: String,
    #[serde(rename = "Protocol-Version")]
    /// Browser version
    pub protocol_version: String,
    #[serde(rename = "User-Agent")]
    /// User Agent used by default.
    pub user_agent: String,
    #[serde(rename = "V8-Version")]
    /// The v8 engine version
    pub v8_version: String,
    #[serde(rename = "WebKit-Version")]
    /// Webkit version
    pub webkit_version: String,
    #[serde(rename = "webSocketDebuggerUrl")]
    /// Remote debugging address
    pub web_socket_debugger_url: String,
}

impl Browser {
    /// Connect to an already running chromium instance via the given URL.
    ///
    /// If the URL is a http(s) URL, it will first attempt to retrieve the Websocket URL from the `json/version` endpoint.
    pub async fn connect(url: impl Into<String>) -> Result<(Self, Handler)> {
        Self::connect_with_config(url, HandlerConfig::default()).await
    }

    // Connect to an already running chromium instance with a given `HandlerConfig`.
    ///
    /// If the URL is a http URL, it will first attempt to retrieve the Websocket URL from the `json/version` endpoint.
    pub async fn connect_with_config(
        url: impl Into<String>,
        config: HandlerConfig,
    ) -> Result<(Self, Handler)> {
        let mut debug_ws_url = url.into();

        if debug_ws_url.starts_with("http") {
            match reqwest::Client::new()
                .get(
                    if debug_ws_url.ends_with("/json/version")
                        || debug_ws_url.ends_with("/json/version/")
                    {
                        debug_ws_url.clone()
                    } else {
                        format!(
                            "{}{}json/version",
                            debug_ws_url,
                            if debug_ws_url.ends_with('/') { "" } else { "/" }
                        )
                    },
                )
                .header("content-type", "application/json")
                .send()
                .await
            {
                Ok(req) => {
                    let socketaddr = req.remote_addr().unwrap();
                    let connection: BrowserConnection =
                        serde_json::from_slice(&req.bytes().await.unwrap_or_default())
                            .unwrap_or_default();

                    if !connection.web_socket_debugger_url.is_empty() {
                        // prevent proxy interfaces from returning local ips to connect to the exact machine
                        debug_ws_url = connection
                            .web_socket_debugger_url
                            .replace("127.0.0.1", &socketaddr.ip().to_string());
                    }
                }
                Err(_) => return Err(CdpError::NoResponse),
            }
        }

        let conn = Connection::<CdpEventMessage>::connect(&debug_ws_url).await?;

        let (tx, rx) = channel(1);

        let fut = Handler::new(conn, rx, config);
        let browser_context = fut.default_browser_context().clone();

        let browser = Self {
            sender: tx,
            config: None,
            child: None,
            debug_ws_url,
            browser_context,
            #[cfg(feature = "pipe-transport")]
            pipe: None,
        };
        Ok((browser, fut))
    }

    /// Launch Chrome over an owned pipe and drive it ([`Browser::connect_pipe`]): never with a
    /// DevTools port, and nothing listens on a network endpoint (screen-play-rs#1735).
    ///
    /// Refused with an error that names the flag: `remote-debugging-port`,
    /// `remote-debugging-address`, `remote-debugging-pipe` or `remote-debugging-io-pipes` in
    /// `config`'s arguments. The transport flag is the launcher's alone.
    ///
    /// On unix Chrome gets `--remote-debugging-pipe` and fds 3 and 4. **Windows is not yet
    /// usable:** its spawn returns `Unsupported` until C3 lands.
    #[cfg(feature = "pipe-transport")]
    pub async fn launch_pipe(
        mut config: BrowserConfig,
        pipe: PipeConfig,
    ) -> Result<(Self, Handler)> {
        if let Some(flag) = pipe_launch::refused_flag(&config.args) {
            return Err(CdpError::ChromeMessage(format!(
                "an owned pipe launch refuses `--{flag}`: the launcher adds its own transport and never opens a DevTools port"
            )));
        }
        // Canonicalize as `launch` does, to reduce issues with sandboxing.
        config.executable = utils::canonicalize_except_snap(config.executable).await?;
        let mut piped = pipe_launch::spawn_piped(
            &config.executable,
            config.pipe_argv(),
            config.process_envs.as_ref(),
        )?;
        match Self::connect_pipe(piped.reader, piped.writer, pipe) {
            Ok((mut browser, handler)) => {
                browser.child = Some(piped.child);
                browser.config = Some(config);
                Ok((browser, handler))
            }
            Err(e) => {
                // Same clean-up as `launch`: never leave the process running.
                if let Ok(None) = piped.child.try_wait() {
                    let _ = piped.child.kill().await;
                    let _ = piped.child.wait().await;
                }
                Err(e)
            }
        }
    }

    /// Drive a browser over an owned byte pipe: CDP messages delimited by NUL, as Chrome's
    /// `--remote-debugging-pipe` speaks it. `reader` gives the browser's output, `writer` takes
    /// its input. Nothing is resolved, listened on or launched, and nothing falls back to a
    /// network endpoint.
    #[cfg(feature = "pipe-transport")]
    ///
    /// Every command gets the handler's `request_timeout` as its budget, counted from the first
    /// poll of the call that makes it (a step of a target's setup that no caller bounds gets
    /// `setup_timeout`, or this budget if longer, counted from when it is issued); see
    /// [`crate::conn::pipe`] for what the connection guarantees. The returned [`Handler`] is the
    /// only thing that reads and writes the pipe: poll it until it ends, and drop it to release
    /// both endpoints. If the first command (target discovery) cannot be admitted, this fails and
    /// both endpoints are dropped.
    #[cfg(feature = "pipe-transport")]
    pub fn connect_pipe<R, W>(reader: R, writer: W, config: PipeConfig) -> Result<(Self, Handler)>
    where
        R: tokio::io::AsyncRead + Send + Unpin + 'static,
        W: tokio::io::AsyncWrite + Send + Unpin + 'static,
    {
        use crate::cmd::lifecycle::PipeContext;
        use crate::conn::pipe::PipeSettings;

        let driver = std::sync::Arc::new(futures::task::AtomicWaker::new());
        let budget = config.handler.request_timeout;
        let ctx = PipeContext {
            clock: config.clock.clone(),
            budget,
            driver: driver.clone(),
        };
        let conn = Connection::<CdpEventMessage>::pipe(
            reader,
            writer,
            PipeSettings {
                clock: config.clock,
                default_timeout: budget,
                driver,
            },
        )?;
        let (tx, rx) = channel(1);
        let handler = Handler::new_pipe(conn, rx, config.handler, ctx.clone())?;
        let browser_context = handler.default_browser_context().clone();
        let browser = Self {
            sender: tx,
            config: None,
            child: None,
            // No endpoint exists; the legacy accessor reads empty, never a reconnect URL.
            debug_ws_url: String::new(),
            browser_context,
            pipe: Some(ctx),
        };
        Ok((browser, handler))
    }

    /// Send what `make` builds to the handler with a lifecycle stamped now (the first poll of
    /// the calling API future), and wait for its answer until that lifecycle's deadline. Dropping
    /// the future first cancels the command.
    #[cfg(feature = "pipe-transport")]
    async fn pipe_call<R>(
        &self,
        pipe: &crate::cmd::lifecycle::PipeContext,
        timeout: Option<std::time::Duration>,
        make: impl FnOnce(futures::channel::oneshot::Sender<Result<R>>) -> Result<HandlerMessage>,
    ) -> Result<R> {
        use crate::cmd::lifecycle::{CallContext, CancelGuard};
        use futures::future::{Either, select};

        let lifecycle = pipe.start(timeout);
        let mut guard = CancelGuard::new(lifecycle.clone());
        let sleep = pipe.clock.sleep_until(lifecycle.deadline());
        let (tx, rx) = oneshot_channel();
        let msg =
            HandlerMessage::WithContext(Box::new(make(tx)?), CallContext::of(lifecycle.clone()));
        if !lifecycle.is_live(pipe.clock.now()) {
            return Err(CdpError::Timeout);
        }
        let mut sender = self.sender.clone();
        let call = std::pin::pin!(async move {
            sender.send(msg).await?;
            rx.await?
        });
        match select(call, sleep).await {
            Either::Left((res, _)) => {
                guard.disarm();
                res
            }
            Either::Right(_) => Err(CdpError::Timeout),
        }
    }

    /// Launches a new instance of `chromium` in the background and attaches to
    /// its debug web socket.
    ///
    /// This fails when no chromium executable could be detected.
    ///
    /// This fails if no web socket url could be detected from the child
    /// processes stderr for more than the configured `launch_timeout`
    /// (20 seconds by default).
    pub async fn launch(mut config: BrowserConfig) -> Result<(Self, Handler)> {
        // Canonalize paths to reduce issues with sandboxing
        config.executable = utils::canonicalize_except_snap(config.executable).await?;

        // Launch a new chromium instance
        let mut child = config.launch()?;

        /// Faillible initialization to run once the child process is created.
        ///
        /// All faillible calls must be executed inside this function. This ensures that all
        /// errors are caught and that the child process is properly cleaned-up.
        async fn with_child(
            config: &BrowserConfig,
            child: &mut Child,
        ) -> Result<(String, Connection<CdpEventMessage>)> {
            let dur = config.launch_timeout;
            let timeout_fut = Box::pin(tokio::time::sleep(dur));

            // extract the ws:
            let debug_ws_url = ws_url_from_output(child, timeout_fut).await?;
            let conn = Connection::<CdpEventMessage>::connect(&debug_ws_url).await?;
            Ok((debug_ws_url, conn))
        }

        let (debug_ws_url, conn) = match with_child(&config, &mut child).await {
            Ok(conn) => conn,
            Err(e) => {
                // An initialization error occurred, clean up the process
                if let Ok(Some(_)) = child.try_wait() {
                    // already exited, do nothing, may happen if the browser crashed
                } else {
                    // the process is still alive, kill it and wait for exit (avoid zombie processes)
                    child.kill().await.expect("`Browser::launch` failed but could not clean-up the child process (`kill`)");
                    child.wait().await.expect("`Browser::launch` failed but could not clean-up the child process (`wait`)");
                }
                return Err(e);
            }
        };

        // Only infaillible calls are allowed after this point to avoid clean-up issues with the
        // child process.

        let (tx, rx) = channel(1);

        let handler_config = HandlerConfig {
            ignore_https_errors: config.ignore_https_errors,
            ignore_invalid_messages: config.ignore_invalid_messages,
            viewport: config.viewport.clone(),
            context_ids: Vec::new(),
            request_timeout: config.request_timeout,
            // Read on a pipe connection only; this handler is a WebSocket one.
            setup_timeout: HandlerConfig::default().setup_timeout,
            request_intercept: config.request_intercept,
            cache_enabled: config.cache_enabled,
            stealth_mode: config.hidden,
            session_recovery: true,
        };

        let fut = Handler::new(conn, rx, handler_config);
        let browser_context = fut.default_browser_context().clone();

        let browser = Self {
            sender: tx,
            config: Some(config),
            child: Some(child),
            debug_ws_url,
            browser_context,
            #[cfg(feature = "pipe-transport")]
            pipe: None,
        };

        Ok((browser, fut))
    }

    /// Request to fetch all existing browser targets.
    ///
    /// By default, only targets launched after the browser connection are tracked
    /// when connecting to a existing browser instance with the devtools websocket url
    /// This function fetches existing targets on the browser and adds them as pages internally
    ///
    /// The pages are not guaranteed to be ready as soon as the function returns
    /// You should wait a few millis if you need to use a page
    /// Returns [TargetInfo]
    pub async fn fetch_targets(&mut self) -> Result<Vec<TargetInfo>> {
        #[cfg(feature = "pipe-transport")]
        if let Some(pipe) = &self.pipe {
            return self
                .pipe_call(pipe, None, |tx| Ok(HandlerMessage::FetchTargets(tx)))
                .await;
        }
        let (tx, rx) = oneshot_channel();

        self.sender
            .clone()
            .send(HandlerMessage::FetchTargets(tx))
            .await?;

        rx.await?
    }

    /// Request for the browser to close completely.
    ///
    /// If the browser was spawned by [`Browser::launch`], it is recommended to wait for the
    /// spawned instance exit, to avoid "zombie" processes ([`Browser::wait`],
    /// [`Browser::wait_sync`], [`Browser::try_wait`]).
    /// [`Browser::drop`] waits automatically if needed.
    pub async fn close(&mut self) -> Result<CloseReturns> {
        #[cfg(feature = "pipe-transport")]
        if let Some(pipe) = &self.pipe {
            return self
                .pipe_call(pipe, None, |tx| Ok(HandlerMessage::CloseBrowser(tx)))
                .await;
        }
        let (tx, rx) = oneshot_channel();

        self.sender
            .clone()
            .send(HandlerMessage::CloseBrowser(tx))
            .await?;

        rx.await?
    }

    /// Asynchronously wait for the spawned chromium instance to exit completely.
    ///
    /// The instance is spawned by [`Browser::launch`]. `wait` is usually called after
    /// [`Browser::close`]. You can call this explicitly to collect the process and avoid
    /// "zombie" processes.
    ///
    /// This call has no effect if this [`Browser`] did not spawn any chromium instance (e.g.
    /// connected to an existing browser through [`Browser::connect`])
    pub async fn wait(&mut self) -> io::Result<Option<ExitStatus>> {
        if let Some(child) = self.child.as_mut() {
            Ok(Some(child.wait().await?))
        } else {
            Ok(None)
        }
    }

    /// If the spawned chromium instance has completely exited, wait for it.
    ///
    /// The instance is spawned by [`Browser::launch`]. `try_wait` is usually called after
    /// [`Browser::close`]. You can call this explicitly to collect the process and avoid
    /// "zombie" processes.
    ///
    /// This call has no effect if this [`Browser`] did not spawn any chromium instance (e.g.
    /// connected to an existing browser through [`Browser::connect`])
    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        if let Some(child) = self.child.as_mut() {
            child.try_wait()
        } else {
            Ok(None)
        }
    }

    /// Get the spawned chromium instance
    ///
    /// The instance is spawned by [`Browser::launch`]. The result is a [`async_process::Child`]
    /// value.
    ///A
    /// You may use [`async_process::Child::as_mut_inner`] to retrieve the concrete implementation
    /// for the selected runtime.
    ///
    /// This call has no effect if this [`Browser`] did not spawn any chromium instance (e.g.
    /// connected to an existing browser through [`Browser::connect`])
    pub fn get_mut_child(&mut self) -> Option<&mut Child> {
        self.child.as_mut()
    }

    /// Forcibly kill the spawned chromium instance
    ///
    /// The instance is spawned by [`Browser::launch`]. `kill` will automatically wait for the child
    /// process to exit to avoid "zombie" processes.
    ///
    /// This method is provided to help if the browser does not close by itself. You should prefer
    /// to use [`Browser::close`].
    ///
    /// This call has no effect if this [`Browser`] did not spawn any chromium instance (e.g.
    /// connected to an existing browser through [`Browser::connect`])
    pub async fn kill(&mut self) -> Option<io::Result<()>> {
        match self.child.as_mut() {
            Some(child) => Some(child.kill().await),
            None => None,
        }
    }

    /// If not launched as incognito this creates a new incognito browser
    /// context. After that this browser exists within the incognito session.
    /// New pages created while being in incognito mode will also run in the
    /// incognito context. Incognito contexts won't share cookies/cache with
    /// other browser contexts.
    pub async fn start_incognito_context(&mut self) -> Result<&mut Self> {
        if !self.is_incognito_configured() {
            let browser_context_id = self
                .create_browser_context(CreateBrowserContextParams::default())
                .await?;
            self.browser_context = BrowserContext::from(browser_context_id);
            self.sender
                .clone()
                .send(HandlerMessage::InsertContext(self.browser_context.clone()))
                .await?;
        }

        Ok(self)
    }

    /// If a incognito session was created with
    /// `Browser::start_incognito_context` this disposes this context.
    ///
    /// # Note This will also dispose all pages that were running within the
    /// incognito context.
    pub async fn quit_incognito_context(&mut self) -> Result<&mut Self> {
        if let Some(id) = self.browser_context.take() {
            self.dispose_browser_context(id.clone()).await?;
            self.sender
                .clone()
                .send(HandlerMessage::DisposeContext(BrowserContext::from(id)))
                .await?;
        }
        Ok(self)
    }

    /// Whether incognito mode was configured from the start
    fn is_incognito_configured(&self) -> bool {
        self.config
            .as_ref()
            .map(|c| c.incognito)
            .unwrap_or_default()
    }

    /// Returns the address of the websocket this browser is attached to
    pub fn websocket_address(&self) -> &String {
        &self.debug_ws_url
    }

    /// How this browser is reached.
    #[cfg(feature = "pipe-transport")]
    pub fn transport(&self) -> Transport {
        if self.pipe.is_some() {
            Transport::Pipe
        } else {
            Transport::WebSocket
        }
    }

    /// The WebSocket endpoint this browser is attached to, if it is attached through one. `None`
    /// on a pipe, where [`Browser::websocket_address`] is empty: never a URL to reconnect to.
    #[cfg(feature = "pipe-transport")]
    pub fn websocket_endpoint(&self) -> Option<&str> {
        if self.pipe.is_some() {
            None
        } else {
            Some(&self.debug_ws_url)
        }
    }

    /// Whether the BrowserContext is incognito.
    pub fn is_incognito(&self) -> bool {
        self.is_incognito_configured() || self.browser_context.is_incognito()
    }

    /// The config of the spawned chromium instance if any.
    pub fn config(&self) -> Option<&BrowserConfig> {
        self.config.as_ref()
    }

    /// Create a new browser page
    pub async fn new_page(&self, params: impl Into<CreateTargetParams>) -> Result<Page> {
        let (tx, rx) = oneshot_channel();
        let mut params = params.into();
        if let Some(id) = self.browser_context.id() {
            if params.browser_context_id.is_none() {
                params.browser_context_id = Some(id.clone());
            }
        }
        #[cfg(feature = "pipe-transport")]
        if let Some(pipe) = &self.pipe {
            return self
                .pipe_call(pipe, None, |tx| Ok(HandlerMessage::CreatePage(params, tx)))
                .await;
        }

        self.sender
            .clone()
            .send(HandlerMessage::CreatePage(params, tx))
            .await?;

        rx.await?
    }

    /// Version information about the browser
    pub async fn version(&self) -> Result<GetVersionReturns> {
        Ok(self.execute(GetVersionParams::default()).await?.result)
    }

    /// Returns the user agent of the browser
    pub async fn user_agent(&self) -> Result<String> {
        Ok(self.version().await?.user_agent)
    }

    /// Call a browser method.
    pub async fn execute<T: Command>(&self, cmd: T) -> Result<CommandResponse<T::Response>> {
        #[cfg(feature = "pipe-transport")]
        if let Some(pipe) = &self.pipe {
            return self.pipe_execute(pipe, cmd, None).await;
        }
        let (tx, rx) = oneshot_channel();
        let method = cmd.identifier();
        let msg = CommandMessage::new(cmd, tx)?;

        self.sender
            .clone()
            .send(HandlerMessage::Command(msg))
            .await?;
        let resp = rx.await??;
        to_command_response::<T>(resp, method)
    }

    /// [`Browser::execute`] with a budget of `timeout`, capped by the configured request timeout
    /// and counted from the first poll.
    #[cfg(feature = "pipe-transport")]
    pub async fn execute_with_timeout<T: Command>(
        &self,
        cmd: T,
        timeout: std::time::Duration,
    ) -> Result<CommandResponse<T::Response>> {
        if let Some(pipe) = &self.pipe {
            return self.pipe_execute(pipe, cmd, Some(timeout)).await;
        }
        // A WebSocket browser: the caller-side bound only.
        let call = std::pin::pin!(self.execute(cmd));
        match futures::future::select(call, futures_timer::Delay::new(timeout)).await {
            futures::future::Either::Left((res, _)) => res,
            futures::future::Either::Right(_) => Err(CdpError::Timeout),
        }
    }

    #[cfg(feature = "pipe-transport")]
    async fn pipe_execute<T: Command>(
        &self,
        pipe: &crate::cmd::lifecycle::PipeContext,
        cmd: T,
        timeout: Option<std::time::Duration>,
    ) -> Result<CommandResponse<T::Response>> {
        let method = cmd.identifier();
        let resp = self
            .pipe_call(pipe, timeout, |tx| {
                Ok(HandlerMessage::Command(CommandMessage::new(cmd, tx)?))
            })
            .await?;
        to_command_response::<T>(resp, method)
    }

    /// Return all of the pages of the browser
    pub async fn pages(&self) -> Result<Vec<Page>> {
        let (tx, rx) = oneshot_channel();
        self.sender
            .clone()
            .send(HandlerMessage::GetPages(tx))
            .await?;
        Ok(rx.await?)
    }

    /// Detach this client from a target on purpose: the tab keeps running and
    /// is not re-attached — not by discovery, not after a lost session — until
    /// [`Browser::reattach_target`] (screen-play-rs#1041). Detaching a target
    /// with no session only records the intent.
    pub async fn detach_target(&self, target_id: TargetId) -> Result<()> {
        #[cfg(feature = "pipe-transport")]
        if let Some(pipe) = &self.pipe {
            return self
                .pipe_call(pipe, None, |tx| Ok(HandlerMessage::Detach(target_id, tx)))
                .await;
        }
        let (tx, rx) = oneshot_channel();
        self.sender
            .clone()
            .send(HandlerMessage::Detach(target_id, tx))
            .await?;
        rx.await?
    }

    /// Attach to a target again — after [`Browser::detach_target`], or when
    /// it lost its session and recovery gave up — on a new session, keeping
    /// the target's network settings and listeners, and return its page once
    /// the session is initialized. A target that is attached and initialized
    /// is returned as is (screen-play-rs#1041).
    pub async fn reattach_target(&self, target_id: TargetId) -> Result<Page> {
        #[cfg(feature = "pipe-transport")]
        if let Some(pipe) = &self.pipe {
            return self
                .pipe_call(pipe, None, |tx| Ok(HandlerMessage::Reattach(target_id, tx)))
                .await;
        }
        let (tx, rx) = oneshot_channel();
        self.sender
            .clone()
            .send(HandlerMessage::Reattach(target_id, tx))
            .await?;
        rx.await?
    }

    /// A cloneable handle that looks pages up — for a task that outlives a
    /// borrow of this `Browser`, e.g. one re-fetching a tab's page after
    /// [`crate::handler::target::EventSessionRestored`] (screen-play-rs#1041).
    pub fn page_lookup(&self) -> PageLookup {
        PageLookup {
            sender: self.sender.clone(),
        }
    }

    /// Return page of given target_id
    pub async fn get_page(&self, target_id: TargetId) -> Result<Page> {
        let (tx, rx) = oneshot_channel();
        self.sender
            .clone()
            .send(HandlerMessage::GetPage(target_id, tx))
            .await?;
        rx.await?.ok_or(CdpError::NotFound)
    }

    /// Set listener for browser event
    pub async fn event_listener<T: IntoEventKind>(&self) -> Result<EventStream<T>> {
        let (tx, rx) = unbounded();
        self.sender
            .clone()
            .send(HandlerMessage::AddEventListener(
                EventListenerRequest::new::<T>(tx),
            ))
            .await?;

        Ok(EventStream::new(rx))
    }

    /// Creates a new empty browser context.
    pub async fn create_browser_context(
        &self,
        params: CreateBrowserContextParams,
    ) -> Result<BrowserContextId> {
        let response = self.execute(params).await?;
        Ok(response.result.browser_context_id)
    }

    /// Deletes a browser context.
    pub async fn dispose_browser_context(
        &self,
        browser_context_id: impl Into<BrowserContextId>,
    ) -> Result<()> {
        self.execute(DisposeBrowserContextParams::new(browser_context_id))
            .await?;

        Ok(())
    }

    /// Clears cookies.
    pub async fn clear_cookies(&self) -> Result<()> {
        self.execute(ClearCookiesParams::default()).await?;
        Ok(())
    }

    /// Returns all browser cookies.
    pub async fn get_cookies(&self) -> Result<Vec<Cookie>> {
        Ok(self
            .execute(GetCookiesParams::default())
            .await?
            .result
            .cookies)
    }

    /// Sets given cookies.
    pub async fn set_cookies(&self, mut cookies: Vec<CookieParam>) -> Result<&Self> {
        for cookie in &mut cookies {
            if let Some(url) = cookie.url.as_ref() {
                crate::page::validate_cookie_url(url)?;
            }
        }

        self.execute(SetCookiesParams::new(cookies)).await?;
        Ok(self)
    }
}

impl Drop for Browser {
    fn drop(&mut self) {
        if let Some(child) = self.child.as_mut() {
            if let Ok(Some(_)) = child.try_wait() {
                // Already exited, do nothing. Usually occurs after using the method close or kill.
            } else {
                // We set the `kill_on_drop` property for the child process, so no need to explicitely
                // kill it here. It can't really be done anyway since the method is async.
                //
                // On Unix, the process will be reaped in the background by the runtime automatically
                // so it won't leave any resources locked. It is, however, a better practice for the user to
                // do it himself since the runtime doesn't provide garantees as to when the reap occurs, so we
                // warn him here.
                tracing::warn!(
                    "Browser was not closed manually, it will be killed automatically in the background"
                );
            }
        }
    }
}

/// Resolve devtools WebSocket URL from the provided browser process
///
/// If an error occurs, it returns the browser's stderr output.
///
/// The URL resolution fails if:
/// - [`CdpError::LaunchTimeout`]: `timeout_fut` completes, this corresponds to a timeout
/// - [`CdpError::LaunchExit`]: the browser process exits (or is killed)
/// - [`CdpError::LaunchIo`]: an input/output error occurs when await the process exit or reading
///   the browser's stderr: end of stream, invalid UTF-8, other
async fn ws_url_from_output(
    child_process: &mut Child,
    timeout_fut: impl Future<Output = ()> + Unpin,
) -> Result<String> {
    use futures::{AsyncBufReadExt, FutureExt};
    let mut timeout_fut = timeout_fut.fuse();
    let stderr = child_process.stderr.take().expect("no stderror");
    let mut stderr_bytes = Vec::<u8>::new();
    let mut exit_status_fut = Box::pin(child_process.wait()).fuse();
    let mut buf = futures::io::BufReader::new(stderr);
    loop {
        select! {
            _ = timeout_fut => return Err(CdpError::LaunchTimeout(BrowserStderr::new(stderr_bytes))),
            exit_status = exit_status_fut => {
                return Err(match exit_status {
                    Err(e) => CdpError::LaunchIo(e, BrowserStderr::new(stderr_bytes)),
                    Ok(exit_status) => CdpError::LaunchExit(exit_status, BrowserStderr::new(stderr_bytes)),
                })
            },
            read_res = buf.read_until(b'\n', &mut stderr_bytes).fuse() => {
                match read_res {
                    Err(e) => return Err(CdpError::LaunchIo(e, BrowserStderr::new(stderr_bytes))),
                    Ok(byte_count) => {
                        if byte_count == 0 {
                            let e = io::Error::new(io::ErrorKind::UnexpectedEof, "unexpected end of stream");
                            return Err(CdpError::LaunchIo(e, BrowserStderr::new(stderr_bytes)));
                        }
                        let start_offset = stderr_bytes.len() - byte_count;
                        let new_bytes = &stderr_bytes[start_offset..];
                        match std::str::from_utf8(new_bytes) {
                            Err(_) => {
                                let e = io::Error::new(io::ErrorKind::InvalidData, "stream did not contain valid UTF-8");
                                return Err(CdpError::LaunchIo(e, BrowserStderr::new(stderr_bytes)));
                            }
                            Ok(line) => {
                                if let Some((_, ws)) = line.rsplit_once("listening on ") {
                                    if ws.starts_with("ws") && ws.contains("devtools/browser") {
                                        return Ok(ws.trim().to_string());
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}
