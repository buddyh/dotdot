use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};
use url::Url;

use crate::backends::{BackendError, BackendEvent, BoxFuture, VoiceBackend};
use crate::cdp::{CdpBrowser, ChromeLaunchOptions, find_chrome_binary};
use crate::config::{ChatGptDotSelectors, PipeWireConfig};
use crate::pipewire::PipeWireBus;
use crate::protocol::{SessionState, compute_pcm16_rms};

#[derive(Debug, Clone)]
pub struct SelectorProbeReport {
    pub url: String,
    pub authenticated: bool,
    pub matched_call_button: Option<String>,
    pub matched_active_call: Option<String>,
}

/// Site-specific behavior and configuration for a CDP + PipeWire browser voice-call backend.
#[derive(Clone)]
pub struct BrowserCallSpec {
    pub backend_name: &'static str,
    pub display_name: &'static str,
    pub auth_expired_message: &'static str,
    pub url: String,
    pub profile_dir: PathBuf,
    pub headless: bool,
    pub executable_path: String,
    pub speaking_rms_threshold: f64,
    pub speaking_hold_ms: u64,
    pub selectors: ChatGptDotSelectors,
    pub pipewire: PipeWireConfig,
    pub is_auth_redirect: fn(&str) -> bool,
    pub is_on_target_url: fn(&str, &str) -> bool,
}

struct Inner {
    browser: Option<CdpBrowser>,
    events: Option<mpsc::Sender<BackendEvent>>,
    downlink_task: Option<JoinHandle<()>>,
    monitor_task: Option<JoinHandle<()>>,
    call_active: bool,
    muted: bool,
}

pub struct BrowserCallBackend {
    spec: BrowserCallSpec,
    inner: Arc<Mutex<Inner>>,
    /// Dedicated lock for PipeWire setup/teardown and uplink writes so slow `pacat` I/O
    /// never blocks CDP hang-up, mute sync, or watchdogs.
    pipewire: Arc<Mutex<PipeWireBus>>,
    call_active_flag: Arc<std::sync::atomic::AtomicBool>,
    muted_flag: Arc<std::sync::atomic::AtomicBool>,
}

impl BrowserCallBackend {
    pub fn new(spec: BrowserCallSpec) -> Self {
        let pipewire = PipeWireBus::new(spec.pipewire.clone());
        Self {
            spec,
            inner: Arc::new(Mutex::new(Inner {
                browser: None,
                events: None,
                downlink_task: None,
                monitor_task: None,
                call_active: false,
                muted: false,
            })),
            pipewire: Arc::new(Mutex::new(pipewire)),
            call_active_flag: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            muted_flag: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    pub(super) async fn submit_prompt(&self, text: &str) -> Result<(), BackendError> {
        let sels = &self.spec.selectors;
        let mut inner = self.inner.lock().await;
        let browser = inner
            .browser
            .as_mut()
            .ok_or_else(|| BackendError::Runtime("browser is not running".into()))?;
        let runtime = |e: crate::cdp::CdpError| BackendError::Runtime(e.to_string());
        browser
            .wait_and_click_first(&sels.chat_input, Duration::from_secs(5))
            .await
            .map_err(runtime)?
            .ok_or_else(|| BackendError::Runtime("Could not locate ChatGPT chat input".into()))?;
        // Select any leftover draft (say, from a failed earlier attempt) so the insert
        // replaces it instead of appending to it.
        if !browser
            .select_all_in(&sels.chat_input)
            .await
            .map_err(runtime)?
        {
            return Err(BackendError::Runtime(
                "ChatGPT chat input disappeared before typing".into(),
            ));
        }
        browser.insert_text(text).await.map_err(runtime)?;
        // Only send when the composer holds exactly this prompt.
        let deadline = Instant::now() + Duration::from_secs(1);
        loop {
            let composer = browser
                .visible_text(&sels.chat_input)
                .await
                .map_err(runtime)?;
            if composer
                .as_deref()
                .is_some_and(|actual| composer_matches_prompt(actual, text))
            {
                break;
            }
            if Instant::now() >= deadline {
                return Err(BackendError::Runtime(
                    "ChatGPT composer text does not match the prompt; not sending".into(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        browser
            .wait_and_click_first(&sels.chat_send, Duration::from_secs(5))
            .await
            .map_err(runtime)?
            .ok_or_else(|| BackendError::Runtime("Could not locate ChatGPT send button".into()))?;
        info!(
            chars = text.len(),
            "Submitted proactive prompt to ChatGPT Dot"
        );
        Ok(())
    }

    async fn ensure_browser_ready(
        spec: &BrowserCallSpec,
        inner: &mut Inner,
        browser_audio_env: std::collections::HashMap<String, String>,
    ) -> Result<(), BackendError> {
        let needs_launch = match inner.browser.as_mut() {
            Some(b) => !b.is_alive(),
            None => true,
        };
        if needs_launch {
            inner.browser.take();
            let binary = find_chrome_binary(&spec.executable_path)
                .map_err(|e| BackendError::Unavailable(e.to_string()))?;
            let origin = Url::parse(&spec.url)
                .ok()
                .map(|u| u.origin().ascii_serialization());
            let opts = ChromeLaunchOptions {
                executable_path: binary,
                profile_dir: spec.profile_dir.clone(),
                headless: spec.headless,
                extra_env: browser_audio_env,
                grant_mic_origin: origin,
                start_url: Some(spec.url.clone()),
            };
            let browser = CdpBrowser::launch(opts)
                .await
                .map_err(|e| BackendError::Runtime(e.to_string()))?;
            inner.browser = Some(browser);
        }

        let browser = inner.browser.as_mut().expect("browser initialized");
        let cur = browser
            .current_url()
            .await
            .map_err(|e| BackendError::Runtime(e.to_string()))?;
        if (spec.is_auth_redirect)(&cur) {
            return Err(BackendError::Auth(spec.auth_expired_message.to_string()));
        }
        if !(spec.is_on_target_url)(&cur, &spec.url) {
            browser
                .navigate(&spec.url)
                .await
                .map_err(|e| BackendError::Runtime(e.to_string()))?;
        }
        Ok(())
    }

    async fn wait_for_ready_or_auth(
        browser: &mut CdpBrowser,
        spec: &BrowserCallSpec,
        timeout: Duration,
    ) -> Result<(), BackendError> {
        let sels = &spec.selectors;
        let deadline = Instant::now() + timeout;
        loop {
            let cur = browser
                .current_url()
                .await
                .map_err(|e| BackendError::Runtime(e.to_string()))?;
            if (spec.is_auth_redirect)(&cur) {
                return Err(BackendError::Auth(spec.auth_expired_message.to_string()));
            }
            if browser
                .find_visible_selector(&sels.call_button)
                .await
                .map_err(|e| BackendError::Runtime(e.to_string()))?
                .is_some()
                || browser
                    .find_visible_selector(&sels.active_call)
                    .await
                    .map_err(|e| BackendError::Runtime(e.to_string()))?
                    .is_some()
            {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(BackendError::Runtime(format!(
                    "timed out waiting for {} call controls on {cur}",
                    spec.display_name
                )));
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
}

/// Whether the composer's text is the prompt, ignoring how the editor laid out whitespace
/// (a contenteditable composer can turn newlines into paragraph breaks).
fn composer_matches_prompt(composer: &str, prompt: &str) -> bool {
    composer.split_whitespace().eq(prompt.split_whitespace())
}

/// Consecutive polls with the active-call controls gone before the call is treated as
/// ended, even when the start-call button never shows up (login, error or blank page).
const MISSING_ACTIVE_POLLS_TO_END: u8 = 3;
/// Consecutive polls showing the idle page (no active controls, start button visible).
const IDLE_POLLS_TO_END: u8 = 2;

/// One poll of the call page by the remote hang-up monitor.
#[derive(Debug, Clone, Copy)]
enum CallPoll {
    /// Chrome exited or was never attached.
    BrowserGone,
    Page {
        /// The page landed on the site's login flow.
        auth_redirect: bool,
        /// Whether active-call controls are visible; `None` when the CDP query failed.
        active: Option<bool>,
        /// Whether the start-call button is visible.
        idle: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HangupReason {
    BrowserGone,
    AuthRedirect,
    Idle,
    ControlsMissing,
}

/// Decides when a call ended on the far side, from successive [`CallPoll`]s.
#[derive(Debug, Default)]
struct HangupDetector {
    missing: u8,
    idle: u8,
}

impl HangupDetector {
    fn observe(&mut self, poll: CallPoll) -> Option<HangupReason> {
        let (auth_redirect, active, idle) = match poll {
            CallPoll::BrowserGone => return Some(HangupReason::BrowserGone),
            CallPoll::Page {
                auth_redirect,
                active,
                idle,
            } => (auth_redirect, active, idle),
        };
        if auth_redirect {
            return Some(HangupReason::AuthRedirect);
        }
        match active {
            // A failed CDP query says nothing either way; wait for the next poll.
            None => None,
            Some(true) => {
                self.missing = 0;
                self.idle = 0;
                None
            }
            Some(false) => {
                self.missing = self.missing.saturating_add(1);
                self.idle = if idle { self.idle.saturating_add(1) } else { 0 };
                if self.idle >= IDLE_POLLS_TO_END {
                    Some(HangupReason::Idle)
                } else if self.missing >= MISSING_ACTIVE_POLLS_TO_END {
                    Some(HangupReason::ControlsMissing)
                } else {
                    None
                }
            }
        }
    }
}

impl VoiceBackend for BrowserCallBackend {
    fn name(&self) -> &'static str {
        self.spec.backend_name
    }

    fn start(&self, events: mpsc::Sender<BackendEvent>) -> BoxFuture<'_, Result<(), BackendError>> {
        Box::pin(async move {
            let audio_env = {
                let mut pw = self.pipewire.lock().await;
                pw.setup()
                    .await
                    .map_err(|e| BackendError::Unavailable(e.to_string()))?;
                pw.browser_audio_env()
            };
            let mut inner = self.inner.lock().await;
            inner.events = Some(events);
            match Self::ensure_browser_ready(&self.spec, &mut inner, audio_env).await {
                Ok(()) => Ok(()),
                Err(BackendError::Auth(msg)) => {
                    warn!(
                        backend = self.spec.backend_name,
                        %msg,
                        "Browser voice session requires login; bridge will stay up and report auth_required on trigger"
                    );
                    if let Some(browser) = inner.browser.take() {
                        browser.close().await;
                    }
                    Ok(())
                }
                Err(err) => Err(err),
            }
        })
    }

    fn start_call(&self) -> BoxFuture<'_, Result<(), BackendError>> {
        Box::pin(async move {
            let audio_env = {
                let pw = self.pipewire.lock().await;
                pw.browser_audio_env()
            };
            let mut inner = self.inner.lock().await;
            if inner.call_active {
                return Ok(());
            }

            Self::ensure_browser_ready(&self.spec, &mut inner, audio_env).await?;
            let sels = self.spec.selectors.clone();
            {
                let browser = inner.browser.as_mut().expect("browser ready");
                Self::wait_for_ready_or_auth(browser, &self.spec, Duration::from_secs(20)).await?;

                let already_active = browser
                    .find_visible_selector(&sels.active_call)
                    .await
                    .map_err(|e| BackendError::Runtime(e.to_string()))?
                    .is_some();
                if !already_active {
                    let matched = browser
                        .wait_and_click_first(&sels.call_button, Duration::from_secs(10))
                        .await
                        .map_err(|e| BackendError::Runtime(e.to_string()))?;
                    match matched {
                        Some(sel) => info!(
                            backend = self.spec.backend_name,
                            selector = %sel,
                            "Clicked {} Start call",
                            self.spec.display_name
                        ),
                        None => {
                            return Err(BackendError::Runtime(format!(
                                "Could not locate visible {} Start call button",
                                self.spec.display_name
                            )));
                        }
                    }
                    let deadline = Instant::now() + Duration::from_secs(15);
                    loop {
                        if let Some((sel, _, _)) = browser
                            .find_visible_selector(&sels.active_call)
                            .await
                            .map_err(|e| BackendError::Runtime(e.to_string()))?
                        {
                            info!(
                                backend = self.spec.backend_name,
                                selector = %sel,
                                "{} call is live",
                                self.spec.display_name
                            );
                            break;
                        }
                        if Instant::now() >= deadline {
                            let _ = browser
                                .wait_and_click_first(&sels.hangup_button, Duration::from_secs(2))
                                .await;
                            return Err(BackendError::Runtime(format!(
                                "Timed out waiting for active {} call",
                                self.spec.display_name
                            )));
                        }
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                }
            }

            let mut downlink_rx = {
                let mut pw = self.pipewire.lock().await;
                pw.start_streams()
                    .await
                    .map_err(|e| BackendError::Runtime(e.to_string()))?
            };

            let events_tx = inner.events.clone();
            let rms_thresh = self.spec.speaking_rms_threshold;
            let hold = Duration::from_millis(self.spec.speaking_hold_ms);

            if let Some(prev) = inner.downlink_task.take() {
                prev.abort();
            }
            inner.downlink_task = Some(tokio::spawn(async move {
                let mut speaking = false;
                let mut last_loud: Option<Instant> = None;
                while let Some(pcm) = downlink_rx.recv().await {
                    let rms = compute_pcm16_rms(&pcm);
                    let now = Instant::now();
                    if rms >= rms_thresh {
                        last_loud = Some(now);
                        if !speaking {
                            speaking = true;
                            if let Some(tx) = &events_tx {
                                let _ = tx
                                    .send(BackendEvent::State {
                                        state: SessionState::Speaking,
                                        reason: None,
                                    })
                                    .await;
                            }
                        }
                    } else if speaking
                        && last_loud
                            .map(|t| now.duration_since(t) >= hold)
                            .unwrap_or(true)
                    {
                        speaking = false;
                        if let Some(tx) = &events_tx {
                            let _ = tx
                                .send(BackendEvent::State {
                                    state: SessionState::Listening,
                                    reason: None,
                                })
                                .await;
                        }
                    }

                    if let Some(tx) = &events_tx
                        && tx.send(BackendEvent::DownlinkPcm(pcm)).await.is_err()
                    {
                        break;
                    }
                }
            }));

            inner.call_active = true;
            self.call_active_flag
                .store(true, std::sync::atomic::Ordering::Release);
            if let Some(tx) = &inner.events {
                let _ = tx
                    .send(BackendEvent::State {
                        state: SessionState::Listening,
                        reason: None,
                    })
                    .await;
            }

            // Watch active_call DOM selectors so remote hang-ups (e.g. "you can hang up")
            // immediately stop streams and turn off the Echo Dot LED ring.
            if let Some(prev) = inner.monitor_task.take() {
                prev.abort();
            }
            let monitor_inner = Arc::clone(&self.inner);
            let monitor_pw = Arc::clone(&self.pipewire);
            let monitor_flag = Arc::clone(&self.call_active_flag);
            let active_sels = self.spec.selectors.active_call.clone();
            let idle_sels = self.spec.selectors.call_button.clone();
            let is_auth_redirect = self.spec.is_auth_redirect;
            let backend_name = self.spec.backend_name;
            let display_name = self.spec.display_name;
            inner.monitor_task = Some(tokio::spawn(async move {
                // Brief grace period while the call UI settles.
                tokio::time::sleep(Duration::from_secs(3)).await;
                let mut ticker = tokio::time::interval(Duration::from_secs(1));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                let mut detector = HangupDetector::default();
                loop {
                    ticker.tick().await;
                    if !monitor_flag.load(std::sync::atomic::Ordering::Acquire) {
                        break;
                    }
                    let mut inner = monitor_inner.lock().await;
                    if !inner.call_active {
                        break;
                    }
                    let poll = if let Some(browser) = inner.browser.as_mut()
                        && browser.is_alive()
                    {
                        let auth_redirect = matches!(
                            browser.current_url().await,
                            Ok(url) if is_auth_redirect(&url)
                        );
                        let active = browser
                            .find_visible_selector(&active_sels)
                            .await
                            .map(|hit| hit.is_some())
                            .ok();
                        let idle =
                            matches!(browser.find_visible_selector(&idle_sels).await, Ok(Some(_)));
                        CallPoll::Page {
                            auth_redirect,
                            active,
                            idle,
                        }
                    } else {
                        CallPoll::BrowserGone
                    };
                    let Some(why) = detector.observe(poll) else {
                        continue;
                    };
                    info!(
                        backend = backend_name,
                        reason = ?why,
                        "{display_name} call ended remotely; transitioning to idle"
                    );
                    monitor_flag.store(false, std::sync::atomic::Ordering::Release);
                    inner.call_active = false;
                    if let Some(h) = inner.downlink_task.take() {
                        h.abort();
                        let _ = h.await;
                    }
                    let events_tx = inner.events.clone();
                    {
                        let mut pw = monitor_pw.lock().await;
                        pw.stop_streams().await;
                    }
                    if let Some(tx) = &events_tx {
                        let _ = tx
                            .send(BackendEvent::State {
                                state: SessionState::Idle,
                                reason: Some("remote_hangup".to_string()),
                            })
                            .await;
                    }
                    break;
                }
            }));
            Ok(())
        })
    }

    fn stop_call(&self, reason: String) -> BoxFuture<'_, Result<(), BackendError>> {
        Box::pin(async move {
            self.call_active_flag
                .store(false, std::sync::atomic::Ordering::Release);
            let mut inner = self.inner.lock().await;
            if !inner.call_active {
                return Ok(());
            }
            if let Some(handle) = inner.monitor_task.take() {
                handle.abort();
            }
            if let Some(handle) = inner.downlink_task.take() {
                handle.abort();
                let _ = handle.await;
            }

            if let Some(browser) = inner.browser.as_mut()
                && browser.is_alive()
            {
                let hangup = &self.spec.selectors.hangup_button;
                match browser
                    .wait_and_click_first(hangup, Duration::from_secs(4))
                    .await
                {
                    Ok(Some(sel)) => {
                        info!(
                            backend = self.spec.backend_name,
                            selector = %sel,
                            %reason,
                            "Clicked {} Hang up",
                            self.spec.display_name
                        );
                    }
                    Ok(None) => {
                        debug!(
                            backend = self.spec.backend_name,
                            %reason,
                            "Hang up button not visible during stop_call"
                        );
                    }
                    Err(err) => {
                        warn!(backend = self.spec.backend_name, %err, "Error clicking Hang up button");
                    }
                }
            }

            inner.call_active = false;
            let events_tx = inner.events.clone();
            drop(inner);

            {
                let mut pw = self.pipewire.lock().await;
                pw.stop_streams().await;
            }

            if let Some(tx) = &events_tx {
                let _ = tx
                    .send(BackendEvent::State {
                        state: SessionState::Idle,
                        reason: Some(reason),
                    })
                    .await;
            }
            Ok(())
        })
    }

    fn send_uplink_pcm(&self, pcm: Vec<u8>) -> BoxFuture<'_, Result<(), BackendError>> {
        Box::pin(async move {
            if !self
                .call_active_flag
                .load(std::sync::atomic::Ordering::Acquire)
                || self.muted_flag.load(std::sync::atomic::Ordering::Acquire)
            {
                return Ok(());
            }
            let mut pw = self.pipewire.lock().await;
            pw.write_uplink(&pcm)
                .await
                .map_err(|e| BackendError::Runtime(e.to_string()))
        })
    }

    fn set_muted(&self, muted: bool) -> BoxFuture<'_, Result<(), BackendError>> {
        Box::pin(async move {
            self.muted_flag
                .store(muted, std::sync::atomic::Ordering::Release);
            let mut inner = self.inner.lock().await;
            inner.muted = muted;
            if !inner.call_active {
                return Ok(());
            }
            let selectors = if muted {
                &self.spec.selectors.mute_button
            } else {
                &self.spec.selectors.unmute_button
            };
            if let Some(browser) = inner.browser.as_mut()
                && browser.is_alive()
                && let Ok(Some(sel)) = browser
                    .wait_and_click_first(selectors, Duration::from_millis(800))
                    .await
            {
                info!(
                    backend = self.spec.backend_name,
                    muted,
                    selector = %sel,
                    "Synced mute state with {} UI",
                    self.spec.display_name
                );
            }
            Ok(())
        })
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.call_active_flag
                .store(false, std::sync::atomic::Ordering::Release);
            let mut inner = self.inner.lock().await;
            if let Some(handle) = inner.monitor_task.take() {
                handle.abort();
            }
            if let Some(handle) = inner.downlink_task.take() {
                handle.abort();
                let _ = handle.await;
            }
            if let Some(browser) = inner.browser.take() {
                browser.close().await;
            }
            inner.call_active = false;
            drop(inner);

            let mut pw = self.pipewire.lock().await;
            pw.teardown().await;
        })
    }
}

pub async fn run_browser_interactive_login(spec: &BrowserCallSpec) -> Result<(), BackendError> {
    let binary = find_chrome_binary(&spec.executable_path)
        .map_err(|e| BackendError::Unavailable(e.to_string()))?;
    let origin = Url::parse(&spec.url)
        .ok()
        .map(|u| u.origin().ascii_serialization());

    let mut browser = CdpBrowser::launch(ChromeLaunchOptions {
        executable_path: binary,
        profile_dir: spec.profile_dir.clone(),
        headless: false,
        extra_env: Default::default(),
        grant_mic_origin: origin,
        start_url: Some(spec.url.clone()),
    })
    .await
    .map_err(|e| BackendError::Runtime(e.to_string()))?;

    println!("Opened Chrome for interactive {} login.", spec.display_name);
    println!("Profile directory: {}", spec.profile_dir.display());
    println!(
        "Sign in until you see the {} voice call button, then close the browser window.",
        spec.display_name
    );

    let _ = browser.wait_for_exit().await;
    Ok(())
}

pub async fn probe_browser_selectors(
    spec: &BrowserCallSpec,
    profile_override: Option<PathBuf>,
) -> Result<SelectorProbeReport, BackendError> {
    let binary = find_chrome_binary(&spec.executable_path)
        .map_err(|e| BackendError::Unavailable(e.to_string()))?;
    let profile_dir = profile_override.unwrap_or_else(|| spec.profile_dir.clone());
    let origin = Url::parse(&spec.url)
        .ok()
        .map(|u| u.origin().ascii_serialization());

    let mut browser = CdpBrowser::launch(ChromeLaunchOptions {
        executable_path: binary,
        profile_dir,
        headless: true,
        extra_env: Default::default(),
        grant_mic_origin: origin,
        start_url: Some(spec.url.clone()),
    })
    .await
    .map_err(|e| BackendError::Runtime(e.to_string()))?;

    let deadline = Instant::now() + Duration::from_secs(20);
    let report = loop {
        let url = browser
            .current_url()
            .await
            .map_err(|e| BackendError::Runtime(e.to_string()))?;
        if (spec.is_auth_redirect)(&url) {
            break SelectorProbeReport {
                url,
                authenticated: false,
                matched_call_button: None,
                matched_active_call: None,
            };
        }
        let call_hit = browser
            .find_visible_selector(&spec.selectors.call_button)
            .await
            .map_err(|e| BackendError::Runtime(e.to_string()))?
            .map(|(s, _, _)| s);
        let active_hit = browser
            .find_visible_selector(&spec.selectors.active_call)
            .await
            .map_err(|e| BackendError::Runtime(e.to_string()))?
            .map(|(s, _, _)| s);
        if call_hit.is_some() || active_hit.is_some() || Instant::now() >= deadline {
            break SelectorProbeReport {
                url,
                authenticated: true,
                matched_call_button: call_hit,
                matched_active_call: active_hit,
            };
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    };

    browser.close().await;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn page(active: Option<bool>, idle: bool) -> CallPoll {
        CallPoll::Page {
            auth_redirect: false,
            active,
            idle,
        }
    }

    #[test]
    fn transient_missing_controls_do_not_end_call() {
        let mut d = HangupDetector::default();
        for _ in 0..5 {
            assert_eq!(d.observe(page(Some(false), false)), None);
            assert_eq!(d.observe(page(Some(false), true)), None);
            assert_eq!(d.observe(page(Some(true), false)), None);
        }
        // CDP errors neither end the call nor count toward the fallback.
        for _ in 0..10 {
            assert_eq!(d.observe(page(None, false)), None);
        }
    }

    #[test]
    fn idle_page_ends_call_after_two_polls() {
        let mut d = HangupDetector::default();
        assert_eq!(d.observe(page(Some(false), true)), None);
        assert_eq!(d.observe(page(Some(false), true)), Some(HangupReason::Idle));
    }

    #[test]
    fn persistent_missing_controls_end_call_without_start_button() {
        // e.g. an error or blank page after hang-up, with Chrome still alive.
        let mut d = HangupDetector::default();
        assert_eq!(d.observe(page(Some(false), false)), None);
        assert_eq!(d.observe(page(Some(false), false)), None);
        assert_eq!(
            d.observe(page(Some(false), false)),
            Some(HangupReason::ControlsMissing)
        );
    }

    #[test]
    fn auth_redirect_ends_call_immediately() {
        let mut d = HangupDetector::default();
        let poll = CallPoll::Page {
            auth_redirect: true,
            active: Some(false),
            idle: false,
        };
        assert_eq!(d.observe(poll), Some(HangupReason::AuthRedirect));
    }

    #[test]
    fn composer_check_rejects_leftover_draft() {
        let prompt = "Remind Buddy about the 3pm call";
        assert!(composer_matches_prompt(prompt, prompt));
        assert!(composer_matches_prompt(
            "  Remind Buddy about\n\nthe 3pm call\n",
            prompt
        ));
        // An old draft left in the composer plus the new prompt must not be sent.
        assert!(!composer_matches_prompt(
            "Old draft textRemind Buddy about the 3pm call",
            prompt
        ));
        assert!(!composer_matches_prompt(
            "Old draft Remind Buddy about the 3pm call",
            prompt
        ));
        assert!(!composer_matches_prompt("", prompt));
    }

    #[test]
    fn browser_exit_ends_call() {
        let mut d = HangupDetector::default();
        assert_eq!(
            d.observe(CallPoll::BrowserGone),
            Some(HangupReason::BrowserGone)
        );
    }
}
