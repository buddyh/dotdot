use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};
use url::Url;

use crate::backends::{BackendError, BackendEvent, BoxFuture, VoiceBackend};
use crate::cdp::{CdpBrowser, ChromeLaunchOptions, find_chrome_binary};
use crate::config::AppConfig;
use crate::pipewire::PipeWireBus;
use crate::protocol::{SessionState, compute_pcm16_rms};

pub const AUTH_EXPIRED_MESSAGE: &str = "ChatGPT session expired; run `dotdot login`";

const AUTH_HOSTS: &[&str] = &["auth.openai.com", "auth0.openai.com"];

pub fn is_auth_redirect_url(raw: &str) -> bool {
    let Ok(parsed) = Url::parse(raw) else {
        return false;
    };
    let host = parsed.host_str().unwrap_or_default().to_ascii_lowercase();
    let path = parsed.path().to_ascii_lowercase();
    if AUTH_HOSTS.contains(&host.as_str()) || host.ends_with(".auth.openai.com") {
        return true;
    }
    path.contains("/auth/login") || path == "/login" || path.starts_with("/auth/")
}

pub fn is_on_dots_url(current_url: &str, target_url: &str) -> bool {
    if current_url.is_empty() || is_auth_redirect_url(current_url) {
        return false;
    }
    let (Ok(cur), Ok(tgt)) = (Url::parse(current_url), Url::parse(target_url)) else {
        return false;
    };
    if cur.scheme() != tgt.scheme() || cur.host_str() != tgt.host_str() {
        return false;
    }
    let target_path = tgt.path().trim_end_matches('/');
    let current_path = cur.path().trim_end_matches('/');
    if target_path.is_empty() {
        return true;
    }
    if current_path == target_path || current_path.starts_with(&format!("{target_path}/")) {
        return true;
    }
    // `/dots/home` redirects authenticated users to `/dots/<dot-id>`.
    if let Some(parent) = target_path.strip_suffix("/home")
        && !parent.is_empty()
        && current_path.starts_with(&format!("{parent}/"))
    {
        return true;
    }
    false
}

#[derive(Debug, Clone)]
pub struct SelectorProbeReport {
    pub url: String,
    pub authenticated: bool,
    pub matched_call_button: Option<String>,
    pub matched_active_call: Option<String>,
}

struct Inner {
    browser: Option<CdpBrowser>,
    events: Option<mpsc::Sender<BackendEvent>>,
    downlink_task: Option<JoinHandle<()>>,
    call_active: bool,
    muted: bool,
}

pub struct ChatGptDotBackend {
    config: AppConfig,
    inner: Arc<Mutex<Inner>>,
    /// Dedicated lock for PipeWire setup/teardown and uplink writes so slow `pacat` I/O
    /// never blocks CDP hang-up, mute sync, or watchdogs.
    pipewire: Arc<Mutex<PipeWireBus>>,
    call_active_flag: Arc<std::sync::atomic::AtomicBool>,
    muted_flag: Arc<std::sync::atomic::AtomicBool>,
}

impl ChatGptDotBackend {
    pub fn new(config: AppConfig) -> Self {
        let pipewire = PipeWireBus::new(config.pipewire.clone());
        Self {
            config,
            inner: Arc::new(Mutex::new(Inner {
                browser: None,
                events: None,
                downlink_task: None,
                call_active: false,
                muted: false,
            })),
            pipewire: Arc::new(Mutex::new(pipewire)),
            call_active_flag: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            muted_flag: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    async fn ensure_browser_ready(
        config: &AppConfig,
        inner: &mut Inner,
        browser_audio_env: std::collections::HashMap<String, String>,
    ) -> Result<(), BackendError> {
        let needs_launch = match inner.browser.as_mut() {
            Some(b) => !b.is_alive(),
            None => true,
        };
        if needs_launch {
            inner.browser.take();
            let cfg = &config.backends.chatgpt_dot_call;
            let binary = find_chrome_binary(&cfg.executable_path)
                .map_err(|e| BackendError::Unavailable(e.to_string()))?;
            let profile_dir = config.resolve_profile_dir();
            let origin = Url::parse(&cfg.url)
                .ok()
                .map(|u| u.origin().ascii_serialization());
            let opts = ChromeLaunchOptions {
                executable_path: binary,
                profile_dir,
                headless: cfg.headless,
                extra_env: browser_audio_env,
                grant_mic_origin: origin,
                start_url: Some(cfg.url.clone()),
            };
            let browser = CdpBrowser::launch(opts)
                .await
                .map_err(|e| BackendError::Runtime(e.to_string()))?;
            inner.browser = Some(browser);
        }

        let target_url = &config.backends.chatgpt_dot_call.url;
        let browser = inner.browser.as_mut().expect("browser initialized");
        let cur = browser
            .current_url()
            .await
            .map_err(|e| BackendError::Runtime(e.to_string()))?;
        if is_auth_redirect_url(&cur) {
            return Err(BackendError::Auth(AUTH_EXPIRED_MESSAGE.to_string()));
        }
        if !is_on_dots_url(&cur, target_url) {
            browser
                .navigate(target_url)
                .await
                .map_err(|e| BackendError::Runtime(e.to_string()))?;
        }
        Ok(())
    }

    /// Wait for either `call_button` or `active_call` selector, or detect auth redirect.
    async fn wait_for_ready_or_auth(
        browser: &mut CdpBrowser,
        config: &AppConfig,
        timeout: Duration,
    ) -> Result<(), BackendError> {
        let sels = &config.backends.chatgpt_dot_call.selectors;
        let deadline = Instant::now() + timeout;
        loop {
            let cur = browser
                .current_url()
                .await
                .map_err(|e| BackendError::Runtime(e.to_string()))?;
            if is_auth_redirect_url(&cur) {
                return Err(BackendError::Auth(AUTH_EXPIRED_MESSAGE.to_string()));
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
                    "timed out waiting for ChatGPT Dot call controls on {cur}"
                )));
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }
}

impl VoiceBackend for ChatGptDotBackend {
    fn name(&self) -> &'static str {
        "chatgpt-dot-call"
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
            match Self::ensure_browser_ready(&self.config, &mut inner, audio_env).await {
                Ok(()) => Ok(()),
                Err(BackendError::Auth(msg)) => {
                    // Keep the bridge process alive instead of crash-looping Chrome under systemd;
                    // triggers will surface `auth_expired` cleanly until the user runs `dotdot login`.
                    warn!(%msg, "ChatGPT session requires login; bridge will stay up and report auth_expired on trigger");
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

            Self::ensure_browser_ready(&self.config, &mut inner, audio_env).await?;
            let sels = self.config.backends.chatgpt_dot_call.selectors.clone();
            {
                let browser = inner.browser.as_mut().expect("browser ready");
                Self::wait_for_ready_or_auth(browser, &self.config, Duration::from_secs(20))
                    .await?;

                // If not already in an active call, click Start call with a trusted CDP click.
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
                        Some(sel) => info!(selector = %sel, "Clicked ChatGPT Dot Start call"),
                        None => {
                            return Err(BackendError::Runtime(
                                "Could not locate visible Start call button".into(),
                            ));
                        }
                    }
                    // Wait up to 15s for the Hang up / active call button to appear.
                    let deadline = Instant::now() + Duration::from_secs(15);
                    loop {
                        if let Some((sel, _, _)) = browser
                            .find_visible_selector(&sels.active_call)
                            .await
                            .map_err(|e| BackendError::Runtime(e.to_string()))?
                        {
                            info!(selector = %sel, "ChatGPT Dot call is live");
                            break;
                        }
                        if Instant::now() >= deadline {
                            // Best-effort cleanup so a late-connecting call isn't left orphaned.
                            let _ = browser
                                .wait_and_click_first(&sels.hangup_button, Duration::from_secs(2))
                                .await;
                            return Err(BackendError::Runtime(
                                "Timed out waiting for active ChatGPT Dot call".into(),
                            ));
                        }
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                }
            }

            // Start PipeWire audio streams and downlink RMS speaking/listening detector.
            let mut downlink_rx = {
                let mut pw = self.pipewire.lock().await;
                pw.start_streams()
                    .await
                    .map_err(|e| BackendError::Runtime(e.to_string()))?
            };

            let events_tx = inner.events.clone();
            let rms_thresh = self.config.backends.chatgpt_dot_call.speaking_rms_threshold;
            let hold =
                Duration::from_millis(self.config.backends.chatgpt_dot_call.speaking_hold_ms);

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
            Ok(())
        })
    }

    fn stop_call(&self, reason: String) -> BoxFuture<'_, Result<(), BackendError>> {
        Box::pin(async move {
            self.call_active_flag
                .store(false, std::sync::atomic::Ordering::Release);
            let mut inner = self.inner.lock().await;
            if let Some(handle) = inner.downlink_task.take() {
                handle.abort();
            }

            if let Some(browser) = inner.browser.as_mut()
                && browser.is_alive()
            {
                let hangup = &self
                    .config
                    .backends
                    .chatgpt_dot_call
                    .selectors
                    .hangup_button;
                match browser
                    .wait_and_click_first(hangup, Duration::from_secs(4))
                    .await
                {
                    Ok(Some(sel)) => {
                        info!(selector = %sel, %reason, "Clicked ChatGPT Dot Hang up");
                    }
                    Ok(None) => {
                        debug!(%reason, "Hang up button not visible during stop_call");
                    }
                    Err(err) => {
                        warn!(%err, "Error clicking Hang up button");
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
                &self.config.backends.chatgpt_dot_call.selectors.mute_button
            } else {
                &self
                    .config
                    .backends
                    .chatgpt_dot_call
                    .selectors
                    .unmute_button
            };
            if let Some(browser) = inner.browser.as_mut()
                && browser.is_alive()
                && let Ok(Some(sel)) = browser
                    .wait_and_click_first(selectors, Duration::from_millis(800))
                    .await
            {
                info!(muted, selector = %sel, "Synced mute state with ChatGPT Dot UI");
            }
            Ok(())
        })
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.call_active_flag
                .store(false, std::sync::atomic::Ordering::Release);
            let mut inner = self.inner.lock().await;
            if let Some(handle) = inner.downlink_task.take() {
                handle.abort();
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

/// Interactive `dotdot login`: launches visible Chrome on the persistent profile until user closes it.
pub async fn run_interactive_login(config: &AppConfig) -> Result<(), BackendError> {
    let cfg = &config.backends.chatgpt_dot_call;
    let binary = find_chrome_binary(&cfg.executable_path)
        .map_err(|e| BackendError::Unavailable(e.to_string()))?;
    let profile_dir = config.resolve_profile_dir();
    let origin = Url::parse(&cfg.url)
        .ok()
        .map(|u| u.origin().ascii_serialization());

    let mut browser = CdpBrowser::launch(ChromeLaunchOptions {
        executable_path: binary,
        profile_dir: profile_dir.clone(),
        headless: false,
        extra_env: Default::default(),
        grant_mic_origin: origin,
        start_url: Some(cfg.url.clone()),
    })
    .await
    .map_err(|e| BackendError::Runtime(e.to_string()))?;

    println!("Opened Chrome for interactive ChatGPT Dot login.");
    println!("Profile directory: {}", profile_dir.display());
    println!(
        "Sign in until you see your Dot's 'Start call' button, then close the browser window."
    );

    let _ = browser.wait_for_exit().await;
    Ok(())
}

/// Headless selector probe used by `dotdot doctor --check-selectors` and live CDP verification.
pub async fn probe_selectors(
    config: &AppConfig,
    profile_override: Option<PathBuf>,
) -> Result<SelectorProbeReport, BackendError> {
    let cfg = &config.backends.chatgpt_dot_call;
    let binary = find_chrome_binary(&cfg.executable_path)
        .map_err(|e| BackendError::Unavailable(e.to_string()))?;
    let profile_dir = profile_override.unwrap_or_else(|| config.resolve_profile_dir());
    let origin = Url::parse(&cfg.url)
        .ok()
        .map(|u| u.origin().ascii_serialization());

    let mut browser = CdpBrowser::launch(ChromeLaunchOptions {
        executable_path: binary,
        profile_dir,
        headless: true,
        extra_env: Default::default(),
        grant_mic_origin: origin,
        start_url: Some(cfg.url.clone()),
    })
    .await
    .map_err(|e| BackendError::Runtime(e.to_string()))?;

    let deadline = Instant::now() + Duration::from_secs(20);
    let report = loop {
        let url = browser
            .current_url()
            .await
            .map_err(|e| BackendError::Runtime(e.to_string()))?;
        if is_auth_redirect_url(&url) {
            break SelectorProbeReport {
                url,
                authenticated: false,
                matched_call_button: None,
                matched_active_call: None,
            };
        }
        let call_hit = browser
            .find_visible_selector(&cfg.selectors.call_button)
            .await
            .map_err(|e| BackendError::Runtime(e.to_string()))?
            .map(|(s, _, _)| s);
        let active_hit = browser
            .find_visible_selector(&cfg.selectors.active_call)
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
        tokio::time::sleep(Duration::from_millis(350)).await;
    };

    browser.close().await;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognizes_auth_redirects_and_dots_urls() {
        assert!(is_auth_redirect_url("https://auth.openai.com/authorize"));
        assert!(is_auth_redirect_url("https://chatgpt.com/auth/login"));
        assert!(!is_auth_redirect_url("https://chatgpt.com/dots/home"));
        assert!(is_on_dots_url(
            "https://chatgpt.com/dots/abc-123",
            "https://chatgpt.com/dots/home"
        ));
        assert!(!is_on_dots_url(
            "https://auth.openai.com/login",
            "https://chatgpt.com/dots/home"
        ));
    }
}
