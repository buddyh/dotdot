use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use subtle::ConstantTimeEq;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Notify, Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, error, info, warn};

use crate::backends::{BackendError, BackendEvent, BoxFuture, VoiceBackend};
use crate::bridge::http::HttpLimits;
use crate::config::{AppConfig, BackendKind, BridgeConfig};
use crate::protocol::{
    AudioFormat, AudioFrame, AudioFrameKind, ControlMessage, DEFAULT_SAMPLE_RATE, PROTOCOL_VERSION,
    SessionState, TriggerAction, compute_pcm16_rms,
};

const ACTIVITY_RMS_THRESHOLD: f64 = 150.0;
const MIN_REPLY_SAMPLES: usize = DEFAULT_SAMPLE_RATE as usize * 120 / 1000;
/// Uplink right after the opening ends can still be its echo.
const OPENING_ECHO_GRACE: Duration = Duration::from_millis(350);
const CLIENT_OUTBOUND_CAPACITY: usize = 256;
const BACKEND_EVENT_CAPACITY: usize = 256;
/// Satellites ping every 20s; a peer silent for three intervals is gone.
const SATELLITE_READ_TIMEOUT: Duration = Duration::from_secs(60);
/// Longer than the Muse backend's four-second hang-up deadline.
const TASK_SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// Constant-time check of `Authorization: Bearer <token>`. Never logs token bytes.
pub fn verify_bearer_header(header_value: Option<&str>, expected_token: &str) -> bool {
    let Some(raw) = header_value else {
        return false;
    };
    let Some(provided) = raw.strip_prefix("Bearer ") else {
        return false;
    };
    let a = provided.as_bytes();
    let b = expected_token.as_bytes();
    if a.is_empty() || b.is_empty() {
        return false;
    }
    bool::from(a.ct_eq(b))
}

#[derive(Debug, Error)]
pub(crate) enum ProactiveCallError {
    #[error("device `{0}` is not connected")]
    DeviceOffline(String),
    #[error("device `{0}` is muted")]
    DeviceMuted(String),
    #[error("device `{0}` does not allow server-initiated calls")]
    OptedOut(String),
    #[error("device `{device_id}` rejected the call: {reason}")]
    Rejected { device_id: String, reason: String },
    #[error("Muse voice calls do not support an opening prompt")]
    UnsupportedPrompt,
    #[error("another call is active")]
    Busy,
    #[error("the call was stopped before it started")]
    Cancelled,
    #[error(transparent)]
    Backend(#[from] BackendError),
}

impl ProactiveCallError {
    pub(crate) fn code(&self) -> &'static str {
        match self {
            Self::DeviceOffline(_) => "device_offline",
            Self::DeviceMuted(_) => "device_muted",
            Self::OptedOut(_) => "device_opted_out",
            Self::Rejected { .. } => "device_rejected",
            Self::Busy => "bridge_busy",
            Self::Cancelled => "call_cancelled",
            Self::UnsupportedPrompt => "unsupported_prompt",
            Self::Backend(err) => backend_error_code(err),
        }
    }
}

fn backend_error_code(err: &BackendError) -> &'static str {
    match err {
        BackendError::Auth(_) => "auth_required",
        BackendError::Unavailable(_) => "backend_unavailable",
        BackendError::Runtime(_) => "backend_error",
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct DeviceStatus {
    pub device_id: String,
    pub online: bool,
    pub muted: bool,
    pub allow_server_initiated_calls: bool,
    pub in_call: bool,
}

type ProactiveAck = Result<(), String>;

struct ConnectedDevice {
    conn_id: u64,
    tx: mpsc::Sender<Message>,
    close: Arc<Notify>,
    muted: bool,
    allow_server_initiated_calls: bool,
    pending_ack: Option<(u64, oneshot::Sender<ProactiveAck>)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CallOrigin {
    Local,
    Proactive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CallPhase {
    Starting,
    WaitingForSpeechStart {
        deadline: Instant,
    },
    SpeakingOpening,
    WaitingForUserReply {
        deadline: Instant,
        listen_from: Instant,
    },
    Live,
    Stopping,
}

#[derive(Debug)]
struct ActiveCall {
    call_id: u64,
    device_id: String,
    conn_id: u64,
    backend: BackendKind,
    origin: CallOrigin,
    /// A proactive call whose backend will speak an opening prompt.
    opening: bool,
    phase: CallPhase,
    started_at: Instant,
    last_activity_at: Instant,
    reply_samples: usize,
    stop_audio: watch::Sender<()>,
    /// For a proactive reservation: set once its ack wait is over, to whether
    /// a stop cancelled it.
    settled: Option<watch::Receiver<Option<bool>>>,
}

impl ActiveCall {
    fn new(
        call_id: u64,
        device_id: String,
        conn_id: u64,
        backend: BackendKind,
        origin: CallOrigin,
        now: Instant,
    ) -> Self {
        Self {
            call_id,
            device_id,
            conn_id,
            backend,
            origin,
            opening: false,
            phase: CallPhase::Starting,
            started_at: now,
            last_activity_at: now,
            reply_samples: 0,
            stop_audio: watch::channel(()).0,
            settled: None,
        }
    }

    fn on_started(&mut self, now: Instant, cfg: &BridgeConfig) {
        self.started_at = now;
        self.last_activity_at = now;
        if self.phase == CallPhase::Starting {
            self.phase = match self.origin {
                CallOrigin::Local => CallPhase::Live,
                CallOrigin::Proactive if self.opening => CallPhase::WaitingForSpeechStart {
                    deadline: now + reply_timeout(cfg),
                },
                // No opening to wait for; the person has one window to answer.
                CallOrigin::Proactive => CallPhase::WaitingForUserReply {
                    deadline: now + reply_timeout(cfg),
                    listen_from: now,
                },
            };
        }
    }

    fn on_backend_state(&mut self, state: SessionState, now: Instant, cfg: &BridgeConfig) {
        if state == SessionState::Speaking {
            self.last_activity_at = now;
        }
        self.phase = match (self.phase, state) {
            (CallPhase::Starting, SessionState::Speaking)
                if self.origin == CallOrigin::Proactive =>
            {
                CallPhase::SpeakingOpening
            }
            (
                CallPhase::WaitingForSpeechStart { .. } | CallPhase::WaitingForUserReply { .. },
                SessionState::Speaking,
            ) => CallPhase::SpeakingOpening,
            (CallPhase::SpeakingOpening, SessionState::Listening) => {
                CallPhase::WaitingForUserReply {
                    deadline: now + reply_timeout(cfg),
                    listen_from: now + OPENING_ECHO_GRACE,
                }
            }
            (phase, _) => phase,
        };
    }

    fn on_owner_audio(&mut self, now: Instant, speech_samples: usize) {
        if speech_samples == 0 {
            self.reply_samples = 0;
            return;
        }
        match self.phase {
            // The satellite mic can hear the assistant's own opening (and room
            // noise before it starts), so that audio never counts as the
            // person answering or as activity.
            CallPhase::WaitingForSpeechStart { .. } | CallPhase::SpeakingOpening => {
                self.reply_samples = 0;
            }
            CallPhase::WaitingForUserReply { listen_from, .. } if now < listen_from => {
                self.reply_samples = 0;
            }
            CallPhase::WaitingForUserReply { .. } => {
                self.reply_samples += speech_samples;
                if self.reply_samples >= MIN_REPLY_SAMPLES {
                    self.last_activity_at = now;
                    self.phase = CallPhase::Live;
                }
            }
            _ => self.last_activity_at = now,
        }
    }

    fn tick(&mut self, now: Instant, cfg: &BridgeConfig) -> Option<&'static str> {
        match self.phase {
            CallPhase::Starting | CallPhase::Stopping => None,
            _ if now.saturating_duration_since(self.started_at)
                >= Duration::from_secs(cfg.max_call_duration_sec) =>
            {
                Some("max_call_duration")
            }
            CallPhase::WaitingForSpeechStart { deadline } if now >= deadline => {
                self.phase = CallPhase::WaitingForUserReply {
                    deadline: now + reply_timeout(cfg),
                    listen_from: now,
                };
                None
            }
            CallPhase::WaitingForUserReply { deadline, .. } if now >= deadline => {
                Some("proactive_no_reply")
            }
            // Downlink audio and Speaking keep a real opening alive.
            CallPhase::SpeakingOpening
                if now.saturating_duration_since(self.last_activity_at)
                    >= Duration::from_secs(cfg.idle_timeout_sec) =>
            {
                Some("opening_stalled")
            }
            CallPhase::Live
                if now.saturating_duration_since(self.last_activity_at)
                    >= Duration::from_secs(cfg.idle_timeout_sec) =>
            {
                Some("idle_timeout")
            }
            _ => None,
        }
    }
}

fn reply_timeout(cfg: &BridgeConfig) -> Duration {
    Duration::from_secs(cfg.proactive_reply_timeout_sec)
}

pub(crate) struct Bridge {
    config: AppConfig,
    token: String,
    api_token: Option<String>,
    backends: HashMap<BackendKind, Arc<dyn VoiceBackend>>,
    events: HashMap<BackendKind, mpsc::Sender<BackendEvent>>,
    call_mutex: Mutex<()>,
    call: StdMutex<Option<ActiveCall>>,
    devices: StdMutex<BTreeMap<String, ConnectedDevice>>,
    fenced: watch::Sender<u64>,
    /// The last call whose Idle reached its owner.
    idle_sent_call: AtomicU64,
    next_conn_id: AtomicU64,
    next_call_id: AtomicU64,
    read_timeout: Duration,
    ack_timeout: Duration,
    http_limits: HttpLimits,
    /// Connection, request, and satellite tasks. `None` once shut down.
    tasks: StdMutex<Option<JoinSet<()>>>,
    shutting_down: watch::Sender<bool>,
}

impl Bridge {
    pub(crate) fn token(&self) -> &str {
        &self.token
    }

    pub(crate) fn api_token(&self) -> Option<&str> {
        self.api_token.as_deref()
    }

    pub(crate) fn http_limits(&self) -> HttpLimits {
        self.http_limits
    }

    /// Spawns a task that bridge shutdown waits for. After shutdown, drops `task`.
    pub(crate) fn spawn_tracked(&self, task: impl Future<Output = ()> + Send + 'static) {
        let mut tasks = self.tasks.lock().unwrap();
        if let Some(tasks) = tasks.as_mut() {
            while tasks.try_join_next().is_some() {}
            tasks.spawn(task);
        }
    }

    /// Resolves once the bridge starts shutting down.
    pub(crate) async fn shutting_down(&self) {
        let mut rx = self.shutting_down.subscribe();
        let _ = rx.wait_for(|down| *down).await;
    }

    /// Ends connections and satellite sessions, then waits for tracked tasks.
    /// Request and trigger tasks finish rather than being cut off mid backend
    /// call; whatever is still running after the grace period is aborted.
    async fn shutdown_tasks(&self) {
        let tasks = self.tasks.lock().unwrap().take();
        self.shutting_down.send_replace(true);
        let Some(mut tasks) = tasks else {
            return;
        };
        let drain = async { while tasks.join_next().await.is_some() {} };
        if tokio::time::timeout(TASK_SHUTDOWN_GRACE, drain)
            .await
            .is_err()
        {
            warn!(
                remaining = tasks.len(),
                "Aborting tasks still running after shutdown grace period"
            );
            tasks.shutdown().await;
        }
    }

    fn audio_format(&self) -> AudioFormat {
        AudioFormat {
            encoding: "pcm_s16le".to_string(),
            sample_rate: self.config.pipewire.sample_rate,
            channels: self.config.pipewire.channels,
            frame_ms: self.config.pipewire.frame_ms,
        }
    }

    pub(crate) fn list_devices(&self) -> Vec<DeviceStatus> {
        let devices = self.devices.lock().unwrap();
        let owner = self.call.lock().unwrap().as_ref().map(|c| c.conn_id);
        devices
            .iter()
            .map(|(device_id, device)| DeviceStatus {
                device_id: device_id.clone(),
                online: true,
                muted: device.muted,
                allow_server_initiated_calls: device.allow_server_initiated_calls,
                in_call: owner == Some(device.conn_id),
            })
            .collect()
    }

    pub(crate) async fn start_proactive_call(
        &self,
        device_id: &str,
        prompt: Option<String>,
    ) -> Result<u64, ProactiveCallError> {
        let kind = self.config.bridge.backend;
        // Reserve the call slot under a brief lock. Waiting for the ack happens
        // without it so stops, mute and other devices are not held up.
        let guard = self.call_mutex.lock().await;
        let (call_id, conn_id, ack, settled) = {
            let mut devices = self.devices.lock().unwrap();
            let device = devices
                .get_mut(device_id)
                .ok_or_else(|| ProactiveCallError::DeviceOffline(device_id.to_string()))?;
            if device.muted {
                return Err(ProactiveCallError::DeviceMuted(device_id.to_string()));
            }
            if !device.allow_server_initiated_calls {
                return Err(ProactiveCallError::OptedOut(device_id.to_string()));
            }
            let mut call = self.call.lock().unwrap();
            if call.is_some() {
                return Err(ProactiveCallError::Busy);
            }
            if !kind.supports_opening_prompt()
                && prompt.as_deref().is_some_and(|p| !p.trim().is_empty())
            {
                return Err(ProactiveCallError::UnsupportedPrompt);
            }
            let call_id = self.next_call_id.fetch_add(1, Ordering::Relaxed);
            let (ack_tx, ack_rx) = oneshot::channel();
            let (settled_tx, settled_rx) = watch::channel(None);
            device.pending_ack = Some((call_id, ack_tx));
            let mut reserved = ActiveCall::new(
                call_id,
                device_id.to_string(),
                device.conn_id,
                kind,
                CallOrigin::Proactive,
                Instant::now(),
            );
            reserved.opening = prompt.as_deref().is_some_and(|p| !p.trim().is_empty());
            reserved.settled = Some(settled_rx);
            *call = Some(reserved);
            (call_id, device.conn_id, ack_rx, settled_tx)
        };
        let sent = self.send_control(
            device_id,
            conn_id,
            ControlMessage::ProactiveStart { call_id },
        );
        drop(guard);

        let outcome = if sent {
            Some(tokio::time::timeout(self.ack_timeout, ack).await)
        } else {
            None
        };
        let _guard = self.call_mutex.lock().await;
        let reserved = self
            .call
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|c| c.call_id == call_id && c.phase == CallPhase::Starting);
        // Local starts held behind this reservation retry once we release the lock.
        settled.send_replace(Some(!reserved));
        let online = self.sender(device_id, conn_id).is_some();
        let timed_out = matches!(outcome, Some(Err(_)));
        let refusal = match outcome {
            Some(Ok(Ok(Ok(())))) if reserved && online => None,
            _ if !online => Some(ProactiveCallError::DeviceOffline(device_id.to_string())),
            // A stop cancelled the reservation and already sent Idle.
            _ if !reserved => return Err(ProactiveCallError::Cancelled),
            Some(Ok(Ok(Err(reason)))) => Some(ProactiveCallError::Rejected {
                device_id: device_id.to_string(),
                reason,
            }),
            Some(Err(_)) => Some(ProactiveCallError::Rejected {
                device_id: device_id.to_string(),
                reason: "ack_timeout".to_string(),
            }),
            _ => Some(ProactiveCallError::DeviceOffline(device_id.to_string())),
        };
        if let Some(err) = refusal {
            warn!(%err, call_id, "Proactive call not accepted");
            if let Some(device) = self
                .devices
                .lock()
                .unwrap()
                .get_mut(device_id)
                .filter(|d| d.conn_id == conn_id)
            {
                device.pending_ack = None;
            }
            self.clear_call(call_id);
            // A Dot that refused never left Idle, and an Idle here would clear
            // a local trigger the person just made. Only a Dot that never
            // answered may have opened its mic.
            if timed_out {
                self.send_control(
                    device_id,
                    conn_id,
                    ControlMessage::State {
                        state: SessionState::Idle,
                        reason: Some("proactive_not_accepted".to_string()),
                    },
                );
                if let Some((_, close)) = self.sender(device_id, conn_id) {
                    warn!(%device_id, conn_id, "Satellite never answered ProactiveStart; disconnecting");
                    self.unregister(device_id, conn_id);
                    close.notify_one();
                }
            }
            return Err(err);
        }

        self.connect_backend(
            call_id,
            device_id,
            conn_id,
            kind,
            self.backends[&kind].start_proactive_call(prompt),
        )
        .await?;
        Ok(call_id)
    }

    pub(crate) async fn stop_active_call(&self, reason: &str) -> bool {
        self.stop_call_where(reason, |_| true).await
    }

    async fn start_local_call(
        &self,
        device_id: &str,
        conn_id: u64,
        source_label: &str,
        keyword: Option<&str>,
    ) {
        let mut waited_for = None;
        let _guard = loop {
            let guard = self.call_mutex.lock().await;
            if self.sender(device_id, conn_id).is_none() {
                return;
            }
            let current = self.call.lock().unwrap().as_ref().map(|c| {
                let pending = (c.origin == CallOrigin::Proactive && c.phase == CallPhase::Starting)
                    .then(|| c.settled.clone())
                    .flatten();
                (c.conn_id, c.call_id, pending)
            });
            match current {
                // A proactive start for this device is still waiting on its ack.
                // If it is refused this trigger must not be lost, so wait for the
                // outcome and look again.
                Some((owner, call_id, Some(mut settled)))
                    if owner == conn_id && waited_for != Some(call_id) =>
                {
                    drop(guard);
                    debug!(
                        source = source_label,
                        call_id, "Holding start until the proactive call settles"
                    );
                    let cancelled = tokio::select! {
                        _ = self.shutting_down() => return,
                        outcome = tokio::time::timeout(
                            self.ack_timeout,
                            settled.wait_for(Option::is_some),
                        ) => matches!(outcome, Ok(Ok(o)) if *o == Some(true)),
                    };
                    // A stop that cancelled the reservation also covers this start.
                    if cancelled {
                        debug!(
                            source = source_label,
                            "Proactive call was stopped; dropping start"
                        );
                        return;
                    }
                    waited_for = Some(call_id);
                }
                Some((owner, _, _)) if owner == conn_id => {
                    debug!(source = source_label, "Call already active; ignoring start");
                    return;
                }
                Some(_) => {
                    self.send_control(
                        device_id,
                        conn_id,
                        ControlMessage::Error {
                            code: "bridge_busy".to_string(),
                            message: "another device is in a call".to_string(),
                        },
                    );
                    return;
                }
                None => break guard,
            }
        };
        let call_id = self.next_call_id.fetch_add(1, Ordering::Relaxed);
        let requested = self.config.bridge.resolve_backend_for_keyword(keyword);
        let kind = if self.backends.contains_key(&requested) {
            requested
        } else {
            self.config.bridge.backend
        };
        *self.call.lock().unwrap() = Some(ActiveCall::new(
            call_id,
            device_id.to_string(),
            conn_id,
            kind,
            CallOrigin::Local,
            Instant::now(),
        ));
        if self
            .connect_backend(
                call_id,
                device_id,
                conn_id,
                kind,
                self.backends[&kind].start_call(),
            )
            .await
            .is_ok()
        {
            info!(source = source_label, "Local call started");
        }
    }

    async fn connect_backend(
        &self,
        call_id: u64,
        device_id: &str,
        conn_id: u64,
        kind: BackendKind,
        start: BoxFuture<'_, Result<(), BackendError>>,
    ) -> Result<(), BackendError> {
        let muted = self
            .devices
            .lock()
            .unwrap()
            .get(device_id)
            .is_some_and(|d| d.conn_id == conn_id && d.muted);
        if let Err(err) = self.backends[&kind].set_muted(muted).await {
            warn!(%err, "Failed to sync mute state for new call");
        }
        self.send_control(
            device_id,
            conn_id,
            ControlMessage::State {
                state: SessionState::Connecting,
                reason: None,
            },
        );

        match start.await {
            Ok(()) => {
                if let Some(call) = self
                    .call
                    .lock()
                    .unwrap()
                    .as_mut()
                    .filter(|c| c.call_id == call_id)
                {
                    call.on_started(Instant::now(), &self.config.bridge);
                }
                info!(
                    call_id,
                    %device_id,
                    backend = self.backends[&kind].name(),
                    "Voice call started"
                );
                Ok(())
            }
            Err(err) => {
                warn!(%err, call_id, %device_id, "Failed to start call");
                self.drain_call_events(kind, call_id).await;
                self.send_control(
                    device_id,
                    conn_id,
                    ControlMessage::Error {
                        code: backend_error_code(&err).to_string(),
                        message: err.to_string(),
                    },
                );
                self.send_control(
                    device_id,
                    conn_id,
                    ControlMessage::State {
                        state: SessionState::Idle,
                        reason: Some("start_failed".to_string()),
                    },
                );
                Err(err)
            }
        }
    }

    async fn stop_call_where(
        &self,
        reason: &str,
        should_stop: impl FnOnce(&mut ActiveCall) -> bool,
    ) -> bool {
        let _guard = self.call_mutex.lock().await;
        let (kind, call_id, stop_audio, device_id, conn_id, started) = {
            let mut call = self.call.lock().unwrap();
            let Some(active) = call.as_mut() else {
                return false;
            };
            if active.phase == CallPhase::Stopping || !should_stop(active) {
                return false;
            }
            // Under the call lock, Starting means a proactive call still
            // waiting for its ack; no backend call exists yet.
            let started = active.phase != CallPhase::Starting;
            active.phase = CallPhase::Stopping;
            active.stop_audio.send_replace(());
            (
                active.backend,
                active.call_id,
                active.stop_audio.clone(),
                active.device_id.clone(),
                active.conn_id,
                started,
            )
        };
        if !started
            && let Some(device) = self
                .devices
                .lock()
                .unwrap()
                .get_mut(&device_id)
                .filter(|d| d.conn_id == conn_id)
        {
            // Wake the waiting start right away.
            device.pending_ack = None;
        }
        stop_audio.closed().await;
        if started && let Err(err) = self.backends[&kind].stop_call(reason.to_string()).await {
            warn!(%err, %reason, "Error stopping call");
        }
        self.drain_call_events(kind, call_id).await;
        // A backend can finish its Idle late or lose it; the owner must still
        // leave the call.
        if self.idle_sent_call.load(Ordering::Acquire) != call_id {
            self.send_control(
                &device_id,
                conn_id,
                ControlMessage::State {
                    state: SessionState::Idle,
                    reason: Some(reason.to_string()),
                },
            );
        }
        info!(call_id, %reason, "Voice call stopped");
        true
    }

    async fn drain_call_events(&self, kind: BackendKind, call_id: u64) {
        let mut fenced = self.fenced.subscribe();
        if self.events[&kind]
            .send(BackendEvent::Fence(call_id))
            .await
            .is_ok()
        {
            let _ = fenced.wait_for(|id| *id >= call_id).await;
        }
        self.clear_call(call_id);
    }

    fn clear_call(&self, call_id: u64) {
        let mut call = self.call.lock().unwrap();
        if call.as_ref().is_some_and(|c| c.call_id == call_id) {
            *call = None;
        }
    }

    fn owner(&self, kind: BackendKind) -> Option<(String, u64)> {
        self.call
            .lock()
            .unwrap()
            .as_ref()
            .filter(|c| c.backend == kind)
            .map(|c| (c.device_id.clone(), c.conn_id))
    }

    fn sender(
        &self,
        device_id: &str,
        conn_id: u64,
    ) -> Option<(mpsc::Sender<Message>, Arc<Notify>)> {
        self.devices
            .lock()
            .unwrap()
            .get(device_id)
            .filter(|d| d.conn_id == conn_id)
            .map(|d| (d.tx.clone(), Arc::clone(&d.close)))
    }

    fn send_control(&self, device_id: &str, conn_id: u64, msg: ControlMessage) -> bool {
        let Some((tx, close)) = self.sender(device_id, conn_id) else {
            return false;
        };
        let json = match msg.to_json() {
            Ok(json) => json,
            Err(err) => {
                warn!(%err, "Failed to serialize control message");
                return false;
            }
        };
        if tx.try_send(Message::Text(json.into())).is_err() {
            warn!(%device_id, conn_id, "Satellite is not reading control messages; disconnecting");
            self.unregister(device_id, conn_id);
            close.notify_one();
            return false;
        }
        true
    }

    fn unregister(&self, device_id: &str, conn_id: u64) -> bool {
        let mut devices = self.devices.lock().unwrap();
        if devices.get(device_id).is_some_and(|d| d.conn_id == conn_id) {
            devices.remove(device_id);
            true
        } else {
            false
        }
    }

    /// Retire any previous connection for `device_id`, then queue Welcome and
    /// publish the new one in a single step. Nothing can reach the new
    /// connection before its Welcome, and its reader is never left waiting on
    /// the call lock after it is reachable.
    async fn register(&self, device_id: &str, device: ConnectedDevice, welcome: Message) -> bool {
        loop {
            let previous = {
                let mut devices = self.devices.lock().unwrap();
                match devices.remove(device_id) {
                    Some(previous) => previous,
                    None => {
                        if !queue_reply(&device.tx, device.conn_id, welcome) {
                            return false;
                        }
                        devices.insert(device_id.to_string(), device);
                        return true;
                    }
                }
            };
            let old_conn_id = previous.conn_id;
            previous.close.notify_one();
            drop(previous);
            self.stop_call_where("satellite_replaced", |c| c.conn_id == old_conn_id)
                .await;
        }
    }

    fn set_device_muted(self: &Arc<Self>, device_id: &str, conn_id: u64, muted: bool) {
        let mut devices = self.devices.lock().unwrap();
        let Some(device) = devices.get_mut(device_id).filter(|d| d.conn_id == conn_id) else {
            return;
        };
        device.muted = muted;
        if self
            .call
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|c| c.conn_id == conn_id)
        {
            let bridge = self.clone();
            let id = device_id.to_owned();
            tokio::spawn(async move {
                let _guard = bridge.call_mutex.lock().await;
                let kind = bridge
                    .call
                    .lock()
                    .unwrap()
                    .as_ref()
                    .filter(|c| c.conn_id == conn_id)
                    .map(|c| c.backend);
                let muted = bridge
                    .devices
                    .lock()
                    .unwrap()
                    .get(&id)
                    .filter(|d| d.conn_id == conn_id)
                    .map(|d| d.muted);
                if let (Some(kind), Some(muted)) = (kind, muted)
                    && let Err(err) = bridge.backends[&kind].set_muted(muted).await
                {
                    warn!(%err, "Failed to forward mute state");
                }
            });
        }
    }

    fn deliver_ack(&self, device_id: &str, conn_id: u64, call_id: u64, ack: ProactiveAck) {
        let mut devices = self.devices.lock().unwrap();
        let Some(device) = devices.get_mut(device_id).filter(|d| d.conn_id == conn_id) else {
            return;
        };
        if device
            .pending_ack
            .as_ref()
            .is_some_and(|(pending, _)| *pending == call_id)
            && let Some((_, tx)) = device.pending_ack.take()
        {
            let _ = tx.send(ack);
        }
    }

    fn note_uplink(
        &self,
        conn_id: u64,
        speech_samples: usize,
    ) -> Option<(BackendKind, watch::Receiver<()>)> {
        let mut call = self.call.lock().unwrap();
        let active = call.as_mut().filter(|c| {
            c.conn_id == conn_id && !matches!(c.phase, CallPhase::Starting | CallPhase::Stopping)
        })?;
        active.on_owner_audio(Instant::now(), speech_samples);
        Some((active.backend, active.stop_audio.subscribe()))
    }

    async fn handle_trigger(
        &self,
        device_id: &str,
        conn_id: u64,
        action: TriggerAction,
        source_label: &str,
        keyword: Option<&str>,
    ) {
        match action {
            TriggerAction::Start => {
                self.start_local_call(device_id, conn_id, source_label, keyword)
                    .await;
            }
            TriggerAction::Stop => {
                self.stop_call_where(&format!("trigger_stop:{source_label}"), |c| {
                    c.conn_id == conn_id
                })
                .await;
            }
            TriggerAction::Toggle => {
                let stopped = self
                    .stop_call_where(&format!("trigger_toggle:{source_label}"), |c| {
                        c.conn_id == conn_id
                    })
                    .await;
                if !stopped {
                    self.start_local_call(device_id, conn_id, source_label, keyword)
                        .await;
                }
            }
        }
    }

    async fn route_backend_events(
        &self,
        kind: BackendKind,
        mut events: mpsc::Receiver<BackendEvent>,
    ) {
        let mut downlink_seq: u32 = 0;
        while let Some(event) = events.recv().await {
            match event {
                BackendEvent::Fence(call_id) => {
                    self.clear_call(call_id);
                    self.fenced.send_replace(call_id);
                }
                BackendEvent::DownlinkPcm(pcm) => {
                    let loud = compute_pcm16_rms(&pcm) >= ACTIVITY_RMS_THRESHOLD;
                    let owner = {
                        let mut call = self.call.lock().unwrap();
                        call.as_mut().filter(|c| c.backend == kind).map(|c| {
                            if loud {
                                c.last_activity_at = Instant::now();
                            }
                            (c.device_id.clone(), c.conn_id)
                        })
                    };
                    let Some((tx, _)) = owner.and_then(|(d, c)| self.sender(&d, c)) else {
                        continue;
                    };
                    let frame = AudioFrame {
                        kind: AudioFrameKind::Downlink,
                        seq: downlink_seq,
                        pcm,
                    };
                    downlink_seq = downlink_seq.wrapping_add(1);
                    if let Err(err) = tx.try_send(Message::Binary(frame.encode().into())) {
                        debug!(%err, "Dropping downlink frame to slow or closed satellite");
                    }
                }
                BackendEvent::State { state, reason } => {
                    let owner = {
                        let mut call = self.call.lock().unwrap();
                        call.as_mut().filter(|c| c.backend == kind).map(|c| {
                            if state == SessionState::Idle {
                                self.idle_sent_call.store(c.call_id, Ordering::Release);
                            }
                            if state == SessionState::Idle && c.phase != CallPhase::Stopping {
                                c.phase = CallPhase::Stopping;
                                c.stop_audio.send_replace(());
                                let call_id = c.call_id;
                                let stop_audio = c.stop_audio.clone();
                                let tx = self.events[&kind].clone();
                                tokio::spawn(async move {
                                    stop_audio.closed().await;
                                    let _ = tx.send(BackendEvent::Fence(call_id)).await;
                                });
                            } else {
                                c.on_backend_state(state, Instant::now(), &self.config.bridge);
                            }
                            (c.device_id.clone(), c.conn_id)
                        })
                    };
                    if let Some((device_id, conn_id)) = owner {
                        self.send_control(
                            &device_id,
                            conn_id,
                            ControlMessage::State { state, reason },
                        );
                    }
                }
                BackendEvent::Earcon(name) => {
                    if let Some((device_id, conn_id)) = self.owner(kind) {
                        self.send_control(&device_id, conn_id, ControlMessage::Earcon { name });
                    }
                }
                BackendEvent::Error { code, message } => {
                    if let Some((device_id, conn_id)) = self.owner(kind) {
                        self.send_control(
                            &device_id,
                            conn_id,
                            ControlMessage::Error { code, message },
                        );
                    }
                }
            }
        }
    }

    async fn run_watchdog(&self) {
        let cfg = &self.config.bridge;
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        loop {
            tick.tick().await;
            let due = {
                let mut call = self.call.lock().unwrap();
                call.as_mut().and_then(|c| {
                    c.tick(Instant::now(), cfg)
                        .map(|reason| (c.call_id, reason))
                })
            };
            let Some((call_id, reason)) = due else {
                continue;
            };
            let stopped = self
                .stop_call_where(reason, |c| {
                    c.call_id == call_id && c.tick(Instant::now(), cfg) == Some(reason)
                })
                .await;
            if stopped {
                warn!(%reason, call_id, "Watchdog ended call");
            }
        }
    }

    pub(crate) async fn serve_satellite<S>(
        self: Arc<Self>,
        ws: WebSocketStream<S>,
        peer_addr: SocketAddr,
    ) where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let conn_id = self.next_conn_id.fetch_add(1, Ordering::Relaxed);
        info!(%peer_addr, conn_id, "Authenticated satellite WebSocket connected");

        let (mut ws_sink, mut ws_read) = ws.split();
        let (out_tx, mut out_rx) = mpsc::channel::<Message>(CLIENT_OUTBOUND_CAPACITY);
        let close = Arc::new(Notify::new());
        let writer_task = tokio::spawn(async move {
            while let Some(msg) = out_rx.recv().await {
                if ws_sink.send(msg).await.is_err() {
                    break;
                }
            }
            let _ = ws_sink.close().await;
        });

        let mut device_id: Option<String> = None;
        let mut muted = false;

        loop {
            let incoming = tokio::select! {
                _ = close.notified() => {
                    info!(%peer_addr, conn_id, "Closing satellite session");
                    break;
                }
                _ = self.shutting_down() => {
                    info!(%peer_addr, conn_id, "Closing satellite session; bridge is stopping");
                    break;
                }
                next = tokio::time::timeout(self.read_timeout, ws_read.next()) => match next {
                    Ok(Some(incoming)) => incoming,
                    Ok(None) => break,
                    Err(_) => {
                        warn!(%peer_addr, conn_id, "Satellite went silent; disconnecting");
                        break;
                    }
                },
            };

            match incoming {
                Ok(Message::Text(raw)) => match ControlMessage::from_json(&raw) {
                    Ok(ControlMessage::Hello {
                        protocol_version,
                        device_id: hello_device_id,
                        muted: hello_muted,
                        allow_server_initiated_calls,
                        ..
                    }) => {
                        if device_id.is_some() {
                            warn!(conn_id, %hello_device_id, "Ignoring repeated Hello");
                            continue;
                        }
                        info!(
                            %peer_addr,
                            conn_id,
                            device_id = %hello_device_id,
                            protocol_version,
                            muted = hello_muted,
                            allow_server_initiated_calls,
                            "Satellite Hello received"
                        );
                        muted = hello_muted;
                        let welcome = ControlMessage::Welcome {
                            protocol_version: PROTOCOL_VERSION,
                            backend: self.backends[&self.config.bridge.backend]
                                .name()
                                .to_string(),
                            session_state: SessionState::Idle,
                            audio_format: self.audio_format(),
                        };
                        let Ok(welcome) = welcome.to_json() else {
                            break;
                        };
                        let registered = self
                            .register(
                                &hello_device_id,
                                ConnectedDevice {
                                    conn_id,
                                    tx: out_tx.clone(),
                                    close: Arc::clone(&close),
                                    muted,
                                    allow_server_initiated_calls,
                                    pending_ack: None,
                                },
                                Message::Text(welcome.into()),
                            )
                            .await;
                        if !registered {
                            break;
                        }
                        device_id = Some(hello_device_id);
                    }
                    Ok(ControlMessage::Trigger {
                        action,
                        source,
                        keyword,
                    }) => {
                        let Some(trigger_device_id) = device_id.clone() else {
                            debug!(conn_id, "Ignoring trigger before Hello");
                            continue;
                        };
                        let source_label = format!("{source:?}").to_ascii_lowercase();
                        let bridge = Arc::clone(&self);
                        self.spawn_tracked(async move {
                            bridge
                                .handle_trigger(
                                    &trigger_device_id,
                                    conn_id,
                                    action,
                                    &source_label,
                                    keyword.as_deref(),
                                )
                                .await;
                        });
                    }
                    Ok(ControlMessage::Mute { muted: next }) => {
                        muted = next;
                        if let Some(id) = &device_id {
                            self.set_device_muted(id, conn_id, muted);
                        }
                    }
                    Ok(ControlMessage::ProactiveAck {
                        call_id,
                        accepted,
                        reason,
                    }) => {
                        if let Some(id) = &device_id {
                            let ack = if accepted {
                                Ok(())
                            } else {
                                Err(reason.unwrap_or_else(|| "rejected".to_string()))
                            };
                            self.deliver_ack(id, conn_id, call_id, ack);
                        }
                    }
                    Ok(ControlMessage::Ping { ts }) => {
                        if let Ok(json) = (ControlMessage::Pong { ts }).to_json()
                            && !queue_reply(&out_tx, conn_id, Message::Text(json.into()))
                        {
                            break;
                        }
                    }
                    Ok(other) => {
                        debug!(
                            conn_id,
                            ?other,
                            "Ignoring unexpected client control message"
                        );
                    }
                    Err(err) => {
                        warn!(conn_id, %err, "Invalid JSON control frame from satellite");
                        if let Ok(json) = (ControlMessage::Error {
                            code: "invalid_message".to_string(),
                            message: err.to_string(),
                        })
                        .to_json()
                            && !queue_reply(&out_tx, conn_id, Message::Text(json.into()))
                        {
                            break;
                        }
                    }
                },
                Ok(Message::Binary(bytes)) => match AudioFrame::decode(&bytes) {
                    Ok(frame) if frame.kind == AudioFrameKind::Uplink => {
                        if muted {
                            continue;
                        }
                        let speech_samples =
                            if compute_pcm16_rms(&frame.pcm) >= ACTIVITY_RMS_THRESHOLD {
                                frame.pcm.len() / 2
                            } else {
                                0
                            };
                        if let Some((kind, mut stop)) = self.note_uplink(conn_id, speech_samples) {
                            tokio::select! {
                                biased;
                                _ = stop.changed() => {}
                                result = self.backends[&kind].send_uplink_pcm(frame.pcm) => {
                                    if let Err(err) = result {
                                        debug!(conn_id, %err, "Failed forwarding uplink PCM to backend");
                                    }
                                }
                            }
                        }
                    }
                    Ok(frame) => {
                        debug!(conn_id, kind = ?frame.kind, "Ignoring non-uplink binary audio frame");
                    }
                    Err(err) => {
                        warn!(conn_id, %err, "Malformed binary audio frame");
                    }
                },
                Ok(Message::Ping(payload)) => {
                    if !queue_reply(&out_tx, conn_id, Message::Pong(payload)) {
                        break;
                    }
                }
                Ok(Message::Close(_)) => {
                    info!(%peer_addr, conn_id, "Satellite sent WebSocket close");
                    break;
                }
                Ok(_) => {}
                Err(err) => {
                    debug!(%peer_addr, conn_id, %err, "WebSocket read error");
                    break;
                }
            }
        }

        writer_task.abort();
        if let Some(id) = &device_id
            && self.unregister(id, conn_id)
        {
            info!(%peer_addr, conn_id, device_id = %id, "Satellite disconnected");
        }
        self.stop_call_where("satellite_disconnected", |c| c.conn_id == conn_id)
            .await;
    }
}

/// Queue a reply without waiting; a satellite that stopped reading is dropped.
fn queue_reply(out_tx: &mpsc::Sender<Message>, conn_id: u64, msg: Message) -> bool {
    if out_tx.try_send(msg).is_ok() {
        return true;
    }
    warn!(conn_id, "Satellite is not reading replies; disconnecting");
    false
}

pub struct BridgeServer {
    config: AppConfig,
    token: String,
    api_token: Option<String>,
    backends: HashMap<BackendKind, Arc<dyn VoiceBackend>>,
    read_timeout: Duration,
    ack_timeout: Duration,
    http_limits: HttpLimits,
}

impl BridgeServer {
    pub fn new(config: AppConfig, token: String, backend: Arc<dyn VoiceBackend>) -> Self {
        let mut backends = HashMap::new();
        backends.insert(config.bridge.backend, backend);
        Self {
            config,
            token,
            api_token: None,
            backends,
            read_timeout: SATELLITE_READ_TIMEOUT,
            ack_timeout: crate::protocol::HANDSHAKE_TIMEOUT,
            http_limits: HttpLimits::default(),
        }
    }

    pub fn new_routed(
        config: AppConfig,
        token: String,
        backends: HashMap<BackendKind, Arc<dyn VoiceBackend>>,
    ) -> Self {
        Self {
            config,
            token,
            api_token: None,
            backends,
            read_timeout: SATELLITE_READ_TIMEOUT,
            ack_timeout: crate::protocol::HANDSHAKE_TIMEOUT,
            http_limits: HttpLimits::default(),
        }
    }

    #[cfg(test)]
    fn with_ack_timeout(mut self, ack_timeout: Duration) -> Self {
        self.ack_timeout = ack_timeout;
        self
    }

    #[cfg(test)]
    fn with_read_timeout(mut self, read_timeout: Duration) -> Self {
        self.read_timeout = read_timeout;
        self
    }

    /// Enable the HTTP control API with its own token. Without one, `/api` is off.
    pub fn with_api_token(mut self, api_token: Option<String>) -> Self {
        self.api_token = api_token.filter(|t| !t.is_empty());
        self
    }

    #[cfg(test)]
    pub(crate) fn with_http_limits(mut self, http_limits: HttpLimits) -> Self {
        self.http_limits = http_limits;
        self
    }

    pub async fn bind(&self) -> Result<TcpListener> {
        let addr = format!("{}:{}", self.config.bridge.host, self.config.bridge.port);
        TcpListener::bind(&addr)
            .await
            .with_context(|| format!("failed to bind bridge listener on {addr}"))
    }

    pub async fn run(self) -> Result<()> {
        let listener = self.bind().await?;
        let shutdown = async {
            let ctrl_c = tokio::signal::ctrl_c();
            #[cfg(unix)]
            {
                let mut sigterm =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                        .expect("install SIGTERM handler");
                tokio::select! {
                    _ = ctrl_c => info!("Received SIGINT; stopping bridge"),
                    _ = sigterm.recv() => info!("Received SIGTERM; stopping bridge"),
                }
            }
            #[cfg(not(unix))]
            {
                let _ = ctrl_c.await;
                info!("Received shutdown signal; stopping bridge");
            }
        };
        self.run_with_listener(listener, shutdown).await
    }

    pub async fn run_with_listener(
        self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<()> {
        let local_addr = listener.local_addr()?;
        let mut config = self.config;
        if !self.backends.contains_key(&config.bridge.backend) {
            config.bridge.backend = *self
                .backends
                .keys()
                .next()
                .context("no voice backends configured")?;
        }
        let mut events = HashMap::new();
        let mut receivers = Vec::new();
        for (&kind, backend) in &self.backends {
            let (tx, rx) = mpsc::channel(BACKEND_EVENT_CAPACITY);
            backend
                .start(tx.clone())
                .await
                .with_context(|| format!("failed to start voice backend `{}`", backend.name()))?;
            events.insert(kind, tx);
            receivers.push((kind, rx));
        }
        info!(addr = %local_addr, default_backend = config.bridge.backend.as_str(), routes = ?config.bridge.routes, "dotdot bridge listening for satellite WebSocket and HTTP connections");
        let mut api_token = self.api_token;
        if api_token.as_deref() == Some(self.token.as_str()) {
            // Every Dot holds the satellite token, so sharing it would let any Dot start calls.
            error!(
                env = %config.bridge.api_token_env,
                "The control API token matches the satellite token; HTTP control API is off until this variable holds its own token"
            );
            api_token = None;
        } else if api_token.is_none() {
            info!(
                env = %config.bridge.api_token_env,
                "HTTP control API is off; set this variable to enable it"
            );
        }
        let bridge = Arc::new(Bridge {
            config,
            token: self.token,
            api_token,
            backends: self.backends,
            events,
            call_mutex: Mutex::new(()),
            call: StdMutex::new(None),
            devices: StdMutex::new(BTreeMap::new()),
            fenced: watch::channel(0).0,
            idle_sent_call: AtomicU64::new(0),
            next_conn_id: AtomicU64::new(1),
            next_call_id: AtomicU64::new(1),
            read_timeout: self.read_timeout,
            ack_timeout: self.ack_timeout,
            http_limits: self.http_limits,
            tasks: StdMutex::new(Some(JoinSet::new())),
            shutting_down: watch::channel(false).0,
        });
        let connection_slots = Arc::new(Semaphore::new(self.http_limits.max_connections));

        let mut event_tasks = Vec::new();
        for (kind, rx) in receivers {
            let bridge = Arc::clone(&bridge);
            event_tasks.push(tokio::spawn(async move {
                bridge.route_backend_events(kind, rx).await
            }));
        }
        let watchdog_task = tokio::spawn({
            let bridge = Arc::clone(&bridge);
            async move { bridge.run_watchdog().await }
        });

        tokio::pin!(shutdown);

        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    break;
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, peer_addr)) => {
                            let Ok(permit) = Arc::clone(&connection_slots).try_acquire_owned() else {
                                warn!(%peer_addr, "Dropping connection; too many open HTTP connections");
                                continue;
                            };
                            bridge.spawn_tracked(super::http::serve_connection(stream, peer_addr, Arc::clone(&bridge), permit));
                        }
                        Err(err) => {
                            warn!(%err, "TCP accept error");
                        }
                    }
                }
            }
        }

        drop(listener);
        watchdog_task.abort();
        bridge.shutdown_tasks().await;
        bridge.stop_active_call("bridge_shutdown").await;
        bridge.devices.lock().unwrap().clear();
        for backend in bridge.backends.values() {
            backend.shutdown().await;
        }
        for task in event_tasks {
            task.abort();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
    use tokio::net::TcpStream;
    use tokio::task::JoinHandle;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    use tokio_tungstenite::{MaybeTlsStream, connect_async};

    use crate::bridge::http::MAX_HTTP_BODY_BYTES;
    use crate::protocol::TriggerSource;
    use serde_json::json;

    const TOKEN: &str = "test-secret-token-12345";
    const API_TOKEN: &str = "test-api-token-67890";
    const LOUD_PCM: [u8; 4] = [0xe8, 0x03, 0xe8, 0x03];

    type Satellite = WebSocketStream<MaybeTlsStream<TcpStream>>;

    #[derive(Default)]
    struct FakeBackend {
        events: Mutex<Option<mpsc::Sender<BackendEvent>>>,
        call_active: AtomicBool,
        muted: AtomicBool,
        gate_stop: bool,
        /// Stop without emitting Idle, like a backend whose Idle arrives late.
        silent_stop: bool,
        stop_entered: Notify,
        stop_release: Notify,
    }

    impl VoiceBackend for FakeBackend {
        fn name(&self) -> &'static str {
            "fake-backend"
        }

        fn start(
            &self,
            events: mpsc::Sender<BackendEvent>,
        ) -> BoxFuture<'_, Result<(), BackendError>> {
            Box::pin(async move {
                *self.events.lock().await = Some(events);
                Ok(())
            })
        }

        fn start_call(&self) -> BoxFuture<'_, Result<(), BackendError>> {
            Box::pin(async move {
                self.call_active.store(true, AtomicOrdering::SeqCst);
                if let Some(tx) = self.events.lock().await.as_ref() {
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
                if self.gate_stop {
                    self.stop_entered.notify_one();
                    self.stop_release.notified().await;
                }
                self.call_active.store(false, AtomicOrdering::SeqCst);
                if self.silent_stop {
                    return Ok(());
                }
                if let Some(tx) = self.events.lock().await.as_ref() {
                    if self.gate_stop {
                        let _ = tx.send(BackendEvent::DownlinkPcm(LOUD_PCM.to_vec())).await;
                    }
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
                if self.call_active.load(AtomicOrdering::SeqCst)
                    && !self.muted.load(AtomicOrdering::SeqCst)
                    && let Some(tx) = self.events.lock().await.as_ref()
                {
                    let _ = tx.send(BackendEvent::DownlinkPcm(pcm)).await;
                }
                Ok(())
            })
        }

        fn set_muted(&self, muted: bool) -> BoxFuture<'_, Result<(), BackendError>> {
            Box::pin(async move {
                self.muted.store(muted, AtomicOrdering::SeqCst);
                Ok(())
            })
        }

        fn shutdown(&self) -> BoxFuture<'_, ()> {
            Box::pin(async move {
                self.call_active.store(false, AtomicOrdering::SeqCst);
            })
        }
    }

    struct TestBridge {
        addr: SocketAddr,
        http: reqwest::Client,
        shutdown: Option<oneshot::Sender<()>>,
        task: JoinHandle<()>,
    }

    impl TestBridge {
        async fn start(backend: Arc<FakeBackend>) -> Self {
            Self::serve(
                BridgeServer::new(AppConfig::default(), TOKEN.to_string(), backend)
                    .with_api_token(Some(API_TOKEN.to_string())),
            )
            .await
        }

        async fn serve(server: BridgeServer) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
            let task = tokio::spawn(async move {
                server
                    .run_with_listener(listener, async {
                        let _ = shutdown_rx.await;
                    })
                    .await
                    .unwrap();
            });
            Self {
                addr,
                http: reqwest::Client::new(),
                shutdown: Some(shutdown_tx),
                task,
            }
        }

        fn url(&self, path: &str) -> String {
            format!("http://{}{path}", self.addr)
        }

        async fn get_devices(&self) -> serde_json::Value {
            let resp = self
                .http
                .get(self.url("/api/devices"))
                .bearer_auth(API_TOKEN)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), reqwest::StatusCode::OK);
            resp.json().await.unwrap()
        }

        fn start_call(&self, body: serde_json::Value) -> JoinHandle<(u16, serde_json::Value)> {
            let req = self
                .http
                .post(self.url("/api/calls"))
                .bearer_auth(API_TOKEN)
                .json(&body);
            tokio::spawn(async move {
                let resp = req.send().await.unwrap();
                (resp.status().as_u16(), resp.json().await.unwrap())
            })
        }

        async fn stop_call(&self) -> serde_json::Value {
            self.http
                .post(self.url("/api/calls/stop"))
                .bearer_auth(API_TOKEN)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap()
        }

        async fn connect(&self, device_id: &str, allow: bool, muted: bool) -> Satellite {
            let mut req = format!("ws://{}/ws", self.addr)
                .into_client_request()
                .unwrap();
            req.headers_mut().insert(
                ::http::header::AUTHORIZATION,
                ::http::HeaderValue::from_str(&format!("Bearer {TOKEN}")).unwrap(),
            );
            let (mut ws, _) = connect_async(req).await.unwrap();
            send(
                &mut ws,
                ControlMessage::Hello {
                    protocol_version: PROTOCOL_VERSION,
                    device_id: device_id.to_string(),
                    muted,
                    audio_format: AudioFormat::default(),
                    allow_server_initiated_calls: allow,
                },
            )
            .await;
            match next_control(&mut ws).await {
                ControlMessage::Welcome { session_state, .. } => {
                    assert_eq!(session_state, SessionState::Idle);
                }
                other => panic!("expected Welcome, got {other:?}"),
            }
            ws
        }

        async fn shutdown(mut self) {
            let _ = self.shutdown.take().unwrap().send(());
            self.task.await.unwrap();
        }
    }

    async fn send(ws: &mut Satellite, msg: ControlMessage) {
        ws.send(Message::Text(msg.to_json().unwrap().into()))
            .await
            .unwrap();
    }

    async fn send_uplink(ws: &mut Satellite) {
        let frame = AudioFrame {
            kind: AudioFrameKind::Uplink,
            seq: 1,
            pcm: LOUD_PCM.to_vec(),
        };
        ws.send(Message::Binary(frame.encode().into()))
            .await
            .unwrap();
    }

    async fn next_message(ws: &mut Satellite) -> Message {
        tokio::time::timeout(Duration::from_secs(2), ws.next())
            .await
            .expect("timed out waiting for bridge message")
            .unwrap()
            .unwrap()
    }

    async fn next_control(ws: &mut Satellite) -> ControlMessage {
        match next_message(ws).await {
            Message::Text(raw) => ControlMessage::from_json(&raw).unwrap(),
            other => panic!("expected control message, got {other:?}"),
        }
    }

    async fn expect_state(ws: &mut Satellite, expected: SessionState) {
        match next_control(ws).await {
            ControlMessage::State { state, .. } => assert_eq!(state, expected),
            other => panic!("expected {expected:?} state, got {other:?}"),
        }
    }

    async fn expect_downlink(ws: &mut Satellite) {
        match next_message(ws).await {
            Message::Binary(bytes) => {
                assert_eq!(
                    AudioFrame::decode(&bytes).unwrap().kind,
                    AudioFrameKind::Downlink
                );
            }
            other => panic!("expected downlink PCM, got {other:?}"),
        }
    }

    async fn expect_silent(ws: &mut Satellite) {
        if let Ok(msg) = tokio::time::timeout(Duration::from_millis(200), ws.next()).await {
            panic!("expected no message, got {msg:?}");
        }
    }

    async fn answer_proactive_start(ws: &mut Satellite) -> u64 {
        let ControlMessage::ProactiveStart { call_id } = next_control(ws).await else {
            panic!("expected ProactiveStart");
        };
        send(
            ws,
            ControlMessage::ProactiveAck {
                call_id,
                accepted: true,
                reason: None,
            },
        )
        .await;
        call_id
    }

    fn in_call(devices: &serde_json::Value, device_id: &str) -> Option<bool> {
        devices["devices"]
            .as_array()
            .unwrap()
            .iter()
            .find(|d| d["device_id"] == device_id)
            .map(|d| d["in_call"].as_bool().unwrap())
    }

    #[test]
    fn bearer_verification_handles_valid_and_invalid_tokens() {
        assert!(verify_bearer_header(
            Some("Bearer super-secret"),
            "super-secret"
        ));
        assert!(!verify_bearer_header(Some("Bearer wrong"), "super-secret"));
        assert!(!verify_bearer_header(
            Some("Basic super-secret"),
            "super-secret"
        ));
        assert!(!verify_bearer_header(None, "super-secret"));
        assert!(!verify_bearer_header(Some("Bearer "), ""));
    }

    #[test]
    fn proactive_watchdog_phases() {
        let cfg = BridgeConfig::default();
        let t0 = Instant::now();
        let at = |secs: u64| t0 + Duration::from_secs(secs);
        let ms = |millis: u64| t0 + Duration::from_millis(millis);
        let begin = |opening: bool| {
            let mut call =
                ActiveCall::new(1, "echo".into(), 1, cfg.backend, CallOrigin::Proactive, t0);
            call.opening = opening;
            call.on_started(t0, &cfg);
            call
        };
        let started = || begin(true);

        let mut no_speech = started();
        assert_eq!(no_speech.tick(at(14), &cfg), None);
        assert_eq!(no_speech.tick(at(15), &cfg), None);
        assert_eq!(no_speech.tick(at(29), &cfg), None);
        assert_eq!(no_speech.tick(at(30), &cfg), Some("proactive_no_reply"));

        // Room noise before the opening starts is not an answer.
        let mut noise_before_opening = started();
        for _ in 0..50 {
            noise_before_opening.on_owner_audio(at(3), 320);
        }
        assert!(matches!(
            noise_before_opening.phase,
            CallPhase::WaitingForSpeechStart { .. }
        ));

        // Without a prompt there is no opening to wait for: one window only.
        let mut promptless = begin(false);
        assert_eq!(promptless.tick(at(14), &cfg), None);
        assert_eq!(promptless.tick(at(15), &cfg), Some("proactive_no_reply"));
        let mut promptless_reply = begin(false);
        for _ in 0..6 {
            promptless_reply.on_owner_audio(at(3), 320);
        }
        assert_eq!(promptless_reply.phase, CallPhase::Live);

        let mut silent_after_opening = started();
        silent_after_opening.on_backend_state(SessionState::Speaking, at(2), &cfg);
        silent_after_opening.on_backend_state(SessionState::Speaking, at(50), &cfg);
        assert_eq!(silent_after_opening.tick(at(60), &cfg), None);
        silent_after_opening.on_backend_state(SessionState::Listening, at(60), &cfg);
        assert_eq!(silent_after_opening.tick(at(74), &cfg), None);
        assert_eq!(
            silent_after_opening.tick(at(75), &cfg),
            Some("proactive_no_reply")
        );

        // An opening that stops producing audio ends after the idle timeout,
        // and uplink noise does not keep it alive.
        let mut stalled_opening = started();
        stalled_opening.on_backend_state(SessionState::Speaking, at(2), &cfg);
        for second in 3..(2 + cfg.idle_timeout_sec) {
            stalled_opening.on_owner_audio(at(second), 320);
        }
        assert_eq!(
            stalled_opening.tick(at(1 + cfg.idle_timeout_sec), &cfg),
            None
        );
        assert_eq!(
            stalled_opening.tick(at(2 + cfg.idle_timeout_sec), &cfg),
            Some("opening_stalled")
        );

        let mut replied = started();
        replied.on_backend_state(SessionState::Speaking, at(2), &cfg);
        replied.on_backend_state(SessionState::Listening, at(5), &cfg);
        for _ in 0..6 {
            replied.on_owner_audio(at(10), 320);
        }
        assert_eq!(replied.phase, CallPhase::Live);
        assert_eq!(replied.tick(at(10 + cfg.idle_timeout_sec - 1), &cfg), None);
        assert_eq!(
            replied.tick(at(10 + cfg.idle_timeout_sec), &cfg),
            Some("idle_timeout")
        );

        // The opening's tail echo right after Listening is ignored.
        let mut tail_echo = started();
        tail_echo.on_backend_state(SessionState::Speaking, at(2), &cfg);
        tail_echo.on_backend_state(SessionState::Listening, at(5), &cfg);
        for _ in 0..50 {
            tail_echo.on_owner_audio(ms(5_300), 320);
        }
        assert!(matches!(
            tail_echo.phase,
            CallPhase::WaitingForUserReply { .. }
        ));
        for _ in 0..6 {
            tail_echo.on_owner_audio(ms(5_400), 320);
        }
        assert_eq!(tail_echo.phase, CallPhase::Live);

        let mut transients = started();
        transients.on_backend_state(SessionState::Speaking, at(2), &cfg);
        transients.on_backend_state(SessionState::Listening, at(5), &cfg);
        for second in [6, 12, 19] {
            for _ in 0..4 {
                transients.on_owner_audio(at(second), 320);
            }
            transients.on_owner_audio(at(second), 0);
        }
        assert_eq!(transients.tick(at(20), &cfg), Some("proactive_no_reply"));

        let mut opening_echo = started();
        opening_echo.on_backend_state(SessionState::Speaking, at(2), &cfg);
        for _ in 0..50 {
            opening_echo.on_owner_audio(at(3), 320);
        }
        assert_eq!(opening_echo.phase, CallPhase::SpeakingOpening);
        opening_echo.on_backend_state(SessionState::Listening, at(5), &cfg);
        assert_eq!(opening_echo.tick(at(20), &cfg), Some("proactive_no_reply"));

        let mut speaking_before_live =
            ActiveCall::new(2, "echo".into(), 1, cfg.backend, CallOrigin::Proactive, t0);
        speaking_before_live.opening = true;
        speaking_before_live.on_backend_state(SessionState::Speaking, t0, &cfg);
        speaking_before_live.on_started(at(1), &cfg);
        assert_eq!(speaking_before_live.phase, CallPhase::SpeakingOpening);
        assert_eq!(
            speaking_before_live.tick(at(1 + cfg.idle_timeout_sec), &cfg),
            Some("opening_stalled")
        );
    }

    #[tokio::test]
    async fn watchdog_timeout_stops_the_call_and_sends_idle() {
        let mut config = AppConfig::default();
        config.bridge.proactive_reply_timeout_sec = 1;
        let backend = Arc::new(FakeBackend {
            silent_stop: true,
            ..FakeBackend::default()
        });
        let bridge = TestBridge::serve(
            BridgeServer::new(config, TOKEN.to_string(), backend)
                .with_api_token(Some(API_TOKEN.to_string())),
        )
        .await;
        let mut b = bridge.connect("echo-b", true, false).await;
        let request = bridge.start_call(json!({ "device_id": "echo-b" }));
        answer_proactive_start(&mut b).await;
        assert_eq!(request.await.unwrap().0, 200);
        expect_state(&mut b, SessionState::Connecting).await;
        expect_state(&mut b, SessionState::Listening).await;
        // One reply window plus up to one watchdog tick.
        let idle = tokio::time::timeout(Duration::from_secs(5), b.next())
            .await
            .expect("watchdog must end the call")
            .unwrap()
            .unwrap();
        let Message::Text(idle) = idle else {
            panic!("expected Idle, got {idle:?}");
        };
        match ControlMessage::from_json(&idle).unwrap() {
            ControlMessage::State { state, reason } => {
                assert_eq!(state, SessionState::Idle);
                assert_eq!(reason.as_deref(), Some("proactive_no_reply"));
            }
            other => panic!("expected Idle, got {other:?}"),
        }
        assert_eq!(in_call(&bridge.get_devices().await, "echo-b"), Some(false));
        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn http_api_requires_auth_and_caps_body() {
        let bridge = TestBridge::start(Arc::new(FakeBackend::default())).await;
        let devices_url = bridge.url("/api/devices");
        let calls_url = bridge.url("/api/calls");
        let oversized = vec![b' '; MAX_HTTP_BODY_BYTES + 1];

        let status = |resp: reqwest::Response| resp.status().as_u16();
        let get = bridge.http.get(&devices_url).send().await.unwrap();
        assert_eq!(status(get), 401);
        let wrong = bridge
            .http
            .get(&devices_url)
            .bearer_auth("wrong")
            .send()
            .await
            .unwrap();
        assert_eq!(status(wrong), 401);
        let satellite_token = bridge
            .http
            .get(&devices_url)
            .bearer_auth(TOKEN)
            .send()
            .await
            .unwrap();
        assert_eq!(status(satellite_token), 401);
        let unauth_big = bridge
            .http
            .post(&calls_url)
            .body(oversized.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(status(unauth_big), 401);
        let big = bridge
            .http
            .post(&calls_url)
            .bearer_auth(API_TOKEN)
            .body(oversized)
            .send()
            .await
            .unwrap();
        assert_eq!(status(big), 413);
        let not_json = bridge
            .http
            .post(&calls_url)
            .bearer_auth(API_TOKEN)
            .body("not json")
            .send()
            .await
            .unwrap();
        assert_eq!(status(not_json), 400);

        let _opted_out = bridge.connect("opted-out", false, false).await;
        let _muted = bridge.connect("muted", true, true).await;
        for (device_id, expected_status, expected_code) in [
            ("ghost", 404, "device_offline"),
            ("opted-out", 403, "device_opted_out"),
            ("muted", 409, "device_muted"),
        ] {
            let (status, body) = bridge
                .start_call(json!({ "device_id": device_id }))
                .await
                .unwrap();
            assert_eq!(
                (status, body["error"].as_str()),
                (expected_status, Some(expected_code))
            );
        }
        assert_eq!(bridge.stop_call().await["status"], "idle");

        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn http_api_is_off_without_its_own_token() {
        let bridge = TestBridge::serve(BridgeServer::new(
            AppConfig::default(),
            TOKEN.to_string(),
            Arc::new(FakeBackend::default()),
        ))
        .await;
        for token in [TOKEN, API_TOKEN] {
            let resp = bridge
                .http
                .get(bridge.url("/api/devices"))
                .bearer_auth(token)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status().as_u16(), 403);
            let body: serde_json::Value = resp.json().await.unwrap();
            assert_eq!(body["error"], "api_disabled");
        }
        // Satellites still connect with their own token.
        let _satellite = bridge.connect("echo", false, false).await;
        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn http_api_is_off_when_it_shares_the_satellite_token() {
        let bridge = TestBridge::serve(
            BridgeServer::new(
                AppConfig::default(),
                TOKEN.to_string(),
                Arc::new(FakeBackend::default()),
            )
            .with_api_token(Some(TOKEN.to_string())),
        )
        .await;
        let resp = bridge
            .http
            .get(bridge.url("/api/devices"))
            .bearer_auth(TOKEN)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status().as_u16(), 403);
        let body: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(body["error"], "api_disabled");
        let _satellite = bridge.connect("echo", false, false).await;
        bridge.shutdown().await;
    }

    fn short_limits() -> HttpLimits {
        HttpLimits {
            header_read_timeout: Duration::from_millis(200),
            body_read_timeout: Duration::from_millis(200),
            max_connections: 64,
        }
    }

    async fn limited_bridge(limits: HttpLimits) -> TestBridge {
        TestBridge::serve(
            BridgeServer::new(
                AppConfig::default(),
                TOKEN.to_string(),
                Arc::new(FakeBackend::default()),
            )
            .with_api_token(Some(API_TOKEN.to_string()))
            .with_http_limits(limits),
        )
        .await
    }

    /// Reads until the server closes the socket and returns what it sent.
    async fn read_until_closed(stream: &mut TcpStream) -> String {
        use tokio::io::AsyncReadExt;
        let mut out = Vec::new();
        let read = tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut out));
        match read.await {
            Ok(Ok(_)) => {}
            Ok(Err(err)) if err.kind() == std::io::ErrorKind::ConnectionReset => {}
            Ok(Err(err)) => panic!("read failed: {err}"),
            Err(_) => panic!("server kept the connection open"),
        }
        String::from_utf8_lossy(&out).into_owned()
    }

    #[tokio::test]
    async fn http_drops_clients_that_never_finish_headers() {
        use tokio::io::AsyncWriteExt;
        let bridge = limited_bridge(short_limits()).await;

        let mut silent = TcpStream::connect(bridge.addr).await.unwrap();
        read_until_closed(&mut silent).await;

        let mut slow = TcpStream::connect(bridge.addr).await.unwrap();
        slow.write_all(b"GET /api/devices HTTP/1.1\r\nHost: dotdot\r\n")
            .await
            .unwrap();
        read_until_closed(&mut slow).await;

        // An idle keep-alive connection gets the same deadline for its next request.
        let mut idle = TcpStream::connect(bridge.addr).await.unwrap();
        let request = format!(
            "GET /api/devices HTTP/1.1\r\nHost: dotdot\r\nAuthorization: Bearer {API_TOKEN}\r\n\r\n"
        );
        idle.write_all(request.as_bytes()).await.unwrap();
        let response = read_until_closed(&mut idle).await;
        assert!(
            response.starts_with("HTTP/1.1 200"),
            "unexpected: {response}"
        );

        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn http_times_out_slow_request_bodies() {
        use tokio::io::AsyncWriteExt;
        let bridge = limited_bridge(short_limits()).await;

        let mut stream = TcpStream::connect(bridge.addr).await.unwrap();
        let head = format!(
            "POST /api/calls HTTP/1.1\r\nHost: dotdot\r\nAuthorization: Bearer {API_TOKEN}\r\n\
             Content-Type: application/json\r\nContent-Length: 64\r\n\r\n{{\"device_id\""
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        let response = read_until_closed(&mut stream).await;
        assert!(
            response.starts_with("HTTP/1.1 408"),
            "unexpected response: {response}"
        );

        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn http_caps_open_connections() {
        let bridge = limited_bridge(HttpLimits {
            max_connections: 2,
            ..HttpLimits::default()
        })
        .await;

        let first = TcpStream::connect(bridge.addr).await.unwrap();
        let _second = TcpStream::connect(bridge.addr).await.unwrap();
        let mut over_cap = TcpStream::connect(bridge.addr).await.unwrap();
        read_until_closed(&mut over_cap).await;

        // Closing a connection frees its slot.
        drop(first);
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let resp = bridge
                .http
                .get(bridge.url("/api/devices"))
                .bearer_auth(API_TOKEN)
                .send()
                .await;
            if let Ok(resp) = resp {
                assert_eq!(resp.status().as_u16(), 200);
                break;
            }
            assert!(Instant::now() < deadline, "slot was never freed");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn websocket_outlives_the_header_timeout() {
        let limits = short_limits();
        let bridge = limited_bridge(limits).await;
        let mut ws = bridge.connect("echo", false, false).await;

        tokio::time::sleep(limits.header_read_timeout * 3).await;
        send(&mut ws, ControlMessage::Ping { ts: 7.0 }).await;
        assert!(matches!(
            next_control(&mut ws).await,
            ControlMessage::Pong { ts } if ts == 7.0
        ));

        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn shutdown_closes_open_connections() {
        let bridge = TestBridge::start(Arc::new(FakeBackend::default())).await;
        let mut ws = bridge.connect("echo", false, false).await;
        let mut idle_http = TcpStream::connect(bridge.addr).await.unwrap();

        bridge.shutdown().await;

        read_until_closed(&mut idle_http).await;
        // A satellite session must not outlive the bridge that served it.
        let _ = ws
            .send(Message::Text(
                ControlMessage::Ping { ts: 1.0 }.to_json().unwrap().into(),
            ))
            .await;
        let deadline = tokio::time::sleep(Duration::from_secs(2));
        tokio::pin!(deadline);
        loop {
            tokio::select! {
                _ = &mut deadline => panic!("satellite socket stayed open after shutdown"),
                next = ws.next() => match next {
                    Some(Ok(Message::Text(raw))) => {
                        panic!("bridge answered after shutdown: {raw}");
                    }
                    Some(Ok(_)) => continue,
                    Some(Err(_)) | None => break,
                },
            }
        }
    }

    #[tokio::test]
    async fn shutdown_lets_an_in_progress_stop_finish() {
        let backend = Arc::new(FakeBackend {
            gate_stop: true,
            ..FakeBackend::default()
        });
        let bridge = TestBridge::start(Arc::clone(&backend)).await;
        let mut ws = bridge.connect("echo", true, false).await;
        send(
            &mut ws,
            ControlMessage::Trigger {
                action: TriggerAction::Start,
                source: TriggerSource::Button,
                keyword: None,
            },
        )
        .await;
        expect_state(&mut ws, SessionState::Connecting).await;
        expect_state(&mut ws, SessionState::Listening).await;
        assert!(backend.call_active.load(AtomicOrdering::SeqCst));

        let stop = bridge
            .http
            .post(bridge.url("/api/calls/stop"))
            .bearer_auth(API_TOKEN)
            .send();
        let stop = tokio::spawn(stop);
        backend.stop_entered.notified().await;
        let shutdown = tokio::spawn(bridge.shutdown());
        tokio::time::sleep(Duration::from_millis(100)).await;
        backend.stop_release.notify_one();
        tokio::time::timeout(Duration::from_secs(5), shutdown)
            .await
            .expect("shutdown hung")
            .unwrap();
        let resp = stop.await.unwrap().expect("stop request was cut off");
        let body: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(body["status"], "stopped");
    }

    #[tokio::test]
    async fn proactive_call_reaches_only_the_target_device() {
        let bridge = TestBridge::start(Arc::new(FakeBackend::default())).await;
        let mut a = bridge.connect("echo-a", true, false).await;
        let mut b = bridge.connect("echo-b", true, false).await;

        let devices = bridge.get_devices().await;
        assert_eq!(devices["devices"].as_array().unwrap().len(), 2);
        assert_eq!(devices["devices"][0]["online"], true);
        assert_eq!(in_call(&devices, "echo-b"), Some(false));

        let request = bridge.start_call(json!({ "device_id": "echo-b", "prompt": "hello" }));
        let call_id = answer_proactive_start(&mut b).await;
        let (status, body) = request.await.unwrap();
        assert_eq!(status, 200);
        assert_eq!(
            body,
            json!({ "status": "started", "device_id": "echo-b", "call_id": call_id })
        );
        expect_state(&mut b, SessionState::Connecting).await;
        expect_state(&mut b, SessionState::Listening).await;

        let devices = bridge.get_devices().await;
        assert_eq!(in_call(&devices, "echo-b"), Some(true));
        assert_eq!(in_call(&devices, "echo-a"), Some(false));

        send_uplink(&mut b).await;
        expect_downlink(&mut b).await;
        send_uplink(&mut a).await;
        send(
            &mut a,
            ControlMessage::Trigger {
                action: TriggerAction::Stop,
                source: TriggerSource::Button,
                keyword: None,
            },
        )
        .await;
        expect_silent(&mut b).await;
        expect_silent(&mut a).await;

        a.close(None).await.unwrap();
        drop(a);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let devices = bridge.get_devices().await;
        assert_eq!(in_call(&devices, "echo-a"), None);
        assert_eq!(in_call(&devices, "echo-b"), Some(true));
        send_uplink(&mut b).await;
        expect_downlink(&mut b).await;

        assert_eq!(bridge.stop_call().await["status"], "stopped");
        expect_state(&mut b, SessionState::Idle).await;
        assert_eq!(bridge.stop_call().await["status"], "idle");

        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn previous_call_drains_before_next_device_starts() {
        let backend = Arc::new(FakeBackend {
            gate_stop: true,
            ..FakeBackend::default()
        });
        let bridge = TestBridge::start(Arc::clone(&backend)).await;
        let mut a = bridge.connect("echo-a", true, false).await;
        send(
            &mut a,
            ControlMessage::Trigger {
                action: TriggerAction::Start,
                source: TriggerSource::Button,
                keyword: None,
            },
        )
        .await;
        expect_state(&mut a, SessionState::Connecting).await;
        expect_state(&mut a, SessionState::Listening).await;

        let mut b = bridge.connect("echo-b", true, false).await;
        let (status, body) = bridge
            .start_call(json!({ "device_id": "echo-b" }))
            .await
            .unwrap();
        assert_eq!((status, body["error"].as_str()), (409, Some("bridge_busy")));

        send(
            &mut a,
            ControlMessage::Trigger {
                action: TriggerAction::Stop,
                source: TriggerSource::Button,
                keyword: None,
            },
        )
        .await;
        backend.stop_entered.notified().await;
        let request = bridge.start_call(json!({ "device_id": "echo-b" }));
        tokio::time::sleep(Duration::from_millis(100)).await;
        expect_silent(&mut b).await;
        backend.stop_release.notify_one();

        expect_downlink(&mut a).await;
        expect_state(&mut a, SessionState::Idle).await;
        answer_proactive_start(&mut b).await;
        assert_eq!(request.await.unwrap().0, 200);
        expect_state(&mut b, SessionState::Connecting).await;
        expect_state(&mut b, SessionState::Listening).await;
        expect_silent(&mut a).await;

        backend.stop_release.notify_one();
        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn stop_sends_idle_when_the_backend_idle_is_lost() {
        let backend = Arc::new(FakeBackend {
            silent_stop: true,
            ..FakeBackend::default()
        });
        let bridge = TestBridge::start(backend).await;
        let mut ws = bridge.connect("echo", true, false).await;
        send(
            &mut ws,
            ControlMessage::Trigger {
                action: TriggerAction::Start,
                source: TriggerSource::Button,
                keyword: None,
            },
        )
        .await;
        expect_state(&mut ws, SessionState::Connecting).await;
        expect_state(&mut ws, SessionState::Listening).await;

        assert_eq!(bridge.stop_call().await["status"], "stopped");
        match next_control(&mut ws).await {
            ControlMessage::State { state, reason } => {
                assert_eq!(state, SessionState::Idle);
                assert_eq!(reason.as_deref(), Some("http_stop"));
            }
            other => panic!("expected Idle, got {other:?}"),
        }
        expect_silent(&mut ws).await;
        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn stop_does_not_repeat_an_idle_the_backend_sent() {
        let bridge = TestBridge::start(Arc::new(FakeBackend::default())).await;
        let mut ws = bridge.connect("echo", true, false).await;
        send(
            &mut ws,
            ControlMessage::Trigger {
                action: TriggerAction::Start,
                source: TriggerSource::Button,
                keyword: None,
            },
        )
        .await;
        expect_state(&mut ws, SessionState::Connecting).await;
        expect_state(&mut ws, SessionState::Listening).await;
        assert_eq!(bridge.stop_call().await["status"], "stopped");
        expect_state(&mut ws, SessionState::Idle).await;
        expect_silent(&mut ws).await;
        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn satellite_that_stops_reading_is_disconnected() {
        let bridge = TestBridge::start(Arc::new(FakeBackend::default())).await;
        let mut ws = bridge.connect("stalled", true, false).await;
        // Never read; every Ping queues a Pong until the outbound queue fills.
        let spam = tokio::spawn(async move {
            let ping = ControlMessage::Ping { ts: 1.0 }.to_json().unwrap();
            while ws.send(Message::Text(ping.clone().into())).await.is_ok() {}
        });
        let gone = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if in_call(&bridge.get_devices().await, "stalled").is_none() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        spam.abort();
        assert!(gone.is_ok(), "a stalled satellite must be unregistered");
        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn silent_satellite_is_unregistered() {
        let bridge = TestBridge::serve(
            BridgeServer::new(
                AppConfig::default(),
                TOKEN.to_string(),
                Arc::new(FakeBackend::default()),
            )
            .with_api_token(Some(API_TOKEN.to_string()))
            .with_read_timeout(Duration::from_millis(300)),
        )
        .await;
        let mut ws = bridge.connect("quiet", true, false).await;
        assert_eq!(in_call(&bridge.get_devices().await, "quiet"), Some(false));
        let closed = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match ws.next().await {
                    None | Some(Err(_)) | Some(Ok(Message::Close(_))) => break,
                    Some(Ok(_)) => {}
                }
            }
        })
        .await;
        assert!(closed.is_ok(), "the bridge must close a silent socket");
        assert_eq!(in_call(&bridge.get_devices().await, "quiet"), None);
        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn reconnect_gets_welcome_before_any_queued_call() {
        let backend = Arc::new(FakeBackend {
            gate_stop: true,
            ..FakeBackend::default()
        });
        let bridge = Arc::new(TestBridge::start(Arc::clone(&backend)).await);
        let mut a = bridge.connect("echo-a", true, false).await;
        let _old_b = bridge.connect("echo-b", true, false).await;
        send(
            &mut a,
            ControlMessage::Trigger {
                action: TriggerAction::Start,
                source: TriggerSource::Button,
                keyword: None,
            },
        )
        .await;
        expect_state(&mut a, SessionState::Connecting).await;
        expect_state(&mut a, SessionState::Listening).await;

        // Hold the call lock in a slow stop, queue an API call behind it, then
        // reconnect the target device while both wait.
        send(
            &mut a,
            ControlMessage::Trigger {
                action: TriggerAction::Stop,
                source: TriggerSource::Button,
                keyword: None,
            },
        )
        .await;
        backend.stop_entered.notified().await;
        let request = bridge.start_call(json!({ "device_id": "echo-b" }));
        tokio::time::sleep(Duration::from_millis(100)).await;
        let reconnect = tokio::spawn({
            let bridge = Arc::clone(&bridge);
            async move { bridge.connect("echo-b", true, false).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        backend.stop_release.notify_one();

        // `connect` asserts the first message is Welcome.
        let _new_b = tokio::time::timeout(Duration::from_secs(3), reconnect)
            .await
            .expect("reconnect must finish")
            .unwrap();
        let (status, _) = tokio::time::timeout(Duration::from_secs(3), request)
            .await
            .expect("queued call must not wait for an ack timeout")
            .unwrap();
        assert_eq!(status, 404);
        backend.stop_release.notify_one();
    }

    #[tokio::test]
    async fn pending_ack_does_not_hold_the_call_lock() {
        let bridge = TestBridge::start(Arc::new(FakeBackend::default())).await;
        let mut a = bridge.connect("echo-a", true, false).await;
        let mut b = bridge.connect("echo-b", true, false).await;
        let request = bridge.start_call(json!({ "device_id": "echo-b" }));
        let ControlMessage::ProactiveStart { .. } = next_control(&mut b).await else {
            panic!("expected ProactiveStart");
        };

        // Another device gets a fast bridge_busy while the ack is pending.
        send(
            &mut a,
            ControlMessage::Trigger {
                action: TriggerAction::Start,
                source: TriggerSource::Button,
                keyword: None,
            },
        )
        .await;
        match next_control(&mut a).await {
            ControlMessage::Error { code, .. } => assert_eq!(code, "bridge_busy"),
            other => panic!("expected bridge_busy, got {other:?}"),
        }

        // A stop cancels the pending call at once.
        let stop = tokio::time::timeout(Duration::from_secs(2), bridge.stop_call())
            .await
            .expect("stop must not wait for the ack");
        assert_eq!(stop["status"], "stopped");
        let (status, body) = tokio::time::timeout(Duration::from_secs(2), request)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (status, body["error"].as_str()),
            (409, Some("call_cancelled"))
        );
        expect_state(&mut b, SessionState::Idle).await;
        expect_silent(&mut b).await;
        assert_eq!(in_call(&bridge.get_devices().await, "echo-b"), Some(false));
        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn refused_proactive_call_sends_no_idle() {
        let bridge = TestBridge::start(Arc::new(FakeBackend::default())).await;
        let mut b = bridge.connect("echo-b", true, false).await;
        let request = bridge.start_call(json!({ "device_id": "echo-b" }));
        let ControlMessage::ProactiveStart { call_id } = next_control(&mut b).await else {
            panic!("expected ProactiveStart");
        };
        send(
            &mut b,
            ControlMessage::ProactiveAck {
                call_id,
                accepted: false,
                reason: Some("busy".into()),
            },
        )
        .await;
        let (status, body) = request.await.unwrap();
        assert_eq!(
            (status, body["error"].as_str()),
            (403, Some("device_rejected"))
        );
        expect_silent(&mut b).await;
        assert_eq!(in_call(&bridge.get_devices().await, "echo-b"), Some(false));
        bridge.shutdown().await;
    }

    fn local_start() -> ControlMessage {
        ControlMessage::Trigger {
            action: TriggerAction::Start,
            source: TriggerSource::WakeWord,
            keyword: None,
        }
    }

    async fn refuse_proactive_start(ws: &mut Satellite, call_id: u64) {
        send(
            ws,
            ControlMessage::ProactiveAck {
                call_id,
                accepted: false,
                reason: Some("chime_failed".into()),
            },
        )
        .await;
    }

    #[tokio::test]
    async fn local_start_during_pending_proactive_start_survives_refusal() {
        let backend = Arc::new(FakeBackend::default());
        let bridge = TestBridge::start(Arc::clone(&backend)).await;
        let mut b = bridge.connect("echo-b", true, false).await;
        let request = bridge.start_call(json!({ "device_id": "echo-b" }));
        let ControlMessage::ProactiveStart { call_id } = next_control(&mut b).await else {
            panic!("expected ProactiveStart");
        };

        // The wake word fires while the bridge still waits for the ack.
        send(&mut b, local_start()).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        refuse_proactive_start(&mut b, call_id).await;

        let (status, body) = request.await.unwrap();
        assert_eq!(
            (status, body["error"].as_str()),
            (403, Some("device_rejected"))
        );
        expect_state(&mut b, SessionState::Connecting).await;
        expect_state(&mut b, SessionState::Listening).await;
        assert!(backend.call_active.load(AtomicOrdering::SeqCst));
        assert_eq!(in_call(&bridge.get_devices().await, "echo-b"), Some(true));
        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn local_start_right_after_a_refusal_starts() {
        let backend = Arc::new(FakeBackend::default());
        let bridge = TestBridge::start(Arc::clone(&backend)).await;
        let mut b = bridge.connect("echo-b", true, false).await;
        let request = bridge.start_call(json!({ "device_id": "echo-b" }));
        let ControlMessage::ProactiveStart { call_id } = next_control(&mut b).await else {
            panic!("expected ProactiveStart");
        };

        refuse_proactive_start(&mut b, call_id).await;
        send(&mut b, local_start()).await;

        let (status, _) = request.await.unwrap();
        assert_eq!(status, 403);
        expect_state(&mut b, SessionState::Connecting).await;
        expect_state(&mut b, SessionState::Listening).await;
        assert!(backend.call_active.load(AtomicOrdering::SeqCst));
        assert_eq!(in_call(&bridge.get_devices().await, "echo-b"), Some(true));
        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn stop_during_pending_proactive_start_drops_a_held_local_start() {
        let backend = Arc::new(FakeBackend::default());
        let bridge = TestBridge::start(Arc::clone(&backend)).await;
        let mut b = bridge.connect("echo-b", true, false).await;
        let request = bridge.start_call(json!({ "device_id": "echo-b" }));
        let ControlMessage::ProactiveStart { .. } = next_control(&mut b).await else {
            panic!("expected ProactiveStart");
        };

        send(&mut b, local_start()).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(bridge.stop_call().await["status"], "stopped");

        let (status, body) = request.await.unwrap();
        assert_eq!(
            (status, body["error"].as_str()),
            (409, Some("call_cancelled"))
        );
        expect_state(&mut b, SessionState::Idle).await;
        expect_silent(&mut b).await;
        assert!(!backend.call_active.load(AtomicOrdering::SeqCst));
        assert_eq!(in_call(&bridge.get_devices().await, "echo-b"), Some(false));
        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn local_start_during_accepted_proactive_start_is_a_no_op() {
        let bridge = TestBridge::start(Arc::new(FakeBackend::default())).await;
        let mut b = bridge.connect("echo-b", true, false).await;
        let request = bridge.start_call(json!({ "device_id": "echo-b" }));
        let ControlMessage::ProactiveStart { call_id } = next_control(&mut b).await else {
            panic!("expected ProactiveStart");
        };

        send(&mut b, local_start()).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        send(
            &mut b,
            ControlMessage::ProactiveAck {
                call_id,
                accepted: true,
                reason: None,
            },
        )
        .await;

        let (status, _) = request.await.unwrap();
        assert_eq!(status, 200);
        expect_state(&mut b, SessionState::Connecting).await;
        expect_state(&mut b, SessionState::Listening).await;
        expect_silent(&mut b).await;
        assert_eq!(in_call(&bridge.get_devices().await, "echo-b"), Some(true));
        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn ack_timeout_disconnects_the_satellite() {
        let bridge = TestBridge::serve(
            BridgeServer::new(
                AppConfig::default(),
                TOKEN.to_string(),
                Arc::new(FakeBackend::default()),
            )
            .with_api_token(Some(API_TOKEN.to_string()))
            .with_ack_timeout(Duration::from_millis(200)),
        )
        .await;
        let mut b = bridge.connect("echo-b", true, false).await;
        let request = bridge.start_call(json!({ "device_id": "echo-b" }));
        let ControlMessage::ProactiveStart { .. } = next_control(&mut b).await else {
            panic!("expected ProactiveStart");
        };
        let (status, body) = request.await.unwrap();
        assert_eq!(
            (
                status,
                body["message"].as_str().map(|m| m.contains("ack_timeout"))
            ),
            (403, Some(true))
        );
        assert_eq!(in_call(&bridge.get_devices().await, "echo-b"), None);
        bridge.shutdown().await;
    }

    #[tokio::test]
    async fn stop_trigger_during_another_stop_starts_nothing() {
        let backend = Arc::new(FakeBackend {
            gate_stop: true,
            ..FakeBackend::default()
        });
        let bridge = Arc::new(TestBridge::start(Arc::clone(&backend)).await);
        let mut ws = bridge.connect("echo", true, false).await;
        send(
            &mut ws,
            ControlMessage::Trigger {
                action: TriggerAction::Start,
                source: TriggerSource::Button,
                keyword: None,
            },
        )
        .await;
        expect_state(&mut ws, SessionState::Connecting).await;
        expect_state(&mut ws, SessionState::Listening).await;

        let http_stop = tokio::spawn({
            let bridge = Arc::clone(&bridge);
            async move { bridge.stop_call().await }
        });
        backend.stop_entered.notified().await;
        send(
            &mut ws,
            ControlMessage::Trigger {
                action: TriggerAction::Stop,
                source: TriggerSource::Button,
                keyword: None,
            },
        )
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        backend.stop_release.notify_one();
        assert_eq!(http_stop.await.unwrap()["status"], "stopped");
        expect_downlink(&mut ws).await;
        expect_state(&mut ws, SessionState::Idle).await;
        expect_silent(&mut ws).await;
        assert!(!backend.call_active.load(AtomicOrdering::SeqCst));
    }

    #[tokio::test]
    async fn bridge_server_auth_handshake_trigger_and_audio_roundtrip() {
        let mut cfg = AppConfig::default();
        cfg.bridge.host = "127.0.0.1".to_string();
        cfg.bridge.port = 0;

        let token = "test-secret-token-12345".to_string();
        let backend = Arc::new(FakeBackend::default());
        let server = BridgeServer::new(
            cfg,
            token.clone(),
            Arc::clone(&backend) as Arc<dyn VoiceBackend>,
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("ws://{addr}/ws");

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let server_task = tokio::spawn(async move {
            server
                .run_with_listener(listener, async {
                    let _ = shutdown_rx.await;
                })
                .await
                .unwrap();
        });

        // 1. Missing Authorization header -> HTTP 401.
        let unauth_err = connect_async(&url)
            .await
            .expect_err("missing auth must fail");
        match unauth_err {
            tokio_tungstenite::tungstenite::Error::Http(resp) => {
                assert_eq!(resp.status(), http::StatusCode::UNAUTHORIZED);
            }
            other => panic!("expected HTTP 401 error, got {other:?}"),
        }

        // 2. Wrong Bearer token -> HTTP 401.
        let mut bad_req = url.as_str().into_client_request().unwrap();
        bad_req.headers_mut().insert(
            http::header::AUTHORIZATION,
            http::HeaderValue::from_static("Bearer wrong-token"),
        );
        let bad_err = connect_async(bad_req)
            .await
            .expect_err("wrong auth must fail");
        match bad_err {
            tokio_tungstenite::tungstenite::Error::Http(resp) => {
                assert_eq!(resp.status(), http::StatusCode::UNAUTHORIZED);
            }
            other => panic!("expected HTTP 401 error, got {other:?}"),
        }

        // 3. Valid Bearer token handshake.
        let mut req = url.as_str().into_client_request().unwrap();
        req.headers_mut().insert(
            http::header::AUTHORIZATION,
            http::HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
        );
        let (mut ws, _) = connect_async(req).await.expect("valid token must connect");

        let hello = ControlMessage::Hello {
            protocol_version: PROTOCOL_VERSION,
            device_id: "echo-test".to_string(),
            muted: false,
            audio_format: AudioFormat::default(),
            allow_server_initiated_calls: false,
        };
        ws.send(Message::Text(hello.to_json().unwrap().into()))
            .await
            .unwrap();

        let welcome_raw = match ws.next().await.unwrap().unwrap() {
            Message::Text(t) => t,
            other => panic!("expected Welcome text frame, got {other:?}"),
        };
        match ControlMessage::from_json(&welcome_raw).unwrap() {
            ControlMessage::Welcome {
                protocol_version,
                backend: bname,
                session_state,
                ..
            } => {
                assert_eq!(protocol_version, PROTOCOL_VERSION);
                assert_eq!(bname, "fake-backend");
                assert_eq!(session_state, SessionState::Idle);
            }
            other => panic!("expected Welcome, got {other:?}"),
        }

        // 4. Ping -> Pong.
        ws.send(Message::Text(
            ControlMessage::Ping { ts: 42.5 }.to_json().unwrap().into(),
        ))
        .await
        .unwrap();
        let pong_raw = match ws.next().await.unwrap().unwrap() {
            Message::Text(t) => t,
            other => panic!("expected Pong text frame, got {other:?}"),
        };
        assert_eq!(
            ControlMessage::from_json(&pong_raw).unwrap(),
            ControlMessage::Pong { ts: 42.5 }
        );

        // 5. Trigger Start -> Connecting + Listening.
        ws.send(Message::Text(
            ControlMessage::Trigger {
                action: TriggerAction::Start,
                source: TriggerSource::Button,
                keyword: None,
            }
            .to_json()
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

        let mut saw_listening = false;
        for _ in 0..4 {
            let msg = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            if let Message::Text(t) = msg
                && let Ok(ControlMessage::State { state, .. }) = ControlMessage::from_json(&t)
                && state == SessionState::Listening
            {
                saw_listening = true;
                break;
            }
        }
        assert!(
            saw_listening,
            "expected Listening state after Trigger Start"
        );

        // 6. Binary uplink PCM -> echoed back as Downlink PCM frame.
        let payload = vec![0x11u8, 0x22, 0x33, 0x44, 0x55, 0x66];
        let uplink = AudioFrame {
            kind: AudioFrameKind::Uplink,
            seq: 7,
            pcm: payload.clone(),
        };
        ws.send(Message::Binary(uplink.encode().into()))
            .await
            .unwrap();

        let downlink_bytes = match tokio::time::timeout(Duration::from_secs(2), ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            Message::Binary(b) => b,
            other => panic!("expected binary downlink PCM, got {other:?}"),
        };
        let decoded = AudioFrame::decode(&downlink_bytes).unwrap();
        assert_eq!(decoded.kind, AudioFrameKind::Downlink);
        assert_eq!(decoded.pcm, payload);

        // 7. Trigger Stop -> Idle.
        ws.send(Message::Text(
            ControlMessage::Trigger {
                action: TriggerAction::Stop,
                source: TriggerSource::Button,
                keyword: None,
            }
            .to_json()
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

        let stop_msg = tokio::time::timeout(Duration::from_secs(2), ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        match stop_msg {
            Message::Text(t) => match ControlMessage::from_json(&t).unwrap() {
                ControlMessage::State { state, .. } => assert_eq!(state, SessionState::Idle),
                other => panic!("expected Idle state, got {other:?}"),
            },
            other => panic!("expected text State frame, got {other:?}"),
        }

        let _ = ws.close(None).await;
        let _ = shutdown_tx.send(());
        server_task.await.unwrap();
    }
    #[tokio::test]
    async fn bridge_routes_triggers_by_wake_word_keyword() {
        let mut cfg = AppConfig::default();
        cfg.bridge.host = "127.0.0.1".to_string();
        cfg.bridge.port = 0;
        cfg.bridge.backend = BackendKind::ChatgptDotCall;
        cfg.bridge
            .routes
            .insert("hey_dot".to_string(), BackendKind::ChatgptDotCall);
        cfg.bridge
            .routes
            .insert("hey_muse".to_string(), BackendKind::MuseGadgetCall);

        let dot_backend = Arc::new(FakeBackend::default());
        let muse_backend = Arc::new(FakeBackend::default());
        let mut backends: HashMap<BackendKind, Arc<dyn VoiceBackend>> = HashMap::new();
        backends.insert(BackendKind::ChatgptDotCall, dot_backend.clone());
        backends.insert(BackendKind::MuseGadgetCall, muse_backend.clone());

        let server = BridgeServer::new_routed(cfg, TOKEN.to_string(), backends);
        let bridge = TestBridge::serve(server).await;
        let mut ws = bridge.connect("keyword-test", false, false).await;
        send(
            &mut ws,
            ControlMessage::Trigger {
                action: TriggerAction::Start,
                source: TriggerSource::WakeWord,
                keyword: Some("hey_muse".into()),
            },
        )
        .await;
        expect_state(&mut ws, SessionState::Connecting).await;
        expect_state(&mut ws, SessionState::Listening).await;
        assert!(muse_backend.call_active.load(AtomicOrdering::SeqCst));
        assert!(!dot_backend.call_active.load(AtomicOrdering::SeqCst));

        send(
            &mut ws,
            ControlMessage::Trigger {
                action: TriggerAction::Toggle,
                source: TriggerSource::Button,
                keyword: None,
            },
        )
        .await;
        expect_state(&mut ws, SessionState::Idle).await;
        assert!(!muse_backend.call_active.load(AtomicOrdering::SeqCst));
        bridge.shutdown().await;
    }
}
