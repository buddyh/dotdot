use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use rand::Rng;
use tokio::io::AsyncReadExt;
use tokio::net::UnixStream;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tracing::{debug, info, warn};

use crate::config::AppConfig;
use crate::protocol::{
    AudioFormat, AudioFrame, AudioFrameKind, ControlMessage, DEFAULT_FRAME_BYTES, PROTOCOL_VERSION,
    SessionState, TriggerAction, TriggerSource,
};
use crate::satellite::hardware::{
    ActionButtonWatcher, EarconPlayer, MuteWatcher, RingController, SpeakerPlayback,
};
use crate::satellite::jitter::{AudioJitterBuffer, DEFAULT_MAX_FRAMES, DEFAULT_PREFILL_FRAMES};
use crate::satellite::wakeword::start_wake_word_worker;

const BACKOFF_INITIAL_MS: u64 = 1_000;
const BACKOFF_MAX_MS: u64 = 30_000;
const HEALTHY_SESSION_RESET: Duration = Duration::from_secs(30);
const PING_INTERVAL: Duration = Duration::from_secs(20);
const READ_LIVENESS_TIMEOUT: Duration = Duration::from_secs(55);
/// Window after a local button/wake-word trigger during which the satellite permits opening `call.sock`.
const LOCAL_TRIGGER_ARM_WINDOW: Duration = Duration::from_secs(30);
/// Local safety cap on continuous uplink capture independent of bridge watchdogs.
const LOCAL_MAX_CALL_DURATION: Duration = Duration::from_secs(1800);
/// Deadline for the proactive chime and ack, kept inside the bridge's ack timeout so the
/// satellite never accepts a call the bridge has already given up on.
const PROACTIVE_ACK_DEADLINE: Duration = Duration::from_secs(10);
const _: () =
    assert!(PROACTIVE_ACK_DEADLINE.as_millis() < crate::protocol::HANDSHAKE_TIMEOUT.as_millis());

enum PlaybackCommand {
    Pcm(Vec<u8>),
    Stop,
}

pub struct SatelliteDaemon {
    config: AppConfig,
    token: String,
}

impl SatelliteDaemon {
    pub fn new(config: AppConfig, token: String) -> Self {
        Self { config, token }
    }

    pub async fn run(self, mut shutdown: watch::Receiver<bool>) -> Result<()> {
        let sat = &self.config.satellite;
        let ring = RingController::new(&sat.ring_control_fifo);
        let earcon = EarconPlayer::new(&sat.pipewire_runtime_dir, sat.play_earcons);
        let mute_watcher = MuteWatcher::new(&sat.mute_state_file);

        let initial_muted = mute_watcher.read_muted();
        let is_muted = Arc::new(AtomicBool::new(initial_muted));
        let is_call_active = Arc::new(AtomicBool::new(false));

        let (mute_tx, mut mute_rx) = watch::channel(initial_muted);
        let mute_task = mute_watcher.spawn(is_muted.clone(), mute_tx, shutdown.clone());

        let (button_tx, mut button_rx) = mpsc::channel::<()>(16);
        let button_task = if sat.enable_action_button {
            Some(
                ActionButtonWatcher::new(&sat.action_button_device_name, sat.action_button_keycode)
                    .spawn(button_tx, shutdown.clone()),
            )
        } else {
            None
        };

        let (wake_tx, mut wake_rx) = mpsc::channel::<String>(16);
        let wake_handle = if sat.enable_wake_word {
            start_wake_word_worker(sat, is_muted.clone(), is_call_active.clone(), wake_tx)
        } else {
            None
        };

        // PipeWire paces speaker playback after the initial jitter buffer fills.
        let (playback_tx, playback_rx) = mpsc::channel::<PlaybackCommand>(32);
        let playback_task = spawn_playback_task(
            sat.pipewire_runtime_dir.clone(),
            self.config.pipewire.sample_rate,
            self.config.pipewire.channels,
            playback_rx,
            shutdown.clone(),
        );

        let mut backoff_ms = BACKOFF_INITIAL_MS;

        loop {
            if *shutdown.borrow() {
                break;
            }

            let session_started = Instant::now();
            let connect_res = self
                .run_connection(
                    &ring,
                    &earcon,
                    &playback_tx,
                    &is_muted,
                    &is_call_active,
                    &mut mute_rx,
                    &mut button_rx,
                    &mut wake_rx,
                    &mut shutdown,
                )
                .await;

            // Always drop active-call state, stop playback, and clear ring on disconnect.
            is_call_active.store(false, Ordering::Release);
            let _ = playback_tx.try_send(PlaybackCommand::Stop);
            let _ = ring.clear();

            if *shutdown.borrow() {
                break;
            }

            if session_started.elapsed() >= HEALTHY_SESSION_RESET {
                backoff_ms = BACKOFF_INITIAL_MS;
            }

            match connect_res {
                Ok(()) => {
                    backoff_ms = BACKOFF_INITIAL_MS;
                }
                Err(err) => {
                    warn!(%err, "Bridge connection lost");
                }
            }

            let jitter: u64 = rand::rng().random_range(0..=500);
            let sleep_for = Duration::from_millis(backoff_ms + jitter);
            info!(
                delay_ms = sleep_for.as_millis() as u64,
                "Reconnecting to bridge"
            );
            tokio::select! {
                _ = tokio::time::sleep(sleep_for) => {}
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
            }
            backoff_ms = (backoff_ms * 2).min(BACKOFF_MAX_MS);
        }

        if let Some(handle) = wake_handle {
            handle.stop();
        }
        mute_task.abort();
        if let Some(t) = button_task {
            t.abort();
        }
        let _ = playback_tx.try_send(PlaybackCommand::Stop);
        playback_task.abort();
        let _ = ring.clear();
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_connection(
        &self,
        ring: &RingController,
        earcon: &EarconPlayer,
        playback_tx: &mpsc::Sender<PlaybackCommand>,
        is_muted: &Arc<AtomicBool>,
        is_call_active: &Arc<AtomicBool>,
        mute_rx: &mut watch::Receiver<bool>,
        button_rx: &mut mpsc::Receiver<()>,
        wake_rx: &mut mpsc::Receiver<String>,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let sat = &self.config.satellite;
        let mut request = sat.bridge_url.as_str().into_client_request()?;
        request.headers_mut().insert(
            http::header::AUTHORIZATION,
            format!("Bearer {}", self.token).parse()?,
        );

        let (ws_stream, _) =
            tokio::time::timeout(crate::protocol::HANDSHAKE_TIMEOUT, connect_async(request))
                .await
                .map_err(|_| anyhow::anyhow!("timed out connecting to {}", sat.bridge_url))??;

        // Discard any wake-word or button presses queued while disconnected so stale triggers
        // can never silently open the microphone upon reconnect.
        while button_rx.try_recv().is_ok() {}
        while wake_rx.try_recv().is_ok() {}
        // Sync mute watch receiver to current value before entering select loop.
        let _ = mute_rx.borrow_and_update();

        let (mut ws_sink, mut ws_source) = ws_stream.split();

        let hello = ControlMessage::Hello {
            protocol_version: PROTOCOL_VERSION,
            device_id: sat.device_id.clone(),
            muted: is_muted.load(Ordering::Acquire),
            audio_format: AudioFormat {
                encoding: "pcm_s16le".to_string(),
                sample_rate: self.config.pipewire.sample_rate,
                channels: self.config.pipewire.channels,
                frame_ms: self.config.pipewire.frame_ms,
            },
            allow_server_initiated_calls: sat.allow_server_initiated_calls,
        };
        ws_sink.send(Message::Text(hello.to_json()?.into())).await?;

        let mut session_state = SessionState::Idle;
        let mut local_trigger_armed_until: Option<Instant> = None;
        let mut local_call_started_at: Option<Instant> = None;
        let mut uplink_task: Option<JoinHandle<()>> = None;
        let (uplink_tx, mut uplink_rx) = mpsc::channel::<Vec<u8>>(64);
        let mut uplink_seq: u32 = 0;
        let mut last_rx_at = Instant::now();
        let mut ping_ticker = tokio::time::interval(PING_INTERVAL);
        ping_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        ping_ticker.tick().await;

        let frame_bytes = self.config.pipewire.frame_bytes().max(DEFAULT_FRAME_BYTES);
        let call_sock_path = sat.call_mic_sock.clone();
        let mute_file = MuteWatcher::new(&sat.mute_state_file);
        // Set while a server-initiated call owns the session; its capture needs a fresh unmute.
        let mut remote_call = false;

        let result: Result<()> = loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break Ok(());
                    }
                }
                _ = ping_ticker.tick() => {
                    if last_rx_at.elapsed() >= READ_LIVENESS_TIMEOUT {
                        break Err(anyhow::anyhow!("bridge connection timed out (no frames received for {}s)", READ_LIVENESS_TIMEOUT.as_secs()));
                    }
                    if let Some(started) = local_call_started_at
                        && started.elapsed() >= LOCAL_MAX_CALL_DURATION
                    {
                        warn!("Local maximum call duration reached; stopping uplink and sending stop trigger");
                        local_call_started_at = None;
                        local_trigger_armed_until = None;
                        stop_uplink_capture(&mut uplink_task);
                        let stop = ControlMessage::Trigger {
                            action: TriggerAction::Stop,
                            source: TriggerSource::Button,
                            keyword: None,
                        };
                        let _ = ws_sink.send(Message::Text(stop.to_json()?.into())).await;
                    }
                    let ts = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_secs_f64())
                        .unwrap_or(0.0);
                    let ping = ControlMessage::Ping { ts };
                    if let Err(err) = ws_sink.send(Message::Text(ping.to_json()?.into())).await {
                        break Err(err.into());
                    }
                }
                Ok(()) = mute_rx.changed() => {
                    let muted = *mute_rx.borrow_and_update();
                    info!(muted, "Hardware mute changed");
                    let _ = ring.sync_state(session_state, muted);
                    if muted {
                        stop_uplink_capture(&mut uplink_task);
                    } else if session_state.is_active()
                        && local_call_started_at.is_some()
                        && uplink_task.is_none()
                        && (!remote_call || remote_mute_refusal(is_muted, &mute_file).is_none())
                    {
                        uplink_task = Some(spawn_uplink_capture(
                            call_sock_path.clone(),
                            frame_bytes,
                            is_muted.clone(),
                            uplink_tx.clone(),
                        ));
                    }
                    let msg = ControlMessage::Mute { muted };
                    if let Err(err) = ws_sink.send(Message::Text(msg.to_json()?.into())).await {
                        break Err(err.into());
                    }
                }
                Some(()) = button_rx.recv() => {
                    let now = Instant::now();
                    let in_call = session_state.is_active() || local_call_started_at.is_some();
                    let action = button_action(in_call, local_trigger_armed_until, now);
                    info!(?action, "Action button pressed; sending trigger");
                    local_trigger_armed_until = match action {
                        TriggerAction::Start => Some(now + LOCAL_TRIGGER_ARM_WINDOW),
                        // Cancelling a pending start must keep a late Connecting
                        // from opening the mic.
                        _ => None,
                    };
                    let msg = ControlMessage::Trigger {
                        action,
                        source: TriggerSource::Button,
                        keyword: None,
                    };
                    if let Err(err) = ws_sink.send(Message::Text(msg.to_json()?.into())).await {
                        break Err(err.into());
                    }
                }
                Some(keyword) = wake_rx.recv() => {
                    if is_muted.load(Ordering::Acquire) {
                        debug!(%keyword, "Ignoring wake word while hardware muted");
                        continue;
                    }
                    if session_state.is_active() {
                        debug!(%keyword, "Ignoring wake word during active call");
                        continue;
                    }
                    info!(%keyword, "Wake word detected; sending start trigger");
                    local_trigger_armed_until = Some(Instant::now() + LOCAL_TRIGGER_ARM_WINDOW);
                    let msg = ControlMessage::Trigger {
                        action: TriggerAction::Start,
                        source: TriggerSource::WakeWord,
                        keyword: Some(keyword),
                    };
                    if let Err(err) = ws_sink.send(Message::Text(msg.to_json()?.into())).await {
                        break Err(err.into());
                    }
                }
                Some(pcm) = uplink_rx.recv() => {
                    if !session_state.is_active()
                        || local_call_started_at.is_none()
                        || is_muted.load(Ordering::Acquire)
                    {
                        continue;
                    }
                    uplink_seq = uplink_seq.wrapping_add(1);
                    let frame = AudioFrame {
                        kind: AudioFrameKind::Uplink,
                        seq: uplink_seq,
                        pcm,
                    };
                    if let Err(err) = ws_sink.send(Message::Binary(frame.encode().into())).await {
                        break Err(err.into());
                    }
                }
                maybe_msg = ws_source.next() => {
                    let Some(msg_res) = maybe_msg else {
                        break Ok(());
                    };
                    let msg = match msg_res {
                        Ok(m) => m,
                        Err(err) => break Err(err.into()),
                    };
                    last_rx_at = Instant::now();
                    match msg {
                        Message::Text(text) => {
                            match ControlMessage::from_json(&text) {
                                Ok(ControlMessage::Welcome { backend, session_state: st, .. }) => {
                                    info!(
                                        url = %sat.bridge_url,
                                        %backend,
                                        state = st.as_str(),
                                        muted = is_muted.load(Ordering::Acquire),
                                        "Connected to bridge"
                                    );
                                    update_session_state(
                                        &mut session_state,
                                        st,
                                        None,
                                        &mut local_trigger_armed_until,
                                        &mut local_call_started_at,
                                        is_muted,
                                        is_call_active,
                                        ring,
                                        playback_tx,
                                        &mut uplink_task,
                                        &call_sock_path,
                                        frame_bytes,
                                        &uplink_tx,
                                        &mut remote_call,
                                        &mute_file,
                                    );
                                }
                                Ok(ControlMessage::State { state, reason }) => {
                                    update_session_state(
                                        &mut session_state,
                                        state,
                                        reason.as_deref(),
                                        &mut local_trigger_armed_until,
                                        &mut local_call_started_at,
                                        is_muted,
                                        is_call_active,
                                        ring,
                                        playback_tx,
                                        &mut uplink_task,
                                        &call_sock_path,
                                        frame_bytes,
                                        &uplink_tx,
                                        &mut remote_call,
                                        &mute_file,
                                    );
                                }
                                Ok(ControlMessage::Earcon { name }) => {
                                    earcon.play(&name);
                                }
                                Ok(ControlMessage::ProactiveStart { call_id }) => {
                                    let in_call = session_state.is_active() || local_call_started_at.is_some();
                                    let ack = match answer_proactive_start(&self.config, in_call, ring, earcon, is_muted, frame_bytes, &uplink_tx, mute_rx, button_rx, shutdown).await {
                                        Ok(capture) => {
                                            is_call_active.store(true, Ordering::Release);
                                            session_state = SessionState::Connecting;
                                            info!(call_id, "Accepted server-initiated call");
                                            local_call_started_at = Some(Instant::now());
                                            remote_call = true;
                                            uplink_task = Some(capture);
                                            ControlMessage::ProactiveAck { call_id, accepted: true, reason: None }
                                        }
                                        Err(reason) => {
                                            warn!(call_id, reason, "Refused server-initiated call; keeping mic closed");
                                            ControlMessage::ProactiveAck { call_id, accepted: false, reason: Some(reason.to_string()) }
                                        }
                                    };
                                    if let Err(err) = ws_sink.send(Message::Text(ack.to_json()?.into())).await {
                                        break Err(err.into());
                                    }
                                }
                                Ok(ControlMessage::Ping { ts }) => {
                                    let pong = ControlMessage::Pong { ts };
                                    if let Err(err) = ws_sink.send(Message::Text(pong.to_json()?.into())).await {
                                        break Err(err.into());
                                    }
                                }
                                Ok(ControlMessage::Pong { .. }) => {}
                                Ok(ControlMessage::Error { code, message }) => {
                                    warn!(%code, %message, "Bridge reported error");
                                    let _ = ring.sync_state(
                                        SessionState::Error,
                                        is_muted.load(Ordering::Acquire),
                                    );
                                }
                                Ok(_) => {}
                                Err(err) => {
                                    warn!(%err, "Malformed JSON control message from bridge");
                                }
                            }
                        }
                        Message::Binary(bytes) => {
                            if !session_state.is_active() {
                                continue;
                            }
                            match AudioFrame::decode(&bytes) {
                                Ok(frame) if frame.kind == AudioFrameKind::Downlink => {
                                    let _ = playback_tx.try_send(PlaybackCommand::Pcm(frame.pcm));
                                }
                                Ok(_) => {}
                                Err(err) => {
                                    debug!(%err, "Ignoring invalid binary frame");
                                }
                            }
                        }
                        Message::Close(_) => break Ok(()),
                        _ => {}
                    }
                }
            }
        };

        stop_uplink_capture(&mut uplink_task);
        let _ = playback_tx.try_send(PlaybackCommand::Stop);
        result
    }
}

/// Accepts a server-initiated call without going deaf to the room: a mute change or an action
/// button press during the chime refuses the call, and shutdown abandons it. Dropping the
/// acceptance kills the chime player.
#[allow(clippy::too_many_arguments)]
async fn answer_proactive_start(
    config: &AppConfig,
    in_call: bool,
    ring: &RingController,
    earcon: &EarconPlayer,
    is_muted: &Arc<AtomicBool>,
    frame_bytes: usize,
    uplink_tx: &mpsc::Sender<Vec<u8>>,
    mute_rx: &watch::Receiver<bool>,
    button_rx: &mut mpsc::Receiver<()>,
    shutdown: &watch::Receiver<bool>,
) -> Result<JoinHandle<()>, &'static str> {
    // Clones leave the mute change and shutdown for the main loop to handle as usual.
    let mut mute_rx = mute_rx.clone();
    let mut shutdown = shutdown.clone();
    tokio::select! {
        accepted = accept_proactive_start(config, in_call, ring, earcon, is_muted, frame_bytes, uplink_tx) => accepted,
        Ok(()) = mute_rx.changed() => Err("muted"),
        Some(()) = button_rx.recv() => Err("declined"),
        _ = async { let _ = shutdown.wait_for(|stop| *stop).await; } => Err("shutting_down"),
    }
}

/// Say what the button means from this Dot's side. A Toggle could start a new
/// call if it reached the bridge just after another stop ended this one. A
/// start still waiting for the bridge counts as a call, so a second press
/// cancels it.
fn button_action(in_call: bool, armed_until: Option<Instant>, now: Instant) -> TriggerAction {
    if in_call || armed_until.is_some_and(|until| now <= until) {
        TriggerAction::Stop
    } else {
        TriggerAction::Start
    }
}

async fn accept_proactive_start(
    config: &AppConfig,
    in_call: bool,
    ring: &RingController,
    earcon: &EarconPlayer,
    is_muted: &Arc<AtomicBool>,
    frame_bytes: usize,
    uplink_tx: &mpsc::Sender<Vec<u8>>,
) -> Result<JoinHandle<()>, &'static str> {
    let sat = &config.satellite;
    if !sat.allow_server_initiated_calls {
        return Err("opted_out");
    }
    if in_call {
        return Err("busy");
    }
    let mute_file = MuteWatcher::new(&sat.mute_state_file);
    if let Some(reason) = remote_mute_refusal(is_muted, &mute_file) {
        return Err(reason);
    }
    let mut speaker = SpeakerPlayback::new(
        &sat.pipewire_runtime_dir,
        config.pipewire.sample_rate,
        config.pipewire.channels,
    );
    let chime = earcon.play_proactive_chime(
        &sat.proactive_earcon,
        &mut speaker,
        config.pipewire.sample_rate,
        config.pipewire.channels,
    );
    let playback = tokio::time::timeout(PROACTIVE_ACK_DEADLINE, chime).await;
    if !matches!(playback, Ok(Ok(()))) {
        warn!(?playback, "Proactive call chime failed");
        speaker.stop().await;
        return Err("chime_failed");
    }
    if let Some(reason) = remote_mute_refusal(is_muted, &mute_file) {
        return Err(reason);
    }
    // The ring is the only visible sign that a remote call holds the mic open.
    match ring.sync_state(SessionState::Connecting, is_muted.load(Ordering::Acquire)) {
        Ok(true) => {}
        indicator => {
            warn!(?indicator, "Failed to show proactive call on LED ring");
            return Err("indicator_failed");
        }
    }
    Ok(spawn_uplink_capture(
        sat.call_mic_sock.clone(),
        frame_bytes,
        is_muted.clone(),
        uplink_tx.clone(),
    ))
}

/// Server-initiated capture needs an explicit, fresh unmuted reading. The dev fallback that
/// treats a missing mute directory as unmuted only applies to locally triggered calls.
fn remote_mute_refusal(is_muted: &AtomicBool, mute_file: &MuteWatcher) -> Option<&'static str> {
    if is_muted.load(Ordering::Acquire) {
        return Some("muted");
    }
    match mute_file.read_muted_opt() {
        Some(false) => None,
        Some(true) => Some("muted"),
        None => Some("mute_unknown"),
    }
}

#[allow(clippy::too_many_arguments)]
fn update_session_state(
    current: &mut SessionState,
    next: SessionState,
    reason: Option<&str>,
    local_trigger_armed_until: &mut Option<Instant>,
    local_call_started_at: &mut Option<Instant>,
    is_muted: &Arc<AtomicBool>,
    is_call_active: &Arc<AtomicBool>,
    ring: &RingController,
    playback_tx: &mpsc::Sender<PlaybackCommand>,
    uplink_task: &mut Option<JoinHandle<()>>,
    call_sock_path: &str,
    frame_bytes: usize,
    uplink_tx: &mpsc::Sender<Vec<u8>>,
    remote_call: &mut bool,
    mute_file: &MuteWatcher,
) {
    if *current != next {
        info!(
            from = current.as_str(),
            to = next.as_str(),
            reason = reason.unwrap_or(""),
            "Session state transition"
        );
    }
    *current = next;
    let active = next.is_active();
    is_call_active.store(active, Ordering::Release);

    // Clear our call layers while muted; Nura owns the separate red mute layer.
    let _ = ring.sync_state(next, is_muted.load(Ordering::Acquire));

    if active {
        // Privacy invariant: only permit opening `call.sock` if a local Action button or
        // on-device wake word armed this call (or the call is already locally authorized).
        let locally_authorized = local_call_started_at.is_some()
            || local_trigger_armed_until.is_some_and(|until| Instant::now() <= until);
        if locally_authorized {
            if local_call_started_at.is_none() {
                *local_call_started_at = Some(Instant::now());
            }
            let may_capture = if *remote_call {
                remote_mute_refusal(is_muted, mute_file).is_none()
            } else {
                !is_muted.load(Ordering::Acquire)
            };
            if may_capture && uplink_task.is_none() {
                *uplink_task = Some(spawn_uplink_capture(
                    call_sock_path.to_string(),
                    frame_bytes,
                    is_muted.clone(),
                    uplink_tx.clone(),
                ));
            }
        } else {
            warn!(
                state = next.as_str(),
                "Ignoring unsolicited active bridge state without local trigger; keeping mic closed"
            );
        }
    } else {
        *local_call_started_at = None;
        *local_trigger_armed_until = None;
        *remote_call = false;
        stop_uplink_capture(uplink_task);
        let _ = playback_tx.try_send(PlaybackCommand::Stop);
    }
}

fn spawn_playback_task(
    pipewire_runtime_dir: String,
    sample_rate: u32,
    channels: u16,
    mut rx: mpsc::Receiver<PlaybackCommand>,
    mut shutdown: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut speaker = SpeakerPlayback::new(pipewire_runtime_dir, sample_rate, channels);
        let mut jitter = AudioJitterBuffer::new(DEFAULT_PREFILL_FRAMES, DEFAULT_MAX_FRAMES);
        // After prefilling on stream start (or after an idle gap > 250ms), drain
        // frames directly into pw-cat so PipeWire's own hardware clock paces
        // playback smoothly without fighting a second 20ms software timer.
        const PREFILL_TIMEOUT: Duration = Duration::from_millis(80);
        const IDLE_REARM_GAP: Duration = Duration::from_millis(250);
        let mut streaming = false;
        let mut last_write = Instant::now();

        loop {
            let cmd = if !streaming && !jitter.is_empty() {
                tokio::select! {
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                        continue;
                    }
                    maybe_cmd = rx.recv() => {
                        match maybe_cmd {
                            Some(c) => Some(c),
                            None => break,
                        }
                    }
                    _ = tokio::time::sleep(PREFILL_TIMEOUT) => {
                        // Release short bursts (e.g. tail of an utterance) without stalling.
                        streaming = true;
                        None
                    }
                }
            } else {
                tokio::select! {
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                        continue;
                    }
                    maybe_cmd = rx.recv() => {
                        match maybe_cmd {
                            Some(c) => Some(c),
                            None => break,
                        }
                    }
                }
            };

            if let Some(cmd) = cmd {
                match cmd {
                    PlaybackCommand::Pcm(pcm) => {
                        if streaming && last_write.elapsed() >= IDLE_REARM_GAP {
                            streaming = false;
                            jitter.clear();
                        }
                        jitter.push(pcm);
                        if jitter.is_primed() {
                            streaming = true;
                        }
                    }
                    PlaybackCommand::Stop => {
                        streaming = false;
                        jitter.clear();
                        speaker.stop().await;
                        continue;
                    }
                }
            }

            if streaming {
                while let Some(pcm) = jitter.pop_immediate() {
                    if !speaker.is_running()
                        && let Err(err) = speaker.start().await
                    {
                        warn!(%err, "Failed to start speaker playback");
                        streaming = false;
                        jitter.clear();
                        break;
                    }
                    if let Err(err) = speaker.write_pcm(&pcm).await {
                        warn!(%err, "Speaker write failed; restarting playback");
                        speaker.stop().await;
                        streaming = false;
                        jitter.clear();
                        break;
                    }
                    last_write = Instant::now();
                }
            }
        }
        speaker.stop().await;
    })
}

fn stop_uplink_capture(task: &mut Option<JoinHandle<()>>) {
    if let Some(handle) = task.take() {
        handle.abort();
    }
}

fn spawn_uplink_capture(
    sock_path: String,
    frame_bytes: usize,
    is_muted: Arc<AtomicBool>,
    tx: mpsc::Sender<Vec<u8>>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            if is_muted.load(Ordering::Acquire) {
                break;
            }
            match UnixStream::connect(&sock_path).await {
                Ok(mut stream) => {
                    debug!(path = %sock_path, "Opened call.sock uplink capture");
                    let mut buf = vec![0u8; frame_bytes];
                    loop {
                        if is_muted.load(Ordering::Acquire) {
                            return;
                        }
                        match stream.read_exact(&mut buf).await {
                            Ok(_) => {
                                if is_muted.load(Ordering::Acquire) {
                                    return;
                                }
                                if tx.send(buf.clone()).await.is_err() {
                                    return;
                                }
                            }
                            Err(err) => {
                                warn!(%err, path = %sock_path, "call.sock read ended");
                                break;
                            }
                        }
                    }
                }
                Err(err) => {
                    warn!(%err, path = %sock_path, "Failed to connect to call.sock; retrying");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CString;
    use std::fs::OpenOptions;
    use std::io::Read;
    use std::os::unix::fs::OpenOptionsExt;
    use tempfile::TempDir;
    use tempfile::tempdir;
    use tokio::net::UnixListener;

    struct ProactiveFixture {
        dir: TempDir,
        config: AppConfig,
        ring: RingController,
        ring_reader: Option<std::fs::File>,
        call_sock: UnixListener,
    }

    fn proactive_fixture(allow: bool, hardware_muted: bool) -> ProactiveFixture {
        let dir = tempfile::tempdir().unwrap();
        let mut config = AppConfig::default();
        config.satellite.allow_server_initiated_calls = allow;
        config.satellite.mute_state_file = dir.path().join("muted").display().to_string();
        config.satellite.call_mic_sock = dir.path().join("call.sock").display().to_string();
        std::fs::write(
            &config.satellite.mute_state_file,
            if hardware_muted { "1\n" } else { "0\n" },
        )
        .unwrap();
        let call_sock = UnixListener::bind(&config.satellite.call_mic_sock).unwrap();
        let fifo = dir.path().join("ring-control");
        let c_path = CString::new(fifo.to_str().unwrap()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
        let ring_reader = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&fifo)
            .unwrap();
        ProactiveFixture {
            ring: RingController::new(fifo),
            ring_reader: Some(ring_reader),
            dir,
            config,
            call_sock,
        }
    }

    /// A stand-in `biscuit-earcon` whose `--path` resolves to a real file and whose
    /// playback runs the shell snippet `playing`.
    fn earcon_player(fixture: &ProactiveFixture, playing: &str) -> EarconPlayer {
        let chime = fixture.dir.path().join("chime.wav");
        std::fs::write(&chime, b"RIFF").unwrap();
        let player = fixture.dir.path().join("biscuit-earcon");
        crate::satellite::hardware::install_test_script(
            &player,
            &format!(
                "#!/bin/sh\nif [ \"$1\" = --path ]; then echo {}; else {playing}; fi\n",
                chime.display()
            ),
        );
        EarconPlayer::new("", true).with_binary(player)
    }

    async fn answer(
        fixture: &ProactiveFixture,
        playback_exit: u8,
    ) -> Result<JoinHandle<()>, &'static str> {
        answer_playing(fixture, &format!("exit {playback_exit}")).await
    }

    async fn answer_playing(
        fixture: &ProactiveFixture,
        playing: &str,
    ) -> Result<JoinHandle<()>, &'static str> {
        let earcon = earcon_player(fixture, playing);
        let (uplink_tx, _uplink_rx) = mpsc::channel(4);
        let is_muted = Arc::new(AtomicBool::new(false));
        accept_proactive_start(
            &fixture.config,
            false,
            &fixture.ring,
            &earcon,
            &is_muted,
            DEFAULT_FRAME_BYTES,
            &uplink_tx,
        )
        .await
    }

    async fn mic_opened(fixture: &ProactiveFixture) -> bool {
        tokio::time::timeout(Duration::from_millis(300), fixture.call_sock.accept())
            .await
            .is_ok()
    }

    #[tokio::test]
    async fn opted_out_satellite_refuses_and_keeps_mic_closed() {
        let fixture = proactive_fixture(false, false);
        assert_eq!(answer(&fixture, 0).await.err(), Some("opted_out"));
        assert!(!mic_opened(&fixture).await);
    }

    #[tokio::test]
    async fn hardware_muted_satellite_refuses_and_keeps_mic_closed() {
        let fixture = proactive_fixture(true, true);
        assert_eq!(answer(&fixture, 0).await.err(), Some("muted"));
        assert!(!mic_opened(&fixture).await);
    }

    #[tokio::test]
    async fn missing_mute_directory_refuses_and_keeps_mic_closed() {
        let mut fixture = proactive_fixture(true, false);
        fixture.config.satellite.mute_state_file = fixture
            .dir
            .path()
            .join("no-such-dir/muted")
            .display()
            .to_string();
        assert_eq!(answer(&fixture, 0).await.err(), Some("mute_unknown"));
        assert!(!mic_opened(&fixture).await);
    }

    #[tokio::test]
    async fn mute_engaged_during_chime_refuses_and_keeps_mic_closed() {
        let fixture = proactive_fixture(true, false);
        let mute_file = &fixture.config.satellite.mute_state_file;
        let engage_mute = format!("echo 1 > '{mute_file}'");
        assert_eq!(
            answer_playing(&fixture, &engage_mute).await.err(),
            Some("muted")
        );
        assert!(!mic_opened(&fixture).await);
    }

    #[tokio::test]
    async fn remote_capture_does_not_resume_without_fresh_unmute() {
        let dir = tempdir().unwrap();
        let mute_path = dir.path().join("no-such-dir/muted");
        let muted = Arc::new(AtomicBool::new(false));
        let active = Arc::new(AtomicBool::new(true));
        let ring = RingController::new(dir.path().join("ring-control"));
        let mut current = SessionState::Connecting;
        let mut started = Some(Instant::now());
        let mut uplink_task = None;
        let (playback_tx, _playback_rx) = mpsc::channel(8);
        let (uplink_tx, _uplink_rx) = mpsc::channel(8);
        let mut resume = |remote: bool, uplink_task: &mut Option<JoinHandle<()>>| {
            let mut remote = remote;
            update_session_state(
                &mut current,
                SessionState::Listening,
                None,
                &mut None,
                &mut started,
                &muted,
                &active,
                &ring,
                &playback_tx,
                uplink_task,
                "/unused/call.sock",
                DEFAULT_FRAME_BYTES,
                &uplink_tx,
                &mut remote,
                &MuteWatcher::new(&mute_path),
            );
        };

        resume(true, &mut uplink_task);
        assert!(
            uplink_task.is_none(),
            "unknown mute state must keep a remote call's mic closed"
        );

        // Local calls keep the dev-host fallback.
        resume(false, &mut uplink_task);
        uplink_task
            .take()
            .expect("local call resumes capture")
            .abort();

        std::fs::create_dir(mute_path.parent().unwrap()).unwrap();
        std::fs::write(&mute_path, "0\n").unwrap();
        resume(true, &mut uplink_task);
        uplink_task
            .take()
            .expect("fresh unmute resumes remote capture")
            .abort();
    }

    #[tokio::test]
    async fn failed_chime_refuses_and_keeps_mic_closed() {
        let fixture = proactive_fixture(true, false);
        assert_eq!(answer(&fixture, 1).await.err(), Some("chime_failed"));
        assert!(!mic_opened(&fixture).await);
    }

    #[tokio::test]
    async fn unshown_indicator_refuses_and_keeps_mic_closed() {
        let mut fixture = proactive_fixture(true, false);
        fixture.ring_reader.take();
        assert_eq!(answer(&fixture, 0).await.err(), Some("indicator_failed"));
        assert!(!mic_opened(&fixture).await);
    }

    /// Answers with a chime that plays for 5s while `interrupt` acts on the room's inputs.
    async fn answer_interrupted(
        fixture: &ProactiveFixture,
        interrupt: impl FnOnce(mpsc::Sender<()>, watch::Sender<bool>) + Send + 'static,
    ) -> (Result<JoinHandle<()>, &'static str>, mpsc::Receiver<()>) {
        let earcon = earcon_player(fixture, "exec sleep 5");
        let (uplink_tx, _uplink_rx) = mpsc::channel(4);
        let (button_tx, mut button_rx) = mpsc::channel(4);
        let (mute_tx, mute_rx) = watch::channel(false);
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let is_muted = Arc::new(AtomicBool::new(false));
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            interrupt(button_tx.clone(), mute_tx.clone());
            // Keep the senders open so a closed channel can't end the select instead.
            std::future::pending::<()>().await;
            drop((button_tx, mute_tx));
        });
        let started = Instant::now();
        let answered = answer_proactive_start(
            &fixture.config,
            false,
            &fixture.ring,
            &earcon,
            &is_muted,
            DEFAULT_FRAME_BYTES,
            &uplink_tx,
            &mute_rx,
            &mut button_rx,
            &shutdown_rx,
        )
        .await;
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "the satellite must react during the chime, not after it"
        );
        (answered, button_rx)
    }

    #[tokio::test]
    async fn button_press_during_chime_declines_instead_of_toggling_later() {
        let fixture = proactive_fixture(true, false);
        let (answered, mut button_rx) = answer_interrupted(&fixture, |button, _| {
            button.try_send(()).unwrap();
        })
        .await;
        assert_eq!(answered.err(), Some("declined"));
        assert!(
            button_rx.try_recv().is_err(),
            "the press must not replay as a toggle"
        );
        assert!(!mic_opened(&fixture).await);
    }

    #[tokio::test]
    async fn mute_change_during_chime_refuses_and_keeps_mic_closed() {
        let fixture = proactive_fixture(true, false);
        let (answered, _) = answer_interrupted(&fixture, |_, mute| {
            mute.send(true).unwrap();
        })
        .await;
        assert_eq!(answered.err(), Some("muted"));
        assert!(!mic_opened(&fixture).await);
    }

    #[tokio::test]
    async fn opted_in_unmuted_satellite_chimes_then_opens_mic() {
        let fixture = proactive_fixture(true, false);
        let capture = answer(&fixture, 0)
            .await
            .expect("opted-in unmuted satellite accepts");
        assert!(mic_opened(&fixture).await);
        capture.abort();
    }

    #[test]
    fn button_sends_an_explicit_start_or_stop() {
        let now = Instant::now();
        let pending = Some(now + LOCAL_TRIGGER_ARM_WINDOW);
        let expired = Some(now - Duration::from_secs(1));
        assert_eq!(button_action(true, None, now), TriggerAction::Stop);
        assert_eq!(button_action(false, None, now), TriggerAction::Start);
        assert_eq!(button_action(false, pending, now), TriggerAction::Stop);
        assert_eq!(button_action(false, expired, now), TriggerAction::Start);
    }

    #[test]
    fn muted_hangup_clears_call_ring_without_clearing_native_mute() {
        let dir = tempdir().unwrap();
        let fifo = dir.path().join("ring-control");
        let c_path = CString::new(fifo.to_str().unwrap()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
        let mut reader = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&fifo)
            .unwrap();
        let ring = RingController::new(fifo);
        let muted = Arc::new(AtomicBool::new(true));
        let active = Arc::new(AtomicBool::new(true));
        let mut current = SessionState::Listening;
        let mut armed = Some(Instant::now() + LOCAL_TRIGGER_ARM_WINDOW);
        let mut started = Some(Instant::now());
        let mut uplink_task = None;
        let (playback_tx, mut playback_rx) = mpsc::channel(8);
        let (uplink_tx, _uplink_rx) = mpsc::channel(8);

        update_session_state(
            &mut current,
            SessionState::Idle,
            Some("trigger_toggle:button"),
            &mut armed,
            &mut started,
            &muted,
            &active,
            &ring,
            &playback_tx,
            &mut uplink_task,
            "/unused/call.sock",
            DEFAULT_FRAME_BYTES,
            &uplink_tx,
            &mut false,
            &MuteWatcher::new("/unused/muted"),
        );

        assert_eq!(current, SessionState::Idle);
        assert!(!active.load(Ordering::Acquire));
        assert!(muted.load(Ordering::Acquire));
        assert!(armed.is_none() && started.is_none());
        assert!(matches!(playback_rx.try_recv(), Ok(PlaybackCommand::Stop)));
        let mut bytes = [0u8; 1024];
        let n = reader.read(&mut bytes).unwrap();
        assert!(n > 0, "muted hang-up must remove the call animations");
        let commands = std::str::from_utf8(&bytes[..n]).unwrap();
        assert!(commands.contains("stop act_listening\n"));
        assert!(commands.contains("stop act_thinking\n"));
        assert!(commands.lines().all(|line| line.starts_with("stop act_")));
        assert!(!commands.contains("act_mute"));
    }
}
