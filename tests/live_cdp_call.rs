//! Live end-to-end verification of `ChatGptDotBackend` (raw CDP + isolated PipeWire).
//!
//! Ignored by default so `cargo test` stays offline and hermetic. Run explicitly with:
//! `DOTDOT_LIVE_PROFILE=/path/to/cloned-profile cargo test --test live_cdp_call -- --ignored --nocapture`

use std::time::{Duration, Instant};

use dotdot_bridge::backends::chatgpt_dot::{ChatGptDotBackend, probe_selectors};
use dotdot_bridge::backends::{BackendEvent, VoiceBackend};
use dotdot_bridge::config::AppConfig;
use dotdot_bridge::protocol::{SessionState, compute_pcm16_rms};
use tokio::sync::mpsc;

#[tokio::test]
#[ignore = "requires an authenticated Chromium profile and local PipeWire"]
async fn live_cdp_start_call_mute_audio_and_hangup() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let profile_dir = std::env::var("DOTDOT_LIVE_PROFILE")
        .expect("set DOTDOT_LIVE_PROFILE to a cloned Chromium profile directory");

    let mut cfg = AppConfig::default();
    cfg.backends.chatgpt_dot_call.profile_dir = profile_dir.clone();
    cfg.backends.chatgpt_dot_call.headless = true;
    // Use isolated test PipeWire node names so we never collide with a running bridge.
    cfg.pipewire.mic_sink = "dotdot_live_test_mic_sink".to_string();
    cfg.pipewire.mic_source = "dotdot_live_test_mic".to_string();
    cfg.pipewire.spk_sink = "dotdot_live_test_spk_sink".to_string();

    // 1. Selector probe first.
    let t0 = Instant::now();
    let probe = probe_selectors(&cfg, None)
        .await
        .expect("probe_selectors failed");
    println!(
        "[{:.2}s] probe_selectors: url={} authenticated={} call_button={:?} active_call={:?}",
        t0.elapsed().as_secs_f32(),
        probe.url,
        probe.authenticated,
        probe.matched_call_button,
        probe.matched_active_call
    );
    assert!(probe.authenticated, "profile must be authenticated");
    assert!(
        probe.matched_call_button.is_some() || probe.matched_active_call.is_some(),
        "expected Start call or active call button"
    );

    // 2. Full ChatGptDotBackend lifecycle: start -> start_call -> receive PipeWire frames -> mute -> unmute -> stop_call -> shutdown.
    let backend = ChatGptDotBackend::new(cfg);
    let (tx, mut rx) = mpsc::channel::<BackendEvent>(256);

    backend.start(tx).await.expect("backend.start failed");
    println!(
        "[{:.2}s] backend.start OK (PipeWire + headless Chrome ready)",
        t0.elapsed().as_secs_f32()
    );

    backend
        .start_call()
        .await
        .expect("backend.start_call failed");
    println!(
        "[{:.2}s] backend.start_call OK (clicked Start call & detected active Hang up)",
        t0.elapsed().as_secs_f32()
    );

    // Stream 1.5s of quiet uplink PCM and verify downlink PipeWire frames arrive.
    let silence_frame = vec![0u8; 640];
    let mut downlink_frames = 0usize;
    let mut max_downlink_rms = 0.0_f64;
    let mut states_seen: Vec<SessionState> = Vec::new();

    let listen_until = Instant::now() + Duration::from_secs(4);
    while Instant::now() < listen_until {
        let _ = backend.send_uplink_pcm(silence_frame.clone()).await;
        tokio::select! {
            Some(ev) = rx.recv() => {
                match ev {
                    BackendEvent::DownlinkPcm(pcm) => {
                        downlink_frames += 1;
                        let rms = compute_pcm16_rms(&pcm);
                        if rms > max_downlink_rms {
                            max_downlink_rms = rms;
                        }
                    }
                    BackendEvent::State { state, .. } => {
                        states_seen.push(state);
                    }
                    _ => {}
                }
            }
            _ = tokio::time::sleep(Duration::from_millis(20)) => {}
        }
    }
    println!(
        "[{:.2}s] audio check: downlink_frames={} max_downlink_rms={:.1} states={:?}",
        t0.elapsed().as_secs_f32(),
        downlink_frames,
        max_downlink_rms,
        states_seen
    );
    assert!(
        downlink_frames >= 20,
        "expected >= 20 PipeWire downlink PCM frames, got {downlink_frames}"
    );

    // 3. Test hardware mute -> UI Mute/Unmute sync.
    backend
        .set_muted(true)
        .await
        .expect("set_muted(true) failed");
    tokio::time::sleep(Duration::from_millis(500)).await;
    backend
        .set_muted(false)
        .await
        .expect("set_muted(false) failed");
    tokio::time::sleep(Duration::from_millis(500)).await;
    println!(
        "[{:.2}s] Mute -> Unmute UI sync OK",
        t0.elapsed().as_secs_f32()
    );

    // 4. Clean hangup and teardown.
    backend
        .stop_call("live_test_complete".to_string())
        .await
        .expect("stop_call failed");
    println!(
        "[{:.2}s] stop_call OK (clicked Hang up)",
        t0.elapsed().as_secs_f32()
    );

    backend.shutdown().await;
    println!(
        "[{:.2}s] shutdown OK (Chrome closed + PipeWire unloaded)",
        t0.elapsed().as_secs_f32()
    );
}
