# Changelog

All notable changes to `dotdot` (`dotdot-bridge`) are documented here.

## [0.2.0] - 2026-12-11

### Added
- **Meta Muse native backend (`muse-gadget-call`)**: Pure-Rust `Noise_XX_25519_AESGCM_SHA256` + protobuf HTTP-over-Noise client for Meta's Muse Gadget `/voice/realtime` API — zero Chrome/Chromium or host PipeWire required, automatic VM discovery via `/fetch_vms`, automatic OAuth token refresh, 20 ms paced downlink playout, and instant barge-in flush on `input_audio_buffer.speech_started`. See [docs/MUSE.md](docs/MUSE.md).
- **Multi-assistant & custom wake-word routing (`[bridge.routes]`)**: Listen for multiple on-device `sherpa-onnx` wake words simultaneously (e.g. `"hey dot, hey muse"` or any custom phrases) and route each wake word to a different voice backend on the bridge.
- **Upgraded `dotdot init`**: Interactively select one or multiple assistants (`dot`, `muse`, `modular`), customize each assistant's wake word (defaulting to `"hey dot"`, `"hey muse"`, `"hey assistant"`), or script it non-interactively with `--assistants` and `--wake-word backend=phrase`.
- **Upgrade-aware `install.sh` & upgrade docs**: Re-running `install.sh` now detects upgrades (`old -> new`), preserves all existing config/secrets/profiles, and prints the exact host + Echo Dot upgrade steps.

### Fixed
- Muse hang-up now has a four-second deadline even if the microphone queue fills during a stalled connection.
- Rerunning setup preserves wake-word aliases, explicit labels and tuning. Setup rejects conflicting labels across assistants.
- The bridge detects when ChatGPT Dot ends a call and returns the satellite to idle.
- **Echo Dot audio choppiness & high idle CPU**:
  - Default `satellite.wake_word_threads` changed from `2` to `1` to prevent ONNX Runtime's intra-op spin-waiting thread pool from saturating Echo Dot Cortex-A53 cores (idle CPU usage reduced by ~65%).
  - Removed the competing 20 ms software interval timer in `spawn_playback_task` so downlink PCM drains directly into `pw-cat`'s hardware clock after initial prebuffer (eliminating 60 ms stutter-re-prefill gaps).
  - Matched host PipeWire `pacat` capture/playback latency to `--latency-msec=20`.

## [0.1.1] - 2026-12-10

### Fixed
- Dynamically link `aarch64-unknown-linux-musl` release builds (`-C target-feature=-crt-static`) so on-device `libsherpa-onnx-c-api.so` `dlopen` works cleanly on Alpine/Nura.
- Updated `sherpa-onnx` C-API ABI detection to support `v2.0.4`.

## [0.1.0] - 2026-12-09

### Added
- Initial Rust single-binary release (`dotdot`) covering both the Linux host bridge and the Echo Dot 2nd Gen (Nura / postmarketOS) satellite daemon, `chatgpt-dot-call`, `modular-pipeline`, `dotdot init`/`login`/`doctor`/`deploy`/`install-service`, and optional on-device `sherpa-onnx` wake word.
