# dotdot

[![CI](https://github.com/buddyh/dotdot/actions/workflows/ci.yml/badge.svg)](https://github.com/buddyh/dotdot/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/dotdot-bridge.svg)](https://crates.io/crates/dotdot-bridge)
[![Release](https://img.shields.io/github/v/release/buddyh/dotdot)](https://github.com/buddyh/dotdot/releases/latest)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Turn a 2nd-generation Amazon Echo Dot (`biscuit`) running [Nura / postmarketOS](https://github.com/liamtw22/pmaports-biscuit/blob/main/installer/INSTALL.md) into a low-latency Wi-Fi voice satellite for ChatGPT Dot or any open, self-hosted voice AI stack — compiled into a single Rust binary (`dotdot`).

**[Watch the video demo on X →](https://x.com/buddyhadry/status/2131060566861213874)**

> **Disclaimer & Non-Affiliation**
>
> `dotdot` is an independent open-source project and is **not** affiliated with, endorsed by, or sponsored by Amazon or OpenAI.
>
> The optional `chatgpt-dot-call` backend drives **your own** browser profile on your own machine via Chrome DevTools Protocol (CDP) and isolated PipeWire virtual audio devices. You are solely responsible for complying with the Terms of Use of any third-party service you connect. If you prefer zero browser automation and full local control, use the built-in `modular-pipeline` backend (any OpenAI-compatible STT + LLM + TTS endpoints).

---

## Architecture

A single Rust binary (`dotdot`, crate `dotdot-bridge`) runs both sides of the link:

```text
+--------------------------------------------+         LAN / Tailscale          +--------------------------------------------------+
|   Echo Dot 2nd Gen (Nura / postmarketOS)   |     WebSocket (Bearer token)     |               Linux Bridge Host                  |
|                                            |                                  |                                                  |
|  Action Button (evdev mt6779-keypad:583)   |   16 kHz mono s16le PCM (20 ms)  |  dotdot bridge (:8765/ws)                        |
|  Optional Wake Word ("Hey Dot" via         | <==============================> |                                                  |
|    on-device sherpa-onnx + onnxruntime)    |    + JSON control / LED state    |  Backend A: chatgpt-dot-call                     |
|  Hardware Mute (/run/biscuit-audio/muted)  |                                  |    Isolated PipeWire bus                         |
|  LED Ring (/run/biscuit-ring/control)      |                                  |    (dotdot_mic_sink -> dotdot_mic,               |
|  Mic Hub (/run/biscuit-mic/{assistant,     |                                  |     dotdot_spk_sink.monitor)                     |
|           call}.sock) & PipeWire playback  |                                  |    Chrome/Chromium via local CDP                 |
|                                            |                                  |                                                  |
|  OpenRC service: dotdot-satellite          |                                  |  Backend B: modular-pipeline                     |
|  (taskset -c 1-3, stored in /var/lib/dotdot)|                                 |    RMS VAD -> STT -> LLM -> TTS                  |
+--------------------------------------------+                                  +--------------------------------------------------+
```

- **Zero idle audio streaming:** Audio only leaves the Echo Dot when you press the Action button or speak your local on-device wake word.
- **Desktop audio isolation:** The bridge creates dedicated PipeWire virtual nodes (`dotdot_mic_sink`, `dotdot_mic`, `dotdot_spk_sink`) and scopes Chrome via `PULSE_SOURCE` / `PULSE_SINK` without touching your default mic or speakers.
- **CPU isolation on the Echo Dot:** The OpenRC service pins `dotdot satellite` to CPUs `1-3` via `taskset`, leaving CPU `0` clear for Wi-Fi, USB, and kernel IRQs.

### LED Ring States

`dotdot satellite` drives the Echo Dot's 12-LED ring via `/run/biscuit-ring/control` (coordinated with Nura's `biscuit-ring` and `biscuit-audio` services):

| State | LED Ring | Meaning |
| :--- | :--- | :--- |
| `idle` | Off | Standing by for Action button or local wake word |
| `connecting` | Spinning blue | Opening WebSocket / backend voice session |
| `listening` | Solid cyan | Active session — streaming microphone audio |
| `speaking` | Pulsing blue | Assistant audio playing back on the Echo Dot speaker |
| `muted` | Solid red | Hardware mute button engaged (`/run/biscuit-audio/muted`); uplink audio is hard-gated |
| `error` | Brief amber flash | Connection drop, auth expiry, or backend error (then returns to `idle`) |

---

## Requirements

### Echo Dot (Satellite)
- **Amazon Echo Dot (2nd Gen, `biscuit`)** unlocked with `amonet-biscuit v2` and running **Nura / postmarketOS** — follow the [pmaports-biscuit installation guide](https://github.com/liamtw22/pmaports-biscuit/blob/main/installer/INSTALL.md).
- SSH access to the Echo Dot on your LAN or Tailscale network (e.g. `biscuit-XXXX.local`).
- *(Optional)* `onnxruntime` + `libsherpa-onnx-c-api.so` + keyword-spotting model if you want hands-free `"Hey Dot"` wake word (see [docs/WAKEWORD.md](docs/WAKEWORD.md)). The physical Action button works out of the box with no extra packages.

### Linux Host (Bridge)
- Linux (`x86_64` or `aarch64`) on the same LAN or Tailscale network as the Echo Dot.
- **PipeWire** with PulseAudio compatibility tools (`pipewire`, `pipewire-pulse`, `pactl`, `pacat`).
- **Google Chrome or Chromium** (only required for the `chatgpt-dot-call` backend; not needed for `modular-pipeline`).
- OpenSSH client (`ssh`) for `dotdot deploy`.

---

## Quick Start

### 1. Install `dotdot`

Download the latest prebuilt release binary (`~/.local/bin/dotdot`):

```sh
curl -fsSL https://github.com/buddyh/dotdot/releases/latest/download/install.sh | sh
```

Or install from crates.io with Cargo (requires Rust 1.88+):

```sh
cargo install dotdot-bridge
```

### 2. Initialize configuration

```sh
dotdot init
```

This creates `.env` (with a freshly generated random `DOTDOT_TOKEN`) and `config.local.toml`, automatically detecting your host LAN IP and searching mDNS for your Echo Dot (`biscuit-XXXX.local`). Both files are gitignored.

### 3. Sign in (`chatgpt-dot-call` backend)

```sh
dotdot login
```

Opens a visible Chrome/Chromium window backed by `.chromium-profile/` so you can complete your one-time ChatGPT Dot sign-in. Close the window when you land on your Dot page.

> **Using `modular-pipeline` instead?** Skip `dotdot login`, set `backend = "modular-pipeline"` in `config.local.toml`, and point `stt_base_url`, `llm_base_url`, and `tts_base_url` at your OpenAI-compatible services (e.g. Faster-Whisper, Ollama/llama.cpp, Kokoro/Piper). See [`config.example.toml`](config.example.toml).

### 4. Run diagnostics

```sh
dotdot doctor --check-selectors --check-ssh
```

Verifies PipeWire tools, config/token validity, Chrome availability, SSH reachability to the Echo Dot, and (with `--check-selectors`) live DOM selectors.

> **Note:** `--check-selectors` launches headless Chrome against `.chromium-profile/` to verify that your saved browser session is authenticated and that the call-control selectors still match `backends.chatgpt_dot_call.url`.

### 5. Deploy to the Echo Dot

Preview the deployment plan first, then push:

```sh
dotdot deploy --dry-run
dotdot deploy
```

`dotdot deploy` copies the single `aarch64-unknown-linux-musl` binary, `config.local.toml`, `.env`, optional `sherpa-onnx` wake-word artifacts, and the OpenRC service ([`deploy/openrc/dotdot-satellite.initd`](deploy/openrc/dotdot-satellite.initd)) pinned to CPUs `1-3` via `taskset`, then enables and starts `dotdot-satellite`.

> **Why `/var/lib/dotdot` instead of `/opt`?** On Nura / postmarketOS for the Echo Dot 2, `/opt` is a tiny ~14 MB persist partition. Keep `deploy.remote_dir` (and any wake-word models) under `/var/lib/dotdot` on the root filesystem.

### 6. Start the bridge

Run in the foreground to watch live logs:

```sh
dotdot bridge
```

Or install and enable the systemd user service ([`deploy/systemd/dotdot-bridge.service`](deploy/systemd/dotdot-bridge.service)):

```sh
dotdot install-service
# Optional: keep the user bridge running across reboots before desktop login
sudo loginctl enable-linger "$USER"
```

Press the Action button on your Echo Dot — the ring turns cyan and you're talking.

---

## Optional Hands-Free Wake Word (`"Hey Dot"`)

Out of the box, sessions start and stop with the Echo Dot's physical Action button (`enable_action_button = true`, `enable_wake_word = false`).

If you want hands-free activation with `"Hey Dot"` (or any custom phrase), `dotdot` supports **on-device** open-vocabulary keyword spotting powered by `sherpa-onnx` and `onnxruntime` running locally on the Echo Dot's Cortex-A53 cores. No audio is transmitted over the network while listening for the wake word.

See the complete, version-pinned setup guide in **[docs/WAKEWORD.md](docs/WAKEWORD.md)**.

---

## CLI Reference

| Command | Description |
| :--- | :--- |
| `dotdot init` | Interactive/auto-detected setup creating `config.local.toml` and `.env` |
| `dotdot login` | Launch visible Chrome/Chromium against `.chromium-profile/` for one-time ChatGPT Dot login |
| `dotdot doctor [--check-selectors] [--check-ssh]` | Check local prerequisites, PipeWire, SSH connectivity, and (optionally) headless CDP selectors |
| `dotdot deploy [--dry-run]` | Ship the `aarch64-musl` binary, config, OpenRC service, and optional wake-word files to the Echo Dot |
| `dotdot bridge [--config <PATH>] [--dotenv <PATH>]` | Run the PipeWire + WebSocket voice bridge on the Linux host |
| `dotdot install-service` | Install and enable the `dotdot-bridge` systemd user unit |
| `dotdot satellite run [--config <PATH>] [--dotenv <PATH>] [--log-file <PATH>]` | Run the on-device Echo Dot satellite daemon (invoked by OpenRC) |
| `dotdot satellite check [--config <PATH>]` | Verify Nura sockets, LED ring FIFO, evdev button, and optional `sherpa-onnx` wake-word engine on the Echo Dot |

Configuration options are documented inline in [`config.example.toml`](config.example.toml).

---

## Security & Privacy

`dotdot` is designed for private LAN or Tailscale networks with constant-time Bearer token authentication, hard-gated hardware mute enforcement, isolated PipeWire nodes, and local-only wake-word detection.

Read **[docs/SECURITY.md](docs/SECURITY.md)** for the full threat model, hardening recommendations, and vulnerability reporting instructions.

---

## Development

Requires Rust 1.88+ (edition 2024):

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

See **[CONTRIBUTING.md](CONTRIBUTING.md)** for repository layout, `aarch64-unknown-linux-musl` cross-compilation instructions (including the required `-C target-feature=-crt-static` flag for `dlopen`), and PR guidelines.

---

## Credits

This project stands on the shoulders of the Echo Dot / postmarketOS and open-speech communities:

- [R0rt1z2/amonet](https://github.com/R0rt1z2/amonet) — bootloader unlock for MediaTek Echo devices (`amonet-biscuit`)
- [bboe/firebreak](https://github.com/bboe/firebreak) — Echo Dot hardware exploration & tooling
- [liamtw22/pmaports-biscuit](https://github.com/liamtw22/pmaports-biscuit) — Nura / postmarketOS port, mic hub, PipeWire, and LED ring daemons for the Echo Dot 2nd Gen
- [k2-fsa/sherpa-onnx](https://github.com/k2-fsa/sherpa-onnx) — lightweight open-vocabulary ONNX keyword spotting
- [Pluviobyte/dot2api](https://github.com/Pluviobyte/dot2api) — inspiration for bridging ChatGPT Dot voice workflows

---

## License

MIT — see [LICENSE](LICENSE).
