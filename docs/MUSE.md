# Meta Muse Setup Guide (`muse-gadget-call`)

`dotdot` talks directly to Meta's official **Muse Gadget API** in pure Rust (`Noise_XX_25519_AESGCM_SHA256` over WebSocket + `/voice/realtime`) — **no Chrome/Chromium, no PipeWire virtual audio routing, and no Python daemon running at runtime**.

> **Do I need to build or host a Muse VM?**
> **No.** Leave `vm_id = ""` in `config.local.toml` and `dotdot` will discover the Muse instances available to your account.

You only use Meta's `musegadget` CLI **once** (for ~30 seconds over Bluetooth LE) to pair your Linux bridge host with the Muse mobile app and save `identity.json` + `pairing.json`. After that, `dotdot` handles token refresh, Noise encryption, and live full-duplex voice calls natively.

---

## Prerequisites

- A **Meta Muse** account with the **Muse mobile app** installed on iOS or Android.
- A Linux bridge host with Bluetooth LE (`bluez` / `bluetoothd`) and Python 3.10+ (only needed for the one-time pairing step).

---

## Step 1: Enable Community Devices & Create an SDK Token

1. In the **Muse mobile app**, go to:
   **Settings → Devices → Developer mode → Allow community devices** (toggle **On**).
2. Open [https://gadgets.muse.ai/settings/sdk-tokens](https://gadgets.muse.ai/settings/sdk-tokens) in your browser and generate a free SDK token (starts with `mgst_...`).

---

## Step 2: Configure Linux BlueZ for Muse BLE Pairing (Important)

Meta's official Linux SDK requires two BlueZ settings on Linux hosts before pairing:

1. **`ExchangeMTU = 256`** in `/etc/bluetooth/main.conf` — Android's Muse app fails GATT writes if BlueZ negotiates MTU > 512.
2. **`--noplugin=battery`** on `bluetoothd` — BlueZ's battery plugin queries the connecting phone's battery level, which causes iPhones to request Bluetooth bonding. Because Muse gadgets never bond, iOS drops the connection right after you tap *Confirm* unless the battery plugin is disabled.

On a systemd host, check the existing daemon command first. Restarting Bluetooth briefly disconnects paired peripherals.

```sh
systemctl cat bluetooth.service
sudoedit /etc/bluetooth/main.conf
```

Set `ExchangeMTU = 256` under `[GATT]`, adding the section or key if missing. Run `sudo systemctl edit bluetooth.service` and use the following drop-in. Copy your system's actual `ExecStart` path and existing arguments onto the last line and append `--noplugin=battery`. If you already have a disabled plugin list, add `battery` to it.

```ini
[Service]
ExecStart=
ExecStart=/usr/lib/bluetooth/bluetoothd --noplugin=battery
```

Save the override, run `sudo systemctl restart bluetooth`, and check `systemctl is-active bluetooth` for `active`.

---

## Step 3: One-Time Bluetooth LE Pairing

Use Bash and Git for these commands. Install Meta's `musegadget` CLI in a temporary venv and pair into `~/.config/dotdot/musegadget`.

```bash
# Install system Python D-Bus / GLib bindings if not already installed:
#   Arch:          sudo pacman -S python-dbus python-gobject python-cryptography
#   Debian/Ubuntu: sudo apt install python3-venv python3-dbus python3-gi python3-cryptography

mkdir -p ~/.config/dotdot/musegadget
chmod 700 ~/.config/dotdot/musegadget

# Enter the SDK token at the Bash prompt so it stays out of shell history.
read -rsp 'Muse SDK token: ' muse_token
printf '\n'
printf '%s\n' "$muse_token" > ~/.config/dotdot/musegadget/sdk_token
unset muse_token
chmod 600 ~/.config/dotdot/musegadget/sdk_token

# Create a throwaway venv with system-site-packages (for dbus/gi)
pair_dir="$(mktemp -d)"
python3 -m venv --system-site-packages "$pair_dir"
"$pair_dir/bin/pip" install --quiet \
  "git+https://github.com/facebookincubator/muse-gadget-sdk@main#subdirectory=linux"

# Open a 10-minute BLE pairing window
MUSEGADGET_STATE_DIR="$HOME/.config/dotdot/musegadget" \
  "$pair_dir/bin/musegadget" pair --timeout 600
```

You will see:

```text
Setup open for 10 minutes. In the Muse app, add a device
and choose MuseGadgetXXXXXX.
```

In the **Muse mobile app**:
1. Tap **Add device** and select **`MuseGadgetXXXXXX`**.
2. Confirm the community device prompt.
3. Pick your current network shown in the list (no Wi-Fi password is needed — your Linux host is already online).

When the terminal prints **`Paired.`**, you can remove the temporary environment in `$pair_dir`. Verify the saved files:

```sh
ls -la ~/.config/dotdot/musegadget
# Should contain: identity.json, pairing.json, sdk_token
```

> **Already paired using Meta's `install.sh`?** If you already have credentials in `/var/lib/musegadget`, either copy `identity.json`, `pairing.json`, and `sdk_token` into `~/.config/dotdot/musegadget` (owned by your user, mode `0600`) or set `backends.muse_gadget_call.state_dir` accordingly.

---

## Step 4: Configure `dotdot` & Deploy

### Option A: Fresh setup (interactive or scripted)

```sh
# Interactive — choose `muse` (Muse only) or `dot, muse` (both with custom wake words!)
dotdot init

# Or non-interactive with both ChatGPT Dot and Meta Muse:
dotdot init --non-interactive --assistants dot,muse
```

You can also set custom wake words right during `dotdot init`:

```sh
dotdot init --non-interactive --assistants dot,muse \
  --wake-word dot="hey dot" \
  --wake-word muse="hey muse"
```

### Option B: Add Muse to an existing `config.local.toml`

Add (or update) these blocks in your `config.local.toml`:

```toml
[bridge]
# Action button default ("chatgpt-dot-call" or "muse-gadget-call")
backend = "chatgpt-dot-call"

[bridge.routes]
hey_dot = "chatgpt-dot-call"
hey_muse = "muse-gadget-call"

[backends.muse_gadget_call]
state_dir = "~/.config/dotdot/musegadget"
vm_id = ""
thread_id = ""
app_id = "hatch-web"
sdk_token_env = "MUSEGADGET_SDK_TOKEN"
half_duplex = false
speaking_rms_threshold = 220.0
speaking_hold_ms = 450

[satellite]
enable_wake_word = true
wake_word_phrase = "hey dot, hey muse"
```

### Verify, Restart & Deploy

Run the following commands from the directory containing `config.local.toml` and `.env`. If you enabled wake words, complete the [sherpa-onnx setup](WAKEWORD.md) first. For a new installation with ChatGPT Dot enabled, run `dotdot login` once before starting the bridge.

```sh
dotdot doctor
# Look for: muse-gadget  OK  /home/<user>/.config/dotdot/musegadget (paired node_id=gadget-xxxxxx)

systemctl --user restart dotdot-bridge   # or run `dotdot bridge`
dotdot deploy                            # pushes updated wake words to your Echo Dot
```

Say **"Hey Muse"** to your Echo Dot — the ring spins blue while completing the Noise XX handshake (~1s), turns solid cyan when live, and pulses blue while Muse speaks.

---

## Troubleshooting

| Symptom | Cause & Fix |
| :--- | :--- |
| iPhone connects, reaches *Confirm*, then disconnects after ~1s | BlueZ battery plugin is still enabled. Complete **Step 2** (`--noplugin=battery`), restart `bluetooth`, wait 2s, and re-run `musegadget pair`. |
| Android app hangs or fails during pairing | BlueZ negotiated ATT MTU 517. Ensure `ExchangeMTU = 256` is active under `[GATT]` in `/etc/bluetooth/main.conf` and restart `bluetooth`. |
| `musegadget pair` exits with `org.bluez.Error.Busy` | Bluetooth adapter was still initializing right after `systemctl restart bluetooth`. Wait 2 seconds and run `musegadget pair` again. |
| `dotdot doctor` reports `Muse Gadget not paired` | Check `backends.muse_gadget_call.state_dir` points to the directory containing `identity.json` and `pairing.json`. |
| Muse triggers on its own voice | Echo Dot's `call.sock` provides hardware AEC so `half_duplex = false` allows barge-in. If your room echoes heavily, set `half_duplex = true` under `[backends.muse_gadget_call]`. |
