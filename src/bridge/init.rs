use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::net::{IpAddr, UdpSocket};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;
use std::process::Command;

use anyhow::{Context, Result};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::RngCore;

use crate::config::{AppConfig, BackendKind, parse_dotenv_file};

/// Auto-detect the primary outbound LAN IPv4 address using the standard UDP socket trick.
pub fn detect_lan_ipv4() -> Option<String> {
    let sock = UdpSocket::bind("0.0.0.0:0").ok()?;
    sock.connect("8.8.8.8:80").ok()?;
    let addr = sock.local_addr().ok()?;
    match addr.ip() {
        IpAddr::V4(v4) if !v4.is_loopback() && !v4.is_unspecified() => Some(v4.to_string()),
        _ => None,
    }
}

/// Best-effort discovery of a `biscuit-*.local` Echo Dot via `avahi-browse` or `~/.ssh/config`.
pub fn discover_biscuit_host() -> Option<String> {
    if let Some(host) = discover_via_avahi() {
        return Some(host);
    }
    discover_via_ssh_config()
}

fn discover_via_avahi() -> Option<String> {
    use std::io::Read;
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    let mut child = Command::new("avahi-browse")
        .args(["-r", "-p", "-t", "_ssh._tcp"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;

    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                if !status.success() {
                    return None;
                }
                break;
            }
            Ok(None) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(50));
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }

    let mut stdout = String::new();
    child.stdout.take()?.read_to_string(&mut stdout).ok()?;
    for line in stdout.lines() {
        // Parseable resolved lines start with '=':
        // =;iface;protocol;name;type;domain;hostname;address;port;txt
        if !line.starts_with('=') {
            continue;
        }
        let fields: Vec<&str> = line.split(';').collect();
        if fields.len() >= 7 {
            let hostname = fields[6].trim();
            if hostname.to_ascii_lowercase().starts_with("biscuit-") && hostname.ends_with(".local")
            {
                return Some(hostname.to_string());
            }
        }
    }
    None
}

fn discover_via_ssh_config() -> Option<String> {
    let home = std::env::var("HOME").ok()?;
    let ssh_cfg = Path::new(&home).join(".ssh/config");
    let text = fs::read_to_string(ssh_cfg).ok()?;
    for line in text.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed
            .strip_prefix("Host ")
            .or_else(|| trimmed.strip_prefix("host "))
        {
            for alias in rest.split_whitespace() {
                if alias == "biscuit" || alias.starts_with("biscuit-") {
                    return Some(alias.to_string());
                }
            }
        }
    }
    None
}

/// Generate a cryptographically random 32-byte URL-safe base64 bearer token (43 chars).
pub fn generate_bearer_token() -> String {
    let mut bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

/// Ensure `dotenv_path` contains a non-empty `token_env` value with `0600` permissions.
/// Preserves existing non-empty tokens and unrelated variables. Returns `true` if a new token was generated.
pub fn ensure_dotenv_token(dotenv_path: &Path, token_env: &str) -> Result<bool> {
    if let Some(parent) = dotenv_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory {}", parent.display()))?;
    }

    let existing_map = parse_dotenv_file(dotenv_path);
    if existing_map
        .get(token_env)
        .is_some_and(|v| !v.trim().is_empty())
    {
        // Enforce 0600 permissions even on pre-existing .env files.
        if dotenv_path.exists() {
            fs::set_permissions(dotenv_path, fs::Permissions::from_mode(0o600)).with_context(
                || {
                    format!(
                        "failed to set 0600 permissions on {}",
                        dotenv_path.display()
                    )
                },
            )?;
        }
        return Ok(false);
    }

    let token = generate_bearer_token();
    let mut content = if dotenv_path.is_file() {
        fs::read_to_string(dotenv_path).unwrap_or_default()
    } else {
        "# dotdot secrets (mode 0600; never commit)\n".to_string()
    };
    if !content.is_empty() && !content.ends_with('\n') {
        content.push('\n');
    }
    content.push_str(&format!("{token_env}={token}\n"));

    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .mode(0o600)
        .open(dotenv_path)
        .with_context(|| format!("failed to write {}", dotenv_path.display()))?;
    file.write_all(content.as_bytes())
        .with_context(|| format!("failed writing secrets to {}", dotenv_path.display()))?;
    file.flush()?;
    fs::set_permissions(dotenv_path, fs::Permissions::from_mode(0o600))
        .with_context(|| format!("failed to chmod 0600 {}", dotenv_path.display()))?;

    Ok(true)
}

fn prompt_line(label: &str, default: &str) -> Result<String> {
    print!("{label} [{default}]: ");
    io::stdout().flush()?;
    let mut input = String::new();
    io::stdin().read_line(&mut input)?;
    let trimmed = input.trim();
    if trimmed.is_empty() {
        Ok(default.to_string())
    } else {
        Ok(trimmed.to_string())
    }
}

fn prompt_yes_no(label: &str, default: bool) -> Result<bool> {
    let hint = if default { "Y/n" } else { "y/N" };
    print!("{label} [{hint}]: ");
    io::stdout().flush()?;
    let mut input = String::new();
    io::stdin().read_line(&mut input)?;
    let trimmed = input.trim().to_ascii_lowercase();
    Ok(match trimmed.as_str() {
        "" => default,
        "y" | "yes" => true,
        "n" | "no" => false,
        _ => default,
    })
}

/// Guided `dotdot init` setup: detects LAN IP and Echo Dot mDNS host, creates `.env` (0600)
/// with a 32-byte URL-safe bearer token, and writes `config.local.toml`.
pub fn run_init(config_path: &Path, dotenv_path: &Path, non_interactive: bool) -> Result<()> {
    let mut cfg = if config_path.is_file() {
        AppConfig::load(config_path).with_context(|| {
            format!(
                "existing config {} is invalid; fix or back it up before running `dotdot init`",
                config_path.display()
            )
        })?
    } else {
        AppConfig::default()
    };

    let detected_ip = detect_lan_ipv4().unwrap_or_else(|| "127.0.0.1".to_string());
    let detected_ssh = discover_biscuit_host().unwrap_or_else(|| "biscuit".to_string());

    let (lan_ip, port, backend, ssh_host, enable_wake_word, wake_phrase) = if non_interactive {
        (
            detected_ip,
            cfg.bridge.port,
            cfg.bridge.backend.clone(),
            detected_ssh,
            cfg.satellite.enable_wake_word,
            cfg.satellite.wake_word_phrase.clone(),
        )
    } else {
        println!("dotdot interactive setup");
        println!("Detected LAN IPv4: {detected_ip}");
        println!("Detected Echo Dot SSH host: {detected_ssh}");
        println!();

        let ip = prompt_line("Bridge LAN IP / hostname for Echo Dot", &detected_ip)?;
        let port_str = prompt_line("Bridge WebSocket port", &cfg.bridge.port.to_string())?;
        let port: u16 = port_str
            .parse()
            .with_context(|| format!("invalid port `{port_str}`"))?;

        let backend_default = cfg.bridge.backend.as_str();
        let backend_raw = prompt_line(
            "Voice backend (chatgpt-dot-call | modular-pipeline)",
            backend_default,
        )?;
        let backend = match backend_raw.trim() {
            "chatgpt-dot-call" => BackendKind::ChatgptDotCall,
            "modular-pipeline" => BackendKind::ModularPipeline,
            other => anyhow::bail!(
                "unsupported backend `{other}`; expected `chatgpt-dot-call` or `modular-pipeline`"
            ),
        };

        let ssh = prompt_line(
            "Echo Dot SSH host (e.g. biscuit or biscuit-XXXX.local)",
            &detected_ssh,
        )?;
        let wake = prompt_yes_no(
            "Enable on-device wake word via sherpa-onnx?",
            cfg.satellite.enable_wake_word,
        )?;
        let phrase = if wake {
            prompt_line("Wake word phrase", &cfg.satellite.wake_word_phrase)?
        } else {
            cfg.satellite.wake_word_phrase.clone()
        };
        (ip, port, backend, ssh, wake, phrase)
    };

    cfg.bridge.port = port;
    cfg.bridge.backend = backend;
    cfg.satellite.bridge_url = format!("ws://{lan_ip}:{port}/ws");
    cfg.satellite.enable_wake_word = enable_wake_word;
    cfg.satellite.wake_word_phrase = wake_phrase;
    cfg.deploy.ssh_host = ssh_host;
    cfg.validate()?;

    let generated = ensure_dotenv_token(dotenv_path, &cfg.bridge.auth_token_env)?;

    if let Some(parent) = config_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory {}", parent.display()))?;
    }
    let rendered = toml::to_string_pretty(&cfg).context("failed to serialize config TOML")?;
    fs::write(config_path, rendered)
        .with_context(|| format!("failed to write {}", config_path.display()))?;

    println!("Wrote config: {}", config_path.display());
    println!(
        "Secrets file: {} ({}, mode 0600)",
        dotenv_path.display(),
        if generated {
            "generated new 32-byte bearer token"
        } else {
            "kept existing bearer token"
        }
    );
    println!("Bridge URL:   {}", cfg.satellite.bridge_url);
    println!("Backend:      {}", cfg.bridge.backend.as_str());
    println!("SSH target:   {}", cfg.deploy.ssh_host);
    println!();
    println!("Next steps:");
    if cfg.bridge.backend == BackendKind::ChatgptDotCall {
        println!("  1. dotdot login --config {}", config_path.display());
        println!("  2. dotdot doctor --config {}", config_path.display());
        println!("  3. dotdot deploy --config {}", config_path.display());
        println!("  4. dotdot bridge --config {}", config_path.display());
    } else {
        println!("  1. dotdot doctor --config {}", config_path.display());
        println!("  2. dotdot deploy --config {}", config_path.display());
        println!("  3. dotdot bridge --config {}", config_path.display());
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn generates_url_safe_32_byte_tokens() {
        let t1 = generate_bearer_token();
        let t2 = generate_bearer_token();
        assert_eq!(t1.len(), 43); // 32 bytes base64url without padding
        assert_ne!(t1, t2);
        assert!(
            t1.chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        );
    }

    #[test]
    fn non_interactive_init_writes_valid_config_and_0600_dotenv() {
        let dir = tempdir().unwrap();
        let cfg_path = dir.path().join("config.local.toml");
        let env_path = dir.path().join(".env");

        run_init(&cfg_path, &env_path, true).unwrap();

        let loaded = AppConfig::load(&cfg_path).expect("generated config must load and validate");
        assert_eq!(loaded.bridge.port, 8765);
        assert!(loaded.satellite.bridge_url.starts_with("ws://"));

        let meta = fs::metadata(&env_path).unwrap();
        assert_eq!(meta.permissions().mode() & 0o777, 0o600);

        let first_tok = parse_dotenv_file(&env_path)
            .get("DOTDOT_TOKEN")
            .cloned()
            .expect("DOTDOT_TOKEN must be set");
        assert_eq!(first_tok.len(), 43);

        // Re-running init preserves existing token.
        let regenerated = ensure_dotenv_token(&env_path, "DOTDOT_TOKEN").unwrap();
        assert!(!regenerated);
        let second_tok = parse_dotenv_file(&env_path)
            .get("DOTDOT_TOKEN")
            .cloned()
            .unwrap();
        assert_eq!(first_tok, second_tok);
    }
}
