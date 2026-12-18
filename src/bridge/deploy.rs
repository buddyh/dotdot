use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde::Serialize;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tracing::{info, warn};

use crate::config::{AppConfig, SatelliteConfig, expand_tilde};

pub const OPENRC_INITD: &str = include_str!("../../deploy/openrc/dotdot-satellite.initd");

pub const GITHUB_RELEASE_ARCHIVE_URL: &str =
    "https://github.com/buddyh/dotdot/releases/latest/download/dotdot-linux-aarch64-musl.tar.gz";
pub const GITHUB_RELEASE_CHECKSUMS_URL: &str =
    "https://github.com/buddyh/dotdot/releases/latest/download/SHA256SUMS.txt";
pub const KWS_MODEL_TARBALL_URL: &str = "https://github.com/k2-fsa/sherpa-onnx/releases/download/kws-models/sherpa-onnx-kws-zipformer-gigaspeech-3.3M-2024-01-01.tar.bz2";

const LOCAL_MUSL_RELEASE_BIN: &str = "target/aarch64-unknown-linux-musl/release/dotdot";
const SHERPA_REMOTE_LIB_PATH: &str = "/usr/local/lib/libsherpa-onnx-c-api.so";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BinarySource {
    LocalFile(PathBuf),
    ReleaseTarball { url: String, checksums_url: String },
}

impl BinarySource {
    pub fn describe(&self) -> String {
        match self {
            Self::LocalFile(p) => format!("local file {}", p.display()),
            Self::ReleaseTarball { url, .. } => format!("release archive {url}"),
        }
    }
}

#[derive(Debug, Clone)]
pub enum StepAction {
    RemoteShell {
        script: String,
        /// Non-sensitive stdin content (e.g. TOML config, OpenRC unit).
        plain_stdin: Option<String>,
        /// Sensitive stdin content (e.g. `.env` secrets) — NEVER printed or logged.
        redacted_stdin: Option<String>,
    },
    UploadBinary {
        source: BinarySource,
        remote_path: String,
        mode: &'static str,
    },
    /// Download a `.tar.bz2` archive over HTTPS on the host and stream it into `tar -xjf -`
    /// on the Echo Dot (avoids BusyBox `wget` TLS limitations on postmarketOS).
    StreamModelTarball {
        url: String,
        remote_model_dir: String,
        remote_models_root: String,
    },
}

#[derive(Debug, Clone)]
pub struct DeployStep {
    pub name: String,
    pub summary: String,
    pub action: StepAction,
}

impl DeployStep {
    /// Human-readable description for dry-run and progress logs. Never emits secret values.
    pub fn describe(&self) -> String {
        match &self.action {
            StepAction::RemoteShell {
                script,
                plain_stdin,
                redacted_stdin,
            } => {
                let stdin_note = if redacted_stdin.is_some() {
                    " [stdin: <REDACTED>]"
                } else if let Some(plain) = plain_stdin {
                    let bytes = plain.len();
                    return format!(
                        "{}: {} (cmd: {}, stdin: {} bytes)",
                        self.name, self.summary, script, bytes
                    );
                } else {
                    ""
                };
                format!(
                    "{}: {} (cmd: {}){}",
                    self.name, self.summary, script, stdin_note
                )
            }
            StepAction::UploadBinary {
                source,
                remote_path,
                mode,
            } => format!(
                "{}: {} ({} -> {}, mode {})",
                self.name,
                self.summary,
                source.describe(),
                remote_path,
                mode
            ),
            StepAction::StreamModelTarball {
                url,
                remote_model_dir,
                ..
            } => format!(
                "{}: {} (host HTTPS {} -> {})",
                self.name, self.summary, url, remote_model_dir
            ),
        }
    }
}

/// POSIX single-quote escaping to prevent shell injection on paths.
pub fn shell_quote(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 2);
    out.push('\'');
    for ch in raw.chars() {
        if ch == '\'' {
            out.push_str("'\\''");
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    out
}

#[derive(Serialize)]
struct SatelliteOnlyToml {
    satellite: toml::Table,
}

/// Satellite keys added after the v0.2.0 release. v0.2.0 parses `[satellite]` with
/// `deny_unknown_fields`, so these keys are left out of the rendered config while they hold
/// their default values. That keeps the config readable by a v0.2.0 release binary.
const POST_V0_2_0_SATELLITE_KEYS: &[&str] = &["allow_server_initiated_calls", "proactive_earcon"];

/// Serialize `[satellite]` and drop post-v0.2.0 keys that hold their default values.
fn satellite_table(sat: &SatelliteConfig) -> Result<toml::Table> {
    let mut satellite =
        toml::Table::try_from(sat).context("failed to serialize satellite-only TOML config")?;
    let defaults = toml::Table::try_from(SatelliteConfig::default())
        .context("failed to serialize default satellite config")?;
    for key in POST_V0_2_0_SATELLITE_KEYS {
        if satellite.get(*key) == defaults.get(*key) {
            satellite.remove(*key);
        }
    }
    Ok(satellite)
}

/// Render a satellite-only TOML configuration containing ONLY `[satellite]`.
pub fn render_satellite_toml(config: &AppConfig) -> Result<String> {
    let satellite = satellite_table(&config.satellite)?;
    let wrapper = SatelliteOnlyToml { satellite };
    let body = toml::to_string_pretty(&wrapper)
        .context("failed to serialize satellite-only TOML config")?;
    Ok(format!(
        "# Generated by `dotdot deploy` (satellite-only config)\n{body}"
    ))
}

/// Render `/etc/conf.d/dotdot-satellite` for the OpenRC service script with shell-quoted paths.
pub fn render_openrc_confd(config: &AppConfig) -> String {
    let dir = config.deploy.remote_dir.trim_end_matches('/');
    let dir_q = shell_quote(dir);
    let bin_q = shell_quote(&format!("{dir}/dotdot"));
    let cfg_q = shell_quote(&format!("{dir}/config.local.toml"));
    let env_q = shell_quote(&format!("{dir}/.env"));
    let mut out = format!(
        "# Managed by `dotdot deploy`\n\
         DOTDOT_DIR={dir_q}\n\
         DOTDOT_BIN={bin_q}\n\
         DOTDOT_CONFIG={cfg_q}\n\
         DOTDOT_ENV={env_q}\n\
         DOTDOT_LOG='/tmp/dotdot-satellite.log'\n\
         DOTDOT_CPUS='1-3'\n"
    );
    if config.satellite.enable_wake_word {
        out.push_str(
            "export LD_LIBRARY_PATH=\"/var/lib/dotdot/lib:/usr/local/lib:${LD_LIBRARY_PATH:-}\"\n",
        );
    }
    out
}

pub fn resolve_satellite_binary_source(config: &AppConfig) -> BinarySource {
    let configured = config.deploy.satellite_binary_path.trim();
    if !configured.is_empty() {
        return BinarySource::LocalFile(expand_tilde(configured));
    }
    let local_target = PathBuf::from(LOCAL_MUSL_RELEASE_BIN);
    if local_target.is_file() {
        return BinarySource::LocalFile(local_target);
    }
    BinarySource::ReleaseTarball {
        url: GITHUB_RELEASE_ARCHIVE_URL.to_string(),
        checksums_url: GITHUB_RELEASE_CHECKSUMS_URL.to_string(),
    }
}

/// Refuse settings the release binary can't read before deploy writes anything.
///
/// The release archive is v0.2.0, which rejects unknown `[satellite]` keys. If the config
/// needs a newer key (for example `allow_server_initiated_calls = true`), the satellite would
/// fail to start on that config, so require a binary built from this checkout instead.
pub fn ensure_binary_supports_config(config: &AppConfig, source: &BinarySource) -> Result<()> {
    if !matches!(source, BinarySource::ReleaseTarball { .. }) {
        return Ok(());
    }
    let satellite = satellite_table(&config.satellite)?;
    let unsupported: Vec<&str> = POST_V0_2_0_SATELLITE_KEYS
        .iter()
        .copied()
        .filter(|key| satellite.contains_key(*key))
        .collect();
    if !unsupported.is_empty() {
        bail!(
            "satellite.{} needs a newer satellite than the release archive ({}), which rejects \
             these settings. Build the satellite locally (target/aarch64-unknown-linux-musl/release/dotdot) \
             or set deploy.satellite_binary_path, or reset these settings to their defaults.",
            unsupported.join(", satellite."),
            source.describe()
        );
    }
    Ok(())
}

pub fn resolve_sherpa_lib_path(config: &AppConfig) -> Option<PathBuf> {
    let configured = config.deploy.sherpa_lib_path.trim();
    if configured.is_empty() {
        None
    } else {
        Some(expand_tilde(configured))
    }
}

/// Build the ordered deployment plan for the Echo Dot satellite.
/// Secrets are placed exclusively in `redacted_stdin` and never embedded in shell arguments.
pub fn build_deploy_plan(config: &AppConfig, token: &str) -> Result<Vec<DeployStep>> {
    let remote_dir = config.deploy.remote_dir.trim_end_matches('/');
    if remote_dir.is_empty() || !remote_dir.starts_with('/') {
        bail!("deploy.remote_dir must be an absolute path, got `{remote_dir}`");
    }
    let remote_dir_q = shell_quote(remote_dir);
    let models_dir = format!("{remote_dir}/models");
    let models_dir_q = shell_quote(&models_dir);
    let remote_bin = format!("{remote_dir}/dotdot");
    let remote_cfg = format!("{remote_dir}/config.local.toml");
    // Staged next to the installed config so relative paths resolve the same way.
    let staged_cfg = format!("{remote_cfg}.new");
    let remote_env = format!("{remote_dir}/.env");

    let mut steps = Vec::new();

    // 1. Prepare remote directories.
    steps.push(DeployStep {
        name: "prepare-dirs".to_string(),
        summary: format!("Ensure {remote_dir} and {models_dir} exist"),
        action: StepAction::RemoteShell {
            script: format!("mkdir -p {remote_dir_q} {models_dir_q}"),
            plain_stdin: None,
            redacted_stdin: None,
        },
    });

    // 2. Upload aarch64-unknown-linux-musl dotdot binary.
    let bin_source = resolve_satellite_binary_source(config);
    ensure_binary_supports_config(config, &bin_source)?;
    steps.push(DeployStep {
        name: "upload-binary".to_string(),
        summary: format!("Install aarch64 dotdot binary to {remote_bin}"),
        action: StepAction::UploadBinary {
            source: bin_source,
            remote_path: remote_bin.clone(),
            mode: "755",
        },
    });

    // 3. Optional wake-word dependencies (onnxruntime + libsherpa-onnx-c-api.so + KWS model).
    if config.satellite.enable_wake_word {
        steps.push(DeployStep {
            name: "install-onnxruntime".to_string(),
            summary: "Install onnxruntime runtime library via apk".to_string(),
            action: StepAction::RemoteShell {
                script: "apk add --no-cache onnxruntime".to_string(),
                plain_stdin: None,
                redacted_stdin: None,
            },
        });

        if let Some(local_lib) = resolve_sherpa_lib_path(config) {
            steps.push(DeployStep {
                name: "upload-sherpa-lib".to_string(),
                summary: format!("Install libsherpa-onnx-c-api.so to {SHERPA_REMOTE_LIB_PATH}"),
                action: StepAction::UploadBinary {
                    source: BinarySource::LocalFile(local_lib),
                    remote_path: SHERPA_REMOTE_LIB_PATH.to_string(),
                    mode: "755",
                },
            });
        } else {
            steps.push(DeployStep {
                name: "verify-sherpa-lib".to_string(),
                summary: "Verify libsherpa-onnx-c-api.so is installed on Echo Dot".to_string(),
                action: StepAction::RemoteShell {
                    script: "if [ ! -f /var/lib/dotdot/lib/libsherpa-onnx-c-api.so ] && \
                             [ ! -f /usr/local/lib/libsherpa-onnx-c-api.so ] && \
                             [ ! -f /usr/lib/libsherpa-onnx-c-api.so ]; then \
                               echo 'libsherpa-onnx-c-api.so not found; set deploy.sherpa_lib_path or follow docs/WAKEWORD.md' >&2; \
                               exit 1; \
                             fi"
                    .to_string(),
                    plain_stdin: None,
                    redacted_stdin: None,
                },
            });
        }

        steps.push(DeployStep {
            name: "ensure-kws-model".to_string(),
            summary: format!("Ensure sherpa-onnx KWS model is unpacked under {models_dir}"),
            action: StepAction::StreamModelTarball {
                url: KWS_MODEL_TARBALL_URL.to_string(),
                remote_model_dir: config.satellite.wake_word_model.clone(),
                remote_models_root: models_dir,
            },
        });
    }

    // 4. Stage the satellite-only TOML config. It replaces the installed config only after
    //    the preflight check (step 9) accepts it, so a bad config never reaches the next boot.
    let sat_toml = render_satellite_toml(config)?;
    let remote_cfg_q = shell_quote(&remote_cfg);
    let staged_cfg_q = shell_quote(&staged_cfg);
    steps.push(DeployStep {
        name: "write-config".to_string(),
        summary: format!("Stage satellite-only config at {staged_cfg}"),
        action: StepAction::RemoteShell {
            script: format!("cat > {staged_cfg_q} && chmod 644 {staged_cfg_q}"),
            plain_stdin: Some(sat_toml),
            redacted_stdin: None,
        },
    });

    // 5. Stream `.env` with mode 0600 via stdin (never in command args or logs!).
    let remote_env_q = shell_quote(&remote_env);
    let dotenv_payload = format!("{}={}\n", config.satellite.auth_token_env, token);
    steps.push(DeployStep {
        name: "write-dotenv".to_string(),
        summary: format!(
            "Stream {} into {remote_env} (mode 0600)",
            config.satellite.auth_token_env
        ),
        action: StepAction::RemoteShell {
            script: format!("umask 077 && cat > {remote_env_q} && chmod 600 {remote_env_q}"),
            plain_stdin: None,
            redacted_stdin: Some(dotenv_payload),
        },
    });

    // 6. Install OpenRC init script.
    steps.push(DeployStep {
        name: "install-openrc-initd".to_string(),
        summary: "Install /etc/init.d/dotdot-satellite".to_string(),
        action: StepAction::RemoteShell {
            script: "cat > /etc/init.d/dotdot-satellite && chmod 755 /etc/init.d/dotdot-satellite"
                .to_string(),
            plain_stdin: Some(OPENRC_INITD.to_string()),
            redacted_stdin: None,
        },
    });

    // 7. Install OpenRC conf.d defaults.
    let confd = render_openrc_confd(config);
    steps.push(DeployStep {
        name: "install-openrc-confd".to_string(),
        summary: "Install /etc/conf.d/dotdot-satellite".to_string(),
        action: StepAction::RemoteShell {
            script: "cat > /etc/conf.d/dotdot-satellite && chmod 644 /etc/conf.d/dotdot-satellite"
                .to_string(),
            plain_stdin: Some(confd),
            redacted_stdin: None,
        },
    });

    // 8. Ensure biscuit-mic-hub is enabled and running BEFORE strict hardware preflight.
    steps.push(DeployStep {
        name: "ensure-mic-hub".to_string(),
        summary: "Enable and ensure biscuit-mic-hub is running".to_string(),
        action: StepAction::RemoteShell {
            script: "if [ -x /etc/init.d/biscuit-mic-hub ]; then \
                        rc-update add biscuit-mic-hub default && \
                        (rc-service biscuit-mic-hub status >/dev/null 2>&1 || rc-service biscuit-mic-hub start); \
                     fi"
            .to_string(),
            plain_stdin: None,
            redacted_stdin: None,
        },
    });

    // 9. Run remote preflight check (`dotdot satellite check --strict`) on the staged config.
    let remote_bin_q = shell_quote(&remote_bin);
    steps.push(DeployStep {
        name: "preflight-check".to_string(),
        summary: format!("Run `{remote_bin} satellite check --strict` on the staged config"),
        action: StepAction::RemoteShell {
            script: format!(
                "{remote_bin_q} satellite check --strict --config {staged_cfg_q} --dotenv {remote_env_q}"
            ),
            plain_stdin: None,
            redacted_stdin: None,
        },
    });

    // 10. Preflight passed: move the staged config into place.
    steps.push(DeployStep {
        name: "install-config".to_string(),
        summary: format!("Install checked config at {remote_cfg}"),
        action: StepAction::RemoteShell {
            script: format!("mv -f {staged_cfg_q} {remote_cfg_q}"),
            plain_stdin: None,
            redacted_stdin: None,
        },
    });

    // 11. Enable and restart dotdot-satellite via OpenRC.
    steps.push(DeployStep {
        name: "restart-service".to_string(),
        summary: "Enable and restart dotdot-satellite via OpenRC".to_string(),
        action: StepAction::RemoteShell {
            script: "rc-update add dotdot-satellite default && rc-service dotdot-satellite restart"
                .to_string(),
            plain_stdin: None,
            redacted_stdin: None,
        },
    });

    Ok(steps)
}

pub fn format_dry_run_plan(steps: &[DeployStep], ssh_host: &str) -> String {
    let mut out = format!("Dry-run deploy plan for ssh target `{ssh_host}`:\n");
    for (idx, step) in steps.iter().enumerate() {
        out.push_str(&format!("  {}. {}\n", idx + 1, step.describe()));
    }
    out
}

async fn download_bytes(url: &str) -> Result<Vec<u8>> {
    info!(%url, "Downloading artifact over HTTPS");
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(180))
        .build()
        .context("failed to initialize HTTP client")?;
    let resp = client
        .get(url)
        .send()
        .await
        .with_context(|| format!("failed to download {url}"))?;
    if !resp.status().is_success() {
        bail!("download {url} failed with HTTP {}", resp.status());
    }
    let bytes = resp
        .bytes()
        .await
        .with_context(|| format!("failed reading response body from {url}"))?;
    Ok(bytes.to_vec())
}

fn wrap_remote_privilege(script: &str) -> String {
    let quoted = shell_quote(script);
    format!("if [ \"$(id -u)\" -eq 0 ]; then sh -c {quoted}; else sudo -n sh -c {quoted}; fi")
}

async fn run_ssh_script(
    ssh_host: &str,
    script: &str,
    stdin_bytes: Option<&[u8]>,
) -> Result<String> {
    let remote_cmd = wrap_remote_privilege(script);
    let mut cmd = Command::new("ssh");
    cmd.args([
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=10",
        "--",
        ssh_host,
        &remote_cmd,
    ])
    .stdout(Stdio::piped())
    .stderr(Stdio::piped());

    if stdin_bytes.is_some() {
        cmd.stdin(Stdio::piped());
    } else {
        cmd.stdin(Stdio::null());
    }

    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed to spawn ssh for host `{ssh_host}`"))?;

    if let Some(payload) = stdin_bytes
        && let Some(mut stdin) = child.stdin.take()
    {
        stdin
            .write_all(payload)
            .await
            .context("failed writing stdin to ssh process")?;
        stdin.shutdown().await?;
    }

    let output = child.wait_with_output().await?;
    let stdout = String::from_utf8_lossy(&output.stdout).to_string();
    let stderr = String::from_utf8_lossy(&output.stderr).to_string();
    if !output.status.success() {
        bail!(
            "ssh command failed on `{ssh_host}` (status {}): {}",
            output.status,
            stderr.trim()
        );
    }
    Ok(stdout)
}

async fn upload_binary_via_ssh(
    ssh_host: &str,
    source: &BinarySource,
    remote_path: &str,
    mode: &str,
) -> Result<()> {
    let parent = Path::new(remote_path)
        .parent()
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_else(|| "/".to_string());
    let parent_q = shell_quote(&parent);
    let tmp_path = format!("{remote_path}.tmp");
    let tmp_q = shell_quote(&tmp_path);
    let dst_q = shell_quote(remote_path);

    match source {
        BinarySource::LocalFile(path) => {
            let bytes = tokio::fs::read(path)
                .await
                .with_context(|| format!("failed to read local artifact {}", path.display()))?;
            let script = format!(
                "mkdir -p {parent_q} && cat > {tmp_q} && chmod {mode} {tmp_q} && mv -f {tmp_q} {dst_q}"
            );
            run_ssh_script(ssh_host, &script, Some(&bytes)).await?;
        }
        BinarySource::ReleaseTarball { url, checksums_url } => {
            let tarball = download_bytes(url).await?;
            // Fetch SHA256SUMS.txt and verify via local `sha256sum` if available.
            if let Ok(sums_bytes) = download_bytes(checksums_url).await {
                let sums = String::from_utf8_lossy(&sums_bytes);
                let asset_name = url.rsplit('/').next().unwrap_or("");
                if let Some(expected_hash) = sums.lines().find_map(|line| {
                    let mut parts = line.split_whitespace();
                    let hash = parts.next()?;
                    let name = parts.next()?.trim_start_matches('*');
                    (name == asset_name).then_some(hash.to_string())
                }) {
                    verify_sha256_local(&tarball, &expected_hash, asset_name).await?;
                }
            }
            let script = format!(
                "mkdir -p {parent_q} && tar -xzOf - dotdot > {tmp_q} && chmod {mode} {tmp_q} && mv -f {tmp_q} {dst_q}"
            );
            run_ssh_script(ssh_host, &script, Some(&tarball)).await?;
        }
    }
    Ok(())
}

async fn verify_sha256_local(bytes: &[u8], expected: &str, label: &str) -> Result<()> {
    let Ok(mut child) = Command::new("sha256sum")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
    else {
        warn!("sha256sum not found locally; skipping archive digest check");
        return Ok(());
    };
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(bytes).await?;
        stdin.shutdown().await?;
    }
    let out = child.wait_with_output().await?;
    if !out.status.success() {
        bail!("sha256sum failed while verifying {label}");
    }
    let actual = String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_string();
    if actual != expected {
        bail!("SHA-256 mismatch for {label}: expected {expected}, got {actual}");
    }
    info!(%label, "Verified SHA-256 checksum");
    Ok(())
}

/// Deploy the single-binary Rust satellite to the Echo Dot over SSH.
pub async fn run_deploy(
    config: &AppConfig,
    dotenv_path: Option<&Path>,
    dry_run: bool,
) -> Result<()> {
    let token = match config.resolve_satellite_token(dotenv_path) {
        Ok(tok) => tok,
        Err(err) if dry_run => {
            warn!(%err, "Satellite token missing; continuing dry-run preview");
            String::new()
        }
        Err(err) => return Err(err.into()),
    };

    let steps = build_deploy_plan(config, &token)?;
    if dry_run {
        print!("{}", format_dry_run_plan(&steps, &config.deploy.ssh_host));
        return Ok(());
    }

    let ssh_host = &config.deploy.ssh_host;
    let total = steps.len();
    for (idx, step) in steps.iter().enumerate() {
        println!("[{}/{}] {}", idx + 1, total, step.summary);
        match &step.action {
            StepAction::RemoteShell {
                script,
                plain_stdin,
                redacted_stdin,
            } => {
                let stdin_bytes = redacted_stdin
                    .as_deref()
                    .or(plain_stdin.as_deref())
                    .map(str::as_bytes);
                let stdout = run_ssh_script(ssh_host, script, stdin_bytes).await?;
                if !stdout.trim().is_empty() {
                    print!("{stdout}");
                }
            }
            StepAction::UploadBinary {
                source,
                remote_path,
                mode,
            } => {
                upload_binary_via_ssh(ssh_host, source, remote_path, mode).await?;
            }
            StepAction::StreamModelTarball {
                url,
                remote_model_dir,
                remote_models_root,
            } => {
                let model_dir_q = shell_quote(remote_model_dir);
                let check = run_ssh_script(
                    ssh_host,
                    &format!("if [ -d {model_dir_q} ]; then echo PRESENT; fi"),
                    None,
                )
                .await?;
                if check.trim() == "PRESENT" {
                    info!(path = %remote_model_dir, "KWS model already present on Echo Dot");
                } else {
                    let tarball = download_bytes(url).await?;
                    let models_root_q = shell_quote(remote_models_root);
                    let script =
                        format!("mkdir -p {models_root_q} && tar -xjf - -C {models_root_q}");
                    run_ssh_script(ssh_host, &script, Some(&tarball)).await?;
                }
            }
        }
    }

    println!("Deploy complete on `{ssh_host}`.");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dry_run_plan_redacts_secret_and_respects_wake_word_flag() {
        let mut cfg = AppConfig::default();
        cfg.deploy.ssh_host = "biscuit-test.local".to_string();
        cfg.satellite.enable_wake_word = false;

        let secret = "super-secret-deploy-token-9999";
        let steps_no_ww = build_deploy_plan(&cfg, secret).unwrap();
        let preview = format_dry_run_plan(&steps_no_ww, &cfg.deploy.ssh_host);

        assert!(
            !preview.contains(secret),
            "dry-run preview must NEVER leak secret token"
        );
        assert!(preview.contains("[stdin: <REDACTED>]"));
        assert!(preview.contains("chmod 600"));
        assert!(!steps_no_ww.iter().any(|s| s.name == "install-onnxruntime"));

        // Verify ensure-mic-hub runs BEFORE preflight-check.
        let hub_idx = steps_no_ww
            .iter()
            .position(|s| s.name == "ensure-mic-hub")
            .unwrap();
        let preflight_idx = steps_no_ww
            .iter()
            .position(|s| s.name == "preflight-check")
            .unwrap();
        assert!(hub_idx < preflight_idx);

        // Enabling wake word adds onnxruntime, sherpa lib verification/upload, and KWS model steps.
        cfg.satellite.enable_wake_word = true;
        let steps_ww = build_deploy_plan(&cfg, secret).unwrap();
        assert!(steps_ww.iter().any(|s| s.name == "install-onnxruntime"));
        assert!(steps_ww.iter().any(|s| s.name == "verify-sherpa-lib"));
        assert!(steps_ww.iter().any(|s| s.name == "ensure-kws-model"));
        assert!(!format_dry_run_plan(&steps_ww, &cfg.deploy.ssh_host).contains(secret));
    }

    #[test]
    fn satellite_toml_contains_only_satellite_section_and_validates() {
        let mut cfg = AppConfig::default();
        cfg.satellite.device_id = "echo-dot-kitchen".to_string();
        cfg.satellite.bridge_url = "ws://192.168.1.42:8765/ws".to_string();
        cfg.satellite.enable_wake_word = true;
        cfg.satellite.wake_word_phrase = "hey dot".to_string();

        let rendered = render_satellite_toml(&cfg).unwrap();
        assert!(rendered.contains("[satellite]"));
        assert!(!rendered.contains("[bridge]"));
        assert!(!rendered.contains("[backends"));
        assert!(!rendered.contains("[deploy]"));

        // Must parse back cleanly as a valid AppConfig.
        let parsed: AppConfig = toml::from_str(&rendered).unwrap();
        parsed.validate().unwrap();
        assert_eq!(parsed.satellite.device_id, "echo-dot-kitchen");
        assert!(parsed.satellite.enable_wake_word);
    }

    /// `[satellite]` exactly as v0.2.0 (`git show v0.2.0:src/config.rs`) parses it: strict, and
    /// without `allow_server_initiated_calls` or `proactive_earcon`.
    #[allow(dead_code)]
    #[derive(Debug, serde::Deserialize)]
    #[serde(default, deny_unknown_fields)]
    struct SatelliteConfigV020 {
        device_id: String,
        bridge_url: String,
        auth_token_env: String,
        assistant_mic_sock: String,
        call_mic_sock: String,
        ring_control_fifo: String,
        mute_state_file: String,
        pipewire_runtime_dir: String,
        action_button_device_name: String,
        action_button_keycode: u16,
        enable_action_button: bool,
        enable_wake_word: bool,
        wake_word_model: String,
        wake_word_phrase: String,
        wake_word_threshold: f32,
        wake_word_score: f32,
        wake_word_threads: i32,
        play_earcons: bool,
    }

    impl Default for SatelliteConfigV020 {
        fn default() -> Self {
            Self {
                device_id: "echo-dot-1".to_string(),
                bridge_url: "ws://127.0.0.1:8765/ws".to_string(),
                auth_token_env: "DOTDOT_TOKEN".to_string(),
                assistant_mic_sock: "/run/biscuit-mic/assistant.sock".to_string(),
                call_mic_sock: "/run/biscuit-mic/call.sock".to_string(),
                ring_control_fifo: "/run/biscuit-ring/control".to_string(),
                mute_state_file: "/run/biscuit-audio/muted".to_string(),
                pipewire_runtime_dir: "/run/pipewire".to_string(),
                action_button_device_name: "mt6779-keypad".to_string(),
                action_button_keycode: 583,
                enable_action_button: true,
                enable_wake_word: false,
                wake_word_model:
                    "/var/lib/dotdot/models/sherpa-onnx-kws-zipformer-gigaspeech-3.3M-2024-01-01"
                        .to_string(),
                wake_word_phrase: "hey dot".to_string(),
                wake_word_threshold: 0.25,
                wake_word_score: 1.5,
                wake_word_threads: 1,
                play_earcons: true,
            }
        }
    }

    #[derive(Debug, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct SatelliteOnlyV020 {
        #[allow(dead_code)]
        satellite: SatelliteConfigV020,
    }

    #[test]
    fn default_satellite_toml_parses_with_v0_2_0_satellite_config() {
        let rendered = render_satellite_toml(&AppConfig::default()).unwrap();
        assert!(!rendered.contains("allow_server_initiated_calls"));
        assert!(!rendered.contains("proactive_earcon"));
        toml::from_str::<SatelliteOnlyV020>(&rendered)
            .expect("default rendered config must stay readable by a v0.2.0 satellite");

        // Main still parses the trimmed config and fills in the defaults.
        let parsed: AppConfig = toml::from_str(&rendered).unwrap();
        assert!(!parsed.satellite.allow_server_initiated_calls);
        assert_eq!(parsed.satellite.proactive_earcon, "setup_mode");
    }

    #[test]
    fn satellite_toml_keeps_non_default_post_v0_2_0_fields() {
        let mut cfg = AppConfig::default();
        cfg.satellite.allow_server_initiated_calls = true;
        cfg.satellite.proactive_earcon = "wake".to_string();

        let rendered = render_satellite_toml(&cfg).unwrap();
        let parsed: AppConfig = toml::from_str(&rendered).unwrap();
        assert!(parsed.satellite.allow_server_initiated_calls);
        assert_eq!(parsed.satellite.proactive_earcon, "wake");
    }

    fn release_source() -> BinarySource {
        BinarySource::ReleaseTarball {
            url: GITHUB_RELEASE_ARCHIVE_URL.to_string(),
            checksums_url: GITHUB_RELEASE_CHECKSUMS_URL.to_string(),
        }
    }

    #[test]
    fn release_binary_refuses_server_initiated_call_opt_in() {
        let mut cfg = AppConfig::default();
        ensure_binary_supports_config(&cfg, &release_source()).unwrap();

        cfg.satellite.allow_server_initiated_calls = true;
        let err = ensure_binary_supports_config(&cfg, &release_source())
            .unwrap_err()
            .to_string();
        assert!(err.contains("allow_server_initiated_calls"), "{err}");
        assert!(err.contains("deploy.satellite_binary_path"), "{err}");

        // A binary built from this checkout understands the setting.
        let local = BinarySource::LocalFile(PathBuf::from("/tmp/dotdot"));
        ensure_binary_supports_config(&cfg, &local).unwrap();
    }

    #[test]
    fn release_binary_refuses_custom_proactive_earcon() {
        let mut cfg = AppConfig::default();
        cfg.satellite.proactive_earcon = "wake".to_string();
        let err = ensure_binary_supports_config(&cfg, &release_source())
            .unwrap_err()
            .to_string();
        assert!(err.contains("proactive_earcon"), "{err}");
    }

    #[test]
    fn deploy_plan_with_opt_in_fails_before_any_step_when_using_release() {
        let mut cfg = AppConfig::default();
        cfg.satellite.allow_server_initiated_calls = true;
        // Only meaningful when no local or configured ARM build is present.
        if resolve_satellite_binary_source(&cfg) != release_source() {
            return;
        }
        let err = build_deploy_plan(&cfg, "token").unwrap_err().to_string();
        assert!(err.contains("allow_server_initiated_calls"), "{err}");
    }

    fn shell_script<'a>(steps: &'a [DeployStep], name: &str) -> (usize, &'a str) {
        let idx = steps.iter().position(|s| s.name == name).unwrap();
        match &steps[idx].action {
            StepAction::RemoteShell { script, .. } => (idx, script.as_str()),
            other => panic!("{name} is not a remote shell step: {other:?}"),
        }
    }

    #[test]
    fn config_is_checked_while_staged_and_installed_only_after_preflight() {
        let mut cfg = AppConfig::default();
        cfg.deploy.remote_dir = "/var/lib/dotdot".to_string();
        let steps = build_deploy_plan(&cfg, "token").unwrap();

        let installed = "'/var/lib/dotdot/config.local.toml'";
        let staged = "'/var/lib/dotdot/config.local.toml.new'";

        let (write_idx, write) = shell_script(&steps, "write-config");
        assert_eq!(write, format!("cat > {staged} && chmod 644 {staged}"));

        let (preflight_idx, preflight) = shell_script(&steps, "preflight-check");
        assert!(
            preflight.contains(&format!("--config {staged} ")),
            "{preflight}"
        );

        let (install_idx, install) = shell_script(&steps, "install-config");
        assert_eq!(install, format!("mv -f {staged} {installed}"));

        let (restart_idx, _) = shell_script(&steps, "restart-service");
        assert!(write_idx < preflight_idx);
        assert!(preflight_idx < install_idx);
        assert!(install_idx < restart_idx);

        // Nothing before the preflight touches the installed config.
        for step in &steps[..preflight_idx] {
            if let StepAction::RemoteShell { script, .. } = &step.action {
                assert!(
                    !script.contains(installed),
                    "{} writes the installed config before preflight: {script}",
                    step.name
                );
            }
        }
    }

    #[test]
    fn embedded_openrc_initd_is_present() {
        assert!(OPENRC_INITD.contains("dotdot-satellite"));
        assert!(OPENRC_INITD.contains("taskset"));
    }
}
