use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};
use tracing::{debug, info, warn};

const FALLBACK_CHROME_MAJOR: u32 = 131;
const MAX_SAFE_TMPDIR_LEN: usize = 50;

pub const CANDIDATE_CHROME_BINS: &[&str] = &[
    "/usr/bin/google-chrome-stable",
    "/usr/bin/google-chrome",
    "/usr/bin/chromium",
    "/usr/bin/chromium-browser",
    "/usr/bin/brave",
];

#[derive(Debug, Error)]
pub enum CdpError {
    #[error(
        "no Chrome/Chromium binary found (install chromium/google-chrome or set executable_path)"
    )]
    BrowserNotFound,
    #[error("failed to launch Chrome: {0}")]
    Launch(String),
    #[error("CDP transport error: {0}")]
    Transport(String),
    #[error("CDP protocol error on {method}: {message}")]
    Protocol { method: String, message: String },
    #[error("timed out waiting for {0}")]
    Timeout(String),
}

pub fn find_chrome_binary(configured: &str) -> Result<PathBuf, CdpError> {
    let trimmed = configured.trim();
    if !trimmed.is_empty() {
        let expanded = crate::config::expand_tilde(trimmed);
        if expanded.is_file() {
            return Ok(expanded);
        }
        return Err(CdpError::Launch(format!(
            "configured executable_path does not exist: {}",
            expanded.display()
        )));
    }
    for candidate in CANDIDATE_CHROME_BINS {
        let p = Path::new(candidate);
        if p.is_file() {
            return Ok(p.to_path_buf());
        }
    }
    Err(CdpError::BrowserNotFound)
}

pub fn detect_desktop_user_agent(binary: &Path) -> String {
    let major = std::process::Command::new(binary)
        .arg("--version")
        .output()
        .ok()
        .and_then(|out| {
            if !out.status.success() {
                return None;
            }
            let text = String::from_utf8_lossy(&out.stdout);
            text.split_whitespace().find_map(|tok| {
                let mut parts = tok.split('.');
                let major = parts.next()?.parse::<u32>().ok()?;
                let _minor = parts.next()?.parse::<u32>().ok()?;
                let _build = parts.next()?.parse::<u32>().ok()?;
                Some(major)
            })
        })
        .unwrap_or(FALLBACK_CHROME_MAJOR);
    format!(
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/{major}.0.0.0 Safari/537.36"
    )
}

#[derive(Debug, Clone)]
pub struct ChromeLaunchOptions {
    pub executable_path: PathBuf,
    pub profile_dir: PathBuf,
    pub headless: bool,
    pub extra_env: HashMap<String, String>,
    pub grant_mic_origin: Option<String>,
    pub start_url: Option<String>,
}

pub struct CdpBrowser {
    child: Child,
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    next_id: u64,
    session_id: String,
    target_id: String,
}

impl CdpBrowser {
    pub async fn launch(opts: ChromeLaunchOptions) -> Result<Self, CdpError> {
        std::fs::create_dir_all(&opts.profile_dir).map_err(|e| {
            CdpError::Launch(format!(
                "unable to create profile dir {}: {e}",
                opts.profile_dir.display()
            ))
        })?;

        let mut args = vec![
            "--remote-debugging-port=0".to_string(),
            format!("--user-data-dir={}", opts.profile_dir.display()),
            "--use-fake-ui-for-media-stream".to_string(),
            "--autoplay-policy=no-user-gesture-required".to_string(),
            "--disable-blink-features=AutomationControlled".to_string(),
            "--no-first-run".to_string(),
            "--no-default-browser-check".to_string(),
            "--disable-background-timer-throttling".to_string(),
            "--disable-renderer-backgrounding".to_string(),
            "--window-size=1280,800".to_string(),
        ];

        if opts.headless {
            args.push("--headless=new".to_string());
            let ua = detect_desktop_user_agent(&opts.executable_path);
            args.push(format!("--user-agent={ua}"));
        }

        args.push(
            opts.start_url
                .clone()
                .unwrap_or_else(|| "about:blank".to_string()),
        );

        let mut cmd = Command::new(&opts.executable_path);
        cmd.args(&args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        // Protect Chrome's internal Unix sockets from overly long inherited TMPDIR paths.
        let inherited_tmpdir = opts
            .extra_env
            .get("TMPDIR")
            .cloned()
            .or_else(|| std::env::var("TMPDIR").ok());
        if let Some(tmp) = inherited_tmpdir
            && tmp.len() > MAX_SAFE_TMPDIR_LEN
            && Path::new("/tmp").is_dir()
        {
            cmd.env("TMPDIR", "/tmp");
        }
        for (k, v) in &opts.extra_env {
            cmd.env(k, v);
        }

        info!(
            binary = %opts.executable_path.display(),
            profile = %opts.profile_dir.display(),
            headless = opts.headless,
            "Launching Chrome with raw CDP"
        );
        let mut child = cmd
            .spawn()
            .map_err(|e| CdpError::Launch(format!("spawn failed: {e}")))?;

        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| CdpError::Launch("Chrome stderr not piped".into()))?;
        let mut lines = BufReader::new(stderr).lines();
        let mut seen_stderr = Vec::new();
        let ws_url = tokio::time::timeout(Duration::from_secs(15), async {
            while let Ok(Some(line)) = lines.next_line().await {
                if let Some(idx) = line.find("ws://") {
                    return Ok::<String, CdpError>(line[idx..].trim().to_string());
                }
                if seen_stderr.len() < 12 {
                    seen_stderr.push(line);
                }
            }
            Err(CdpError::Launch(format!(
                "Chrome exited before printing DevTools URL (stderr: {})",
                seen_stderr.join(" | ")
            )))
        })
        .await
        .map_err(|_| CdpError::Timeout("Chrome DevTools WebSocket URL".into()))??;

        // Keep draining stderr in the background so Chrome never stalls on pipe backpressure.
        tokio::spawn(async move {
            while let Ok(Some(line)) = lines.next_line().await {
                debug!(target: "dotdot::chrome_stderr", "{line}");
            }
        });

        let (ws, _) = connect_async(&ws_url)
            .await
            .map_err(|e| CdpError::Transport(format!("connect {ws_url}: {e}")))?;

        let mut browser = Self {
            child,
            ws,
            next_id: 1,
            session_id: String::new(),
            target_id: String::new(),
        };

        if let Some(origin) = opts.grant_mic_origin
            && let Err(err) = browser
                .call_browser(
                    "Browser.grantPermissions",
                    json!({
                        "origin": origin,
                        "permissions": ["audioCapture"],
                    }),
                )
                .await
        {
            warn!(%err, "Browser.grantPermissions failed (continuing with --use-fake-ui-for-media-stream)");
        }

        browser.attach_page_target().await?;
        Ok(browser)
    }

    async fn attach_page_target(&mut self) -> Result<(), CdpError> {
        let deadline = Instant::now() + Duration::from_secs(10);
        let target_id = loop {
            let targets = self.call_browser("Target.getTargets", json!({})).await?;
            if let Some(id) = targets["targetInfos"].as_array().and_then(|arr| {
                arr.iter()
                    .find(|t| t["type"].as_str() == Some("page"))
                    .and_then(|t| t["targetId"].as_str())
                    .map(ToString::to_string)
            }) {
                break id;
            }
            if Instant::now() >= deadline {
                let created = self
                    .call_browser("Target.createTarget", json!({ "url": "about:blank" }))
                    .await?;
                break created["targetId"]
                    .as_str()
                    .ok_or_else(|| {
                        CdpError::Transport("Target.createTarget missing targetId".into())
                    })?
                    .to_string();
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        };

        let attached = self
            .call_browser(
                "Target.attachToTarget",
                json!({ "targetId": target_id, "flatten": true }),
            )
            .await?;
        let session_id = attached["sessionId"]
            .as_str()
            .ok_or_else(|| CdpError::Transport("Target.attachToTarget missing sessionId".into()))?
            .to_string();

        self.target_id = target_id;
        self.session_id = session_id;
        Ok(())
    }

    pub async fn call_browser(&mut self, method: &str, params: Value) -> Result<Value, CdpError> {
        self.call_raw(method, params, None).await
    }

    pub async fn call_page(&mut self, method: &str, params: Value) -> Result<Value, CdpError> {
        let sid = self.session_id.clone();
        self.call_raw(method, params, Some(&sid)).await
    }

    async fn call_raw(
        &mut self,
        method: &str,
        params: Value,
        session_id: Option<&str>,
    ) -> Result<Value, CdpError> {
        let id = self.next_id;
        self.next_id += 1;

        let mut req = json!({
            "id": id,
            "method": method,
            "params": params,
        });
        if let Some(sid) = session_id {
            req["sessionId"] = Value::String(sid.to_string());
        }

        self.ws
            .send(Message::Text(req.to_string().into()))
            .await
            .map_err(|e| CdpError::Transport(format!("send {method}: {e}")))?;

        let response = tokio::time::timeout(Duration::from_secs(20), async {
            while let Some(msg) = self.ws.next().await {
                let msg = msg.map_err(|e| CdpError::Transport(format!("recv {method}: {e}")))?;
                match msg {
                    Message::Text(text) => {
                        let parsed: Value = serde_json::from_str(&text)
                            .map_err(|e| CdpError::Transport(format!("json decode: {e}")))?;
                        if parsed.get("id").and_then(Value::as_u64) == Some(id) {
                            if let Some(err) = parsed.get("error") {
                                return Err(CdpError::Protocol {
                                    method: method.to_string(),
                                    message: err.to_string(),
                                });
                            }
                            return Ok(parsed.get("result").cloned().unwrap_or(Value::Null));
                        }
                    }
                    Message::Close(_) => {
                        return Err(CdpError::Transport(format!(
                            "CDP closed while awaiting {method}"
                        )));
                    }
                    _ => {}
                }
            }
            Err(CdpError::Transport(format!(
                "CDP stream ended awaiting {method}"
            )))
        })
        .await
        .map_err(|_| CdpError::Timeout(format!("CDP response for {method}")))??;

        Ok(response)
    }

    pub async fn navigate(&mut self, url: &str) -> Result<(), CdpError> {
        self.call_page("Page.navigate", json!({ "url": url }))
            .await?;
        Ok(())
    }

    pub async fn eval_json(&mut self, expression: &str) -> Result<Value, CdpError> {
        let res = self
            .call_page(
                "Runtime.evaluate",
                json!({
                    "expression": expression,
                    "returnByValue": true,
                    "awaitPromise": true,
                }),
            )
            .await?;
        if let Some(exc) = res.get("exceptionDetails") {
            return Err(CdpError::Protocol {
                method: "Runtime.evaluate".to_string(),
                message: exc.to_string(),
            });
        }
        Ok(res["result"]["value"].clone())
    }

    pub async fn current_url(&mut self) -> Result<String, CdpError> {
        let v = self.eval_json("window.location.href").await?;
        Ok(v.as_str().unwrap_or_default().to_string())
    }

    /// Find the first visible element matching any CSS selector in `selectors` and return `(selector, cx, cy)`.
    pub async fn find_visible_selector(
        &mut self,
        selectors: &[String],
    ) -> Result<Option<(String, f64, f64)>, CdpError> {
        if selectors.is_empty() {
            return Ok(None);
        }
        let sel_json =
            serde_json::to_string(selectors).map_err(|e| CdpError::Transport(e.to_string()))?;
        let js = format!(
            r#"(() => {{
                const sels = {sel_json};
                for (const sel of sels) {{
                    try {{
                        const els = document.querySelectorAll(sel);
                        for (const el of els) {{
                            const r = el.getBoundingClientRect();
                            const style = window.getComputedStyle(el);
                            if (r.width > 0 && r.height > 0 && style.visibility !== 'hidden' && style.display !== 'none' && !el.disabled) {{
                                return {{ sel, x: r.left + r.width / 2, y: r.top + r.height / 2 }};
                            }}
                        }}
                    }} catch (_) {{}}
                }}
                return null;
            }})()"#
        );
        let val = self.eval_json(&js).await?;
        if val.is_null() {
            return Ok(None);
        }
        let Some(sel) = val.get("sel").and_then(Value::as_str) else {
            return Ok(None);
        };
        let x = val.get("x").and_then(Value::as_f64).unwrap_or(0.0);
        let y = val.get("y").and_then(Value::as_f64).unwrap_or(0.0);
        Ok(Some((sel.to_string(), x, y)))
    }

    /// Dispatch a trusted mouse click (`isTrusted: true`) at `(x, y)` via CDP Input domain.
    pub async fn click_at(&mut self, x: f64, y: f64) -> Result<(), CdpError> {
        self.call_page(
            "Input.dispatchMouseEvent",
            json!({ "type": "mouseMoved", "x": x, "y": y }),
        )
        .await?;
        self.call_page(
            "Input.dispatchMouseEvent",
            json!({
                "type": "mousePressed",
                "x": x,
                "y": y,
                "button": "left",
                "clickCount": 1,
            }),
        )
        .await?;
        self.call_page(
            "Input.dispatchMouseEvent",
            json!({
                "type": "mouseReleased",
                "x": x,
                "y": y,
                "button": "left",
                "clickCount": 1,
            }),
        )
        .await?;
        Ok(())
    }

    /// Wait until any selector in `selectors` becomes visible, then click it with a trusted CDP mouse click.
    pub async fn wait_and_click_first(
        &mut self,
        selectors: &[String],
        timeout: Duration,
    ) -> Result<Option<String>, CdpError> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some((sel, x, y)) = self.find_visible_selector(selectors).await? {
                self.click_at(x, y).await?;
                return Ok(Some(sel));
            }
            if Instant::now() >= deadline {
                return Ok(None);
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Focus the first visible element matching `selectors` and select all of its content,
    /// so the next [`Self::insert_text`] replaces whatever was there. Returns `false` when no
    /// such element is visible.
    pub async fn select_all_in(&mut self, selectors: &[String]) -> Result<bool, CdpError> {
        let find = first_visible_element_js(selectors)?;
        let js = format!(
            r#"(() => {{
                const el = {find};
                if (!el) return false;
                el.focus();
                if (el.tagName === 'TEXTAREA' || el.tagName === 'INPUT') {{
                    el.select();
                }} else {{
                    const range = document.createRange();
                    range.selectNodeContents(el);
                    const sel = window.getSelection();
                    sel.removeAllRanges();
                    sel.addRange(range);
                }}
                return true;
            }})()"#
        );
        Ok(self.eval_json(&js).await?.as_bool().unwrap_or(false))
    }

    /// Text of the first visible element matching `selectors`: `value` for form fields,
    /// `innerText` otherwise. `None` when no such element is visible.
    pub async fn visible_text(&mut self, selectors: &[String]) -> Result<Option<String>, CdpError> {
        let find = first_visible_element_js(selectors)?;
        let js = format!(
            r#"(() => {{
                const el = {find};
                if (!el) return null;
                return (el.tagName === 'TEXTAREA' || el.tagName === 'INPUT') ? el.value : el.innerText;
            }})()"#
        );
        Ok(self.eval_json(&js).await?.as_str().map(str::to_string))
    }

    pub async fn insert_text(&mut self, text: &str) -> Result<(), CdpError> {
        self.call_page("Input.insertText", json!({ "text": text }))
            .await?;
        Ok(())
    }

    pub fn is_alive(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }

    pub async fn wait_for_exit(&mut self) -> std::io::Result<std::process::ExitStatus> {
        self.child.wait().await
    }

    pub async fn close(mut self) {
        let _ = self.call_browser("Browser.close", json!({})).await;
        let _ = self.ws.close(None).await;
        let _ = tokio::time::timeout(Duration::from_secs(3), self.child.wait()).await;
        let _ = self.child.kill().await;
    }
}

/// A JS expression for the first visible element matching any of `selectors`, or `null`.
/// Uses the same visibility rule as [`CdpBrowser::find_visible_selector`].
fn first_visible_element_js(selectors: &[String]) -> Result<String, CdpError> {
    let sel_json =
        serde_json::to_string(selectors).map_err(|e| CdpError::Transport(e.to_string()))?;
    Ok(format!(
        r#"(() => {{
            for (const sel of {sel_json}) {{
                try {{
                    for (const el of document.querySelectorAll(sel)) {{
                        const r = el.getBoundingClientRect();
                        const style = window.getComputedStyle(el);
                        if (r.width > 0 && r.height > 0 && style.visibility !== 'hidden' && style.display !== 'none' && !el.disabled) {{
                            return el;
                        }}
                    }}
                }} catch (_) {{}}
            }}
            return null;
        }})()"#
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn desktop_ua_has_linux_chrome_format() {
        let ua = detect_desktop_user_agent(Path::new("/nonexistent/chrome"));
        assert!(ua.contains("Mozilla/5.0 (X11; Linux x86_64)"));
        assert!(ua.contains("Chrome/131.0.0.0"));
    }

    /// Drives the composer helpers against a local page, the way `submit_prompt` does.
    #[tokio::test]
    #[ignore = "requires a local Chrome/Chromium; run with --ignored"]
    async fn select_all_then_insert_replaces_leftover_draft() {
        let profile = tempfile::tempdir().unwrap();
        let page = "data:text/html,<textarea id='ta'>old draft</textarea>\
                    <div id='ce' contenteditable='true'><p>old draft</p></div>";
        let mut browser = CdpBrowser::launch(ChromeLaunchOptions {
            executable_path: find_chrome_binary("").expect("Chrome/Chromium not found"),
            profile_dir: profile.path().to_path_buf(),
            headless: true,
            extra_env: HashMap::new(),
            grant_mic_origin: None,
            start_url: Some(page.to_string()),
        })
        .await
        .expect("launch Chrome");
        for sel in ["#ta", "#ce"] {
            let sels = vec![sel.to_string()];
            let deadline = Instant::now() + Duration::from_secs(10);
            while browser.visible_text(&sels).await.unwrap().is_none() {
                assert!(Instant::now() < deadline, "{sel} never became visible");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            assert_eq!(
                browser.visible_text(&sels).await.unwrap().unwrap().trim(),
                "old draft"
            );
            assert!(browser.select_all_in(&sels).await.unwrap());
            browser.insert_text("new prompt").await.unwrap();
            assert_eq!(
                browser.visible_text(&sels).await.unwrap().unwrap().trim(),
                "new prompt",
                "{sel}"
            );
        }
        assert!(
            !browser
                .select_all_in(&["#missing".to_string()])
                .await
                .unwrap()
        );
        browser.close().await;
    }
}
