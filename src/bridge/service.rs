use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail};

pub const USER_SERVICE_NAME: &str = "dotdot-bridge.service";

fn systemd_quote(path: &Path) -> String {
    let raw = path.display().to_string();
    if raw.contains(|c: char| c.is_whitespace() || c == '"' || c == '\\') {
        let escaped = raw.replace('\\', "\\\\").replace('"', "\\\"");
        format!("\"{escaped}\"")
    } else {
        raw
    }
}

fn absolutize(path: &Path) -> Result<PathBuf> {
    if path.exists() {
        return path
            .canonicalize()
            .with_context(|| format!("failed to canonicalize {}", path.display()));
    }
    if path.is_absolute() {
        return Ok(path.to_path_buf());
    }
    Ok(std::env::current_dir()?.join(path))
}

pub fn default_user_service_path() -> Result<PathBuf> {
    if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME")
        && !xdg.trim().is_empty()
    {
        return Ok(PathBuf::from(xdg)
            .join("systemd")
            .join("user")
            .join(USER_SERVICE_NAME));
    }
    let home = std::env::var("HOME").context("HOME environment variable is not set")?;
    Ok(PathBuf::from(home)
        .join(".config")
        .join("systemd")
        .join("user")
        .join(USER_SERVICE_NAME))
}

pub fn render_user_service_unit(
    exe_path: &Path,
    config_path: &Path,
    dotenv_path: Option<&Path>,
) -> String {
    let workdir = config_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("/"));

    let mut exec_start = format!(
        "{} bridge --config {}",
        systemd_quote(exe_path),
        systemd_quote(config_path)
    );
    if let Some(dotenv) = dotenv_path {
        exec_start.push_str(&format!(" --dotenv {}", systemd_quote(dotenv)));
    }

    format!(
        "[Unit]\n\
         Description=dotdot Wi-Fi Voice Bridge\n\
         After=network-online.target pipewire.service pipewire-pulse.service\n\
         Wants=network-online.target\n\
         \n\
         [Service]\n\
         Type=simple\n\
         WorkingDirectory={}\n\
         ExecStart={exec_start}\n\
         Restart=on-failure\n\
         RestartSec=3\n\
         \n\
         [Install]\n\
         WantedBy=default.target\n",
        systemd_quote(workdir)
    )
}

fn run_systemctl_user(args: &[&str]) -> Result<()> {
    let out = Command::new("systemctl")
        .arg("--user")
        .args(args)
        .output()
        .with_context(|| format!("failed to run `systemctl --user {}`", args.join(" ")))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
        bail!("`systemctl --user {}` failed: {stderr}", args.join(" "));
    }
    Ok(())
}

/// Install and enable `~/.config/systemd/user/dotdot-bridge.service` (or preview with `dry_run`).
pub fn run_install_service(
    config_path: &Path,
    dotenv_path: Option<&Path>,
    dry_run: bool,
) -> Result<PathBuf> {
    let exe_path =
        std::env::current_exe().context("failed to determine current dotdot executable path")?;
    let abs_config = absolutize(config_path)?;
    let abs_dotenv = match dotenv_path {
        Some(p) => Some(absolutize(p)?),
        None => None,
    };

    let unit_path = default_user_service_path()?;
    let unit_contents = render_user_service_unit(&exe_path, &abs_config, abs_dotenv.as_deref());

    if dry_run {
        println!(
            "Dry-run: would write systemd user unit to {}",
            unit_path.display()
        );
        println!("---");
        print!("{unit_contents}");
        println!("---");
        println!("Dry-run: would run:");
        println!("  systemctl --user daemon-reload");
        println!("  systemctl --user enable --now {USER_SERVICE_NAME}");
        return Ok(unit_path);
    }

    if let Some(parent) = unit_path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    fs::write(&unit_path, &unit_contents)
        .with_context(|| format!("failed to write {}", unit_path.display()))?;

    run_systemctl_user(&["daemon-reload"])?;
    run_systemctl_user(&["enable", "--now", USER_SERVICE_NAME])?;

    println!("Installed and enabled {}", unit_path.display());
    println!("Check status with: systemctl --user status {USER_SERVICE_NAME}");
    println!("View logs with:    journalctl --user -u {USER_SERVICE_NAME} -f");
    Ok(unit_path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_systemd_unit_with_and_without_dotenv() {
        let unit = render_user_service_unit(
            Path::new("/usr/local/bin/dotdot"),
            Path::new("/home/alice/.config/dotdot/config.local.toml"),
            Some(Path::new("/home/alice/.config/dotdot/.env")),
        );
        assert!(unit.contains("WorkingDirectory=/home/alice/.config/dotdot"));
        assert!(unit.contains(
            "ExecStart=/usr/local/bin/dotdot bridge --config /home/alice/.config/dotdot/config.local.toml --dotenv /home/alice/.config/dotdot/.env"
        ));
        assert!(unit.contains("WantedBy=default.target"));

        let unit_no_env = render_user_service_unit(
            Path::new("/opt/my bin/dotdot"),
            Path::new("/etc/dotdot/config.toml"),
            None,
        );
        assert!(unit_no_env.contains(
            "ExecStart=\"/opt/my bin/dotdot\" bridge --config /etc/dotdot/config.toml\n"
        ));
        assert!(!unit_no_env.contains("--dotenv"));
    }
}
