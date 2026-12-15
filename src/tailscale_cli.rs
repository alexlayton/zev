//! Driving the host's own Tailscale install through its `tailscale` CLI.
//!
//! tailscale-rs (the embedded node) cannot get HTTPS certificates or host a
//! Tailscale Service, so the default `serve` mode hands both to the system
//! daemon instead: `tailscale serve --service=svc:<name>` terminates TLS for
//! `<name>.<tailnet>.ts.net` and proxies to zev on loopback. `connect` uses the
//! same CLI to learn the tailnet's MagicDNS suffix.

use std::ffi::OsStr;
use std::path::PathBuf;
use std::process::Stdio;

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use tokio::process::Command;

/// Environment variable naming the `tailscale` binary explicitly.
pub const TAILSCALE_BIN_ENV: &str = "ZEV_TAILSCALE";

/// The host's `tailscale` CLI.
#[derive(Debug, Clone)]
pub struct TailscaleCli {
    program: PathBuf,
}

impl TailscaleCli {
    /// Find the CLI: `$ZEV_TAILSCALE`, then `PATH`, then the standard install
    /// locations (the macOS app bundle doesn't put `tailscale` on `PATH`).
    pub fn locate() -> Result<Self> {
        if let Some(program) = std::env::var_os(TAILSCALE_BIN_ENV) {
            return Ok(Self {
                program: program.into(),
            });
        }

        let exe = if cfg!(windows) {
            "tailscale.exe"
        } else {
            "tailscale"
        };
        let on_path = std::env::var_os("PATH")
            .into_iter()
            .flat_map(|path| std::env::split_paths(&path).collect::<Vec<_>>())
            .map(|dir| dir.join(exe));
        let fallbacks = [
            "/Applications/Tailscale.app/Contents/MacOS/Tailscale",
            r"C:\Program Files\Tailscale\tailscale.exe",
        ]
        .into_iter()
        .map(PathBuf::from);

        on_path
            .chain(fallbacks)
            .find(|candidate| candidate.is_file())
            .map(|program| Self { program })
            .with_context(|| {
                format!(
                    "could not find the tailscale CLI; install Tailscale, put `tailscale` on \
                     PATH, or set {TAILSCALE_BIN_ENV}"
                )
            })
    }

    fn command<I, S>(&self, args: I) -> Command
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let mut command = Command::new(&self.program);
        command.args(args).stdin(Stdio::null()).kill_on_drop(true);
        command
    }

    /// `tailscale status --json`, without the peer list.
    pub async fn status(&self) -> Result<Status> {
        let output = self
            .command(["status", "--json", "--peers=false"])
            .output()
            .await
            .with_context(|| format!("running {} status", self.program.display()))?;
        if !output.status.success() {
            bail!(
                "`tailscale status` failed ({}): {}",
                output.status,
                String::from_utf8_lossy(&output.stderr).trim()
            );
        }
        serde_json::from_slice(&output.stdout).context("parsing `tailscale status --json`")
    }

    /// Point the Tailscale Service `service` at `http://127.0.0.1:<port>` over
    /// HTTPS on 443, and advertise this node as its host.
    ///
    /// Idempotent: re-running replaces the handler and re-advertises after a
    /// drain. Output is inherited so admin-approval or "enable HTTPS" prompts
    /// from the CLI reach the user.
    pub async fn serve_service(&self, service: &str, port: u16) -> Result<()> {
        let status = self
            .command(serve_service_args(service, port))
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .status()
            .await
            .with_context(|| format!("running {} serve", self.program.display()))?;
        if !status.success() {
            bail!("`tailscale serve --service={service}` failed ({status})");
        }
        Ok(())
    }

    /// Stop advertising `service` from this node, letting open connections
    /// finish. The next [`Self::serve_service`] advertises it again.
    pub async fn drain_service(&self, service: &str) -> Result<()> {
        let output = self
            .command(["serve", "drain", service])
            .output()
            .await
            .with_context(|| format!("running {} serve drain", self.program.display()))?;
        if !output.status.success() {
            bail!(
                "`tailscale serve drain {service}` failed ({}): {}",
                output.status,
                String::from_utf8_lossy(&output.stderr).trim()
            );
        }
        Ok(())
    }
}

/// Arguments for [`TailscaleCli::serve_service`]. `tailscale serve`'s reverse
/// proxy only supports `http://127.0.0.1` targets.
pub fn serve_service_args(service: &str, port: u16) -> Vec<String> {
    vec![
        "serve".to_owned(),
        format!("--service={service}"),
        "--https=443".to_owned(),
        "--yes".to_owned(),
        format!("http://127.0.0.1:{port}"),
    ]
}

/// The parts of `tailscale status --json` zev cares about.
#[derive(Debug, Default, Deserialize)]
pub struct Status {
    #[serde(rename = "BackendState", default)]
    pub backend_state: String,
    #[serde(rename = "Self")]
    pub self_node: Option<SelfNode>,
    /// Names this node can get certificates for; empty unless HTTPS is enabled
    /// for the tailnet.
    #[serde(rename = "CertDomains", default)]
    pub cert_domains: Option<Vec<String>>,
    #[serde(rename = "CurrentTailnet")]
    pub current_tailnet: Option<Tailnet>,
    #[serde(rename = "MagicDNSSuffix", default)]
    pub magic_dns_suffix: String,
}

#[derive(Debug, Default, Deserialize)]
pub struct SelfNode {
    #[serde(rename = "Tags", default)]
    pub tags: Option<Vec<String>>,
}

#[derive(Debug, Default, Deserialize)]
pub struct Tailnet {
    #[serde(rename = "MagicDNSSuffix", default)]
    pub magic_dns_suffix: String,
    #[serde(rename = "MagicDNSEnabled", default)]
    pub magic_dns_enabled: bool,
}

impl Status {
    /// The tailnet's MagicDNS suffix, e.g. `tail1234.ts.net`.
    pub fn magic_dns_suffix(&self) -> Option<&str> {
        let suffix = self
            .current_tailnet
            .as_ref()
            .map(|tailnet| tailnet.magic_dns_suffix.as_str())
            .filter(|suffix| !suffix.is_empty())
            .unwrap_or(&self.magic_dns_suffix);
        let suffix = suffix.trim_matches('.');
        (!suffix.is_empty()).then_some(suffix)
    }

    /// Everything stopping this node from hosting a Tailscale Service over
    /// HTTPS. `tailscale serve` catches most of these too, but one at a time
    /// and with less context, so collect them up front.
    pub fn service_host_problems(&self) -> Vec<String> {
        let mut problems = Vec::new();
        if self.backend_state != "Running" {
            problems.push(format!(
                "Tailscale is not running on this host (state: {:?}); run `tailscale up`",
                self.backend_state
            ));
            return problems;
        }

        let tagged = self
            .self_node
            .as_ref()
            .and_then(|node| node.tags.as_ref())
            .is_some_and(|tags| !tags.is_empty());
        if !tagged {
            problems.push(
                "this node is not tagged; Service hosts must use a tag identity, e.g. \
                 `tailscale up --advertise-tags=tag:mcp-host` (the tag needs a tagOwners entry)"
                    .to_owned(),
            );
        }

        let magic_dns = self
            .current_tailnet
            .as_ref()
            .is_some_and(|tailnet| tailnet.magic_dns_enabled);
        if !magic_dns {
            problems.push("MagicDNS is not enabled for this tailnet".to_owned());
        }

        let https = self
            .cert_domains
            .as_ref()
            .is_some_and(|domains| !domains.is_empty());
        if !https {
            problems.push(
                "HTTPS certificates are not enabled for this tailnet (admin console → DNS → \
                 HTTPS Certificates)"
                    .to_owned(),
            );
        }
        problems
    }
}

/// Whether `name` can be used as a Tailscale Service name (`svc:<name>`),
/// which becomes a single MagicDNS label.
pub fn is_valid_service_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && !name.starts_with('-')
        && !name.ends_with('-')
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

#[cfg(test)]
mod tests {
    use super::*;

    const READY: &str = r#"{
        "BackendState": "Running",
        "Self": { "DNSName": "mini.tail1234.ts.net.", "Tags": ["tag:mcp-host"] },
        "CertDomains": ["mini.tail1234.ts.net"],
        "MagicDNSSuffix": "tail1234.ts.net",
        "CurrentTailnet": {
            "Name": "example.com",
            "MagicDNSSuffix": "tail1234.ts.net",
            "MagicDNSEnabled": true
        }
    }"#;

    #[test]
    fn ready_host_has_no_problems() {
        let status: Status = serde_json::from_str(READY).unwrap();
        assert!(status.service_host_problems().is_empty());
        assert_eq!(status.magic_dns_suffix(), Some("tail1234.ts.net"));
    }

    #[test]
    fn reports_every_missing_prerequisite() {
        let status: Status = serde_json::from_str(
            r#"{
                "BackendState": "Running",
                "Self": { "DNSName": "mini.tail1234.ts.net.", "Tags": null },
                "CertDomains": null,
                "CurrentTailnet": { "MagicDNSSuffix": "", "MagicDNSEnabled": false }
            }"#,
        )
        .unwrap();
        let problems = status.service_host_problems();
        assert_eq!(problems.len(), 3, "{problems:?}");
        assert_eq!(status.magic_dns_suffix(), None);
    }

    #[test]
    fn stopped_backend_short_circuits() {
        let status: Status = serde_json::from_str(r#"{ "BackendState": "Stopped" }"#).unwrap();
        let problems = status.service_host_problems();
        assert_eq!(problems.len(), 1);
        assert!(problems[0].contains("not running"));
    }

    #[test]
    fn service_args_target_loopback_over_https() {
        assert_eq!(
            serve_service_args("svc:mcp", 8788),
            [
                "serve",
                "--service=svc:mcp",
                "--https=443",
                "--yes",
                "http://127.0.0.1:8788"
            ]
        );
    }

    #[test]
    fn service_names_are_dns_labels() {
        assert!(is_valid_service_name("mcp"));
        assert!(is_valid_service_name("mcp-2"));
        assert!(!is_valid_service_name(""));
        assert!(!is_valid_service_name("MCP"));
        assert!(!is_valid_service_name("-mcp"));
        assert!(!is_valid_service_name("mcp.dev"));
        assert!(!is_valid_service_name(&"a".repeat(64)));
    }
}
