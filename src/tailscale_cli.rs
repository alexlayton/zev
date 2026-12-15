//! Driving the host's own Tailscale install through its `tailscale` CLI.
//!
//! tailscale-rs (the embedded node) cannot get HTTPS certificates or host a
//! Tailscale Service, so the default `serve` mode hands both to the system
//! daemon instead: `tailscale serve --service=svc:<name>` terminates TLS for
//! `<name>.<tailnet>.ts.net` and proxies to zev on loopback. `connect` uses the
//! same CLI to learn the tailnet's MagicDNS suffix.

use std::collections::HashMap;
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
    #[serde(rename = "HostName", default)]
    pub host_name: String,
    #[serde(rename = "Tags", default)]
    pub tags: Option<Vec<String>>,
    /// Node capabilities granted by control. Values may be `null`.
    #[serde(rename = "CapMap", default)]
    pub cap_map: Option<HashMap<String, Option<Vec<serde_json::Value>>>>,
}

#[derive(Debug, Default, Deserialize)]
pub struct Tailnet {
    #[serde(rename = "MagicDNSSuffix", default)]
    pub magic_dns_suffix: String,
    #[serde(rename = "MagicDNSEnabled", default)]
    pub magic_dns_enabled: bool,
}

/// Capability control grants a node for each Service it is an approved host
/// of: `[{"svc:name": ["100.x.y.z", "fd7a:..."]}]`. `tailscale serve` reads the
/// same entry to decide whether to print "approval from an admin is required".
const SERVICE_HOST_CAP: &str = "service-host";

/// What this host has (and lacks) to publish a Tailscale Service over HTTPS.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HostReadiness {
    pub running: bool,
    pub tagged: bool,
    pub magic_dns: bool,
    pub https: bool,
}

impl HostReadiness {
    pub fn is_ready(&self) -> bool {
        self.running && self.tagged && self.magic_dns && self.https
    }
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

    /// This device's name, as shown in the admin console.
    pub fn host_name(&self) -> Option<&str> {
        self.self_node
            .as_ref()
            .map(|node| node.host_name.as_str())
            .filter(|name| !name.is_empty())
    }

    /// The first ACL tag on this device, if it has any.
    pub fn first_tag(&self) -> Option<&str> {
        self.self_node
            .as_ref()?
            .tags
            .as_ref()?
            .first()
            .map(String::as_str)
    }

    /// The local prerequisites for hosting a Service. `tailscale serve` checks
    /// some of these too, but one at a time and with less context, so zev
    /// checks them all up front. Whether the Service is defined, approved and
    /// granted can only be seen from control; see [`Self::service_addrs`].
    pub fn readiness(&self) -> HostReadiness {
        HostReadiness {
            running: self.backend_state == "Running",
            tagged: self
                .self_node
                .as_ref()
                .and_then(|node| node.tags.as_ref())
                .is_some_and(|tags| !tags.is_empty()),
            magic_dns: self
                .current_tailnet
                .as_ref()
                .is_some_and(|tailnet| tailnet.magic_dns_enabled),
            https: self
                .cert_domains
                .as_ref()
                .is_some_and(|domains| !domains.is_empty()),
        }
    }

    /// The Service's tailnet addresses, once control has accepted this node
    /// as an approved host of `service` (`svc:<name>`). `None` means the
    /// Service is not defined, the host is awaiting approval, or the
    /// advertisement hasn't reached control yet.
    pub fn service_addrs(&self, service: &str) -> Option<Vec<String>> {
        let mappings = self
            .self_node
            .as_ref()?
            .cap_map
            .as_ref()?
            .get(SERVICE_HOST_CAP)?
            .as_ref()?;
        mappings.iter().find_map(|mapping| {
            let addrs = mapping.get(service)?.as_array()?;
            Some(
                addrs
                    .iter()
                    .filter_map(|addr| addr.as_str().map(str::to_owned))
                    .collect(),
            )
        })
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
        "Self": {
            "HostName": "mini",
            "Tags": ["tag:mcp-host"],
            "CapMap": { "https": null }
        },
        "CertDomains": ["mini.tail1234.ts.net"],
        "MagicDNSSuffix": "tail1234.ts.net",
        "CurrentTailnet": {
            "Name": "example.com",
            "MagicDNSSuffix": "tail1234.ts.net",
            "MagicDNSEnabled": true
        }
    }"#;

    #[test]
    fn ready_host() {
        let status: Status = serde_json::from_str(READY).unwrap();
        assert!(status.readiness().is_ready());
        assert_eq!(status.magic_dns_suffix(), Some("tail1234.ts.net"));
        assert_eq!(status.host_name(), Some("mini"));
    }

    #[test]
    fn reports_every_missing_prerequisite() {
        let status: Status = serde_json::from_str(
            r#"{
                "BackendState": "Running",
                "Self": { "HostName": "mini", "Tags": null, "CapMap": null },
                "CertDomains": null,
                "CurrentTailnet": { "MagicDNSSuffix": "", "MagicDNSEnabled": false }
            }"#,
        )
        .unwrap();
        assert_eq!(
            status.readiness(),
            HostReadiness {
                running: true,
                tagged: false,
                magic_dns: false,
                https: false,
            }
        );
        assert_eq!(status.magic_dns_suffix(), None);
    }

    #[test]
    fn stopped_backend_is_not_ready() {
        let status: Status = serde_json::from_str(r#"{ "BackendState": "Stopped" }"#).unwrap();
        assert!(!status.readiness().running);
        assert!(!status.readiness().is_ready());
    }

    #[test]
    fn service_addrs_come_from_the_service_host_cap() {
        let status: Status = serde_json::from_str(
            r#"{
                "Self": { "CapMap": {
                    "https": null,
                    "service-host": [{ "svc:mcp": ["100.100.1.1", "fd7a:115c:a1e0::1"] }]
                } }
            }"#,
        )
        .unwrap();
        assert_eq!(
            status.service_addrs("svc:mcp"),
            Some(vec![
                "100.100.1.1".to_owned(),
                "fd7a:115c:a1e0::1".to_owned()
            ])
        );
        assert_eq!(status.service_addrs("svc:other"), None);

        let pending: Status = serde_json::from_str(READY).unwrap();
        assert_eq!(pending.service_addrs("svc:mcp"), None);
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
