//! Setup guidance for the Tailscale Service gateway.
//!
//! Hosting `svc:<name>` needs a few one-time changes in the admin console that
//! zev deliberately doesn't make itself (they touch the tailnet policy file and
//! device identity, and would need an API key). Instead `serve` checks what it
//! can see and prints exactly the missing steps, in order.

use crate::tailscale_cli::HostReadiness;

const ADMIN: &str = "https://login.tailscale.com/admin";
/// Tag suggested for the gateway host when it has none yet.
pub const SUGGESTED_TAG: &str = "tag:mcp-host";

/// What the guides need to know about the gateway.
#[derive(Debug, Clone, Copy)]
pub struct Gateway<'a> {
    /// Service name without the `svc:` prefix, e.g. `mcp`.
    pub name: &'a str,
    /// This device's name in the admin console, if known.
    pub host_name: Option<&'a str>,
    /// A tag this host has (or should get), for `autoApprovers`.
    pub tag: &'a str,
}

impl Gateway<'_> {
    fn service(&self) -> String {
        format!("svc:{}", self.name)
    }
}

/// Steps blocking `serve` from starting, or `None` when the host is ready.
pub fn preflight_guide(readiness: HostReadiness, gateway: Gateway<'_>) -> Option<String> {
    if readiness.is_ready() {
        return None;
    }
    let service = gateway.service();
    let mut out = format!("this host can't publish {service} yet. Set up first:\n");

    if !readiness.running {
        out.push_str("\n  1. Start Tailscale on this host and log in (`tailscale up`).\n");
        out.push_str("\nThen re-run `zev serve`.");
        return Some(out);
    }

    let mut steps = Vec::new();
    if !readiness.tagged {
        let machine = gateway.host_name.unwrap_or("this machine");
        steps.push(format!(
            "Tag this machine: Tailscale Services can only be hosted by tagged devices.\n\
             \x20    a. Declare the tag in the policy file ({ADMIN}/acls/file):\n\
             \x20         \"tagOwners\": {{ \"{tag}\": [\"autogroup:admin\"] }}\n\
             \x20    b. Apply it: {ADMIN}/machines → {machine} → Edit ACL tags → {tag}\n\
             \x20       (or `sudo tailscale up --advertise-tags={tag}`)\n\
             \x20    The tag then owns the device instead of you: access rules naming you\n\
             \x20    stop matching it, so make sure {tag} can still reach your `connect`\n\
             \x20    machines.",
            tag = gateway.tag,
        ));
    }
    if !readiness.magic_dns {
        steps.push(format!("Enable MagicDNS: {ADMIN}/dns"));
    }
    if !readiness.https {
        steps.push(format!(
            "Enable HTTPS Certificates: {ADMIN}/dns (HTTPS Certificates section)"
        ));
    }
    push_numbered(&mut out, &steps);

    out.push_str(&format!(
        "\nWhile you're in the admin console, also do these (zev can only check them once\n\
         it's running):\n{}",
        numbered(&[
            define_step(gateway),
            approve_step(gateway),
            grant_step(gateway)
        ])
    ));
    out.push_str(
        "\nThen re-run `zev serve`. (`zev serve --embedded` serves plain HTTP without any \
         of this.)",
    );
    Some(out)
}

/// Shown when `tailscale serve` is configured but control hasn't made this
/// host live for the Service.
pub fn pending_service_guide(gateway: Gateway<'_>) -> String {
    let service = gateway.service();
    format!(
        "{service} is configured on this host but isn't live yet: Tailscale hasn't accepted \
         this machine as a host for it. Usually that means one of:\n{}\n\
         Clients also need a grant to reach it (this doesn't affect going live):\n{}\n\
         zev keeps serving and will log when {service} goes live.",
        numbered(&[define_step(gateway), approve_step(gateway)]),
        numbered(&[grant_step(gateway)]).replacen("1. ", "- ", 1),
    )
}

fn define_step(gateway: Gateway<'_>) -> String {
    format!(
        "Define the Service: {ADMIN}/services → Advertise → Define a Service,\n\
         \x20    name `{name}`, endpoint `tcp:443`.",
        name = gateway.name,
    )
}

fn approve_step(gateway: Gateway<'_>) -> String {
    format!(
        "Approve this host on the Service's page, or auto-approve it in the policy\n\
         \x20    file:\n\
         \x20         \"autoApprovers\": {{ \"services\": {{ \"{service}\": [\"{tag}\"] }} }}",
        service = gateway.service(),
        tag = gateway.tag,
    )
}

fn grant_step(gateway: Gateway<'_>) -> String {
    format!(
        "Let clients (and `connect` machines) reach it, in the policy file:\n\
         \x20         \"grants\": [{{ \"src\": [\"autogroup:member\"], \"dst\": [\"{service}\"], \"ip\": [\"443\"] }}]",
        service = gateway.service(),
    )
}

fn numbered(steps: &[String]) -> String {
    let mut out = String::new();
    push_numbered(&mut out, steps);
    out
}

fn push_numbered(out: &mut String, steps: &[String]) {
    for (index, step) in steps.iter().enumerate() {
        out.push_str(&format!("\n  {}. {step}\n", index + 1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GATEWAY: Gateway<'static> = Gateway {
        name: "mcp",
        host_name: Some("mini"),
        tag: SUGGESTED_TAG,
    };

    const READY: HostReadiness = HostReadiness {
        running: true,
        tagged: true,
        magic_dns: true,
        https: true,
    };

    #[test]
    fn ready_host_needs_no_guide() {
        assert_eq!(preflight_guide(READY, GATEWAY), None);
    }

    #[test]
    fn stopped_tailscale_only_asks_to_start_it() {
        let guide = preflight_guide(
            HostReadiness {
                running: false,
                ..READY
            },
            GATEWAY,
        )
        .unwrap();
        assert!(guide.contains("tailscale up"));
        assert!(!guide.contains("Define the Service"));
    }

    #[test]
    fn lists_only_the_missing_local_steps_then_the_service_steps() {
        let guide = preflight_guide(
            HostReadiness {
                tagged: false,
                https: false,
                ..READY
            },
            GATEWAY,
        )
        .unwrap();
        assert!(guide.contains("1. Tag this machine"));
        assert!(guide.contains("machines → mini → Edit ACL tags → tag:mcp-host"));
        assert!(guide.contains("2. Enable HTTPS Certificates"));
        assert!(!guide.contains("MagicDNS"));
        assert!(guide.contains("name `mcp`, endpoint `tcp:443`"));
        assert!(guide.contains("\"svc:mcp\": [\"tag:mcp-host\"]"));
    }

    #[test]
    fn pending_guide_names_the_service_and_tag() {
        let guide = pending_service_guide(Gateway {
            tag: "tag:server",
            ..GATEWAY
        });
        assert!(guide.starts_with("svc:mcp is configured"));
        assert!(guide.contains("\"svc:mcp\": [\"tag:server\"]"));
        assert!(guide.contains("\"dst\": [\"svc:mcp\"]"));
        assert!(guide.contains("2. Approve this host"));
        assert!(!guide.contains("3. "));
    }
}
