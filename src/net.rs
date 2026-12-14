//! Host network helpers that don't touch the embedded Tailscale node.

use std::net::Ipv4Addr;

use anyhow::{Context, Result};

/// The tailnet CGNAT range that Tailscale hands out to nodes: 100.64.0.0/10.
const TAILNET_PREFIX: [u8; 1] = [100];
const TAILNET_MAX_SECOND_OCTET: u8 = 127;

/// Find this host's own tailnet IPv4 address from its network interfaces.
///
/// `connect` deliberately runs on the host's existing Tailscale install rather
/// than starting its own node, so the address has to be discovered instead of
/// asked for.
pub fn tailnet_ipv4() -> Result<Ipv4Addr> {
    let addrs = if_addrs::get_if_addrs().context("enumerating network interfaces")?;
    let mut candidates = Vec::new();

    for iface in addrs {
        let ip = iface.ip();
        let std::net::IpAddr::V4(ip) = ip else {
            continue;
        };
        if ip.octets()[0] == TAILNET_PREFIX[0] && ip.octets()[1] <= TAILNET_MAX_SECOND_OCTET {
            candidates.push((iface.name, ip));
        }
    }

    match candidates.len() {
        0 => anyhow::bail!(
            "no tailnet IPv4 address (100.64.0.0/10) found; is Tailscale running? \
             Use --bind to override."
        ),
        1 => Ok(candidates.remove(0).1),
        _ => {
            let list = candidates
                .iter()
                .map(|(name, ip)| format!("{ip} ({name})"))
                .collect::<Vec<_>>()
                .join(", ");
            anyhow::bail!("multiple tailnet addresses found: {list}; use --bind to pick one")
        }
    }
}
