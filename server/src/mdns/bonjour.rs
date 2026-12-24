//! mDNS on macOS, through the system's own responder.

use anyhow::Result;
use rs_matter::transport::network::mdns::astro::AstroMdns;
use rs_matter::Matter;

/// Nothing: the system responder is already running.
pub struct MdnsSetup;

pub fn prepare(names: Option<&[String]>) -> Result<MdnsSetup> {
    if names.is_some() {
        anyhow::bail!(
            "--mdns-interfaces is not supported on macOS, whose own responder advertises on \
             every interface"
        );
    }
    Ok(MdnsSetup)
}

pub async fn run(matter: &Matter<'_>, _setup: MdnsSetup, _names: Option<&[String]>) {
    // macOS routes mDNS through the system responder; a second responder on
    // port 5353 would conflict with it.
    let mut mdns = AstroMdns::new();
    if let Err(error) = mdns.run(matter).await {
        log::error!("mDNS stopped: {:?}", error);
    }
}
