use base64::{
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
    Engine,
};
use clap::Parser;
use hmac::{Hmac, Mac};
use hvox_proto::{IceServerConfig, RegionDirectoryResponse, RegionEdgeInfo};
use sha2::Sha256;
use std::{
    net::{IpAddr, SocketAddr},
    num::NonZeroUsize,
    time::Duration,
};

// Prefer the current name, even if both are set during rolling deployments.
fn env_name(primary: &'static str, legacy: &'static str) -> &'static str {
    if std::env::var_os(primary).is_none() && std::env::var_os(legacy).is_some() {
        legacy
    } else {
        primary
    }
}

/// Unset keys are independently randomized on startup. Provision stable, distinct
/// keys via the environment when integrating with a separate media service.
#[derive(Clone, Parser)]
#[command(name = "hvoxd", version)]
pub struct ServerConfig {
    #[arg(long, env=env_name("HVOX_LISTEN","FLUXRTC_LISTEN"), default_value = "127.0.0.1:8090")]
    pub listen: SocketAddr,
    #[arg(long, env=env_name("HVOX_WORKERS","FLUXRTC_WORKERS"), default_value = "1")]
    pub workers: NonZeroUsize,
    #[arg(long, env=env_name("HVOX_WS_URL","FLUXRTC_WS_URL"))]
    pub ws_url: Option<String>,
    /// JSON directory for multi-region deployments and reverse proxies.
    #[arg(long, env=env_name("HVOX_REGIONS","FLUXRTC_REGIONS"), value_parser=parse_regions)]
    pub regions: Option<RegionDirectoryResponse>,
    #[arg(
        long = "advertised-ip",
        visible_alias = "advertised-ips",
        env=env_name("HVOX_ADVERTISED_IPS","FLUXRTC_ADVERTISED_IPS"),
        value_delimiter = ',',
        default_value = "127.0.0.1"
    )]
    pub advertised_ips: Vec<IpAddr>,
    #[arg(
        long = "udp-port",
        visible_alias = "udp-mux-port",
        env=env_name("HVOX_UDP_MUX_PORT","FLUXRTC_UDP_MUX_PORT"),
        default_value_t = 7882
    )]
    pub udp_mux_port: u16,
    #[arg(
        long = "tcp-port",
        visible_alias = "ice-tcp-port",
        env=env_name("HVOX_ICE_TCP_PORT","FLUXRTC_ICE_TCP_PORT"),
        default_value_t = 7881
    )]
    pub ice_tcp_port: u16,
    #[arg(
        long = "turn-port",
        visible_alias = "stun-turn-port",
        env=env_name("HVOX_STUN_TURN_PORT","FLUXRTC_STUN_TURN_PORT"),
        default_value_t = 3478
    )]
    pub stun_turn_port: u16,
    #[arg(long, env=env_name("HVOX_SESSION_SECRET","FLUXRTC_SESSION_SECRET"), hide_env_values=true, hide_default_value=true, default_value="", value_parser=key_or_random)]
    pub session_secret: String,
    #[arg(long, env=env_name("HVOX_RESUME_SECRET","FLUXRTC_RESUME_SECRET"), hide_env_values=true, hide_default_value=true, default_value="", value_parser=key_or_random)]
    pub resume_secret: String,
    #[arg(long, env=env_name("HVOX_WHISPER_SECRET","FLUXRTC_WHISPER_SECRET"), hide_env_values=true, hide_default_value=true, default_value="", value_parser=key_or_random)]
    pub whisper_secret: String,
    #[arg(long, env=env_name("HVOX_TURN_SECRET","FLUXRTC_TURN_SECRET"), hide_env_values=true, hide_default_value=true, default_value="", value_parser=key_or_random)]
    pub turn_secret: String,
    #[arg(skip=Duration::from_secs(5))]
    pub auth_timeout: Duration,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            session_secret: random_id(),
            resume_secret: random_id(),
            whisper_secret: random_id(),
            turn_secret: random_id(),
            listen: SocketAddr::from(([127, 0, 0, 1], 8090)),
            workers: NonZeroUsize::MIN,
            advertised_ips: vec![IpAddr::from([127, 0, 0, 1])],
            ws_url: None,
            regions: None,
            udp_mux_port: 7882,
            ice_tcp_port: 7881,
            stun_turn_port: 3478,
            auth_timeout: Duration::from_secs(5),
        }
    }
}

fn key_or_random(input: &str) -> Result<String, std::convert::Infallible> {
    Ok(if input.is_empty() {
        random_id()
    } else {
        input.to_owned()
    })
}

pub(crate) fn random_id() -> String {
    URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>())
}

pub(crate) fn mac(key: &str, bytes: &[u8]) -> [u8; 32] {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(key.as_bytes()).expect("HMAC supports any key size");
    mac.update(bytes);
    mac.finalize().into_bytes().into()
}

fn parse_regions(raw: &str) -> Result<RegionDirectoryResponse, serde_json::Error> {
    serde_json::from_str(raw)
}

impl ServerConfig {
    pub fn region_directory(&self) -> RegionDirectoryResponse {
        if let Some(regions) = &self.regions {
            return regions.clone();
        }
        let base = self
            .ws_url
            .as_deref()
            .and_then(|url| url.strip_suffix("/api/v1/ws"))
            .and_then(|origin| {
                origin
                    .strip_prefix("ws")
                    .map(|suffix| format!("http{suffix}"))
            })
            .unwrap_or_else(|| format!("http://{}", self.listen));
        let edge = RegionEdgeInfo {
            id: "local".into(),
            label: "Local".into(),
            api_base_url: base.clone(),
        };
        RegionDirectoryResponse {
            canonical_base_url: base,
            current_node_id: edge.id.clone(),
            current_node_label: edge.label.clone(),
            edges: vec![edge],
        }
    }

    pub(crate) fn ice_servers(&self, peer: &str, now_us: u64) -> Vec<IceServerConfig> {
        let username = format!("{}:{peer}", now_us / 1_000_000 + 3600);
        // TURN REST uses base64(HMAC-SHA1(secret, "expiry:peer_id")).
        let mut turn = Hmac::<sha1::Sha1>::new_from_slice(self.turn_secret.as_bytes())
            .expect("HMAC supports any key size");
        turn.update(username.as_bytes());
        let credential = STANDARD.encode(turn.finalize().into_bytes());
        self.advertised_ips
            .iter()
            .map(|ip| {
                let addr = SocketAddr::new(*ip, self.stun_turn_port);
                IceServerConfig {
                    urls: vec![format!("stun:{addr}"), format!("turn:{addr}?transport=udp")],
                    username: Some(username.clone()),
                    credential: Some(credential.clone()),
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn workers_must_be_positive() {
        assert!(ServerConfig::try_parse_from(["hvoxd", "--workers", "0"]).is_err());
    }
    #[test]
    fn independent_media_ports_and_repeated_addresses() {
        let cfg = ServerConfig::try_parse_from([
            "hvoxd",
            "--advertised-ip",
            "192.168.2.188",
            "--advertised-ip",
            "100.111.75.16",
            "--udp-port",
            "12100",
            "--tcp-port",
            "12101",
            "--turn-port",
            "12102",
        ])
        .unwrap();
        assert_eq!(
            cfg.advertised_ips,
            [
                IpAddr::from([192, 168, 2, 188]),
                IpAddr::from([100, 111, 75, 16])
            ]
        );
        assert_eq!(
            (cfg.udp_mux_port, cfg.ice_tcp_port, cfg.stun_turn_port),
            (12100, 12101, 12102)
        );
    }
    #[test]
    fn independent_default_keys() {
        let c = ServerConfig::default();
        assert_ne!(c.resume_secret, c.whisper_secret);
        assert_ne!(c.session_secret, ServerConfig::default().session_secret);
    }
    #[test]
    fn turn_rest_ipv6_and_known_credential() {
        let config = ServerConfig {
            turn_secret: "test-turn-secret".into(),
            advertised_ips: vec!["::1".parse().unwrap()],
            stun_turn_port: 3479,
            ..Default::default()
        };
        let ice = &config.ice_servers("peer", 1_000_000)[0];
        assert_eq!(ice.urls[1], "turn:[::1]:3479?transport=udp");
        assert_eq!(ice.username.as_deref(), Some("3601:peer"));
        assert_eq!(
            ice.credential.as_deref(),
            Some("VRt39vRAexbMlqHgrqsWwW5mvM4=")
        );
    }
}
