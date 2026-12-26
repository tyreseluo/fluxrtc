#![forbid(unsafe_code)]
use clap::Parser;
use fluxrtc_server::{FluxServer, ServerConfig};
use tokio::{net::TcpListener, runtime::Builder};

fn main() -> std::io::Result<()> {
    let mut config = ServerConfig::parse();
    Builder::new_multi_thread()
        .worker_threads(config.workers.get())
        .enable_all()
        .build()?
        .block_on(async move {
            let listener = TcpListener::bind(config.listen).await?;
            config.listen = listener.local_addr()?;
            let server = FluxServer::bind_live(config).await?;
            let cfg = server.config();
            eprintln!(
                "fluxrtcd HTTP {} media UDP {} TCP {} TURN {} advertised {:?}",
                cfg.listen,
                cfg.udp_mux_port,
                cfg.ice_tcp_port,
                cfg.stun_turn_port,
                cfg.advertised_ips
            );
            axum::serve(listener, server.router()).await
        })
}
