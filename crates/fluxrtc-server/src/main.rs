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
            eprintln!("fluxrtcd listening on {}", config.listen);
            axum::serve(listener, FluxServer::new(config).router()).await
        })
}
