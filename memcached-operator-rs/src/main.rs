mod controller;
mod crd;

use kube::{Client, CustomResourceExt};
use tracing_subscriber::{EnvFilter, fmt};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // `memcached-operator crd` prints the CRD manifest (like `make manifests`).
    if std::env::args().nth(1).as_deref() == Some("crd") {
        print!("{}", serde_yaml::to_string(&crd::Memcached::crd())?);
        return Ok(());
    }

    fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| "info,kube=warn".into()),
        )
        .init();

    let client = Client::try_default().await?;
    tracing::info!("starting memcached controller");
    controller::run(client).await;
    tracing::info!("controller stopped");
    Ok(())
}
