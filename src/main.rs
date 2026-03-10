use std::sync::Arc;

use anyhow::Result;
use tokio::net::TcpListener;

mod api;
mod broker;
mod client;
mod logfile;
mod metadata;
mod proto;

use crate::broker::Broker;
use crate::client::Client;

#[tokio::main]
async fn main() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:9092").await?;

    let broker =
        Broker::new("/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log");
    let broker = Arc::new(broker);

    loop {
        let (socket, _) = listener.accept().await?;
        let broker = broker.clone();
        tokio::spawn(async move {
            let mut client = Client::new(socket);
            if let Err(e) = client.run(&broker).await {
                println!("client session stopped: {:?}", e);
            }
        });
    }
}
