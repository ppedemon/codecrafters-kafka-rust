use anyhow::Result;
use tokio::net::TcpListener;

mod api;
mod client;
mod header;

use crate::client::Client;

#[tokio::main]
async fn main() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:9092").await?;
    loop {
        let (socket, _) = listener.accept().await?;
        tokio::spawn(async move {
            let mut client = Client::from(socket);
            if let Err(e) = client.run().await {
                println!("client session stopped: {:?}", e);
            }
        });
    }
}
