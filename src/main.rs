use anyhow::Result;
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:9092").await?;
    loop {
        let (socket, _) = listener.accept().await?;
        tokio::spawn(async move {
            if let Err(e) = process(socket).await {
                println!("Failed to process incoming connection: {:?}", e);
            }
        });
    }
}

async fn process(_: TcpStream) -> Result<()> {
    // TODO Implement
    println!("accepted new connection");
    Ok(())
}
