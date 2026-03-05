use anyhow::Result;
use tokio::{io::AsyncWriteExt, net::{TcpListener, TcpStream}};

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

async fn process(mut socket: TcpStream) -> Result<()> {
    let header = 7u32.to_be_bytes();
    let size = header.len() as u32;
    socket.write_u32(size).await?;
    socket.write_all(&header).await?;
    socket.flush().await?;
    Ok(())
}
