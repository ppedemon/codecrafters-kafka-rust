use anyhow::Result;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

use crate::proto::{Request, Response, ResponseHeader};

mod proto;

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
    let request = read_request(&mut socket).await?;
    let response = Response {
        header: ResponseHeader {
            correlation_id: request.header.correlation_id,
        },
    };
    socket.write_all(&response.to_bytes()).await?;
    socket.flush().await?;
    Ok(())
}

async fn read_request(socket: &mut TcpStream) -> Result<proto::Request> {
    let mut buf = [0u8; 4];
    socket.read_exact(&mut buf).await?;
    let length = u32::from_be_bytes(buf) as usize;
    let mut buf = vec![0u8; length];
    socket.read_exact(&mut buf).await?;
    Request::from_bytes(&buf)
}
