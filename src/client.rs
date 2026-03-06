use anyhow::Result;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use crate::api;
use crate::header::RequestHeaderV2;

pub struct Client {
    pub socket: TcpStream,
}

impl Client {
    pub fn from(socket: TcpStream) -> Self {
        Client { socket }
    }

    pub async fn run(&mut self) -> Result<()> {
        loop {
            let (request_header, payload) = self.parse_request_header().await?;
            let response = api::dispatch(request_header, &payload).await?;
            self.send_response(&response).await?;
        }
    }

    async fn parse_request_header(&mut self) -> Result<(RequestHeaderV2, Vec<u8>)> {
        let mut len_buf = [0u8; 4];
        self.socket.read_exact(&mut len_buf).await?;
        let len = u32::from_be_bytes(len_buf) as usize;
        let mut payload = vec![0; len];
        self.socket.read_exact(&mut payload).await?;
        RequestHeaderV2::from_bytes(&payload)
    }

    async fn send_response(&mut self, response: &[u8]) -> Result<()> {
        let len_bytes = response.len() as u32;
        self.socket.write_all(&len_bytes.to_be_bytes()).await?;
        self.socket.write_all(&response).await?;
        self.socket.flush().await?;
        Ok(())
    }
}
