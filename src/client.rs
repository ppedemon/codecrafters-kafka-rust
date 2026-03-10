use anyhow::Result;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use crate::api;
use crate::broker::Broker;
use crate::proto::Deserializable;

pub struct Client {
    socket: TcpStream,
    read_buf: Vec<u8>,
    write_buf: Vec<u8>,
}

impl Client {
    pub fn new(socket: TcpStream) -> Self {
        Client {
            socket,
            read_buf: Vec::with_capacity(1 << 10),
            write_buf: Vec::with_capacity(1 << 10),
        }
    }

    pub async fn run(&mut self, broker: &Broker) -> Result<()> {
        loop {
            self.read_buf.resize(4, 0);
            self.socket.read_exact(&mut self.read_buf[0..4]).await?;
            let (len, _) = u32::deserialize(&self.read_buf[0..4])?;

            self.read_buf.resize(len as usize, 0);
            self.socket.read_exact(&mut self.read_buf).await?;
            let (api_key, _) = i16::deserialize(&self.read_buf[0..2])?;

            let request = api::Request::read(api_key, &self.read_buf)?;
            let response = request.exec(broker).await?;

            self.write_buf.clear();
            response.serialize(&mut self.write_buf);

            let len = self.write_buf.len() as u32;
            self.socket.write_all(&len.to_be_bytes()).await?;
            self.socket.write_all(&self.write_buf).await?;
        }
    }
}
