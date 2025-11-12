use std::{net::SocketAddr, sync::Arc};

use anyhow::{Error, Result};
use dashmap::DashMap;
use tokio::{
    io::AsyncWriteExt,
    net::{tcp::OwnedWriteHalf, TcpListener, TcpStream},
    sync::mpsc::Sender,
};
use tokio_stream::StreamExt;
use tokio_util::codec::{Framed, LinesCodec};
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

// $env:RUST_LOG="info";cargo run --example chat_server
#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let addr = "127.0.0.1:6142";
    let listener = TcpListener::bind(addr).await?;
    info!("Listening on: {}", addr);

    let shared_state = Arc::new(State {
        peers: DashMap::<SocketAddr, Peer>::new(),
    });

    loop {
        let (stream, raddr) = listener.accept().await?;
        info!("Accepted connection from: {}", raddr);
        let shared_state_cloned = Arc::clone(&shared_state);
        tokio::spawn(async move {
            if let Err(e) = process_connection(stream, raddr, shared_state_cloned).await {
                error!("Error processing connection: {}", e);
            }
        });
    }

    #[allow(unreachable_code)]
    Ok(())
}

async fn process_connection(
    stream: TcpStream,
    raddr: SocketAddr,
    shared_state: Arc<State>,
) -> Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let mut framed = Framed::new(read_half, LinesCodec::new());

    // 询问客户端名称
    let username = loop {
        write_half.write_all(b"What's your name?\r\n").await?;
        let line = framed
            .next()
            .await
            .ok_or_else(|| anyhow::anyhow!("Connection closed"))??;
        if !line.is_empty() {
            break line;
        }
    };

    let _ = shared_state.add_peer(raddr, &username, write_half);
    let join_msg = Message::new(raddr, format!("{} has joined\r\n", username));
    shared_state.broadcast(join_msg).await?;

    while let Some(line) = framed.next().await {
        let line = line?;
        // info!("Received: {}", line);
        let msg = Message::new(raddr, format!("{}: {}\r\n", username, line));
        shared_state.broadcast(msg).await?;
    }

    let _ = shared_state.remove(raddr);
    let left_msg = Message::new(raddr, format!("{} has left\r\n", username));
    shared_state.broadcast(left_msg).await?;
    Ok(())
}

#[allow(dead_code)]
#[derive(Debug)]
struct Peer {
    username: String,
    sender: Sender<Arc<String>>,
}

#[derive(Debug)]
struct State {
    peers: DashMap<SocketAddr, Peer>,
}

#[derive(Debug)]
struct Message {
    socket_addr: SocketAddr,
    content: String,
}

impl Message {
    fn new(socket_addr: SocketAddr, content: String) -> Self {
        Self {
            socket_addr,
            content,
        }
    }
}

impl State {
    pub async fn broadcast(&self, message: Message) -> Result<()> {
        let msg = Arc::new(message.content);
        for p in self.peers.iter() {
            if p.key() == &message.socket_addr {
                continue;
            }
            if let Err(e) = p.sender.send(msg.clone()).await {
                error!("Error sending message: {}", e);
            }
        }
        Ok(())
    }

    pub fn add_peer(
        &self,
        addr: SocketAddr,
        username: impl Into<String>,
        mut write_half: OwnedWriteHalf,
    ) -> Result<bool> {
        let (tx, mut rx) = tokio::sync::mpsc::channel(32);
        let peer = Peer {
            username: username.into(),
            sender: tx,
        };
        let _ = self.peers.insert(addr, peer);
        tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                if let Err(e) = write_half.write_all(msg.as_bytes()).await {
                    error!("Error writing to socket: {}", e);
                }
            }
            Ok::<_, Error>(())
        });

        Ok(true)
    }

    pub fn remove(&self, addr: SocketAddr) -> Result<bool> {
        self.peers.remove(&addr);
        Ok(true)
    }
}
