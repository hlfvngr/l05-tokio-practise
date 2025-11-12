use std::sync::Arc;

use anyhow::Result;
use tokio::{
    io::{copy, BufReader, BufWriter},
    net::{TcpListener, TcpStream},
};

// cargo run --example minginx

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = resolve_config();
    let listener = TcpListener::bind(&config.listen).await?;
    println!("listen on: {}", config.listen);
    let config = Arc::new(config);

    loop {
        let (stream, _) = listener.accept().await?;
        let config_cloned = Arc::clone(&config);
        tokio::spawn(async move {
            if let Err(e) = handle_stream(stream, config_cloned).await {
                eprintln!("handle stream occured err: {:?}", e);
            }
        });
    }
}

async fn handle_stream(stream: TcpStream, config: Arc<Config>) -> Result<()> {
    let up_stream = TcpStream::connect(&config.upstream).await?;
    println!("connect to upstream: {}", config.upstream);
    let (read_half, write_half) = up_stream.into_split();
    let (cli_read_half, cli_write_half) = stream.into_split();

    let mut cli_reader = BufReader::new(cli_read_half);
    let mut cli_writer = BufWriter::new(cli_write_half);

    let mut reader = BufReader::new(read_half);
    let mut writer = BufWriter::new(write_half);

    let a = copy(&mut reader, &mut cli_writer);
    let b = copy(&mut cli_reader, &mut writer);

    tokio::try_join!(a, b)?;

    Ok(())
}

#[derive(Debug)]
pub struct Config {
    listen: String,
    upstream: String,
}

fn resolve_config() -> Config {
    Config {
        listen: "127.0.0.1:8080".to_string(),
        upstream: "127.0.0.1:8081".to_string(),
    }
}
