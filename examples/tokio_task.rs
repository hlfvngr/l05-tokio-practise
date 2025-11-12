use std::thread;

use anyhow::{Ok, Result};
use tokio::sync::mpsc;

// cargo run --example tokio_task
#[tokio::main]
async fn main() -> Result<()> {
    let (tx, rx) = mpsc::channel::<String>(5);

    let handle = worker(rx);

    let _a = tokio::spawn(async move {
        for i in 0..10 {
            let s = format!("{}", i);
            println!("sending {}", s);
            tx.send(s).await?;
            // tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
        Ok(())
    });

    handle.join().unwrap();

    Ok(())
}

fn worker(mut rx: mpsc::Receiver<String>) -> thread::JoinHandle<()> {
    let handle = thread::spawn(move || {
        while let Some(t) = rx.blocking_recv() {
            thread::sleep(std::time::Duration::from_secs(1));
            let a = blake3::hash(t.as_bytes());
            println!("{}: {}", t, a);
        }
    });
    handle
}
