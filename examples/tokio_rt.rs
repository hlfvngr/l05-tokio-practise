use std::thread::{self};

use anyhow::Result;
use tokio::time::{sleep, Duration};
use tokio::{fs, io, runtime::Builder};

// cargo run --example tokio_rt

fn main() -> Result<()> {
    let handle = thread::spawn(move || {
        // 使用当前线程创建一个运行时
        let rs = Builder::new_current_thread().enable_all().build().unwrap();
        // io 异步任务
        rs.spawn(async move {
            println!("Future 1");
            let content = read_file().await?;
            println!("content length: {}", content.len());
            Ok::<_, io::Error>(())
        });
        // 阻塞任务
        rs.spawn(async move {
            println!("Future 2");
            let a = expensive_blocking_task();
            println!("hash: {}", a)
        });

        rs.block_on(async {
            sleep(Duration::from_secs(10)).await;
        })
    });

    handle.join().unwrap();

    Ok(())
}

async fn read_file() -> io::Result<String> {
    println!("start read file");
    let a = fs::read_to_string("Cargo.toml").await;
    println!("end read file");
    a
}

// 模拟CPU密集型任务
fn expensive_blocking_task() -> String {
    thread::sleep(Duration::from_millis(1000));
    blake3::hash(&[1, 2, 3]).to_hex().to_string()
}
