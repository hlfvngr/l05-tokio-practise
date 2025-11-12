use std::thread;

use anyhow::Result;
// cargo run --example tokio1
#[tokio::main]
async fn main() -> Result<()> {
    println!("Main thread: {:?}", thread::current().id());
    tokio::spawn(async {
        task1().await;
    });

    task2().await;

    task3().await;

    Ok(())
}

async fn task1() {
    println!("task1 start, thread: {:?}", thread::current().id());
    // tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    println!("task1 end, thread: {:?}", thread::current().id());
}

async fn task2() {
    println!("task2 start, thread: {:?}", thread::current().id());
    // tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    println!("task2 end, thread: {:?}", thread::current().id());
}

async fn task3() {
    println!("task3 start, thread: {:?}", thread::current().id());
    // tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    println!("task3 end, thread: {:?}", thread::current().id());
}
