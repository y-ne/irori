use irori::{connect, ping};
use std::time::Instant;

#[tokio::main]
async fn main() -> Result<(), sqlx::Error> {
    let _ = dotenvy::dotenv();

    let url = std::env::var("DATABASE_URL").expect("DATABASE_URL err");

    let c = Instant::now();

    let pool = connect(&url).await?;
    println!("connect(): {:.2?}", c.elapsed());

    let p = Instant::now();

    ping(&pool).await?;
    println!("ping(): {:.2?}", p.elapsed());

    pool.close().await;

    Ok(())
}
