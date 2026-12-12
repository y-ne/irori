use irori::{connect, fetch, insert, ping};
use serde_json::json;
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

    let i = Instant::now();

    let id = insert(&pool, "yy", json!({"hello": "world"})).await?;
    println!("insert(): {:.2?} (id {id})", i.elapsed());

    let f = Instant::now();

    let jobs = fetch(&pool, "yy").await?;
    println!("fetch(): {:.2?} ({} jobs)", f.elapsed(), jobs.len());

    for job in &jobs {
        println!("{job:?}");
    }

    pool.close().await;

    Ok(())
}
