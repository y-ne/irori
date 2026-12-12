use irori::{connect, ping};

#[tokio::main]
async fn main() -> Result<(), sqlx::Error> {
    let _ = dotenvy::dotenv();

    let url = std::env::var("DATABASE_URL").expect("DATABASE_URL err");

    let pool = connect(&url).await?;

    ping(&pool).await?;

    pool.close().await;

    Ok(())
}
