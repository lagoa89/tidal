//! Run the Tidal admin dashboard locally.
//!
//! Prerequisites:
//!   docker compose up -d
//!   DATABASE_URL=postgres://tidal:tidal@localhost:5432/tidal_test \
//!     sqlx migrate run --source tidal-storage-postgres/migrations
//!
//! Run:
//!   cargo run -p tidal-api --example admin_server

use std::sync::Arc;

use tidal_api::create_admin_router;
use tidal_storage_postgres::PostgresStorage;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://tidal:tidal@localhost:5432/tidal_test".to_string());

    println!("Connecting to {db_url}...");
    let storage = PostgresStorage::from_url(&db_url).await?;
    storage.migrate().await?;
    println!("Database connected and migrations applied.");

    let app = create_admin_router(Arc::new(storage));

    let addr = "0.0.0.0:3000";
    let listener = tokio::net::TcpListener::bind(addr).await?;
    println!("Tidal Admin UI running at http://localhost:3000/admin");

    axum::serve(listener, app).await?;

    Ok(())
}
