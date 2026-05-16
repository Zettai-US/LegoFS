const ADDR: &str = "0.0.0.0:3345";
#[tokio::main]
async fn main() {
    let addr = std::env::var("BADFS_SERVER_ADDR").unwrap_or_else(|_| ADDR.to_string());
    badfs_server::start_server(&addr).await;
}
