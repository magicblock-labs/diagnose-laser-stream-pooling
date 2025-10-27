use laser_test::{run_subscription_multi_stream, DEV_LIST, HOME};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let api_key = std::env::var("HELIUS_API_KEY").expect("HELIUS_API_KEY env var not set");

    let accounts_to_watch = vec![HOME.to_string(), DEV_LIST.to_string()];

    run_subscription_multi_stream(api_key, accounts_to_watch).await
}
