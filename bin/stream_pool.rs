use laser_test::{
    laser_client_test_utils::*,
    laser_stream_pool::{
        LaserStreamPool, LaserStreamPoolConfig, SubscriptionUpdate,
    },
};
use log::*;

const SUBSCRIPTION_THROTTLE_MS: u64 = 20;
const TOTAL_ACCOUNTS: usize = 10_000;
const BATCH_SIZE: usize = TOTAL_ACCOUNTS / 2;
const MAX_STREAMS: usize = 60; // Small limit to trigger consolidation quickly

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::init();

    let api_key = std::env::var("HELIUS_API_KEY")
        .expect("HELIUS_API_KEY env var not set");
    let rpc_url = format!("https://devnet.helius-rpc.com/?api-key={api_key}");

    // Load and prepare accounts
    let all_pubkeys = load_and_shuffle_accounts(TOTAL_ACCOUNTS)?;
    let (first_batch, second_batch) =
        split_into_batches(&all_pubkeys, BATCH_SIZE);
    let (batch_map, tx_map) = create_account_maps(&all_pubkeys, BATCH_SIZE);

    // Create LaserStreamPool
    let config = LaserStreamPoolConfig {
        url: "https://laserstream-devnet-ewr.helius-rpc.com".to_string(),
        api_key: api_key.clone(),
        max_accounts_per_stream: 2_000,
        max_streams: MAX_STREAMS,
        subscription_throttle_ms: SUBSCRIPTION_THROTTLE_MS,
    };
    let laserstream_config = helius_laserstream::LaserstreamConfig::new(
        config.url.clone(),
        config.api_key.clone(),
    );

    let (update_sender, update_receiver) =
        tokio::sync::mpsc::unbounded_channel::<SubscriptionUpdate>();
    let mut stream_pool =
        LaserStreamPool::new(config, laserstream_config, update_sender);

    // Start update listener
    let shared_state = SharedState::new();
    let update_listener = start_update_listener(
        update_receiver,
        std::sync::Arc::clone(&shared_state.updated_accounts),
        std::sync::Arc::clone(&shared_state.updated_count),
    );

    // Phase 1: Subscribe to first batch of accounts one by one
    // This will create individual streams until we hit MAX_STREAMS, then consolidate
    info!(
        "\n=== Phase 1: Subscribing to first {} accounts (MAX_STREAMS: {}) ===",
        first_batch.len(),
        MAX_STREAMS
    );

    for (i, pubkey) in first_batch.iter().enumerate() {
        if let Err(e) = stream_pool.add_sub(*pubkey).await {
            error!("Failed to subscribe to account {pubkey}: {e}");
            return Err(e.into());
        }
        if (i + 1) % 1000 == 0 || i == first_batch.len() - 1 {
            info!("Subscribed to {}/{} accounts", i + 1, first_batch.len());
        }
    }

    // Send transactions to first batch and wait for updates
    send_and_wait_for_updates(
        &rpc_url,
        &first_batch,
        &batch_map,
        &tx_map,
        &shared_state,
    )
    .await?;

    info!(
        "\n✅ Phase 1 complete! All {} accounts updated",
        first_batch.len()
    );

    // Phase 2: Subscribe to second batch of accounts one by one
    // This will continue creating streams and may trigger consolidation again
    info!("\n=== Phase 2: Subscribing to second {} accounts (MAX_STREAMS: {}) ===",
        second_batch.len(), MAX_STREAMS);

    for (i, pubkey) in second_batch.iter().enumerate() {
        if let Err(e) = stream_pool.add_sub(*pubkey).await {
            error!("Failed to subscribe to account {pubkey}: {e}");
            return Err(e.into());
        }
        if (i + 1) % 1000 == 0 || i == second_batch.len() - 1 {
            info!("Subscribed to {}/{} accounts", i + 1, second_batch.len());
        }
    }

    // Reset update tracking for second batch
    shared_state.reset_updates();

    // Send transactions to all accounts and wait for updates
    let all_subscribed: Vec<solana_pubkey::Pubkey> = first_batch
        .iter()
        .chain(second_batch.iter())
        .copied()
        .collect();
    send_and_wait_for_updates(
        &rpc_url,
        &all_subscribed,
        &batch_map,
        &tx_map,
        &shared_state,
    )
    .await?;

    info!(
        "\n✅ Phase 2 complete! All {} accounts updated",
        all_subscribed.len()
    );

    // Clean up
    update_listener.abort();

    info!("\n🎉 Stream pool test passed!");
    Ok(())
}
