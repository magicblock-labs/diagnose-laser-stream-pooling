use futures::StreamExt;
use helius_laserstream::{
    grpc::{SubscribeRequest, SubscribeRequestFilterAccounts},
    subscribe, LaserstreamConfig,
};
use solana_pubkey::Pubkey;

pub const HOME: &str = "Fuf1n4ue9rZ4M3nXUJMo8XPforY7BRjg6vxxXoYJ9qHD";
pub const DEV_LIST: &str = "83UBXmTNMXG2PEUAUtMtbeSqvAhMWgPPKFCeEoFTRF1Y";

pub mod laser_client;
pub mod laser_stream_pool;

pub mod laser_client_test_utils;

pub async fn run_subscription_multi_stream(
    api_key: String,
    accounts_to_watch: Vec<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    println!("Subscribing to accounts: {accounts_to_watch:?}");

    let config = LaserstreamConfig::new(
        "https://laserstream-devnet-ewr.helius-rpc.com".to_string(),
        api_key,
    );

    let mut request = SubscribeRequest::default();
    request.accounts.insert(
        "watched-account".to_string(),
        SubscribeRequestFilterAccounts {
            account: accounts_to_watch.clone(),
            ..Default::default()
        },
    );

    let (stream, _handle) = subscribe(config, request);
    tokio::pin!(stream);

    println!("Listening for account updates...\n");

    while let Some(result) = stream.next().await {
        match result {
            Ok(update) => {
                if let Some(update_oneof) = &update.update_oneof {
                    use helius_laserstream::grpc::subscribe_update::UpdateOneof;
                    match update_oneof {
                        UpdateOneof::Account(account_update) => {
                            handle_account_update(account_update);
                        }
                        other => {
                            println!("Received other update type: {other:?}");
                        }
                    }
                }
            }
            Err(e) => {
                eprintln!("Stream error: {e}");
            }
        }
    }

    Ok(())
}

pub fn handle_account_update(
    account_update: &helius_laserstream::grpc::SubscribeUpdateAccount,
) {
    println!("--- Account update @ slot {} ---", account_update.slot);
    println!("is_startup: {}", account_update.is_startup);
    match &account_update.account {
        Some(acc_info) => {
            let pubkey = Pubkey::new_from_array(
                acc_info.pubkey.as_slice().try_into().unwrap(),
            );
            let owner = Pubkey::new_from_array(
                acc_info.owner.as_slice().try_into().unwrap(),
            );
            println!(
                "Account exists: pubkey={} owner={}, lamports={}, data_len={}",
                pubkey,
                owner,
                acc_info.lamports,
                acc_info.data.len()
            );
        }
        None => {
            println!("Account field is None → possibly deleted or missing");
        }
    }
    println!();
}
