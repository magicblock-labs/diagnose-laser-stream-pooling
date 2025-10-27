use std::{
    collections::{HashMap, HashSet},
    fs,
    str::FromStr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use futures::StreamExt;
use helius_laserstream::{
    LaserstreamConfig,
    grpc::{SubscribeRequest, SubscribeRequestFilterAccounts},
    subscribe,
};
use solana_pubkey::Pubkey;
use solana_rpc_client::rpc_client::RpcClient;
use solana_sdk::{
    commitment_config::CommitmentConfig,
    instruction::{AccountMeta, Instruction},
    signature::{Keypair, Signer},
    transaction::Transaction,
};
use solana_sdk_ids::system_program;

const ACCOUNTS_FILE: &str = "./data/01_accounts.txt";
const BATCH_SIZE: usize = 5_000;
const TOTAL_ACCOUNTS: usize = 10_000;
const TIMEOUT_DURATION: Duration = Duration::from_secs(60);
const TRANSFERS_PER_TX: usize = 10;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let api_key = std::env::var("HELIUS_API_KEY")
        .expect("HELIUS_API_KEY env var not set");
    let rpc_url = "https://api.devnet.solana.com";

    println!("Reading pubkeys from {}", ACCOUNTS_FILE);
    let all_pubkeys = read_pubkeys_from_file(ACCOUNTS_FILE, TOTAL_ACCOUNTS)?;
    println!("Read {} pubkeys", all_pubkeys.len());

    let first_batch: Vec<Pubkey> =
        all_pubkeys.iter().take(BATCH_SIZE).copied().collect();
    let second_batch: Vec<Pubkey> =
        all_pubkeys.iter().skip(BATCH_SIZE).copied().collect();

    let config = LaserstreamConfig::new(
        "https://laserstream-devnet-ewr.helius-rpc.com".to_string(),
        api_key,
    );

    let mut request = SubscribeRequest::default();

    println!(
        "\n=== Phase 1: Subscribe to first {} accounts ===",
        BATCH_SIZE
    );
    add_subscriptions(&mut request, &first_batch);

    let (stream, stream_handle) = subscribe(config, request);

    let updated_accounts = Arc::new(Mutex::new(HashSet::new()));
    let subscribed_accounts = Arc::new(Mutex::new(
        first_batch.iter().cloned().collect::<HashSet<_>>(),
    ));

    let updates_clone = updated_accounts.clone();
    let subscribed_clone = subscribed_accounts.clone();

    let update_task = tokio::spawn(async move {
        let mut stream = Box::pin(stream);
        while let Some(result) = stream.next().await {
            match result {
                Ok(update) => {
                    if let Some(update_oneof) = &update.update_oneof {
                        use helius_laserstream::grpc::subscribe_update::UpdateOneof;
                        if let UpdateOneof::Account(account_update) =
                            update_oneof
                        {
                            if let Some(acc_info) = &account_update.account {
                                let pubkey = Pubkey::new_from_array(
                                    acc_info
                                        .pubkey
                                        .as_slice()
                                        .try_into()
                                        .unwrap(),
                                );

                                let is_subscribed = subscribed_clone
                                    .lock()
                                    .unwrap()
                                    .contains(&pubkey);
                                if is_subscribed {
                                    let mut updates =
                                        updates_clone.lock().unwrap();
                                    let is_new = updates.insert(pubkey);
                                    if is_new {
                                        println!(
                                            "✓ Update received for {} ({}/{})",
                                            pubkey,
                                            updates.len(),
                                            subscribed_clone
                                                .lock()
                                                .unwrap()
                                                .len()
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    eprintln!("Stream error: {}", e);
                }
            }
        }
    });

    println!(
        "\n=== Sending transactions to first {} accounts ===",
        BATCH_SIZE
    );
    send_transactions_to_accounts(rpc_url, &first_batch).await?;

    println!(
        "\n=== Waiting for updates (timeout: {}s) ===",
        TIMEOUT_DURATION.as_secs()
    );
    wait_for_updates(&updated_accounts, BATCH_SIZE)?;

    println!("\n✅ Phase 1 complete! All {} accounts updated", BATCH_SIZE);

    println!(
        "\n=== Phase 2: Adding {} more subscriptions ===",
        BATCH_SIZE
    );
    add_subscriptions_to_stream(&stream_handle, &second_batch).await?;

    subscribed_accounts
        .lock()
        .unwrap()
        .extend(second_batch.iter());
    updated_accounts.lock().unwrap().clear();

    println!(
        "\n=== Sending transactions to all {} accounts ===",
        TOTAL_ACCOUNTS
    );
    send_transactions_to_accounts(rpc_url, &all_pubkeys).await?;

    println!(
        "\n=== Waiting for updates (timeout: {}s) ===",
        TIMEOUT_DURATION.as_secs()
    );
    wait_for_updates(&updated_accounts, TOTAL_ACCOUNTS)?;

    println!(
        "\n✅ Phase 2 complete! All {} accounts updated",
        TOTAL_ACCOUNTS
    );
    println!("\n🎉 Test passed!");

    update_task.abort();
    Ok(())
}

fn read_pubkeys_from_file(
    path: &str,
    limit: usize,
) -> Result<Vec<Pubkey>, Box<dyn std::error::Error>> {
    let content = fs::read_to_string(path)?;
    let pubkeys: Result<Vec<_>, _> = content
        .lines()
        .filter(|line| !line.trim().is_empty())
        .take(limit)
        .map(|line| Pubkey::from_str(line.trim()))
        .collect();
    Ok(pubkeys?)
}

fn add_subscriptions(request: &mut SubscribeRequest, pubkeys: &[Pubkey]) {
    let mut accounts_map = HashMap::new();

    for pubkey in pubkeys {
        accounts_map.insert(
            format!("account_{}", pubkey),
            SubscribeRequestFilterAccounts {
                account: vec![pubkey.to_string()],
                ..Default::default()
            },
        );
    }

    request.accounts = accounts_map;
}

async fn add_subscriptions_to_stream(
    stream_handle: &helius_laserstream::StreamHandle,
    pubkeys: &[Pubkey],
) -> Result<(), Box<dyn std::error::Error>> {
    let mut accounts_map = HashMap::new();

    for pubkey in pubkeys {
        accounts_map.insert(
            format!("account_{}", pubkey),
            SubscribeRequestFilterAccounts {
                account: vec![pubkey.to_string()],
                ..Default::default()
            },
        );
    }

    let request = SubscribeRequest {
        accounts: accounts_map,
        ..Default::default()
    };

    stream_handle.write(request).await?;
    println!("Added {} subscriptions to stream", pubkeys.len());
    Ok(())
}

async fn send_transactions_to_accounts(
    rpc_url: &str,
    pubkeys: &[Pubkey],
) -> Result<(), Box<dyn std::error::Error>> {
    let rpc_client = RpcClient::new_with_commitment(
        rpc_url.to_string(),
        CommitmentConfig::confirmed(),
    );

    let payer_keypair = load_or_create_keypair()?;
    println!("Using payer: {}", payer_keypair.pubkey());

    let balance = rpc_client.get_balance(&payer_keypair.pubkey())?;
    println!("Payer balance: {} lamports", balance);

    let chunks: Vec<_> = pubkeys.chunks(TRANSFERS_PER_TX).collect();
    let total_txs = chunks.len();

    println!(
        "Sending {} transactions with up to {} transfers each",
        total_txs, TRANSFERS_PER_TX
    );

    for (i, chunk) in chunks.iter().enumerate() {
        let mut instructions = Vec::new();

        for pubkey in chunk.iter() {
            let dest_pubkey: solana_sdk::pubkey::Pubkey =
                solana_sdk::pubkey::Pubkey::new_from_array(pubkey.to_bytes());
            let transfer_ix = Instruction {
                program_id: system_program::ID,
                accounts: vec![
                    AccountMeta::new(payer_keypair.pubkey(), true),
                    AccountMeta::new(dest_pubkey, false),
                ],
                data: bincode::serialize(&(2_u32, 1_u64)).unwrap(),
            };
            instructions.push(transfer_ix);
        }

        let recent_blockhash = rpc_client.get_latest_blockhash()?;
        let mut transaction = Transaction::new_with_payer(
            &instructions,
            Some(&payer_keypair.pubkey()),
        );
        transaction.sign(&[&payer_keypair], recent_blockhash);

        match rpc_client.send_and_confirm_transaction(&transaction) {
            Ok(sig) => {
                if (i + 1) % 100 == 0 || i == total_txs - 1 {
                    println!(
                        "Sent {}/{} transactions (sig: {})",
                        i + 1,
                        total_txs,
                        sig
                    );
                }
            }
            Err(e) => {
                eprintln!("Transaction {} failed: {}", i, e);
            }
        }

        if (i + 1) % 10 == 0 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    println!("All transactions sent");
    Ok(())
}

fn wait_for_updates(
    updated_accounts: &Arc<Mutex<HashSet<Pubkey>>>,
    expected_count: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let start = Instant::now();

    loop {
        let current_count = updated_accounts.lock().unwrap().len();

        if current_count >= expected_count {
            println!(
                "Received all {} updates in {:?}",
                expected_count,
                start.elapsed()
            );
            return Ok(());
        }

        if start.elapsed() >= TIMEOUT_DURATION {
            let updated = updated_accounts.lock().unwrap();
            let missing_count = expected_count - updated.len();

            eprintln!(
                "\n❌ Timeout! Only received {}/{} updates",
                updated.len(),
                expected_count
            );
            eprintln!("Missing {} account updates", missing_count);

            return Err(format!(
                "Timeout waiting for account updates. Expected {}, got {}",
                expected_count,
                updated.len()
            )
            .into());
        }

        std::thread::sleep(Duration::from_millis(100));
    }
}

fn load_or_create_keypair() -> Result<Keypair, Box<dyn std::error::Error>> {
    let keypair_path =
        std::env::var("SOLANA_KEYPAIR_PATH").unwrap_or_else(|_| {
            format!("{}/.config/solana/id.json", std::env::var("HOME").unwrap())
        });

    let keypair_data = fs::read_to_string(&keypair_path)?;
    let keypair_bytes: Vec<u8> = serde_json::from_str(&keypair_data)?;
    Ok(Keypair::from_bytes(&keypair_bytes)?)
}
