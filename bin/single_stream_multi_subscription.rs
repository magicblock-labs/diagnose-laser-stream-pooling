use std::{
    collections::{HashMap, HashSet},
    fs,
    io::Write,
    str::FromStr,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use futures::StreamExt;
use helius_laserstream::{
    grpc::{SubscribeRequest, SubscribeRequestFilterAccounts, SubscribeUpdate},
    subscribe, LaserstreamConfig,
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

const DIVIDER: usize = 1;
const ACCOUNTS_FILE: &str = "./data/accounts.txt";
const TOTAL_ACCOUNTS: usize = 2_000 / DIVIDER;
const BATCH_SIZE: usize = TOTAL_ACCOUNTS / 2;
const TIMEOUT_DURATION: Duration = Duration::from_secs(10);
const TRANSFERS_PER_TX: usize = 10;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let api_key = std::env::var("HELIUS_API_KEY")
        .expect("HELIUS_API_KEY env var not set");
    let rpc_url = format!("https://devnet.helius-rpc.com/?api-key={api_key}");

    println!("Reading pubkeys from {ACCOUNTS_FILE}");
    let all_pubkeys = read_pubkeys_from_file(ACCOUNTS_FILE, TOTAL_ACCOUNTS)?;
    println!("Read {} pubkeys", all_pubkeys.len());

    let first_batch: Vec<Pubkey> =
        all_pubkeys.iter().take(BATCH_SIZE).copied().collect();
    let second_batch: Vec<Pubkey> =
        all_pubkeys.iter().skip(BATCH_SIZE).copied().collect();

    let mut batch_map = HashMap::new();
    for (i, pubkey) in all_pubkeys.iter().enumerate() {
        let batch = if i < BATCH_SIZE { 1 } else { 2 };
        batch_map.insert(*pubkey, batch);
    }

    let config = LaserstreamConfig::new(
        "https://laserstream-devnet-ewr.helius-rpc.com".to_string(),
        api_key,
    );

    let mut request = SubscribeRequest::default();

    println!("\n=== Phase 1: Subscribe to first {BATCH_SIZE} accounts ===");
    add_subscriptions(&mut request, &first_batch);

    let (stream, stream_handle) = subscribe(config, request);

    let updated_accounts = Arc::new(Mutex::new(HashSet::new()));
    let updated_count = Arc::new(AtomicUsize::new(0));
    let subscribed_accounts = Arc::new(Mutex::new(
        first_batch.iter().cloned().collect::<HashSet<_>>(),
    ));

    let updates_clone = updated_accounts.clone();
    let updated_count_clone = updated_count.clone();
    let subscribed_clone = subscribed_accounts.clone();
    let batch_map_clone = batch_map.clone();

    let update_task = tokio::spawn(async move {
        let mut stream = Box::pin(stream);
        while let Some(result) = stream.next().await {
            match result {
                Ok(update) => {
                    if let Some(pubkey) = extract_pubkey(&update) {
                        handle_account_update(
                            pubkey,
                            &subscribed_clone,
                            &updates_clone,
                            &updated_count_clone,
                            &batch_map_clone,
                        );
                    }
                }
                Err(e) => {
                    eprintln!("Stream error: {e}");
                }
            }
        }
    });

    println!("\n=== Sending transactions to first {BATCH_SIZE} accounts ===");
    send_transactions_to_accounts(&rpc_url, &first_batch).await?;

    println!(
        "\n=== Waiting for updates (timeout: {}s) ===",
        TIMEOUT_DURATION.as_secs()
    );
    wait_for_updates(&updated_accounts, &first_batch, &batch_map)?;

    println!("\n✅ Phase 1 complete! All {BATCH_SIZE} accounts updated");

    println!("\n=== Phase 2: Adding {BATCH_SIZE} more subscriptions ===");
    subscribed_accounts
        .lock()
        .unwrap()
        .extend(second_batch.iter());

    let all_subscribed: Vec<Pubkey> = subscribed_accounts
        .lock()
        .unwrap()
        .iter()
        .cloned()
        .collect();

    let mut request = SubscribeRequest::default();
    add_subscriptions(&mut request, &all_subscribed);
    stream_handle.write(request).await?;
    updated_accounts.lock().unwrap().clear();
    updated_count.store(0, Ordering::Relaxed);

    let subscribed_pubkeys: Vec<Pubkey> = {
        let mut combined = first_batch.clone();
        combined.extend(second_batch.iter());
        combined
    };

    println!(
        "\n=== Sending transactions to {} subscribed accounts ===",
        subscribed_pubkeys.len()
    );
    send_transactions_to_accounts(&rpc_url, &subscribed_pubkeys).await?;

    println!(
        "\n=== Waiting for updates (timeout: {}s) ===",
        TIMEOUT_DURATION.as_secs()
    );
    wait_for_updates(&updated_accounts, &subscribed_pubkeys, &batch_map)?;

    println!("\n✅ Phase 2 complete! All {TOTAL_ACCOUNTS} accounts updated");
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
    for pubkey in pubkeys {
        request.accounts.insert(
            format!("account_{pubkey}"),
            SubscribeRequestFilterAccounts {
                account: vec![pubkey.to_string()],
                ..Default::default()
            },
        );
    }
}

async fn send_transactions_to_accounts(
    rpc_url: &str,
    pubkeys: &[Pubkey],
) -> Result<(), Box<dyn std::error::Error>> {
    let rpc_client = Arc::new(RpcClient::new_with_commitment(
        rpc_url.to_string(),
        CommitmentConfig::confirmed(),
    ));

    let payer_keypair = load_keypair()?;
    println!("Using payer: {}", payer_keypair.pubkey());

    let balance = rpc_client.get_balance(&payer_keypair.pubkey())?;
    println!("Payer balance: {balance} lamports");

    let chunks: Vec<_> = pubkeys.chunks(TRANSFERS_PER_TX).collect();
    let total_txs = chunks.len();

    println!(
        "Sending {total_txs} transactions with up to {TRANSFERS_PER_TX} transfers each"
    );

    // Build all unsigned transactions
    let mut transactions = Vec::with_capacity(total_txs);
    for chunk in chunks.iter() {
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

        let transaction = Transaction::new_with_payer(
            &instructions,
            Some(&payer_keypair.pubkey()),
        );
        transactions.push(transaction);
    }

    // Send transactions in parallel chunks of 100
    const PARALLEL_CHUNK_SIZE: usize = 100;
    for (chunk_idx, tx_chunk) in
        transactions.chunks_mut(PARALLEL_CHUNK_SIZE).enumerate()
    {
        let start_tx = chunk_idx * PARALLEL_CHUNK_SIZE;
        println!(
            "Sending parallel chunk {}/{} (txs {}-{})",
            chunk_idx + 1,
            total_txs.div_ceil(PARALLEL_CHUNK_SIZE),
            start_tx + 1,
            (start_tx + tx_chunk.len()).min(total_txs)
        );

        // Get fresh blockhash for this chunk
        let recent_blockhash = rpc_client.get_latest_blockhash()?;

        // Sign transactions in this chunk
        for tx in tx_chunk.iter_mut() {
            tx.sign(&[&payer_keypair], recent_blockhash);
        }

        let futures: Vec<_> = tx_chunk
            .iter()
            .enumerate()
            .map(|(i, tx)| {
                let rpc_client = Arc::clone(&rpc_client);
                let tx = tx.clone();
                let chunk_pubkeys = chunks[start_tx + i].to_vec();
                tokio::spawn(async move {
                    match tokio::task::spawn_blocking(move || {
                        rpc_client.send_and_confirm_transaction(&tx)
                    })
                    .await
                    {
                        Ok(send_result) => match send_result {
                            Ok(sig) => Ok((start_tx + i, sig)),
                            Err(e) => Err((
                                start_tx + i,
                                Box::new(e)
                                    as Box<dyn std::error::Error + Send>,
                                chunk_pubkeys,
                            )),
                        },
                        Err(join_err) => Err((
                            start_tx + i,
                            Box::new(join_err)
                                as Box<dyn std::error::Error + Send>,
                            chunk_pubkeys,
                        )),
                    }
                })
            })
            .collect();

        let results = futures::future::join_all(futures).await;

        let mut bad_accounts = Vec::new();

        for result in results {
            match result {
                Ok(Ok((idx, sig))) => {
                    if (idx + 1) % 100 == 0 || idx == total_txs - 1 {
                        println!(
                            "Sent {}/{} transactions (sig: {})",
                            idx + 1,
                            total_txs,
                            sig
                        );
                    }
                }
                Ok(Err((idx, e, affected_pubkeys))) => {
                    let err_msg = e.to_string();
                    eprintln!("Transaction {idx} failed: {err_msg}");

                    if err_msg.contains("Transaction simulation failed")
                        && err_msg.contains("account")
                        && err_msg.contains("with insufficient funds for rent")
                    {
                        eprintln!(
                            "Detected insufficient rent error. Checking affected accounts..."
                        );
                        bad_accounts.extend(affected_pubkeys);
                    }
                }
                Err(e) => {
                    eprintln!("Spawn error: {e}");
                }
            }
        }

        if !bad_accounts.is_empty() {
            match check_accounts_for_rent(&rpc_client, &bad_accounts) {
                Ok(insufficient) => {
                    if !insufficient.is_empty() {
                        eprintln!(
                            "\n⚠️  Found {} accounts with insufficient rent balance",
                            insufficient.len()
                        );
                        if let Err(e) = remove_accounts_from_file(
                            ACCOUNTS_FILE,
                            &insufficient,
                        ) {
                            eprintln!(
                                "Failed to remove accounts from file: {e}"
                            );
                        }
                    }
                }
                Err(e) => {
                    eprintln!("Failed to check account balances: {e}");
                }
            }
        }

        // Small delay between chunks to avoid overwhelming the RPC
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    println!("All transactions sent");
    Ok(())
}

fn wait_for_updates(
    updated_accounts: &Arc<Mutex<HashSet<Pubkey>>>,
    expected_pubkeys: &[Pubkey],
    batch_map: &HashMap<Pubkey, usize>,
) -> Result<(), Box<dyn std::error::Error>> {
    let start = Instant::now();
    let expected_count = expected_pubkeys.len();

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
            let missing: Vec<_> = expected_pubkeys
                .iter()
                .filter(|p| !updated.contains(p))
                .collect();

            eprintln!(
                "\n❌ Timeout! Only received {}/{} updates",
                updated.len(),
                expected_count
            );
            eprintln!("Updated accounts ({}):", updated.len());
            for pubkey in updated.iter() {
                let batch = batch_map.get(pubkey).unwrap();
                eprintln!("  {pubkey} (batch {batch})");
            }

            eprintln!("Missing {} account updates", missing.len());
            if !missing.is_empty() {
                eprintln!("Missing pubkeys:");
                for pubkey in missing {
                    let batch = batch_map.get(pubkey).unwrap();
                    eprintln!("  {pubkey} (batch {batch})");
                }
            }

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

fn load_keypair() -> Result<Keypair, Box<dyn std::error::Error>> {
    let keypair_path =
        std::env::var("SOLANA_KEYPAIR_PATH").unwrap_or_else(|_| {
            format!("{}/.config/solana/id.json", std::env::var("HOME").unwrap())
        });

    let keypair_data = fs::read_to_string(&keypair_path)?;
    let keypair_bytes: Vec<u8> = serde_json::from_str(&keypair_data)?;
    Ok(Keypair::from_bytes(&keypair_bytes)?)
}

fn extract_pubkey(update: &SubscribeUpdate) -> Option<Pubkey> {
    if let Some(update_oneof) = &update.update_oneof {
        use helius_laserstream::grpc::subscribe_update::UpdateOneof;
        if let UpdateOneof::Account(account_update) = update_oneof {
            if let Some(acc_info) = &account_update.account {
                let pubkey = Pubkey::new_from_array(
                    acc_info.pubkey.as_slice().try_into().unwrap(),
                );
                Some(pubkey)
            } else {
                None
            }
        } else {
            None
        }
    } else {
        None
    }
}

fn handle_account_update(
    pubkey: Pubkey,
    subscribed_accounts: &Arc<Mutex<HashSet<Pubkey>>>,
    updated_accounts: &Arc<Mutex<HashSet<Pubkey>>>,
    updated_count: &Arc<AtomicUsize>,
    batch_map: &HashMap<Pubkey, usize>,
) {
    let is_subscribed = subscribed_accounts.lock().unwrap().contains(&pubkey);
    if is_subscribed {
        let mut updates = updated_accounts.lock().unwrap();
        let is_new = updates.insert(pubkey);
        if is_new {
            updated_count.fetch_add(1, Ordering::Relaxed);
            let batch = batch_map.get(&pubkey).copied().unwrap_or(0);
            let total_subscribed = subscribed_accounts.lock().unwrap().len();
            println!(
                "✓ Update received for {} (batch {}) ({}/{})",
                pubkey,
                batch,
                updated_count.load(Ordering::Relaxed),
                total_subscribed
            );
        }
    }
}

const MIN_RENT_EXEMPT_BALANCE: u64 = 890_880;

fn check_accounts_for_rent(
    rpc_client: &RpcClient,
    pubkeys: &[Pubkey],
) -> Result<Vec<Pubkey>, Box<dyn std::error::Error>> {
    let mut insufficient_accounts = Vec::new();

    println!(
        "Checking {} accounts for sufficient rent balance...",
        pubkeys.len()
    );

    for pubkey in pubkeys {
        let sdk_pubkey =
            solana_sdk::pubkey::Pubkey::new_from_array(pubkey.to_bytes());

        match rpc_client.get_balance(&sdk_pubkey) {
            Ok(balance) => {
                if balance < MIN_RENT_EXEMPT_BALANCE {
                    println!(
                        "Account {pubkey} has insufficient balance: {balance} lamports (minimum: {MIN_RENT_EXEMPT_BALANCE})"
                    );
                    insufficient_accounts.push(*pubkey);
                }
            }
            Err(e) => {
                eprintln!("Failed to get balance for {pubkey}: {e}");
            }
        }
    }

    Ok(insufficient_accounts)
}

fn remove_accounts_from_file(
    path: &str,
    accounts_to_remove: &[Pubkey],
) -> Result<(), Box<dyn std::error::Error>> {
    if accounts_to_remove.is_empty() {
        return Ok(());
    }

    println!(
        "\nRemoving {} accounts from {}",
        accounts_to_remove.len(),
        path
    );

    let content = fs::read_to_string(path)?;
    let remove_set: HashSet<String> =
        accounts_to_remove.iter().map(|p| p.to_string()).collect();

    let remaining_lines: Vec<String> = content
        .lines()
        .filter(|line| {
            let trimmed = line.trim();
            !trimmed.is_empty() && !remove_set.contains(trimmed)
        })
        .map(|s| s.to_string())
        .collect();

    let mut file = fs::File::create(path)?;
    for line in remaining_lines {
        writeln!(file, "{line}")?;
    }

    println!(
        "Successfully removed {} accounts from {}",
        accounts_to_remove.len(),
        path
    );
    Ok(())
}
