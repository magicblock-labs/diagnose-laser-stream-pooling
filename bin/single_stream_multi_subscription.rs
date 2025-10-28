use std::{
    collections::{HashMap, HashSet},
    fs,
    str::FromStr,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use rand::seq::SliceRandom;

use futures::StreamExt;
use helius_laserstream::{
    grpc::{SubscribeRequest, SubscribeRequestFilterAccounts, SubscribeUpdate},
    subscribe, LaserstreamConfig,
};
use log::*;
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
const TOTAL_ACCOUNTS: usize = 60_000 / DIVIDER;
const BATCH_SIZE: usize = TOTAL_ACCOUNTS / 2;
const TIMEOUT_DURATION: Duration = Duration::from_secs(4);
const TRANSFERS_PER_TX: usize = 10;
const MAX_ACCOUNTS_PER_STREAM: usize = 1_000;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::init();

    let api_key = std::env::var("HELIUS_API_KEY")
        .expect("HELIUS_API_KEY env var not set");
    let rpc_url = format!("https://devnet.helius-rpc.com/?api-key={api_key}");

    info!("Reading pubkeys from {ACCOUNTS_FILE}");
    let mut all_pubkeys =
        read_pubkeys_from_file(ACCOUNTS_FILE, TOTAL_ACCOUNTS)?;
    info!("Read {} pubkeys", all_pubkeys.len());

    info!("Shuffling accounts...");
    let mut rng = rand::thread_rng();
    all_pubkeys.shuffle(&mut rng);
    info!("Accounts shuffled");

    let first_batch: Vec<Pubkey> =
        all_pubkeys.iter().take(BATCH_SIZE).copied().collect();
    let second_batch: Vec<Pubkey> =
        all_pubkeys.iter().skip(BATCH_SIZE).copied().collect();

    let mut batch_map = HashMap::new();
    let mut tx_map = HashMap::new();
    for (i, pubkey) in all_pubkeys.iter().enumerate() {
        let batch = if i < BATCH_SIZE { 1 } else { 2 };
        let tx_idx = i / TRANSFERS_PER_TX;
        batch_map.insert(*pubkey, batch);
        tx_map.insert(*pubkey, (tx_idx, batch));
    }

    let tx_sig_map = Arc::new(Mutex::new(HashMap::new()));
    let updated_accounts = Arc::new(Mutex::new(HashSet::new()));
    let updated_count = Arc::new(AtomicUsize::new(0));
    let subscribed_accounts = Arc::new(Mutex::new(HashSet::new()));

    info!(
        "\n=== Phase 1: Subscribe to first {BATCH_SIZE} accounts ==="
    );

    let mut stream_chunks = chunk_accounts(&first_batch);

    let mut stream_handles = Vec::new();
    let mut update_tasks = Vec::new();

    info!("Subscribing to {} accounts", first_batch.len());
    for (stream_idx, chunk) in stream_chunks.iter().enumerate() {
        debug!(
            "  Creating stream {} for {} accounts",
            stream_idx + 1,
            chunk.len()
        );

        let config = LaserstreamConfig::new(
            "https://laserstream-devnet-ewr.helius-rpc.com".to_string(),
            api_key.clone(),
        );

        let mut request = SubscribeRequest::default();
        add_subscriptions(&mut request, chunk);

        let (stream, stream_handle) = subscribe(config, request);
        stream_handles.push(stream_handle);

        subscribed_accounts.lock().unwrap().extend(chunk.iter());

        let update_task = create_update_task(
            stream,
            Arc::clone(&subscribed_accounts),
            Arc::clone(&updated_accounts),
            Arc::clone(&updated_count),
            batch_map.clone(),
        );
        update_tasks.push(update_task);
    }
    info!("Subscribed to {} accounts", first_batch.len());

    info!(
        "\n=== Sending transactions to first {BATCH_SIZE} accounts ==="
    );
    info!(
        "Sending {} transactions",
        first_batch.len() / TRANSFERS_PER_TX
    );
    send_transactions_to_accounts(
        &rpc_url,
        &first_batch,
        Arc::clone(&tx_sig_map),
        Arc::clone(&updated_count),
    )
    .await?;
    info!("Sent {} transactions", first_batch.len() / TRANSFERS_PER_TX);

    info!(
        "\n=== Waiting for updates (timeout: {}s) ===",
        TIMEOUT_DURATION.as_secs()
    );
    wait_for_updates(
        &updated_accounts,
        &first_batch,
        &batch_map,
        &tx_map,
        &tx_sig_map,
    )?;

    info!("\n✅ Phase 1 complete! All {BATCH_SIZE} accounts updated");

    info!(
        "\n=== Phase 2: Adding {BATCH_SIZE} more subscriptions ==="
    );

    let second_batch_chunks = chunk_accounts(&second_batch);

    let mut new_stream_accounts = Vec::new();

    for (chunk_idx, chunk) in second_batch_chunks.iter().enumerate() {
        let stream_idx = stream_chunks.len() + chunk_idx;

        if stream_idx < stream_handles.len() {
            debug!(
                "Adding {} accounts to existing stream {}",
                chunk.len(),
                stream_idx + 1
            );

            let all_on_stream: Vec<Pubkey> = stream_chunks[stream_idx]
                .iter()
                .chain(chunk.iter())
                .cloned()
                .collect();

            let request = create_request_for_accounts(&all_on_stream);
            stream_handles[stream_idx].write(request).await?;

            // Update the stored chunks to include new accounts
            stream_chunks[stream_idx].extend(chunk.iter().cloned());
        } else {
            debug!(
                "Will create new stream {} for {} accounts",
                stream_idx + 1,
                chunk.len()
            );
            new_stream_accounts.extend(chunk.iter().cloned());
        }

        subscribed_accounts.lock().unwrap().extend(chunk.iter());
    }

    if !new_stream_accounts.is_empty() {
        let new_chunks = chunk_accounts(&new_stream_accounts);

        for chunk in new_chunks {
            let config = LaserstreamConfig::new(
                "https://laserstream-devnet-ewr.helius-rpc.com".to_string(),
                api_key.clone(),
            );

            let mut request = SubscribeRequest::default();
            add_subscriptions(&mut request, &chunk);

            let (stream, stream_handle) = subscribe(config, request);
            stream_handles.push(stream_handle);

            subscribed_accounts.lock().unwrap().extend(chunk.iter());

            let update_task = create_update_task(
                stream,
                Arc::clone(&subscribed_accounts),
                Arc::clone(&updated_accounts),
                Arc::clone(&updated_count),
                batch_map.clone(),
            );
            update_tasks.push(update_task);

            stream_chunks.push(chunk);
        }
    }

    updated_accounts.lock().unwrap().clear();
    updated_count.store(0, Ordering::Relaxed);

    let subscribed_pubkeys: Vec<Pubkey> = {
        let mut combined = first_batch.clone();
        combined.extend(second_batch.iter());
        combined
    };

    info!(
        "\n=== Sending transactions to {} subscribed accounts ===",
        subscribed_pubkeys.len()
    );
    info!(
        "Sending total {} transactions",
        subscribed_pubkeys.len() / TRANSFERS_PER_TX
    );
    send_transactions_to_accounts(
        &rpc_url,
        &subscribed_pubkeys,
        Arc::clone(&tx_sig_map),
        Arc::clone(&updated_count),
    )
    .await?;

    info!(
        "\n=== Waiting for updates (timeout: {}s) ===",
        TIMEOUT_DURATION.as_secs()
    );
    wait_for_updates(
        &updated_accounts,
        &subscribed_pubkeys,
        &batch_map,
        &tx_map,
        &tx_sig_map,
    )?;

    info!(
        "\n✅ Phase 2 complete! All {TOTAL_ACCOUNTS} accounts updated"
    );
    info!("\n🎉 Test passed!");

    for task in update_tasks {
        task.abort();
    }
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
    request.accounts.insert(
        "accounts".to_string(),
        SubscribeRequestFilterAccounts {
            account: pubkeys.iter().map(|p| p.to_string()).collect(),
            ..Default::default()
        },
    );
}

async fn send_transactions_to_accounts(
    rpc_url: &str,
    pubkeys: &[Pubkey],
    tx_sig_map: Arc<Mutex<HashMap<usize, String>>>,
    updated_count: Arc<AtomicUsize>,
) -> Result<(), Box<dyn std::error::Error>> {
    let rpc_client = Arc::new(RpcClient::new_with_commitment(
        rpc_url.to_string(),
        CommitmentConfig::confirmed(),
    ));

    let payer_keypair = Arc::new(load_keypair()?);
    debug!("Using payer: {}", payer_keypair.pubkey());

    let balance = rpc_client.get_balance(&payer_keypair.pubkey())?;
    debug!("Payer balance: {balance} lamports");

    let chunks: Vec<_> = pubkeys.chunks(TRANSFERS_PER_TX).collect();
    let total_txs = chunks.len();

    info!(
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
            Some(&payer_keypair.as_ref().pubkey()),
        );
        transactions.push(transaction);
    }

    // Send transactions in parallel chunks of 100
    const PARALLEL_CHUNK_SIZE: usize = 100;
    let tx_chunks = transactions.chunks_mut(PARALLEL_CHUNK_SIZE);
    let tx_chunks_len = tx_chunks.len();
    debug!("Sending {tx_chunks_len} transaction chunks in parallel");
    for (chunk_idx, tx_chunk) in tx_chunks.enumerate() {
        let start_tx = chunk_idx * PARALLEL_CHUNK_SIZE;
        debug!(
            "Sending parallel chunk {}/{} (txs {}-{})",
            chunk_idx + 1,
            tx_chunks_len,
            start_tx + 1,
            (start_tx + tx_chunk.len()).min(total_txs)
        );

        // Get fresh blockhash for this chunk
        let recent_blockhash = rpc_client.get_latest_blockhash()?;

        // Sign transactions in this chunk
        for tx in tx_chunk.iter_mut() {
            tx.sign(&[payer_keypair.as_ref()], recent_blockhash);
        }

        let futures: Vec<_> = tx_chunk
            .iter()
            .enumerate()
            .map(|(i, tx)| {
                let rpc_client = Arc::clone(&rpc_client);
                let payer_keypair = Arc::clone(&payer_keypair);
                let tx = tx.clone();
                let chunk_pubkeys = chunks[start_tx + i].to_vec();
                let tx_sig_map = Arc::clone(&tx_sig_map);
                tokio::spawn(async move {
                    let tx_idx = start_tx + i;
                    let tx_sig = tx.signatures[0].to_string();
                    tx_sig_map.lock().unwrap().insert(tx_idx, tx_sig);
                    let rpc_client_clone = Arc::clone(&rpc_client);

                    match tokio::task::spawn_blocking(move || {
                        rpc_client.send_and_confirm_transaction(&tx)
                    })
                    .await
                    {
                        Ok(send_result) => match send_result {
                            Ok(sig) => Ok((tx_idx, sig)),
                            Err(e) => {
                                let err_msg = e.to_string();
                                if err_msg.contains("Transaction simulation failed")
                                    && err_msg.contains("account")
                                    && err_msg.contains("with insufficient funds for rent")
                                {
                                    warn!("Detected insufficient rent error for transaction {tx_idx}. Resending with adjusted transfers...");
                                    // Build new instructions
                                    let mut new_instructions = Vec::new();
                                    for pubkey in &chunk_pubkeys {
                                        let sdk_pubkey = solana_sdk::pubkey::Pubkey::new_from_array(pubkey.to_bytes());
                                        match rpc_client_clone.get_balance(&sdk_pubkey) {
                                            Ok(balance) => {
                                                let lamports_to_transfer = if balance < MIN_RENT_EXEMPT_BALANCE {
                                                    MIN_RENT_EXEMPT_BALANCE - balance
                                                } else {
                                                    1
                                                };
                                                let transfer_ix = Instruction {
                                                    program_id: system_program::ID,
                                                    accounts: vec![
                                                        AccountMeta::new(payer_keypair.as_ref().pubkey(), true),
                                                        AccountMeta::new(sdk_pubkey, false),
                                                    ],
                                                    data: bincode::serialize(&(2_u32, lamports_to_transfer)).unwrap(),
                                                };
                                                new_instructions.push(transfer_ix);
                                            }
                                            Err(balance_err) => {
                                                error!("Failed to get balance for {pubkey}: {balance_err}");
                                                let transfer_ix = Instruction {
                                                program_id: system_program::ID,
                                                accounts: vec![
                                                AccountMeta::new(payer_keypair.as_ref().pubkey(), true),
                                                AccountMeta::new(sdk_pubkey, false),
                                                ],
                                                data: bincode::serialize(&(2_u32, MIN_RENT_EXEMPT_BALANCE)).unwrap(),
                                                };
                                                new_instructions.push(transfer_ix);
                                            }
                                        }
                                    }
                                    // Build new transaction
                                    let mut new_transaction = Transaction::new_with_payer(
                                        &new_instructions,
                                        Some(&payer_keypair.as_ref().pubkey()),
                                    );
                                    match rpc_client_clone.get_latest_blockhash() {
                                        Ok(recent_blockhash) => {
                                            new_transaction.sign(&[payer_keypair.as_ref()], recent_blockhash);
                                            let rpc_client_resend = Arc::clone(&rpc_client_clone);
                                            // Resend
                                            match tokio::task::spawn_blocking(move || {
                                                rpc_client_resend.send_and_confirm_transaction(&new_transaction)
                                            })
                                            .await
                                            {
                                                Ok(resend_result) => match resend_result {
                                                    Ok(new_sig) => {
                                                        info!("Resent transaction {tx_idx} with signature {new_sig}");
                                                        Ok((tx_idx, new_sig))
                                                    }
                                                    Err(resend_err) => Err((
                                                        tx_idx,
                                                        Box::new(resend_err) as Box<dyn std::error::Error + Send>,
                                                        chunk_pubkeys,
                                                    )),
                                                },
                                                Err(resend_join_err) => Err((
                                                    tx_idx,
                                                    Box::new(resend_join_err) as Box<dyn std::error::Error + Send>,
                                                    chunk_pubkeys,
                                                )),
                                            }
                                        }
                                        Err(blockhash_err) => Err((
                                            tx_idx,
                                            Box::new(blockhash_err) as Box<dyn std::error::Error + Send>,
                                            chunk_pubkeys,
                                        )),
                                    }
                                } else {
                                    Err((
                                        tx_idx,
                                        Box::new(e) as Box<dyn std::error::Error + Send>,
                                        chunk_pubkeys,
                                    ))
                                }
                            },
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

        for result in results {
            match result {
                Ok(Ok((idx, sig))) => {
                    if (idx + 1) % 100 == 0 || idx == total_txs - 1 {
                        debug!(
                            "Sent {}/{} transactions (sig: {})",
                            idx + 1,
                            total_txs,
                            sig
                        );
                    }
                }
                Ok(Err((idx, e, _))) => {
                    error!("Transaction {idx} failed: {e}");
                }
                Err(e) => {
                    error!("Spawn error: {e}");
                }
            }
        }

        let total_triggered =
            (chunk_idx + 1) * PARALLEL_CHUNK_SIZE * TRANSFERS_PER_TX;
        let total_triggered = total_triggered.min(pubkeys.len());
        let current_updates = updated_count.load(Ordering::Relaxed);
        info!(
            "Received {} / {} triggered / {} total updates",
            current_updates,
            total_triggered,
            pubkeys.len()
        );

        // Small delay between chunks to avoid overwhelming the RPC
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    info!("All transactions sent");
    Ok(())
}

fn wait_for_updates(
    updated_accounts: &Arc<Mutex<HashSet<Pubkey>>>,
    expected_pubkeys: &[Pubkey],
    batch_map: &HashMap<Pubkey, usize>,
    tx_map: &HashMap<Pubkey, (usize, usize)>,
    tx_sig_map: &Arc<Mutex<HashMap<usize, String>>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let start = Instant::now();
    let expected_count = expected_pubkeys.len();

    loop {
        let current_count = updated_accounts.lock().unwrap().len();

        if current_count >= expected_count {
            trace!(
                "Received all {} account updates in {:?}",
                expected_count,
                start.elapsed()
            );
            info!(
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

            error!(
                "Timeout! Only received {}/{} updates",
                updated.len(),
                expected_count
            );
            trace!("Updated accounts ({})", updated.len());
            for pubkey in updated.iter() {
                let batch = batch_map.get(pubkey).unwrap();
                trace!("  {pubkey} (batch {batch})");
            }

            // Group missing updates by transaction signature
            let sig_map = tx_sig_map.lock().unwrap();
            let mut sig_to_accounts: HashMap<String, Vec<&Pubkey>> =
                HashMap::new();
            for pubkey in missing.iter() {
                let (tx_idx, _) = tx_map.get(pubkey).unwrap();
                let sig = sig_map
                    .get(tx_idx)
                    .map(|s| s.as_str())
                    .unwrap_or("unknown")
                    .to_string();
                sig_to_accounts
                    .entry(sig)
                    .or_default()
                    .push(pubkey);
            }

            let mut log_message =
                format!("Missing {} account updates:\n", missing.len());
            for (sig, accounts) in sig_to_accounts.iter() {
                log_message.push_str(&format!(
                    "Missed Updates for {} ({} accounts):\n",
                    sig,
                    accounts.len()
                ));
                for pubkey in accounts {
                    log_message.push_str(&format!("  {pubkey}\n"));
                }
            }
            debug!("{}", log_message.trim_end());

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
            let current_count = updated_count.load(Ordering::Relaxed);
            trace!(
                "Updated account {pubkey} (batch {batch}) ({current_count}/{total_subscribed})"
            );
        }
    }
}

const MIN_RENT_EXEMPT_BALANCE: u64 = 890_880;

fn chunk_accounts(accounts: &[Pubkey]) -> Vec<Vec<Pubkey>> {
    accounts
        .chunks(MAX_ACCOUNTS_PER_STREAM)
        .map(|chunk| chunk.to_vec())
        .collect()
}

fn create_update_task<E>(
    stream: impl futures::Stream<Item = Result<SubscribeUpdate, E>> + Send + 'static,
    subscribed_accounts: Arc<Mutex<HashSet<Pubkey>>>,
    updated_accounts: Arc<Mutex<HashSet<Pubkey>>>,
    updated_count: Arc<AtomicUsize>,
    batch_map: HashMap<Pubkey, usize>,
) -> tokio::task::JoinHandle<()>
where
    E: std::error::Error + Send + 'static,
{
    tokio::spawn(async move {
        let mut stream = Box::pin(stream);
        while let Some(result) = stream.next().await {
            match result {
                Ok(update) => {
                    if let Some(pubkey) = extract_pubkey(&update) {
                        handle_account_update(
                            pubkey,
                            &subscribed_accounts,
                            &updated_accounts,
                            &updated_count,
                            &batch_map,
                        );
                    }
                }
                Err(e) => {
                    error!("Stream error: {e}");
                }
            }
        }
    })
}

fn create_request_for_accounts(accounts: &[Pubkey]) -> SubscribeRequest {
    let mut request = SubscribeRequest::default();
    for pubkey in accounts {
        request.accounts.insert(
            format!("account_{pubkey}"),
            SubscribeRequestFilterAccounts {
                account: vec![pubkey.to_string()],
                ..Default::default()
            },
        );
    }
    request
}
