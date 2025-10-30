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
const MAX_ACCOUNTS_PER_STREAM: usize = 2_000;
const SLEEP_AFTER_SUBS_DURATION: Duration = Duration::from_millis(800);
const SUBSCRIBE_THROTTLE_MS: u64 = 1;
const MIN_RENT_EXEMPT_BALANCE: u64 = 890_880;
const PARALLEL_CHUNK_SIZE: usize = 50;

type TxResult =
    Result<(usize, solana_sdk::signature::Signature), TransactionError>;
type TransactionError = (usize, Box<dyn std::error::Error + Send>, Vec<Pubkey>);

struct StreamManager {
    handles: Vec<helius_laserstream::StreamHandle>,
    chunks: Vec<Vec<Pubkey>>,
    update_tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl StreamManager {
    fn new() -> Self {
        Self {
            handles: Vec::new(),
            chunks: Vec::new(),
            update_tasks: Vec::new(),
        }
    }

    async fn subscribe_to_accounts(
        &mut self,
        api_key: &str,
        accounts: &[Pubkey],
        subscribed_accounts: Arc<Mutex<HashSet<Pubkey>>>,
        updated_accounts: Arc<Mutex<HashSet<Pubkey>>>,
        updated_count: Arc<AtomicUsize>,
        batch_map: HashMap<Pubkey, usize>,
    ) {
        let chunks = chunk_accounts(accounts);
        info!(
            "Creating {} streams to watch {} accounts",
            chunks.len(),
            accounts.len()
        );

        for (idx, chunk) in chunks.into_iter().enumerate() {
            if idx > 0 {
                debug!("Waiting {SUBSCRIBE_THROTTLE_MS}ms before subscribing to next batch...");
                tokio::time::sleep(Duration::from_millis(
                    SUBSCRIBE_THROTTLE_MS,
                ))
                .await;
            }

            let config = LaserstreamConfig::new(
                "https://laserstream-devnet-ewr.helius-rpc.com".to_string(),
                api_key.to_string(),
            );

            let request = create_subscribe_request(&chunk);
            let (stream, handle) = subscribe(config, request);

            subscribed_accounts.lock().unwrap().extend(chunk.iter());

            let task = create_update_task(
                stream,
                Arc::clone(&subscribed_accounts),
                Arc::clone(&updated_accounts),
                Arc::clone(&updated_count),
                batch_map.clone(),
            );

            self.handles.push(handle);
            self.chunks.push(chunk);
            self.update_tasks.push(task);
        }
    }

    async fn add_accounts_to_existing_streams(
        &mut self,
        new_accounts: &[Pubkey],
        subscribed_accounts: Arc<Mutex<HashSet<Pubkey>>>,
    ) -> Result<Vec<Pubkey>, Box<dyn std::error::Error>> {
        let new_chunks = chunk_accounts(new_accounts);
        let mut remaining_accounts = Vec::new();

        for (chunk_idx, chunk) in new_chunks.into_iter().enumerate() {
            let stream_idx = self.chunks.len() + chunk_idx;

            subscribed_accounts.lock().unwrap().extend(chunk.iter());

            if stream_idx < self.handles.len() {
                self.update_existing_stream(stream_idx, &chunk).await?;
            } else {
                remaining_accounts.extend(chunk);
            }
        }

        Ok(remaining_accounts)
    }

    async fn update_existing_stream(
        &mut self,
        stream_idx: usize,
        new_chunk: &[Pubkey],
    ) -> Result<(), Box<dyn std::error::Error>> {
        debug!(
            "Adding {} accounts to existing stream {}",
            new_chunk.len(),
            stream_idx + 1
        );

        let all_on_stream: Vec<Pubkey> = self.chunks[stream_idx]
            .iter()
            .chain(new_chunk.iter())
            .cloned()
            .collect();

        let request = create_request_for_accounts(&all_on_stream);
        self.handles[stream_idx].write(request).await?;
        self.chunks[stream_idx].extend(new_chunk.iter().cloned());

        Ok(())
    }

    fn abort_all_tasks(self) {
        for task in self.update_tasks {
            task.abort();
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::init();

    let api_key = std::env::var("HELIUS_API_KEY")
        .expect("HELIUS_API_KEY env var not set");
    let rpc_url = format!("https://devnet.helius-rpc.com/?api-key={api_key}");

    let all_pubkeys = load_and_shuffle_accounts()?;
    let (first_batch, second_batch) = split_into_batches(&all_pubkeys);
    let (batch_map, tx_map) = create_account_maps(&all_pubkeys);

    let shared_state = SharedState::new();
    let mut stream_manager = StreamManager::new();

    run_phase_one(
        &mut stream_manager,
        &api_key,
        &rpc_url,
        &first_batch,
        &batch_map,
        &tx_map,
        &shared_state,
    )
    .await?;

    run_phase_two(PhaseConfig {
        stream_manager: &mut stream_manager,
        api_key: &api_key,
        rpc_url: &rpc_url,
        first_batch: &first_batch,
        second_batch: &second_batch,
        batch_map: &batch_map,
        tx_map: &tx_map,
        state: &shared_state,
    })
    .await?;

    info!("\n🎉 Test passed!");
    stream_manager.abort_all_tasks();
    Ok(())
}

struct SharedState {
    tx_sig_map: Arc<Mutex<HashMap<usize, String>>>,
    updated_accounts: Arc<Mutex<HashSet<Pubkey>>>,
    updated_count: Arc<AtomicUsize>,
    subscribed_accounts: Arc<Mutex<HashSet<Pubkey>>>,
}

impl SharedState {
    fn new() -> Self {
        Self {
            tx_sig_map: Arc::new(Mutex::new(HashMap::new())),
            updated_accounts: Arc::new(Mutex::new(HashSet::new())),
            updated_count: Arc::new(AtomicUsize::new(0)),
            subscribed_accounts: Arc::new(Mutex::new(HashSet::new())),
        }
    }

    fn reset_updates(&self) {
        self.updated_accounts.lock().unwrap().clear();
        self.updated_count.store(0, Ordering::Relaxed);
    }
}

async fn run_phase_one(
    stream_manager: &mut StreamManager,
    api_key: &str,
    rpc_url: &str,
    first_batch: &[Pubkey],
    batch_map: &HashMap<Pubkey, usize>,
    tx_map: &HashMap<Pubkey, (usize, usize)>,
    state: &SharedState,
) -> Result<(), Box<dyn std::error::Error>> {
    info!("\n=== Phase 1: Subscribe to first {BATCH_SIZE} accounts ===");

    stream_manager
        .subscribe_to_accounts(
            api_key,
            first_batch,
            Arc::clone(&state.subscribed_accounts),
            Arc::clone(&state.updated_accounts),
            Arc::clone(&state.updated_count),
            batch_map.clone(),
        )
        .await;

    info!("Subscribed to {} accounts", first_batch.len());

    tokio::time::sleep(SLEEP_AFTER_SUBS_DURATION).await;

    send_and_wait_for_updates(rpc_url, first_batch, batch_map, tx_map, state)
        .await?;

    info!("\n✅ Phase 1 complete! All {BATCH_SIZE} accounts updated");
    Ok(())
}

struct PhaseConfig<'a> {
    stream_manager: &'a mut StreamManager,
    api_key: &'a str,
    rpc_url: &'a str,
    first_batch: &'a [Pubkey],
    second_batch: &'a [Pubkey],
    batch_map: &'a HashMap<Pubkey, usize>,
    tx_map: &'a HashMap<Pubkey, (usize, usize)>,
    state: &'a SharedState,
}

async fn run_phase_two(
    config: PhaseConfig<'_>,
) -> Result<(), Box<dyn std::error::Error>> {
    info!("\n=== Phase 2: Adding {BATCH_SIZE} more subscriptions ===");

    let remaining = config
        .stream_manager
        .add_accounts_to_existing_streams(
            config.second_batch,
            Arc::clone(&config.state.subscribed_accounts),
        )
        .await?;

    if !remaining.is_empty() {
        config
            .stream_manager
            .subscribe_to_accounts(
                config.api_key,
                &remaining,
                Arc::clone(&config.state.subscribed_accounts),
                Arc::clone(&config.state.updated_accounts),
                Arc::clone(&config.state.updated_count),
                config.batch_map.clone(),
            )
            .await;
    }

    config.state.reset_updates();

    let all_subscribed: Vec<Pubkey> = config
        .first_batch
        .iter()
        .chain(config.second_batch.iter())
        .copied()
        .collect();

    tokio::time::sleep(SLEEP_AFTER_SUBS_DURATION).await;

    send_and_wait_for_updates(
        config.rpc_url,
        &all_subscribed,
        config.batch_map,
        config.tx_map,
        config.state,
    )
    .await?;

    info!("\n✅ Phase 2 complete! All {TOTAL_ACCOUNTS} accounts updated");
    Ok(())
}

async fn send_and_wait_for_updates(
    rpc_url: &str,
    pubkeys: &[Pubkey],
    batch_map: &HashMap<Pubkey, usize>,
    tx_map: &HashMap<Pubkey, (usize, usize)>,
    state: &SharedState,
) -> Result<(), Box<dyn std::error::Error>> {
    info!(
        "\n=== Sending transactions to {} accounts ===",
        pubkeys.len()
    );
    info!("Sending {} transactions", pubkeys.len() / TRANSFERS_PER_TX);

    send_transactions_to_accounts(
        rpc_url,
        pubkeys,
        Arc::clone(&state.tx_sig_map),
        Arc::clone(&state.updated_count),
    )
    .await?;

    info!(
        "\n=== Waiting for updates (timeout: {}s) ===",
        TIMEOUT_DURATION.as_secs()
    );

    wait_for_updates(
        &state.updated_accounts,
        pubkeys,
        batch_map,
        tx_map,
        &state.tx_sig_map,
    )?;

    Ok(())
}

fn load_and_shuffle_accounts() -> Result<Vec<Pubkey>, Box<dyn std::error::Error>>
{
    info!("Reading pubkeys from {ACCOUNTS_FILE}");
    let mut pubkeys = read_pubkeys_from_file(ACCOUNTS_FILE, TOTAL_ACCOUNTS)?;
    info!("Read {} pubkeys", pubkeys.len());

    info!("Shuffling accounts...");
    pubkeys.shuffle(&mut rand::thread_rng());
    info!("Accounts shuffled");

    Ok(pubkeys)
}

fn split_into_batches(pubkeys: &[Pubkey]) -> (Vec<Pubkey>, Vec<Pubkey>) {
    let first_batch = pubkeys.iter().take(BATCH_SIZE).copied().collect();
    let second_batch = pubkeys.iter().skip(BATCH_SIZE).copied().collect();
    (first_batch, second_batch)
}

fn create_account_maps(
    pubkeys: &[Pubkey],
) -> (HashMap<Pubkey, usize>, HashMap<Pubkey, (usize, usize)>) {
    let mut batch_map = HashMap::new();
    let mut tx_map = HashMap::new();

    for (i, pubkey) in pubkeys.iter().enumerate() {
        let batch = if i < BATCH_SIZE { 1 } else { 2 };
        let tx_idx = i / TRANSFERS_PER_TX;
        batch_map.insert(*pubkey, batch);
        tx_map.insert(*pubkey, (tx_idx, batch));
    }

    (batch_map, tx_map)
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

    let transactions = build_unsigned_transactions(&chunks, &payer_keypair);

    send_transactions_in_parallel(
        transactions,
        chunks,
        rpc_client,
        payer_keypair,
        tx_sig_map,
        updated_count,
    )
    .await?;

    info!("All transactions sent");
    Ok(())
}

fn build_unsigned_transactions(
    chunks: &[&[Pubkey]],
    payer_keypair: &Arc<Keypair>,
) -> Vec<Transaction> {
    chunks
        .iter()
        .map(|chunk| {
            let instructions =
                create_transfer_instructions(chunk, payer_keypair);
            Transaction::new_with_payer(
                &instructions,
                Some(&payer_keypair.pubkey()),
            )
        })
        .collect()
}

fn create_transfer_instructions(
    pubkeys: &[Pubkey],
    payer_keypair: &Arc<Keypair>,
) -> Vec<Instruction> {
    pubkeys
        .iter()
        .map(|pubkey| create_transfer_instruction(pubkey, payer_keypair, 1))
        .collect()
}

fn create_transfer_instruction(
    pubkey: &Pubkey,
    payer_keypair: &Arc<Keypair>,
    lamports: u64,
) -> Instruction {
    let dest_pubkey =
        solana_sdk::pubkey::Pubkey::new_from_array(pubkey.to_bytes());
    Instruction {
        program_id: system_program::ID,
        accounts: vec![
            AccountMeta::new(payer_keypair.pubkey(), true),
            AccountMeta::new(dest_pubkey, false),
        ],
        data: bincode::serialize(&(2_u32, lamports)).unwrap(),
    }
}

async fn send_transactions_in_parallel(
    mut transactions: Vec<Transaction>,
    chunks: Vec<&[Pubkey]>,
    rpc_client: Arc<RpcClient>,
    payer_keypair: Arc<Keypair>,
    tx_sig_map: Arc<Mutex<HashMap<usize, String>>>,
    updated_count: Arc<AtomicUsize>,
) -> Result<(), Box<dyn std::error::Error>> {
    let total_txs = transactions.len();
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

        sign_transactions(tx_chunk, &rpc_client, &payer_keypair)?;

        let futures = create_transaction_futures(
            tx_chunk,
            &chunks,
            start_tx,
            &rpc_client,
            &payer_keypair,
            &tx_sig_map,
        );

        let results = futures::future::join_all(futures).await;
        process_transaction_results(results, total_txs);

        log_progress(
            chunk_idx,
            start_tx,
            tx_chunk.len(),
            total_txs,
            &chunks,
            &updated_count,
        );

        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    Ok(())
}

fn sign_transactions(
    transactions: &mut [Transaction],
    rpc_client: &Arc<RpcClient>,
    payer_keypair: &Arc<Keypair>,
) -> Result<(), Box<dyn std::error::Error>> {
    let recent_blockhash = rpc_client.get_latest_blockhash()?;
    for tx in transactions.iter_mut() {
        tx.sign(&[payer_keypair.as_ref()], recent_blockhash);
    }
    Ok(())
}

fn create_transaction_futures(
    tx_chunk: &[Transaction],
    chunks: &[&[Pubkey]],
    start_tx: usize,
    rpc_client: &Arc<RpcClient>,
    payer_keypair: &Arc<Keypair>,
    tx_sig_map: &Arc<Mutex<HashMap<usize, String>>>,
) -> Vec<tokio::task::JoinHandle<TxResult>> {
    tx_chunk
        .iter()
        .enumerate()
        .map(|(i, tx)| {
            let tx_idx = start_tx + i;
            let chunk_pubkeys = chunks[tx_idx].to_vec();
            let rpc_client = Arc::clone(rpc_client);
            let payer_keypair = Arc::clone(payer_keypair);
            let tx = tx.clone();
            let tx_sig_map = Arc::clone(tx_sig_map);

            tokio::spawn(async move {
                let tx_sig = tx.signatures[0].to_string();
                tx_sig_map.lock().unwrap().insert(tx_idx, tx_sig);

                send_single_transaction(
                    tx,
                    tx_idx,
                    chunk_pubkeys,
                    rpc_client,
                    payer_keypair,
                )
                .await
            })
        })
        .collect()
}

async fn send_single_transaction(
    tx: Transaction,
    tx_idx: usize,
    chunk_pubkeys: Vec<Pubkey>,
    rpc_client: Arc<RpcClient>,
    payer_keypair: Arc<Keypair>,
) -> TxResult {
    let rpc_client_clone = Arc::clone(&rpc_client);
    let result = tokio::task::spawn_blocking(move || {
        rpc_client_clone.send_and_confirm_transaction(&tx)
    })
    .await;

    match result {
        Ok(Ok(sig)) => Ok((tx_idx, sig)),
        Ok(Err(e)) => {
            handle_transaction_error(
                e,
                tx_idx,
                chunk_pubkeys,
                rpc_client,
                payer_keypair,
            )
            .await
        }
        Err(join_err) => Err((
            tx_idx,
            Box::new(join_err) as Box<dyn std::error::Error + Send>,
            chunk_pubkeys,
        )),
    }
}

async fn handle_transaction_error(
    error: solana_rpc_client_api::client_error::Error,
    tx_idx: usize,
    chunk_pubkeys: Vec<Pubkey>,
    rpc_client: Arc<RpcClient>,
    payer_keypair: Arc<Keypair>,
) -> TxResult {
    if is_insufficient_rent_error(&error) {
        warn!(
            "Detected insufficient rent error for transaction {tx_idx}. Resending with adjusted transfers..."
        );
        retry_with_adjusted_amounts(
            tx_idx,
            chunk_pubkeys,
            rpc_client,
            payer_keypair,
        )
        .await
    } else {
        Err((
            tx_idx,
            Box::new(error) as Box<dyn std::error::Error + Send>,
            chunk_pubkeys,
        ))
    }
}

fn is_insufficient_rent_error(
    error: &solana_rpc_client_api::client_error::Error,
) -> bool {
    let err_msg = error.to_string();
    err_msg.contains("Transaction simulation failed")
        && err_msg.contains("account")
        && err_msg.contains("with insufficient funds for rent")
}

async fn retry_with_adjusted_amounts(
    tx_idx: usize,
    chunk_pubkeys: Vec<Pubkey>,
    rpc_client: Arc<RpcClient>,
    payer_keypair: Arc<Keypair>,
) -> TxResult {
    let instructions = build_adjusted_instructions(
        &chunk_pubkeys,
        &rpc_client,
        &payer_keypair,
    );
    let mut new_transaction = Transaction::new_with_payer(
        &instructions,
        Some(&payer_keypair.pubkey()),
    );

    let recent_blockhash = rpc_client.get_latest_blockhash().map_err(|e| {
        (
            tx_idx,
            Box::new(e) as Box<dyn std::error::Error + Send>,
            chunk_pubkeys.clone(),
        )
    })?;

    new_transaction.sign(&[payer_keypair.as_ref()], recent_blockhash);

    let result = tokio::task::spawn_blocking(move || {
        rpc_client.send_and_confirm_transaction(&new_transaction)
    })
    .await;

    match result {
        Ok(Ok(sig)) => {
            info!("Resent transaction {tx_idx} with signature {sig}");
            Ok((tx_idx, sig))
        }
        Ok(Err(e)) => Err((
            tx_idx,
            Box::new(e) as Box<dyn std::error::Error + Send>,
            chunk_pubkeys,
        )),
        Err(join_err) => Err((
            tx_idx,
            Box::new(join_err) as Box<dyn std::error::Error + Send>,
            chunk_pubkeys,
        )),
    }
}

fn build_adjusted_instructions(
    chunk_pubkeys: &[Pubkey],
    rpc_client: &Arc<RpcClient>,
    payer_keypair: &Arc<Keypair>,
) -> Vec<Instruction> {
    chunk_pubkeys
        .iter()
        .map(|pubkey| {
            let sdk_pubkey =
                solana_sdk::pubkey::Pubkey::new_from_array(pubkey.to_bytes());
            let lamports = calculate_required_lamports(&sdk_pubkey, rpc_client);
            create_transfer_instruction(pubkey, payer_keypair, lamports)
        })
        .collect()
}

fn calculate_required_lamports(
    pubkey: &solana_sdk::pubkey::Pubkey,
    rpc_client: &Arc<RpcClient>,
) -> u64 {
    match rpc_client.get_balance(pubkey) {
        Ok(balance) if balance < MIN_RENT_EXEMPT_BALANCE => {
            MIN_RENT_EXEMPT_BALANCE - balance
        }
        Ok(_) => 1,
        Err(e) => {
            error!("Failed to get balance for {pubkey}: {e}");
            MIN_RENT_EXEMPT_BALANCE
        }
    }
}

fn process_transaction_results(
    results: Vec<Result<TxResult, tokio::task::JoinError>>,
    total_txs: usize,
) {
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
}

fn log_progress(
    chunk_idx: usize,
    _start_tx: usize,
    _chunk_len: usize,
    total_txs: usize,
    chunks: &[&[Pubkey]],
    updated_count: &Arc<AtomicUsize>,
) {
    let total_triggered =
        ((chunk_idx + 1) * PARALLEL_CHUNK_SIZE).min(total_txs);
    let total_accounts_triggered = (total_triggered * TRANSFERS_PER_TX)
        .min(chunks.iter().map(|c| c.len()).sum());
    let current_updates = updated_count.load(Ordering::Relaxed);

    info!(
        "Received {} / {} triggered / {} total updates",
        current_updates,
        total_accounts_triggered,
        chunks.iter().map(|c| c.len()).sum::<usize>()
    );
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
            info!(
                "Received all {} updates in {:?}",
                expected_count,
                start.elapsed()
            );
            return Ok(());
        }

        if start.elapsed() >= TIMEOUT_DURATION {
            return handle_timeout(
                updated_accounts,
                expected_pubkeys,
                expected_count,
                batch_map,
                tx_map,
                tx_sig_map,
            );
        }

        std::thread::sleep(Duration::from_millis(100));
    }
}

fn handle_timeout(
    updated_accounts: &Arc<Mutex<HashSet<Pubkey>>>,
    expected_pubkeys: &[Pubkey],
    expected_count: usize,
    batch_map: &HashMap<Pubkey, usize>,
    tx_map: &HashMap<Pubkey, (usize, usize)>,
    tx_sig_map: &Arc<Mutex<HashMap<usize, String>>>,
) -> Result<(), Box<dyn std::error::Error>> {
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

    log_updated_accounts(&updated, batch_map);
    log_missing_accounts(&missing, tx_map, tx_sig_map);

    Err(format!(
        "Timeout waiting for account updates. Expected {}, got {}",
        expected_count,
        updated.len()
    )
    .into())
}

fn log_updated_accounts(
    updated: &HashSet<Pubkey>,
    batch_map: &HashMap<Pubkey, usize>,
) {
    trace!("Updated accounts ({})", updated.len());
    for pubkey in updated.iter() {
        let batch = batch_map.get(pubkey).unwrap();
        trace!("  {pubkey} (batch {batch})");
    }
}

fn log_missing_accounts(
    missing: &[&Pubkey],
    tx_map: &HashMap<Pubkey, (usize, usize)>,
    tx_sig_map: &Arc<Mutex<HashMap<usize, String>>>,
) {
    let sig_to_accounts =
        group_missing_by_signature(missing, tx_map, tx_sig_map);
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
}

fn group_missing_by_signature<'a>(
    missing: &'a [&'a Pubkey],
    tx_map: &HashMap<Pubkey, (usize, usize)>,
    tx_sig_map: &Arc<Mutex<HashMap<usize, String>>>,
) -> HashMap<String, Vec<&'a Pubkey>> {
    let sig_map = tx_sig_map.lock().unwrap();
    let mut sig_to_accounts: HashMap<String, Vec<&Pubkey>> = HashMap::new();

    for pubkey in missing.iter() {
        let (tx_idx, _) = tx_map.get(pubkey).unwrap();
        let sig = sig_map
            .get(tx_idx)
            .map(|s| s.as_str())
            .unwrap_or("unknown")
            .to_string();
        sig_to_accounts.entry(sig).or_default().push(pubkey);
    }

    sig_to_accounts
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
    use helius_laserstream::grpc::subscribe_update::UpdateOneof;

    let update_oneof = update.update_oneof.as_ref()?;
    let UpdateOneof::Account(account_update) = update_oneof else {
        return None;
    };

    let acc_info = account_update.account.as_ref()?;
    let pubkey_bytes: [u8; 32] = acc_info.pubkey.as_slice().try_into().ok()?;
    Some(Pubkey::new_from_array(pubkey_bytes))
}

fn handle_account_update(
    pubkey: Pubkey,
    subscribed_accounts: &Arc<Mutex<HashSet<Pubkey>>>,
    updated_accounts: &Arc<Mutex<HashSet<Pubkey>>>,
    updated_count: &Arc<AtomicUsize>,
    batch_map: &HashMap<Pubkey, usize>,
) {
    let is_subscribed = subscribed_accounts.lock().unwrap().contains(&pubkey);
    if !is_subscribed {
        return;
    }

    let mut updates = updated_accounts.lock().unwrap();
    if updates.insert(pubkey) {
        updated_count.fetch_add(1, Ordering::Relaxed);
        let batch = batch_map.get(&pubkey).copied().unwrap_or(0);
        let total_subscribed = subscribed_accounts.lock().unwrap().len();
        let current_count = updated_count.load(Ordering::Relaxed);
        trace!(
            "Updated account {pubkey} (batch {batch}) ({current_count}/{total_subscribed})"
        );
    }
}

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

fn create_subscribe_request(accounts: &[Pubkey]) -> SubscribeRequest {
    let mut request = SubscribeRequest::default();
    request.accounts.insert(
        "accounts".to_string(),
        SubscribeRequestFilterAccounts {
            account: accounts.iter().map(|p| p.to_string()).collect(),
            ..Default::default()
        },
    );
    request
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
