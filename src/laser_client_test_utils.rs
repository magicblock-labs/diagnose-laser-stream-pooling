use std::{
    collections::{HashMap, HashSet},
    fs,
    str::FromStr,
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

use futures::future::join_all;
use log::*;
use rand::seq::SliceRandom;
use solana_pubkey::Pubkey;
use solana_rpc_client::rpc_client::RpcClient;
use solana_sdk::{
    commitment_config::CommitmentConfig,
    instruction::{AccountMeta, Instruction},
    signature::{Keypair, Signer},
    transaction::Transaction,
};
use solana_sdk_ids::system_program;
use tokio::sync::mpsc;

use crate::laser_client::SubscriptionUpdate;

const ACCOUNTS_FILE: &str = "./data/accounts.txt";
const TOTAL_ACCOUNTS: usize = 10_000;
const BATCH_SIZE: usize = TOTAL_ACCOUNTS / 2;
const TIMEOUT_DURATION: Duration = Duration::from_secs(4);
const TRANSFERS_PER_TX: usize = 10;
const MIN_RENT_EXEMPT_BALANCE: u64 = 890_880;

type TxResult =
    Result<(usize, solana_sdk::signature::Signature), TransactionError>;
type TransactionError = (usize, Box<dyn std::error::Error + Send>, Vec<Pubkey>);

#[derive(Debug)]
pub struct SharedState {
    pub tx_sig_map: std::sync::Arc<std::sync::Mutex<HashMap<usize, String>>>,
    pub updated_accounts: std::sync::Arc<std::sync::Mutex<HashSet<Pubkey>>>,
    pub updated_count: std::sync::Arc<AtomicUsize>,
}

impl Default for SharedState {
    fn default() -> Self {
        Self::new()
    }
}

impl SharedState {
    pub fn new() -> Self {
        Self {
            tx_sig_map: std::sync::Arc::new(std::sync::Mutex::new(
                HashMap::new(),
            )),
            updated_accounts: std::sync::Arc::new(std::sync::Mutex::new(
                HashSet::new(),
            )),
            updated_count: std::sync::Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn reset_updates(&self) {
        self.updated_accounts.lock().unwrap().clear();
        self.updated_count.store(0, Ordering::Relaxed);
    }
}

pub fn load_and_shuffle_accounts(
) -> Result<Vec<Pubkey>, Box<dyn std::error::Error>> {
    info!("Reading pubkeys from {ACCOUNTS_FILE}");
    let mut pubkeys = read_pubkeys_from_file(ACCOUNTS_FILE, TOTAL_ACCOUNTS)?;
    info!("Read {} pubkeys", pubkeys.len());

    info!("Shuffling accounts...");
    pubkeys.shuffle(&mut rand::thread_rng());
    info!("Accounts shuffled");

    Ok(pubkeys)
}

pub fn split_into_batches(pubkeys: &[Pubkey]) -> (Vec<Pubkey>, Vec<Pubkey>) {
    let first_batch = pubkeys.iter().take(BATCH_SIZE).copied().collect();
    let second_batch = pubkeys.iter().skip(BATCH_SIZE).copied().collect();
    (first_batch, second_batch)
}

pub fn create_account_maps(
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

pub async fn send_and_wait_for_updates(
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
        std::sync::Arc::clone(&state.tx_sig_map),
        std::sync::Arc::clone(&state.updated_count),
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

pub async fn send_transactions_to_accounts(
    rpc_url: &str,
    pubkeys: &[Pubkey],
    tx_sig_map: std::sync::Arc<std::sync::Mutex<HashMap<usize, String>>>,
    updated_count: std::sync::Arc<AtomicUsize>,
) -> Result<(), Box<dyn std::error::Error>> {
    let rpc_client = std::sync::Arc::new(RpcClient::new_with_commitment(
        rpc_url.to_string(),
        CommitmentConfig::confirmed(),
    ));

    let payer_keypair = std::sync::Arc::new(load_keypair()?);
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

pub fn wait_for_updates(
    updated_accounts: &std::sync::Arc<std::sync::Mutex<HashSet<Pubkey>>>,
    expected_pubkeys: &[Pubkey],
    batch_map: &HashMap<Pubkey, usize>,
    tx_map: &HashMap<Pubkey, (usize, usize)>,
    tx_sig_map: &std::sync::Arc<std::sync::Mutex<HashMap<usize, String>>>,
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

pub fn start_update_listener(
    mut update_receiver: mpsc::UnboundedReceiver<SubscriptionUpdate>,
    updated_accounts: std::sync::Arc<std::sync::Mutex<HashSet<Pubkey>>>,
    updated_count: std::sync::Arc<AtomicUsize>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(update) = update_receiver.recv().await {
            let mut updates = updated_accounts.lock().unwrap();
            if updates.insert(update.pubkey) {
                updated_count.fetch_add(1, Ordering::Relaxed);
                trace!("Received update for account {}", update.pubkey);
            }
        }
        debug!("Update listener ended");
    })
}

// Helper functions (private)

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

fn build_unsigned_transactions(
    chunks: &[&[Pubkey]],
    payer_keypair: &std::sync::Arc<Keypair>,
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
    payer_keypair: &std::sync::Arc<Keypair>,
) -> Vec<Instruction> {
    pubkeys
        .iter()
        .map(|pubkey| create_transfer_instruction(pubkey, payer_keypair, 1))
        .collect()
}

fn create_transfer_instruction(
    pubkey: &Pubkey,
    payer_keypair: &std::sync::Arc<Keypair>,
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
    rpc_client: std::sync::Arc<RpcClient>,
    payer_keypair: std::sync::Arc<Keypair>,
    tx_sig_map: std::sync::Arc<std::sync::Mutex<HashMap<usize, String>>>,
    _updated_count: std::sync::Arc<AtomicUsize>,
) -> Result<(), Box<dyn std::error::Error>> {
    let total_txs = transactions.len();
    let tx_chunks = transactions.chunks_mut(100); // PARALLEL_CHUNK_SIZE
    let tx_chunks_len = tx_chunks.len();

    debug!("Sending {tx_chunks_len} transaction chunks in parallel");

    for (chunk_idx, tx_chunk) in tx_chunks.enumerate() {
        let start_tx = chunk_idx * 100;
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

        let results: Vec<Result<TxResult, tokio::task::JoinError>> =
            join_all(futures).await;
        process_transaction_results(results, total_txs);
    }
    Ok(())
}

fn sign_transactions(
    transactions: &mut [Transaction],
    rpc_client: &std::sync::Arc<RpcClient>,
    payer_keypair: &std::sync::Arc<Keypair>,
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
    rpc_client: &std::sync::Arc<RpcClient>,
    payer_keypair: &std::sync::Arc<Keypair>,
    tx_sig_map: &std::sync::Arc<std::sync::Mutex<HashMap<usize, String>>>,
) -> Vec<tokio::task::JoinHandle<TxResult>> {
    tx_chunk
        .iter()
        .enumerate()
        .map(|(i, tx)| {
            let tx_idx = start_tx + i;
            let chunk_pubkeys = chunks[tx_idx].to_vec();
            let rpc_client = std::sync::Arc::clone(rpc_client);
            let payer_keypair = std::sync::Arc::clone(payer_keypair);
            let tx = tx.clone();
            let tx_sig_map = std::sync::Arc::clone(tx_sig_map);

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
    rpc_client: std::sync::Arc<RpcClient>,
    payer_keypair: std::sync::Arc<Keypair>,
) -> TxResult {
    let rpc_client_clone = std::sync::Arc::clone(&rpc_client);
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
    rpc_client: std::sync::Arc<RpcClient>,
    payer_keypair: std::sync::Arc<Keypair>,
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
    rpc_client: std::sync::Arc<RpcClient>,
    payer_keypair: std::sync::Arc<Keypair>,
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
    rpc_client: &std::sync::Arc<RpcClient>,
    payer_keypair: &std::sync::Arc<Keypair>,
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
    rpc_client: &std::sync::Arc<RpcClient>,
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
            Ok(Ok((idx, _sig))) => {
                if (idx + 1) % 100 == 0 || idx == total_txs - 1 {
                    debug!(
                        "Sent {}/{} transactions (sig: {_sig})",
                        idx + 1,
                        total_txs
                    );
                }
            }
            Ok(Err((idx, e, _))) => {
                error!("Transaction {idx} failed: {e}");
            }
            Err(join_err) => {
                error!("Spawn error: {join_err}");
            }
        }
    }
}

fn handle_timeout(
    updated_accounts: &std::sync::Arc<std::sync::Mutex<HashSet<Pubkey>>>,
    expected_pubkeys: &[Pubkey],
    expected_count: usize,
    batch_map: &HashMap<Pubkey, usize>,
    tx_map: &HashMap<Pubkey, (usize, usize)>,
    tx_sig_map: &std::sync::Arc<std::sync::Mutex<HashMap<usize, String>>>,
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
    tx_sig_map: &std::sync::Arc<std::sync::Mutex<HashMap<usize, String>>>,
) {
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
