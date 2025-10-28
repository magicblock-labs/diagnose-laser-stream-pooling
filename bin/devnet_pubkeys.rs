use std::{collections::HashSet, fs, io::Write, sync::Arc};

use base64::{Engine, engine::general_purpose::STANDARD as BASE64};
use futures::future;
use rand::Rng;
use solana_rpc_client::rpc_client::RpcClient;
use solana_rpc_client_api::config::RpcBlockConfig;
use solana_sdk::{
    commitment_config::CommitmentConfig, pubkey::Pubkey,
    transaction::Transaction,
};
use solana_sdk_ids::system_program;
use solana_transaction_status::{
    EncodedTransaction, TransactionDetails, UiTransactionEncoding,
};

const HELIUS_DEVNET_URL: &str = "https://devnet.helius-rpc.com";
const TARGET_ACCOUNTS: usize = 10_000;
const CANDIDATE_ACCOUNTS: usize = 5_000_000;

fn process_transaction(
    tx_data: &str,
    candidate_accounts: &mut HashSet<Pubkey>,
    system_program_id: &Pubkey,
    existing_accounts: &HashSet<Pubkey>,
) {
    let tx_bytes = match BASE64.decode(tx_data.as_bytes()) {
        Ok(bytes) => bytes,
        Err(_) => return,
    };
    let transaction: Transaction = match bincode::deserialize(&tx_bytes) {
        Ok(tx) => tx,
        Err(_) => return,
    };

    for account_key in &transaction.message.account_keys {
        if *account_key != *system_program_id
            && !existing_accounts.contains(account_key)
        {
            candidate_accounts.insert(*account_key);
            if candidate_accounts.len() >= CANDIDATE_ACCOUNTS {
                break;
            }
        }
    }
}

fn process_block(
    block: solana_transaction_status::UiConfirmedBlock,
    candidate_accounts: &mut HashSet<Pubkey>,
    system_program_id: &Pubkey,
    existing_accounts: &HashSet<Pubkey>,
) {
    if let Some(transactions) = block.transactions {
        for tx in transactions {
            if let EncodedTransaction::Binary(tx_data, _) = tx.transaction {
                process_transaction(
                    &tx_data,
                    candidate_accounts,
                    system_program_id,
                    existing_accounts,
                );
                if candidate_accounts.len() >= CANDIDATE_ACCOUNTS {
                    break;
                }
            }
        }
    }
}

fn load_fetched_slots() -> HashSet<u64> {
    let mut slots = HashSet::new();
    if let Ok(content) = fs::read_to_string("./data/fetched_slots.txt") {
        for line in content.lines() {
            if let Ok(slot) = line.trim().parse::<u64>() {
                slots.insert(slot);
            }
        }
    }
    slots
}

fn save_fetched_slots(slots: &mut HashSet<u64>) {
    // Load existing slots to avoid overwriting concurrent additions
    let existing = load_fetched_slots();
    slots.extend(existing);
    let mut content = String::new();
    for slot in slots.iter() {
        content.push_str(&format!("{slot}\n"));
    }
    let _ = fs::write("./data/fetched_slots.txt", content);
}

async fn fetch_random_accounts(
    client: Arc<RpcClient>,
    count: usize,
    existing_accounts: &HashSet<Pubkey>,
    fetched_slots: &mut HashSet<u64>,
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let mut candidate_accounts = HashSet::new();
    let system_program_id = system_program::id();

    let current_slot = client.get_slot()?;
    println!("Current slot: {current_slot}, scanning recent blocks...");

    let config = RpcBlockConfig {
        encoding: Some(UiTransactionEncoding::Base64),
        transaction_details: Some(TransactionDetails::Full),
        rewards: Some(false),
        commitment: Some(CommitmentConfig::confirmed()),
        max_supported_transaction_version: Some(0),
    };

    let mut rng = rand::thread_rng();
    let mut slots_to_fetch = HashSet::new();
    let min_slot = current_slot.saturating_sub(50_000_000);
    while slots_to_fetch.len() < 8_000 {
        let random_slot = rng.gen_range(min_slot..=current_slot);
        if !fetched_slots.contains(&random_slot) {
            slots_to_fetch.insert(random_slot);
        }
    }
    let slots_to_fetch: Vec<u64> = slots_to_fetch.into_iter().collect();

    println!(
        "Fetching {} random blocks in parallel from slots {} to {}...",
        slots_to_fetch.len(),
        min_slot,
        current_slot
    );

    let mut futures = Vec::new();
    for &slot in &slots_to_fetch {
        let client_clone = Arc::clone(&client);
        let config_clone = config;
        let future = tokio::task::spawn_blocking(move || {
            client_clone.get_block_with_config(slot, config_clone)
        });
        futures.push(future);
    }

    let results = future::join_all(futures).await;

    for block in results
        .into_iter()
        .filter_map(|r| r.ok())
        .filter_map(|r| r.ok())
    {
        process_block(
            block,
            &mut candidate_accounts,
            &system_program_id,
            existing_accounts,
        );
        if candidate_accounts.len() >= CANDIDATE_ACCOUNTS {
            break;
        }
    }

    // Mark these slots as fetched
    for &slot in &slots_to_fetch {
        fetched_slots.insert(slot);
    }

    // Now filter to only accounts owned by system program and not already existing
    let candidate_vec: Vec<Pubkey> = candidate_accounts.into_iter().collect();
    let mut system_accounts = Vec::new();

    for chunk in candidate_vec.chunks(100) {
        let accounts = client.get_multiple_accounts(chunk)?;
        for (i, account) in accounts.iter().enumerate() {
            if let Some(acc) = account {
                if acc.owner == system_program_id
                    && !existing_accounts.contains(&chunk[i])
                {
                    system_accounts.push(chunk[i].to_string());
                    if system_accounts.len() >= count {
                        break;
                    }
                }
            }
        }
        if system_accounts.len() >= count {
            break;
        }
    }

    Ok(system_accounts)
}

fn load_existing_accounts() -> HashSet<Pubkey> {
    let mut existing = HashSet::new();
    if let Ok(content) = fs::read_to_string("./data/accounts.txt") {
        for line in content.lines() {
            let line = line.trim();
            if !line.is_empty() {
                if let Ok(pubkey) = line.parse::<Pubkey>() {
                    existing.insert(pubkey);
                }
            }
        }
    }
    existing
}

fn find_next_filename(base_dir: &str) -> String {
    let mut counter = 1;
    loop {
        let filename = format!("{base_dir}/{counter:02}_accounts.txt");
        if !std::path::Path::new(&filename).exists() {
            return filename;
        }
        counter += 1;
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let api_key = std::env::var("HELIUS_API_KEY")
        .expect("HELIUS_API_KEY environment variable must be set");

    let rpc_url = format!("{HELIUS_DEVNET_URL}/?api-key={api_key}");
    let client = Arc::new(RpcClient::new(rpc_url));

    let existing_accounts = load_existing_accounts();
    println!("Loaded {} existing accounts", existing_accounts.len());

    let mut fetched_slots = load_fetched_slots();
    println!("Loaded {} previously fetched slots", fetched_slots.len());

    println!(
        "Fetching {TARGET_ACCOUNTS} random system program accounts from devnet..."
    );

    let accounts = fetch_random_accounts(
        client,
        TARGET_ACCOUNTS,
        &existing_accounts,
        &mut fetched_slots,
    )
    .await?;

    save_fetched_slots(&mut fetched_slots);

    fs::create_dir_all("./data")?;
    let output_file = find_next_filename("./data");

    let mut file = fs::File::create(&output_file)?;
    for account in &accounts {
        writeln!(file, "{account}")?;
    }

    println!(
        "Successfully wrote {} accounts to {}",
        accounts.len(),
        output_file
    );

    Ok(())
}
