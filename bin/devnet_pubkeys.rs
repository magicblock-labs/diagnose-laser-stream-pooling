use std::{collections::HashSet, fs, io::Write};

use base64::{Engine, engine::general_purpose::STANDARD as BASE64};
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

fn fetch_random_accounts(
    client: &RpcClient,
    count: usize,
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let mut candidate_accounts = HashSet::new();
    let system_program_id = system_program::id();

    let current_slot = client.get_slot()?;
    println!("Current slot: {}, scanning recent blocks...", current_slot);

    let config = RpcBlockConfig {
        encoding: Some(UiTransactionEncoding::Base64),
        transaction_details: Some(TransactionDetails::Full),
        rewards: Some(false),
        commitment: Some(CommitmentConfig::confirmed()),
        max_supported_transaction_version: Some(0),
    };

    let mut slot = current_slot;
    while candidate_accounts.len() < count
        && slot > current_slot.saturating_sub(10000)
    {
        if slot % 100 == 0 {
            println!(
                "Progress: {} candidate accounts found, scanning slot {}",
                candidate_accounts.len(),
                slot
            );
        }

        let block_result = client.get_block_with_config(slot, config.clone());
        if let Ok(block) = block_result {
            if let Some(transactions) = block.transactions {
                for tx in transactions {
                    if let EncodedTransaction::Binary(tx_data, _encoding) =
                        tx.transaction
                    {
                        if let Ok(tx_bytes) = BASE64.decode(tx_data.as_bytes())
                        {
                            if let Ok(transaction) =
                                bincode::deserialize::<Transaction>(&tx_bytes)
                            {
                                for account_key in
                                    &transaction.message.account_keys
                                {
                                    if *account_key != system_program_id {
                                        candidate_accounts.insert(*account_key);
                                        if candidate_accounts.len() >= count {
                                            break;
                                        }
                                    }
                                }
                                if candidate_accounts.len() >= count {
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        }

        slot = slot.saturating_sub(1);
    }

    // Now filter to only accounts owned by system program
    let candidate_vec: Vec<Pubkey> = candidate_accounts.into_iter().collect();
    let mut system_accounts = Vec::new();

    for chunk in candidate_vec.chunks(100) {
        let accounts = client.get_multiple_accounts(chunk)?;
        for (i, account) in accounts.iter().enumerate() {
            if let Some(acc) = account {
                if acc.owner == system_program_id {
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

fn find_next_filename(base_dir: &str) -> String {
    let mut counter = 1;
    loop {
        let filename = format!("{}/{:02}_accounts.txt", base_dir, counter);
        if !std::path::Path::new(&filename).exists() {
            return filename;
        }
        counter += 1;
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let api_key = std::env::var("HELIUS_API_KEY")
        .expect("HELIUS_API_KEY environment variable must be set");

    let rpc_url = format!("{}/?api-key={}", HELIUS_DEVNET_URL, api_key);
    let client = RpcClient::new(rpc_url);

    println!(
        "Fetching {} random system program accounts from devnet...",
        TARGET_ACCOUNTS
    );

    let accounts = fetch_random_accounts(&client, TARGET_ACCOUNTS)?;

    fs::create_dir_all("./data")?;
    let output_file = find_next_filename("./data");

    let mut file = fs::File::create(&output_file)?;
    for account in &accounts {
        writeln!(file, "{}", account)?;
    }

    println!(
        "Successfully wrote {} accounts to {}",
        accounts.len(),
        output_file
    );

    Ok(())
}
