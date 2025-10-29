use std::{collections::HashSet, fmt, sync::Arc};

use futures::StreamExt;
use helius_laserstream::{
    grpc::{SubscribeRequest, SubscribeRequestFilterAccounts, SubscribeUpdate},
    subscribe, LaserstreamConfig, StreamHandle,
};
use log::*;
use solana_pubkey::Pubkey;
use solana_sdk::{account::Account, clock::Slot};
use tokio::sync::{mpsc, Mutex};
use tokio::time;

#[derive(Debug, Clone)]
pub struct SubscriptionUpdate {
    /// The pubkey of the account that was updated
    pub pubkey: Pubkey,
    /// The remote slot at which the update occurred
    pub slot: Slot,
    /// The updated account.
    /// It is `None` if the [UiAccount] of an [RpcResponse] could not be decoded
    pub account: Option<Account>,
}

#[derive(Debug, Clone)]
pub struct LaserClientConfig {
    pub url: String,
    pub api_key: String,
    pub max_accounts_per_stream: usize,
    pub subscription_throttle_ms: u64,
}

impl Default for LaserClientConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            api_key: String::new(),
            max_accounts_per_stream: 2_000,
            subscription_throttle_ms: 0, // No throttling by default
        }
    }
}

type Result<T> = std::result::Result<T, RemoteAccountProviderError>;

#[derive(Debug)]
pub enum RemoteAccountProviderError {
    AccountSubscriptionAlreadyExists(String),
    AccountSubscriptionDoesNotExist(String),
    ChainLaserActorSendError(String, String),
    AccountSubscriptionsFailed(String),
}

impl fmt::Display for RemoteAccountProviderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AccountSubscriptionAlreadyExists(account) => {
                write!(f, "Account subscription for {account} already exists")
            }
            Self::AccountSubscriptionDoesNotExist(account) => {
                write!(f, "Account subscription for {account} does not exist")
            }
            Self::ChainLaserActorSendError(msg, err) => {
                write!(
                    f,
                    "Failed to send message to laser actor: {msg} ({err})"
                )
            }
            Self::AccountSubscriptionsFailed(msg) => {
                write!(f, "Failed to setup an account subscription ({msg})")
            }
        }
    }
}

impl std::error::Error for RemoteAccountProviderError {}

struct StreamInfo {
    handle: StreamHandle,
    accounts: Vec<Pubkey>,
}

impl StreamInfo {
    fn new(handle: StreamHandle) -> Self {
        Self {
            handle,
            accounts: Vec::new(),
        }
    }

    fn has_capacity(&self, max_accounts: usize) -> bool {
        self.accounts.len() < max_accounts
    }

    fn add_account(&mut self, pubkey: Pubkey) {
        if !self.accounts.contains(&pubkey) {
            self.accounts.push(pubkey);
        }
    }

    fn remove_account(&mut self, pubkey: &Pubkey) -> bool {
        if let Some(pos) = self.accounts.iter().position(|p| p == pubkey) {
            self.accounts.remove(pos);
            true
        } else {
            false
        }
    }
}

pub struct LaserClient {
    config: LaserClientConfig,
    laserstream_config: LaserstreamConfig,
    streams: Arc<Mutex<Vec<StreamInfo>>>,
    update_sender: mpsc::UnboundedSender<SubscriptionUpdate>,
    subscribed_accounts: Arc<Mutex<HashSet<Pubkey>>>,
    subscription_count: std::sync::atomic::AtomicUsize,
}

impl LaserClient {
    pub fn new(
        config: LaserClientConfig,
        laserstream_config: LaserstreamConfig,
        update_sender: mpsc::UnboundedSender<SubscriptionUpdate>,
    ) -> Self {
        Self {
            config,
            laserstream_config,
            streams: Arc::new(Mutex::new(Vec::new())),
            update_sender,
            subscribed_accounts: Arc::new(Mutex::new(HashSet::new())),
            subscription_count: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    pub async fn add_sub(&mut self, pubkey: Pubkey) -> Result<()> {
        // Implement throttling if configured
        if self.config.subscription_throttle_ms > 0 {
            let current_count = self.subscription_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

            // Log progress periodically
            if current_count % 100 == 0 {
                debug!("Processed {current_count} subscription requests");
            }

            time::sleep(std::time::Duration::from_millis(self.config.subscription_throttle_ms)).await;
        }

        trace!("Adding subscription for account {pubkey}");

        let mut subscribed = self.subscribed_accounts.lock().await;
        if subscribed.contains(&pubkey) {
            return Err(
                RemoteAccountProviderError::AccountSubscriptionAlreadyExists(
                    pubkey.to_string(),
                ),
            );
        }

        let mut streams = self.streams.lock().await;
        let stream_count = streams.len();

        trace!(
            "Checking {stream_count} existing streams for capacity (max per stream: {})",
            self.config.max_accounts_per_stream
        );

        // Try to find an existing stream with capacity
        for (idx, stream_info) in streams.iter_mut().enumerate() {
            let current_count = stream_info.accounts.len();
            let has_capacity =
                stream_info.has_capacity(self.config.max_accounts_per_stream);

            trace!(
                "Stream {idx}: {current_count}/{} accounts ({})",
                self.config.max_accounts_per_stream,
                if has_capacity { "has capacity" } else { "full" }
            );

            if has_capacity {
                stream_info.add_account(pubkey);
                subscribed.insert(pubkey);

                trace!("Stream {idx} selected - adding account {pubkey} (now {}/{} accounts)",
                    stream_info.accounts.len(),
                    self.config.max_accounts_per_stream
                );

                // Update the subscription with all accounts on this stream
                let request = create_subscribe_request(&stream_info.accounts);
                stream_info.handle.write(request).await.map_err(|e| {
                    RemoteAccountProviderError::ChainLaserActorSendError(
                        format!("Failed to update stream {idx}"),
                        e.to_string(),
                    )
                })?;

                trace!(
                    "Updated subscription for stream {idx} with {} accounts",
                    stream_info.accounts.len()
                );
                return Ok(());
            }
        }

        // No existing stream has capacity, create a new one
        debug!("None of the {stream_count} existing streams has capacity - creating new stream");

        let accounts = vec![pubkey];
        let request = create_subscribe_request(&accounts);
        let (stream, handle) =
            subscribe(self.laserstream_config.clone(), request);

        let mut stream_info = StreamInfo::new(handle);
        stream_info.add_account(pubkey);

        let new_stream_idx = streams.len();

        // Spawn task to listen to this stream
        self.spawn_stream_listener(stream, new_stream_idx).await;

        streams.push(stream_info);
        subscribed.insert(pubkey);

        debug!(
            "Created new stream {new_stream_idx} for account {pubkey} (total streams: {})",
            streams.len()
        );
        Ok(())
    }

    pub async fn remove_sub(&mut self, pubkey: &Pubkey) -> Result<()> {
        debug!("Removing subscription for account {pubkey}");

        let mut subscribed = self.subscribed_accounts.lock().await;
        if !subscribed.contains(pubkey) {
            return Err(
                RemoteAccountProviderError::AccountSubscriptionDoesNotExist(
                    pubkey.to_string(),
                ),
            );
        }

        let mut streams = self.streams.lock().await;
        let stream_count = streams.len();

        debug!(
            "Searching through {stream_count} streams to find account {pubkey}"
        );

        // Find the stream containing this account
        for (idx, stream_info) in streams.iter_mut().enumerate() {
            if stream_info.remove_account(pubkey) {
                subscribed.remove(pubkey);

                debug!("Found account {pubkey} in stream {idx} - removed from subscribed accounts");

                // Update the subscription with remaining accounts
                if !stream_info.accounts.is_empty() {
                    debug!("Stream {idx} still has {} accounts - updating subscription",
                        stream_info.accounts.len());

                    let request =
                        create_subscribe_request(&stream_info.accounts);
                    stream_info.handle.write(request).await.map_err(|e| {
                        RemoteAccountProviderError::ChainLaserActorSendError(
                            format!("Failed to update stream {idx}"),
                            e.to_string(),
                        )
                    })?;

                    debug!("Updated subscription for stream {idx} with {} remaining accounts",
                        stream_info.accounts.len());
                } else {
                    debug!("Stream {idx} is now empty after removing {pubkey}");
                }

                return Ok(());
            }
        }

        // Should not reach here as we verified the account exists
        error!("Account {pubkey} was marked as subscribed but not found in any stream");
        Err(RemoteAccountProviderError::AccountSubscriptionDoesNotExist(
            pubkey.to_string(),
        ))
    }

    async fn spawn_stream_listener<E>(
        &self,
        stream: impl futures::Stream<Item = std::result::Result<SubscribeUpdate, E>>
            + Send
            + 'static,
        stream_idx: usize,
    ) where
        E: std::error::Error + Send + 'static,
    {
        debug!("Spawning listener task for stream {stream_idx}");

        let update_sender = self.update_sender.clone();
        let subscribed_accounts = Arc::clone(&self.subscribed_accounts);

        tokio::spawn(async move {
            let mut stream = Box::pin(stream);
            while let Some(result) = stream.next().await {
                match result {
                    Ok(update) => {
                        if let Some((pubkey, slot, account)) =
                            extract_account_update(&update)
                        {
                            let is_subscribed = subscribed_accounts
                                .lock()
                                .await
                                .contains(&pubkey);
                            if is_subscribed {
                                let update = SubscriptionUpdate {
                                    pubkey,
                                    slot,
                                    account,
                                };

                                if let Err(e) = update_sender.send(update) {
                                    error!("Failed to forward update from stream {stream_idx}: {e}");
                                } else {
                                    trace!("Forwarded update for {pubkey} from stream {stream_idx}");
                                }
                            }
                        }
                    }
                    Err(e) => {
                        error!("Stream {stream_idx} error: {e}");
                    }
                }
            }
            debug!("Stream {stream_idx} listener ended");
        });
    }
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

fn extract_account_update(
    update: &SubscribeUpdate,
) -> Option<(Pubkey, Slot, Option<Account>)> {
    use helius_laserstream::grpc::subscribe_update::UpdateOneof;

    let update_oneof = update.update_oneof.as_ref()?;
    let UpdateOneof::Account(account_update) = update_oneof else {
        return None;
    };

    let acc_info = account_update.account.as_ref()?;
    let pubkey_bytes: [u8; 32] = acc_info.pubkey.as_slice().try_into().ok()?;
    let pubkey = Pubkey::new_from_array(pubkey_bytes);

    let slot = account_update.slot;

    // Try to decode the account
    let account = if !acc_info.owner.is_empty() {
        let owner_bytes: [u8; 32] =
            acc_info.owner.as_slice().try_into().ok()?;
        let owner = solana_sdk::pubkey::Pubkey::new_from_array(owner_bytes);

        Some(Account {
            lamports: acc_info.lamports,
            data: acc_info.data.clone(),
            owner,
            executable: acc_info.executable,
            rent_epoch: acc_info.rent_epoch,
        })
    } else {
        None
    };

    Some((pubkey, slot, account))
}
