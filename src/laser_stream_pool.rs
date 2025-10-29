use std::{
    collections::{HashMap, HashSet},
    fmt,
    sync::Arc,
};

use futures::stream::FuturesUnordered;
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

// Re-export SubscriptionUpdate from laser_client for consistency
pub use crate::laser_client::SubscriptionUpdate;

#[derive(Debug, Clone)]
pub struct LaserStreamPoolConfig {
    pub url: String,
    pub api_key: String,
    pub max_accounts_per_stream: usize,
    pub max_streams: usize,
    pub subscription_throttle_ms: u64,
}

impl Default for LaserStreamPoolConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            api_key: String::new(),
            max_accounts_per_stream: 2_000,
            max_streams: 10, // Default max streams before consolidation
            subscription_throttle_ms: 0, // No throttling by default
        }
    }
}

type Result<T> = std::result::Result<T, LaserStreamPoolError>;

#[derive(Debug)]
pub enum LaserStreamPoolError {
    AccountSubscriptionAlreadyExists(String),
    AccountSubscriptionDoesNotExist(String),
    StreamPoolError(String),
}

impl fmt::Display for LaserStreamPoolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AccountSubscriptionAlreadyExists(account) => {
                write!(f, "Account subscription for {account} already exists")
            }
            Self::AccountSubscriptionDoesNotExist(account) => {
                write!(f, "Account subscription for {account} does not exist")
            }
            Self::StreamPoolError(msg) => {
                write!(f, "Stream pool error: {msg}")
            }
        }
    }
}

impl std::error::Error for LaserStreamPoolError {}

struct StreamInfo {
    #[allow(dead_code)]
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

    fn add_account(&mut self, pubkey: Pubkey) {
        if !self.accounts.contains(&pubkey) {
            self.accounts.push(pubkey);
        }
    }

    fn clear_accounts(&mut self) {
        self.accounts.clear();
    }
}

pub struct LaserStreamPool {
    config: LaserStreamPoolConfig,
    laserstream_config: LaserstreamConfig,
    streams: Arc<Mutex<Vec<StreamInfo>>>,
    stream_sender: mpsc::UnboundedSender<StreamCommand>,
    #[allow(dead_code)]
    update_sender: mpsc::UnboundedSender<SubscriptionUpdate>,
    subscribed_accounts: Arc<Mutex<HashSet<Pubkey>>>,
    subscription_count: std::sync::atomic::AtomicUsize,
}

enum StreamCommand {
    AddStream {
        stream: StreamType,
        stream_id: usize,
        accounts: Vec<Pubkey>,
    },
    RemoveStream {
        stream_id: usize,
    },
}

type StreamType = std::pin::Pin<
    Box<
        dyn futures::Stream<
                Item = std::result::Result<
                    SubscribeUpdate,
                    Box<dyn std::error::Error + Send + Sync>,
                >,
            > + Send,
    >,
>;
type StreamResult<T> =
    std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

impl LaserStreamPool {
    pub fn new(
        config: LaserStreamPoolConfig,
        laserstream_config: LaserstreamConfig,
        update_sender: mpsc::UnboundedSender<SubscriptionUpdate>,
    ) -> Self {
        let (stream_sender, stream_receiver) = mpsc::unbounded_channel();
        let subscribed_accounts = Arc::new(Mutex::new(HashSet::new()));

        // Spawn the central stream listener task
        Self::spawn_central_stream_listener(
            stream_receiver,
            update_sender.clone(),
            subscribed_accounts.clone(),
        );

        Self {
            config,
            laserstream_config,
            streams: Arc::new(Mutex::new(Vec::new())),
            stream_sender,
            update_sender,
            subscribed_accounts,
            subscription_count: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn spawn_central_stream_listener(
        mut command_receiver: mpsc::UnboundedReceiver<StreamCommand>,
        update_sender: mpsc::UnboundedSender<SubscriptionUpdate>,
        subscribed_accounts: Arc<Mutex<HashSet<Pubkey>>>,
    ) {
        tokio::spawn(async move {
            let mut stream_futures = FuturesUnordered::new();
            let mut abort_handles: HashMap<usize, tokio::task::AbortHandle> =
                HashMap::new();

            loop {
                tokio::select! {
                    // Handle new stream commands
                    Some(command) = command_receiver.recv() => {
                        match command {
                            StreamCommand::AddStream { stream, stream_id, accounts } => {
                                trace!("Adding stream {stream_id} with {} accounts to central listener", accounts.len());
                                let task = tokio::spawn(Self::process_stream(stream, stream_id, accounts, update_sender.clone(), subscribed_accounts.clone()));
                                abort_handles.insert(stream_id, task.abort_handle());
                                stream_futures.push(task);
                            }
                            StreamCommand::RemoveStream { stream_id } => {
                                trace!("Removing stream {stream_id} from central listener");
                                if let Some(abort_handle) = abort_handles.remove(&stream_id) {
                                    abort_handle.abort();
                                }
                            }
                        }
                    }

                    // Process stream updates
                    Some(join_result) = stream_futures.next() => {
                        match join_result {
                            Ok(stream_result) => {
                                match stream_result {
                                    Ok(_) => debug!("Stream processing completed"),
                                    Err(e) => error!("Stream processing error: {e}"),
                                }
                            }
                            Err(e) if e.is_cancelled() => {
                                trace!("Stream task was cancelled");
                            }
                            Err(e) => {
                                error!("Stream task join error: {e}");
                            }
                        }
                    }

                    else => {
                        debug!("Central stream listener shutting down - all channels closed");
                        break;
                    }
                }
            }
        });
    }

    async fn process_stream(
        mut stream: StreamType,
        stream_id: usize,
        accounts: Vec<Pubkey>,
        update_sender: mpsc::UnboundedSender<SubscriptionUpdate>,
        subscribed_accounts: Arc<Mutex<HashSet<Pubkey>>>,
    ) -> StreamResult<()> {
        trace!(
            "Starting to process stream {stream_id} with {} accounts",
            accounts.len()
        );

        while let Some(result) = stream.next().await {
            match result {
                Ok(update) => {
                    if let Some((pubkey, slot, account)) =
                        extract_account_update(&update)
                    {
                        // Check if this account is still subscribed (it might have been removed)
                        let is_subscribed =
                            subscribed_accounts.lock().await.contains(&pubkey);
                        if is_subscribed {
                            let update = SubscriptionUpdate {
                                pubkey,
                                slot,
                                account,
                            };

                            if let Err(e) = update_sender.send(update) {
                                error!("Failed to forward update from stream {stream_id}: {e}");
                                return Err(Box::new(e));
                            } else {
                                trace!("Forwarded update for {pubkey} from stream {stream_id}");
                            }
                        }
                    }
                }
                Err(e) => {
                    error!("Stream {stream_id} error: {e}");
                    return Err(e);
                }
            }
        }

        debug!("Stream {stream_id} ended");
        Ok(())
    }

    pub async fn add_sub(&mut self, pubkey: Pubkey) -> Result<()> {
        // Implement throttling if configured
        if self.config.subscription_throttle_ms > 0 {
            let current_count = self
                .subscription_count
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

            // Log progress periodically
            if current_count % 100 == 0 {
                debug!("Processed {current_count} subscription requests");
            }

            time::sleep(std::time::Duration::from_millis(
                self.config.subscription_throttle_ms,
            ))
            .await;
        }

        trace!("Adding subscription for account {pubkey}");

        let mut subscribed = self.subscribed_accounts.lock().await;
        if subscribed.contains(&pubkey) {
            return Err(
                LaserStreamPoolError::AccountSubscriptionAlreadyExists(
                    pubkey.to_string(),
                ),
            );
        }

        let mut streams = self.streams.lock().await;
        let current_stream_count = streams.len();

        // Check if we need to consolidate streams
        if current_stream_count >= self.config.max_streams {
            debug!(
                "Reached max streams limit ({}) - consolidating subscriptions",
                self.config.max_streams
            );
            self.consolidate_streams(&mut streams, &subscribed).await?;
            // After consolidation, streams will be refilled, so we can add the new subscription
        }

        // Create a new stream for this account
        let accounts = vec![pubkey];
        let request = create_subscribe_request(&accounts);
        let (stream, handle) =
            subscribe(self.laserstream_config.clone(), request);

        // Send stream to central listener
        let stream_boxed = Box::pin(stream.map(|result| {
            result.map_err(|e| {
                Box::new(e) as Box<dyn std::error::Error + Send + Sync>
            })
        }));

        let new_stream_idx = streams.len();
        self.stream_sender
            .send(StreamCommand::AddStream {
                stream: stream_boxed,
                stream_id: new_stream_idx,
                accounts: accounts.clone(),
            })
            .map_err(|e| {
                LaserStreamPoolError::StreamPoolError(format!(
                    "Failed to send stream to central listener: {e}"
                ))
            })?;

        let mut stream_info = StreamInfo::new(handle);
        stream_info.add_account(pubkey);
        streams.push(stream_info);

        subscribed.insert(pubkey);

        trace!("Created new stream {new_stream_idx} for account {pubkey} (total streams: {})",
            streams.len());
        Ok(())
    }

    async fn consolidate_streams(
        &self,
        streams: &mut Vec<StreamInfo>,
        subscribed_accounts: &HashSet<Pubkey>,
    ) -> Result<()> {
        debug!(
            "Consolidating {} streams with {} total subscriptions",
            streams.len(),
            subscribed_accounts.len()
        );

        // Collect all subscribed accounts, ensuring deduplication
        let all_accounts: Vec<Pubkey> = {
            let mut unique_accounts: HashSet<Pubkey> = HashSet::new();
            unique_accounts.extend(subscribed_accounts.iter().copied());
            unique_accounts.into_iter().collect()
        };

        // Remember old stream count for removal after consolidation
        let old_stream_count = streams.len();

        // Clear all existing streams (but keep them running)
        for stream in streams.iter_mut() {
            stream.clear_accounts();
        }

        // Redistribute accounts across streams, filling them to capacity
        let mut account_iter = all_accounts.into_iter();
        let mut new_streams = Vec::new();

        loop {
            let mut stream_accounts = Vec::new();

            // Fill this stream up to capacity
            for _ in 0..self.config.max_accounts_per_stream {
                if let Some(account) = account_iter.next() {
                    stream_accounts.push(account);
                } else {
                    break;
                }
            }

            if stream_accounts.is_empty() {
                break; // No more accounts to distribute
            }

            // Create new stream for these accounts
            let request = create_subscribe_request(&stream_accounts);
            let (stream, handle) =
                subscribe(self.laserstream_config.clone(), request);

            // Send stream to central listener
            let stream_boxed = Box::pin(stream.map(|result| {
                result.map_err(|e| {
                    Box::new(e) as Box<dyn std::error::Error + Send + Sync>
                })
            }));

            let stream_id = new_streams.len();
            self.stream_sender.send(StreamCommand::AddStream {
                stream: stream_boxed,
                stream_id,
                accounts: stream_accounts.clone(),
            }).map_err(|e| {
                LaserStreamPoolError::StreamPoolError(
                    format!("Failed to send consolidated stream to central listener: {e}")
                )
            })?;

            let mut stream_info = StreamInfo::new(handle);
            for account in &stream_accounts {
                stream_info.add_account(*account);
            }
            new_streams.push(stream_info);

            debug!(
                "Created consolidated stream {} with {} accounts",
                stream_id,
                stream_accounts.len()
            );
        }

        // Now that all new consolidated streams are active, remove the old ones
        for stream_id in 0..old_stream_count {
            self.stream_sender
                .send(StreamCommand::RemoveStream { stream_id })
                .map_err(|e| {
                    LaserStreamPoolError::StreamPoolError(format!(
                        "Failed to send remove stream command: {e}"
                    ))
                })?;
        }

        // Replace old streams with consolidated ones
        *streams = new_streams;

        debug!(
            "Consolidation complete - reduced to {} streams",
            streams.len()
        );
        Ok(())
    }

    pub async fn remove_sub(&mut self, pubkey: &Pubkey) -> Result<()> {
        trace!("Removing subscription for account {pubkey}");

        let mut subscribed = self.subscribed_accounts.lock().await;
        if !subscribed.contains(pubkey) {
            return Err(LaserStreamPoolError::AccountSubscriptionDoesNotExist(
                pubkey.to_string(),
            ));
        }

        subscribed.remove(pubkey);
        trace!("Removed account {pubkey} from subscribed accounts");
        Ok(())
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