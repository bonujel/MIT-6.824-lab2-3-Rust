use std::thread;
use std::time::Duration;

use futures::executor::block_on;
use labrpc::*;

use crate::msg::*;
use crate::service::{TSOClient, TransactionClient};

// BACKOFF_TIME_MS is the wait time before retrying to send the request.
// It should be exponential growth. e.g.
//|  retry time  |  backoff time  |
//|--------------|----------------|
//|      1       |       100      |
//|      2       |       200      |
//|      3       |       400      |
const BACKOFF_TIME_MS: u64 = 100;
// RETRY_TIMES is the maximum number of times a client attempts to send a request.
const RETRY_TIMES: usize = 3;

/// Client mainly has two purposes:
/// One is getting a monotonically increasing timestamp from TSO (Timestamp Oracle).
/// The other is do the transaction logic.
#[derive(Clone)]
pub struct Client {
    tso_client: TSOClient,
    txn_client: TransactionClient,
    start_ts: u64,
    writes: Vec<(Vec<u8>, Vec<u8>)>,
}

impl Client {
    /// Creates a new Client.
    pub fn new(tso_client: TSOClient, txn_client: TransactionClient) -> Client {
        Client {
            tso_client,
            txn_client,
            start_ts: 0,
            writes: Vec::new(),
        }
    }

    /// Gets a timestamp from a TSO.
    pub fn get_timestamp(&self) -> Result<u64> {
        for i in 0..RETRY_TIMES {
            match block_on(self.tso_client.get_timestamp(&TimestampRequest {})) {
                Ok(resp) => return Ok(resp.timestamp),
                Err(_) => {
                    if i < RETRY_TIMES - 1 {
                        thread::sleep(Duration::from_millis(BACKOFF_TIME_MS << i));
                    }
                }
            }
        }
        Err(Error::Timeout)
    }

    /// Begins a new transaction.
    pub fn begin(&mut self) {
        self.writes.clear();
        self.start_ts = self.get_timestamp().unwrap();
    }

    /// Gets the value for a given key.
    pub fn get(&self, key: Vec<u8>) -> Result<Vec<u8>> {
        let resp = block_on(self.txn_client.get(&GetRequest {
            key,
            start_ts: self.start_ts,
        }))?;
        Ok(resp.value)
    }

    /// Sets keys in a buffer until commit time.
    pub fn set(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.writes.push((key, value));
    }

    /// Commits a transaction.
    pub fn commit(&self) -> Result<bool> {
        if self.writes.is_empty() {
            return Ok(true);
        }

        let primary = self.writes[0].0.clone();

        // Phase 1: Prewrite all keys
        for (key, value) in &self.writes {
            let resp = block_on(self.txn_client.prewrite(&PrewriteRequest {
                key: key.clone(),
                value: value.clone(),
                primary: primary.clone(),
                start_ts: self.start_ts,
            }))?;
            if !resp.success {
                return Ok(false);
            }
        }

        // Get commit timestamp
        let commit_ts = self.get_timestamp()?;

        // Phase 2: Commit primary first
        let primary_result = block_on(self.txn_client.commit(&CommitRequest {
            is_primary: true,
            key: primary.clone(),
            start_ts: self.start_ts,
            commit_ts,
        }));

        match primary_result {
            Ok(resp) => {
                if !resp.success {
                    return Ok(false);
                }
            }
            Err(e) => {
                // Primary commit RPC failed.
                // Cannot distinguish request-dropped vs response-dropped by error type.
                // Use GET to check if primary was actually committed on the server.
                let check_ts = self.get_timestamp()?;
                let get_resp = block_on(self.txn_client.get(&GetRequest {
                    key: primary.clone(),
                    start_ts: check_ts,
                }))?;
                if get_resp.value.is_empty() {
                    // Primary was NOT committed (request never reached server)
                    return Ok(false);
                }
                // Primary WAS committed (server processed it, response was dropped)
                return Err(e);
            }
        }

        // Commit secondaries (best effort — ignore errors)
        for (key, _) in self.writes.iter().skip(1) {
            let _ = block_on(self.txn_client.commit(&CommitRequest {
                is_primary: false,
                key: key.clone(),
                start_ts: self.start_ts,
                commit_ts,
            }));
        }

        Ok(true)
    }
}
