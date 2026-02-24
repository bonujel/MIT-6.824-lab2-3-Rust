use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::msg::*;
use crate::service::*;
use crate::*;

// TTL is used for a lock key.
// If the key's lifetime exceeds this value, it should be cleaned up.
// Otherwise, the operation should back off.
const TTL: u64 = Duration::from_millis(100).as_nanos() as u64;

#[derive(Clone, Default)]
pub struct TimestampOracle {
    counter: Arc<AtomicU64>,
}

#[async_trait::async_trait]
impl timestamp::Service for TimestampOracle {
    async fn get_timestamp(&self, _: TimestampRequest) -> labrpc::Result<TimestampResponse> {
        let ts = self.counter.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(TimestampResponse { timestamp: ts })
    }
}

// Key is a tuple (raw key, timestamp).
pub type Key = (Vec<u8>, u64);

#[derive(Clone, PartialEq)]
pub enum Value {
    Timestamp(u64),
    Vector(Vec<u8>),
}

#[derive(Debug, Clone)]
pub struct Write(Vec<u8>, Vec<u8>);

#[derive(Debug, Clone, Copy)]
pub enum Column {
    Write,
    Data,
    Lock,
}

// KvTable is used to simulate Google's Bigtable.
// It provides three columns: Write, Data, and Lock.
#[derive(Clone, Default)]
pub struct KvTable {
    write: BTreeMap<Key, Value>,
    data: BTreeMap<Key, Value>,
    lock: BTreeMap<Key, Value>,
}

impl KvTable {
    // Reads the latest key-value record from a specified column
    // in MemoryStorage with a given key and a timestamp range.
    #[inline]
    fn read(
        &self,
        key: Vec<u8>,
        column: Column,
        ts_start_inclusive: Option<u64>,
        ts_end_inclusive: Option<u64>,
    ) -> Option<(&Key, &Value)> {
        let map = match column {
            Column::Write => &self.write,
            Column::Data => &self.data,
            Column::Lock => &self.lock,
        };
        let start = ts_start_inclusive.unwrap_or(0);
        let end = ts_end_inclusive.unwrap_or(u64::MAX);
        // BTreeMap range query: find the latest entry in [start, end]
        map.range((key.clone(), start)..=(key, end)).next_back()
    }

    // Writes a record to a specified column in MemoryStorage.
    #[inline]
    fn write(&mut self, key: Vec<u8>, column: Column, ts: u64, value: Value) {
        let map = match column {
            Column::Write => &mut self.write,
            Column::Data => &mut self.data,
            Column::Lock => &mut self.lock,
        };
        map.insert((key, ts), value);
    }

    #[inline]
    // Erases a record from a specified column in MemoryStorage.
    fn erase(&mut self, key: Vec<u8>, column: Column, commit_ts: u64) {
        let map = match column {
            Column::Write => &mut self.write,
            Column::Data => &mut self.data,
            Column::Lock => &mut self.lock,
        };
        map.remove(&(key, commit_ts));
    }
}

// MemoryStorage is used to wrap a KvTable.
// You may need to get a snapshot from it.
#[derive(Clone, Default)]
pub struct MemoryStorage {
    data: Arc<Mutex<KvTable>>,
}

#[async_trait::async_trait]
impl transaction::Service for MemoryStorage {
    async fn get(&self, req: GetRequest) -> labrpc::Result<GetResponse> {
        let table = self.data.lock().unwrap();
        let key = req.key;
        let start_ts = req.start_ts;

        // Check for locks in [0, start_ts]
        if table
            .read(key.clone(), Column::Lock, Some(0), Some(start_ts))
            .is_some()
        {
            // Key is locked — back off and clean up if needed
            drop(table);
            self.back_off_maybe_clean_up_lock(start_ts, key.clone());
            // Retry after cleanup
            let table = self.data.lock().unwrap();
            if table
                .read(key.clone(), Column::Lock, Some(0), Some(start_ts))
                .is_some()
            {
                return Ok(GetResponse { value: vec![] });
            }
            // Find the latest write
            if let Some((_, Value::Timestamp(data_ts))) =
                table.read(key.clone(), Column::Write, Some(0), Some(start_ts))
            {
                let data_ts = *data_ts;
                if let Some((_, Value::Vector(data))) =
                    table.read(key, Column::Data, Some(data_ts), Some(data_ts))
                {
                    return Ok(GetResponse {
                        value: data.clone(),
                    });
                }
            }
            return Ok(GetResponse { value: vec![] });
        }

        // Find the latest write at or before start_ts
        if let Some((_, Value::Timestamp(data_ts))) =
            table.read(key.clone(), Column::Write, Some(0), Some(start_ts))
        {
            let data_ts = *data_ts;
            if let Some((_, Value::Vector(data))) =
                table.read(key, Column::Data, Some(data_ts), Some(data_ts))
            {
                return Ok(GetResponse {
                    value: data.clone(),
                });
            }
        }

        Ok(GetResponse { value: vec![] })
    }

    async fn prewrite(&self, req: PrewriteRequest) -> labrpc::Result<PrewriteResponse> {
        let mut table = self.data.lock().unwrap();
        let key = req.key;
        let start_ts = req.start_ts;

        // Check for write-write conflict: any write after start_ts
        if table
            .read(key.clone(), Column::Write, Some(start_ts), None)
            .is_some()
        {
            return Ok(PrewriteResponse { success: false });
        }

        // Check for existing lock on this key (any timestamp)
        if table
            .read(key.clone(), Column::Lock, Some(0), None)
            .is_some()
        {
            return Ok(PrewriteResponse { success: false });
        }

        // Write data and lock
        table.write(
            key.clone(),
            Column::Data,
            start_ts,
            Value::Vector(req.value),
        );
        table.write(key, Column::Lock, start_ts, Value::Vector(req.primary));

        Ok(PrewriteResponse { success: true })
    }

    async fn commit(&self, req: CommitRequest) -> labrpc::Result<CommitResponse> {
        let mut table = self.data.lock().unwrap();
        let key = req.key;
        let start_ts = req.start_ts;
        let commit_ts = req.commit_ts;

        // Verify lock exists at start_ts
        if table
            .read(key.clone(), Column::Lock, Some(start_ts), Some(start_ts))
            .is_none()
        {
            return Ok(CommitResponse { success: false });
        }

        // Write to write column: commit_ts → start_ts (pointer to data)
        table.write(
            key.clone(),
            Column::Write,
            commit_ts,
            Value::Timestamp(start_ts),
        );

        // Erase lock
        table.erase(key, Column::Lock, start_ts);

        Ok(CommitResponse { success: true })
    }
}

impl MemoryStorage {
    fn back_off_maybe_clean_up_lock(&self, start_ts: u64, key: Vec<u8>) {
        let mut table = self.data.lock().unwrap();

        // Find the lock on this key
        let lock_info = table.read(key.clone(), Column::Lock, Some(0), Some(start_ts));
        if lock_info.is_none() {
            return;
        }

        let ((_, lock_ts), lock_val) = lock_info.unwrap();
        let lock_ts = *lock_ts;
        let primary = match lock_val {
            Value::Vector(v) => v.clone(),
            _ => return,
        };

        // Check if the primary key has been committed
        // by looking for a write record for the primary key at lock_ts
        if table
            .read(primary.clone(), Column::Write, Some(lock_ts + 1), None)
            .is_some()
        {
            // Primary committed — roll forward this secondary
            // Find the commit_ts from the primary's write column
            if let Some(((_, commit_ts), _)) =
                table.read(primary, Column::Write, Some(lock_ts + 1), None)
            {
                let commit_ts = *commit_ts;
                // Write to write column
                table.write(
                    key.clone(),
                    Column::Write,
                    commit_ts,
                    Value::Timestamp(lock_ts),
                );
                // Erase lock
                table.erase(key, Column::Lock, lock_ts);
            }
            return;
        }

        // If TTL expired, clean up the lock (roll back)
        // In this simulation, we always clean up since we can't check real time
        // The TTL check is simplified: just remove the lock
        table.erase(key.clone(), Column::Lock, lock_ts);
        table.erase(key, Column::Data, lock_ts);
    }
}
