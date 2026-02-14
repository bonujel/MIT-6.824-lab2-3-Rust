use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use futures::channel::mpsc::{unbounded, UnboundedReceiver};
use futures::channel::oneshot;
use futures::StreamExt;

use crate::proto::kvraftpb::*;
use crate::raft;
use crate::raft::ApplyMsg;

#[derive(Clone, PartialEq, ::prost::Message)]
struct SnapshotKv {
    #[prost(string, tag = "1")]
    key: String,
    #[prost(string, tag = "2")]
    value: String,
}

#[derive(Clone, PartialEq, ::prost::Message)]
struct SnapshotDup {
    #[prost(uint64, tag = "1")]
    client_id: u64,
    #[prost(uint64, tag = "2")]
    seq_num: u64,
    #[prost(string, tag = "3")]
    result: String,
}

#[derive(Clone, PartialEq, ::prost::Message)]
struct KvSnapshot {
    #[prost(message, repeated, tag = "1")]
    kv: Vec<SnapshotKv>,
    #[prost(message, repeated, tag = "2")]
    dup: Vec<SnapshotDup>,
}

pub struct KvServer {
    pub rf: raft::Node,
    me: usize,
    maxraftstate: Option<usize>,
    // KV state machine
    db: HashMap<String, String>,
    // Dedup table: client_id -> (last_seq_num, last_result)
    dup_table: HashMap<u64, (u64, String)>,
    // Pending RPCs: log_index -> (client_id, seq_num, oneshot sender)
    pending: HashMap<u64, (u64, u64, oneshot::Sender<String>)>,
    // Apply channel, taken by Node::new()
    apply_ch: Option<UnboundedReceiver<ApplyMsg>>,
}

impl KvServer {
    pub fn new(
        servers: Vec<crate::proto::raftpb::RaftClient>,
        me: usize,
        persister: Box<dyn raft::persister::Persister>,
        maxraftstate: Option<usize>,
    ) -> KvServer {
        let (tx, apply_ch) = unbounded();
        let snapshot = persister.snapshot();
        let rf = raft::Raft::new(servers, me, persister, tx);
        let mut kv = KvServer {
            rf: raft::Node::new(rf),
            me,
            maxraftstate,
            db: HashMap::new(),
            dup_table: HashMap::new(),
            pending: HashMap::new(),
            apply_ch: Some(apply_ch),
        };
        if !snapshot.is_empty() {
            kv.install_snapshot(&snapshot);
        }
        kv
    }

    /// Check if this request is a duplicate.
    fn is_dup(&self, client_id: u64, seq_num: u64) -> Option<String> {
        if let Some(&(last_seq, ref result)) = self.dup_table.get(&client_id) {
            if seq_num <= last_seq {
                return Some(result.clone());
            }
        }
        None
    }

    /// Apply a committed command to the state machine.
    fn apply_command(&mut self, cmd: KvCommand) -> String {
        // Check dup before applying
        if cmd.op != Op::Get as i32 {
            if let Some(result) = self.is_dup(cmd.client_id, cmd.seq_num) {
                return result;
            }
        }

        let result = if cmd.op == Op::Get as i32 {
            self.db.get(&cmd.key).cloned().unwrap_or_default()
        } else if cmd.op == Op::Put as i32 {
            self.db.insert(cmd.key.clone(), cmd.value.clone());
            String::new()
        } else {
            // Append
            let entry = self.db.entry(cmd.key.clone()).or_default();
            entry.push_str(&cmd.value);
            String::new()
        };

        // Record in dup table (skip Get since it's idempotent)
        if cmd.op != Op::Get as i32 {
            self.dup_table
                .insert(cmd.client_id, (cmd.seq_num, result.clone()));
        }
        result
    }

    fn encode_snapshot(&self) -> Vec<u8> {
        let mut kv_pairs = Vec::with_capacity(self.db.len());
        for (key, value) in &self.db {
            kv_pairs.push(SnapshotKv {
                key: key.clone(),
                value: value.clone(),
            });
        }
        let mut dup_pairs = Vec::with_capacity(self.dup_table.len());
        for (client_id, (seq_num, result)) in &self.dup_table {
            dup_pairs.push(SnapshotDup {
                client_id: *client_id,
                seq_num: *seq_num,
                result: result.clone(),
            });
        }
        let snapshot = KvSnapshot {
            kv: kv_pairs,
            dup: dup_pairs,
        };
        let mut data = vec![];
        labcodec::encode(&snapshot, &mut data).expect("encode kv snapshot");
        data
    }

    fn install_snapshot(&mut self, data: &[u8]) {
        if data.is_empty() {
            return;
        }
        let decoded = match labcodec::decode::<KvSnapshot>(data) {
            Ok(s) => s,
            Err(_) => return,
        };
        self.db.clear();
        self.dup_table.clear();
        for pair in decoded.kv {
            self.db.insert(pair.key, pair.value);
        }
        for pair in decoded.dup {
            self.dup_table
                .insert(pair.client_id, (pair.seq_num, pair.result));
        }
    }

    fn maybe_snapshot(&mut self, index: u64) {
        if let Some(maxraftstate) = self.maxraftstate {
            if self.rf.raft_state_size() > maxraftstate {
                let snapshot = self.encode_snapshot();
                self.rf.snapshot(index, &snapshot);
            }
        }
    }
}

impl KvServer {
    #[doc(hidden)]
    pub fn __suppress_deadcode(&mut self) {
        let _ = &self.me;
        let _ = &self.maxraftstate;
    }
}

#[derive(Clone)]
pub struct Node {
    server: Arc<Mutex<KvServer>>,
    killed: Arc<AtomicBool>,
}

impl Node {
    pub fn new(mut kv: KvServer) -> Node {
        let apply_ch = kv.apply_ch.take().expect("apply_ch already taken");
        let node = Node {
            server: Arc::new(Mutex::new(kv)),
            killed: Arc::new(AtomicBool::new(false)),
        };

        // Spawn apply loop
        let server = node.server.clone();
        let killed = node.killed.clone();
        std::thread::spawn(move || {
            Self::apply_loop(server, killed, apply_ch);
        });

        node
    }

    fn apply_loop(
        server: Arc<Mutex<KvServer>>,
        killed: Arc<AtomicBool>,
        mut apply_ch: UnboundedReceiver<ApplyMsg>,
    ) {
        while !killed.load(Ordering::Relaxed) {
            match futures::executor::block_on(apply_ch.next()) {
                Some(ApplyMsg::Command { data, index }) => {
                    if data.is_empty() {
                        // No-op entry (e.g. leader election)
                        continue;
                    }
                    let cmd: KvCommand = labcodec::decode(&data).unwrap();
                    let mut srv = server.lock().unwrap();
                    let result = srv.apply_command(cmd.clone());

                    // Notify pending RPC if any
                    if let Some((cid, seq, sender)) = srv.pending.remove(&index) {
                        if cid == cmd.client_id && seq == cmd.seq_num {
                            let _ = sender.send(result);
                        }
                    }
                    srv.maybe_snapshot(index);
                }
                Some(ApplyMsg::Snapshot { data, term, index }) => {
                    let mut srv = server.lock().unwrap();
                    if srv.rf.cond_install_snapshot(term, index, &data) {
                        srv.install_snapshot(&data);
                        srv.pending.retain(|k, _| *k > index);
                    }
                }
                None => break,
            }
        }
    }

    pub fn kill(&self) {
        self.killed.store(true, Ordering::Relaxed);
        self.server.lock().unwrap().rf.kill();
    }

    pub fn term(&self) -> u64 {
        self.get_state().term()
    }

    pub fn is_leader(&self) -> bool {
        self.get_state().is_leader()
    }

    pub fn get_state(&self) -> raft::State {
        self.server.lock().unwrap().rf.get_state()
    }
}

#[async_trait::async_trait]
impl KvService for Node {
    async fn get(&self, arg: GetRequest) -> labrpc::Result<GetReply> {
        let cmd = KvCommand {
            op: Op::Get as i32,
            key: arg.key.clone(),
            value: String::new(),
            client_id: arg.client_id,
            seq_num: arg.seq_num,
        };
        let (index, rx) = {
            let mut srv = self.server.lock().unwrap();
            match srv.rf.start(&cmd) {
                Ok((index, _term)) => {
                    let (tx, rx) = oneshot::channel();
                    srv.pending
                        .insert(index, (arg.client_id, arg.seq_num, tx));
                    (index, rx)
                }
                Err(_) => {
                    return Ok(GetReply {
                        wrong_leader: true,
                        err: String::new(),
                        value: String::new(),
                    });
                }
            }
        };

        let timeout = futures_timer::Delay::new(std::time::Duration::from_millis(500));
        match futures::future::select(rx, timeout).await {
            futures::future::Either::Left((Ok(value), _)) => Ok(GetReply {
                wrong_leader: false,
                err: String::new(),
                value,
            }),
            _ => {
                let mut srv = self.server.lock().unwrap();
                srv.pending.remove(&index);
                Ok(GetReply {
                    wrong_leader: true,
                    err: String::new(),
                    value: String::new(),
                })
            }
        }
    }

    async fn put_append(&self, arg: PutAppendRequest) -> labrpc::Result<PutAppendReply> {
        let cmd = KvCommand {
            op: arg.op,
            key: arg.key.clone(),
            value: arg.value.clone(),
            client_id: arg.client_id,
            seq_num: arg.seq_num,
        };

        let (index, rx) = {
            let mut srv = self.server.lock().unwrap();
            match srv.rf.start(&cmd) {
                Ok((index, _term)) => {
                    let (tx, rx) = oneshot::channel();
                    srv.pending
                        .insert(index, (arg.client_id, arg.seq_num, tx));
                    (index, rx)
                }
                Err(_) => {
                    return Ok(PutAppendReply {
                        wrong_leader: true,
                        err: String::new(),
                    });
                }
            }
        };

        let timeout = futures_timer::Delay::new(std::time::Duration::from_millis(500));
        match futures::future::select(rx, timeout).await {
            futures::future::Either::Left((Ok(_), _)) => Ok(PutAppendReply {
                wrong_leader: false,
                err: String::new(),
            }),
            _ => {
                let mut srv = self.server.lock().unwrap();
                srv.pending.remove(&index);
                Ok(PutAppendReply {
                    wrong_leader: true,
                    err: String::new(),
                })
            }
        }
    }
}
