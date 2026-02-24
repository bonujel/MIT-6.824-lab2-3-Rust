use std::cell::Cell;
use std::fmt;
use std::sync::mpsc::sync_channel;
use std::time::Duration;

use crate::proto::kvraftpb::*;

enum Op {
    Put(String, String),
    Append(String, String),
}

const RPC_TIMEOUT: Duration = Duration::from_millis(300);

pub struct Clerk {
    pub name: String,
    pub servers: Vec<KvClient>,
    leader_id: Cell<usize>,
    client_id: u64,
    seq_num: Cell<u64>,
}

impl fmt::Debug for Clerk {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Clerk").field("name", &self.name).finish()
    }
}

impl Clerk {
    pub fn new(name: String, servers: Vec<KvClient>) -> Clerk {
        let client_id = name.parse::<u64>().unwrap_or(0);
        Clerk {
            name,
            servers,
            leader_id: Cell::new(0),
            client_id,
            seq_num: Cell::new(0),
        }
    }

    /// fetch the current value for a key.
    /// returns "" if the key does not exist.
    /// keeps trying forever in the face of all other errors.
    pub fn get(&self, key: String) -> String {
        let seq = self.seq_num.get() + 1;
        self.seq_num.set(seq);

        let args = GetRequest {
            key,
            client_id: self.client_id,
            seq_num: seq,
        };
        let n = self.servers.len();
        let mut leader = self.leader_id.get();
        loop {
            let server = self.servers[leader].clone();
            let args_clone = args.clone();
            let (tx, rx) = sync_channel::<labrpc::Result<GetReply>>(1);
            self.servers[leader].spawn(async move {
                let res = server.get(&args_clone).await;
                let _ = tx.send(res);
            });
            if let Ok(Ok(reply)) = rx.recv_timeout(RPC_TIMEOUT) {
                if !reply.wrong_leader && reply.err.is_empty() {
                    self.leader_id.set(leader);
                    return reply.value;
                }
            }
            leader = (leader + 1) % n;
        }
    }

    fn put_append(&self, op: Op) {
        let seq = self.seq_num.get() + 1;
        self.seq_num.set(seq);

        let (key, value, op_type) = match op {
            Op::Put(k, v) => (k, v, crate::proto::kvraftpb::Op::Put as i32),
            Op::Append(k, v) => (k, v, crate::proto::kvraftpb::Op::Append as i32),
        };
        let args = PutAppendRequest {
            key,
            value,
            op: op_type,
            client_id: self.client_id,
            seq_num: seq,
        };
        let n = self.servers.len();
        let mut leader = self.leader_id.get();
        loop {
            let server = self.servers[leader].clone();
            let args_clone = args.clone();
            let (tx, rx) = sync_channel::<labrpc::Result<PutAppendReply>>(1);
            self.servers[leader].spawn(async move {
                let res = server.put_append(&args_clone).await;
                let _ = tx.send(res);
            });
            if let Ok(Ok(reply)) = rx.recv_timeout(RPC_TIMEOUT) {
                if !reply.wrong_leader && reply.err.is_empty() {
                    self.leader_id.set(leader);
                    return;
                }
            }
            leader = (leader + 1) % n;
        }
    }

    pub fn put(&self, key: String, value: String) {
        self.put_append(Op::Put(key, value));
    }

    pub fn append(&self, key: String, value: String) {
        self.put_append(Op::Append(key, value));
    }
}
