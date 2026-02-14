use std::cmp;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{sync_channel, Receiver};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::channel::mpsc::UnboundedSender;
use rand::Rng;

#[cfg(test)]
pub mod config;
pub mod errors;
pub mod persister;
#[cfg(test)]
mod tests;

use self::errors::*;
use self::persister::*;
use crate::proto::raftpb::*;

const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(100);
const ELECTION_TIMEOUT_MIN: u64 = 250;
const ELECTION_TIMEOUT_MAX: u64 = 400;
const TICK_INTERVAL: Duration = Duration::from_millis(10);

#[derive(Clone, Copy, Debug, PartialEq)]
enum Role {
    Follower,
    Candidate,
    Leader,
}

pub enum ApplyMsg {
    Command { data: Vec<u8>, index: u64 },
    Snapshot { data: Vec<u8>, term: u64, index: u64 },
}

#[derive(Default, Clone, Debug)]
pub struct State {
    pub term: u64,
    pub is_leader: bool,
}

impl State {
    pub fn term(&self) -> u64 {
        self.term
    }

    pub fn is_leader(&self) -> bool {
        self.is_leader
    }
}

fn random_election_timeout() -> Duration {
    Duration::from_millis(rand::thread_rng().gen_range(ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX + 1))
}

pub struct Raft {
    peers: Vec<RaftClient>,
    persister: Box<dyn Persister>,
    me: usize,
    state: Arc<State>,
    current_term: u64,
    voted_for: Option<u64>,
    // log[0] is always a sentinel for last_included_index/term.
    log: Vec<Entry>,
    last_included_index: u64,
    last_included_term: u64,
    commit_index: u64,
    last_applied: u64,
    next_index: Vec<u64>,
    match_index: Vec<u64>,
    role: Role,
    apply_ch: UnboundedSender<ApplyMsg>,
    last_heartbeat: Instant,
    election_timeout: Duration,
    killed: Arc<AtomicBool>,
}

impl Raft {
    fn first_log_index(&self) -> u64 {
        self.last_included_index
    }

    fn last_log_index(&self) -> u64 {
        self.last_included_index + (self.log.len() as u64) - 1
    }

    fn last_log_term(&self) -> u64 {
        self.log.last().map_or(self.last_included_term, |e| e.term)
    }

    fn to_log_pos(&self, index: u64) -> Option<usize> {
        if index < self.first_log_index() || index > self.last_log_index() {
            return None;
        }
        Some((index - self.first_log_index()) as usize)
    }

    fn entry_term(&self, index: u64) -> Option<u64> {
        self.to_log_pos(index).map(|pos| self.log[pos].term)
    }

    fn clamp_replication_state_after_snapshot(&mut self) {
        let min_next = self.first_log_index() + 1;
        let min_match = self.first_log_index();
        for next in &mut self.next_index {
            if *next < min_next {
                *next = min_next;
            }
        }
        for matched in &mut self.match_index {
            if *matched < min_match {
                *matched = min_match;
            }
        }
        if self.me < self.match_index.len() {
            self.match_index[self.me] = self.last_log_index();
        }
    }

    fn update_state(&mut self) {
        self.state = Arc::new(State {
            term: self.current_term,
            is_leader: self.role == Role::Leader,
        });
    }

    fn become_follower(&mut self, term: u64) {
        self.current_term = term;
        self.voted_for = None;
        self.role = Role::Follower;
        self.update_state();
    }

    fn become_candidate(&mut self) {
        self.role = Role::Candidate;
        self.current_term += 1;
        self.voted_for = Some(self.me as u64);
        self.last_heartbeat = Instant::now();
        self.election_timeout = random_election_timeout();
        self.update_state();
    }

    fn become_leader(&mut self) {
        self.role = Role::Leader;
        let next = self.last_log_index() + 1;
        self.next_index = vec![next; self.peers.len()];
        self.match_index = vec![self.first_log_index(); self.peers.len()];
        self.match_index[self.me] = self.last_log_index();
        // Keep existing behavior: if there are uncommitted entries,
        // append a no-op in current term to help commit progress.
        if self.last_log_index() > self.commit_index {
            let t = self.current_term;
            self.log.push(Entry { term: t, data: vec![] });
            self.match_index[self.me] = self.last_log_index();
            self.persist();
        }
        self.update_state();
    }

    fn reset_election_timer(&mut self) {
        self.last_heartbeat = Instant::now();
        self.election_timeout = random_election_timeout();
    }

    pub fn new(
        peers: Vec<RaftClient>,
        me: usize,
        persister: Box<dyn Persister>,
        apply_ch: UnboundedSender<ApplyMsg>,
    ) -> Raft {
        let raft_state = persister.raft_state();
        let n = peers.len();
        let mut rf = Raft {
            peers,
            persister,
            me,
            state: Arc::default(),
            current_term: 0,
            voted_for: None,
            log: vec![Entry {
                term: 0,
                data: vec![],
            }],
            last_included_index: 0,
            last_included_term: 0,
            commit_index: 0,
            last_applied: 0,
            next_index: vec![1; n],
            match_index: vec![0; n],
            role: Role::Follower,
            apply_ch,
            last_heartbeat: Instant::now(),
            election_timeout: random_election_timeout(),
            killed: Arc::new(AtomicBool::new(false)),
        };
        rf.restore(&raft_state);
        let next = rf.last_log_index() + 1;
        rf.next_index = vec![next; n];
        rf.match_index = vec![rf.first_log_index(); n];
        if me < rf.match_index.len() {
            rf.match_index[me] = rf.last_log_index();
        }
        rf.update_state();
        rf
    }

    fn encode_state(&self) -> Vec<u8> {
        let ps = PersistentState {
            current_term: self.current_term,
            voted_for: self.voted_for.map_or(-1, |v| v as i64),
            log: self.log.clone(),
            last_included_index: self.last_included_index,
            last_included_term: self.last_included_term,
        };
        let mut data = vec![];
        labcodec::encode(&ps, &mut data).expect("encode persistent state");
        data
    }

    fn persist(&mut self) {
        self.persister.save_raft_state(self.encode_state());
    }

    fn persist_with_snapshot(&mut self, snapshot: Vec<u8>) {
        self.persister
            .save_state_and_snapshot(self.encode_state(), snapshot);
    }

    fn restore(&mut self, data: &[u8]) {
        if data.is_empty() {
            return;
        }
        match labcodec::decode::<PersistentState>(data) {
            Ok(ps) => {
                self.current_term = ps.current_term;
                self.voted_for = if ps.voted_for < 0 {
                    None
                } else {
                    Some(ps.voted_for as u64)
                };
                self.last_included_index = ps.last_included_index;
                self.last_included_term = ps.last_included_term;
                self.log = if ps.log.is_empty() {
                    vec![Entry {
                        term: self.last_included_term,
                        data: vec![],
                    }]
                } else {
                    ps.log
                };
                self.log[0].term = self.last_included_term;
                self.log[0].data.clear();
                if self.commit_index < self.last_included_index {
                    self.commit_index = self.last_included_index;
                }
                if self.last_applied < self.last_included_index {
                    self.last_applied = self.last_included_index;
                }
            }
            Err(e) => panic!("restore failed: {:?}", e),
        }
    }

    fn send_request_vote(
        &self,
        server: usize,
        args: RequestVoteArgs,
    ) -> Receiver<Result<RequestVoteReply>> {
        let peer = &self.peers[server];
        let peer_clone = peer.clone();
        let (tx, rx) = sync_channel::<Result<RequestVoteReply>>(1);
        peer.spawn(async move {
            let res = peer_clone.request_vote(&args).await.map_err(Error::Rpc);
            let _ = tx.send(res);
        });
        rx
    }

    fn send_append_entries(
        &self,
        server: usize,
        args: AppendEntriesArgs,
    ) -> Receiver<Result<AppendEntriesReply>> {
        let peer = &self.peers[server];
        let peer_clone = peer.clone();
        let (tx, rx) = sync_channel::<Result<AppendEntriesReply>>(1);
        peer.spawn(async move {
            let res = peer_clone.append_entries(&args).await.map_err(Error::Rpc);
            let _ = tx.send(res);
        });
        rx
    }

    fn send_install_snapshot(
        &self,
        server: usize,
        args: InstallSnapshotArgs,
    ) -> Receiver<Result<InstallSnapshotReply>> {
        let peer = &self.peers[server];
        let peer_clone = peer.clone();
        let (tx, rx) = sync_channel::<Result<InstallSnapshotReply>>(1);
        peer.spawn(async move {
            let res = peer_clone.install_snapshot(&args).await.map_err(Error::Rpc);
            let _ = tx.send(res);
        });
        rx
    }

    fn start<M>(&self, command: &M) -> Result<(u64, u64)>
    where
        M: labcodec::Message,
    {
        if self.role != Role::Leader {
            return Err(Error::NotLeader);
        }
        let mut buf = vec![];
        labcodec::encode(command, &mut buf).map_err(Error::Encode)?;
        Ok((self.last_log_index() + 1, self.current_term))
    }

    fn cond_install_snapshot(
        &mut self,
        last_included_term: u64,
        last_included_index: u64,
        snapshot: &[u8],
    ) -> bool {
        if last_included_index <= self.last_included_index {
            return false;
        }
        if last_included_index <= self.commit_index {
            return false;
        }
        let can_keep_suffix = self.entry_term(last_included_index) == Some(last_included_term);
        if can_keep_suffix {
            let start = self.to_log_pos(last_included_index).unwrap() + 1;
            let mut new_log = vec![Entry {
                term: last_included_term,
                data: vec![],
            }];
            if start < self.log.len() {
                new_log.extend_from_slice(&self.log[start..]);
            }
            self.log = new_log;
        } else {
            self.log = vec![Entry {
                term: last_included_term,
                data: vec![],
            }];
        }
        self.last_included_index = last_included_index;
        self.last_included_term = last_included_term;
        if self.commit_index < last_included_index {
            self.commit_index = last_included_index;
        }
        if self.last_applied < last_included_index {
            self.last_applied = last_included_index;
        }
        self.clamp_replication_state_after_snapshot();
        self.persist_with_snapshot(snapshot.to_vec());
        true
    }

    fn snapshot(&mut self, index: u64, snapshot: &[u8]) {
        if index <= self.last_included_index {
            return;
        }
        if index > self.commit_index || index > self.last_log_index() {
            return;
        }
        let term = match self.entry_term(index) {
            Some(t) => t,
            None => return,
        };
        let mut new_log = vec![Entry {
            term,
            data: vec![],
        }];
        let start = self.to_log_pos(index).unwrap() + 1;
        if start < self.log.len() {
            new_log.extend_from_slice(&self.log[start..]);
        }
        self.log = new_log;
        self.last_included_index = index;
        self.last_included_term = term;
        if self.commit_index < index {
            self.commit_index = index;
        }
        if self.last_applied < index {
            self.last_applied = index;
        }
        self.clamp_replication_state_after_snapshot();
        self.persist_with_snapshot(snapshot.to_vec());
    }

    fn apply_committed(&mut self) {
        while self.last_applied < self.commit_index {
            self.last_applied += 1;
            if self.last_applied <= self.last_included_index {
                continue;
            }
            if let Some(pos) = self.to_log_pos(self.last_applied) {
                if pos == 0 {
                    continue;
                }
                let entry = &self.log[pos];
                let _ = self.apply_ch.unbounded_send(ApplyMsg::Command {
                    data: entry.data.clone(),
                    index: self.last_applied,
                });
            }
        }
    }

    fn advance_commit_index(&mut self) {
        let mut sorted: Vec<u64> = self.match_index.clone();
        sorted.sort_unstable();
        let majority_idx = sorted[self.peers.len() / 2];
        if majority_idx > self.commit_index
            && majority_idx <= self.last_log_index()
            && self.entry_term(majority_idx) == Some(self.current_term)
        {
            self.commit_index = majority_idx;
            self.apply_committed();
        }
    }
}

impl Raft {
    #[doc(hidden)]
    pub fn __suppress_deadcode(&mut self) {
        let _ = self.start(&0);
        let _ = self.cond_install_snapshot(0, 0, &[]);
        self.snapshot(0, &[]);
        let _ = self.send_request_vote(0, Default::default());
        let _ = self.send_append_entries(0, Default::default());
        let _ = self.send_install_snapshot(0, Default::default());
        self.persist();
        let _ = &self.state;
        let _ = &self.me;
        let _ = &self.persister;
        let _ = &self.peers;
    }
}

#[derive(Clone)]
pub struct Node {
    raft: Arc<Mutex<Raft>>,
    killed: Arc<AtomicBool>,
}

impl Node {
    pub fn new(raft: Raft) -> Node {
        let killed = raft.killed.clone();
        let node = Node {
            raft: Arc::new(Mutex::new(raft)),
            killed,
        };
        node.start_ticker();
        node
    }

    fn start_ticker(&self) {
        let raft = self.raft.clone();
        let killed = self.killed.clone();
        std::thread::spawn(move || {
            while !killed.load(Ordering::SeqCst) {
                std::thread::sleep(TICK_INTERVAL);
                if killed.load(Ordering::SeqCst) {
                    break;
                }
                let need_election;
                let need_heartbeat;
                {
                    let rf = raft.lock().unwrap();
                    need_election = (rf.role == Role::Follower || rf.role == Role::Candidate)
                        && rf.last_heartbeat.elapsed() >= rf.election_timeout;
                    need_heartbeat =
                        rf.role == Role::Leader && rf.last_heartbeat.elapsed() >= HEARTBEAT_INTERVAL;
                }
                if need_election {
                    Node::do_election(&raft);
                }
                if need_heartbeat {
                    Node::do_heartbeat(&raft);
                }
            }
        });
    }

    fn do_election(raft: &Arc<Mutex<Raft>>) {
        let (me, term, last_log_index, last_log_term, peer_count, receivers);
        {
            let mut rf = raft.lock().unwrap();
            rf.become_candidate();
            rf.persist();
            me = rf.me;
            term = rf.current_term;
            last_log_index = rf.last_log_index();
            last_log_term = rf.last_log_term();
            peer_count = rf.peers.len();
            let args = RequestVoteArgs {
                term,
                candidate_id: me as u64,
                last_log_index,
                last_log_term,
            };
            let mut rxs = Vec::new();
            for i in 0..peer_count {
                if i == me {
                    continue;
                }
                rxs.push(rf.send_request_vote(i, args.clone()));
            }
            receivers = rxs;
        }
        let votes = Arc::new(Mutex::new(1u64));
        let majority = (peer_count as u64) / 2 + 1;
        for rx in receivers {
            let raft_clone = raft.clone();
            let votes = votes.clone();
            std::thread::spawn(move || {
                if let Ok(Ok(reply)) = rx.recv() {
                    let mut rf = raft_clone.lock().unwrap();
                    if rf.current_term != term || rf.role != Role::Candidate {
                        return;
                    }
                    if reply.term > rf.current_term {
                        rf.become_follower(reply.term);
                        rf.persist();
                        return;
                    }
                    if reply.vote_granted {
                        let mut v = votes.lock().unwrap();
                        *v += 1;
                        if *v >= majority {
                            rf.become_leader();
                            drop(rf);
                            Node::do_heartbeat(&raft_clone);
                        }
                    }
                }
            });
        }
    }

    fn do_heartbeat(raft: &Arc<Mutex<Raft>>) {
        let (me, peer_count);
        {
            let mut rf = raft.lock().unwrap();
            if rf.role != Role::Leader {
                return;
            }
            rf.last_heartbeat = Instant::now();
            me = rf.me;
            peer_count = rf.peers.len();
        }
        for i in 0..peer_count {
            if i == me {
                continue;
            }
            Node::replicate_to(raft, i);
        }
    }

    fn replicate_to(raft: &Arc<Mutex<Raft>>, peer_id: usize) {
        enum Rpc {
            Append {
                term: u64,
                sent_last_index: u64,
                rx: Receiver<Result<AppendEntriesReply>>,
            },
            Snapshot {
                term: u64,
                snap_index: u64,
                rx: Receiver<Result<InstallSnapshotReply>>,
            },
        }

        let rpc = {
            let rf = raft.lock().unwrap();
            if rf.role != Role::Leader {
                return;
            }
            let term = rf.current_term;
            let next = rf.next_index[peer_id];
            if next <= rf.first_log_index() {
                let args = InstallSnapshotArgs {
                    term,
                    leader_id: rf.me as u64,
                    last_included_index: rf.last_included_index,
                    last_included_term: rf.last_included_term,
                    data: rf.persister.snapshot(),
                };
                Rpc::Snapshot {
                    term,
                    snap_index: rf.last_included_index,
                    rx: rf.send_install_snapshot(peer_id, args),
                }
            } else {
                let prev_log_index = next - 1;
                let prev_log_term = rf.entry_term(prev_log_index).unwrap_or(0);
                let entries: Vec<Entry> = if let Some(start) = rf.to_log_pos(next) {
                    rf.log[start..].to_vec()
                } else {
                    vec![]
                };
                let sent_last_index = prev_log_index + entries.len() as u64;
                let args = AppendEntriesArgs {
                    term,
                    leader_id: rf.me as u64,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit: rf.commit_index,
                };
                Rpc::Append {
                    term,
                    sent_last_index,
                    rx: rf.send_append_entries(peer_id, args),
                }
            }
        };

        let raft_clone = raft.clone();
        std::thread::spawn(move || match rpc {
            Rpc::Snapshot {
                term,
                snap_index,
                rx,
            } => {
                if let Ok(Ok(reply)) = rx.recv() {
                    let mut rf = raft_clone.lock().unwrap();
                    if rf.current_term != term || rf.role != Role::Leader {
                        return;
                    }
                    if reply.term > rf.current_term {
                        rf.become_follower(reply.term);
                        rf.persist();
                        return;
                    }
                    if rf.next_index[peer_id] <= snap_index {
                        rf.next_index[peer_id] = snap_index + 1;
                    }
                    if rf.match_index[peer_id] < snap_index {
                        rf.match_index[peer_id] = snap_index;
                    }
                }
            }
            Rpc::Append {
                term,
                sent_last_index,
                rx,
            } => {
                if let Ok(Ok(reply)) = rx.recv() {
                    let mut rf = raft_clone.lock().unwrap();
                    if rf.current_term != term || rf.role != Role::Leader {
                        return;
                    }
                    if reply.term > rf.current_term {
                        rf.become_follower(reply.term);
                        rf.persist();
                        return;
                    }
                    if reply.success {
                        if sent_last_index >= rf.next_index[peer_id] {
                            rf.next_index[peer_id] = sent_last_index + 1;
                            rf.match_index[peer_id] = sent_last_index;
                        }
                        rf.advance_commit_index();
                    } else if reply.conflict_term > 0 {
                        let mut found = None;
                        let mut idx = rf.last_log_index();
                        while idx > rf.first_log_index() {
                            if rf.entry_term(idx) == Some(reply.conflict_term) {
                                found = Some(idx);
                                break;
                            }
                            idx -= 1;
                        }
                        if let Some(i) = found {
                            rf.next_index[peer_id] = i + 1;
                        } else {
                            rf.next_index[peer_id] = cmp::max(reply.conflict_index, 1);
                        }
                    } else if reply.conflict_index > 0 {
                        rf.next_index[peer_id] = cmp::max(reply.conflict_index, 1);
                    } else if rf.next_index[peer_id] > rf.first_log_index() + 1 {
                        rf.next_index[peer_id] -= 1;
                    }
                }
            }
        });
    }

    pub fn start<M>(&self, command: &M) -> Result<(u64, u64)>
    where
        M: labcodec::Message,
    {
        let mut rf = self.raft.lock().unwrap();
        if rf.role != Role::Leader {
            return Err(Error::NotLeader);
        }
        let mut buf = vec![];
        labcodec::encode(command, &mut buf).map_err(Error::Encode)?;
        let t = rf.current_term;
        rf.log.push(Entry { term: t, data: buf });
        let index = rf.last_log_index();
        let term = rf.current_term;
        let me = rf.me;
        rf.match_index[me] = index;
        rf.persist();
        let n = rf.peers.len();
        drop(rf);
        for i in 0..n {
            if i == me {
                continue;
            }
            Node::replicate_to(&self.raft, i);
        }
        Ok((index, term))
    }

    pub fn term(&self) -> u64 {
        self.raft.lock().unwrap().current_term
    }

    pub fn is_leader(&self) -> bool {
        self.raft.lock().unwrap().role == Role::Leader
    }

    pub fn get_state(&self) -> State {
        let rf = self.raft.lock().unwrap();
        State {
            term: rf.current_term,
            is_leader: rf.role == Role::Leader,
        }
    }

    pub fn kill(&self) {
        self.killed.store(true, Ordering::SeqCst);
    }

    pub fn cond_install_snapshot(&self, t: u64, i: u64, s: &[u8]) -> bool {
        self.raft.lock().unwrap().cond_install_snapshot(t, i, s)
    }

    pub fn snapshot(&self, index: u64, snapshot: &[u8]) {
        self.raft.lock().unwrap().snapshot(index, snapshot);
    }

    pub fn raft_state_size(&self) -> usize {
        self.raft.lock().unwrap().persister.raft_state().len()
    }
}

#[async_trait::async_trait]
impl RaftService for Node {
    async fn request_vote(&self, args: RequestVoteArgs) -> labrpc::Result<RequestVoteReply> {
        let mut rf = self.raft.lock().unwrap();
        let mut reply = RequestVoteReply {
            term: rf.current_term,
            vote_granted: false,
        };
        if args.term < rf.current_term {
            return Ok(reply);
        }
        if args.term > rf.current_term {
            rf.become_follower(args.term);
        }
        reply.term = rf.current_term;
        let can_vote = rf.voted_for.is_none() || rf.voted_for == Some(args.candidate_id);
        let up_to_date = args.last_log_term > rf.last_log_term()
            || (args.last_log_term == rf.last_log_term() && args.last_log_index >= rf.last_log_index());
        if can_vote && up_to_date {
            rf.voted_for = Some(args.candidate_id);
            rf.reset_election_timer();
            reply.vote_granted = true;
        }
        rf.persist();
        Ok(reply)
    }

    async fn append_entries(&self, args: AppendEntriesArgs) -> labrpc::Result<AppendEntriesReply> {
        let mut rf = self.raft.lock().unwrap();
        let mut reply = AppendEntriesReply {
            term: rf.current_term,
            success: false,
            conflict_index: 0,
            conflict_term: 0,
        };
        if args.term < rf.current_term {
            return Ok(reply);
        }
        if args.term > rf.current_term || rf.role != Role::Follower {
            rf.become_follower(args.term);
        }
        rf.reset_election_timer();
        reply.term = rf.current_term;

        if args.prev_log_index < rf.first_log_index() {
            reply.conflict_index = rf.first_log_index() + 1;
            return Ok(reply);
        }
        if args.prev_log_index > rf.last_log_index() {
            reply.conflict_index = rf.last_log_index() + 1;
            return Ok(reply);
        }
        if rf.entry_term(args.prev_log_index) != Some(args.prev_log_term) {
            let conflict_term = rf.entry_term(args.prev_log_index).unwrap_or(0);
            reply.conflict_term = conflict_term;
            let mut idx = args.prev_log_index;
            while idx > rf.first_log_index() && rf.entry_term(idx - 1) == Some(conflict_term) {
                idx -= 1;
            }
            reply.conflict_index = idx;
            return Ok(reply);
        }

        let mut changed = false;
        for (i, entry) in args.entries.iter().enumerate() {
            let idx = args.prev_log_index + 1 + i as u64;
            if idx <= rf.first_log_index() {
                continue;
            }
            if let Some(pos) = rf.to_log_pos(idx) {
                if rf.log[pos].term != entry.term {
                    rf.log.truncate(pos);
                    rf.log.push(entry.clone());
                    for rest in args.entries.iter().skip(i + 1) {
                        rf.log.push(rest.clone());
                    }
                    changed = true;
                    break;
                }
            } else {
                rf.log.push(entry.clone());
                changed = true;
            }
        }

        if args.leader_commit > rf.commit_index {
            rf.commit_index = cmp::min(args.leader_commit, rf.last_log_index());
            rf.apply_committed();
        }
        reply.success = true;
        if changed || args.leader_commit > rf.commit_index {
            rf.persist();
        } else {
            rf.persist();
        }
        Ok(reply)
    }

    async fn install_snapshot(&self, args: InstallSnapshotArgs) -> labrpc::Result<InstallSnapshotReply> {
        let mut rf = self.raft.lock().unwrap();
        if args.term < rf.current_term {
            return Ok(InstallSnapshotReply {
                term: rf.current_term,
            });
        }
        if args.term > rf.current_term || rf.role != Role::Follower {
            rf.become_follower(args.term);
        }
        rf.reset_election_timer();
        let reply = InstallSnapshotReply {
            term: rf.current_term,
        };
        if args.last_included_index > rf.last_included_index
            && args.last_included_index > rf.commit_index
        {
            let _ = rf.apply_ch.unbounded_send(ApplyMsg::Snapshot {
                data: args.data.clone(),
                term: args.last_included_term,
                index: args.last_included_index,
            });
        }
        rf.persist();
        Ok(reply)
    }
}
