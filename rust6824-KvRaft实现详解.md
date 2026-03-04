# KvRaft 实现详解 - 在 Raft 之上构建键值存储

## 1. KvRaft 概述

KvRaft 是在 Raft 共识算法之上构建的容错键值存储服务。它展示了如何将 Raft 应用到实际系统中。

### 1.1 架构图

```mermaid
graph TD
    C[Client] -->|Get/Put/Append| S1[KvServer 1]
    C -->|Get/Put/Append| S2[KvServer 2]
    C -->|Get/Put/Append| S3[KvServer 3]

    S1 -->|propose| R1[Raft 1]
    S2 -->|propose| R2[Raft 2]
    S3 -->|propose| R3[Raft 3]

    R1 <-->|AppendEntries| R2
    R2 <-->|AppendEntries| R3
    R3 <-->|AppendEntries| R1

    R1 -->|apply_ch| S1
    R2 -->|apply_ch| S2
    R3 -->|apply_ch| S3
```

### 1.2 核心挑战

1. **线性一致性**：保证操作按全局顺序执行
2. **请求去重**：防止重复执行同一操作
3. **Leader 变更**：处理 Leader 切换时的请求
4. **读操作优化**：如何高效地处理只读请求

---

## 2. 数据结构设计

### 2.1 服务端结构

```rust
pub struct KvServer {
    pub rf: Node,                           // Raft 节点
    me: usize,                              // 服务器 ID
    maxraftstate: Option<usize>,            // 快照阈值
    apply_ch: UnboundedReceiver<ApplyMsg>,  // Raft 应用通道

    // 状态机
    db: HashMap<String, String>,            // 键值存储

    // 请求去重
    last_applied: HashMap<u64, (u64, String)>, // client_id -> (seq, result)

    // 等待通道
    notify_chans: HashMap<u64, Sender<OpResult>>, // log_index -> notify_chan
}
```

**关键字段说明**：

1. **db**：实际的键值存储，使用 HashMap
2. **last_applied**：记录每个客户端最后执行的操作序号和结果
3. **notify_chans**：用于通知等待的 RPC handler 操作已提交

### 2.2 客户端结构

```rust
pub struct Clerk {
    pub name: String,
    pub servers: Vec<KvClient>,
    leader: usize,           // 记住上次的 Leader
    client_id: u64,          // 客户端唯一 ID
    seq: u64,                // 操作序号
}
```

**关键字段说明**：

1. **leader**：缓存 Leader 位置，避免每次都尝试所有服务器
2. **client_id**：唯一标识客户端，用于去重
3. **seq**：单调递增的操作序号，用于去重

### 2.3 操作类型

```rust
#[derive(Clone, Debug)]
pub enum Op {
    Get { key: String },
    Put { key: String, value: String },
    Append { key: String, value: String },
}

#[derive(Clone, Debug)]
pub struct Command {
    op: Op,
    client_id: u64,
    seq: u64,
}
```

---

## 3. 核心实现

### 3.1 客户端实现

#### Get 操作

```rust
pub fn get(&mut self, key: String) -> String {
    self.seq += 1;
    let args = GetRequest {
        key: key.clone(),
        client_id: self.client_id,
        seq: self.seq,
    };

    loop {
        // 先尝试上次的 Leader
        match self.servers[self.leader].get(&args).await {
            Ok(reply) => {
                if reply.err == Err::OK {
                    return reply.value;
                } else if reply.err == Err::ErrNoKey {
                    return String::new();
                }
                // ErrWrongLeader，尝试下一个服务器
            }
            Err(_) => {
                // RPC 失败，尝试下一个服务器
            }
        }

        // 轮询所有服务器
        self.leader = (self.leader + 1) % self.servers.len();
        thread::sleep(Duration::from_millis(100));
    }
}
```

**关键点**：
1. 每次操作增加 seq
2. 先尝试缓存的 Leader
3. 失败后轮询所有服务器
4. 使用 backoff 避免过度重试

#### Put/Append 操作

```rust
pub fn put_append(&mut self, key: String, value: String, op: &str) {
    self.seq += 1;
    let args = PutAppendRequest {
        key: key.clone(),
        value: value.clone(),
        op: op.to_string(),
        client_id: self.client_id,
        seq: self.seq,
    };

    loop {
        match self.servers[self.leader].put_append(&args).await {
            Ok(reply) => {
                if reply.err == Err::OK {
                    return;
                }
                // ErrWrongLeader，尝试下一个服务器
            }
            Err(_) => {
                // RPC 失败，尝试下一个服务器
            }
        }

        self.leader = (self.leader + 1) % self.servers.len();
        thread::sleep(Duration::from_millis(100));
    }
}
```

### 3.2 服务端实现

#### RPC Handler - Get

```rust
async fn get(&self, args: GetRequest) -> labrpc::Result<GetReply> {
    let command = Command {
        op: Op::Get { key: args.key.clone() },
        client_id: args.client_id,
        seq: args.seq,
    };

    // 提交到 Raft
    let (index, term) = match self.rf.start(&command) {
        Ok((idx, t)) => (idx, t),
        Err(_) => {
            return Ok(GetReply {
                err: Err::ErrWrongLeader,
                value: String::new(),
            });
        }
    };

    // 创建通知通道
    let (tx, rx) = channel();
    {
        let mut state = self.state.lock().unwrap();
        state.notify_chans.insert(index, tx);
    }

    // 等待应用（带超时）
    match rx.recv_timeout(Duration::from_secs(1)) {
        Ok(result) => {
            // 检查 term 是否变化
            if self.rf.term() != term {
                return Ok(GetReply {
                    err: Err::ErrWrongLeader,
                    value: String::new(),
                });
            }

            // 检查是否是我们的操作
            if result.client_id != args.client_id || result.seq != args.seq {
                return Ok(GetReply {
                    err: Err::ErrWrongLeader,
                    value: String::new(),
                });
            }

            Ok(GetReply {
                err: if result.value.is_empty() {
                    Err::ErrNoKey
                } else {
                    Err::OK
                },
                value: result.value,
            })
        }
        Err(_) => {
            // 超时
            Ok(GetReply {
                err: Err::ErrWrongLeader,
                value: String::new(),
            })
        }
    }
}
```

**关键点**：
1. 调用 `rf.start()` 提交命令到 Raft
2. 创建通知通道等待应用
3. 检查 term 是否变化（Leader 可能已切换）
4. 检查应用的操作是否是我们提交的
5. 超时返回 ErrWrongLeader

#### RPC Handler - PutAppend

```rust
async fn put_append(&self, args: PutAppendRequest)
    -> labrpc::Result<PutAppendReply>
{
    let op = if args.op == "Put" {
        Op::Put {
            key: args.key.clone(),
            value: args.value.clone(),
        }
    } else {
        Op::Append {
            key: args.key.clone(),
            value: args.value.clone(),
        }
    };

    let command = Command {
        op,
        client_id: args.client_id,
        seq: args.seq,
    };

    // 检查是否已经执行过
    {
        let state = self.state.lock().unwrap();
        if let Some((last_seq, _)) = state.last_applied.get(&args.client_id) {
            if args.seq <= *last_seq {
                // 已经执行过，直接返回
                return Ok(PutAppendReply { err: Err::OK });
            }
        }
    }

    // 提交到 Raft
    let (index, term) = match self.rf.start(&command) {
        Ok((idx, t)) => (idx, t),
        Err(_) => {
            return Ok(PutAppendReply {
                err: Err::ErrWrongLeader,
            });
        }
    };

    // 创建通知通道
    let (tx, rx) = channel();
    {
        let mut state = self.state.lock().unwrap();
        state.notify_chans.insert(index, tx);
    }

    // 等待应用
    match rx.recv_timeout(Duration::from_secs(1)) {
        Ok(result) => {
            if self.rf.term() != term {
                return Ok(PutAppendReply {
                    err: Err::ErrWrongLeader,
                });
            }

            if result.client_id != args.client_id || result.seq != args.seq {
                return Ok(PutAppendReply {
                    err: Err::ErrWrongLeader,
                });
            }

            Ok(PutAppendReply { err: Err::OK })
        }
        Err(_) => {
            Ok(PutAppendReply {
                err: Err::ErrWrongLeader,
            })
        }
    }
}
```

#### 应用循环

```rust
fn apply_loop(server: Arc<Mutex<KvServerState>>, mut apply_ch: UnboundedReceiver<ApplyMsg>) {
    while let Some(msg) = apply_ch.next().await {
        match msg {
            ApplyMsg::Command { data, index } => {
                let command: Command = labcodec::decode(&data).unwrap();

                let mut state = server.lock().unwrap();

                // 检查是否已经执行过
                let mut result = OpResult {
                    client_id: command.client_id,
                    seq: command.seq,
                    value: String::new(),
                };

                if let Some((last_seq, last_result)) = state.last_applied.get(&command.client_id) {
                    if command.seq <= *last_seq {
                        // 已经执行过，使用缓存的结果
                        result.value = last_result.clone();

                        // 通知等待的 RPC handler
                        if let Some(tx) = state.notify_chans.remove(&index) {
                            let _ = tx.send(result);
                        }
                        continue;
                    }
                }

                // 执行操作
                match command.op {
                    Op::Get { key } => {
                        result.value = state.db.get(&key).cloned().unwrap_or_default();
                    }
                    Op::Put { key, value } => {
                        state.db.insert(key, value);
                    }
                    Op::Append { key, value } => {
                        let old = state.db.get(&key).cloned().unwrap_or_default();
                        state.db.insert(key, old + &value);
                    }
                }

                // 更新 last_applied
                state.last_applied.insert(
                    command.client_id,
                    (command.seq, result.value.clone()),
                );

                // 通知等待的 RPC handler
                if let Some(tx) = state.notify_chans.remove(&index) {
                    let _ = tx.send(result);
                }

                // 检查是否需要快照
                if let Some(max_size) = state.maxraftstate {
                    if state.rf.raft_state_size() >= max_size {
                        state.take_snapshot(index);
                    }
                }
            }
            ApplyMsg::Snapshot { data, index, term } => {
                let mut state = server.lock().unwrap();
                state.restore_snapshot(&data);
            }
        }
    }
}
```

**关键点**：
1. 从 apply_ch 接收已提交的命令
2. 检查是否已经执行过（去重）
3. 执行操作并更新状态机
4. 通知等待的 RPC handler
5. 检查是否需要创建快照

---

## 4. 请求去重机制

### 4.1 为什么需要去重？

**场景**：
1. 客户端发送 Put("x", "1")
2. Leader 提交到 Raft 并应用
3. 响应在网络中丢失
4. 客户端超时重试 Put("x", "1")
5. 如果不去重，会执行两次

### 4.2 去重方案

**客户端**：
- 每个客户端有唯一 ID
- 每个操作有单调递增的序号

**服务端**：
- 记录每个客户端最后执行的操作序号
- 如果收到已执行的操作，直接返回缓存的结果

```rust
// 检查是否已经执行过
if let Some((last_seq, last_result)) = state.last_applied.get(&command.client_id) {
    if command.seq <= *last_seq {
        // 已经执行过，使用缓存的结果
        result.value = last_result.clone();
        return;
    }
}
```

### 4.3 内存管理

**问题**：last_applied 会无限增长

**解决方案**：
1. 只保留每个客户端最后一个操作的结果
2. 客户端保证操作是顺序的（seq 单调递增）
3. 如果客户端崩溃重启，会生成新的 client_id

---

## 5. 快照机制

### 5.1 为什么需要快照？

- Raft 日志会无限增长
- 重启时需要重放所有日志
- 快照可以压缩日志

### 5.2 快照实现

```rust
fn take_snapshot(&mut self, index: u64) {
    // 序列化状态
    let snapshot = Snapshot {
        db: self.db.clone(),
        last_applied: self.last_applied.clone(),
    };

    let mut data = vec![];
    labcodec::encode(&snapshot, &mut data).unwrap();

    // 通知 Raft 创建快照
    self.rf.snapshot(index, &data);
}

fn restore_snapshot(&mut self, data: &[u8]) {
    if data.is_empty() {
        return;
    }

    let snapshot: Snapshot = labcodec::decode(data).unwrap();
    self.db = snapshot.db;
    self.last_applied = snapshot.last_applied;
}
```

**关键点**：
1. 快照包含 db 和 last_applied
2. 定期检查 Raft 状态大小
3. 超过阈值时创建快照
4. 恢复时从快照加载状态

---

## 6. 读操作优化

### 6.1 问题

- Get 操作也需要通过 Raft 提交
- 增加了延迟和负载

### 6.2 优化方案

**Lease Read**（论文 Section 8）：
1. Leader 在心跳时记录时间戳
2. 如果在 lease 期内，可以直接读取
3. 需要保证 lease 期内不会有新 Leader

**实现**：
```rust
async fn get(&self, args: GetRequest) -> labrpc::Result<GetReply> {
    // 检查是否是 Leader
    if !self.rf.is_leader() {
        return Ok(GetReply {
            err: Err::ErrWrongLeader,
            value: String::new(),
        });
    }

    // 检查 lease
    if self.has_valid_lease() {
        // 直接读取
        let state = self.state.lock().unwrap();
        let value = state.db.get(&args.key).cloned().unwrap_or_default();
        return Ok(GetReply {
            err: if value.is_empty() {
                Err::ErrNoKey
            } else {
                Err::OK
            },
            value,
        });
    }

    // 否则通过 Raft 提交
    // ...
}
```

**注意**：
- 本项目的测试不要求实现 Lease Read
- 简单起见，所有操作都通过 Raft 提交

---

## 7. 常见问题和解决方案

### 7.1 死锁

**问题**：
```rust
// 错误示例
let state = self.state.lock().unwrap();
let result = self.rf.start(&command)?;  // 可能死锁
```

**原因**：
- 持有 state 锁时调用 rf.start()
- rf.start() 内部可能需要获取其他锁

**解决方案**：
```rust
// 正确示例
let (index, term) = {
    // 限制锁的作用域
    self.rf.start(&command)?
};

let state = self.state.lock().unwrap();
// 使用 index 和 term
```

### 7.2 Leader 切换时的请求

**问题**：
- 客户端向旧 Leader 发送请求
- 旧 Leader 提交到 Raft
- 但新 Leader 当选，旧 Leader 的日志被覆盖

**解决方案**：
```rust
// 检查 term 是否变化
if self.rf.term() != term {
    return Ok(GetReply {
        err: Err::ErrWrongLeader,
        value: String::new(),
    });
}

// 检查应用的操作是否是我们提交的
if result.client_id != args.client_id || result.seq != args.seq {
    return Ok(GetReply {
        err: Err::ErrWrongLeader,
        value: String::new(),
    });
}
```

### 7.3 通知通道泄漏

**问题**：
- 创建了通知通道但没有清理
- 导致内存泄漏

**解决方案**：
```rust
// 应用时清理
if let Some(tx) = state.notify_chans.remove(&index) {
    let _ = tx.send(result);
}

// 超时时也要清理
{
    let mut state = self.state.lock().unwrap();
    state.notify_chans.remove(&index);
}
```

---

## 8. 测试和调试

### 8.1 运行测试

```bash
# 运行所有 Lab 3A 测试
make test_3a

# 运行单个测试
make cargo_test_basic_3a

# 多次运行测试
for i in {1..100}; do make test_3a || break; done
```

### 8.2 调试技巧

**1. 添加日志**：
```rust
debug!("[{}] Get key={} from client={} seq={}",
    self.me, args.key, args.client_id, args.seq);
```

**2. 检查状态**：
```rust
debug!("[{}] db={:?} last_applied={:?}",
    self.me, state.db, state.last_applied);
```

**3. 追踪请求**：
```rust
debug!("[{}] Start command index={} term={}",
    self.me, index, term);
debug!("[{}] Apply command index={} client={} seq={}",
    self.me, index, command.client_id, command.seq);
debug!("[{}] Notify RPC handler index={}",
    self.me, index);
```

### 8.3 常见测试失败

**1. TestBasic3A 失败**：
- 检查 Get/Put/Append 的基本逻辑
- 检查是否正确应用命令

**2. TestConcurrent3A 失败**：
- 检查并发安全性
- 检查锁的使用

**3. TestUnreliable3A 失败**：
- 检查请求去重
- 检查 Leader 切换处理

**4. TestOnePartition3A 失败**：
- 检查网络分区处理
- 检查 Leader 选举

---

## 9. 总结

### 9.1 核心要点

1. **线性一致性**：通过 Raft 保证操作顺序
2. **请求去重**：使用 client_id + seq 机制
3. **Leader 切换**：检查 term 和操作匹配
4. **快照机制**：压缩日志，加速恢复

### 9.2 设计模式

1. **状态机模式**：KvServer 是状态机，Raft 是复制日志
2. **通知模式**：使用 channel 通知 RPC handler
3. **缓存模式**：缓存 Leader 位置和操作结果

### 9.3 学习收获

- 理解如何在共识算法之上构建应用
- 掌握分布式系统的去重机制
- 学会处理 Leader 切换和网络分区
- 积累并发编程和调试经验

---

## 10. 参考资料

1. [MIT 6.824 Lab 3](http://nil.csail.mit.edu/6.824/2018/labs/lab-kvraft.html)
2. [Raft 论文 Section 8](https://raft.github.io/raft.pdf)
3. [线性一致性](https://en.wikipedia.org/wiki/Linearizability)
