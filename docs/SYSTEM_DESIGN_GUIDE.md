# System Design Guide: Building a Scalable Chat Service from Scratch

## How to Use This Guide

This document is structured bottom-up: from raw bytes on a wire to millions of concurrent users. Each section maps directly to code in our RustChat project or explains what we'd build next. By the end, you should be able to whiteboard the entire system — from `socket.accept()` to global message delivery — and justify every decision.

---

## Table of Contents

1. [Layer 0: Why Rust?](#layer-0-why-rust)
2. [Layer 1: Networking Fundamentals](#layer-1-networking-fundamentals)
3. [Layer 2: Concurrency Models](#layer-2-concurrency-models)
4. [Layer 3: Protocol Design](#layer-3-protocol-design)
5. [Layer 4: Application Architecture](#layer-4-application-architecture)
6. [Layer 5: State Management & Persistence](#layer-5-state-management--persistence)
7. [Layer 6: Scaling a Single Server](#layer-6-scaling-a-single-server)
8. [Layer 7: Distributed Systems — Multi-Server](#layer-7-distributed-systems--multi-server)
9. [Layer 8: File Sharing & Media](#layer-8-file-sharing--media)
10. [Layer 9: Security & Authentication](#layer-9-security--authentication)
11. [Layer 10: Real-World Architectures](#layer-10-real-world-architectures)
12. [Layer 11: Observability & Operations](#layer-11-observability--operations)
13. [Our RustChat — Decision Map](#our-rustchat--decision-map)

---

## Layer 0: Why Rust?

### The Language Selection Problem

A chat server's workload is:
- **I/O bound**: 99% of time is waiting on network reads/writes
- **Concurrency heavy**: thousands of simultaneous connections, each with independent state
- **Memory sensitive**: each connection holds buffers, channels, metadata — at scale, every byte per connection × 1M connections = GB of RAM
- **Latency critical**: users expect <100ms message delivery

What languages could we choose?

| Language | Strengths | Weaknesses for Chat |
|----------|-----------|-------------------|
| **Go** | Goroutines (cheap concurrency), fast compilation, simple | GC pauses (unpredictable latency spikes), no zero-cost abstractions, error handling is verbose |
| **Java** | Mature ecosystem, Project Loom (virtual threads) | JVM startup overhead, GC tuning is a career, high base memory per process (~200MB+) |
| **C++** | Maximum performance, zero overhead | Memory safety nightmare (use-after-free, buffer overflows), undefined behavior, no standard async runtime |
| **Node.js** | Massive ecosystem, event-loop natually fits I/O | Single-threaded (can't use multiple cores without clustering), weak type system, callback complexity |
| **Python** | Rapid development, huge ecosystem | GIL prevents true parallelism, 10-100x slower than compiled languages, asyncio is bolted-on |
| **Rust** | Zero-cost abstractions, no GC, memory safety at compile time, fearless concurrency | Steep learning curve, slower compilation, smaller ecosystem |

### Why Rust Wins for This Workload

**1. No Garbage Collector = Predictable Latency**
```
Go/Java GC pause:     ───────────█████─────────────────█████████───────
Rust (no GC):         ─────────────────────────────────────────────────
                                  ↑                    ↑
                          Latency spikes         Users notice
```

WhatsApp's Erlang server famously tuned GC to minimize pauses. With Rust, there's nothing to tune — memory is freed deterministically when values go out of scope. Every message delivery takes the same time, whether you have 10 users or 10 million.

**2. Ownership System = Fearless Concurrency**

Our server has multiple locks (`rooms`, `connections`). In C++, deadlocks and data races are runtime bugs you discover in production at 3 AM. In Rust, the compiler prevents:
- Data races (two threads mutating the same data) — caught at compile time
- Use-after-free — ownership system makes this impossible
- Dangling references — borrow checker enforces lifetimes

```rust
// This WON'T COMPILE in Rust — compiler catches the race condition:
let mut data = vec![1, 2, 3];
std::thread::spawn(|| data.push(4));  // ERROR: closure captures `data` mutably
println!("{:?}", data);                // ERROR: can't read while another thread may write
```

**3. Zero-Cost Abstractions**

Our `async/await` compiles to a state machine — no heap allocation per future, no runtime overhead. Go's goroutines are cheap but NOT free (each gets a stack that grows/shrinks). Rust's `Future` is a zero-sized state machine until it actually needs to save state.

```
Per-connection memory overhead:
  Go goroutine:    ~8 KB initial stack (grows to MBs)
  Java thread:     ~512 KB - 1 MB stack
  Rust tokio task: ~256 bytes (just the Future state machine)
  
  At 1M connections:
  Go:   ~8 GB just for goroutine stacks
  Java: ~512 GB (impossible, you'd use thread pools)
  Rust: ~256 MB for task state
```

**4. `tokio` — The Async Runtime**

tokio is not just "async I/O". It's a complete runtime with:
- Work-stealing thread pool (tasks automatically balance across CPU cores)
- epoll/kqueue/IOCP integration (OS-level I/O multiplexing)
- Timers, channels, synchronization primitives — all async-aware
- Zero-copy I/O where possible

**Our Decision**: Rust gives us C++-level performance with Python-level safety. For a chat server handling thousands of concurrent connections, the memory efficiency and predictable latency make it the clear choice. The learning curve investment pays for itself in production reliability.

---

## Layer 1: Networking Fundamentals

### TCP: The Foundation

Every chat message in our system travels over TCP. Understanding TCP is non-negotiable.

**Why TCP, Not UDP?**

| Property | TCP | UDP |
|----------|-----|-----|
| Delivery guarantee | Yes — retransmits lost packets | No — fire and forget |
| Ordering | Yes — bytes arrive in order | No — packets can arrive out of order |
| Connection state | Yes — both sides track sequence numbers | No — stateless |
| Flow control | Yes — receiver tells sender to slow down | No |
| When to use | Chat messages, file transfers, auth | Voice/video calls, game state, DNS |

Chat requires **reliable, ordered delivery**. If Alice sends "Hello" then "World", Bob must see them in that order, and both must arrive. TCP guarantees this. UDP would require us to implement our own reliability layer (like QUIC does) — reinventing TCP.

**The TCP Connection Lifecycle in Our Server:**

```
Client                                    Server
  |                                         |
  |  ──── SYN ─────────────────────────►    |  (OS-level 3-way handshake)
  |  ◄─── SYN-ACK ─────────────────────    |
  |  ──── ACK ─────────────────────────►    |
  |                                         |
  |        TcpListener::accept()            |  ← Our code starts here
  |                                         |
  |  ◄─── Welcome message ─────────────    |  (Phase 1: AUTH)
  |  ──── {"type":"login",...} ────────►    |
  |  ◄─── {"type":"login_success"} ────    |
  |                                         |
  |  ──── {"type":"send_message",...} ──►   |  (Phase 2: SESSION)
  |  ◄─── {"type":"room_message",...} ──    |
  |       ... (bidirectional, concurrent)   |
  |                                         |
  |  ──── FIN ─────────────────────────►    |  (Phase 3: CLEANUP)
  |  ◄─── FIN-ACK ─────────────────────    |
  |                                         |
```

**Our Implementation** (`main.rs`):
```rust
let listener = TcpListener::bind(&bind_addr).await?;
loop {
    let (socket, addr) = listener.accept().await?;  // Blocks until new connection
    tokio::spawn(async move {
        handle_connection(socket, addr, state, rate_limiter).await;
    });
}
```

This is the **Reactor Pattern**: one loop accepts connections, spawns a task for each. The OS `accept()` queue handles backpressure — if we're slow to accept, the kernel buffers incoming connections (up to `backlog` limit, typically 128-1024).

### The Split Socket Pattern

Our server splits each TCP connection into two independent halves:

```rust
let (reader, writer) = tokio::io::split(socket);
```

**Why?** A single socket has two data streams:
- **Inbound**: Client's messages to us (reader)
- **Outbound**: Our messages to client (writer)

If we used one task for both, a slow `writer.write()` (client has a bad network) would block us from reading the client's next message. By splitting:

```
┌─────────────────────────────────────┐
│ Connection Task                      │
│                                      │
│  ┌──────────┐     ┌──────────────┐  │
│  │ Reader   │     │ Writer       │  │
│  │ Task     │     │ Task         │  │
│  │          │     │              │  │
│  │ TCP ──►  │     │  ──► TCP     │  │
│  │ parse    │     │  serialize   │  │
│  │ dispatch │     │  flush       │  │
│  └────┬─────┘     └──────▲───────┘  │
│       │                  │          │
│       │    mpsc channel  │          │
│       └──────────────────┘          │
│                                      │
└─────────────────────────────────────┘
```

The `mpsc::UnboundedSender` in each `Connection` struct is how the reader (or any other task broadcasting a message) sends data to the writer without blocking.

### Backpressure and Buffering

**Critical concept**: What happens when we produce messages faster than a client can consume them?

```
Server generates messages → [mpsc channel buffer] → Writer task → [TCP send buffer] → [Network] → Client
```

We use `UnboundedSender` — the channel grows infinitely. This is a deliberate trade-off:

| Channel Type | Behavior When Full | Good For |
|---|---|---|
| `Bounded(n)` | Sender blocks (back-pressure) | When you want to slow down producers |
| `Unbounded` | Never blocks, grows forever | When blocking the sender is worse than using memory |

**Why unbounded?** If user A sends a message to a room, the broadcast loop sends to users B, C, D. If B's channel is full (bounded), the broadcast blocks — now C and D also wait. One slow client would lag EVERYONE. With unbounded channels, a slow client's channel grows, but the broadcast completes instantly for fast clients.

**The risk**: A client that never reads (zombie connection) accumulates infinite messages. **Mitigation**: Our `disconnect()` function drops the channel when the TCP connection dies, freeing all buffered messages instantly. In production, you'd add a watermark check — if channel length > 10,000, force-disconnect the client.

### What is epoll/kqueue/IOCP?

When our server has 10,000 connections, the naive approach is:
```
for each connection:
    if connection.has_data():
        process(connection)
```

This is O(n) per check — 10,000 syscalls to check 10,000 connections, even though maybe only 3 have data. **epoll** (Linux), **kqueue** (macOS), and **IOCP** (Windows) solve this:

```
OS, tell me which of these 10,000 sockets have data ready.
→ Returns: [socket_42, socket_7891, socket_3]  (only the 3 that have data)
```

This is O(1) per ready socket — the OS does the monitoring. **tokio** wraps this for us via `mio`. When we write `reader.read_line(&mut line).await`, under the hood:

1. tokio registers our socket with epoll/IOCP
2. The task yields (doesn't consume a thread)
3. When data arrives, the OS notifies tokio
4. tokio wakes our task and resumes execution

This is why one tokio runtime with 4 threads can handle 100K+ connections.

---

## Layer 2: Concurrency Models

### Thread-per-Connection (What We Don't Do)

The simplest model: one OS thread per client.

```
Thread 1: handle(client_A)   ← Each thread: ~1MB stack, OS scheduling overhead
Thread 2: handle(client_B)
Thread 3: handle(client_C)
...
Thread 10000: handle(client_N)  ← 10GB just for thread stacks
```

**Breaks at ~10K connections** — OS can't schedule that many threads efficiently. Context switching between 10K threads dominates CPU time.

### Event Loop (Node.js Model)

One thread handles ALL connections using non-blocking I/O:

```
while true:
    events = poll(all_sockets)
    for event in events:
        handle(event)  ← Must be fast! Blocks everything else
```

**Problem**: One slow handler blocks all other connections. Node.js "solves" this by making everything async/callback-based, but you can still accidentally block the event loop with CPU-intensive work.

### async/await with Work-Stealing (What We Do — tokio)

Our model combines the best of both:

```
┌────────────────────────────────────────────────────────────────┐
│ tokio Runtime                                                   │
│                                                                 │
│  Thread 1 (Core 1)    Thread 2 (Core 2)    Thread 3 (Core 3)  │
│  ┌─────────────┐     ┌─────────────┐      ┌─────────────┐    │
│  │ Task A       │     │ Task C       │      │ Task E       │    │
│  │ Task B       │     │ Task D       │      │ (idle)       │    │
│  │ (waiting)    │     │ (waiting)    │      │              │    │
│  └─────────────┘     └─────────────┘      └─────────────┘    │
│         │                                        ▲              │
│         └────── work-stealing ──────────────────┘              │
│         (Thread 3 is idle, steals Task B from Thread 1)        │
└────────────────────────────────────────────────────────────────┘
```

- **Thousands of tasks** multiplexed across **a few OS threads** (typically = CPU cores)
- When a task does `.await` (I/O), it yields — the thread picks up another task instantly
- **Work-stealing**: idle threads steal tasks from busy threads' queues — automatic load balancing
- Tasks are ~256 bytes, not ~1MB — 4000x more memory-efficient than threads

**Our code structure maps directly to this:**
```rust
#[tokio::main]  // Creates the runtime with work-stealing thread pool
async fn main() {
    loop {
        let (socket, addr) = listener.accept().await;  // Yields while waiting
        tokio::spawn(async move {                       // Spawns a lightweight task
            handle_connection(socket, addr, ...).await;  // Each connection = 1 task
        });
    }
}
```

### Lock Granularity — Why We Have 2 Separate RwLocks

```rust
pub struct ServerState {
    db: Database,                                    // sled (internal locking)
    rooms: RwLock<HashMap<String, Room>>,            // Lock #1
    connections: RwLock<HashMap<String, Connection>>, // Lock #2
}
```

**Why not one big lock?**

With ONE lock:
```
User A registering     ← WRITE lock on everything
User B listing rooms   ← BLOCKED (waiting for A's write to finish)
User C sending message ← BLOCKED
User D connecting      ← BLOCKED
```

With SEPARATE locks:
```
User A looks up in sled DB  ← sled has internal concurrency, no blocking
User B listing rooms        ← READ lock on rooms (concurrent with other reads)
User C sending message      ← READ lock on rooms + READ lock on connections
User D connecting           ← WRITE lock on connections only
```

**Operations that were serial become parallel.** This is called **lock striping** or **fine-grained locking**.

**RwLock vs Mutex:**

| | Mutex | RwLock |
|---|---|---|
| Readers | One at a time | Many simultaneously |
| Writers | One at a time | One at a time (exclusive) |
| Use when | Writes are frequent | Reads >> Writes |

In a chat server, **reads dominate**: checking room membership, looking up connections, listing rooms. Writes (new user, create room) are rare. RwLock is the clear choice.

### The Deadlock Problem

If we acquire locks in different orders across different code paths:

```
Task A: lock(rooms) → lock(connections)  // Order: rooms first
Task B: lock(connections) → lock(rooms)  // Order: connections first
```

**Deadlock**: A holds `rooms`, waits for `connections`. B holds `connections`, waits for `rooms`. Neither can proceed. Forever.

**Our solution**: We follow a strict acquisition order, OR we acquire one lock, extract the data we need, drop it, then acquire the next:

```rust
// In disconnect(): acquire connections, clone room list, DROP the lock, then work with rooms
let rooms_to_leave = {
    let conns = self.connections.read().await;
    match conns.get(username) {
        Some(conn) => conn.rooms.clone(),  // Clone and release
        None => return,
    }
};
// conns lock is dropped here
for room in &rooms_to_leave {
    let _ = self.leave_room(username, room).await;  // Acquires rooms lock independently
}
```

---

## Layer 3: Protocol Design

### Why JSON over TCP?

Our wire format: one JSON object per line, terminated by `\n`.

```
{"type":"send_message","room":"general","content":"hello"}\n
```

**Alternative protocols considered:**

| Protocol | Size | Speed | Human Readable | Browser Support |
|----------|------|-------|----------------|-----------------|
| JSON | Large (~200 bytes/msg) | Slow to parse | Yes | Native |
| MessagePack | Small (~80 bytes/msg) | 5x faster parse | No | Library |
| Protocol Buffers | Smallest (~40 bytes/msg) | 10x faster parse | No | Library + schema |
| Custom binary | Minimal | Fastest | No | Custom |
| XML | Largest | Slowest | Yes | Native |

**Why JSON wins for now:**
1. **Debuggability** — you can `telnet localhost 8080` and type JSON by hand
2. **serde** makes JSON parsing in Rust nearly as fast as binary formats
3. **Browser clients** can connect with zero additional libraries
4. **Schema evolution** — adding a field doesn't break old clients (they ignore unknowns)

**When to switch to binary:** When you're sending >100K messages/second and the JSON parsing CPU cost becomes measurable. WhatsApp uses a custom binary protocol. Discord uses ETF (Erlang Term Format) for gateway, JSON for REST API.

### Tagged Enums — Our Type-Safe Protocol

```rust
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMessage {
    Register { username: String, password: String },
    SendMessage { room: String, content: String },
    // ...
}
```

The `#[serde(tag = "type")]` attribute means serde uses the `"type"` field to determine which variant to deserialize into. This gives us:

1. **Exhaustive matching** — the compiler forces us to handle every message type
2. **Type safety** — you can't send a `SendMessage` with missing `room` field
3. **Self-documenting** — the enum IS the protocol spec
4. **Forward compatibility** — unknown `type` values return a parse error, not a crash

**Versus our v1 approach** (string slicing):
```rust
// v1 — fragile, no validation, panics on malformed input
if line.starts_with("/msg ") {
    let content = &line[5..];  // Index out of bounds if line is exactly "/msg "
}

// v2 — type-safe, validates structure, returns clean errors
match serde_json::from_str::<ClientMessage>(&line) {
    Ok(ClientMessage::SendMessage { room, content }) => { ... }
    Err(e) => send_error(e.to_string())
}
```

### Framing: How Do We Know Where One Message Ends?

TCP is a **byte stream**, not a message stream. If the client sends two messages quickly:

```
{"type":"send_message","room":"general","content":"hello"}{"type":"send_message","room":"general","content":"world"}
```

We'd read this as ONE blob. We need **framing** — a way to separate messages.

| Framing Method | How | Used By |
|---|---|---|
| **Newline-delimited** (ours) | Each message ends with `\n` | NDJSON, Redis RESP |
| **Length-prefixed** | 4 bytes of length, then payload | Protobuf, most binary protocols |
| **Delimiter** | Special byte (e.g., 0x00) marks end | STOMP, null-terminated strings |
| **HTTP-style** | Content-Length header | HTTP, WebSocket upgrade |

We use newline-delimited because:
```rust
let mut reader = BufReader::new(tcp_reader);
let mut line = String::new();
reader.read_line(&mut line).await?;  // Reads exactly one message
```

`BufReader::read_line` handles partial reads, buffering, and boundary detection for us. It reads until `\n`, which is exactly one JSON message.

**Trade-off**: Our messages can't contain literal `\n` characters. If someone types a multi-line message, the content field would break framing. **Solutions**: 
- JSON escapes newlines as `\n` (two chars: backslash + n) — serde handles this automatically ✓
- Length-prefixed framing would eliminate this concern entirely (useful for binary/file transfer)

---

## Layer 4: Application Architecture

### Separation of Concerns

Our codebase has clear layers:

```
┌─────────────────────────────────────────────────────────┐
│ main.rs         — Network I/O, connection lifecycle      │ ← Transport Layer
├─────────────────────────────────────────────────────────┤
│ protocol.rs     — Message types, serialization           │ ← Protocol Layer
├─────────────────────────────────────────────────────────┤
│ handler.rs      — Command routing, rate limiting         │ ← Application Layer
├─────────────────────────────────────────────────────────┤
│ server.rs       — State management, business logic       │ ← Domain Layer
├─────────────────────────────────────────────────────────┤
│ db.rs           — Persistent storage                     │ ← Storage Layer
├─────────────────────────────────────────────────────────┤
│ rate_limiter.rs — Cross-cutting concern                  │ ← Infrastructure
└─────────────────────────────────────────────────────────┘
```

**Why this separation matters for scaling:**

When we need WebSocket support, we add a new transport in `main.rs` — handler, server, and DB don't change.

When we switch from sled to PostgreSQL, only `db.rs` changes — everything above it is unaffected.

When we add a `/ban` command, only `handler.rs` and `server.rs` change — protocol gets a new variant, transport is unaffected.

This is the **Dependency Inversion Principle**: high-level modules (handler) don't depend on low-level details (sled). They depend on abstractions (the `Database` struct's API).

### The Handler Pattern

```rust
pub async fn handle_message(
    state: &ServerState,
    username: &str,
    msg: ClientMessage,
    tx: &mpsc::UnboundedSender<ServerMessage>,
    rate_limiter: &RateLimiter,
) {
    match msg {
        ClientMessage::SendMessage { room, content } => { ... }
        ClientMessage::JoinRoom { room } => { ... }
        ClientMessage::DirectMessage { to, content } => { ... }
        // Every possible message type is handled exhaustively
    }
}
```

This is a **Command Pattern** / **Message Router**. Benefits:
1. Adding a new command = adding an enum variant + a match arm
2. The compiler tells you if you forgot to handle a new variant
3. Rate limiting is applied uniformly at one point
4. Easy to test — construct a `ClientMessage`, call `handle_message`, check side effects

### Connection Lifecycle — State Machine

Each connection is a state machine:

```
                    ┌──────────┐
       accept() ──►│  FRESH    │
                    └────┬─────┘
                         │ Read first message
                    ┌────▼─────┐
              ┌────│  AUTH     │────┐
              │    └──────────┘    │
         Login OK           Login Failed
              │                    │
         ┌────▼─────┐        ┌────▼─────┐
         │ SESSION  │        │ CLOSED   │
         └────┬─────┘        └──────────┘
              │ EOF / Error
         ┌────▼─────┐
         │ CLEANUP  │ ← Leave rooms, remove connection, free resources
         └────┬─────┘
              │
         ┌────▼─────┐
         │ CLOSED   │
         └──────────┘
```

In our code (`main.rs: handle_connection`), this is implemented as sequential phases — no explicit state enum needed because the function's control flow IS the state machine. Each `await` point is a state transition.

---

## Layer 5: State Management & Persistence

### The Two-Tier Architecture

```
┌──────────────────────────────────────────────────────────────┐
│ HOT TIER: In-Memory (RwLock<HashMap>)                         │
│                                                               │
│  ┌─────────────────┐  ┌────────────────────────────────────┐ │
│  │ rooms            │  │ connections (ephemeral)             │ │
│  │ name → members   │  │ username → tx channel              │ │
│  └─────────────────┘  └────────────────────────────────────┘ │
│         │                                                     │
│         │ Writes go to BOTH tiers                             │
│         ▼                                                     │
│ COLD TIER: sled (On-Disk)                                     │
│                                                               │
│  ┌─────────────┐  ┌─────────────┐  ┌──────────────────────┐ │
│  │ users tree   │  │ rooms tree   │  │ messages tree         │ │
│  │ name → pass  │  │ name → meta  │  │ room:ts:user → body  │ │
│  └─────────────┘  └─────────────┘  └──────────────────────┘ │
└──────────────────────────────────────────────────────────────┘
```

**Why two tiers?**

- **Reads come from memory** — O(1) HashMap lookup, no disk I/O, no deserialization
- **Writes go to both** — memory for instant access, disk for durability
- **On restart** — memory is rebuilt from disk (rooms loaded, connections are empty)

**What sled gives us:**
- **ACID transactions** — crash mid-write? Data is consistent on restart.
- **B+ tree storage** — range queries (all messages in a room) are O(log n + k)
- **Zero-config** — no server process, no connection string, no schema migrations
- **Embedded** — the database IS the process, eliminating network latency to a DB server

### Database Key Design

Our message keys: `"room_name:timestamp_padded:sender"`

```
general:00000001708300000:alice   → {"content": "hello", ...}
general:00000001708300001:bob     → {"content": "hi!", ...}
general:00000001708300005:alice   → {"content": "how are you?", ...}
rust:00000001708300002:carol      → {"content": "love borrow checker", ...}
```

**Why this key format?**
- sled stores keys in **sorted order** (B+ tree)
- `scan_prefix("general:")` returns ALL messages for "general" room, in chronological order
- Zero-padded timestamps sort lexicographically = chronologically
- Appending sender makes keys unique even for same-timestamp messages

This is a **composite key** pattern. It's how DynamoDB, Cassandra, and Bigtable organize data. The "partition key" is the room name (determines which node stores it), and the "sort key" is the timestamp (determines order within the partition).

### What to Persist vs What to Keep Ephemeral

| Data | Persist? | Why |
|------|----------|-----|
| User accounts | Yes (sled) | Must survive restart |
| Room definitions | Yes (sled) | Rooms should be permanent |
| Messages | Yes (sled) | Chat history must survive |
| Room membership | No (memory) | Who's "in" a room = who's connected and joined — rebuilt from live connections |
| Active connections | No (memory) | TCP sockets don't survive process restart |
| Typing indicators | No (memory) | Transient UI state, sub-second relevance |
| Rate limiter buckets | No (memory) | Reset on restart is fine (even desirable) |

### CAP Theorem Preview

For a single-server system (ours), CAP doesn't apply — there's no network partition between nodes. But as soon as we scale to multiple servers, we face:

- **Consistency**: Every read sees the latest write
- **Availability**: Every request gets a response
- **Partition Tolerance**: System works despite network failures between nodes

**You can only pick 2 out of 3.** Chat services typically choose **AP** (Available + Partition-tolerant) — it's okay if Alice's message takes 500ms to reach Bob's server, as long as both servers stay responsive. This is **eventual consistency**.

---

## Layer 6: Scaling a Single Server

Before going multi-server, squeeze everything out of one machine.

### Connection Limits

A single Linux server can handle **1M+ concurrent TCP connections** with proper tuning:

```
File descriptors:  ulimit -n 1048576        (each TCP socket = 1 fd)
Port range:        net.ipv4.ip_local_port_range = 1024 65535
Memory:            Each connection uses ~10-50 KB (buffers + state)
                   1M connections × 50 KB = ~50 GB RAM
```

**Our per-connection memory budget:**
```
TCP receive buffer:     ~16 KB (tunable via SO_RCVBUF)
TCP send buffer:        ~16 KB (tunable via SO_SNDBUF)
BufReader buffer:        8 KB (tokio default)
mpsc channel:            0 bytes (until messages are queued)
Connection struct:      ~200 bytes (HashSet of room names, sender)
tokio task state:       ~256 bytes
───────────────────────────────────────
Total per connection:   ~40 KB
At 100K connections:    ~4 GB (easily fits a modern server)
```

### CPU Optimization

Our hot path for room messages:
```
Parse JSON → Check room membership → Store in sled → Broadcast to N members
```

- **JSON parsing**: serde_json does ~500 MB/s. A 200-byte message = ~0.4 μs to parse
- **Room membership check**: HashMap lookup = ~50 ns
- **sled write**: ~1-10 μs (writes to memory-mapped file + WAL)
- **Broadcast**: One `channel.send()` per member = ~50 ns each

**At 100 users per room: ~15 μs total per message**
**Theoretical throughput: ~65,000 messages/second per CPU core**

### When One Server Isn't Enough

You need multiple servers when:
1. **CPU**: Message parsing + broadcasting saturates all cores
2. **Memory**: Connection state exceeds RAM
3. **Network**: Server's NIC bandwidth is full (10 Gbps = ~1.25 GB/s)
4. **Availability**: Single point of failure — if it crashes, everyone disconnects
5. **Geography**: Users in Tokyo connecting to a server in New York = 200ms RTT

---

## Layer 7: Distributed Systems — Multi-Server

This is where chat services become real system design problems.

### The Core Challenge

User Alice is connected to Server 1. User Bob is connected to Server 2. Alice sends a message to a room both are in. How does Bob receive it?

```
Alice ──► Server 1                    Server 2 ◄── Bob
              │                           ▲
              │    How does this work?     │
              └───────────── ? ───────────┘
```

### Solution 1: Shared Message Bus (Pub/Sub)

```
Alice ──► Server 1 ──publish──► [ Redis Pub/Sub ] ──subscribe──► Server 2 ──► Bob
                                      or
                                [ Apache Kafka ]
                                      or
                                [ NATS ]
```

Every server subscribes to channels for the rooms its users are in. When a message arrives at any server, it publishes to the bus. All servers with interested users receive it.

**Redis Pub/Sub:**
- Simple, low latency (~0.1ms)
- No persistence — if a server is down during publish, it misses the message
- Good for: typing indicators, presence updates

**Apache Kafka:**
- Persistent log — messages stored for days/weeks
- Consumer groups — each server group processes each message exactly once
- High throughput (millions of messages/sec)
- Good for: chat messages that MUST be delivered even if a server restarts

**NATS:**
- Ultra-lightweight, Rust-friendly
- JetStream for persistence
- Good for: microservice communication, real-time events

### Solution 2: Consistent Hashing (WhatsApp Model)

Instead of every server knowing about every room, **assign rooms to specific servers**:

```
hash("general") % 4 = Server 2    ← ALL "general" traffic goes to Server 2
hash("rust")    % 4 = Server 0    ← ALL "rust" traffic goes to Server 0
```

**Client connects to ANY server (gateway)**. If a message is for a room on a different server, the gateway forwards it:

```
Alice ──► Gateway ──► Server 2 (owns "general") ──► broadcast to all members
                                                          │
                                                     ┌────┴────┐
                                                     ▼         ▼
                                                   Alice      Bob
                                              (via Gateway) (via Gateway)
```

**Advantages**: No pub/sub system needed, each room's state lives on exactly ONE server (no consistency issues).

**Problem**: If Server 2 dies, all rooms assigned to it go offline. **Solution**: Consistent hashing with virtual nodes + failover replicas.

### Solution 3: CRDTs (Conflict-Free Replicated Data Types)

For systems with no central coordinator. Each server applies operations locally and syncs with peers. The math guarantees convergence regardless of message ordering.

Example: A room's member set is a **G-Set** (grow-only set). "User joined room" operations from any server can be applied in any order and the result is the same.

This is advanced and used by collaborative editing tools (Google Docs) more than chat, but understanding CRDTs is key system design knowledge.

### Architecture of a Scaled Chat Service

```
                    ┌────────────────────────────────────────────┐
                    │              Load Balancer (L4)             │
                    │         (TCP-level, sticky sessions)        │
                    └────────┬───────────┬───────────┬──────────┘
                             │           │           │
                    ┌────────▼──┐  ┌─────▼─────┐  ┌─▼──────────┐
                    │ Gateway 1  │  │ Gateway 2  │  │ Gateway 3  │
                    │ (WebSocket │  │            │  │            │
                    │  + TCP)    │  │            │  │            │
                    └────┬───────┘  └─────┬─────┘  └──┬─────────┘
                         │               │            │
                    ┌────▼───────────────▼────────────▼──────────┐
                    │            Message Bus (Kafka/NATS)         │
                    └────┬───────────────┬────────────┬──────────┘
                         │               │            │
                    ┌────▼──┐      ┌─────▼─────┐  ┌──▼─────────┐
                    │Chat   │      │Chat       │  │Chat        │
                    │Server1│      │Server 2   │  │Server 3    │
                    │       │      │           │  │            │
                    └───┬───┘      └─────┬─────┘  └──┬─────────┘
                        │               │            │
                    ┌───▼───────────────▼────────────▼──────────┐
                    │         Database Cluster                    │
                    │    (PostgreSQL / Cassandra / ScyllaDB)     │
                    │                                            │
                    │  ┌──────────┐ ┌──────────┐ ┌──────────┐  │
                    │  │ Shard 1   │ │ Shard 2   │ │ Shard 3   │  │
                    │  └──────────┘ └──────────┘ └──────────┘  │
                    └────────────────────────────────────────────┘
```

### Database Choices at Scale

| Database | Type | Good For | Used By |
|----------|------|----------|---------|
| **PostgreSQL** | Relational | User accounts, room metadata, exact queries | Discord (trillions of messages) |
| **Cassandra** | Wide-column | Time-series message storage, high write throughput | Instagram DMs, Apple Messages |
| **ScyllaDB** | Wide-column (C++) | Same as Cassandra but 10x faster, lower latency | Discord (migrated from Cassandra) |
| **Redis** | In-memory KV | Session state, presence, pub/sub, caching | Almost everyone as a caching layer |
| **sled** (ours) | Embedded B+ tree | Single-node, zero-dependency | Self-hosted/local deployments |

**Message storage schema at scale (Cassandra/ScyllaDB):**
```sql
CREATE TABLE messages (
    room_id     UUID,
    bucket      TEXT,         -- "2026-02-19" (time-bucket for partitioning)
    message_id  TIMEUUID,    -- time-sorted unique ID
    sender      TEXT,
    content     TEXT,
    PRIMARY KEY ((room_id, bucket), message_id)
) WITH CLUSTERING ORDER BY (message_id DESC);
```

The `(room_id, bucket)` **partition key** distributes data across nodes. The `message_id` **clustering key** sorts messages within each partition. This is exactly our sled key design (`room:timestamp:sender`) but formalized for a distributed database.

### Message Delivery Guarantees

| Level | Meaning | Implementation |
|-------|---------|---------------|
| **At-most-once** | May lose messages | Fire and forget (UDP, our current broadcast) |
| **At-least-once** | May duplicate messages | Persist before ACK, retry on failure |
| **Exactly-once** | No loss, no duplicates | Idempotency keys + deduplication (very hard) |

Our current system is **at-most-once**: if the `channel.send()` fails (receiver dropped), the message is lost. For production:

```
Client sends message
  → Server writes to Kafka (durable)
  → Server ACKs to client ("message received")
  → Kafka delivers to all subscribers
  → Each subscriber ACKs to Kafka
  → If subscriber doesn't ACK, Kafka retries
```

WhatsApp uses **exactly-once semantics** with message IDs + server-side deduplication. Each message has a unique ID; if the server sees the same ID twice, it ignores the duplicate.

---

## Layer 8: File Sharing & Media

### The Problem with Inline File Transfer

Sending files through the same TCP message stream as chat is a terrible idea:

```
[Chat message - 200 bytes] [50MB video file] [Chat message - 200 bytes]
                                   ↑
                    Blocks ALL chat messages for ~40 seconds on 10 Mbps
```

File transfer requires a completely separate data path.

### Architecture: Upload → Store → Reference

```
┌──────────┐    1. Upload file     ┌───────────────┐    2. Store    ┌──────────┐
│  Client   │ ──────────────────► │  File Service   │ ────────────► │  Object  │
│  (sender) │                     │  (separate      │               │  Storage │
│           │ ◄────────────────── │   server/port)  │               │  (S3/    │
│           │    3. Return file_id│                  │               │  MinIO)  │
└──────────┘                      └───────────────┘               └──────────┘
     │
     │ 4. Send chat message:
     │    {"type":"send_message", "content":"Check this out",
     │     "attachment": {"file_id":"abc123", "name":"photo.jpg", "size":2048576}}
     ▼
┌──────────┐                      ┌───────────────┐
│  Chat    │    5. Broadcast      │   Recipient    │
│  Server  │ ──────────────────► │   Client       │
│          │    message with      │                │
│          │    file_id reference │ 6. Download    │
└──────────┘                      │    file by ID  │
                                  └───────┬───────┘
                                          │
                                          ▼
                                  ┌───────────────┐
                                  │  CDN / File    │
                                  │  Service       │
                                  └───────────────┘
```

**Key insight**: The chat server NEVER touches the file bytes. It only passes a reference (file_id, name, size, type). This keeps the chat path fast and lightweight.

### Upload Protocols

**1. HTTP Multipart Upload (Simple)**
```
POST /upload HTTP/1.1
Content-Type: multipart/form-data; boundary=---
Authorization: Bearer <token>

---
Content-Disposition: form-data; name="file"; filename="photo.jpg"
Content-Type: image/jpeg

<binary data>
---
```
Good for files < 100 MB. Simple, well-supported.

**2. Chunked Upload (Large files)**
```
PUT /upload/abc123/chunk/0   (bytes 0 - 5MB)
PUT /upload/abc123/chunk/1   (bytes 5MB - 10MB)
PUT /upload/abc123/chunk/2   (bytes 10MB - 15MB)
POST /upload/abc123/complete (finalize)
```
Resumable — if the connection drops, client retries only the failed chunk. WhatsApp and Telegram use this for large files/videos.

**3. Pre-signed URLs (S3 pattern)**
```
1. Client asks server: "I want to upload photo.jpg (2MB)"
2. Server generates a pre-signed S3 URL (valid for 15 minutes)
3. Client uploads DIRECTLY to S3 (server never touches the bytes)
4. Client tells chat server: "file_id=abc123 is ready"
5. Server verifies the file exists in S3, broadcasts the reference
```
This offloads all bandwidth from the chat server to the storage service. Used by Slack and Discord.

### Storage Options

| Storage | Type | Cost | Speed | Best For |
|---------|------|------|-------|----------|
| **Local filesystem** | Disk | Free | Fast | Self-hosted, small scale |
| **MinIO** | Self-hosted S3 | Free | Fast | Self-hosted, S3-compatible API |
| **AWS S3** | Cloud object store | ~$0.023/GB/month | Medium | Any scale, practically infinite |
| **Cloudflare R2** | Cloud object store | ~$0.015/GB/month, no egress fees | Medium | Cost-sensitive, global distribution |

### Thumbnail Generation & Media Processing

When someone shares an image:
1. Store the original full-size image
2. Generate thumbnails (150px, 300px, 600px) asynchronously
3. Send the thumbnail URL in the chat message — clients show the small version
4. When user taps/clicks, load the full-size image on demand

This is a **media processing pipeline**:
```
Upload → [Queue] → [Worker: resize, compress, virus scan] → [Store variants] → [Notify chat server]
```

WhatsApp compresses images to ~100KB before sending. Signal sends full resolution but end-to-end encrypts before upload.

### For Our Self-Hosted Version

A practical path to add file sharing:

```
Phase 1: Local file storage
  - Add HTTP server alongside TCP (using axum or warp)
  - POST /upload → save to ./uploads/<uuid>.<ext>
  - Return file_id in response
  - New protocol message: attachment field on SendMessage
  - GET /files/<file_id> → serve the file

Phase 2: Chunked upload for large files
  - Support range uploads
  - Progress tracking

Phase 3: Thumbnails
  - Use `image` crate to generate thumbnails on upload
  - Serve thumbnail vs full based on query param
```

---

## Layer 9: Security & Authentication

### Current State (What We Have)

```
Passwords: Stored in PLAINTEXT in sled  ← CRITICAL vulnerability
Transport: Unencrypted TCP              ← Anyone on the network can read messages
Auth:      Password sent in JSON        ← Interceptable
Sessions:  "You're logged in because your TCP connection is alive" ← No tokens
```

### What Production Requires

**1. Password Hashing — argon2**

```rust
// Never store this:
db.insert_user("alice", "mysecretpassword");

// Instead:
use argon2::{self, Config};
let salt = generate_random_salt();
let hash = argon2::hash_encoded(password.as_bytes(), &salt, &Config::default())?;
db.insert_user("alice", &hash);  // Store: "$argon2id$v=19$m=65536,t=3,p=4$..."

// Verification:
let is_valid = argon2::verify_encoded(&stored_hash, password.as_bytes())?;
```

**Why argon2 specifically?** It's deliberately slow (~100ms to hash) and memory-hard (requires 64MB RAM per hash). An attacker with a stolen database can try maybe 10 passwords/second instead of billions.

| Algorithm | Speed | Memory-Hard | Status |
|-----------|-------|-------------|--------|
| MD5 | ~10 billion/sec (GPU) | No | BROKEN — never use |
| SHA-256 | ~5 billion/sec (GPU) | No | NOT for passwords |
| bcrypt | ~30K/sec (GPU) | No | Acceptable, aging |
| argon2id | ~10/sec (per 64MB) | Yes | Current best practice |

**2. Transport Encryption — TLS**

```
Without TLS:  Client ──[plaintext JSON]──► Server
              Anyone on WiFi can read: {"password":"secret123"}

With TLS:     Client ──[encrypted bytes]──► Server
              Network sees: 0x17 0x03 0x03 0x28 0xf7 0xa1 ... (meaningless)
```

In Rust with `tokio-rustls`:
```rust
let tls_acceptor = TlsAcceptor::from(Arc::new(server_config));
let tls_stream = tls_acceptor.accept(tcp_stream).await?;
// Now use tls_stream exactly like we use tcp_stream — same API
```

**3. Authentication Tokens (JWT or Session Tokens)**

Instead of "you're authenticated because your TCP connection is the same one that sent the password," issue a token:

```
Login request → Server verifies password → Issues JWT token
                                            │
                                            ▼
                              {"token": "eyJhbGci...", "expires": 86400}

All subsequent requests include the token.
Token can be verified without database lookup (JWT contains claims + signature).
```

This enables:
- Reconnection without re-entering password
- Multiple devices per account
- Token revocation
- API access for bots/integrations

**4. End-to-End Encryption (E2EE)**

The nuclear option — even the SERVER can't read messages:

```
Alice                      Server                       Bob
  │                          │                            │
  │  Encrypt with Bob's     │                            │
  │  public key             │                            │
  │  ───[encrypted]───────► │ ───[encrypted]───────────► │
  │                          │  (server stores/forwards   │
  │                          │   but CANNOT decrypt)      │
  │                          │                            │
  │                          │                   Decrypt with
  │                          │                   Bob's private key
```

**Signal Protocol** (used by WhatsApp, Signal, Facebook Messenger):
- Double Ratchet Algorithm: New encryption key for every message
- Forward secrecy: Compromising one key doesn't reveal past messages
- Deniability: Can't prove who sent a message to a third party

For our self-hosted service, E2EE is the ultimate privacy feature — "your server physically cannot read messages."

---

## Layer 10: Real-World Architectures

### WhatsApp (~2 billion users)

```
Language:     Erlang (now augmented with C++ for media)
Protocol:     Custom binary (Noise Protocol for E2EE)
Database:     Mnesia (Erlang built-in) → now custom
Transport:    Custom TCP protocol
Servers:      ~550 servers (2014, pre-Facebook)
              Handling 600M users with 550 servers = ~1M users per server
Architecture: Each user is an Erlang process (like our tokio tasks)
              Consistent hashing assigns users to servers
              No central message bus — direct server-to-server communication
```

**Key lesson**: Erlang processes (~300 bytes each) are similar to Rust's tokio tasks. The per-connection overhead is so small that one server handles millions.

### Discord (~200 million monthly users)

```
Language:     Elixir/Erlang (API gateway) + Rust (data services) + Python (ML)
Protocol:     WebSocket (Gateway) + REST (HTTP API) + ETF (Erlang Term Format)
Database:     Cassandra → ScyllaDB (messages), PostgreSQL (metadata), Redis (caching)
Architecture: 
  - Gateway: WebSocket connections, per-guild sharding
  - Guilds (servers) assigned to "guild processes"
  - Message fanout via internal pub/sub
  
Migration story:
  - Cassandra had latency spikes as database grew
  - Migrated to ScyllaDB: p99 latency went from 40-100ms → 5-10ms
  - Rewrote hot services from Go/Python to Rust for lower memory + latency
```

**Key lesson**: Discord's journey from Python → Go → Rust for performance-critical services validates our language choice. They specifically cited GC pauses in Go as the reason for switching to Rust.

### Telegram (~800 million users)

```
Language:     C++ (server), custom MTProto protocol
Protocol:     MTProto (custom binary, layered encryption)
Database:     Custom distributed storage
Architecture: 
  - Multi-datacenter (3+ worldwide)
  - Data sharding by user_id
  - No E2EE by default (server can read messages)
  - "Secret Chats" use E2EE (client-side encryption)
  - Massive media caching — CDN at edge locations
```

**Key lesson**: Custom binary protocols (MTProto) achieve maximum efficiency but sacrifice interoperability.

### Instagram Direct Messages

```
Language:     Python (Django) + C++ (backend services)
Database:     Cassandra (messages), TAO (social graph), Memcache (caching)
Architecture:
  - Messages stored in Cassandra with (thread_id, timestamp) keys
  - Read path: Memcache → Cassandra → TAO (fallback chain)
  - Push notifications via Apple/Google push services
  - Real-time delivery via MQTT (lightweight pub/sub protocol)
```

**Key lesson**: Instagram uses MQTT (not WebSocket) for real-time delivery — it's more battery-efficient on mobile devices.

---

## Layer 11: Observability & Operations

### Metrics to Track

```
┌────────────────────────────────────────────────────────────┐
│ Connection Metrics                                          │
│  - active_connections (gauge)                               │
│  - connections_per_second (rate)                            │
│  - connection_duration_seconds (histogram)                  │
│                                                             │
│ Message Metrics                                             │
│  - messages_sent_total (counter, by type: room/dm)          │
│  - message_latency_ms (histogram: parse → broadcast)        │
│  - messages_per_second (rate)                               │
│                                                             │
│ Room Metrics                                                │
│  - rooms_active (gauge)                                     │
│  - room_members (histogram)                                 │
│  - room_message_rate (rate per room)                        │
│                                                             │
│ System Metrics                                              │
│  - memory_usage_bytes (RSS)                                 │
│  - cpu_usage_percent                                        │
│  - fd_count (open file descriptors)                         │
│  - tokio_task_count (active async tasks)                    │
│  - sled_disk_usage_bytes                                    │
│                                                             │
│ Error Metrics                                               │
│  - auth_failures_total (counter)                            │
│  - rate_limit_rejections_total (counter)                    │
│  - parse_errors_total (counter)                             │
└────────────────────────────────────────────────────────────┘
```

### Distributed Tracing

When a message crosses multiple services:

```
Trace ID: abc-123
├── [Gateway] Receive WebSocket frame          2.1 ms
├── [Auth Service] Validate token              0.3 ms  
├── [Chat Service] Process message             0.5 ms
│   ├── [DB] Write to Cassandra                1.2 ms
│   └── [Kafka] Publish to message bus         0.4 ms
├── [Chat Service 2] Receive from Kafka        0.2 ms
│   └── [Gateway 2] Send to recipient          0.1 ms
└── Total: 4.8 ms
```

Tools: **OpenTelemetry** (standard), **Jaeger** (visualization), **Prometheus** (metrics), **Grafana** (dashboards).

### Load Testing

Before declaring "our server handles 100K connections," you need to prove it:

```bash
# Using our own client to load test:
for i in {1..1000}; do
    ./client server:8080 &   # Spawn 1000 concurrent clients
done

# Professional tools:
# - k6 (JavaScript-based load testing)
# - locust (Python-based)
# - custom Rust load generator (most accurate for TCP)
```

Key measurements:
- **Throughput**: Messages/second at various connection counts
- **Latency**: p50, p95, p99 message delivery time
- **Breaking point**: When does the server start dropping messages or rejecting connections?
- **Recovery**: After overload, does the server recover gracefully?

---

## Our RustChat — Decision Map

### Every Decision and Why

| Decision | What We Chose | Why | Alternative | Why Not |
|----------|---------------|-----|-------------|---------|
| **Language** | Rust | No GC, fearless concurrency, predictable latency | Go | GC pauses at scale, higher memory per goroutine |
| **Async runtime** | tokio | Mature, work-stealing, IOCP support (Windows) | async-std | Smaller ecosystem, less battle-tested |
| **Protocol format** | JSON (newline-delimited) | Debuggable, browser-compatible, serde makes it fast | Protobuf | Requires schema compilation step, harder to debug |
| **Protocol framing** | Newline (`\n`) delimited | Simple, `read_line()` handles it | Length-prefixed | More complex, needed for binary/file content |
| **Serialization** | serde + tagged enums | Compile-time type safety, exhaustive matching | Manual JSON parsing | Error-prone, no compiler help |
| **Concurrency** | tokio tasks (green threads) | 256 bytes/task, millions possible | OS threads | ~1MB/thread, limit ~10K |
| **State locks** | 2 separate RwLocks | Fine-grained: room ops don't block connection ops | 1 Mutex | All operations serialize — kills throughput |
| **Lock type** | tokio::sync::RwLock | Async-aware, multiple concurrent readers | std::sync::Mutex | Blocks the executor thread while waiting |
| **Rate limiter lock** | std::sync::Mutex | Critical section is ~100ns (no point going async) | tokio::sync::Mutex | Async overhead (~500ns) exceeds the section it protects |
| **Message delivery** | mpsc::UnboundedSender per user | Non-blocking broadcast, one slow client doesn't affect others | Bounded channel | Back-pressure from one client blocks broadcast to all |
| **Socket handling** | Split reader/writer with separate tasks | Slow writes don't block reads | Single task with select! | More complex, harder to reason about lifetimes |
| **Database** | sled (embedded B+ tree) | Zero-config, pure Rust, ACID, no separate process | SQLite | FFI overhead, not pure Rust, heavier for KV workload |
| **Persistence model** | Memory cache + disk write-through | Fast reads (memory), durable writes (disk) | Disk-only | Every read hits disk — 1000x slower |
| **Message key format** | `room:timestamp:sender` | Sorted storage = chronological queries for free | Random UUID keys | Can't do range queries efficiently |
| **Auth state** | TCP connection = session | Simple for v1, no token management | JWT tokens | Needed for reconnection/multi-device (future work) |
| **Password storage** | Plaintext in sled | Simplicity for v1 (NOT PRODUCTION READY) | argon2 hash | Required before any real deployment |
| **Transport security** | None (plaintext TCP) | Simplicity for v1 | TLS via tokio-rustls | Required before any real deployment |
| **Client architecture** | Separate binary, crossterm for terminal UI | Native performance, no runtime needed on client machine | Web client | Requires HTTP server, WebSocket support, more complexity |
| **Containerization** | Docker multi-stage build | Reproducible builds, easy deployment | Direct binary distribution | Works but less portable, no volume management |
| **Tunnel** | bore (Rust-based, free TCP) | Free, open-source, no signup, written in Rust | ngrok | TCP tunnels require paid plan |

### What We Have vs Production Gap

```
Feature                    Ours              Production (WhatsApp-scale)
─────────────────────────────────────────────────────────────────────────
Connections/server         ~100K             ~1M+ (with OS tuning)
Servers                    1                 Hundreds to thousands
Message persistence        sled (local)      Cassandra/ScyllaDB (distributed)
User storage               sled (local)      PostgreSQL (ACID, relational)
Caching                    In-memory HashMap Redis cluster
Message bus                None (single node) Kafka/NATS
Protocol                   JSON/TCP           Binary + TLS + WebSocket
Auth                       Plaintext password JWT + OAuth + argon2
Encryption                 None               TLS + optional E2EE
File sharing               Not yet            S3 + CDN + chunked upload
Push notifications         None               APNs + FCM
Search                     None               Elasticsearch
Rate limiting              Token bucket       Distributed rate limiting (Redis)
Monitoring                 println!()         Prometheus + Grafana + OpenTelemetry
Load balancing             None               L4/L7 LB (HAProxy, envoy)
```

### The Path from Here to There

```
v3.0 (current)
  ├── Single server, sled DB, TCP, JSON
  │
v4.0 — Security
  ├── argon2 password hashing
  ├── TLS transport (tokio-rustls)
  ├── JWT session tokens
  │
v5.0 — File Sharing
  ├── HTTP upload endpoint (axum)
  ├── Local filesystem storage → MinIO
  ├── Attachment references in protocol
  │
v6.0 — WebSocket Support
  ├── tokio-tungstenite alongside TCP
  ├── Browser client possibility
  │
v7.0 — Multi-Server
  ├── Redis pub/sub for cross-server messaging
  ├── PostgreSQL for users (shared across servers)
  ├── Consistent hashing for room assignment
  │
v8.0 — Production Hardening
  ├── OpenTelemetry tracing
  ├── Prometheus metrics endpoint
  ├── Health check endpoints
  ├── Graceful shutdown
  ├── Connection draining
  │
v9.0 — Global Scale
  ├── Kafka for message bus
  ├── ScyllaDB for message storage
  ├── CDN for media
  ├── Multi-region deployment
  ├── E2EE (Signal Protocol)
```

---

## Study Plan — Topics by Priority

### Must-Know (Interview-Ready)

1. **TCP/IP fundamentals** — 3-way handshake, flow control, congestion control
2. **Concurrency** — threads vs async, mutexes vs RwLocks, deadlock prevention
3. **CAP theorem** — consistency vs availability, eventual consistency
4. **Database design** — SQL vs NoSQL, indexing, sharding, replication
5. **Caching** — cache invalidation, write-through vs write-behind, cache stampede
6. **Load balancing** — L4 vs L7, consistent hashing, health checks
7. **Message queues** — pub/sub, at-least-once vs exactly-once, Kafka basics

### Should-Know (Senior-Level)

8. **Distributed consensus** — Raft, Paxos (how databases agree on state)
9. **Rate limiting algorithms** — token bucket (ours), sliding window, leaky bucket
10. **Protocol design** — framing, versioning, backward compatibility
11. **Connection management** — connection pooling, keep-alive, backpressure
12. **Operational concerns** — blue-green deployment, rolling updates, circuit breakers

### Advanced (Staff/Principal-Level)

13. **CRDTs** — conflict-free replicated data types
14. **Formal verification** — TLA+ for protocol correctness
15. **Kernel bypass** — io_uring, DPDK for maximum throughput
16. **Custom allocators** — jemalloc, mimalloc for specific workload patterns
17. **Wire protocol design** — varints, zigzag encoding, schema evolution

---

*This guide maps 1:1 to our codebase. Every concept is either implemented in RustChat today or is the next step in its evolution. Read the code, then read this guide, then read the code again — the architecture will click.*
