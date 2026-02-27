# RustChat

A real-time chat service built from scratch in Rust — designed as a deep dive into systems programming, networking, concurrency, and distributed system design.

```
┌─────────────┐      ┌──────────┐     ┌──────────┐     ┌──────────┐
│ TCP Listener│────► │ Spawned  │────►│ Handler  │────►│ Server   │
│ (main loop) │      │ Task per │     │ (router) │     │ State    │
└─────────────┘      │Connection│     └──────────┘     └────┬─────┘
                     │          │                           │
                     │ Reader ──┤                      ┌────▼─────┐
                     │ Writer ◀─┤                      │ sled DB  │
                     └──────────┘                      │ (disk)   │
                                                       └──────────┘
```

## What This Is

A fully functional chat server and CLI client that supports:

- **User accounts** — Registration & login with persistent storage
- **Chat rooms** — Create, join, leave, and list rooms
- **Room messaging** — Broadcast messages to all room members
- **Direct messages** — Private 1:1 messaging between online users
- **Message history** — Persistent chat history loaded on room join
- **Typing indicators** — Real-time "user is typing" notifications
- **Rate limiting** — Token bucket algorithm (10-burst, 3/sec refill)
- **Persistent storage** — sled embedded database survives server restarts
- **Interactive CLI client** — Colored terminal UI with command shortcuts
- **Docker deployment** — One-command containerized deployment
- **TCP tunneling** — Expose to the internet via bore (free, open-source)

## Why Rust?

| Concern | Rust Advantage |
|---------|----------------|
| **Memory** | tokio task = ~256 bytes vs Go goroutine = ~8 KB vs Java thread = ~1 MB |
| **Latency** | No GC pauses — message delivery time is deterministic |
| **Safety** | Ownership system prevents data races at compile time |
| **Performance** | Zero-cost async/await compiles to state machines, not heap allocations |

At 100K connections: Rust uses ~25 MB for task state. Go would need ~800 MB. Java can't even create that many threads.

## Project Structure

```
src/
├── main.rs          — TCP listener, connection lifecycle (3-phase state machine)
├── protocol.rs      — Wire protocol: JSON over TCP, serde tagged enums
├── handler.rs       — Command router with rate limiting
├── server.rs        — Shared state: 2 RwLocks, broadcasts, room management
├── db.rs            — sled persistence: users, rooms, messages on disk
├── rate_limiter.rs  — Token bucket algorithm (std::sync::Mutex — 100ns critical section)
└── bin/
    └── client.rs    — Interactive CLI client with crossterm colors
```

### Architecture Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Async runtime | **tokio** (work-stealing) | Multiplexes 100K+ tasks across few OS threads |
| State locks | **2 separate RwLocks** | Room ops don't block connection ops (lock striping) |
| Message delivery | **mpsc::UnboundedSender per user** | One slow client doesn't block broadcast to others |
| Socket handling | **Split reader/writer** | Slow network writes don't block message reads |
| Protocol | **JSON + newline framing** | Debuggable, browser-compatible, serde makes it fast |
| Database | **sled** (embedded B+ tree) | Pure Rust, zero-config, ACID, no separate process |
| Rate limiter | **std::sync::Mutex** (not tokio) | Critical section is ~100ns — async overhead would be 5x slower |

## Quick Start

### Prerequisites

- [Rust](https://rustup.rs/) (1.85+)
- Docker (optional, for containerized deployment)

### Run Locally

```bash
# Start the server
cargo run --release --bin Rust-Chat

# In another terminal — start the client
cargo run --release --bin client

# Or connect to a remote server
cargo run --release --bin client -- <host>:<port>
```

### Docker Deployment

```bash
docker compose up --build -d     # Build & start
docker compose logs -f           # View logs
docker compose down              # Stop
```

### Expose to the Internet (Free)

```bash
# Install bore (Rust-based TCP tunnel, no account needed)
cargo install bore-cli

# Expose your server
bore local 8080 --to bore.pub
# → Outputs: bore.pub:XXXXX

# Share with friends
./client bore.pub:XXXXX
```

## Protocol

JSON over TCP, newline-delimited. Every message has a `"type"` field:

```json
← Server:  {"type":"system_message","content":"Welcome to RustChat!"}
→ Client:  {"type":"register","username":"alice","password":"secret123"}
← Server:  {"type":"register_success","username":"alice"}
→ Client:  {"type":"join_room","room":"general"}
← Server:  {"type":"message_history","room":"general","messages":[...]}
← Server:  {"type":"system_message","content":"Joined 'general'. 3 user(s) in room."}
→ Client:  {"type":"send_message","room":"general","content":"hello everyone!"}
← Server:  {"type":"room_message","room":"general","from":"alice","content":"hello everyone!","timestamp":1708300000}
```

### Client Commands

```
/join <room>        Join a chat room
/leave <room>       Leave a room
/create <room>      Create a new room
/switch <room>      Switch active room
/dm <user> <msg>    Send a direct message
/rooms              List all rooms
/users              List users in current room
/help               Show command reference
/quit               Disconnect
```

## Documentation

| Document | Contents |
|----------|----------|
| [SYSTEM_DESIGN_GUIDE.md](docs/SYSTEM_DESIGN_GUIDE.md) | Bottom-up guide: TCP fundamentals → concurrency models → protocol design → distributed systems → file sharing → security → WhatsApp/Discord/Telegram architectures |
| [DEPLOY.md](DEPLOY.md) | Step-by-step deployment: Docker, bore tunneling, client distribution |
| [crust-chat.md](crust-chat.md) | Project journal and development notes |

## System Design Topics Covered

This project is a hands-on exploration of:

**Networking** — TCP connections, epoll/IOCP, split socket pattern, backpressure, buffering

**Concurrency** — async/await vs threads, work-stealing schedulers, RwLock vs Mutex, deadlock prevention, lock granularity

**Protocol Engineering** — wire formats (JSON vs Protobuf vs binary), framing (newline vs length-prefixed), schema evolution, tagged enums

**Storage** — embedded databases, composite keys for time-ordered data, write-through caching, what to persist vs keep ephemeral

**Scaling** — per-connection memory budget, single-server limits, pub/sub (Kafka/NATS/Redis), consistent hashing, CAP theorem

**Security** — password hashing (argon2), TLS, JWT tokens, end-to-end encryption (Signal Protocol)

**File Sharing** — upload-store-reference pattern, chunked uploads, pre-signed URLs, CDN distribution

**Production Systems** — how WhatsApp handles 2B users with 550 servers, Discord's migration from Cassandra to ScyllaDB, why Discord rewrote services from Go to Rust

## Evolution Roadmap

```
v0.1  Single-file TCP broadcast (string slicing, no persistence)
v0.2  Structured protocol, rooms, DMs, auth, rate limiting, CLI client
v1.0  Persistent sled DB, Docker, configurable deployment        ← You are here
v1.1  TLS + argon2 password hashing + JWT sessions
v1.2  File sharing (HTTP upload endpoint + local storage)
v2.0  WebSocket support (browser clients)
v2.1  Multi-server with Redis pub/sub
v2.2  Observability (OpenTelemetry, Prometheus, Grafana)
v3.0  Global scale (Kafka, ScyllaDB, CDN, E2EE)
```

## License

MIT
