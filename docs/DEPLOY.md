# RustChat — Local Deployment Guide

## Architecture

```
┌──────────────────────────────────────────────────────────────┐
│  YOUR LAPTOP (Host)                                          │
│                                                              │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  Docker Container                                    │    │
│  │  ┌─────────────┐    ┌──────────────┐               │    │
│  │  │ Rust-Chat   │───▶│ sled DB      │               │    │
│  │  │ Server      │    │ /app/data/   │               │    │
│  │  └──────┬──────┘    └──────────────┘               │    │
│  │         │ :8080                                     │    │
│  └─────────┼───────────────────────────────────────────┘    │
│            │                                                 │
│            ├──── localhost:8080 (local clients)              │
│            │                                                 │
│  ┌─────────┼───────────────────────────────────────────┐    │
│  │  ngrok  │                                            │    │
│  │         └───▶ tcp://X.tcp.ngrok.io:XXXXX            │    │
│  └──────────────────────────────────────────────────────┘    │
│            │                                                 │
│     ./data/chat.db  (persisted on host filesystem)          │
└──────────────────────────────────────────────────────────────┘
              │
              ▼
        Remote clients connect via ngrok URL
```

## Quick Start

### Option 1: Run Directly (No Docker)

```bash
# Build
cargo build --release

# Run server (default: 0.0.0.0:8080, DB at ./data/chat.db)
./target/release/Rust-Chat

# Or with custom config:
RUSTCHAT_BIND=0.0.0.0:9090 RUSTCHAT_DB_PATH=./mydata/chat.db ./target/release/Rust-Chat
```

### Option 2: Docker

```bash
# Build and start
docker compose up --build -d

# View logs
docker compose logs -f

# Stop
docker compose down
```

Data persists in `./data/` on your host machine — survives container restarts.

---

## Exposing with ngrok

1. **Install ngrok**: https://ngrok.com/download

2. **Start the server** (Docker or direct):
   ```bash
   docker compose up --build -d
   ```

3. **Expose the port**:
   ```bash
   ngrok tcp 8080
   ```

4. ngrok gives you an address like:
   ```
   Forwarding  tcp://2.tcp.ngrok.io:17382 -> localhost:8080
   ```

5. Share that address with friends.

---

## Connecting Clients

### Build the client binary

```bash
# Build release binary (optimized, ~2MB)
cargo build --release --bin client

# The binary is at:
# Linux/Mac: ./target/release/client
# Windows:   ./target/release/client.exe
```

### Distribute & connect

Send the `client` binary to other people. They run:

```bash
# Connect to your ngrok address
./client 2.tcp.ngrok.io:17382

# Or set as environment variable
export RUSTCHAT_SERVER=2.tcp.ngrok.io:17382
./client
```

If running locally on the same machine:
```bash
./client 127.0.0.1:8080
```

---

## Environment Variables

### Server
| Variable | Default | Description |
|---|---|---|
| `RUSTCHAT_BIND` | `0.0.0.0:8080` | Address:port to listen on |
| `RUSTCHAT_DB_PATH` | `data/chat.db` | Path to sled database directory |

### Client
| Variable | Default | Description |
|---|---|---|
| `RUSTCHAT_SERVER` | `127.0.0.1:8080` | Server address to connect to |

Client also accepts the server address as a CLI argument: `./client <address>`

---

## Data Persistence

- **Database engine**: sled (embedded, pure Rust, ACID compliant)
- **Data location**: `./data/chat.db/` directory
- **What's persisted**: User accounts, room definitions, all messages
- **What's NOT persisted**: Active connections, room membership (rebuilt from live connections)
- **Backup**: Just copy the `./data/` directory
- **Reset**: Delete `./data/` and restart

---

## Cross-Compilation (Building for Other Platforms)

To build the client for a friend on a different OS:

```bash
# For Linux (from Windows/Mac)
rustup target add x86_64-unknown-linux-gnu
cargo build --release --bin client --target x86_64-unknown-linux-gnu

# For Windows (from Linux/Mac)
rustup target add x86_64-pc-windows-msvc
cargo build --release --bin client --target x86_64-pc-windows-msvc

# For Mac (from Linux/Windows)
rustup target add x86_64-apple-darwin
cargo build --release --bin client --target x86_64-apple-darwin
```

---

## Security Notes

- Passwords are stored in **plaintext** in sled (TODO: hash with argon2)
- Traffic is **unencrypted** TCP (TODO: add TLS)
- ngrok provides TLS on its endpoint, but the tunnel to localhost is plain TCP
- Rate limiting is enabled (10 msg burst, 3/sec refill)
- For production: add TLS, password hashing, and authentication tokens
