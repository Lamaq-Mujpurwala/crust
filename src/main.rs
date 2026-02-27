// main.rs — Entry point and connection lifecycle manager.
//
// ARCHITECTURE OVERVIEW:
//   ┌─────────────┐      ┌──────────┐     ┌──────────┐
//   │ TCP Listener│────▶│ Spawned  │────▶│ Handler  │
//   │ (main loop) │      │ Task per │     │ (router) │
//   └─────────────┘     │Connection│     └──────────┘
//                        │          │           │
//                        │ Reader ──┤           ▼
//                        │ Writer ◀─┤     ┌──────────┐
//                        └──────────┘     │ Server   │
//                                         │ State    │
//                                         └──────────┘
//
// Each connection goes through 3 phases:
//   1. AUTH:    Read Login/Register, validate, reject or accept
//   2. SESSION: Reader loop dispatches to handler; Writer loop drains channel to TCP
//   3. CLEANUP: Leave rooms, remove connection, free rate limiter bucket
//
// The reader and writer run as TWO separate tokio tasks. This is critical:
// if the writer blocks (slow client), the reader can still process incoming messages
// without deadlocking. This is the "split socket" pattern.

mod db;
mod handler;
mod protocol;
mod rate_limiter;
mod server;

use std::net::SocketAddr;
use std::sync::Arc;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

use crate::protocol::*;
use crate::rate_limiter::RateLimiter;
use crate::server::ServerState;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // ── Configuration from environment ───────────
    let db_path = std::env::var("RUSTCHAT_DB_PATH").unwrap_or_else(|_| "data/chat.db".to_string());
    let bind_addr = std::env::var("RUSTCHAT_BIND").unwrap_or_else(|_| "0.0.0.0:8080".to_string());

    // ── Initialize server state with persistent DB ──
    let state = ServerState::new(&db_path)?;

    // Rate limiter: 10-message burst, refills at 3 messages/sec
    let rate_limiter = Arc::new(RateLimiter::new(10, 3.0));

    let listener = TcpListener::bind(&bind_addr).await?;

    println!("╔══════════════════════════════════════════╗");
    println!("║        RustChat Server v3.0              ║");
    println!("║  Protocol: JSON over TCP (line-delimited)║");
    println!("║  Database: sled (persistent)             ║");
    println!("╚══════════════════════════════════════════╝");
    println!("  Listening on: {}", bind_addr);
    println!("  Database at:  {}", db_path);
    println!();

    // ── Accept loop ──────────────────────────────────
    // This is the "reactor" pattern: one loop accepts connections,
    // then hands each off to its own lightweight task.
    // tokio can handle 100K+ tasks on a few OS threads.
    loop {
        let (socket, addr) = listener.accept().await?;
        let state = state.clone();
        let rate_limiter = rate_limiter.clone();

        // Each connection gets its own task — no thread overhead.
        // If this task panics, other connections are unaffected.
        tokio::spawn(async move {
            println!("[+] New connection from {}", addr);
            if let Err(e) = handle_connection(socket, addr, state, rate_limiter).await {
                eprintln!("[-] Connection error for {}: {}", addr, e);
            }
        });
    }
}

// ──────────────────────────────────────────────────────
// Connection lifecycle
// ──────────────────────────────────────────────────────

/// Write a ServerMessage as JSON + newline directly to the TCP writer.
/// Used only during the auth phase (before the channel is set up).
async fn send_direct(
    writer: &mut tokio::net::tcp::OwnedWriteHalf,
    msg: &ServerMessage,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut json = serde_json::to_string(msg)?;
    json.push('\n');
    writer.write_all(json.as_bytes()).await?;
    Ok(())
}

/// Handle one client connection from TCP accept through disconnect.
async fn handle_connection(
    socket: TcpStream,
    addr: SocketAddr,
    state: Arc<ServerState>,
    rate_limiter: Arc<RateLimiter>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Split socket into owned reader + writer halves.
    // "Owned" means each half can be moved into a separate task.
    let (reader, mut writer) = socket.into_split();
    let mut reader = BufReader::new(reader);
    let mut line = String::new();

    // ═══════════════════════════════════════════════
    // PHASE 1: Authentication
    // ═══════════════════════════════════════════════
    // Client must send a valid login or register before anything else.
    // This is a synchronous gate — no channel is created until auth succeeds.

    send_direct(
        &mut writer,
        &ServerMessage::SystemMessage {
            content: "Welcome to RustChat! Send a login or register message.".to_string(),
        },
    )
    .await?;

    let username = loop {
        line.clear();
        let n = reader.read_line(&mut line).await?;
        if n == 0 {
            // Client disconnected before authenticating
            println!("[-] {} disconnected before auth", addr);
            return Ok(());
        }

        let msg: ClientMessage = match serde_json::from_str(line.trim()) {
            Ok(m) => m,
            Err(e) => {
                send_direct(
                    &mut writer,
                    &ServerMessage::Error {
                        message: format!(
                            "Invalid JSON: {}. Expected: {{\"type\":\"login\",\"username\":\"...\",\"password\":\"...\"}}",
                            e
                        ),
                    },
                )
                .await?;
                continue;
            }
        };

        match msg {
            ClientMessage::Login { username, password } => {
                match state.authenticate(&username, &password).await {
                    Ok(()) => {
                        send_direct(
                            &mut writer,
                            &ServerMessage::LoginSuccess {
                                username: username.clone(),
                            },
                        )
                        .await?;
                        break username;
                    }
                    Err(e) => {
                        send_direct(&mut writer, &ServerMessage::Error { message: e })
                            .await?;
                    }
                }
            }
            ClientMessage::Register { username, password } => {
                match state.register(&username, &password).await {
                    Ok(()) => {
                        send_direct(
                            &mut writer,
                            &ServerMessage::RegisterSuccess {
                                username: username.clone(),
                            },
                        )
                        .await?;
                        break username;
                    }
                    Err(e) => {
                        send_direct(&mut writer, &ServerMessage::Error { message: e })
                            .await?;
                    }
                }
            }
            _ => {
                send_direct(
                    &mut writer,
                    &ServerMessage::Error {
                        message: "Please login or register first".to_string(),
                    },
                )
                .await?;
            }
        }
    };

    println!("[*] {} authenticated as '{}'", addr, username);

    // ═══════════════════════════════════════════════
    // PHASE 2: Active Session
    // ═══════════════════════════════════════════════
    // Now we create the user's message channel and spawn the writer task.
    // All messages to this user flow through this channel.

    let (tx, mut rx) = mpsc::unbounded_channel::<ServerMessage>();

    // Register in server state
    state.add_connection(&username, tx).await;

    // Auto-join the general room
    let _ = state.join_room(&username, "general").await;

    // ── Writer task: channel → TCP ───────────────
    // This runs independently. When a message arrives on the channel,
    // it's serialized to JSON and written to the socket.
    // If the write fails (client disconnected), the task exits.
    let write_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            let mut json = match serde_json::to_string(&msg) {
                Ok(j) => j,
                Err(_) => continue,
            };
            json.push('\n');
            if writer.write_all(json.as_bytes()).await.is_err() {
                break;
            }
        }
    });

    // ── Reader loop: TCP → handler ───────────────
    // Read one JSON message per line, dispatch to handler.
    loop {
        line.clear();
        match reader.read_line(&mut line).await {
            Ok(0) => break, // EOF — client closed connection
            Ok(_) => {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }

                // Shortcut: /help doesn't need JSON
                if trimmed == "/help" {
                    handler::handle_message(
                        &state,
                        &username,
                        ClientMessage::Help,
                        &rate_limiter,
                    )
                    .await;
                    continue;
                }

                let msg: ClientMessage = match serde_json::from_str(trimmed) {
                    Ok(m) => m,
                    Err(e) => {
                        state
                            .send_to_user(
                                &username,
                                ServerMessage::Error {
                                    message: format!("Invalid JSON: {}", e),
                                },
                            )
                            .await;
                        continue;
                    }
                };

                // Intercept logout here — we need to break the loop
                if matches!(msg, ClientMessage::Logout) {
                    state
                        .send_to_user(
                            &username,
                            ServerMessage::SystemMessage {
                                content: "Goodbye!".to_string(),
                            },
                        )
                        .await;
                    break;
                }

                handler::handle_message(&state, &username, msg, &rate_limiter).await;
            }
            Err(e) => {
                eprintln!("[-] Read error for '{}': {}", username, e);
                break;
            }
        }
    }

    // ═══════════════════════════════════════════════
    // PHASE 3: Cleanup
    // ═══════════════════════════════════════════════
    // Leave all rooms (broadcasts UserLeft), remove connection, free resources.

    println!("[-] {} ('{}') disconnected", addr, username);
    state.disconnect(&username).await;
    rate_limiter.remove(&username);
    write_task.abort(); // Kill the writer task if it's still running

    Ok(())
}