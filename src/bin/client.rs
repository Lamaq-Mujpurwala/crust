// client.rs — Interactive CLI client for RustChat.
//
// This binary connects to the RustChat server and provides a human-friendly
// terminal UI that abstracts away the JSON protocol.
//
// ARCHITECTURE:
//   ┌────────────────────────────────────────────────────────────┐
//   │ Terminal (crossterm)                                       │
//   │                                                            │
//   │  ┌─────────────────────────────────────────────────────┐  │
//   │  │ Message Area (scrolling)                             │  │
//   │  │  [general] alice: Hello!                             │  │
//   │  │  [DM from bob]: Secret message                       │  │
//   │  │  *** carol joined general ***                        │  │
//   │  └─────────────────────────────────────────────────────┘  │
//   │  ┌─────────────────────────────────────────────────────┐  │
//   │  │ Status bar: [general] | 3 rooms | /help for commands │  │
//   │  └─────────────────────────────────────────────────────┘  │
//   │  ┌─────────────────────────────────────────────────────┐  │
//   │  │ Input: > hello everyone_                             │  │
//   │  └─────────────────────────────────────────────────────┘  │
//   └────────────────────────────────────────────────────────────┘
//
// LATENCY:
//   User input → parse command → serialize JSON → TCP write → server processes
//   → serialize response JSON → TCP write back → deserialize → format → print
//
//   The client adds ~0.01ms of CPU work (string formatting + JSON serialization).
//   Network round-trip on localhost is ~0.05ms. The bottleneck is ALWAYS the network,
//   never the client-side UI rendering.

use std::io::{self, Write};

use chrono::{Local, TimeZone};
use crossterm::{
    style::{self, Attribute, Color, Stylize},
    terminal, ExecutableCommand,
};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

// ──────────────────────────────────────────────
// We duplicate the minimal protocol types here so the client binary
// doesn't depend on the server's internal module structure.
// In a workspace setup, these would live in a shared `chat-protocol` crate.
// ──────────────────────────────────────────────

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(dead_code)] // Typing/Help kept for protocol completeness
enum ClientMessage {
    Register { username: String, password: String },
    Login { username: String, password: String },
    JoinRoom { room: String },
    LeaveRoom { room: String },
    SendMessage { room: String, content: String },
    DirectMessage { to: String, content: String },
    CreateRoom { name: String },
    ListRooms,
    ListUsers { room: String },
    Typing { room: String },
    Help,
    Logout,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ServerMessage {
    LoginSuccess { username: String },
    RegisterSuccess { username: String },
    Error { message: String },
    RoomMessage { room: String, from: String, content: String, timestamp: i64 },
    DirectMessage { from: String, content: String, timestamp: i64 },
    UserJoined { room: String, username: String },
    UserLeft { room: String, username: String },
    RoomList { rooms: Vec<RoomInfo> },
    UserList { room: String, users: Vec<String> },
    UserTyping { room: String, username: String },
    MessageHistory { room: String, messages: Vec<HistoryMessage> },
    SystemMessage { content: String },
}

#[derive(Debug, Deserialize)]
struct RoomInfo {
    name: String,
    member_count: usize,
    created_by: String,
}

#[derive(Debug, Deserialize)]
struct HistoryMessage {
    from: String,
    content: String,
    timestamp: i64,
}

// ──────────────────────────────────────────────
// ANSI color helpers
// ──────────────────────────────────────────────

fn print_colored(text: &str, color: Color) {
    let mut stdout = io::stdout();
    let _ = stdout.execute(style::SetForegroundColor(color));
    print!("{}", text);
    let _ = stdout.execute(style::ResetColor);
}

fn println_colored(text: &str, color: Color) {
    print_colored(text, color);
    println!();
}

fn format_timestamp(ts: i64) -> String {
    Local
        .timestamp_opt(ts, 0)
        .single()
        .map(|dt| dt.format("%H:%M").to_string())
        .unwrap_or_else(|| "??:??".to_string())
}

// ──────────────────────────────────────────────
// Display helpers for server messages
// ──────────────────────────────────────────────

fn display_server_message(msg: &ServerMessage, current_room: &str) {
    let mut stdout = io::stdout();

    // Clear the current input line, print the message, then redraw prompt
    print!("\r");
    let _ = stdout.execute(terminal::Clear(terminal::ClearType::CurrentLine));

    match msg {
        ServerMessage::LoginSuccess { username } => {
            print_colored("  ✓ ", Color::Green);
            println!("Logged in as {}", style::style(username).attribute(Attribute::Bold));
        }
        ServerMessage::RegisterSuccess { username } => {
            print_colored("  ✓ ", Color::Green);
            println!(
                "Registered and logged in as {}",
                style::style(username).attribute(Attribute::Bold)
            );
        }
        ServerMessage::Error { message } => {
            print_colored("  ✗ Error: ", Color::Red);
            println!("{}", message);
        }
        ServerMessage::RoomMessage {
            room,
            from,
            content,
            timestamp,
        } => {
            let time = format_timestamp(*timestamp);
            print_colored(&format!(" {} ", time), Color::DarkGrey);
            print_colored(&format!("[{}] ", room), Color::DarkCyan);
            print_colored(&format!("{}", from), Color::Yellow);
            println!(": {}", content);
        }
        ServerMessage::DirectMessage {
            from,
            content,
            timestamp,
        } => {
            let time = format_timestamp(*timestamp);
            print_colored(&format!(" {} ", time), Color::DarkGrey);
            print_colored(" DM ", Color::Magenta);
            print_colored(&format!(" {}", from), Color::Yellow);
            println!(": {}", content);
        }
        ServerMessage::UserJoined { room, username } => {
            print_colored("  → ", Color::Green);
            print_colored(username, Color::Yellow);
            println_colored(&format!(" joined #{}", room), Color::Green);
        }
        ServerMessage::UserLeft { room, username } => {
            print_colored("  ← ", Color::Red);
            print_colored(username, Color::Yellow);
            println_colored(&format!(" left #{}", room), Color::Red);
        }
        ServerMessage::RoomList { rooms } => {
            println_colored("\n  ╔═══ Available Rooms ═══╗", Color::Cyan);
            for r in rooms {
                let marker = if r.name == current_room { " ◆" } else { "  " };
                print_colored(marker, Color::Green);
                print_colored(&format!(" #{:<16}", r.name), Color::Cyan);
                print_colored(&format!("{:>3} users", r.member_count), Color::DarkGrey);
                println_colored(&format!("  (by {})", r.created_by), Color::DarkGrey);
            }
            println_colored("  ╚═══════════════════════╝\n", Color::Cyan);
        }
        ServerMessage::UserList { room, users } => {
            println_colored(&format!("\n  ── Users in #{} ──", room), Color::Cyan);
            for u in users {
                print_colored("    • ", Color::Green);
                println!("{}", u);
            }
            println_colored(&format!("  ── {} total ──\n", users.len()), Color::Cyan);
        }
        ServerMessage::UserTyping { room, username } => {
            print_colored(&format!("  [#{}] ", room), Color::DarkGrey);
            println_colored(&format!("{} is typing...", username), Color::DarkGrey);
        }
        ServerMessage::MessageHistory { room, messages } => {
            if messages.is_empty() {
                println_colored(&format!("  ── #{} (no history) ──", room), Color::DarkGrey);
            } else {
                println_colored(
                    &format!("\n  ── #{} History ({} messages) ──", room, messages.len()),
                    Color::DarkGrey,
                );
                for m in messages {
                    let time = format_timestamp(m.timestamp);
                    print_colored(&format!("  {} ", time), Color::DarkGrey);
                    print_colored(&format!("{}", m.from), Color::DarkYellow);
                    println_colored(&format!(": {}", m.content), Color::DarkGrey);
                }
                println_colored("  ── end of history ──\n", Color::DarkGrey);
            }
        }
        ServerMessage::SystemMessage { content } => {
            print_colored("  ℹ ", Color::Blue);
            println!("{}", content);
        }
    }

    // Redraw the prompt
    print_prompt(current_room);
}

fn print_prompt(current_room: &str) {
    let mut stdout = io::stdout();
    let _ = stdout.execute(style::SetForegroundColor(Color::Cyan));
    print!(" [#{}]", current_room);
    let _ = stdout.execute(style::ResetColor);
    print!(" > ");
    let _ = stdout.flush();
}

fn print_banner() {
    println_colored(
        r#"
  ╔═══════════════════════════════════════════════════╗
  ║              RustChat CLI Client                  ║
  ║                                                   ║
  ║  Type /help for available commands                ║
  ║  Messages are sent to your active room            ║
  ║  Switch rooms with /switch <room>                 ║
  ╚═══════════════════════════════════════════════════╝
"#,
        Color::Cyan,
    );
}

fn print_client_help() {
    println_colored(
        r#"
  ╔═══════════════════════════════════════════════════╗
  ║            Command Reference                      ║
  ╠═══════════════════════════════════════════════════╣
  ║                                                   ║
  ║  MESSAGING                                        ║
  ║  ─────────                                        ║
  ║  Just type text     Send to your active room      ║
  ║  /dm <user> <msg>   Send a private message        ║
  ║                                                   ║
  ║  ROOMS                                            ║
  ║  ─────                                            ║
  ║  /rooms              List all rooms               ║
  ║  /join <room>        Join a room                  ║
  ║  /leave <room>       Leave a room                 ║
  ║  /create <room>      Create a new room            ║
  ║  /switch <room>      Switch your active room      ║
  ║  /users [room]       List users (default: active) ║
  ║                                                   ║
  ║  SESSION                                          ║
  ║  ───────                                          ║
  ║  /help               Show this help               ║
  ║  /quit               Disconnect and exit          ║
  ║                                                   ║
  ╚═══════════════════════════════════════════════════╝
"#,
        Color::Cyan,
    );
}

// ──────────────────────────────────────────────
// Command parser: user input → ClientMessage
// ──────────────────────────────────────────────

enum ParsedCommand {
    Send(ClientMessage),
    SwitchRoom(String),
    Help,
    Quit,
    Invalid(String),
}

fn parse_input(input: &str, active_room: &str) -> ParsedCommand {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return ParsedCommand::Invalid(String::new());
    }

    if !trimmed.starts_with('/') {
        // Plain text → send to active room
        return ParsedCommand::Send(ClientMessage::SendMessage {
            room: active_room.to_string(),
            content: trimmed.to_string(),
        });
    }

    let parts: Vec<&str> = trimmed.splitn(3, ' ').collect();
    let cmd = parts[0].to_lowercase();

    match cmd.as_str() {
        "/help" => ParsedCommand::Help,
        "/quit" | "/exit" | "/logout" => ParsedCommand::Quit,

        "/dm" => {
            if parts.len() < 3 {
                ParsedCommand::Invalid("Usage: /dm <username> <message>".to_string())
            } else {
                ParsedCommand::Send(ClientMessage::DirectMessage {
                    to: parts[1].to_string(),
                    content: parts[2].to_string(),
                })
            }
        }

        "/join" => {
            if parts.len() < 2 {
                ParsedCommand::Invalid("Usage: /join <room>".to_string())
            } else {
                ParsedCommand::Send(ClientMessage::JoinRoom {
                    room: parts[1].to_string(),
                })
            }
        }

        "/leave" => {
            if parts.len() < 2 {
                ParsedCommand::Invalid("Usage: /leave <room>".to_string())
            } else {
                ParsedCommand::Send(ClientMessage::LeaveRoom {
                    room: parts[1].to_string(),
                })
            }
        }

        "/create" => {
            if parts.len() < 2 {
                ParsedCommand::Invalid("Usage: /create <room-name>".to_string())
            } else {
                ParsedCommand::Send(ClientMessage::CreateRoom {
                    name: parts[1].to_string(),
                })
            }
        }

        "/switch" => {
            if parts.len() < 2 {
                ParsedCommand::Invalid("Usage: /switch <room>".to_string())
            } else {
                ParsedCommand::SwitchRoom(parts[1].to_string())
            }
        }

        "/rooms" => ParsedCommand::Send(ClientMessage::ListRooms),

        "/users" => {
            let room = if parts.len() >= 2 {
                parts[1].to_string()
            } else {
                active_room.to_string()
            };
            ParsedCommand::Send(ClientMessage::ListUsers { room })
        }

        _ => ParsedCommand::Invalid(format!("Unknown command: {}. Type /help for commands.", cmd)),
    }
}

// ──────────────────────────────────────────────
// Authentication flow (before the main loop)
// ──────────────────────────────────────────────

async fn authenticate(
    writer: &mut tokio::net::tcp::OwnedWriteHalf,
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
) -> Result<String, Box<dyn std::error::Error>> {
    // Read welcome message
    let mut line = String::new();
    reader.read_line(&mut line).await?;
    if let Ok(msg) = serde_json::from_str::<ServerMessage>(&line) {
        display_server_message(&msg, "—");
    }

    println_colored(
        "  Choose: (1) Login  or  (2) Register",
        Color::Yellow,
    );

    loop {
        let mut input = String::new();
        print_colored("  > ", Color::Yellow);
        io::stdout().flush()?;
        io::stdin().read_line(&mut input)?;
        let choice = input.trim();

        let (ask_prompt, is_register) = match choice {
            "1" | "login" => ("Login", false),
            "2" | "register" => ("Register", true),
            _ => {
                println_colored("  Enter 1 or 2", Color::Red);
                continue;
            }
        };

        // Get username
        print_colored(&format!("  {} — Username: ", ask_prompt), Color::Yellow);
        io::stdout().flush()?;
        let mut username = String::new();
        io::stdin().read_line(&mut username)?;
        let username = username.trim().to_string();

        // Get password
        print_colored(&format!("  {} — Password: ", ask_prompt), Color::Yellow);
        io::stdout().flush()?;
        let mut password = String::new();
        io::stdin().read_line(&mut password)?;
        let password = password.trim().to_string();

        // Build and send the auth message
        let msg = if is_register {
            ClientMessage::Register {
                username: username.clone(),
                password,
            }
        } else {
            ClientMessage::Login {
                username: username.clone(),
                password,
            }
        };

        let mut json = serde_json::to_string(&msg)?;
        json.push('\n');
        writer.write_all(json.as_bytes()).await?;

        // Read response
        line.clear();
        reader.read_line(&mut line).await?;

        if let Ok(response) = serde_json::from_str::<ServerMessage>(&line) {
            display_server_message(&response, "—");
            match &response {
                ServerMessage::LoginSuccess { username } |
                ServerMessage::RegisterSuccess { username } => {
                    return Ok(username.clone());
                }
                _ => {
                    println_colored("  Try again.\n", Color::Yellow);
                    continue;
                }
            }
        }
    }
}

// ──────────────────────────────────────────────
// Main
// ──────────────────────────────────────────────

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _ = crossterm::terminal::enable_raw_mode();
    let _ = crossterm::terminal::disable_raw_mode();

    print_banner();

    // Server address: CLI arg > env var > default
    let addr = std::env::args()
        .nth(1)
        .or_else(|| std::env::var("RUSTCHAT_SERVER").ok())
        .unwrap_or_else(|| "127.0.0.1:8080".to_string());

    print_colored(&format!("  Connecting to {}...", addr), Color::DarkGrey);
    io::stdout().flush()?;

    let stream = match TcpStream::connect(addr).await {
        Ok(s) => {
            println_colored(" connected!", Color::Green);
            s
        }
        Err(e) => {
            println_colored(&format!(" failed: {}", e), Color::Red);
            println_colored(
                "  Make sure the server is running: cargo run",
                Color::Yellow,
            );
            return Ok(());
        }
    };

    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    // ── Phase 1: Auth ────────────────────────────
    let username = authenticate(&mut write_half, &mut reader).await?;

    // ── Phase 2: Main chat loop ──────────────────
    // We need to handle TWO things concurrently:
    //   1. Read from stdin (user typing commands)
    //   2. Read from TCP (server sending messages)
    //
    // We use a dedicated thread for stdin (it's blocking I/O) and
    // feed lines into an async mpsc channel so it plays nicely with tokio.

    let mut active_room = "general".to_string();
    let (stdin_tx, mut stdin_rx) = tokio::sync::mpsc::channel::<String>(32);

    // Drain any buffered messages (auto-join confirmation, history)
    // by reading with a tiny timeout
    let mut buf_line = String::new();

    // Spawn blocking stdin reader
    let _stdin_handle = std::thread::spawn(move || {
        let stdin = io::stdin();
        loop {
            let mut line = String::new();
            match stdin.read_line(&mut line) {
                Ok(0) | Err(_) => break, // EOF or error
                Ok(_) => {
                    if stdin_tx.blocking_send(line).is_err() {
                        break;
                    }
                }
            }
        }
    });

    println!();
    println_colored(
        &format!("  Welcome, {}! You're in #general. Type /help for commands.\n", username),
        Color::Green,
    );
    print_prompt(&active_room);

    // Main event loop: select between stdin input and server messages
    loop {
        tokio::select! {
            // ── Server message arrived ──
            result = reader.read_line(&mut buf_line) => {
                match result {
                    Ok(0) => {
                        println_colored("\n  Server disconnected.", Color::Red);
                        break;
                    }
                    Ok(_) => {
                        if let Ok(msg) = serde_json::from_str::<ServerMessage>(buf_line.trim()) {
                            // Track room switches from JoinRoom confirmations
                            display_server_message(&msg, &active_room);
                        }
                        buf_line.clear();
                    }
                    Err(e) => {
                        println_colored(&format!("\n  Connection error: {}", e), Color::Red);
                        break;
                    }
                }
            }

            // ── User typed something ──
            Some(input) = stdin_rx.recv() => {
                let cmd = parse_input(&input, &active_room);

                match cmd {
                    ParsedCommand::Send(msg) => {
                        let mut json = serde_json::to_string(&msg).unwrap();
                        json.push('\n');
                        if write_half.write_all(json.as_bytes()).await.is_err() {
                            println_colored("\n  Lost connection to server.", Color::Red);
                            break;
                        }
                    }

                    ParsedCommand::SwitchRoom(room) => {
                        active_room = room.clone();
                        print!("\r");
                        let _ = io::stdout().execute(terminal::Clear(terminal::ClearType::CurrentLine));
                        print_colored("  ℹ ", Color::Blue);
                        println!("Switched active room to #{}", room);
                        print_prompt(&active_room);
                    }

                    ParsedCommand::Help => {
                        print!("\r");
                        let _ = io::stdout().execute(terminal::Clear(terminal::ClearType::CurrentLine));
                        print_client_help();
                        print_prompt(&active_room);
                    }

                    ParsedCommand::Quit => {
                        let msg = ClientMessage::Logout;
                        let mut json = serde_json::to_string(&msg).unwrap();
                        json.push('\n');
                        let _ = write_half.write_all(json.as_bytes()).await;
                        println_colored("\n  Goodbye! 👋\n", Color::Green);
                        break;
                    }

                    ParsedCommand::Invalid(err) => {
                        if !err.is_empty() {
                            print!("\r");
                            let _ = io::stdout().execute(terminal::Clear(terminal::ClearType::CurrentLine));
                            print_colored("  ✗ ", Color::Red);
                            println!("{}", err);
                        }
                        print_prompt(&active_room);
                    }
                }
            }
        }
    }

    Ok(())
}
