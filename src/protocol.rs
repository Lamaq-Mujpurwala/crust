// protocol.rs — The language our server and clients speak.
//
// Every message over the wire is a single JSON object terminated by a newline.
// Using serde's internally-tagged enum representation:
//   {"type": "send_message", "room": "general", "content": "hello"}
//
// WHY THIS MATTERS:
// - Our v1 used fragile string slicing (`line[6..]`). One malformed input = panic.
// - JSON gives us structured parsing, type safety, and browser compatibility.
// - serde does zero-copy deserialization where possible — no performance tax.

use serde::{Deserialize, Serialize};

// ──────────────────────────────────────────────
// Client → Server messages
// ──────────────────────────────────────────────

/// Every message a client can send to the server.
/// The `type` field in JSON determines which variant is deserialized.
///
/// Examples:
///   {"type": "register", "username": "alice", "password": "secret123"}
///   {"type": "send_message", "room": "general", "content": "hello world"}
///   {"type": "list_rooms"}
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMessage {
    /// Register a new account
    Register {
        username: String,
        password: String,
    },
    /// Login with existing credentials
    Login {
        username: String,
        password: String,
    },
    /// Join an existing room (receives message history on join)
    JoinRoom {
        room: String,
    },
    /// Leave a room (cannot leave "general")
    LeaveRoom {
        room: String,
    },
    /// Send a message to a room you've joined
    SendMessage {
        room: String,
        content: String,
    },
    /// Send a private message to another online user
    DirectMessage {
        to: String,
        content: String,
    },
    /// Create a new room
    CreateRoom {
        name: String,
    },
    /// List all available rooms
    ListRooms,
    /// List users in a specific room
    ListUsers {
        room: String,
    },
    /// Notify a room that you're typing
    Typing {
        room: String,
    },
    /// Show all available commands
    Help,
    /// Gracefully disconnect
    Logout,
}

// ──────────────────────────────────────────────
// Server → Client messages
// ──────────────────────────────────────────────

/// Every message the server can send to a client.
/// Must be Clone because we broadcast the same message to multiple users.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    /// Authentication succeeded (login)
    LoginSuccess {
        username: String,
    },
    /// Registration succeeded (and auto-logged in)
    RegisterSuccess {
        username: String,
    },
    /// Something went wrong — the `message` field explains what
    Error {
        message: String,
    },
    /// A message in a room from another user
    RoomMessage {
        room: String,
        from: String,
        content: String,
        timestamp: i64,
    },
    /// A private message from another user
    DirectMessage {
        from: String,
        content: String,
        timestamp: i64,
    },
    /// A user joined a room you're in
    UserJoined {
        room: String,
        username: String,
    },
    /// A user left a room you're in
    UserLeft {
        room: String,
        username: String,
    },
    /// Response to list_rooms
    RoomList {
        rooms: Vec<RoomInfo>,
    },
    /// Response to list_users
    UserList {
        room: String,
        users: Vec<String>,
    },
    /// A user is typing in a room
    UserTyping {
        room: String,
        username: String,
    },
    /// Message history delivered when joining a room
    MessageHistory {
        room: String,
        messages: Vec<HistoryMessage>,
    },
    /// System notification (join confirmations, DM confirmations, etc.)
    SystemMessage {
        content: String,
    },
}

// ──────────────────────────────────────────────
// Supporting types
// ──────────────────────────────────────────────

/// Room metadata returned in room listings
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoomInfo {
    pub name: String,
    pub member_count: usize,
    pub created_by: String,
}

/// A single message from room history
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoryMessage {
    pub from: String,
    pub content: String,
    pub timestamp: i64,
}
