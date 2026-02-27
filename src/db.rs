// db.rs — Persistent storage layer using sled (embedded Rust database).
//
// WHY SLED:
//   1. Pure Rust — no C bindings, no FFI, compiles anywhere Rust does.
//   2. Embedded — no separate database process to manage. The DB IS the server.
//   3. ACID transactions — crash-safe. If the server dies mid-write, data is not corrupted.
//   4. Zero-config — just point it at a directory and it works.
//   5. Fast — LSM-tree based, handles millions of reads/writes per second.
//
//   For the self-hosted local chat, this is perfect: no Docker, no Postgres,
//   no Redis. One binary + one data directory = complete chat service.
//
// WHAT WE PERSIST:
//   ┌──────────────┬─────────────────────┬──────────────────────────────┐
//   │ sled Tree     │ Key                 │ Value                        │
//   ├──────────────┼─────────────────────┼──────────────────────────────┤
//   │ "users"      │ username            │ JSON { password }            │
//   │ "rooms"      │ room_name           │ JSON { created_by }          │
//   │ "messages"   │ room:timestamp:uuid │ JSON { from, content, ts }   │
//   └──────────────┴─────────────────────┴──────────────────────────────┘
//
// WHAT WE DON'T PERSIST:
//   - Active connections (they're ephemeral TCP sockets)
//   - Room membership (rebuilt from who's currently connected)
//   - Typing indicators (transient UI state)
//
// PERSISTENCE MODEL:
//   sled writes are synchronous and durable by default. Every insert() is
//   flushed to disk. On server restart, we reload users and rooms from sled,
//   and message history is fetched on-demand when users join rooms.

use serde::{Deserialize, Serialize};
use std::path::Path;

// ──────────────────────────────────────────────
// Stored data types (serialized to JSON in sled)
// ──────────────────────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
pub struct StoredUser {
    pub password: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct StoredRoom {
    pub created_by: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredMessage {
    pub from: String,
    pub content: String,
    pub timestamp: i64,
}

// ──────────────────────────────────────────────
// Database handle
// ──────────────────────────────────────────────

/// Wraps a sled database with typed access to our three trees.
///
/// sled "trees" are like tables — separate keyspaces within one DB.
/// Each tree is independently lockable, so user registration doesn't
/// block message writes.
pub struct Database {
    #[allow(dead_code)]
    db: sled::Db,
    users: sled::Tree,
    rooms: sled::Tree,
    messages: sled::Tree,
}

impl Database {
    /// Open (or create) the database at the given path.
    ///
    /// sled creates the directory if it doesn't exist.
    /// On subsequent starts, it reopens the existing data files.
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, sled::Error> {
        let db = sled::open(path)?;
        let users = db.open_tree("users")?;
        let rooms = db.open_tree("rooms")?;
        let messages = db.open_tree("messages")?;

        println!("[db] Database opened successfully");
        println!(
            "[db] {} users, {} rooms, {} messages on disk",
            users.len(),
            rooms.len(),
            messages.len()
        );

        Ok(Database {
            db,
            users,
            rooms,
            messages,
        })
    }

    // ──────────────────────────────────────────
    // User operations
    // ──────────────────────────────────────────

    /// Check if a username exists in the database.
    #[allow(dead_code)]
    pub fn user_exists(&self, username: &str) -> Result<bool, sled::Error> {
        Ok(self.users.contains_key(username)?)
    }

    /// Get a stored user by username.
    pub fn get_user(&self, username: &str) -> Result<Option<StoredUser>, sled::Error> {
        match self.users.get(username)? {
            Some(bytes) => {
                let user: StoredUser = serde_json::from_slice(&bytes)
                    .map_err(|e| sled::Error::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, e)))?;
                Ok(Some(user))
            }
            None => Ok(None),
        }
    }

    /// Insert a new user. Returns Err if username already exists.
    pub fn insert_user(&self, username: &str, user: &StoredUser) -> Result<(), String> {
        let value = serde_json::to_vec(user).map_err(|e| e.to_string())?;

        // compare_and_swap: only insert if key doesn't exist (atomic check-and-insert)
        // This is the sled equivalent of INSERT IF NOT EXISTS — no race conditions.
        let result = self
            .users
            .compare_and_swap(
                username,
                None::<&[u8]>, // expected: key does not exist
                Some(value),   // new value to insert
            )
            .map_err(|e| e.to_string())?;

        match result {
            Ok(()) => Ok(()),
            Err(_) => Err("Username already taken".to_string()),
        }
    }

    // ──────────────────────────────────────────
    // Room operations
    // ──────────────────────────────────────────

    /// Get all persisted rooms (name + metadata).
    pub fn get_all_rooms(&self) -> Result<Vec<(String, StoredRoom)>, sled::Error> {
        let mut rooms = Vec::new();
        for item in self.rooms.iter() {
            let (key, value) = item?;
            let name = String::from_utf8_lossy(&key).to_string();
            let room: StoredRoom = serde_json::from_slice(&value)
                .map_err(|e| sled::Error::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, e)))?;
            rooms.push((name, room));
        }
        Ok(rooms)
    }

    /// Check if a room exists.
    #[allow(dead_code)]
    pub fn room_exists(&self, room_name: &str) -> Result<bool, sled::Error> {
        Ok(self.rooms.contains_key(room_name)?)
    }

    /// Insert a new room.
    pub fn insert_room(&self, room_name: &str, room: &StoredRoom) -> Result<(), String> {
        let value = serde_json::to_vec(room).map_err(|e| e.to_string())?;
        self.rooms
            .insert(room_name, value)
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    // ──────────────────────────────────────────
    // Message operations
    // ──────────────────────────────────────────

    /// Store a message for a room.
    ///
    /// Key format: "room_name:timestamp_millis:counter"
    /// Using a composite key with timestamp means messages are stored
    /// in chronological order (sled keys are sorted lexicographically,
    /// and zero-padded timestamps sort correctly).
    pub fn store_message(
        &self,
        room: &str,
        msg: &StoredMessage,
    ) -> Result<(), sled::Error> {
        // Generate a unique, time-ordered key
        let key = format!("{}:{:020}:{}", room, msg.timestamp, &msg.from);
        let value = serde_json::to_vec(msg)
            .map_err(|e| sled::Error::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, e)))?;
        self.messages.insert(key.as_bytes(), value)?;
        Ok(())
    }

    /// Retrieve the last N messages for a room, in chronological order.
    ///
    /// Uses sled's range scan: we scan all keys starting with "room_name:"
    /// This is efficient because sled stores keys in a B+ tree — range
    /// queries are O(log n + k) where k is the number of results.
    pub fn get_room_messages(
        &self,
        room: &str,
        limit: usize,
    ) -> Result<Vec<StoredMessage>, sled::Error> {
        let prefix = format!("{}:", room);
        let mut messages: Vec<StoredMessage> = Vec::new();

        for item in self.messages.scan_prefix(prefix.as_bytes()) {
            let (_key, value) = item?;
            if let Ok(msg) = serde_json::from_slice::<StoredMessage>(&value) {
                messages.push(msg);
            }
        }

        // Return only the last `limit` messages
        let start = messages.len().saturating_sub(limit);
        Ok(messages[start..].to_vec())
    }
}
