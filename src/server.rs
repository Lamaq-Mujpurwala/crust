// server.rs — The brain of the chat service.
//
// This module owns ALL shared state: users, rooms, and active connections.
// Every operation on state goes through ServerState methods, which handle
// locking, validation, and broadcasting internally.
//
// CONCURRENCY MODEL:
//   We use tokio::sync::RwLock (not std::sync::Mutex) because:
//   1. RwLock allows MULTIPLE concurrent readers (e.g., 1000 users listing rooms
//      simultaneously) while blocking only for writes.
//   2. tokio's RwLock is async-aware — it won't block the executor thread while waiting.
//   3. Each data structure (users, rooms, connections) has its OWN lock, so a user
//      registering doesn't block message delivery to rooms.
//
// PERSISTENCE:
//   The sled database (db.rs) is the source of truth for users, rooms, and messages.
//   In-memory state (RwLock<HashMap>) is a HOT CACHE over the database, rebuilt on startup.
//   Writes go to BOTH memory AND disk. Reads come from memory for speed.
//   On server restart: users + rooms are reloaded from sled, connections are empty (ephemeral).
//
// DESIGN FOR SCALABILITY:
//   All methods take &self — they don't own the data. The Arc<ServerState> is cloned
//   into each connection task. When we move to Redis/Postgres, we replace the internals
//   of these methods without changing the handler layer at all.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, RwLock};

use crate::db::{Database, StoredMessage, StoredRoom, StoredUser};
use crate::protocol::*;

// ──────────────────────────────────────────────
// Configuration constants
// ──────────────────────────────────────────────

/// Max messages retained per room (ring buffer). Oldest are evicted.
const MAX_ROOM_HISTORY: usize = 100;

/// Max rooms a single user can join simultaneously.
const MAX_ROOMS_PER_USER: usize = 20;

/// Max length for usernames.
const MAX_USERNAME_LEN: usize = 32;

/// Min length for passwords.
const MIN_PASSWORD_LEN: usize = 4;

/// Max length for a single message.
const MAX_MESSAGE_LEN: usize = 2000;

/// Max room name length.
const MAX_ROOM_NAME_LEN: usize = 32;

// ──────────────────────────────────────────────
// Internal data structures
// ──────────────────────────────────────────────

/// A chat room. Members are runtime state, metadata is persisted in sled.
pub struct Room {
    pub name: String,
    pub members: HashSet<String>,
    pub created_by: String,
}

/// An active TCP connection. Each user gets one.
/// The `tx` channel is how we deliver messages to this user's writer task.
pub struct Connection {
    pub tx: mpsc::UnboundedSender<ServerMessage>,
    /// Rooms this connection is currently in (denormalized for fast cleanup)
    pub rooms: HashSet<String>,
}

// ──────────────────────────────────────────────
// Server state
// ──────────────────────────────────────────────

/// Central state shared across all connection tasks via Arc.
///
/// PERSISTENCE: The sled Database is the source of truth for users, rooms, and messages.
/// In-memory rooms are a hot cache — rebuilt from sled on startup.
/// Connections are purely ephemeral (TCP sockets disappear on disconnect).
pub struct ServerState {
    /// Persistent storage — users, rooms, messages on disk
    db: Database,
    /// Active rooms: room_name → Room (loaded from DB on startup, updated in memory + DB)
    rooms: RwLock<HashMap<String, Room>>,
    /// Active connections: username → Connection (ephemeral, not persisted)
    connections: RwLock<HashMap<String, Connection>>,
}

/// Get current Unix timestamp in seconds
fn now_timestamp() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

impl ServerState {
    /// Create server state with a sled database at the given path, wrapped in Arc.
    ///
    /// Opens (or creates) the database, then loads persisted rooms into memory.
    /// Default rooms "general" and "rust" are created if they don't exist yet.
    pub fn new(db_path: &str) -> Result<Arc<Self>, Box<dyn std::error::Error>> {
        let db = Database::open(db_path)?;

        // Load persisted rooms into the in-memory HashMap
        let mut rooms_map = HashMap::new();
        for (name, stored) in db.get_all_rooms()? {
            rooms_map.insert(
                name.clone(),
                Room {
                    name,
                    members: HashSet::new(),
                    created_by: stored.created_by,
                },
            );
        }
        println!("[init] Loaded {} rooms from database", rooms_map.len());

        // Ensure default rooms exist
        for room_name in &["general", "rust"] {
            if !rooms_map.contains_key(*room_name) {
                db.insert_room(room_name, &StoredRoom {
                    created_by: "system".to_string(),
                })?;
                rooms_map.insert(
                    room_name.to_string(),
                    Room {
                        name: room_name.to_string(),
                        members: HashSet::new(),
                        created_by: "system".to_string(),
                    },
                );
                println!("[init] Created default room: {}", room_name);
            }
        }

        Ok(Arc::new(Self {
            db,
            rooms: RwLock::new(rooms_map),
            connections: RwLock::new(HashMap::new()),
        }))
    }

    // ──────────────────────────────────────────
    // Authentication
    // ──────────────────────────────────────────

    /// Register a new user account.
    /// Validates username/password, persists to sled database.
    pub async fn register(&self, username: &str, password: &str) -> Result<(), String> {
        // Input validation — fail fast before touching the database
        if username.is_empty() || username.len() > MAX_USERNAME_LEN {
            return Err(format!(
                "Username must be 1-{} characters",
                MAX_USERNAME_LEN
            ));
        }
        if !username
            .chars()
            .all(|c| c.is_alphanumeric() || c == '_')
        {
            return Err(
                "Username can only contain letters, numbers, and underscores".to_string(),
            );
        }
        if password.len() < MIN_PASSWORD_LEN {
            return Err(format!(
                "Password must be at least {} characters",
                MIN_PASSWORD_LEN
            ));
        }

        // Persist to sled — atomic check-and-insert via compare_and_swap
        self.db.insert_user(username, &StoredUser {
            password: password.to_string(),
        })?;

        println!("[auth] New user registered: {}", username);
        Ok(())
    }

    /// Authenticate credentials for login.
    /// Reads user from sled, checks password, verifies no duplicate active session.
    pub async fn authenticate(&self, username: &str, password: &str) -> Result<(), String> {
        // Read user from persistent storage
        let user = self.db.get_user(username)
            .map_err(|e| format!("Database error: {}", e))?
            .ok_or_else(|| "User not found. Register first.".to_string())?;

        if user.password != password {
            return Err("Invalid password".to_string());
        }

        // Check no duplicate active session
        let conns = self.connections.read().await;
        if conns.contains_key(username) {
            return Err("User already connected from another session".to_string());
        }
        Ok(())
    }

    // ──────────────────────────────────────────
    // Connection management
    // ──────────────────────────────────────────

    /// Register a new active connection after successful authentication.
    pub async fn add_connection(
        &self,
        username: &str,
        tx: mpsc::UnboundedSender<ServerMessage>,
    ) {
        let mut conns = self.connections.write().await;
        conns.insert(
            username.to_string(),
            Connection {
                tx,
                rooms: HashSet::new(),
            },
        );
    }

    /// Send a message to a specific connected user.
    /// If the user is offline or the channel is broken, silently fails.
    /// This is intentional: we don't want a dead connection to crash the sender.
    pub async fn send_to_user(&self, username: &str, msg: ServerMessage) {
        let conns = self.connections.read().await;
        if let Some(conn) = conns.get(username) {
            // send() fails if receiver is dropped — that's fine, ignore it
            let _ = conn.tx.send(msg);
        }
    }

    /// Clean up everything when a user disconnects:
    /// 1. Leave all rooms (which broadcasts departure to each room)
    /// 2. Remove the connection entry
    pub async fn disconnect(&self, username: &str) {
        // Step 1: Get list of rooms to leave
        let rooms_to_leave = {
            let conns = self.connections.read().await;
            match conns.get(username) {
                Some(conn) => conn.rooms.clone(),
                None => return,
            }
        };

        // Step 2: Leave each room (this broadcasts UserLeft to room members)
        for room in &rooms_to_leave {
            let _ = self.leave_room(username, room).await;
        }

        // Step 3: Remove connection
        let mut conns = self.connections.write().await;
        conns.remove(username);
        println!("[conn] Connection removed for: {}", username);
    }

    // ──────────────────────────────────────────
    // Room operations
    // ──────────────────────────────────────────

    /// Create a new chat room.
    pub async fn create_room(&self, creator: &str, room_name: &str) -> Result<(), String> {
        if room_name.is_empty() || room_name.len() > MAX_ROOM_NAME_LEN {
            return Err(format!(
                "Room name must be 1-{} characters",
                MAX_ROOM_NAME_LEN
            ));
        }
        if !room_name
            .chars()
            .all(|c| c.is_alphanumeric() || c == '_' || c == '-')
        {
            return Err(
                "Room name can only contain letters, numbers, underscores, and hyphens"
                    .to_string(),
            );
        }

        let mut rooms = self.rooms.write().await;
        if rooms.contains_key(room_name) {
            return Err(format!("Room '{}' already exists", room_name));
        }

        // Persist to sled first — if this fails, we don't update memory
        self.db.insert_room(room_name, &StoredRoom {
            created_by: creator.to_string(),
        })?;

        rooms.insert(
            room_name.to_string(),
            Room {
                name: room_name.to_string(),
                members: HashSet::new(),
                created_by: creator.to_string(),
            },
        );

        println!("[room] '{}' created by {}", room_name, creator);
        Ok(())
    }

    /// Join a room. Delivers message history and notifies existing members.
    pub async fn join_room(&self, username: &str, room_name: &str) -> Result<(), String> {
        // Check room limit per user
        {
            let conns = self.connections.read().await;
            if let Some(conn) = conns.get(username) {
                if conn.rooms.len() >= MAX_ROOMS_PER_USER {
                    return Err(format!(
                        "Cannot join more than {} rooms",
                        MAX_ROOMS_PER_USER
                    ));
                }
            }
        }

        // Add user to room, get history from persistent storage
        let (history, member_count) = {
            let mut rooms = self.rooms.write().await;
            let room = rooms
                .get_mut(room_name)
                .ok_or_else(|| format!("Room '{}' does not exist", room_name))?;

            if !room.members.insert(username.to_string()) {
                return Err(format!("Already in room '{}'", room_name));
            }

            // Load message history from sled instead of in-memory VecDeque
            let stored_msgs = self.db.get_room_messages(room_name, MAX_ROOM_HISTORY)
                .unwrap_or_default();
            let history: Vec<HistoryMessage> = stored_msgs
                .into_iter()
                .map(|m| HistoryMessage {
                    from: m.from,
                    content: m.content,
                    timestamp: m.timestamp,
                })
                .collect();

            let count = room.members.len();
            (history, count)
        };
        // rooms lock released here

        // Track room in the user's connection
        {
            let mut conns = self.connections.write().await;
            if let Some(conn) = conns.get_mut(username) {
                conn.rooms.insert(room_name.to_string());
            }
        }

        // Send message history to the joining user
        if !history.is_empty() {
            self.send_to_user(
                username,
                ServerMessage::MessageHistory {
                    room: room_name.to_string(),
                    messages: history,
                },
            )
            .await;
        }

        // Notify all OTHER room members that someone joined
        self.broadcast_to_room(
            room_name,
            ServerMessage::UserJoined {
                room: room_name.to_string(),
                username: username.to_string(),
            },
            Some(username),
        )
        .await;

        // Confirm to the joining user
        self.send_to_user(
            username,
            ServerMessage::SystemMessage {
                content: format!(
                    "Joined '{}'. {} user(s) in room.",
                    room_name, member_count
                ),
            },
        )
        .await;

        println!("[room] {} joined '{}'", username, room_name);
        Ok(())
    }

    /// Leave a room. Notifies remaining members.
    pub async fn leave_room(&self, username: &str, room_name: &str) -> Result<(), String> {
        // Remove user from room
        {
            let mut rooms = self.rooms.write().await;
            let room = rooms
                .get_mut(room_name)
                .ok_or_else(|| format!("Room '{}' does not exist", room_name))?;

            if !room.members.remove(username) {
                return Err(format!("Not in room '{}'", room_name));
            }
        }

        // Update connection's room set
        {
            let mut conns = self.connections.write().await;
            if let Some(conn) = conns.get_mut(username) {
                conn.rooms.remove(room_name);
            }
        }

        // Notify remaining members
        self.broadcast_to_room(
            room_name,
            ServerMessage::UserLeft {
                room: room_name.to_string(),
                username: username.to_string(),
            },
            None,
        )
        .await;

        println!("[room] {} left '{}'", username, room_name);
        Ok(())
    }

    /// List all rooms with metadata.
    pub async fn list_rooms(&self) -> Vec<RoomInfo> {
        let rooms = self.rooms.read().await;
        rooms
            .values()
            .map(|r| RoomInfo {
                name: r.name.clone(),
                member_count: r.members.len(),
                created_by: r.created_by.clone(),
            })
            .collect()
    }

    /// List online users in a specific room.
    pub async fn list_users(&self, room_name: &str) -> Result<Vec<String>, String> {
        let rooms = self.rooms.read().await;
        let room = rooms
            .get(room_name)
            .ok_or_else(|| format!("Room '{}' does not exist", room_name))?;
        Ok(room.members.iter().cloned().collect())
    }

    // ──────────────────────────────────────────
    // Messaging
    // ──────────────────────────────────────────

    /// Send a message to a room. Validates membership, stores in history, broadcasts.
    pub async fn send_room_message(
        &self,
        username: &str,
        room_name: &str,
        content: &str,
    ) -> Result<(), String> {
        if content.is_empty() {
            return Err("Message cannot be empty".to_string());
        }
        if content.len() > MAX_MESSAGE_LEN {
            return Err(format!(
                "Message too long (max {} characters)",
                MAX_MESSAGE_LEN
            ));
        }

        let timestamp = now_timestamp();

        // Validate membership and persist message
        {
            let rooms = self.rooms.read().await;
            let room = rooms
                .get(room_name)
                .ok_or_else(|| format!("Room '{}' does not exist", room_name))?;

            if !room.members.contains(username) {
                return Err(format!("You are not in room '{}'", room_name));
            }
        }

        // Persist message to sled (survives server restart)
        let _ = self.db.store_message(room_name, &StoredMessage {
            from: username.to_string(),
            content: content.to_string(),
            timestamp,
        });

        // Broadcast to all room members (including sender for consistency)
        self.broadcast_to_room(
            room_name,
            ServerMessage::RoomMessage {
                room: room_name.to_string(),
                from: username.to_string(),
                content: content.to_string(),
                timestamp,
            },
            None, // include everyone — sender sees their own message confirmed
        )
        .await;

        Ok(())
    }

    /// Send a private message to another online user.
    pub async fn send_direct_message(
        &self,
        from: &str,
        to: &str,
        content: &str,
    ) -> Result<(), String> {
        if content.is_empty() {
            return Err("Message cannot be empty".to_string());
        }
        if content.len() > MAX_MESSAGE_LEN {
            return Err(format!(
                "Message too long (max {} characters)",
                MAX_MESSAGE_LEN
            ));
        }
        if from == to {
            return Err("Cannot send a message to yourself".to_string());
        }

        let timestamp = now_timestamp();

        // Check recipient is online and send
        let conns = self.connections.read().await;
        if !conns.contains_key(to) {
            return Err(format!("User '{}' is not online", to));
        }

        let msg = ServerMessage::DirectMessage {
            from: from.to_string(),
            content: content.to_string(),
            timestamp,
        };

        if let Some(conn) = conns.get(to) {
            let _ = conn.tx.send(msg);
        }

        Ok(())
    }

    /// Broadcast a typing indicator to a room.
    pub async fn broadcast_typing(
        &self,
        username: &str,
        room_name: &str,
    ) -> Result<(), String> {
        {
            let rooms = self.rooms.read().await;
            let room = rooms
                .get(room_name)
                .ok_or_else(|| format!("Room '{}' does not exist", room_name))?;
            if !room.members.contains(username) {
                return Err(format!("You are not in room '{}'", room_name));
            }
        }

        self.broadcast_to_room(
            room_name,
            ServerMessage::UserTyping {
                room: room_name.to_string(),
                username: username.to_string(),
            },
            Some(username),
        )
        .await;

        Ok(())
    }

    // ──────────────────────────────────────────
    // Internal helpers
    // ──────────────────────────────────────────

    /// Broadcast a message to all members of a room.
    /// If `exclude` is Some(username), that user won't receive the message.
    ///
    /// PERF NOTE: We hold the connections read lock while iterating members.
    /// This is O(n) where n = room members. For rooms with 10K+ members,
    /// we'd want to batch sends or use a dedicated broadcast task.
    async fn broadcast_to_room(
        &self,
        room_name: &str,
        msg: ServerMessage,
        exclude: Option<&str>,
    ) {
        // Get member list (short-lived read lock on rooms)
        let members = {
            let rooms = self.rooms.read().await;
            match rooms.get(room_name) {
                Some(room) => room.members.clone(),
                None => return,
            }
        };

        // Send to each member (read lock on connections)
        let conns = self.connections.read().await;
        for member in &members {
            if exclude.is_some_and(|ex| ex == member) {
                continue;
            }
            if let Some(conn) = conns.get(member) {
                let _ = conn.tx.send(msg.clone());
            }
        }
    }
}
