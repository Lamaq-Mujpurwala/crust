// handler.rs — Command dispatcher.
//
// This module is the "router" between the protocol layer and server state.
// It receives a deserialized ClientMessage, applies business rules
// (rate limiting, permission checks), and calls the right ServerState method.
//
// WHY A SEPARATE HANDLER:
//   Separation of concerns. The server module manages state; the handler decides
//   WHAT to do with an incoming message. When we add features (e.g., message
//   editing, reactions, file uploads), we add match arms here without touching
//   the connection lifecycle in main.rs or the state management in server.rs.
//
//   In a production service, this is where middleware (logging, metrics,
//   authorization checks) would plug in.

use std::sync::Arc;

use crate::protocol::*;
use crate::rate_limiter::RateLimiter;
use crate::server::ServerState;

/// Process a single client message from an authenticated user.
///
/// This function never returns errors to the caller — it sends error
/// messages directly to the user via their channel. This keeps the
/// connection loop in main.rs clean.
pub async fn handle_message(
    state: &Arc<ServerState>,
    username: &str,
    msg: ClientMessage,
    rate_limiter: &RateLimiter,
) {
    // Rate limiting: typing indicators are exempt (they're high-frequency
    // but low-impact), everything else costs 1 token.
    let is_typing = matches!(msg, ClientMessage::Typing { .. });
    if !is_typing && !rate_limiter.check(username) {
        state
            .send_to_user(
                username,
                ServerMessage::Error {
                    message: "Rate limit exceeded. Please slow down.".to_string(),
                },
            )
            .await;
        return;
    }

    match msg {
        // ── Room operations ──────────────────────────

        ClientMessage::CreateRoom { name } => {
            match state.create_room(username, &name).await {
                Ok(()) => {
                    state
                        .send_to_user(
                            username,
                            ServerMessage::SystemMessage {
                                content: format!("Room '{}' created successfully", name),
                            },
                        )
                        .await;
                }
                Err(e) => send_error(state, username, e).await,
            }
        }

        ClientMessage::JoinRoom { room } => {
            if let Err(e) = state.join_room(username, &room).await {
                send_error(state, username, e).await;
            }
        }

        ClientMessage::LeaveRoom { room } => {
            if room == "general" {
                send_error(
                    state,
                    username,
                    "Cannot leave the general room".to_string(),
                )
                .await;
                return;
            }
            if let Err(e) = state.leave_room(username, &room).await {
                send_error(state, username, e).await;
            }
        }

        ClientMessage::ListRooms => {
            let rooms = state.list_rooms().await;
            state
                .send_to_user(username, ServerMessage::RoomList { rooms })
                .await;
        }

        ClientMessage::ListUsers { room } => {
            match state.list_users(&room).await {
                Ok(users) => {
                    state
                        .send_to_user(username, ServerMessage::UserList { room, users })
                        .await;
                }
                Err(e) => send_error(state, username, e).await,
            }
        }

        // ── Messaging ────────────────────────────────

        ClientMessage::SendMessage { room, content } => {
            if let Err(e) = state.send_room_message(username, &room, &content).await {
                send_error(state, username, e).await;
            }
        }

        ClientMessage::DirectMessage { to, content } => {
            match state.send_direct_message(username, &to, &content).await {
                Ok(()) => {
                    state
                        .send_to_user(
                            username,
                            ServerMessage::SystemMessage {
                                content: format!("DM sent to {}", to),
                            },
                        )
                        .await;
                }
                Err(e) => send_error(state, username, e).await,
            }
        }

        ClientMessage::Typing { room } => {
            // Typing fails silently — no point spamming error messages for a UX hint
            let _ = state.broadcast_typing(username, &room).await;
        }

        // ── Session ──────────────────────────────────

        ClientMessage::Logout => {
            // Handled in main.rs before reaching here, but just in case:
            state
                .send_to_user(
                    username,
                    ServerMessage::SystemMessage {
                        content: "Goodbye!".to_string(),
                    },
                )
                .await;
        }

        // ── Help ─────────────────────────────────

        ClientMessage::Help => {
            let help_text = [
                "",
                "╔══════════════════════════════════════════════════════════════╗",
                "║                    RustChat Command Reference               ║",
                "╠══════════════════════════════════════════════════════════════╣",
                "║                                                             ║",
                "║  MESSAGING                                                  ║",
                "║  ─────────                                                  ║",
                "║  Send a message to a room:                                  ║",
                "║    {\"type\":\"send_message\",\"room\":\"general\",              ║",
                "║     \"content\":\"Hello!\"}                                    ║",
                "║                                                             ║",
                "║  Send a direct message to a user:                           ║",
                "║    {\"type\":\"direct_message\",\"to\":\"username\",            ║",
                "║     \"content\":\"Hey!\"}                                      ║",
                "║                                                             ║",
                "║  Notify a room you're typing:                               ║",
                "║    {\"type\":\"typing\",\"room\":\"general\"}                    ║",
                "║                                                             ║",
                "║  ROOMS                                                      ║",
                "║  ─────                                                      ║",
                "║  List all rooms:                                            ║",
                "║    {\"type\":\"list_rooms\"}                                   ║",
                "║                                                             ║",
                "║  Create a new room:                                         ║",
                "║    {\"type\":\"create_room\",\"name\":\"room-name\"}             ║",
                "║                                                             ║",
                "║  Join a room:                                               ║",
                "║    {\"type\":\"join_room\",\"room\":\"room-name\"}               ║",
                "║                                                             ║",
                "║  Leave a room:                                              ║",
                "║    {\"type\":\"leave_room\",\"room\":\"room-name\"}              ║",
                "║                                                             ║",
                "║  List users in a room:                                      ║",
                "║    {\"type\":\"list_users\",\"room\":\"general\"}                ║",
                "║                                                             ║",
                "║  SESSION                                                    ║",
                "║  ───────                                                    ║",
                "║  Show this help:                                            ║",
                "║    {\"type\":\"help\"}   or just type:  /help                  ║",
                "║                                                             ║",
                "║  Disconnect:                                                ║",
                "║    {\"type\":\"logout\"}                                       ║",
                "║                                                             ║",
                "╚══════════════════════════════════════════════════════════════╝",
                "",
            ]
            .join("\n");

            state
                .send_to_user(
                    username,
                    ServerMessage::SystemMessage {
                        content: help_text,
                    },
                )
                .await;
        }

        // Login/Register after already authenticated
        ClientMessage::Login { .. } | ClientMessage::Register { .. } => {
            send_error(state, username, "Already authenticated".to_string()).await;
        }
    }
}

/// Helper: send an error message to a user.
async fn send_error(state: &Arc<ServerState>, username: &str, message: String) {
    state
        .send_to_user(username, ServerMessage::Error { message })
        .await;
}
