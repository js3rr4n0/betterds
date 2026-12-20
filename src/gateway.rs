//! WebSocket gateway: one reader loop and one writer task per connection.

use crate::state::{AppError, QUEUE, State, error_frame};
use axum::extract::State as Ax;
use axum::extract::ws::{Message as WsMsg, WebSocket, WebSocketUpgrade};
use axum::response::Response;
use betterds::proto::{self, ClientFrame, op};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

pub async fn upgrade(ws: WebSocketUpgrade, Ax(state): Ax<Arc<State>>) -> Response {
    // tungstenite defaults to 128 KiB read + 128 KiB write buffers per socket.
    // Chat frames are ~50 bytes, so that's almost all waste: 4 KiB/8 KiB here.
    // The 1 MiB write cap bounds what a stalled client can pin in memory.
    ws.max_message_size(64 * 1024)
        .max_frame_size(64 * 1024)
        .read_buffer_size(4 * 1024)
        .write_buffer_size(8 * 1024)
        .max_write_buffer_size(1024 * 1024)
        .on_upgrade(move |sock| run(sock, state))
}

/// Token bucket: `burst` actions, refilled at `per_sec`.
struct Bucket {
    tokens: f32,
    last: Instant,
    burst: f32,
    per_sec: f32,
}

impl Bucket {
    fn new(burst: f32, per_sec: f32) -> Self {
        Bucket {
            tokens: burst,
            last: Instant::now(),
            burst,
            per_sec,
        }
    }
    fn take(&mut self) -> bool {
        let now = Instant::now();
        self.tokens = (self.tokens + now.duration_since(self.last).as_secs_f32() * self.per_sec)
            .min(self.burst);
        self.last = now;
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

async fn run(sock: WebSocket, state: Arc<State>) {
    let (mut sink, mut stream) = sock.split();

    // 1. Identify within 10s.
    let user_id = match tokio::time::timeout(Duration::from_secs(10), stream.next()).await {
        Ok(Some(Ok(WsMsg::Binary(b)))) => match proto::decode::<ClientFrame>(&b) {
            Ok(ClientFrame::Identify { token }) => state.auth(&token),
            _ => None,
        },
        _ => None,
    };
    let Some(user_id) = user_id else {
        let _ = sink
            .send(WsMsg::Binary(error_frame(401, "identify failed")))
            .await;
        return;
    };

    // 2. Register; the writer drains our bounded queue into the socket.
    // The session map holds the only strong Sender. Kicking a slow client
    // drops it, which ends `rx` and closes the socket; we keep a weak handle.
    let (tx, mut rx) = mpsc::channel::<Bytes>(QUEUE);
    let weak = tx.downgrade();
    let conn = state.connect(user_id, tx);
    let writer = tokio::spawn(async move {
        let mut ping = tokio::time::interval(Duration::from_secs(30));
        ping.tick().await;
        loop {
            tokio::select! {
                msg = rx.recv() => match msg {
                    Some(b) => {
                        // Batch: push everything already queued, flush once.
                        if sink.feed(WsMsg::Binary(b)).await.is_err() { break; }
                        while let Ok(b) = rx.try_recv() {
                            if sink.feed(WsMsg::Binary(b)).await.is_err() { return; }
                        }
                        if sink.flush().await.is_err() { break; }
                    }
                    None => break, // kicked (queue overflow) or shutting down
                },
                _ = ping.tick() => {
                    if sink.send(WsMsg::Ping(Bytes::new())).await.is_err() { break; }
                }
            }
        }
        let _ = sink.close().await;
    });

    // 3. Read loop.
    let no_limit = std::env::var_os("BETTERDS_NO_RATELIMIT").is_some();
    let mut msg_bucket = Bucket::new(10.0, 2.0);
    let mut misc_bucket = Bucket::new(20.0, 5.0);
    while let Ok(Some(Ok(m))) = tokio::time::timeout(Duration::from_secs(90), stream.next()).await {
        let b = match m {
            WsMsg::Binary(b) => b,
            WsMsg::Close(_) => break,
            _ => continue, // pong/ping handled by axum
        };
        let frame = match proto::decode::<ClientFrame>(&b) {
            Ok(f) => f,
            Err(_) => {
                reply(&weak, error_frame(400, "bad frame"));
                continue;
            }
        };
        let limited = !no_limit
            && match &frame {
                ClientFrame::Send { .. } => !msg_bucket.take(),
                _ => !misc_bucket.take(),
            };
        if limited {
            reply(&weak, error_frame(429, "slow down"));
            continue;
        }
        if let Err(AppError(code, msg)) = handle(&state, user_id, &weak, frame).await {
            reply(&weak, error_frame(code, msg));
        }
        if weak.strong_count() == 0 {
            break; // kicked
        }
    }

    state.disconnect(user_id, conn);
    writer.abort();
}

async fn handle(
    state: &Arc<State>,
    user_id: u64,
    tx: &mpsc::WeakSender<Bytes>,
    frame: ClientFrame,
) -> Result<(), AppError> {
    match frame {
        ClientFrame::Identify { .. } => Err(AppError(400, "already identified")),
        ClientFrame::Send {
            channel_id,
            content,
            attachments,
            nonce,
        } => state.send_message(user_id, channel_id, content, attachments, nonce),
        ClientFrame::Typing { channel_id } => state.typing(user_id, channel_id),
        ClientFrame::History {
            channel_id,
            before,
            limit,
        } => {
            let st = state.clone();
            // May touch disk: keep it off the async workers.
            let (msgs, complete) =
                tokio::task::spawn_blocking(move || st.history(user_id, channel_id, before, limit))
                    .await
                    .map_err(|_| AppError(500, "internal"))??;
            let bytes = proto::encode(&(op::HISTORY, (channel_id, &msgs, complete)));
            reply(tx, Bytes::from(bytes));
            Ok(())
        }
        ClientFrame::CreateGuild { name } => state.create_guild(user_id, &name),
        ClientFrame::JoinGuild { invite } => state.join_guild(user_id, &invite),
        ClientFrame::CreateChannel { guild_id, name } => {
            state.create_channel(user_id, guild_id, &name)
        }
        ClientFrame::DeleteMessage { channel_id, id } => {
            state.delete_message(user_id, channel_id, id)
        }
        ClientFrame::Users { ids } => {
            reply(tx, state.users(&ids));
            Ok(())
        }
        ClientFrame::OpenDm { user_id: other } => state.open_dm(user_id, other),
        ClientFrame::CreateRole {
            guild_id,
            name,
            color,
            permissions,
        } => state.create_role(user_id, guild_id, &name, color, permissions),
        ClientFrame::UpdateRole {
            guild_id,
            role_id,
            name,
            color,
            permissions,
            position,
        } => state.update_role(
            user_id,
            guild_id,
            role_id,
            &name,
            color,
            permissions,
            position,
        ),
        ClientFrame::DeleteRole { guild_id, role_id } => {
            state.delete_role(user_id, guild_id, role_id)
        }
        ClientFrame::SetMemberRoles {
            guild_id,
            user_id: target,
            roles,
        } => state.set_member_roles(user_id, guild_id, target, roles),
        ClientFrame::Kick {
            guild_id,
            user_id: target,
        } => state.kick(user_id, guild_id, target),
    }
}

fn reply(tx: &mpsc::WeakSender<Bytes>, b: Bytes) {
    if let Some(tx) = tx.upgrade() {
        let _ = tx.try_send(b);
    }
}
