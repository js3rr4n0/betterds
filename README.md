# betterds

A Discord-style chat server and web client in Rust. It ships as one ~6 MB binary with an embedded
database and the web client compiled in.

**Features:** accounts (argon2id), servers ("guilds") with invite codes, text channels,
real-time messages, typing indicators, presence, history with infinite scroll, message
deletion, image attachments (paste, drag-and-drop or picker), per-connection rate limiting,
**direct messages** and **roles and permissions**.

### Direct messages
Click anyone in a server's member list (or a name in chat) and choose **Send message**. DMs live under
the **DM** button at the top of the left rail, sorted by recent activity, with online status and unread badges.
To limit spam, you can only start a DM with someone you share a server with. An existing conversation keeps
working even if one of you leaves or is kicked. The other person learns about the conversation with its
first message.

### Roles and permissions
Click the server name (⚙) to manage roles: name, color, permissions, order (▲▼) and deletion.
Click a member to assign roles or kick them. The model follows Discord's:

- `@everyone` holds the base permissions (default: send messages and attach images). Roles add to it.
- Permissions: send messages, attach images, delete others' messages, create channels, manage roles,
  kick members, administrator (everything).
- **Hierarchy:** you can only edit, assign, move or delete roles below your highest role, and only
  kick or re-role members whose highest role is below yours. The owner is above everyone, can't be kicked
  and can't leave.
- You can't grant permissions you don't have.
- New roles start at the bottom, just above `@everyone`, so whoever created them can manage them.
- Members are grouped in the member list by their highest role, and names take that role's color.
- The server enforces every rule. The client only hides what you can't use.
- Anyone except the owner can leave a server from the settings panel.

## Run

```bash
cargo run --release
```

Open http://localhost:8080. Settings: `BIND` (default `0.0.0.0:8080`) and `DATA_DIR` (default `./data`).

## What makes it light and fast

| Area | Approach |
|---|---|
| Wire format | Binary MessagePack over WebSocket, structs as positional arrays. A text message frame is about 50 bytes. |
| Fan-out | Each event is serialized **once** into `Bytes`; every recipient gets a refcount bump, not a copy. |
| Back-pressure | Bounded queue per connection (512 frames, 1 MiB socket cap). A client that falls behind is disconnected, so memory stays bounded. |
| Socket buffers | 4 KiB read / 8 KiB write instead of tungstenite's default 128 KiB + 128 KiB. |
| Message cache | Only the newest 100 messages per channel stay in RAM (`Arc<Message>`). Older history is read from redb on demand. |
| Storage | redb (pure-Rust ACID B-tree) with **group commit**: one writer thread batches everything queued into one transaction. |
| Large guilds | Above 250 members, joins and presence are not broadcast to everyone and member lists are partial. Clients resolve unknown authors in batches. This avoids O(n²) traffic. |
| IDs | 53-bit snowflakes. Time-sortable, and they fit a JS `Number` (no BigInt or strings). |
| Allocator | mimalloc. Argon2 runs at most once per core at a time, which bounds its 19 MiB scratch memory. |

## Image transmission

1. **In the browser before upload:** downscale to ≤2048 px and re-encode as WebP. The upload is the raw
   body: no base64, no multipart.
2. **On the server:** BLAKE3 content hash. Identical bytes are deduplicated and the request returns in ~3 ms.
   Then decode with strict limits, apply EXIF rotation, re-encode as WebP (this **strips EXIF/GPS**).
   PNG screenshots also try lossless WebP and keep it if it is not much bigger.
   Each image gets a 400 px thumbnail and an 8 px RGB preview (~150 bytes) that travels inside the
   chat message.
3. **Viewing:** the space is reserved at the exact aspect ratio (no layout shift) and the blurred preview
   is painted at once. The thumbnail is lazy-loaded, and the full image is fetched only when clicked.
   Media URLs are content-addressed, served with `Cache-Control: immutable` and an ETag, so each image
   is downloaded once.

Measured with a 12 MP 2.8 MB JPEG: the browser uploads 38 KB, and other users download a **2.6 KB**
thumbnail. A 116 KB PNG screenshot is stored as 8 KB.
Animated GIF and WebP files are stored unchanged.

## Benchmark

```bash
BETTERDS_NO_RATELIMIT=1 cargo run --release &
cargo run --release --bin loadtest -- 127.0.0.1:8080 4000 100
```

On a 4-core container, with server and load generator on the same machine:

| | 1,000 clients × 200 msgs | 4,000 clients × 100 msgs |
|---|---|---|
| Deliveries | 200k, 100% | 400k, 100% |
| Throughput | ~2.4M deliveries/s | ~2.3M deliveries/s |
| p50 / p99 latency (whole burst) | 50 / 68 ms | 101 / 145 ms |
| Server RSS | ~67 MB | ~132 MB (≤19 KB per idle connection) |

Every message passes a permission check: one hash lookup plus an OR over the member's roles.

Latency is measured on a burst where all messages are sent at once, and the load generator competes
with the server for the same CPUs.
These numbers are not a direct comparison with Discord, whose real infrastructure was not benchmarked.

## Tests

```bash
cargo test                      # protocol, permissions, role hierarchy, DMs, persistence, old-DB compatibility
node tests/browser/e2e.js       # 3 browser users against a running server (needs the playwright package)
```

## Layout

```
src/proto.rs     wire protocol (shared with loadtest)
src/state.rs     in-memory state, fan-out, permissions, cache
src/gateway.rs   WebSocket sessions, rate limits
src/db.rs        redb persistence + group-commit writer
src/media.rs     image upload/processing/serving
src/api.rs       register/login/stats (JSON)
web/             client (vanilla JS, embedded via include_str!)
src/bin/loadtest.rs
```

## Not done yet

Voice and video, group DMs, per-channel permission overrides, transferring server ownership, deleting
servers or channels, message edits and reactions, a native desktop client, horizontal scaling across several
nodes, TLS (put a reverse proxy such as Caddy or nginx in front).
