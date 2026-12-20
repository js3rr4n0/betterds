//! In-memory state and the fan-out core.
//!
//! Memory strategy:
//! * Everything hot lives in one `RwLock<Inner>` of plain hash maps; names are
//!   `Box<str>` (16 bytes, no spare capacity) and IDs are `u64`.
//! * Each channel keeps only the newest `CACHE` messages as `Arc<Message>`;
//!   older history is read from redb on demand.
//! * An outgoing event is serialized ONCE into `Bytes`; every recipient gets a
//!   refcount bump, not a copy. 10k members receiving a message = 1 encode.
//! * Each connection has a bounded queue. A client that can't keep up is
//!   disconnected instead of letting its backlog grow without bound.

use crate::db::{ChannelRow, Db, GuildRow, Loaded, UserRow, Write};
use betterds::id::IdGen;
use betterds::proto::{self, Attachment, Channel, Guild, Id, LARGE_GUILD, Member, Message, ServerFrame, User, op};
use bytes::Bytes;
use parking_lot::RwLock;
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::mpsc;

/// Messages kept in RAM per channel.
pub const CACHE: usize = 100;
/// Outgoing frames buffered per connection before it is considered dead.
pub const QUEUE: usize = 512;
pub const MAX_CONTENT: usize = 4000;
pub const MAX_ATTACHMENTS: usize = 10;

pub type Tx = mpsc::Sender<Bytes>;

struct UserRec {
    name: Box<str>,
    salt: [u8; 16],
    hash: [u8; 32],
    guilds: Vec<Id>,
}

struct GuildRec {
    name: Box<str>,
    owner_id: Id,
    invite: Box<str>,
    channels: Vec<Id>,
    members: Vec<Id>,
}

struct ChannelRec {
    guild_id: Id,
    name: Box<str>,
    recent: VecDeque<Arc<Message>>,
    /// `recent` has been filled from the DB at least once.
    warm: bool,
    /// `recent` holds every message the channel has ever had.
    complete: bool,
}

#[derive(Default)]
struct Inner {
    users: HashMap<Id, UserRec>,
    by_name: HashMap<Box<str>, Id>,
    tokens: HashMap<[u8; 32], Id>,
    guilds: HashMap<Id, GuildRec>,
    invites: HashMap<Box<str>, Id>,
    channels: HashMap<Id, ChannelRec>,
    /// user -> live connections (a user may have several tabs/devices).
    sessions: HashMap<Id, Vec<(u64, Tx)>>,
}

pub struct State {
    pub ids: IdGen,
    pub db: Db,
    pub media_dir: PathBuf,
    conn_seq: AtomicU64,
    inner: RwLock<Inner>,
}

#[derive(Debug)]
pub struct AppError(pub u16, pub &'static str);

fn frame(f: &ServerFrame) -> Bytes {
    Bytes::from(proto::encode(f))
}

pub fn error_frame(code: u16, msg: &str) -> Bytes {
    frame(&ServerFrame::Error { code, message: msg.into() })
}

fn hash_password(pw: &str, salt: &[u8; 16]) -> [u8; 32] {
    let mut out = [0u8; 32];
    argon2::Argon2::default()
        .hash_password_into(pw.as_bytes(), salt, &mut out)
        .expect("argon2 params are valid");
    out
}

fn token_key(token: &str) -> [u8; 32] {
    *blake3::hash(token.as_bytes()).as_bytes()
}

fn random_hex(n: usize) -> String {
    let mut b = vec![0u8; n];
    rand::fill(&mut b[..]);
    hex::encode(b)
}

fn clean_name(s: &str, max: usize) -> Option<String> {
    let s = s.trim();
    if s.is_empty() || s.chars().count() > max || s.chars().any(char::is_control) {
        return None;
    }
    Some(s.to_string())
}

impl State {
    pub fn new(db: Db, loaded: Loaded, media_dir: PathBuf) -> Self {
        let ids = IdGen::default();
        ids.observe(loaded.max_id);
        let mut inner = Inner::default();
        for (id, u) in loaded.users {
            inner.by_name.insert(u.name.to_lowercase().into(), id);
            inner.users.insert(
                id,
                UserRec { name: u.name.into(), salt: u.salt, hash: u.hash, guilds: vec![] },
            );
        }
        inner.tokens.extend(loaded.tokens);
        for (id, g) in loaded.guilds {
            for m in &g.members {
                if let Some(u) = inner.users.get_mut(m) {
                    u.guilds.push(id);
                }
            }
            inner.invites.insert(g.invite.clone().into(), id);
            inner.guilds.insert(
                id,
                GuildRec {
                    name: g.name.into(),
                    owner_id: g.owner_id,
                    invite: g.invite.into(),
                    channels: vec![],
                    members: g.members,
                },
            );
        }
        let mut chans = loaded.channels;
        chans.sort_by_key(|c| c.0);
        for (id, c) in chans {
            if let Some(g) = inner.guilds.get_mut(&c.guild_id) {
                g.channels.push(id);
            }
            inner.channels.insert(
                id,
                ChannelRec {
                    guild_id: c.guild_id,
                    name: c.name.into(),
                    recent: VecDeque::new(),
                    warm: false,
                    complete: false,
                },
            );
        }
        State { ids, db, media_dir, conn_seq: AtomicU64::new(1), inner: RwLock::new(inner) }
    }

    // ------------------------------------------------------------------ auth

    pub fn register(&self, name: &str, password: &str) -> Result<String, AppError> {
        let name = clean_name(name, 32).ok_or(AppError(400, "invalid name (1-32 chars)"))?;
        if password.len() < 6 || password.len() > 256 {
            return Err(AppError(400, "password must be 6-256 bytes"));
        }
        let mut salt = [0u8; 16];
        rand::fill(&mut salt);
        let hash = hash_password(password, &salt); // ~20ms, done outside the lock

        let token = random_hex(32);
        let tkey = token_key(&token);
        let mut s = self.inner.write();
        let lname: Box<str> = name.to_lowercase().into();
        if s.by_name.contains_key(&lname) {
            return Err(AppError(409, "name taken"));
        }
        let id = self.ids.next();
        s.by_name.insert(lname, id);
        s.users.insert(id, UserRec { name: name.clone().into(), salt, hash, guilds: vec![] });
        s.tokens.insert(tkey, id);
        drop(s);
        self.db.write(Write::User(id, UserRow { name, salt, hash }));
        self.db.write(Write::Token(tkey, id));
        Ok(token)
    }

    pub fn login(&self, name: &str, password: &str) -> Result<String, AppError> {
        let (id, salt, hash) = {
            let s = self.inner.read();
            let id = *s
                .by_name
                .get(name.trim().to_lowercase().as_str())
                .ok_or(AppError(401, "bad credentials"))?;
            let u = &s.users[&id];
            (id, u.salt, u.hash)
        };
        let got = hash_password(password, &salt);
        // Constant-time compare.
        if got.iter().zip(hash.iter()).fold(0u8, |a, (x, y)| a | (x ^ y)) != 0 {
            return Err(AppError(401, "bad credentials"));
        }
        let token = random_hex(32);
        let tkey = token_key(&token);
        self.inner.write().tokens.insert(tkey, id);
        self.db.write(Write::Token(tkey, id));
        Ok(token)
    }

    pub fn auth(&self, token: &str) -> Option<Id> {
        self.inner.read().tokens.get(&token_key(token)).copied()
    }

    // -------------------------------------------------------------- sessions

    /// Registers a connection. The Ready snapshot is queued under the same
    /// lock as the registration, so no event can overtake it.
    pub fn connect(&self, user_id: Id, tx: Tx) -> u64 {
        let conn = self.conn_seq.fetch_add(1, Ordering::Relaxed);
        let first;
        {
            let mut s = self.inner.write();
            let u = &s.users[&user_id];
            let guilds = u.guilds.iter().map(|g| s.guild_view(*g, user_id)).collect();
            let ready = frame(&ServerFrame::Ready {
                user: User { id: user_id, name: u.name.to_string() },
                guilds,
            });
            let _ = tx.try_send(ready);
            let list = s.sessions.entry(user_id).or_default();
            first = list.is_empty();
            list.push((conn, tx));
        }
        if first {
            self.broadcast_presence(user_id, true);
        }
        conn
    }

    pub fn disconnect(&self, user_id: Id, conn: u64) {
        let last = {
            let mut s = self.inner.write();
            match s.sessions.get_mut(&user_id) {
                Some(list) => {
                    list.retain(|(c, _)| *c != conn);
                    if list.is_empty() {
                        s.sessions.remove(&user_id);
                        true
                    } else {
                        false
                    }
                }
                None => false,
            }
        };
        if last {
            self.broadcast_presence(user_id, false);
        }
    }

    fn broadcast_presence(&self, user_id: Id, online: bool) {
        let bytes = frame(&ServerFrame::Presence { user_id, online });
        let s = self.inner.read();
        let Some(u) = s.users.get(&user_id) else { return };
        let mut seen = HashSet::new();
        let recipients = u
            .guilds
            .iter()
            .filter_map(|g| s.guilds.get(g))
            .filter(|g| g.members.len() <= LARGE_GUILD)
            .flat_map(|g| g.members.iter().copied())
            .filter(|m| *m != user_id && seen.insert(*m));
        let slow = s.deliver(recipients, &bytes);
        drop(s);
        self.kick(slow);
    }

    /// Drop connections whose queue overflowed; their writer task sees the
    /// channel close and shuts the socket.
    fn kick(&self, slow: Vec<(Id, u64)>) {
        if slow.is_empty() {
            return;
        }
        let mut s = self.inner.write();
        for (uid, conn) in slow {
            if let Some(list) = s.sessions.get_mut(&uid) {
                list.retain(|(c, _)| *c != conn);
            }
        }
    }

    fn broadcast_guild(&self, guild_id: Id, bytes: &Bytes, except: Option<Id>) {
        let s = self.inner.read();
        let Some(g) = s.guilds.get(&guild_id) else { return };
        let slow = s.deliver(g.members.iter().copied().filter(|m| Some(*m) != except), bytes);
        drop(s);
        self.kick(slow);
    }

    // -------------------------------------------------------------- actions

    pub fn send_message(
        &self,
        author_id: Id,
        channel_id: Id,
        content: String,
        attachment_hashes: Vec<String>,
        nonce: u32,
    ) -> Result<(), AppError> {
        let content = content.trim().to_string();
        if content.chars().count() > MAX_CONTENT {
            return Err(AppError(400, "message too long"));
        }
        if attachment_hashes.len() > MAX_ATTACHMENTS {
            return Err(AppError(400, "too many attachments"));
        }
        if content.is_empty() && attachment_hashes.is_empty() {
            return Err(AppError(400, "empty message"));
        }
        let mut attachments: Vec<Attachment> = Vec::with_capacity(attachment_hashes.len());
        for h in &attachment_hashes {
            match self.db.media(h) {
                Ok(Some(a)) => attachments.push(a),
                _ => return Err(AppError(404, "unknown attachment")),
            }
        }

        let guild_id = self.member_channel(author_id, channel_id)?;
        let msg = Arc::new(Message {
            id: self.ids.next(),
            channel_id,
            author_id,
            content,
            attachments,
        });
        {
            let mut s = self.inner.write();
            if let Some(c) = s.channels.get_mut(&channel_id) {
                c.recent.push_back(msg.clone());
                if c.recent.len() > CACHE {
                    c.recent.pop_front();
                    c.complete = false;
                }
            }
        }
        // Encode straight from the Arc: same bytes as ServerFrame::MessageCreate.
        let bytes = Bytes::from(proto::encode(&(op::MESSAGE_CREATE, (&*msg, nonce))));
        self.db.write(Write::Message(msg));
        self.broadcast_guild(guild_id, &bytes, None);
        Ok(())
    }

    pub fn delete_message(&self, user_id: Id, channel_id: Id, id: Id) -> Result<(), AppError> {
        let guild_id = self.member_channel(user_id, channel_id)?;
        let owner = self.inner.read().guilds[&guild_id].owner_id;
        let author = self.find_message(channel_id, id)?.author_id;
        if author != user_id && owner != user_id {
            return Err(AppError(403, "not allowed"));
        }
        if let Some(c) = self.inner.write().channels.get_mut(&channel_id) {
            c.recent.retain(|m| m.id != id);
        }
        self.db.write(Write::DeleteMessage(channel_id, id));
        self.broadcast_guild(guild_id, &frame(&ServerFrame::MessageDelete { channel_id, id }), None);
        Ok(())
    }

    fn find_message(&self, channel_id: Id, id: Id) -> Result<Arc<Message>, AppError> {
        if let Some(m) = self.inner.read().channels.get(&channel_id).and_then(|c| {
            c.recent.iter().find(|m| m.id == id).cloned()
        }) {
            return Ok(m);
        }
        self.db
            .history(channel_id, id + 1, 1)
            .ok()
            .and_then(|mut v| v.pop())
            .filter(|m| m.id == id)
            .map(Arc::new)
            .ok_or(AppError(404, "unknown message"))
    }

    pub fn typing(&self, user_id: Id, channel_id: Id) -> Result<(), AppError> {
        let guild_id = self.member_channel(user_id, channel_id)?;
        let bytes = frame(&ServerFrame::Typing { channel_id, user_id });
        self.broadcast_guild(guild_id, &bytes, Some(user_id));
        Ok(())
    }

    /// Returns `(messages oldest-first, complete)`.
    pub fn history(
        &self,
        user_id: Id,
        channel_id: Id,
        before: Id,
        limit: u8,
    ) -> Result<(Vec<Arc<Message>>, bool), AppError> {
        self.member_channel(user_id, channel_id)?;
        let limit = (limit as usize).clamp(1, 100);
        let before = if before == 0 { u64::MAX } else { before };

        self.warm(channel_id)?;
        {
            let s = self.inner.read();
            let c = &s.channels[&channel_id];
            let hits: Vec<&Arc<Message>> = c.recent.iter().filter(|m| m.id < before).collect();
            if hits.len() >= limit || c.complete {
                let start = hits.len().saturating_sub(limit);
                let complete = c.complete && start == 0;
                return Ok((hits[start..].iter().map(|m| Arc::clone(m)).collect(), complete));
            }
        }
        // Cold path: older than the RAM window.
        let msgs = self.db.history(channel_id, before, limit).map_err(|_| AppError(500, "db"))?;
        let complete = msgs.len() < limit;
        Ok((msgs.into_iter().map(Arc::new).collect(), complete))
    }

    fn warm(&self, channel_id: Id) -> Result<(), AppError> {
        if self.inner.read().channels.get(&channel_id).is_none_or(|c| c.warm) {
            return Ok(());
        }
        let msgs = self.db.history(channel_id, u64::MAX, CACHE).map_err(|_| AppError(500, "db"))?;
        let mut s = self.inner.write();
        let c = s.channels.get_mut(&channel_id).unwrap();
        if !c.warm {
            // Messages may have arrived while we read; merge by id.
            let newer: Vec<_> = c.recent.drain(..).collect();
            let complete = msgs.len() < CACHE;
            c.recent = msgs.into_iter().map(Arc::new).collect();
            for m in newer {
                if c.recent.back().is_none_or(|b| b.id < m.id) {
                    c.recent.push_back(m);
                }
            }
            while c.recent.len() > CACHE {
                c.recent.pop_front();
            }
            c.complete = complete && c.recent.len() < CACHE;
            c.warm = true;
        }
        Ok(())
    }

    pub fn create_guild(&self, owner_id: Id, name: &str) -> Result<Bytes, AppError> {
        let name = clean_name(name, 64).ok_or(AppError(400, "invalid guild name"))?;
        let gid = self.ids.next();
        let cid = self.ids.next();
        let invite = random_hex(5);
        let view;
        {
            let mut s = self.inner.write();
            if s.users[&owner_id].guilds.len() >= 100 {
                return Err(AppError(400, "guild limit reached"));
            }
            s.guilds.insert(
                gid,
                GuildRec {
                    name: name.clone().into(),
                    owner_id,
                    invite: invite.clone().into(),
                    channels: vec![cid],
                    members: vec![owner_id],
                },
            );
            s.invites.insert(invite.clone().into(), gid);
            s.channels.insert(
                cid,
                ChannelRec {
                    guild_id: gid,
                    name: "general".into(),
                    recent: VecDeque::new(),
                    warm: true,
                    complete: true,
                },
            );
            s.users.get_mut(&owner_id).unwrap().guilds.push(gid);
            view = s.guild_view(gid, owner_id);
        }
        self.db.write(Write::Guild(gid, GuildRow { name, owner_id, invite, members: vec![owner_id] }));
        self.db.write(Write::Channel(cid, ChannelRow { guild_id: gid, name: "general".into() }));
        let bytes = frame(&ServerFrame::GuildCreate(view));
        self.send_user(owner_id, &bytes);
        Ok(bytes)
    }

    pub fn join_guild(&self, user_id: Id, invite: &str) -> Result<(), AppError> {
        let (gid, view, row, member, large) = {
            let mut s = self.inner.write();
            let gid = *s.invites.get(invite.trim()).ok_or(AppError(404, "invalid invite"))?;
            let g = s.guilds.get_mut(&gid).unwrap();
            if g.members.contains(&user_id) {
                return Err(AppError(409, "already a member"));
            }
            g.members.push(user_id);
            let row = GuildRow {
                name: g.name.to_string(),
                owner_id: g.owner_id,
                invite: g.invite.to_string(),
                members: g.members.clone(),
            };
            let u = s.users.get_mut(&user_id).unwrap();
            u.guilds.push(gid);
            let member = Member { user_id, name: u.name.to_string(), online: true };
            let large = s.guilds[&gid].members.len() > LARGE_GUILD;
            (gid, s.guild_view(gid, user_id), row, member, large)
        };
        self.db.write(Write::Guild(gid, row));
        if !large {
            self.broadcast_guild(gid, &frame(&ServerFrame::MemberJoin { guild_id: gid, member }), Some(user_id));
        }
        self.send_user(user_id, &frame(&ServerFrame::GuildCreate(view)));
        Ok(())
    }

    pub fn create_channel(&self, user_id: Id, guild_id: Id, name: &str) -> Result<(), AppError> {
        let name = clean_name(&name.to_lowercase().replace(' ', "-"), 32)
            .ok_or(AppError(400, "invalid channel name"))?;
        let cid = self.ids.next();
        {
            let mut s = self.inner.write();
            let g = s.guilds.get_mut(&guild_id).ok_or(AppError(404, "unknown guild"))?;
            if g.owner_id != user_id {
                return Err(AppError(403, "only the owner can create channels"));
            }
            if g.channels.len() >= 200 {
                return Err(AppError(400, "channel limit reached"));
            }
            g.channels.push(cid);
            s.channels.insert(
                cid,
                ChannelRec {
                    guild_id,
                    name: name.clone().into(),
                    recent: VecDeque::new(),
                    warm: true,
                    complete: true,
                },
            );
        }
        self.db.write(Write::Channel(cid, ChannelRow { guild_id, name: name.clone() }));
        let bytes = frame(&ServerFrame::ChannelCreate(Channel { id: cid, guild_id, name }));
        self.broadcast_guild(guild_id, &bytes, None);
        Ok(())
    }

    fn send_user(&self, user_id: Id, bytes: &Bytes) {
        let slow = self.inner.read().deliver(std::iter::once(user_id), bytes);
        self.kick(slow);
    }

    /// Checks membership; returns the channel's guild.
    fn member_channel(&self, user_id: Id, channel_id: Id) -> Result<Id, AppError> {
        let s = self.inner.read();
        let c = s.channels.get(&channel_id).ok_or(AppError(404, "unknown channel"))?;
        let g = &s.guilds[&c.guild_id];
        if !g.members.contains(&user_id) {
            return Err(AppError(403, "not a member"));
        }
        Ok(c.guild_id)
    }

    pub fn users(&self, ids: &[Id]) -> Bytes {
        let s = self.inner.read();
        let users = ids
            .iter()
            .take(100)
            .filter_map(|id| s.users.get(id).map(|u| User { id: *id, name: u.name.to_string() }))
            .collect();
        frame(&ServerFrame::Users(users))
    }

    pub fn stats(&self) -> Stats {
        let s = self.inner.read();
        Stats {
            users: s.users.len(),
            guilds: s.guilds.len(),
            channels: s.channels.len(),
            online_users: s.sessions.len(),
            connections: s.sessions.values().map(Vec::len).sum(),
            cached_messages: s.channels.values().map(|c| c.recent.len()).sum(),
        }
    }
}

impl Inner {
    fn guild_view(&self, gid: Id, viewer: Id) -> Guild {
        let g = &self.guilds[&gid];
        let member = |m: &Id| {
            self.users.get(m).map(|u| Member {
                user_id: *m,
                name: u.name.to_string(),
                online: self.sessions.contains_key(m),
            })
        };
        let members = if g.members.len() <= LARGE_GUILD {
            g.members.iter().filter_map(member).collect()
        } else {
            // Large guild: the viewer plus online members, capped.
            std::iter::once(&viewer)
                .chain(g.members.iter().filter(|m| **m != viewer && self.sessions.contains_key(m)))
                .take(LARGE_GUILD)
                .filter_map(member)
                .collect()
        };
        Guild {
            id: gid,
            name: g.name.to_string(),
            owner_id: g.owner_id,
            invite: g.invite.to_string(),
            channels: g
                .channels
                .iter()
                .map(|c| Channel { id: *c, guild_id: gid, name: self.channels[c].name.to_string() })
                .collect(),
            members,
            member_count: g.members.len() as u32,
        }
    }

    /// Non-blocking delivery. Returns connections whose queue is full.
    fn deliver(&self, users: impl Iterator<Item = Id>, bytes: &Bytes) -> Vec<(Id, u64)> {
        let mut slow = Vec::new();
        for uid in users {
            if let Some(list) = self.sessions.get(&uid) {
                for (conn, tx) in list {
                    if tx.try_send(bytes.clone()).is_err() {
                        slow.push((uid, *conn));
                    }
                }
            }
        }
        slow
    }
}

#[derive(serde::Serialize)]
pub struct Stats {
    pub users: usize,
    pub guilds: usize,
    pub channels: usize,
    pub online_users: usize,
    pub connections: usize,
    pub cached_messages: usize,
}
