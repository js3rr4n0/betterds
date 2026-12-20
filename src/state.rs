//! In-memory state, permissions and the fan-out core.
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
//!
//! Permissions follow Discord's model: `@everyone` (id = guild id) gives the
//! base permissions, a member's roles add to them, ADMINISTRATOR grants all,
//! and the owner can do anything. You can only manage roles and members that
//! sit strictly below your own highest role.

use crate::db::{ChannelRow, Db, GuildRow, Loaded, UserRow, Write};
use betterds::id::IdGen;
use betterds::proto::{
    self, Attachment, Channel, Dm, Guild, Id, LARGE_GUILD, Member, Message, Role, ServerFrame,
    User, op, perm,
};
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
pub const MAX_ROLES: usize = 50;
pub const MAX_ROLES_PER_MEMBER: usize = 20;
pub const MAX_GUILDS_PER_USER: usize = 100;

pub type Tx = mpsc::Sender<Bytes>;

struct UserRec {
    name: Box<str>,
    salt: [u8; 16],
    hash: [u8; 32],
    guilds: Vec<Id>,
    dms: Vec<Id>,
}

struct GuildRec {
    name: Box<str>,
    owner_id: Id,
    invite: Box<str>,
    channels: Vec<Id>,
    /// member -> role ids (without @everyone).
    members: HashMap<Id, Vec<Id>>,
    /// All roles including @everyone, kept sorted by position.
    roles: Vec<Role>,
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Scope {
    Guild(Id),
    Dm([Id; 2]),
}

struct ChannelRec {
    scope: Scope,
    name: Box<str>,
    recent: VecDeque<Arc<Message>>,
    /// `recent` has been filled from the DB at least once.
    warm: bool,
    /// `recent` holds every message the channel has ever had.
    complete: bool,
    /// Newest message id, 0 if none.
    last_id: Id,
}

impl ChannelRec {
    fn new(scope: Scope, name: &str, fresh: bool, last_id: Id) -> Self {
        ChannelRec {
            scope,
            name: name.into(),
            recent: VecDeque::new(),
            warm: fresh,
            complete: fresh,
            last_id,
        }
    }
}

#[derive(Default)]
struct Inner {
    users: HashMap<Id, UserRec>,
    by_name: HashMap<Box<str>, Id>,
    tokens: HashMap<[u8; 32], Id>,
    guilds: HashMap<Id, GuildRec>,
    invites: HashMap<Box<str>, Id>,
    channels: HashMap<Id, ChannelRec>,
    /// (smaller user id, larger user id) -> DM channel.
    dm_pairs: HashMap<(Id, Id), Id>,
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

#[derive(Debug, PartialEq)]
pub struct AppError(pub u16, pub &'static str);

const FORBIDDEN: AppError = AppError(403, "missing permission");

fn frame(f: &ServerFrame) -> Bytes {
    Bytes::from(proto::encode(f))
}

pub fn error_frame(code: u16, msg: &str) -> Bytes {
    frame(&ServerFrame::Error {
        code,
        message: msg.into(),
    })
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

fn pair(a: Id, b: Id) -> (Id, Id) {
    (a.min(b), a.max(b))
}

impl GuildRec {
    fn everyone(&self, gid: Id) -> &Role {
        self.roles
            .iter()
            .find(|r| r.id == gid)
            .expect("@everyone always exists")
    }

    fn role(&self, id: Id) -> Option<&Role> {
        self.roles.iter().find(|r| r.id == id)
    }

    /// Effective permissions of a member (0 if not a member).
    fn perms(&self, gid: Id, uid: Id) -> u64 {
        if uid == self.owner_id {
            return perm::ALL;
        }
        let Some(roles) = self.members.get(&uid) else {
            return 0;
        };
        let mut p = self.everyone(gid).permissions;
        for r in roles {
            if let Some(r) = self.role(*r) {
                p |= r.permissions;
            }
        }
        if p & perm::ADMINISTRATOR != 0 {
            perm::ALL
        } else {
            p
        }
    }

    /// Position of the member's highest role; the owner is above everything.
    fn top(&self, uid: Id) -> u32 {
        if uid == self.owner_id {
            return u32::MAX;
        }
        self.members
            .get(&uid)
            .map(|rs| {
                rs.iter()
                    .filter_map(|r| self.role(*r))
                    .map(|r| r.position as u32)
                    .max()
                    .unwrap_or(0)
            })
            .unwrap_or(0)
    }

    /// Renumbers non-@everyone roles to 1..=n in their current order and
    /// returns those whose position changed.
    fn renumber(&mut self, gid: Id) -> Vec<Role> {
        self.roles.sort_by_key(|r| (r.id != gid, r.position));
        let mut changed = vec![];
        for (i, r) in self.roles.iter_mut().enumerate() {
            let want = i as u16; // @everyone sorts first at 0
            if r.position != want {
                r.position = want;
                changed.push(r.clone());
            }
        }
        changed
    }

    fn row(&self) -> GuildRow {
        GuildRow {
            name: self.name.to_string(),
            owner_id: self.owner_id,
            invite: self.invite.to_string(),
            members: self.members.keys().copied().collect(),
            roles: self.roles.clone(),
            member_roles: self
                .members
                .iter()
                .filter(|(_, r)| !r.is_empty())
                .map(|(u, r)| (*u, r.clone()))
                .collect(),
        }
    }
}

/// What a user may do in a channel.
struct Access {
    scope: Scope,
    perms: u64,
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
                UserRec {
                    name: u.name.into(),
                    salt: u.salt,
                    hash: u.hash,
                    guilds: vec![],
                    dms: vec![],
                },
            );
        }
        inner.tokens.extend(loaded.tokens);
        for (gid, g) in loaded.guilds {
            let mut members: HashMap<Id, Vec<Id>> =
                g.members.iter().map(|m| (*m, Vec::new())).collect();
            for (uid, roles) in g.member_roles {
                if let Some(m) = members.get_mut(&uid) {
                    *m = roles;
                }
            }
            for m in members.keys() {
                if let Some(u) = inner.users.get_mut(m) {
                    u.guilds.push(gid);
                }
            }
            let mut roles = g.roles;
            if !roles.iter().any(|r| r.id == gid) {
                // Guild created before roles existed.
                roles.push(Role {
                    id: gid,
                    name: "@everyone".into(),
                    color: 0,
                    permissions: perm::DEFAULT_EVERYONE,
                    position: 0,
                });
            }
            roles.sort_by_key(|r| r.position);
            inner.invites.insert(g.invite.clone().into(), gid);
            inner.guilds.insert(
                gid,
                GuildRec {
                    name: g.name.into(),
                    owner_id: g.owner_id,
                    invite: g.invite.into(),
                    channels: vec![],
                    members,
                    roles,
                },
            );
        }
        let mut chans = loaded.channels;
        chans.sort_by_key(|c| c.0);
        for (cid, c) in chans {
            let last = loaded.last_ids.get(&cid).copied().unwrap_or(0);
            let scope = if let [a, b] = c.recipients[..] {
                for u in [a, b] {
                    if let Some(u) = inner.users.get_mut(&u) {
                        u.dms.push(cid);
                    }
                }
                inner.dm_pairs.insert(pair(a, b), cid);
                Scope::Dm([a, b])
            } else {
                match inner.guilds.get_mut(&c.guild_id) {
                    Some(g) => g.channels.push(cid),
                    None => continue,
                }
                Scope::Guild(c.guild_id)
            };
            inner
                .channels
                .insert(cid, ChannelRec::new(scope, &c.name, false, last));
        }
        State {
            ids,
            db,
            media_dir,
            conn_seq: AtomicU64::new(1),
            inner: RwLock::new(inner),
        }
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
        s.users.insert(
            id,
            UserRec {
                name: name.clone().into(),
                salt,
                hash,
                guilds: vec![],
                dms: vec![],
            },
        );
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
        if got
            .iter()
            .zip(hash.iter())
            .fold(0u8, |a, (x, y)| a | (x ^ y))
            != 0
        {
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
            let mut dms: Vec<Dm> = u
                .dms
                .iter()
                .filter_map(|c| s.dm_view(*c, user_id))
                .collect();
            dms.sort_by_key(|d| std::cmp::Reverse(d.last_message_id.max(d.channel_id)));
            let ready = frame(&ServerFrame::Ready {
                user: User {
                    id: user_id,
                    name: u.name.to_string(),
                },
                guilds,
                dms,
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

    /// Presence goes to co-members of small guilds and to DM partners.
    fn broadcast_presence(&self, user_id: Id, online: bool) {
        let bytes = frame(&ServerFrame::Presence { user_id, online });
        let s = self.inner.read();
        let Some(u) = s.users.get(&user_id) else {
            return;
        };
        let mut seen = HashSet::new();
        let guild_peers = u
            .guilds
            .iter()
            .filter_map(|g| s.guilds.get(g))
            .filter(|g| g.members.len() <= LARGE_GUILD)
            .flat_map(|g| g.members.keys().copied());
        let dm_peers = u.dms.iter().filter_map(|c| match s.channels.get(c)?.scope {
            Scope::Dm([a, b]) => Some(if a == user_id { b } else { a }),
            Scope::Guild(_) => None,
        });
        let recipients = guild_peers
            .chain(dm_peers)
            .filter(|m| *m != user_id && seen.insert(*m));
        let slow = s.deliver(recipients, &bytes);
        drop(s);
        self.kick_slow(slow);
    }

    /// Drop connections whose queue overflowed; their writer task sees the
    /// channel close and shuts the socket.
    fn kick_slow(&self, slow: Vec<(Id, u64)>) {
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
        let Some(g) = s.guilds.get(&guild_id) else {
            return;
        };
        let slow = s.deliver(
            g.members.keys().copied().filter(|m| Some(*m) != except),
            bytes,
        );
        drop(s);
        self.kick_slow(slow);
    }

    fn broadcast_scope(&self, scope: Scope, bytes: &Bytes, except: Option<Id>) {
        match scope {
            Scope::Guild(g) => self.broadcast_guild(g, bytes, except),
            Scope::Dm(users) => {
                let slow = self
                    .inner
                    .read()
                    .deliver(users.into_iter().filter(|u| Some(*u) != except), bytes);
                self.kick_slow(slow);
            }
        }
    }

    fn send_user(&self, user_id: Id, bytes: &Bytes) {
        let slow = self.inner.read().deliver(std::iter::once(user_id), bytes);
        self.kick_slow(slow);
    }

    /// Permission check for anything done inside a channel.
    fn access(&self, user_id: Id, channel_id: Id) -> Result<Access, AppError> {
        let s = self.inner.read();
        let c = s
            .channels
            .get(&channel_id)
            .ok_or(AppError(404, "unknown channel"))?;
        match c.scope {
            Scope::Guild(gid) => {
                let g = &s.guilds[&gid];
                if !g.members.contains_key(&user_id) {
                    return Err(AppError(403, "not a member"));
                }
                Ok(Access {
                    scope: c.scope,
                    perms: g.perms(gid, user_id),
                })
            }
            Scope::Dm(users) => {
                if !users.contains(&user_id) {
                    return Err(AppError(403, "not your conversation"));
                }
                Ok(Access {
                    scope: c.scope,
                    perms: perm::SEND_MESSAGES | perm::ATTACH_FILES,
                })
            }
        }
    }

    // -------------------------------------------------------------- messages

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
        let access = self.access(author_id, channel_id)?;
        if access.perms & perm::SEND_MESSAGES == 0 {
            return Err(AppError(403, "you can't send messages here"));
        }
        if !attachment_hashes.is_empty() && access.perms & perm::ATTACH_FILES == 0 {
            return Err(AppError(403, "you can't attach files here"));
        }
        let mut attachments: Vec<Attachment> = Vec::with_capacity(attachment_hashes.len());
        for h in &attachment_hashes {
            match self.db.media(h) {
                Ok(Some(a)) => attachments.push(a),
                _ => return Err(AppError(404, "unknown attachment")),
            }
        }

        let msg = Arc::new(Message {
            id: self.ids.next(),
            channel_id,
            author_id,
            content,
            attachments,
        });
        let first_dm_message;
        {
            let mut s = self.inner.write();
            let c = s
                .channels
                .get_mut(&channel_id)
                .ok_or(AppError(404, "unknown channel"))?;
            first_dm_message = matches!(c.scope, Scope::Dm(_)) && c.last_id == 0;
            c.last_id = msg.id;
            c.recent.push_back(msg.clone());
            if c.recent.len() > CACHE {
                c.recent.pop_front();
                c.complete = false;
            }
        }
        if first_dm_message {
            // The recipient learns about the conversation with its first message.
            if let Scope::Dm(users) = access.scope {
                for u in users {
                    if let Some(dm) = self.inner.read().dm_view(channel_id, u) {
                        self.send_user(u, &frame(&ServerFrame::DmCreate { dm }));
                    }
                }
            }
        }
        // Encode straight from the Arc: same bytes as ServerFrame::MessageCreate.
        let bytes = Bytes::from(proto::encode(&(op::MESSAGE_CREATE, (&*msg, nonce))));
        self.db.write(Write::Message(msg));
        self.broadcast_scope(access.scope, &bytes, None);
        Ok(())
    }

    pub fn delete_message(&self, user_id: Id, channel_id: Id, id: Id) -> Result<(), AppError> {
        let access = self.access(user_id, channel_id)?;
        let author = self.find_message(channel_id, id)?.author_id;
        let moderator =
            matches!(access.scope, Scope::Guild(_)) && access.perms & perm::MANAGE_MESSAGES != 0;
        if author != user_id && !moderator {
            return Err(FORBIDDEN);
        }
        if let Some(c) = self.inner.write().channels.get_mut(&channel_id) {
            c.recent.retain(|m| m.id != id);
        }
        self.db.write(Write::DeleteMessage(channel_id, id));
        self.broadcast_scope(
            access.scope,
            &frame(&ServerFrame::MessageDelete { channel_id, id }),
            None,
        );
        Ok(())
    }

    fn find_message(&self, channel_id: Id, id: Id) -> Result<Arc<Message>, AppError> {
        if let Some(m) = self
            .inner
            .read()
            .channels
            .get(&channel_id)
            .and_then(|c| c.recent.iter().find(|m| m.id == id).cloned())
        {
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
        let access = self.access(user_id, channel_id)?;
        if access.perms & perm::SEND_MESSAGES == 0 {
            return Ok(());
        }
        let bytes = frame(&ServerFrame::Typing {
            channel_id,
            user_id,
        });
        self.broadcast_scope(access.scope, &bytes, Some(user_id));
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
        self.access(user_id, channel_id)?;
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
                return Ok((
                    hits[start..].iter().map(|m| Arc::clone(m)).collect(),
                    complete,
                ));
            }
        }
        // Cold path: older than the RAM window.
        let msgs = self
            .db
            .history(channel_id, before, limit)
            .map_err(|_| AppError(500, "db"))?;
        let complete = msgs.len() < limit;
        Ok((msgs.into_iter().map(Arc::new).collect(), complete))
    }

    fn warm(&self, channel_id: Id) -> Result<(), AppError> {
        if self
            .inner
            .read()
            .channels
            .get(&channel_id)
            .is_none_or(|c| c.warm)
        {
            return Ok(());
        }
        let msgs = self
            .db
            .history(channel_id, u64::MAX, CACHE)
            .map_err(|_| AppError(500, "db"))?;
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

    // ------------------------------------------------------------------- DMs

    /// Opens (or reuses) the DM channel between `user_id` and `other`.
    /// Starting a new conversation requires sharing a guild (anti-spam).
    pub fn open_dm(&self, user_id: Id, other: Id) -> Result<(), AppError> {
        if user_id == other {
            return Err(AppError(400, "you can't message yourself"));
        }
        let dm = {
            let mut s = self.inner.write();
            let key = pair(user_id, other);
            let cid = match s.dm_pairs.get(&key) {
                Some(c) => *c,
                None => {
                    let them = s.users.get(&other).ok_or(AppError(404, "unknown user"))?;
                    let shared = them.guilds.iter().any(|g| {
                        s.guilds
                            .get(g)
                            .is_some_and(|g| g.members.contains_key(&user_id))
                    });
                    if !shared {
                        return Err(AppError(
                            403,
                            "you can only message people you share a server with",
                        ));
                    }
                    let cid = self.ids.next();
                    s.channels
                        .insert(cid, ChannelRec::new(Scope::Dm([key.0, key.1]), "", true, 0));
                    s.dm_pairs.insert(key, cid);
                    for u in [user_id, other] {
                        s.users.get_mut(&u).unwrap().dms.push(cid);
                    }
                    self.db.write(Write::Channel(
                        cid,
                        ChannelRow {
                            guild_id: 0,
                            name: String::new(),
                            recipients: vec![key.0, key.1],
                        },
                    ));
                    cid
                }
            };
            s.dm_view(cid, user_id).ok_or(AppError(500, "internal"))?
        };
        self.send_user(user_id, &frame(&ServerFrame::DmCreate { dm }));
        Ok(())
    }

    // ---------------------------------------------------------------- guilds

    pub fn create_guild(&self, owner_id: Id, name: &str) -> Result<(), AppError> {
        let name = clean_name(name, 64).ok_or(AppError(400, "invalid server name"))?;
        let gid = self.ids.next();
        let cid = self.ids.next();
        let invite = random_hex(5);
        let (view, row) = {
            let mut s = self.inner.write();
            if s.users[&owner_id].guilds.len() >= MAX_GUILDS_PER_USER {
                return Err(AppError(400, "server limit reached"));
            }
            let g = GuildRec {
                name: name.into(),
                owner_id,
                invite: invite.clone().into(),
                channels: vec![cid],
                members: HashMap::from([(owner_id, vec![])]),
                roles: vec![Role {
                    id: gid,
                    name: "@everyone".into(),
                    color: 0,
                    permissions: perm::DEFAULT_EVERYONE,
                    position: 0,
                }],
            };
            let row = g.row();
            s.guilds.insert(gid, g);
            s.invites.insert(invite.into(), gid);
            s.channels
                .insert(cid, ChannelRec::new(Scope::Guild(gid), "general", true, 0));
            s.users.get_mut(&owner_id).unwrap().guilds.push(gid);
            (s.guild_view(gid, owner_id), row)
        };
        self.db.write(Write::Guild(gid, row));
        self.db.write(Write::Channel(
            cid,
            ChannelRow {
                guild_id: gid,
                name: "general".into(),
                recipients: vec![],
            },
        ));
        self.send_user(owner_id, &frame(&ServerFrame::GuildCreate { guild: view }));
        Ok(())
    }

    pub fn join_guild(&self, user_id: Id, invite: &str) -> Result<(), AppError> {
        let (gid, view, row, member, large) = {
            let mut s = self.inner.write();
            let gid = *s
                .invites
                .get(invite.trim())
                .ok_or(AppError(404, "invalid invite"))?;
            if s.users[&user_id].guilds.len() >= MAX_GUILDS_PER_USER {
                return Err(AppError(400, "server limit reached"));
            }
            let g = s.guilds.get_mut(&gid).unwrap();
            if g.members.contains_key(&user_id) {
                return Err(AppError(409, "already a member"));
            }
            g.members.insert(user_id, vec![]);
            let row = g.row();
            let large = g.members.len() > LARGE_GUILD;
            let u = s.users.get_mut(&user_id).unwrap();
            u.guilds.push(gid);
            let member = Member {
                user_id,
                name: u.name.to_string(),
                online: true,
                roles: vec![],
            };
            (gid, s.guild_view(gid, user_id), row, member, large)
        };
        self.db.write(Write::Guild(gid, row));
        if !large {
            self.broadcast_guild(
                gid,
                &frame(&ServerFrame::MemberJoin {
                    guild_id: gid,
                    member,
                }),
                Some(user_id),
            );
        }
        self.send_user(user_id, &frame(&ServerFrame::GuildCreate { guild: view }));
        Ok(())
    }

    pub fn create_channel(&self, user_id: Id, guild_id: Id, name: &str) -> Result<(), AppError> {
        let name = clean_name(&name.to_lowercase().replace(' ', "-"), 32)
            .ok_or(AppError(400, "invalid channel name"))?;
        let cid = self.ids.next();
        {
            let mut s = self.inner.write();
            let g = s
                .guilds
                .get_mut(&guild_id)
                .ok_or(AppError(404, "unknown server"))?;
            if g.perms(guild_id, user_id) & perm::MANAGE_CHANNELS == 0 {
                return Err(FORBIDDEN);
            }
            if g.channels.len() >= 200 {
                return Err(AppError(400, "channel limit reached"));
            }
            g.channels.push(cid);
            s.channels
                .insert(cid, ChannelRec::new(Scope::Guild(guild_id), &name, true, 0));
        }
        self.db.write(Write::Channel(
            cid,
            ChannelRow {
                guild_id,
                name: name.clone(),
                recipients: vec![],
            },
        ));
        let bytes = frame(&ServerFrame::ChannelCreate {
            channel: Channel {
                id: cid,
                guild_id,
                name,
            },
        });
        self.broadcast_guild(guild_id, &bytes, None);
        Ok(())
    }

    /// Kick `target`; when `target == actor` this is "leave server".
    pub fn kick(&self, actor: Id, guild_id: Id, target: Id) -> Result<(), AppError> {
        let (row, small) = {
            let mut s = self.inner.write();
            let g = s
                .guilds
                .get_mut(&guild_id)
                .ok_or(AppError(404, "unknown server"))?;
            if !g.members.contains_key(&actor) || !g.members.contains_key(&target) {
                return Err(AppError(404, "not a member"));
            }
            if target == g.owner_id {
                return Err(AppError(400, "the owner can't leave or be kicked"));
            }
            if target != actor {
                if g.perms(guild_id, actor) & perm::KICK_MEMBERS == 0 {
                    return Err(FORBIDDEN);
                }
                if g.top(target) >= g.top(actor) {
                    return Err(AppError(403, "that member's role is not below yours"));
                }
            }
            g.members.remove(&target);
            let row = g.row();
            let small = g.members.len() <= LARGE_GUILD;
            if let Some(u) = s.users.get_mut(&target) {
                u.guilds.retain(|x| *x != guild_id);
            }
            (row, small)
        };
        self.db.write(Write::Guild(guild_id, row));
        self.send_user(target, &frame(&ServerFrame::GuildDelete { guild_id }));
        if small {
            self.broadcast_guild(
                guild_id,
                &frame(&ServerFrame::MemberRemove {
                    guild_id,
                    user_id: target,
                }),
                None,
            );
        }
        Ok(())
    }

    // ----------------------------------------------------------------- roles

    /// Checks that `actor` may grant `bits` (you can't hand out permissions
    /// you don't have yourself).
    fn can_grant(g: &GuildRec, gid: Id, actor: Id, bits: u64) -> Result<(), AppError> {
        if bits & !perm::ALL != 0 {
            return Err(AppError(400, "unknown permission bits"));
        }
        if bits & !g.perms(gid, actor) != 0 {
            return Err(AppError(403, "you can't grant permissions you don't have"));
        }
        Ok(())
    }

    pub fn create_role(
        &self,
        actor: Id,
        guild_id: Id,
        name: &str,
        color: u32,
        permissions: u64,
    ) -> Result<(), AppError> {
        let name = clean_name(name, 32).ok_or(AppError(400, "invalid role name"))?;
        let rid = self.ids.next();
        let (changed, row) = {
            let mut s = self.inner.write();
            let g = s
                .guilds
                .get_mut(&guild_id)
                .ok_or(AppError(404, "unknown server"))?;
            if g.perms(guild_id, actor) & perm::MANAGE_ROLES == 0 {
                return Err(FORBIDDEN);
            }
            Self::can_grant(g, guild_id, actor, permissions)?;
            if g.roles.len() > MAX_ROLES {
                return Err(AppError(400, "role limit reached"));
            }
            // New roles go to the bottom (just above @everyone) so whoever
            // created them can manage them; everything else moves up one.
            let before: HashMap<Id, u16> = g.roles.iter().map(|r| (r.id, r.position)).collect();
            for r in g.roles.iter_mut().filter(|r| r.id != guild_id) {
                r.position += 1;
            }
            g.roles.push(Role {
                id: rid,
                name,
                color: color & 0xFF_FFFF,
                permissions,
                position: 1,
            });
            g.renumber(guild_id);
            // Announce the new role and every role whose position moved.
            let changed: Vec<Role> = g
                .roles
                .iter()
                .filter(|r| before.get(&r.id) != Some(&r.position))
                .cloned()
                .collect();
            (changed, g.row())
        };
        self.db.write(Write::Guild(guild_id, row));
        self.broadcast_roles(guild_id, changed);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn update_role(
        &self,
        actor: Id,
        guild_id: Id,
        role_id: Id,
        name: &str,
        color: u32,
        permissions: u64,
        position: u16,
    ) -> Result<(), AppError> {
        let (changed, row) = {
            let mut s = self.inner.write();
            let g = s
                .guilds
                .get_mut(&guild_id)
                .ok_or(AppError(404, "unknown server"))?;
            if g.perms(guild_id, actor) & perm::MANAGE_ROLES == 0 {
                return Err(FORBIDDEN);
            }
            let old = g
                .role(role_id)
                .ok_or(AppError(404, "unknown role"))?
                .clone();
            let top = g.top(actor);
            if old.position as u32 >= top {
                return Err(AppError(403, "that role is not below yours"));
            }
            // Only newly added bits need to be grantable.
            Self::can_grant(g, guild_id, actor, permissions & !old.permissions)?;
            if permissions & !perm::ALL != 0 {
                return Err(AppError(400, "unknown permission bits"));
            }
            let is_everyone = role_id == guild_id;
            let name = if is_everyone {
                old.name.clone()
            } else {
                clean_name(name, 32).ok_or(AppError(400, "invalid role name"))?
            };
            let max_pos = (g.roles.len() - 1) as u16;
            let new_pos = if is_everyone {
                0
            } else {
                position.clamp(1, max_pos)
            };
            if !is_everyone && new_pos != old.position && new_pos as u32 >= top {
                return Err(AppError(403, "you can't move a role to or above your own"));
            }
            for r in g.roles.iter_mut() {
                if r.id == role_id {
                    r.name = name.clone();
                    r.color = color & 0xFF_FFFF;
                    r.permissions = permissions;
                }
            }
            if new_pos != old.position {
                // Remove and re-insert at new_pos, shifting the rest.
                let mut ordered: Vec<Role> = g.roles.drain(..).collect();
                ordered.sort_by_key(|r| r.position);
                let idx = ordered.iter().position(|r| r.id == role_id).unwrap();
                let moving = ordered.remove(idx);
                ordered.insert(new_pos as usize, moving);
                for (i, r) in ordered.iter_mut().enumerate() {
                    r.position = i as u16 + 1000; // force "changed" detection below
                }
                g.roles = ordered;
                let mut changed = g.renumber(guild_id);
                changed.retain(|r| r.id != guild_id);
                (changed, g.row())
            } else {
                (vec![g.role(role_id).unwrap().clone()], g.row())
            }
        };
        self.db.write(Write::Guild(guild_id, row));
        self.broadcast_roles(guild_id, changed);
        Ok(())
    }

    pub fn delete_role(&self, actor: Id, guild_id: Id, role_id: Id) -> Result<(), AppError> {
        if role_id == guild_id {
            return Err(AppError(400, "@everyone can't be deleted"));
        }
        let (changed, row) = {
            let mut s = self.inner.write();
            let g = s
                .guilds
                .get_mut(&guild_id)
                .ok_or(AppError(404, "unknown server"))?;
            if g.perms(guild_id, actor) & perm::MANAGE_ROLES == 0 {
                return Err(FORBIDDEN);
            }
            let role = g.role(role_id).ok_or(AppError(404, "unknown role"))?;
            if role.position as u32 >= g.top(actor) {
                return Err(AppError(403, "that role is not below yours"));
            }
            g.roles.retain(|r| r.id != role_id);
            for roles in g.members.values_mut() {
                roles.retain(|r| *r != role_id);
            }
            (g.renumber(guild_id), g.row())
        };
        self.db.write(Write::Guild(guild_id, row));
        self.broadcast_guild(
            guild_id,
            &frame(&ServerFrame::RoleDelete { guild_id, role_id }),
            None,
        );
        self.broadcast_roles(guild_id, changed);
        Ok(())
    }

    pub fn set_member_roles(
        &self,
        actor: Id,
        guild_id: Id,
        target: Id,
        roles: Vec<Id>,
    ) -> Result<(), AppError> {
        let mut roles = roles;
        roles.sort_unstable();
        roles.dedup();
        if roles.len() > MAX_ROLES_PER_MEMBER {
            return Err(AppError(400, "too many roles"));
        }
        let row = {
            let mut s = self.inner.write();
            let g = s
                .guilds
                .get_mut(&guild_id)
                .ok_or(AppError(404, "unknown server"))?;
            if g.perms(guild_id, actor) & perm::MANAGE_ROLES == 0 {
                return Err(FORBIDDEN);
            }
            let old = g
                .members
                .get(&target)
                .ok_or(AppError(404, "not a member"))?
                .clone();
            let top = g.top(actor);
            if target != actor && g.top(target) >= top {
                return Err(AppError(403, "that member's role is not below yours"));
            }
            for r in &roles {
                if *r == guild_id || g.role(*r).is_none() {
                    return Err(AppError(404, "unknown role"));
                }
            }
            // Every role being added or removed must be below the actor.
            let changed = roles
                .iter()
                .filter(|r| !old.contains(r))
                .chain(old.iter().filter(|r| !roles.contains(r)));
            for r in changed {
                if g.role(*r).is_some_and(|r| r.position as u32 >= top) {
                    return Err(AppError(403, "you can only assign roles below your own"));
                }
            }
            *g.members.get_mut(&target).unwrap() = roles.clone();
            g.row()
        };
        self.db.write(Write::Guild(guild_id, row));
        let bytes = frame(&ServerFrame::MemberUpdate {
            guild_id,
            user_id: target,
            roles,
        });
        self.broadcast_guild(guild_id, &bytes, None);
        Ok(())
    }

    fn broadcast_roles(&self, guild_id: Id, roles: Vec<Role>) {
        for role in roles {
            self.broadcast_guild(
                guild_id,
                &frame(&ServerFrame::RoleUpdate { guild_id, role }),
                None,
            );
        }
    }

    // ------------------------------------------------------------------ misc

    pub fn users(&self, ids: &[Id]) -> Bytes {
        let s = self.inner.read();
        let users = ids
            .iter()
            .take(100)
            .filter_map(|id| {
                s.users.get(id).map(|u| User {
                    id: *id,
                    name: u.name.to_string(),
                })
            })
            .collect();
        frame(&ServerFrame::Users { users })
    }

    pub fn stats(&self) -> Stats {
        let s = self.inner.read();
        Stats {
            users: s.users.len(),
            guilds: s.guilds.len(),
            channels: s.channels.len(),
            dms: s.dm_pairs.len(),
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
            let u = self.users.get(m)?;
            Some(Member {
                user_id: *m,
                name: u.name.to_string(),
                online: self.sessions.contains_key(m),
                roles: g.members.get(m).cloned().unwrap_or_default(),
            })
        };
        let members = if g.members.len() <= LARGE_GUILD {
            g.members.keys().filter_map(member).collect()
        } else {
            // Large guild: the viewer plus online members, capped.
            std::iter::once(&viewer)
                .chain(
                    g.members
                        .keys()
                        .filter(|m| **m != viewer && self.sessions.contains_key(m)),
                )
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
                .map(|c| Channel {
                    id: *c,
                    guild_id: gid,
                    name: self.channels[c].name.to_string(),
                })
                .collect(),
            members,
            member_count: g.members.len() as u32,
            roles: g.roles.clone(),
        }
    }

    fn dm_view(&self, cid: Id, viewer: Id) -> Option<Dm> {
        let c = self.channels.get(&cid)?;
        let Scope::Dm([a, b]) = c.scope else {
            return None;
        };
        let other = if a == viewer { b } else { a };
        let u = self.users.get(&other)?;
        Some(Dm {
            channel_id: cid,
            user: User {
                id: other,
                name: u.name.to_string(),
            },
            last_message_id: c.last_id,
        })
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
    pub dms: usize,
    pub online_users: usize,
    pub connections: usize,
    pub cached_messages: usize,
}

#[cfg(test)]
mod tests {
    use super::*;
    use betterds::proto::ServerFrame as F;

    fn open(dir: &std::path::Path) -> State {
        // A previous instance's writer thread may still hold the file briefly.
        for _ in 0..100 {
            if let Ok((db, loaded)) = Db::open(&dir.join("t.redb")) {
                return State::new(db, loaded, dir.join("media"));
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        panic!("could not reopen db");
    }

    fn fresh(name: &str) -> (State, PathBuf) {
        let dir = std::env::temp_dir().join(format!("betterds-test-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        (open(&dir), dir)
    }

    struct U {
        id: Id,
        rx: mpsc::Receiver<Bytes>,
    }

    impl U {
        fn frames(&mut self) -> Vec<F> {
            let mut v = vec![];
            while let Ok(b) = self.rx.try_recv() {
                v.push(proto::decode(&b).unwrap());
            }
            v
        }
    }

    fn user(st: &State, name: &str) -> U {
        let token = st.register(name, "password1").unwrap();
        let id = st.auth(&token).unwrap();
        let (tx, rx) = mpsc::channel(QUEUE);
        st.connect(id, tx);
        U { id, rx }
    }

    /// Owner creates a guild; returns (guild id, invite, general channel).
    fn guild(st: &State, owner: &mut U) -> (Id, String, Id) {
        owner.frames();
        st.create_guild(owner.id, "test").unwrap();
        for f in owner.frames() {
            if let F::GuildCreate { guild } = f {
                return (guild.id, guild.invite, guild.channels[0].id);
            }
        }
        panic!("no GuildCreate");
    }

    fn role_id(st: &State, gid: Id, name: &str) -> Id {
        st.inner.read().guilds[&gid]
            .roles
            .iter()
            .find(|r| r.name == name)
            .unwrap()
            .id
    }

    fn last_msg(st: &State, cid: Id) -> Id {
        st.inner.read().channels[&cid].last_id
    }

    #[test]
    fn permissions_and_roles() {
        let (st, dir) = fresh("perms");
        let mut owner = user(&st, "owner");
        let alice = user(&st, "alice");
        let bob = user(&st, "bob");
        let (gid, invite, cid) = guild(&st, &mut owner);
        st.join_guild(alice.id, &invite).unwrap();
        st.join_guild(bob.id, &invite).unwrap();
        assert_eq!(
            st.join_guild(bob.id, &invite),
            Err(AppError(409, "already a member"))
        );

        // Default @everyone: can talk and attach, but not moderate.
        st.send_message(bob.id, cid, "hi".into(), vec![], 0)
            .unwrap();
        let bob_msg = last_msg(&st, cid);
        st.send_message(alice.id, cid, "hey".into(), vec![], 0)
            .unwrap();
        let alice_msg = last_msg(&st, cid);
        assert_eq!(st.delete_message(alice.id, cid, bob_msg), Err(FORBIDDEN));
        assert_eq!(st.create_channel(alice.id, gid, "x"), Err(FORBIDDEN));
        assert_eq!(st.create_role(alice.id, gid, "x", 0, 0), Err(FORBIDDEN));
        assert_eq!(st.kick(alice.id, gid, bob.id), Err(FORBIDDEN));

        // Owner mutes @everyone.
        st.update_role(owner.id, gid, gid, "", 0, 0, 0).unwrap();
        assert_eq!(
            st.send_message(bob.id, cid, "x".into(), vec![], 0)
                .unwrap_err()
                .0,
            403
        );

        // Mod role: can talk, delete others' messages, kick.
        let mod_perms = perm::SEND_MESSAGES | perm::MANAGE_MESSAGES | perm::KICK_MEMBERS;
        st.create_role(owner.id, gid, "Mod", 0x3366ff, mod_perms)
            .unwrap();
        let mod_id = role_id(&st, gid, "Mod");
        st.set_member_roles(owner.id, gid, alice.id, vec![mod_id])
            .unwrap();
        st.send_message(alice.id, cid, "I'm a mod".into(), vec![], 0)
            .unwrap();
        st.delete_message(alice.id, cid, bob_msg).unwrap();
        assert_eq!(st.delete_message(bob.id, cid, alice_msg), Err(FORBIDDEN));
        // Mods have no MANAGE_ROLES.
        assert_eq!(
            st.set_member_roles(alice.id, gid, bob.id, vec![mod_id]),
            Err(FORBIDDEN)
        );
        // Nobody can kick the owner; the owner can't leave.
        assert_eq!(st.kick(alice.id, gid, owner.id).unwrap_err().0, 400);
        assert_eq!(st.kick(owner.id, gid, owner.id).unwrap_err().0, 400);

        // Kick bob: he gets GuildDelete and loses access.
        let mut bob = bob;
        bob.frames();
        st.kick(alice.id, gid, bob.id).unwrap();
        assert!(bob.frames().contains(&F::GuildDelete { guild_id: gid }));
        assert_eq!(st.history(bob.id, cid, 0, 50).unwrap_err().0, 403);
        assert_eq!(st.kick(alice.id, gid, bob.id).unwrap_err().0, 404);

        // Bob rejoins, then leaves on his own.
        st.join_guild(bob.id, &invite).unwrap();
        st.kick(bob.id, gid, bob.id).unwrap();
        assert!(!st.inner.read().guilds[&gid].members.contains_key(&bob.id));

        // Deleting a role strips it from members.
        st.delete_role(owner.id, gid, mod_id).unwrap();
        assert!(st.inner.read().guilds[&gid].members[&alice.id].is_empty());
        assert_eq!(
            st.send_message(alice.id, cid, "x".into(), vec![], 0)
                .unwrap_err()
                .0,
            403
        );
        assert_eq!(st.delete_role(owner.id, gid, gid).unwrap_err().0, 400);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Every mutation must reach clients, not just the server's state.
    #[test]
    fn role_events_are_broadcast() {
        let (st, dir) = fresh("events");
        let mut owner = user(&st, "owner");
        let mut alice = user(&st, "alice");
        let (gid, invite, _) = guild(&st, &mut owner);
        st.join_guild(alice.id, &invite).unwrap();
        alice.frames();

        st.create_role(owner.id, gid, "A", 1, perm::SEND_MESSAGES)
            .unwrap();
        let a = role_id(&st, gid, "A");
        let f = alice.frames();
        assert!(
            f.iter().any(
                |f| matches!(f, F::RoleUpdate { role, .. } if role.id == a && role.position == 1)
            ),
            "{f:?}"
        );

        st.create_role(owner.id, gid, "B", 2, 0).unwrap();
        let b = role_id(&st, gid, "B");
        let f = alice.frames();
        // B lands at 1 and A is pushed to 2: both must be announced.
        assert!(
            f.iter().any(
                |f| matches!(f, F::RoleUpdate { role, .. } if role.id == b && role.position == 1)
            ),
            "{f:?}"
        );
        assert!(
            f.iter().any(
                |f| matches!(f, F::RoleUpdate { role, .. } if role.id == a && role.position == 2)
            ),
            "{f:?}"
        );

        st.update_role(owner.id, gid, b, "B2", 3, 0, 1).unwrap();
        assert!(alice.frames().iter().any(
            |f| matches!(f, F::RoleUpdate { role, .. } if role.name == "B2" && role.color == 3)
        ));

        st.update_role(owner.id, gid, b, "B2", 3, 0, 2).unwrap();
        let f = alice.frames();
        assert!(
            f.iter().any(
                |f| matches!(f, F::RoleUpdate { role, .. } if role.id == b && role.position == 2)
            ),
            "{f:?}"
        );
        assert!(
            f.iter().any(
                |f| matches!(f, F::RoleUpdate { role, .. } if role.id == a && role.position == 1)
            ),
            "{f:?}"
        );

        st.set_member_roles(owner.id, gid, alice.id, vec![a])
            .unwrap();
        assert!(alice.frames().contains(&F::MemberUpdate {
            guild_id: gid,
            user_id: alice.id,
            roles: vec![a]
        }));

        st.delete_role(owner.id, gid, a).unwrap();
        let f = alice.frames();
        assert!(
            f.contains(&F::RoleDelete {
                guild_id: gid,
                role_id: a
            }),
            "{f:?}"
        );
        assert!(
            f.iter().any(
                |f| matches!(f, F::RoleUpdate { role, .. } if role.id == b && role.position == 1)
            ),
            "{f:?}"
        );

        st.create_channel(owner.id, gid, "News Room").unwrap();
        assert!(
            alice
                .frames()
                .iter()
                .any(|f| matches!(f, F::ChannelCreate { channel } if channel.name == "news-room"))
        );

        let mut bob = user(&st, "bob");
        st.join_guild(bob.id, &invite).unwrap();
        assert!(
            alice
                .frames()
                .iter()
                .any(|f| matches!(f, F::MemberJoin { member, .. } if member.user_id == bob.id))
        );
        bob.frames();
        st.kick(owner.id, gid, bob.id).unwrap();
        assert!(alice.frames().contains(&F::MemberRemove {
            guild_id: gid,
            user_id: bob.id
        }));
        assert!(bob.frames().contains(&F::GuildDelete { guild_id: gid }));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn role_hierarchy() {
        let (st, dir) = fresh("hier");
        let mut owner = user(&st, "owner");
        let alice = user(&st, "alice");
        let bob = user(&st, "bob");
        let carol = user(&st, "carol");
        let (gid, invite, _) = guild(&st, &mut owner);
        for u in [&alice, &bob, &carol] {
            st.join_guild(u.id, &invite).unwrap();
        }
        let admin_perms = perm::MANAGE_ROLES | perm::KICK_MEMBERS | perm::SEND_MESSAGES;
        st.create_role(owner.id, gid, "Helper", 0, perm::SEND_MESSAGES)
            .unwrap();
        st.create_role(owner.id, gid, "Admin", 0, admin_perms)
            .unwrap();
        // New roles land at the bottom; move Admin to the top.
        let helper = role_id(&st, gid, "Helper");
        let admin = role_id(&st, gid, "Admin");
        st.update_role(owner.id, gid, admin, "Admin", 0, admin_perms, 2)
            .unwrap();
        {
            let s = st.inner.read();
            let g = &s.guilds[&gid];
            assert_eq!(g.role(gid).unwrap().position, 0);
            assert_eq!(g.role(helper).unwrap().position, 1);
            assert_eq!(g.role(admin).unwrap().position, 2);
        }
        st.set_member_roles(owner.id, gid, alice.id, vec![admin])
            .unwrap();
        st.set_member_roles(owner.id, gid, carol.id, vec![admin])
            .unwrap();

        // Alice (Admin) manages what's below her...
        st.set_member_roles(alice.id, gid, bob.id, vec![helper])
            .unwrap();
        st.update_role(
            alice.id,
            gid,
            helper,
            "Helpers",
            0x00ff00,
            perm::SEND_MESSAGES,
            1,
        )
        .unwrap();
        st.kick(alice.id, gid, bob.id).unwrap();
        // ...but not her equals or above.
        assert_eq!(
            st.set_member_roles(alice.id, gid, bob.id, vec![admin])
                .unwrap_err()
                .0,
            404
        ); // bob was kicked
        st.join_guild(bob.id, &invite).unwrap();
        assert_eq!(
            st.set_member_roles(alice.id, gid, bob.id, vec![admin])
                .unwrap_err()
                .0,
            403
        );
        assert_eq!(st.kick(alice.id, gid, carol.id).unwrap_err().0, 403);
        assert_eq!(
            st.set_member_roles(alice.id, gid, carol.id, vec![])
                .unwrap_err()
                .0,
            403
        );
        assert_eq!(
            st.update_role(alice.id, gid, admin, "x", 0, admin_perms, 2)
                .unwrap_err()
                .0,
            403
        );
        assert_eq!(st.delete_role(alice.id, gid, admin).unwrap_err().0, 403);
        assert_eq!(
            st.update_role(alice.id, gid, helper, "Helpers", 0, perm::SEND_MESSAGES, 2)
                .unwrap_err()
                .0,
            403
        );
        // Can't hand out permissions she doesn't have.
        assert_eq!(
            st.create_role(alice.id, gid, "Boss", 0, perm::ADMINISTRATOR)
                .unwrap_err()
                .0,
            403
        );
        assert_eq!(
            st.update_role(alice.id, gid, helper, "H", 0, perm::MANAGE_CHANNELS, 1)
                .unwrap_err()
                .0,
            403
        );
        // She can create a role (it lands below her) and assign it.
        st.create_role(alice.id, gid, "Fan", 0, perm::SEND_MESSAGES)
            .unwrap();
        let fan = role_id(&st, gid, "Fan");
        st.set_member_roles(alice.id, gid, bob.id, vec![fan, helper])
            .unwrap();
        assert_eq!(
            st.inner.read().guilds[&gid].role(admin).unwrap().position,
            3
        );
        // Bad input.
        assert_eq!(
            st.set_member_roles(owner.id, gid, bob.id, vec![gid])
                .unwrap_err()
                .0,
            404
        );
        assert_eq!(
            st.create_role(owner.id, gid, "x", 0, 1 << 40)
                .unwrap_err()
                .0,
            400
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn direct_messages() {
        let (st, dir) = fresh("dms");
        let mut owner = user(&st, "owner");
        let mut alice = user(&st, "alice");
        let mut stranger = user(&st, "stranger");
        let (_gid, invite, _) = guild(&st, &mut owner);
        st.join_guild(alice.id, &invite).unwrap();

        assert_eq!(st.open_dm(owner.id, owner.id).unwrap_err().0, 400);
        assert_eq!(st.open_dm(stranger.id, alice.id).unwrap_err().0, 403);
        assert_eq!(st.open_dm(owner.id, 12345).unwrap_err().0, 404);

        owner.frames();
        alice.frames();
        st.open_dm(owner.id, alice.id).unwrap();
        let dm = match owner.frames().pop() {
            Some(F::DmCreate { dm }) => dm,
            f => panic!("expected DmCreate, got {f:?}"),
        };
        assert_eq!(dm.user.id, alice.id);
        // Alice isn't told until the first message.
        assert!(alice.frames().is_empty());
        // Opening again returns the same channel.
        st.open_dm(alice.id, owner.id).unwrap();
        match alice.frames().pop() {
            Some(F::DmCreate { dm: d }) => assert_eq!(d.channel_id, dm.channel_id),
            f => panic!("expected DmCreate, got {f:?}"),
        }

        st.send_message(owner.id, dm.channel_id, "psst".into(), vec![], 9)
            .unwrap();
        let f = alice.frames();
        assert!(matches!(f[0], F::DmCreate { .. }), "{f:?}");
        assert!(matches!(&f[1], F::MessageCreate { message, .. } if message.content == "psst"));
        // Strangers can't read or write it, and don't receive it.
        assert!(
            stranger
                .frames()
                .iter()
                .all(|f| !matches!(f, F::MessageCreate { .. }))
        );
        assert_eq!(
            st.history(stranger.id, dm.channel_id, 0, 50).unwrap_err().0,
            403
        );
        assert_eq!(
            st.send_message(stranger.id, dm.channel_id, "x".into(), vec![], 0)
                .unwrap_err()
                .0,
            403
        );
        // Only the author can delete in a DM.
        let mid = last_msg(&st, dm.channel_id);
        assert_eq!(
            st.delete_message(alice.id, dm.channel_id, mid),
            Err(FORBIDDEN)
        );
        st.send_message(alice.id, dm.channel_id, "hello back".into(), vec![], 0)
            .unwrap();
        let (h, complete) = st.history(owner.id, dm.channel_id, 0, 50).unwrap();
        assert_eq!(h.len(), 2);
        assert!(complete);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn persists_across_restart() {
        let (st, dir) = fresh("persist");
        let mut owner = user(&st, "owner");
        let alice = user(&st, "alice");
        let (gid, invite, cid) = guild(&st, &mut owner);
        st.join_guild(alice.id, &invite).unwrap();
        st.create_role(owner.id, gid, "Mod", 0xabcdef, perm::MANAGE_MESSAGES)
            .unwrap();
        let mod_id = role_id(&st, gid, "Mod");
        st.set_member_roles(owner.id, gid, alice.id, vec![mod_id])
            .unwrap();
        st.update_role(owner.id, gid, gid, "", 0, perm::SEND_MESSAGES, 0)
            .unwrap();
        st.open_dm(owner.id, alice.id).unwrap();
        let dm_cid = st.inner.read().dm_pairs[&pair(owner.id, alice.id)];
        st.send_message(owner.id, dm_cid, "secret".into(), vec![], 0)
            .unwrap();
        st.send_message(alice.id, cid, "public".into(), vec![], 0)
            .unwrap();
        st.db.flush();
        let (owner_id, alice_id) = (owner.id, alice.id);
        drop(st);

        let st = open(&dir);
        let mut alice = U {
            id: alice_id,
            rx: mpsc::channel(QUEUE).1,
        };
        let (tx, rx) = mpsc::channel(QUEUE);
        alice.rx = rx;
        st.connect(alice_id, tx);
        let ready = alice.frames().remove(0);
        let F::Ready { guilds, dms, .. } = ready else {
            panic!("no ready")
        };
        let g = &guilds[0];
        let role = g.roles.iter().find(|r| r.id == mod_id).unwrap();
        assert_eq!(
            (role.name.as_str(), role.color, role.position),
            ("Mod", 0xabcdef, 1)
        );
        assert_eq!(
            g.roles.iter().find(|r| r.id == gid).unwrap().permissions,
            perm::SEND_MESSAGES
        );
        let me = g.members.iter().find(|m| m.user_id == alice_id).unwrap();
        assert_eq!(me.roles, vec![mod_id]);
        assert_eq!(dms.len(), 1);
        assert_eq!(dms[0].user.id, owner_id);
        assert!(dms[0].last_message_id > 0);
        let (h, _) = st.history(alice_id, dm_cid, 0, 50).unwrap();
        assert_eq!(h[0].content, "secret");
        // New ids never collide with old ones.
        assert!(st.ids.next() > dms[0].last_message_id);
        let _ = std::fs::remove_dir_all(dir);
    }
}
