//! Persistence on redb (pure-Rust, copy-on-write B+tree, ACID).
//!
//! Writes go through a single writer thread that drains a queue and commits
//! everything it found in one transaction ("group commit"). Under load this
//! turns thousands of fsyncs per second into a handful, while every write is
//! still durable once its batch commits.

use anyhow::Result;
use betterds::proto::{Attachment, Id, Message, Role};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::mpsc;

const USERS: TableDefinition<u64, &[u8]> = TableDefinition::new("users");
const TOKENS: TableDefinition<&[u8], u64> = TableDefinition::new("tokens");
const GUILDS: TableDefinition<u64, &[u8]> = TableDefinition::new("guilds");
const CHANNELS: TableDefinition<u64, &[u8]> = TableDefinition::new("channels");
const MESSAGES: TableDefinition<(u64, u64), &[u8]> = TableDefinition::new("messages");
const MEDIA: TableDefinition<&str, &[u8]> = TableDefinition::new("media");

#[derive(Serialize, Deserialize, Clone)]
pub struct UserRow {
    pub name: String,
    pub salt: [u8; 16],
    pub hash: [u8; 32],
}

#[derive(Serialize, Deserialize, Clone)]
pub struct GuildRow {
    pub name: String,
    pub owner_id: Id,
    pub invite: String,
    pub members: Vec<Id>,
    // Fields below were added later; `default` keeps old rows readable.
    #[serde(default)]
    pub roles: Vec<Role>,
    /// Only members that have at least one role.
    #[serde(default)]
    pub member_roles: Vec<(Id, Vec<Id>)>,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct ChannelRow {
    /// 0 for DM channels.
    pub guild_id: Id,
    pub name: String,
    /// The two participants of a DM channel; empty for guild channels.
    #[serde(default)]
    pub recipients: Vec<Id>,
}

pub enum Write {
    User(Id, UserRow),
    Token([u8; 32], Id),
    Guild(Id, GuildRow),
    Channel(Id, ChannelRow),
    Message(Arc<Message>),
    DeleteMessage(Id, Id),
    Media(String, Attachment),
    /// Signals once everything queued before it is committed.
    Barrier(mpsc::Sender<()>),
}

pub struct Loaded {
    pub users: Vec<(Id, UserRow)>,
    pub tokens: Vec<([u8; 32], Id)>,
    pub guilds: Vec<(Id, GuildRow)>,
    pub channels: Vec<(Id, ChannelRow)>,
    /// Newest message id per channel.
    pub last_ids: HashMap<Id, Id>,
    pub max_id: Id,
}

#[derive(Clone)]
pub struct Db {
    db: Arc<Database>,
    tx: mpsc::Sender<Write>,
}

fn enc<T: Serialize>(v: &T) -> Vec<u8> {
    rmp_serde::to_vec(v).unwrap()
}
fn dec<'a, T: Deserialize<'a>>(b: &'a [u8]) -> Result<T> {
    Ok(rmp_serde::from_slice(b)?)
}

impl Db {
    pub fn open(path: &Path) -> Result<(Db, Loaded)> {
        let db = Arc::new(Database::create(path)?);
        {
            let w = db.begin_write()?;
            w.open_table(USERS)?;
            w.open_table(TOKENS)?;
            w.open_table(GUILDS)?;
            w.open_table(CHANNELS)?;
            w.open_table(MESSAGES)?;
            w.open_table(MEDIA)?;
            w.commit()?;
        }

        let mut loaded = Loaded {
            users: vec![],
            tokens: vec![],
            guilds: vec![],
            channels: vec![],
            last_ids: HashMap::new(),
            max_id: 0,
        };
        {
            let r = db.begin_read()?;
            for e in r.open_table(USERS)?.iter()? {
                let (k, v) = e?;
                loaded.max_id = loaded.max_id.max(k.value());
                loaded.users.push((k.value(), dec(v.value())?));
            }
            for e in r.open_table(TOKENS)?.iter()? {
                let (k, v) = e?;
                let mut t = [0u8; 32];
                t.copy_from_slice(k.value());
                loaded.tokens.push((t, v.value()));
            }
            for e in r.open_table(GUILDS)?.iter()? {
                let (k, v) = e?;
                loaded.max_id = loaded.max_id.max(k.value());
                loaded.guilds.push((k.value(), dec(v.value())?));
            }
            for e in r.open_table(CHANNELS)?.iter()? {
                let (k, v) = e?;
                loaded.max_id = loaded.max_id.max(k.value());
                loaded.channels.push((k.value(), dec(v.value())?));
            }
            // Highest message id: messages are keyed (channel, id), so take
            // the last of each channel.
            let msgs = r.open_table(MESSAGES)?;
            for (cid, _) in &loaded.channels {
                if let Some(e) = msgs.range((*cid, 0)..=(*cid, u64::MAX))?.next_back() {
                    let last = e?.0.value().1;
                    loaded.max_id = loaded.max_id.max(last);
                    loaded.last_ids.insert(*cid, last);
                }
            }
        }

        let (tx, rx) = mpsc::channel::<Write>();
        let wdb = db.clone();
        std::thread::Builder::new()
            .name("db-writer".into())
            .spawn(move || writer(wdb, rx))?;
        Ok((Db { db, tx }, loaded))
    }

    /// Blocks until every write queued so far is committed to disk.
    pub fn flush(&self) {
        let (tx, rx) = mpsc::channel();
        if self.tx.send(Write::Barrier(tx)).is_ok() {
            let _ = rx.recv();
        }
    }

    pub fn write(&self, w: Write) {
        // The writer thread only exits when every sender is gone.
        let _ = self.tx.send(w);
    }

    /// Up to `limit` messages in `channel` with id < `before`, oldest first.
    pub fn history(&self, channel: Id, before: Id, limit: usize) -> Result<Vec<Message>> {
        let r = self.db.begin_read()?;
        let t = r.open_table(MESSAGES)?;
        let mut out = Vec::with_capacity(limit);
        for e in t.range((channel, 0)..(channel, before))?.rev().take(limit) {
            out.push(dec(e?.1.value())?);
        }
        out.reverse();
        Ok(out)
    }

    pub fn media(&self, hash: &str) -> Result<Option<Attachment>> {
        let r = self.db.begin_read()?;
        let t = r.open_table(MEDIA)?;
        match t.get(hash)? {
            Some(v) => Ok(Some(dec(v.value())?)),
            None => Ok(None),
        }
    }
}

fn writer(db: Arc<Database>, rx: mpsc::Receiver<Write>) {
    while let Ok(first) = rx.recv() {
        let mut batch = vec![first];
        while batch.len() < 4096 {
            match rx.try_recv() {
                Ok(w) => batch.push(w),
                Err(_) => break,
            }
        }
        let mut barriers = vec![];
        batch.retain_mut(|w| match w {
            Write::Barrier(tx) => {
                barriers.push(tx.clone());
                false
            }
            _ => true,
        });
        if !batch.is_empty()
            && let Err(e) = commit(&db, batch)
        {
            tracing::error!("db commit failed: {e:#}");
        }
        for b in barriers {
            let _ = b.send(());
        }
    }
}

fn commit(db: &Database, batch: Vec<Write>) -> Result<()> {
    let w = db.begin_write()?;
    {
        let mut users = w.open_table(USERS)?;
        let mut tokens = w.open_table(TOKENS)?;
        let mut guilds = w.open_table(GUILDS)?;
        let mut channels = w.open_table(CHANNELS)?;
        let mut messages = w.open_table(MESSAGES)?;
        let mut media = w.open_table(MEDIA)?;
        for op in batch {
            match op {
                Write::User(id, row) => {
                    users.insert(id, enc(&row).as_slice())?;
                }
                Write::Token(t, uid) => {
                    tokens.insert(t.as_slice(), uid)?;
                }
                Write::Guild(id, row) => {
                    guilds.insert(id, enc(&row).as_slice())?;
                }
                Write::Channel(id, row) => {
                    channels.insert(id, enc(&row).as_slice())?;
                }
                Write::Message(m) => {
                    messages.insert((m.channel_id, m.id), enc(&*m).as_slice())?;
                }
                Write::DeleteMessage(c, id) => {
                    messages.remove((c, id))?;
                }
                Write::Media(h, a) => {
                    media.insert(h.as_str(), enc(&a).as_slice())?;
                }
                Write::Barrier(_) => {}
            }
        }
    }
    w.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Rows written by the first version (no roles / DMs) must still load.
    #[test]
    fn old_rows_still_decode() {
        let old_guild = rmp_serde::to_vec(&("g", 1u64, "invite", vec![1u64, 2])).unwrap();
        let g: GuildRow = dec(&old_guild).unwrap();
        assert_eq!(g.members, vec![1, 2]);
        assert!(g.roles.is_empty() && g.member_roles.is_empty());

        let old_channel = rmp_serde::to_vec(&(5u64, "general")).unwrap();
        let c: ChannelRow = dec(&old_channel).unwrap();
        assert_eq!((c.guild_id, c.name.as_str()), (5, "general"));
        assert!(c.recipients.is_empty());
    }
}
