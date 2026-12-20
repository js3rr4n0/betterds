//! Wire protocol.
//!
//! Every WebSocket frame is a binary MessagePack array `[op, payload]`.
//! Structs are encoded as positional arrays (no field names on the wire),
//! which makes a typical chat message ~3-4x smaller than Discord's JSON
//! gateway payloads before any compression.
//!
//! IDs are 53-bit snowflakes so that browsers can hold them in a plain
//! `Number` without BigInt.

use serde::de::{self, SeqAccess, Visitor};
use serde::ser::SerializeTuple;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;

pub type Id = u64;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct User {
    pub id: Id,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Channel {
    pub id: Id,
    pub guild_id: Id,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Member {
    pub user_id: Id,
    pub name: String,
    pub online: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Guild {
    pub id: Id,
    pub name: String,
    pub owner_id: Id,
    pub invite: String,
    pub channels: Vec<Channel>,
    /// Full list for small guilds; for large guilds (> LARGE_GUILD members)
    /// only online members, capped. Clients resolve other authors with
    /// `ClientFrame::Users`.
    pub members: Vec<Member>,
    pub member_count: u32,
}

/// Above this many members a guild stops fanning out joins/presence to
/// everyone and sends partial member lists (avoids O(n^2) traffic).
pub const LARGE_GUILD: usize = 250;

/// Image attachment metadata. The bytes themselves never travel over the
/// gateway: clients get a ~100-byte inline preview and lazily fetch the
/// thumbnail / full image from `/media/<hash>/{thumb,full}` (immutable,
/// content-addressed, cacheable forever).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Attachment {
    /// 128-bit BLAKE3 content hash, hex.
    pub hash: String,
    pub width: u32,
    pub height: u32,
    /// Size in bytes of the full-size stored file.
    pub size: u32,
    /// 1 = animated (served as original GIF), 0 = still image (WebP).
    pub animated: bool,
    /// Tiny RGB preview (max 8px on the longest side), rendered blurred
    /// by the client while the thumbnail loads.
    pub preview_w: u8,
    pub preview_h: u8,
    #[serde(with = "serde_bytes")]
    pub preview: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Message {
    /// Snowflake; also encodes the creation time.
    pub id: Id,
    pub channel_id: Id,
    pub author_id: Id,
    pub content: String,
    pub attachments: Vec<Attachment>,
}

// ---------------------------------------------------------------------------
// Server -> client
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub enum ServerFrame {
    Ready { user: User, guilds: Vec<Guild> },
    MessageCreate { message: Message, nonce: u32 },
    Typing { channel_id: Id, user_id: Id },
    Presence { user_id: Id, online: bool },
    GuildCreate(Guild),
    ChannelCreate(Channel),
    History { channel_id: Id, messages: Vec<Message>, complete: bool },
    MemberJoin { guild_id: Id, member: Member },
    Error { code: u16, message: String },
    MessageDelete { channel_id: Id, id: Id },
    Users(Vec<User>),
}

pub mod op {
    pub const READY: u8 = 0;
    pub const MESSAGE_CREATE: u8 = 1;
    pub const TYPING: u8 = 2;
    pub const PRESENCE: u8 = 3;
    pub const GUILD_CREATE: u8 = 4;
    pub const CHANNEL_CREATE: u8 = 5;
    pub const HISTORY: u8 = 6;
    pub const MEMBER_JOIN: u8 = 7;
    pub const ERROR: u8 = 8;
    pub const MESSAGE_DELETE: u8 = 9;
    pub const USERS: u8 = 10;

    pub const C_IDENTIFY: u8 = 0;
    pub const C_SEND: u8 = 1;
    pub const C_TYPING: u8 = 2;
    pub const C_HISTORY: u8 = 3;
    pub const C_CREATE_GUILD: u8 = 4;
    pub const C_JOIN_GUILD: u8 = 5;
    pub const C_CREATE_CHANNEL: u8 = 6;
    pub const C_DELETE_MESSAGE: u8 = 7;
    pub const C_USERS: u8 = 8;
}

impl Serialize for ServerFrame {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut t = s.serialize_tuple(2)?;
        match self {
            ServerFrame::Ready { user, guilds } => {
                t.serialize_element(&op::READY)?;
                t.serialize_element(&(user, guilds))?;
            }
            ServerFrame::MessageCreate { message, nonce } => {
                t.serialize_element(&op::MESSAGE_CREATE)?;
                t.serialize_element(&(message, nonce))?;
            }
            ServerFrame::Typing { channel_id, user_id } => {
                t.serialize_element(&op::TYPING)?;
                t.serialize_element(&(channel_id, user_id))?;
            }
            ServerFrame::Presence { user_id, online } => {
                t.serialize_element(&op::PRESENCE)?;
                t.serialize_element(&(user_id, online))?;
            }
            ServerFrame::GuildCreate(g) => {
                t.serialize_element(&op::GUILD_CREATE)?;
                t.serialize_element(g)?;
            }
            ServerFrame::ChannelCreate(c) => {
                t.serialize_element(&op::CHANNEL_CREATE)?;
                t.serialize_element(c)?;
            }
            ServerFrame::History { channel_id, messages, complete } => {
                t.serialize_element(&op::HISTORY)?;
                t.serialize_element(&(channel_id, messages, complete))?;
            }
            ServerFrame::MemberJoin { guild_id, member } => {
                t.serialize_element(&op::MEMBER_JOIN)?;
                t.serialize_element(&(guild_id, member))?;
            }
            ServerFrame::Error { code, message } => {
                t.serialize_element(&op::ERROR)?;
                t.serialize_element(&(code, message))?;
            }
            ServerFrame::MessageDelete { channel_id, id } => {
                t.serialize_element(&op::MESSAGE_DELETE)?;
                t.serialize_element(&(channel_id, id))?;
            }
            ServerFrame::Users(u) => {
                t.serialize_element(&op::USERS)?;
                t.serialize_element(u)?;
            }
        }
        t.end()
    }
}

impl<'de> Deserialize<'de> for ServerFrame {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = ServerFrame;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("[op, payload]")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<ServerFrame, A::Error> {
                let op: u8 = a.next_element()?.ok_or_else(|| de::Error::invalid_length(0, &self))?;
                macro_rules! next {
                    () => {
                        a.next_element()?.ok_or_else(|| de::Error::invalid_length(1, &self))?
                    };
                }
                Ok(match op {
                    op::READY => {
                        let (user, guilds) = next!();
                        ServerFrame::Ready { user, guilds }
                    }
                    op::MESSAGE_CREATE => {
                        let (message, nonce) = next!();
                        ServerFrame::MessageCreate { message, nonce }
                    }
                    op::TYPING => {
                        let (channel_id, user_id) = next!();
                        ServerFrame::Typing { channel_id, user_id }
                    }
                    op::PRESENCE => {
                        let (user_id, online) = next!();
                        ServerFrame::Presence { user_id, online }
                    }
                    op::GUILD_CREATE => ServerFrame::GuildCreate(next!()),
                    op::CHANNEL_CREATE => ServerFrame::ChannelCreate(next!()),
                    op::HISTORY => {
                        let (channel_id, messages, complete) = next!();
                        ServerFrame::History { channel_id, messages, complete }
                    }
                    op::MEMBER_JOIN => {
                        let (guild_id, member) = next!();
                        ServerFrame::MemberJoin { guild_id, member }
                    }
                    op::ERROR => {
                        let (code, message) = next!();
                        ServerFrame::Error { code, message }
                    }
                    op::MESSAGE_DELETE => {
                        let (channel_id, id) = next!();
                        ServerFrame::MessageDelete { channel_id, id }
                    }
                    op::USERS => ServerFrame::Users(next!()),
                    other => return Err(de::Error::custom(format!("unknown op {other}"))),
                })
            }
        }
        d.deserialize_tuple(2, V)
    }
}

// ---------------------------------------------------------------------------
// Client -> server
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub enum ClientFrame {
    Identify { token: String },
    Send { channel_id: Id, content: String, attachments: Vec<String>, nonce: u32 },
    Typing { channel_id: Id },
    History { channel_id: Id, before: Id, limit: u8 },
    CreateGuild { name: String },
    JoinGuild { invite: String },
    CreateChannel { guild_id: Id, name: String },
    DeleteMessage { channel_id: Id, id: Id },
    /// Resolve user ids -> names (max 100 per request).
    Users { ids: Vec<Id> },
}

impl Serialize for ClientFrame {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut t = s.serialize_tuple(2)?;
        match self {
            ClientFrame::Identify { token } => {
                t.serialize_element(&op::C_IDENTIFY)?;
                t.serialize_element(&(token,))?;
            }
            ClientFrame::Send { channel_id, content, attachments, nonce } => {
                t.serialize_element(&op::C_SEND)?;
                t.serialize_element(&(channel_id, content, attachments, nonce))?;
            }
            ClientFrame::Typing { channel_id } => {
                t.serialize_element(&op::C_TYPING)?;
                t.serialize_element(&(channel_id,))?;
            }
            ClientFrame::History { channel_id, before, limit } => {
                t.serialize_element(&op::C_HISTORY)?;
                t.serialize_element(&(channel_id, before, limit))?;
            }
            ClientFrame::CreateGuild { name } => {
                t.serialize_element(&op::C_CREATE_GUILD)?;
                t.serialize_element(&(name,))?;
            }
            ClientFrame::JoinGuild { invite } => {
                t.serialize_element(&op::C_JOIN_GUILD)?;
                t.serialize_element(&(invite,))?;
            }
            ClientFrame::CreateChannel { guild_id, name } => {
                t.serialize_element(&op::C_CREATE_CHANNEL)?;
                t.serialize_element(&(guild_id, name))?;
            }
            ClientFrame::DeleteMessage { channel_id, id } => {
                t.serialize_element(&op::C_DELETE_MESSAGE)?;
                t.serialize_element(&(channel_id, id))?;
            }
            ClientFrame::Users { ids } => {
                t.serialize_element(&op::C_USERS)?;
                t.serialize_element(&(ids,))?;
            }
        }
        t.end()
    }
}

impl<'de> Deserialize<'de> for ClientFrame {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = ClientFrame;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("[op, payload]")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<ClientFrame, A::Error> {
                let op: u8 = a.next_element()?.ok_or_else(|| de::Error::invalid_length(0, &self))?;
                macro_rules! next {
                    () => {
                        a.next_element()?.ok_or_else(|| de::Error::invalid_length(1, &self))?
                    };
                }
                Ok(match op {
                    op::C_IDENTIFY => {
                        let (token,): (String,) = next!();
                        ClientFrame::Identify { token }
                    }
                    op::C_SEND => {
                        let (channel_id, content, attachments, nonce) = next!();
                        ClientFrame::Send { channel_id, content, attachments, nonce }
                    }
                    op::C_TYPING => {
                        let (channel_id,): (Id,) = next!();
                        ClientFrame::Typing { channel_id }
                    }
                    op::C_HISTORY => {
                        let (channel_id, before, limit) = next!();
                        ClientFrame::History { channel_id, before, limit }
                    }
                    op::C_CREATE_GUILD => {
                        let (name,): (String,) = next!();
                        ClientFrame::CreateGuild { name }
                    }
                    op::C_JOIN_GUILD => {
                        let (invite,): (String,) = next!();
                        ClientFrame::JoinGuild { invite }
                    }
                    op::C_CREATE_CHANNEL => {
                        let (guild_id, name) = next!();
                        ClientFrame::CreateChannel { guild_id, name }
                    }
                    op::C_DELETE_MESSAGE => {
                        let (channel_id, id) = next!();
                        ClientFrame::DeleteMessage { channel_id, id }
                    }
                    op::C_USERS => {
                        let (ids,): (Vec<Id>,) = next!();
                        ClientFrame::Users { ids }
                    }
                    other => return Err(de::Error::custom(format!("unknown op {other}"))),
                })
            }
        }
        d.deserialize_tuple(2, V)
    }
}

pub fn encode<T: Serialize>(v: &T) -> Vec<u8> {
    // `to_vec` (not `to_vec_named`) => structs as positional arrays.
    rmp_serde::to_vec(v).expect("msgpack encode cannot fail for these types")
}

pub fn decode<'a, T: Deserialize<'a>>(b: &'a [u8]) -> Result<T, rmp_serde::decode::Error> {
    rmp_serde::from_slice(b)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_size() {
        let m = Message {
            id: 123456789012345,
            channel_id: 223456789012345,
            author_id: 323456789012345,
            content: "hello world".into(),
            attachments: vec![],
        };
        let f = ServerFrame::MessageCreate { message: m.clone(), nonce: 7 };
        let b = encode(&f);
        assert_eq!(decode::<ServerFrame>(&b).unwrap(), f);
        // 3 ids (9 bytes each) + string + framing.
        assert!(b.len() < 48, "frame is {} bytes", b.len());

        let c = ClientFrame::Send {
            channel_id: 5,
            content: "hi".into(),
            attachments: vec!["ab".into()],
            nonce: 1,
        };
        assert_eq!(decode::<ClientFrame>(&encode(&c)).unwrap(), c);
    }
}
