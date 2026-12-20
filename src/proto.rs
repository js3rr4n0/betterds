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
    /// Role ids (never includes @everyone, which everybody has implicitly).
    pub roles: Vec<Id>,
}

/// A guild role. The `@everyone` role has `id == guild_id` and position 0.
/// Higher position = higher in the hierarchy: you can only manage roles and
/// members strictly below your own highest role (the owner is above all).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Role {
    pub id: Id,
    pub name: String,
    /// 0xRRGGBB, 0 = no color.
    pub color: u32,
    pub permissions: u64,
    pub position: u16,
}

/// Permission bits.
pub mod perm {
    pub const SEND_MESSAGES: u64 = 1 << 0;
    pub const ATTACH_FILES: u64 = 1 << 1;
    pub const MANAGE_MESSAGES: u64 = 1 << 2;
    pub const MANAGE_CHANNELS: u64 = 1 << 3;
    pub const MANAGE_ROLES: u64 = 1 << 4;
    pub const KICK_MEMBERS: u64 = 1 << 5;
    pub const ADMINISTRATOR: u64 = 1 << 6;
    pub const ALL: u64 = (1 << 7) - 1;
    pub const DEFAULT_EVERYONE: u64 = SEND_MESSAGES | ATTACH_FILES;
}

/// A direct-message conversation as seen by one participant.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Dm {
    pub channel_id: Id,
    /// The other participant.
    pub user: User,
    /// 0 if no messages yet.
    pub last_message_id: Id,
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
    pub roles: Vec<Role>,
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
// Frames: `[op, [field, field, ...]]`
// ---------------------------------------------------------------------------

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
    pub const DM_CREATE: u8 = 11;
    pub const ROLE_UPDATE: u8 = 12;
    pub const ROLE_DELETE: u8 = 13;
    pub const MEMBER_UPDATE: u8 = 14;
    pub const MEMBER_REMOVE: u8 = 15;
    pub const GUILD_DELETE: u8 = 16;

    pub const C_IDENTIFY: u8 = 0;
    pub const C_SEND: u8 = 1;
    pub const C_TYPING: u8 = 2;
    pub const C_HISTORY: u8 = 3;
    pub const C_CREATE_GUILD: u8 = 4;
    pub const C_JOIN_GUILD: u8 = 5;
    pub const C_CREATE_CHANNEL: u8 = 6;
    pub const C_DELETE_MESSAGE: u8 = 7;
    pub const C_USERS: u8 = 8;
    pub const C_OPEN_DM: u8 = 9;
    pub const C_CREATE_ROLE: u8 = 10;
    pub const C_UPDATE_ROLE: u8 = 11;
    pub const C_DELETE_ROLE: u8 = 12;
    pub const C_SET_MEMBER_ROLES: u8 = 13;
    pub const C_KICK: u8 = 14;
}

/// Defines a frame enum whose wire form is `[op, [fields...]]`, with serde
/// impls generated from the field list.
macro_rules! frames {
    ($(#[$m:meta])* $name:ident { $( $(#[$vm:meta])* $op:path => $var:ident { $($f:ident : $t:ty),* $(,)? } ),* $(,)? }) => {
        $(#[$m])*
        #[derive(Debug, Clone, PartialEq)]
        pub enum $name { $( $(#[$vm])* $var { $($f: $t),* } ),* }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                let mut t = s.serialize_tuple(2)?;
                match self {
                    $( $name::$var { $($f),* } => {
                        t.serialize_element(&$op)?;
                        t.serialize_element(&( $($f,)* ))?;
                    } )*
                }
                t.end()
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                struct V;
                impl<'de> Visitor<'de> for V {
                    type Value = $name;
                    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                        f.write_str("[op, [fields]]")
                    }
                    fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<$name, A::Error> {
                        let op: u8 = a.next_element()?.ok_or_else(|| de::Error::invalid_length(0, &self))?;
                        match op {
                            $( $op => {
                                let ( $($f,)* ): ( $($t,)* ) =
                                    a.next_element()?.ok_or_else(|| de::Error::invalid_length(1, &self))?;
                                Ok($name::$var { $($f),* })
                            } )*
                            other => Err(de::Error::custom(format_args!("unknown op {other}"))),
                        }
                    }
                }
                d.deserialize_tuple(2, V)
            }
        }
    };
}

frames! {
    /// Server -> client.
    ServerFrame {
        op::READY => Ready { user: User, guilds: Vec<Guild>, dms: Vec<Dm> },
        op::MESSAGE_CREATE => MessageCreate { message: Message, nonce: u32 },
        op::TYPING => Typing { channel_id: Id, user_id: Id },
        op::PRESENCE => Presence { user_id: Id, online: bool },
        op::GUILD_CREATE => GuildCreate { guild: Guild },
        op::CHANNEL_CREATE => ChannelCreate { channel: Channel },
        op::HISTORY => History { channel_id: Id, messages: Vec<Message>, complete: bool },
        op::MEMBER_JOIN => MemberJoin { guild_id: Id, member: Member },
        op::ERROR => Error { code: u16, message: String },
        op::MESSAGE_DELETE => MessageDelete { channel_id: Id, id: Id },
        op::USERS => Users { users: Vec<User> },
        op::DM_CREATE => DmCreate { dm: Dm },
        op::ROLE_UPDATE => RoleUpdate { guild_id: Id, role: Role },
        op::ROLE_DELETE => RoleDelete { guild_id: Id, role_id: Id },
        op::MEMBER_UPDATE => MemberUpdate { guild_id: Id, user_id: Id, roles: Vec<Id> },
        op::MEMBER_REMOVE => MemberRemove { guild_id: Id, user_id: Id },
        /// You were removed from (or left) a guild.
        op::GUILD_DELETE => GuildDelete { guild_id: Id },
    }
}

frames! {
    /// Client -> server.
    ClientFrame {
        op::C_IDENTIFY => Identify { token: String },
        op::C_SEND => Send { channel_id: Id, content: String, attachments: Vec<String>, nonce: u32 },
        op::C_TYPING => Typing { channel_id: Id },
        op::C_HISTORY => History { channel_id: Id, before: Id, limit: u8 },
        op::C_CREATE_GUILD => CreateGuild { name: String },
        op::C_JOIN_GUILD => JoinGuild { invite: String },
        op::C_CREATE_CHANNEL => CreateChannel { guild_id: Id, name: String },
        op::C_DELETE_MESSAGE => DeleteMessage { channel_id: Id, id: Id },
        /// Resolve user ids -> names (max 100 per request).
        op::C_USERS => Users { ids: Vec<Id> },
        /// Open (or create) the DM channel with a user you share a guild with.
        op::C_OPEN_DM => OpenDm { user_id: Id },
        op::C_CREATE_ROLE => CreateRole { guild_id: Id, name: String, color: u32, permissions: u64 },
        /// `position` moves the role in the hierarchy (1 = lowest above @everyone).
        op::C_UPDATE_ROLE => UpdateRole { guild_id: Id, role_id: Id, name: String, color: u32, permissions: u64, position: u16 },
        op::C_DELETE_ROLE => DeleteRole { guild_id: Id, role_id: Id },
        op::C_SET_MEMBER_ROLES => SetMemberRoles { guild_id: Id, user_id: Id, roles: Vec<Id> },
        /// Kick a member; kicking yourself leaves the guild.
        op::C_KICK => Kick { guild_id: Id, user_id: Id },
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
        let f = ServerFrame::MessageCreate {
            message: m.clone(),
            nonce: 7,
        };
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

#[cfg(test)]
mod frame_tests {
    use super::*;

    #[test]
    fn every_frame_roundtrips() {
        let role = Role {
            id: 1,
            name: "Mod".into(),
            color: 0xff00ff,
            permissions: perm::ALL,
            position: 3,
        };
        let user = User {
            id: 2,
            name: "a".into(),
        };
        let dm = Dm {
            channel_id: 3,
            user: user.clone(),
            last_message_id: 4,
        };
        let member = Member {
            user_id: 2,
            name: "a".into(),
            online: true,
            roles: vec![1],
        };
        let guild = Guild {
            id: 5,
            name: "g".into(),
            owner_id: 2,
            invite: "x".into(),
            channels: vec![Channel {
                id: 6,
                guild_id: 5,
                name: "general".into(),
            }],
            members: vec![member.clone()],
            member_count: 1,
            roles: vec![role.clone()],
        };
        let server = vec![
            ServerFrame::Ready {
                user: user.clone(),
                guilds: vec![guild.clone()],
                dms: vec![dm.clone()],
            },
            ServerFrame::GuildCreate { guild },
            ServerFrame::DmCreate { dm },
            ServerFrame::RoleUpdate { guild_id: 5, role },
            ServerFrame::RoleDelete {
                guild_id: 5,
                role_id: 1,
            },
            ServerFrame::MemberUpdate {
                guild_id: 5,
                user_id: 2,
                roles: vec![1, 7],
            },
            ServerFrame::MemberRemove {
                guild_id: 5,
                user_id: 2,
            },
            ServerFrame::GuildDelete { guild_id: 5 },
            ServerFrame::MemberJoin {
                guild_id: 5,
                member,
            },
            ServerFrame::Users { users: vec![user] },
            ServerFrame::Error {
                code: 403,
                message: "no".into(),
            },
        ];
        for f in server {
            assert_eq!(decode::<ServerFrame>(&encode(&f)).unwrap(), f);
        }
        let client = vec![
            ClientFrame::OpenDm { user_id: 9 },
            ClientFrame::CreateRole {
                guild_id: 1,
                name: "r".into(),
                color: 1,
                permissions: 3,
            },
            ClientFrame::UpdateRole {
                guild_id: 1,
                role_id: 2,
                name: "r".into(),
                color: 1,
                permissions: 3,
                position: 2,
            },
            ClientFrame::DeleteRole {
                guild_id: 1,
                role_id: 2,
            },
            ClientFrame::SetMemberRoles {
                guild_id: 1,
                user_id: 2,
                roles: vec![3],
            },
            ClientFrame::Kick {
                guild_id: 1,
                user_id: 2,
            },
            ClientFrame::Identify { token: "t".into() },
        ];
        for f in client {
            assert_eq!(decode::<ClientFrame>(&encode(&f)).unwrap(), f);
        }
        // Garbage must be rejected, not panic.
        assert!(decode::<ClientFrame>(&[0x92, 99, 0x90]).is_err());
        assert!(decode::<ClientFrame>(&[0x92, 1, 0x90]).is_err());
        assert!(decode::<ClientFrame>(b"").is_err());
    }
}
