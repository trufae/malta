use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io::{Cursor, Read};
use std::sync::Once;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use matrix_sdk::config::{SyncSettings, SyncToken};
use matrix_sdk::deserialized_responses::TimelineEvent;
use matrix_sdk::ruma::api::client::sync::sync_events::v3::Filter;
use matrix_sdk::ruma::events::room::EncryptedFile;
use matrix_sdk::ruma::presence::PresenceState;
use matrix_sdk::ruma::serde::Raw;
use matrix_sdk::ruma::{RoomId as MatrixRoomId, TransactionId};
use matrix_sdk::store::StateStoreDataKey;
use matrix_sdk_crypto::AttachmentDecryptor;
use reqwest::{Client, Method, RequestBuilder, Response, StatusCode, Url};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::state::Profile;

const CLIENT: &[&str] = &["_matrix", "client", "v3"];
const ROOM_EVENT_TYPES: &[&str] = &[
    "m.room.message",
    "m.sticker",
    "m.reaction",
    "m.room.redaction",
    "m.room.encrypted",
];
pub const MEDIA_LIMIT: usize = 20 * 1024 * 1024;

pub fn init_tls() {
    static TLS: Once = Once::new();
    TLS.call_once(|| {
        // Ring supports the 32-bit MIPS targets in the release build.
        #[allow(deprecated)]
        rustls::crypto::ring::default_provider()
            .install_default()
            .expect("install the rustls crypto provider");
    });
}

#[derive(Clone)]
pub struct Matrix {
    client: Client,
    base: Url,
    token: String,
    pub user: String,
    device: Option<matrix_sdk::Client>,
}

struct MatrixError {
    status: StatusCode,
    code: Option<String>,
}

impl fmt::Display for MatrixError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(out, "Matrix HTTP {}", self.status)?;
        if let Some(code) = &self.code {
            write!(out, " ({code})")?;
        }
        Ok(())
    }
}

impl fmt::Debug for MatrixError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, out)
    }
}

impl std::error::Error for MatrixError {}

fn sdk_error(error: matrix_sdk::Error) -> anyhow::Error {
    if let Some(api) = error.as_client_api_error() {
        return MatrixError {
            status: api.status_code,
            code: None,
        }
        .into();
    }
    error.into()
}

fn response_status(error: &anyhow::Error) -> Option<StatusCode> {
    error
        .downcast_ref::<MatrixError>()
        .map(|error| error.status)
}

fn unavailable_media(error: &anyhow::Error) -> bool {
    response_status(error).is_some_and(|status| {
        status.is_redirection()
            || matches!(
                status,
                StatusCode::NOT_FOUND
                    | StatusCode::FORBIDDEN
                    | StatusCode::BAD_REQUEST
                    | StatusCode::PAYLOAD_TOO_LARGE
                    | StatusCode::UNSUPPORTED_MEDIA_TYPE
                    | StatusCode::GONE
            )
    })
}

pub fn missing(error: &anyhow::Error) -> bool {
    response_status(error) == Some(StatusCode::NOT_FOUND)
}

pub fn forbidden(error: &anyhow::Error) -> bool {
    response_status(error) == Some(StatusCode::FORBIDDEN)
}

pub fn gateway_failed(error: &anyhow::Error) -> bool {
    matches!(
        response_status(error),
        Some(
            StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE | StatusCode::GATEWAY_TIMEOUT
        )
    )
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Event {
    pub event_id: String,
    pub sender: String,
    #[serde(rename = "type", default = "message_event_type")]
    pub kind: String,
    #[serde(default)]
    pub redacts: Option<String>,
    #[serde(default)]
    pub content: Value,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub unsigned: Value,
    pub origin_server_ts: Option<u64>,
    #[serde(default)]
    pub decrypted: bool,
}

fn message_event_type() -> String {
    "m.room.message".to_owned()
}

impl Event {
    fn from_sdk(event: TimelineEvent) -> Result<Self> {
        let mut result: Self = serde_json::from_str(event.raw().json().get())?;
        result.decrypted = event.encryption_info().is_some();
        Ok(result)
    }

    pub fn reply_target(&self) -> Option<&str> {
        let relation = &self.content["m.relates_to"];
        if relation["rel_type"] == "m.thread" && relation["is_falling_back"] == true {
            return None;
        }
        text_field(&relation["m.in_reply_to"], "event_id")
    }

    pub fn annotation(&self) -> Option<(&str, &str)> {
        let relation = &self.content["m.relates_to"];
        if relation["rel_type"] != "m.annotation" {
            return None;
        }
        Some((
            text_field(relation, "event_id")?,
            text_field(relation, "key")?,
        ))
    }

    /// The target and new content of an `m.replace` edit of a text or media message.
    pub fn replacement(&self) -> Option<(&str, &Value)> {
        let relation = &self.content["m.relates_to"];
        let new = &self.content["m.new_content"];
        if relation["rel_type"] != "m.replace"
            || !matches!(
                text_field(new, "msgtype"),
                Some(
                    "m.text"
                        | "m.notice"
                        | "m.emote"
                        | "m.image"
                        | "m.video"
                        | "m.audio"
                        | "m.file"
                )
            )
        {
            return None;
        }
        text_field(new, "body")?;
        Some((text_field(relation, "event_id")?, new))
    }

    pub fn redacted_event(&self) -> Option<&str> {
        // Only a wire redaction has been authorized by the homeserver.
        if self.decrypted || self.kind != "m.room.redaction" {
            return None;
        }
        text_field(&self.content, "redacts").or(self.redacts.as_deref())
    }

    pub fn is_redacted(&self) -> bool {
        !self.decrypted && self.unsigned["redacted_because"].is_object()
    }
}

pub fn strip_reply_fallback(body: &str) -> &str {
    // Older clients prefix the quoted block with an MXID, including for emotes.
    if !body.starts_with("> <@") && !body.starts_with("> * <@") {
        return body;
    }
    let mut remaining = body;
    while let Some((line, rest)) = remaining.split_once('\n') {
        if !line.starts_with("> ") {
            break;
        }
        remaining = rest;
    }
    remaining
        .strip_prefix("\r\n")
        .or_else(|| remaining.strip_prefix('\n'))
        .unwrap_or(body)
}

#[derive(Deserialize)]
pub struct Sync {
    pub next_batch: String,
    #[serde(default)]
    pub rooms: Rooms,
}

#[derive(Default, Deserialize)]
pub struct Rooms {
    #[serde(default)]
    pub join: BTreeMap<String, JoinedRoom>,
    #[serde(default)]
    pub leave: BTreeMap<String, Value>,
}

#[derive(Deserialize)]
pub struct JoinedRoom {
    #[serde(default)]
    pub timeline: Timeline,
    #[serde(default)]
    pub ephemeral: Ephemeral,
}

#[derive(Default, Deserialize)]
pub struct Ephemeral {
    #[serde(default)]
    events: Vec<Value>,
}

impl Ephemeral {
    pub fn read_targets<'a>(
        &'a self,
        user: &'a str,
        direct: Option<&'a str>,
    ) -> impl Iterator<Item = &'a str> {
        self.events
            .iter()
            .filter(|event| event["type"] == "m.receipt")
            .filter_map(|event| event["content"].as_object())
            .flatten()
            .filter_map(move |(target, receipts)| {
                let readers = receipts["m.read"].as_object()?;
                readers
                    .iter()
                    .any(|(reader, receipt)| {
                        reader != user
                            && direct.is_none_or(|peer| peer == reader)
                            && receipt.is_object()
                            && receipt
                                .get("thread_id")
                                .is_none_or(|thread| thread == "main")
                    })
                    .then_some(target.as_str())
            })
    }
}

#[derive(Default, Deserialize)]
pub struct Timeline {
    #[serde(default)]
    pub events: Vec<Event>,
    #[serde(default)]
    pub limited: bool,
    pub prev_batch: Option<String>,
}

#[derive(Deserialize)]
struct StateEvent {
    #[serde(rename = "type")]
    kind: String,
    state_key: String,
    content: Value,
}

pub struct Room {
    pub encrypted: bool,
    pub profile: Profile,
    canonical_alias: Option<String>,
    members: BTreeSet<String>,
    names: BTreeMap<String, String>,
}

impl Room {
    pub fn sender_name<'a>(&'a self, user: &'a str) -> &'a str {
        self.names.get(user).map_or(user, String::as_str)
    }

    pub fn is_direct_between(&self, user: &str, peer: &str) -> bool {
        self.members.len() == 2 && self.members.contains(user) && self.members.contains(peer)
    }

    pub fn has_alias(&self, alias: &str) -> bool {
        self.canonical_alias.as_deref() == Some(alias)
    }
}

#[derive(Deserialize)]
struct UserId {
    user_id: String,
    device_id: Option<String>,
}

#[derive(Deserialize)]
struct RoomId {
    room_id: String,
}

#[derive(Deserialize)]
struct UserProfile {
    displayname: Option<String>,
    avatar_url: Option<String>,
}

pub struct Media {
    pub bytes: Vec<u8>,
    pub mime: String,
}

pub fn text_field<'a>(content: &'a Value, key: &str) -> Option<&'a str> {
    content.get(key)?.as_str().filter(|s| !s.trim().is_empty())
}

impl Matrix {
    pub async fn connect(
        base: Url,
        token: String,
        device: Option<matrix_sdk::Client>,
    ) -> Result<Self> {
        let client = Client::builder()
            .connect_timeout(Duration::from_secs(8))
            .timeout(Duration::from_secs(25))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let mut matrix = Self {
            client,
            base,
            token,
            user: String::new(),
            device,
        };
        let response: UserId = matrix.get(&["account", "whoami"]).await?;
        if let Some(session) = matrix
            .device
            .as_ref()
            .and_then(matrix_sdk::Client::session_meta)
        {
            ensure!(
                response.user_id == session.user_id.as_str()
                    && response.device_id.as_deref() == Some(session.device_id.as_str()),
                "the Matrix access token belongs to a different device session"
            );
        }
        matrix.user = response.user_id;
        Ok(matrix)
    }

    pub fn supports_encryption(&self) -> bool {
        self.device.is_some()
    }

    pub fn verification_console(&self) -> Option<crate::matrix_verification::VerificationConsole> {
        self.device
            .as_ref()
            .map(crate::matrix_verification::VerificationConsole::watch)
    }

    pub fn allows(&self, room: &Room, direct: Option<&str>) -> bool {
        (!room.encrypted || self.supports_encryption())
            && direct.is_none_or(|peer| room.is_direct_between(&self.user, peer))
    }

    fn request(&self, method: Method, prefix: &[&str], path: &[&str]) -> RequestBuilder {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .expect("validated homeserver URL")
            .pop_if_empty()
            .extend(prefix.iter().chain(path).copied());
        self.client.request(method, url).bearer_auth(&self.token)
    }

    async fn checked(request: RequestBuilder) -> Result<Response> {
        let response = request.send().await.map_err(reqwest::Error::without_url)?;
        if response.status().is_success() {
            return Ok(response);
        }
        let status = response.status();
        let body = response.json::<Value>().await.unwrap_or_default();
        Err(MatrixError {
            status,
            code: text_field(&body, "errcode").map(str::to_owned),
        }
        .into())
    }

    async fn decode<T: DeserializeOwned>(request: RequestBuilder) -> Result<T> {
        Ok(Self::checked(request)
            .await?
            .json()
            .await
            .map_err(reqwest::Error::without_url)?)
    }

    async fn get<T: DeserializeOwned>(&self, path: &[&str]) -> Result<T> {
        let result = Self::decode(self.request(Method::GET, CLIENT, path)).await;
        if result.as_ref().is_err_and(gateway_failed) {
            tokio::time::sleep(Duration::from_secs(1)).await;
            return Self::decode(self.request(Method::GET, CLIENT, path)).await;
        }
        result
    }

    async fn put<T: DeserializeOwned>(&self, path: &[&str], body: &Value) -> Result<T> {
        Self::decode(self.request(Method::PUT, CLIENT, path).json(body)).await
    }

    async fn post<T: DeserializeOwned>(&self, path: &[&str], body: &Value) -> Result<T> {
        Self::decode(self.request(Method::POST, CLIENT, path).json(body)).await
    }

    pub async fn joined_rooms(&self) -> Result<Vec<String>> {
        #[derive(Deserialize)]
        struct Joined {
            joined_rooms: Vec<String>,
        }
        Ok(self.get::<Joined>(&["joined_rooms"]).await?.joined_rooms)
    }

    pub async fn invitations(&self) -> Result<BTreeMap<String, Option<String>>> {
        #[derive(Default, Deserialize)]
        struct InvitationState {
            #[serde(default)]
            events: Vec<StateEvent>,
        }
        #[derive(Deserialize)]
        struct Invitation {
            #[serde(default)]
            invite_state: InvitationState,
        }
        #[derive(Default, Deserialize)]
        struct InviteRooms {
            #[serde(default)]
            invite: BTreeMap<String, Invitation>,
        }
        #[derive(Deserialize)]
        struct InviteSync {
            #[serde(default)]
            rooms: InviteRooms,
        }
        let filter = json!({
            "presence": {"types": []},
            "account_data": {"types": []},
            "room": {
                "timeline": {"limit": 0, "types": []},
                "state": {"types": []},
                "ephemeral": {"types": []},
                "account_data": {"types": []}
            }
        })
        .to_string();
        let sync: InviteSync = Self::decode(self.request(Method::GET, CLIENT, &["sync"]).query(&[
            ("timeout", "0"),
            ("set_presence", "offline"),
            ("filter", &filter),
        ]))
        .await?;
        Ok(sync
            .rooms
            .invite
            .into_iter()
            .map(|(id, invite)| {
                let events = &invite.invite_state.events;
                let label = events
                    .iter()
                    .find(|event| event.kind == "m.room.name" && event.state_key.is_empty())
                    .and_then(|event| text_field(&event.content, "name"))
                    .or_else(|| {
                        events
                            .iter()
                            .find(|event| {
                                event.kind == "m.room.canonical_alias" && event.state_key.is_empty()
                            })
                            .and_then(|event| text_field(&event.content, "alias"))
                    });
                (id, label.map(str::to_owned))
            })
            .collect())
    }

    pub async fn search(&self, term: &str) -> Result<Vec<(String, String)>> {
        #[derive(Deserialize)]
        struct User {
            user_id: String,
            display_name: Option<String>,
        }
        #[derive(Deserialize)]
        struct Search {
            results: Vec<User>,
        }
        let result: Search = self
            .post(
                &["user_directory", "search"],
                &json!({
                    "search_term": term, "limit": 20
                }),
            )
            .await?;
        Ok(result
            .results
            .into_iter()
            .map(|user| {
                let name = user.display_name.unwrap_or_else(|| user.user_id.clone());
                (user.user_id, name)
            })
            .collect())
    }

    pub async fn room(&self, id: &str) -> Result<Room> {
        let events: Vec<StateEvent> = self
            .get(&["rooms", id, "state"])
            .await
            .context("read Matrix room state")?;
        let mut room = Room {
            encrypted: false,
            canonical_alias: None,
            profile: Profile {
                name: id.to_owned(),
                avatar: None,
            },
            members: BTreeSet::new(),
            names: BTreeMap::new(),
        };
        let mut name = None;
        let mut joined = false;
        for event in events {
            match event.kind.as_str() {
                "m.room.encryption" if event.state_key.is_empty() => room.encrypted = true,
                "m.room.name" => name = text_field(&event.content, "name").map(str::to_owned),
                "m.room.canonical_alias" => {
                    room.canonical_alias = text_field(&event.content, "alias").map(str::to_owned)
                }
                "m.room.avatar" => {
                    room.profile.avatar = text_field(&event.content, "url").map(str::to_owned)
                }
                "m.room.member" => {
                    let membership = text_field(&event.content, "membership");
                    if event.state_key == self.user && membership == Some("join") {
                        joined = true;
                    }
                    if matches!(membership, Some("join" | "invite")) {
                        if let Some(name) = text_field(&event.content, "displayname") {
                            room.names.insert(event.state_key.clone(), name.to_owned());
                        }
                        room.members.insert(event.state_key);
                    }
                }
                _ => {}
            }
        }
        if !joined {
            return Err(MatrixError {
                status: StatusCode::FORBIDDEN,
                code: Some("M_NOT_JOINED".into()),
            }
            .into());
        }
        if let Some(name) = name.or_else(|| room.canonical_alias.clone()) {
            room.profile.name = name;
        }
        Ok(room)
    }

    pub async fn profile(&self, user: &str) -> Result<Profile> {
        let info = match self.get::<UserProfile>(&["profile", user]).await {
            Ok(info) => info,
            Err(err) if forbidden(&err) || missing(&err) => UserProfile {
                displayname: None,
                avatar_url: None,
            },
            Err(err) => return Err(err).context("read Matrix user profile"),
        };
        Ok(Profile {
            name: info
                .displayname
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| user.to_owned()),
            avatar: info.avatar_url,
        })
    }

    pub async fn direct_rooms(&self) -> Result<BTreeMap<String, Vec<String>>> {
        match self
            .get(&["user", &self.user, "account_data", "m.direct"])
            .await
        {
            Err(err) if missing(&err) => Ok(BTreeMap::new()),
            result => result.context("read Matrix direct-chat list"),
        }
    }

    pub async fn join(&self, room: &str) -> Result<String> {
        Ok(self
            .post::<RoomId>(&["join", room], &json!({}))
            .await?
            .room_id)
    }

    pub async fn leave(&self, room: &str) -> Result<()> {
        let _: Value = self.post(&["rooms", room, "leave"], &json!({})).await?;
        Ok(())
    }

    fn sync_filter(&self, since: Option<&str>, rooms: &[&str]) -> Value {
        // The first response establishes a cursor without replaying room history.
        let rooms = since.map_or(&[][..], |_| rooms);
        let mut filter = json!({
            "presence": {"types": []},
            "account_data": {"types": []},
            "room": {
                "rooms": rooms,
                "include_leave": !rooms.is_empty(),
                "timeline": {"limit": 100},
                "ephemeral": {"types": ["m.receipt"]},
                "account_data": {"types": []}
            }
        });
        if !self.supports_encryption() {
            filter["room"]["state"] = json!({"types": []});
            filter["room"]["timeline"]["types"] = json!(&ROOM_EVENT_TYPES[..4]);
        }
        // The SDK needs timeline state changes for key rotation and room encryption.
        filter
    }

    fn sync_request(&self, since: Option<&str>, rooms: &[&str], long_poll: bool) -> RequestBuilder {
        let (wait, deadline) = if since.is_some() && long_poll {
            ("30000", Duration::from_secs(60))
        } else {
            ("0", Duration::from_secs(120))
        };
        let filter = self.sync_filter(since, rooms).to_string();
        let mut request = self
            .request(Method::GET, CLIENT, &["sync"])
            .timeout(deadline)
            .query(&[
                ("timeout", wait),
                ("set_presence", "offline"),
                ("filter", &filter),
            ]);
        if let Some(since) = since {
            request = request.query(&[("since", since)]);
        }
        request
    }

    pub async fn sync(&self, since: Option<&str>, rooms: &[&str]) -> Result<Sync> {
        let result = if let Some(device) = &self.device {
            self.sync_device(device, since, rooms).await
        } else {
            Self::decode(self.sync_request(since, rooms, true)).await
        };
        let mut sync = result.context(if since.is_some() {
            "incremental /sync"
        } else {
            "initial /sync"
        })?;
        if let Some(since) = since {
            for room in rooms {
                let Some(join) = sync.rooms.join.get_mut(*room) else {
                    continue;
                };
                let timeline = &mut join.timeline;
                if timeline.limited {
                    let start = timeline
                        .prev_batch
                        .take()
                        .context("Matrix timeline omitted its pagination token")?;
                    let mut gap = self
                        .gap(room, start, since)
                        .await
                        .context("fill Matrix timeline gap")?;
                    gap.append(&mut timeline.events);
                    timeline.events = gap;
                }
            }
        }
        Ok(sync)
    }

    async fn sync_device(
        &self,
        device: &matrix_sdk::Client,
        since: Option<&str>,
        rooms: &[&str],
    ) -> Result<Sync> {
        let full_state = since.is_some()
            && rooms.iter().any(|id| {
                MatrixRoomId::parse(*id)
                    .ok()
                    .and_then(|id| device.get_room(&id))
                    .is_none_or(|room| room.encryption_state().is_unknown())
            });
        let sdk_cursor = device
            .state_store()
            .get_kv_data(StateStoreDataKey::SyncToken)
            .await?
            .and_then(|value| value.into_sync_token());
        let filter = serde_json::from_value(self.sync_filter(since, rooms))?;
        let reply = device
            .sync_once(
                SyncSettings::new()
                    .filter(Filter::FilterDefinition(filter))
                    .token(since.map_or(SyncToken::NoToken, SyncToken::from))
                    .timeout(Duration::from_secs(if since.is_some() && !full_state {
                        30
                    } else {
                        0
                    }))
                    .full_state(full_state)
                    .set_presence(PresenceState::Offline),
            )
            .await?;
        // The SDK can save its cursor before Malta saves its delivery queue. It
        // suppresses replayed batches, so recover the corresponding wire events.
        if since.is_some_and(|since| since != reply.next_batch)
            && sdk_cursor.as_deref() == Some(&reply.next_batch)
        {
            let mut replay: Sync = Self::decode(self.sync_request(since, rooms, false)).await?;
            ensure!(
                replay.next_batch == reply.next_batch,
                "Matrix sync advanced during replay"
            );
            for room in replay.rooms.join.values_mut() {
                for event in &mut room.timeline.events {
                    event.decrypted = false;
                }
            }
            return Ok(replay);
        }
        let join = reply
            .rooms
            .joined
            .into_iter()
            .map(|(id, info)| {
                let events = info
                    .timeline
                    .events
                    .into_iter()
                    .map(Event::from_sdk)
                    .collect::<Result<_>>()?;
                let ephemeral = info
                    .ephemeral
                    .iter()
                    .map(|raw| serde_json::from_str(raw.json().get()))
                    .collect::<serde_json::Result<_>>()?;
                Ok((
                    id.to_string(),
                    JoinedRoom {
                        timeline: Timeline {
                            events,
                            limited: info.timeline.limited,
                            prev_batch: info.timeline.prev_batch,
                        },
                        ephemeral: Ephemeral { events: ephemeral },
                    },
                ))
            })
            .collect::<Result<_>>()?;
        let leave = reply
            .rooms
            .left
            .into_keys()
            .map(|id| (id.to_string(), Value::Null))
            .collect();
        Ok(Sync {
            next_batch: reply.next_batch,
            rooms: Rooms { join, leave },
        })
    }

    async fn gap(&self, room: &str, mut from: String, to: &str) -> Result<Vec<Event>> {
        #[derive(Deserialize)]
        struct Page {
            chunk: Vec<Event>,
            end: Option<String>,
        }
        let mut events = Vec::new();
        let filter = json!({"types": ROOM_EVENT_TYPES}).to_string();
        while from != to {
            let page: Page = Self::decode(
                self.request(Method::GET, CLIENT, &["rooms", room, "messages"])
                    .query(&[
                        ("from", from.as_str()),
                        ("to", to),
                        ("dir", "b"),
                        ("limit", "100"),
                        ("filter", filter.as_str()),
                    ]),
            )
            .await?;
            events.extend(page.chunk.into_iter().map(|mut event| {
                // This pagination endpoint returns wire events, including ciphertext.
                event.decrypted = false;
                event
            }));
            match page.end {
                Some(end) if end != from => from = end,
                Some(_) => bail!("Matrix returned a non-advancing pagination token"),
                None => break,
            }
        }
        events.reverse();
        Ok(events)
    }

    pub async fn decrypt(&self, room: &str, event: &Event) -> Result<Option<Event>> {
        let room = self.device_room(room).await?;
        let raw = Raw::from_json(serde_json::value::to_raw_value(event)?);
        let event = room.decrypt_event(&raw, None).await?;
        if event.encryption_info().is_none() {
            return Ok(None);
        }
        Event::from_sdk(event).map(Some)
    }

    /// A room event, decrypted in encrypted rooms. None while its room key is missing.
    pub async fn event(&self, room: &str, id: &str) -> Result<Option<Event>> {
        let mut event: Event = self
            .get(&["rooms", room, "event", id])
            .await
            .context("read Matrix event")?;
        // The homeserver could send this flag. Only decrypt() may set it.
        event.decrypted = false;
        if event.kind == "m.room.encrypted" {
            return self.decrypt(room, &event).await;
        }
        Ok(Some(event))
    }

    async fn device_room(&self, room: &str) -> Result<matrix_sdk::Room> {
        let id = MatrixRoomId::parse(room)?;
        let device = self
            .device
            .as_ref()
            .context("run --matrix-login for encrypted Matrix rooms")?;
        if let Some(room) = device.get_room(&id)
            && room.state() == matrix_sdk::RoomState::Joined
        {
            return Ok(room);
        }
        // A newly linked, quiet room may be absent from the SDK's filtered
        // sync cache. Confirm existing membership before loading it via join.
        self.room(room).await?;
        device.join_room_by_id(&id).await.map_err(sdk_error)
    }

    pub async fn send(
        &self,
        room: &str,
        encrypted: bool,
        txn: &str,
        event_type: &str,
        content: &Value,
    ) -> Result<String> {
        if self.supports_encryption() {
            let room = self.device_room(room).await?;
            let sdk_encrypted = room.latest_encryption_state().await?.is_encrypted();
            ensure!(
                sdk_encrypted == encrypted,
                "the Matrix room encryption state changed during the send"
            );
            let result = room
                .send_raw(event_type, content.clone())
                .with_transaction_id(<&TransactionId>::from(txn))
                .await
                .map_err(sdk_error)?;
            return Ok(result.response.event_id.to_string());
        }
        ensure!(!encrypted, "run --matrix-login for encrypted Matrix rooms");
        self.send_event(room, event_type, txn, content).await
    }

    pub async fn send_read_receipt(&self, room: &str, event: &str) -> Result<()> {
        let _: Value = self
            .post(&["rooms", room, "receipt", "m.read", event], &json!({}))
            .await?;
        Ok(())
    }

    pub async fn react(
        &self,
        room: &str,
        txn: &str,
        target: &str,
        key: &str,
    ) -> Result<Option<String>> {
        let body =
            json!({"m.relates_to": {"event_id": target, "key": key, "rel_type": "m.annotation"}});
        match self.send_event(room, "m.reaction", txn, &body).await {
            Err(error)
                if error
                    .downcast_ref::<MatrixError>()
                    .is_some_and(|err| err.code.as_deref() == Some("M_DUPLICATE_ANNOTATION")) =>
            {
                Ok(None)
            }
            result => result.map(Some),
        }
    }

    pub async fn redact(&self, room: &str, txn: &str, target: &str) -> Result<()> {
        match self
            .put::<Value>(&["rooms", room, "redact", target, txn], &json!({}))
            .await
        {
            Err(error) if missing(&error) => Ok(()),
            result => result.map(|_| ()),
        }
    }

    async fn send_event(
        &self,
        room: &str,
        event_type: &str,
        txn: &str,
        body: &Value,
    ) -> Result<String> {
        #[derive(Deserialize)]
        struct Sent {
            event_id: String,
        }
        Ok(self
            .put::<Sent>(&["rooms", room, "send", event_type, txn], body)
            .await?
            .event_id)
    }

    pub async fn download(&self, uri: &str) -> Result<Option<Media>> {
        let Some((server, id)) = uri
            .strip_prefix("mxc://")
            .and_then(|uri| uri.split_once('/'))
        else {
            return Ok(None);
        };
        if server.is_empty() || id.is_empty() || id.contains('/') {
            return Ok(None);
        }
        let result = Self::checked(self.request(
            Method::GET,
            &["_matrix", "client", "v1"],
            &["media", "download", server, id],
        ))
        .await;
        let mut response = match result {
            Err(err) if missing(&err) => {
                match Self::checked(self.request(
                    Method::GET,
                    &["_matrix", "media", "v3"],
                    &["download", server, id],
                ))
                .await
                {
                    Err(err) if unavailable_media(&err) => return Ok(None),
                    result => result?,
                }
            }
            Err(err) if unavailable_media(&err) => return Ok(None),
            result => result?,
        };
        if response
            .content_length()
            .is_some_and(|size| size > MEDIA_LIMIT as u64)
        {
            return Ok(None);
        }
        let mime = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|header| header.to_str().ok())
            .unwrap_or("application/octet-stream")
            .to_owned();
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if bytes.len() + chunk.len() > MEDIA_LIMIT {
                return Ok(None);
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(Some(Media { bytes, mime }))
    }

    pub async fn download_attachment(&self, event: &Event) -> Result<Option<Media>> {
        if let Some(file) = event.content.get("file") {
            let Ok(file) = serde_json::from_value::<EncryptedFile>(file.clone()) else {
                return Ok(None);
            };
            let Some(media) = self.download(file.url.as_str()).await? else {
                return Ok(None);
            };
            let mut input = Cursor::new(media.bytes);
            let mut bytes = Vec::new();
            let Ok(mut decryptor) = AttachmentDecryptor::new(&mut input, file.into()) else {
                return Ok(None);
            };
            if decryptor.read_to_end(&mut bytes).is_err() {
                return Ok(None);
            }
            let mime = text_field(&event.content["info"], "mimetype")
                .unwrap_or("application/octet-stream")
                .to_owned();
            return Ok(Some(Media { bytes, mime }));
        }
        // A sticker selected from a pack can reference existing media in an encrypted event.
        if let Some(uri) = text_field(&event.content, "url")
            .filter(|_| !event.decrypted || event.kind == "m.sticker")
        {
            return self.download(uri).await;
        }
        Ok(None)
    }

    pub async fn upload(
        &self,
        file: Media,
        name: &str,
        encrypted: bool,
    ) -> Result<Option<(&'static str, Value)>> {
        if encrypted {
            let device = self
                .device
                .as_ref()
                .context("run --matrix-login for encrypted Matrix rooms")?;
            let mut source = Cursor::new(file.bytes);
            let result = device
                .upload_encrypted_file(&mut source)
                .await
                .map_err(sdk_error);
            return match result {
                Err(err) if unavailable_media(&err) => Ok(None),
                result => Ok(Some(("file", serde_json::to_value(result?)?))),
            };
        }
        #[derive(Deserialize)]
        struct Upload {
            content_uri: String,
        }
        let result = Self::decode::<Upload>(
            self.request(Method::POST, &["_matrix", "media", "v3"], &["upload"])
                .query(&[("filename", name)])
                .header(reqwest::header::CONTENT_TYPE, file.mime)
                .body(file.bytes),
        )
        .await;
        let response = match result {
            Err(err) if unavailable_media(&err) => return Ok(None),
            result => result?,
        };
        ensure!(
            response.content_uri.starts_with("mxc://"),
            "invalid Matrix media URI"
        );
        Ok(Some(("url", json!(response.content_uri))))
    }

    pub fn local_alias(&self, localpart: &str) -> Result<String> {
        let (_, server) = self
            .user
            .split_once(':')
            .context("invalid Matrix user ID")?;
        Ok(format!("#{localpart}:{server}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matrix_receipts_use_public_reads_from_the_intended_peer() -> Result<()> {
        let user = "@owner:example.org";
        let peer = "@peer:example.org";
        let ephemeral: Ephemeral = serde_json::from_value(json!({"events": [{
            "type": "m.receipt", "content": {
                "$main": {"m.read": {peer: {"thread_id": "main"}}},
                "$public": {"m.read": {peer: {"ts": 2}}},
                "$own": {"m.read": {user: {"ts": 3}}},
                "$private": {"m.read.private": {peer: {"ts": 4}}},
                "$thread": {"m.read": {peer: {"thread_id": "$root"}}},
                "$other": {"m.read": {"@other:example.org": {"ts": 5}}}
            }
        }]}))?;
        assert_eq!(
            ephemeral.read_targets(user, Some(peer)).collect::<Vec<_>>(),
            ["$main", "$public"]
        );
        assert_eq!(
            ephemeral.read_targets(user, None).collect::<Vec<_>>(),
            ["$main", "$other", "$public"]
        );
        Ok(())
    }

    #[test]
    fn a_matrix_reply_selects_the_parent_and_strips_only_legacy_fallback() -> Result<()> {
        let mut reply: Event = serde_json::from_value(json!({
            "type": "m.room.message", "event_id": "$reply", "sender": "@me:example.org",
            "content": {
                "m.relates_to": {"m.in_reply_to": {"event_id": "$parent"}},
                "msgtype": "m.text"
            }
        }))?;
        assert_eq!(reply.reply_target(), Some("$parent"));
        assert_eq!(
            strip_reply_fallback("> <@alice:example.org> hello\r\n> second line\r\n\r\nthanks"),
            "thanks"
        );
        assert_eq!(
            strip_reply_fallback("> * <@alice:example.org> waves\n\nhi"),
            "hi"
        );
        assert_eq!(
            strip_reply_fallback("> a deliberate quote\n\nmy message"),
            "> a deliberate quote\n\nmy message"
        );
        reply.content["m.relates_to"]["rel_type"] = json!("m.thread");
        reply.content["m.relates_to"]["is_falling_back"] = json!(true);
        assert_eq!(reply.reply_target(), None);
        Ok(())
    }

    #[test]
    fn a_matrix_edit_selects_the_original_and_its_new_text() -> Result<()> {
        let mut edit: Event = serde_json::from_value(json!({
            "type": "m.room.message", "event_id": "$edit", "sender": "@me:example.org",
            "content": {
                "msgtype": "m.text", "body": "* fixed",
                "m.new_content": {"msgtype": "m.text", "body": "fixed"},
                "m.relates_to": {"rel_type": "m.replace", "event_id": "$original"}
            }
        }))?;
        assert_eq!(
            edit.replacement(),
            Some(("$original", &json!({"msgtype": "m.text", "body": "fixed"})))
        );
        edit.content["m.new_content"]["msgtype"] = json!("m.image");
        assert!(edit.replacement().is_some());
        edit.content["m.new_content"]["msgtype"] = json!("m.location");
        assert_eq!(edit.replacement(), None);
        edit.content["m.new_content"]["msgtype"] = json!("m.text");
        edit.content["m.relates_to"]["rel_type"] = json!("m.annotation");
        assert_eq!(edit.replacement(), None);
        Ok(())
    }

    #[test]
    fn reactions_and_both_redaction_formats_preserve_the_event_target() -> Result<()> {
        let reaction: Event = serde_json::from_value(json!({
            "type": "m.reaction", "event_id": "$reaction", "sender": "@me:example.org",
            "content": {"m.relates_to": {"rel_type": "m.annotation", "event_id": "$message", "key": "❤️"}}
        }))?;
        assert_eq!(reaction.annotation(), Some(("$message", "❤️")));
        for redaction in [
            json!({"type": "m.room.redaction", "event_id": "$redaction", "sender": "@me:example.org", "redacts": "$reaction"}),
            json!({"type": "m.room.redaction", "event_id": "$redaction", "sender": "@me:example.org", "content": {"redacts": "$reaction"}}),
        ] {
            let mut event: Event = serde_json::from_value(redaction)?;
            assert_eq!(event.redacted_event(), Some("$reaction"));
            event.decrypted = true;
            assert_eq!(event.redacted_event(), None);
        }
        let legacy: Event =
            serde_json::from_value(json!({"event_id": "$old", "sender": "@me:example.org"}))?;
        assert_eq!(legacy.kind, "m.room.message");
        Ok(())
    }

    #[test]
    fn encrypted_dm_is_recognized_but_unavailable_for_plaintext_forwarding() {
        let user = "@malta:example.org";
        let peer = "@peer:elsewhere.example";
        let room = Room {
            encrypted: true,
            canonical_alias: None,
            profile: Profile {
                name: String::new(),
                avatar: None,
            },
            members: BTreeSet::from([user.to_owned(), peer.to_owned()]),
            names: BTreeMap::new(),
        };
        assert!(room.is_direct_between(user, peer));
        init_tls();
        let matrix = Matrix {
            client: Client::new(),
            base: Url::parse("https://matrix.example.org").unwrap(),
            token: "test-token".into(),
            user: user.into(),
            device: None,
        };
        assert!(!matrix.allows(&room, Some(peer)));
        assert!(!room.is_direct_between(user, "@other:example.org"));
    }

    #[test]
    fn a_previously_generated_room_is_excluded_from_direct_chat_selection() {
        let legacy_alias = "#malta-old:example.org";
        let room = Room {
            encrypted: false,
            canonical_alias: Some(legacy_alias.to_owned()),
            profile: Profile {
                name: "Chat with a custom room name".into(),
                avatar: None,
            },
            members: BTreeSet::new(),
            names: BTreeMap::new(),
        };
        assert!(room.has_alias(legacy_alias));
        assert!(!room.has_alias("#malta-other:example.org"));
    }

    #[test]
    fn gateway_status_survives_operation_context() {
        let error = anyhow::Error::new(MatrixError {
            status: StatusCode::BAD_GATEWAY,
            code: None,
        })
        .context("create private Matrix room");
        assert!(gateway_failed(&error));
        assert!(!missing(&error));
    }

    #[test]
    fn sync_bootstraps_without_room_history_then_polls_selected_rooms() -> Result<()> {
        init_tls();
        let matrix = Matrix {
            client: Client::new(),
            base: Url::parse("https://matrix.example.org")?,
            token: "test-token".into(),
            user: "@malta:example.org".into(),
            device: None,
        };
        let room = "!bridge:example.org";
        let initial = matrix.sync_request(None, &[room], true).build()?;
        let initial_query: BTreeMap<_, _> = initial.url().query_pairs().into_owned().collect();
        let initial_filter: Value = serde_json::from_str(&initial_query["filter"])?;
        assert_eq!(initial_filter["room"]["rooms"], json!([]));
        assert_eq!(initial_filter["room"]["include_leave"], false);
        assert_eq!(initial_query["timeout"], "0");
        assert!(!initial_query.contains_key("since"));
        assert_eq!(initial.timeout(), Some(&Duration::from_secs(120)));

        let next = matrix.sync_request(Some("cursor"), &[room], true).build()?;
        let next_query: BTreeMap<_, _> = next.url().query_pairs().into_owned().collect();
        let next_filter: Value = serde_json::from_str(&next_query["filter"])?;
        assert_eq!(next_filter["room"]["rooms"], json!([room]));
        assert_eq!(next_filter["room"]["include_leave"], true);
        assert_eq!(
            next_filter["room"]["ephemeral"]["types"],
            json!(["m.receipt"])
        );
        assert_eq!(
            next_filter["room"]["timeline"]["types"],
            json!([
                "m.room.message",
                "m.sticker",
                "m.reaction",
                "m.room.redaction"
            ])
        );
        assert_eq!(next_query["since"], "cursor");
        assert_eq!(next_query["timeout"], "30000");
        assert_eq!(next.timeout(), Some(&Duration::from_secs(60)));
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a test homeserver with the bridge and peer accounts"]
    async fn encrypted_dm_round_trip() -> Result<()> {
        use crate::matrix_session::{self, Login};

        init_tls();
        let server = Url::parse(&std::env::var("MALTA_TEST_HOMESERVER")?)?;
        let bridge_store = tempfile::tempdir()?;
        let peer_store = tempfile::tempdir()?;
        Login::start(&server, bridge_store.path(), Some(("bridge", "malta-test")))
            .await?
            .save(bridge_store.path())?;
        Login::start(&server, peer_store.path(), Some(("peer", "malta-test")))
            .await?
            .save(peer_store.path())?;

        async fn connect(server: &Url, store: &std::path::Path) -> Result<Matrix> {
            let client = matrix_session::restore(server, store)
                .await?
                .context("test session missing")?;
            Matrix::connect(
                server.clone(),
                client.access_token().context("test token missing")?,
                Some(client),
            )
            .await
        }

        let bridge = connect(&server, bridge_store.path()).await?;
        let peer = connect(&server, peer_store.path()).await?;
        let bridge_cursor = bridge.sync(None, &[]).await?.next_batch;
        let peer_cursor = peer.sync(None, &[]).await?.next_batch;
        let room = peer
            .device
            .as_ref()
            .unwrap()
            .create_dm(&matrix_sdk::ruma::UserId::parse(&bridge.user)?)
            .await?;
        let id = room.room_id().as_str();
        bridge.join(id).await?;
        let peer_cursor = peer.sync(Some(&peer_cursor), &[id]).await?.next_batch;
        let state = bridge.room(id).await?;
        assert!(state.encrypted && bridge.allows(&state, Some(&peer.user)));

        let text = json!({"msgtype": "m.text", "body": "This text stays encrypted on Matrix"});
        let sent = bridge
            .send(id, true, "test-send", "m.room.message", &text)
            .await?;
        let wire: Event = bridge.get(&["rooms", id, "event", &sent]).await?;
        assert_eq!(wire.kind, "m.room.encrypted");
        assert!(wire.content.get("body").is_none());
        let sync = peer.sync(Some(&peer_cursor), &[id]).await?;
        let message = sync.rooms.join[id]
            .timeline
            .events
            .iter()
            .find(|event| event.event_id == sent)
            .context("peer did not receive the message")?;
        assert!(message.decrypted);
        assert_eq!(message.content["body"], text["body"]);

        let (source, encrypted) = peer
            .upload(
                Media {
                    bytes: b"attachment".to_vec(),
                    mime: "text/plain".into(),
                },
                "note.txt",
                true,
            )
            .await?
            .context("encrypted upload missing")?;
        assert_eq!(source, "file");
        let ciphertext = peer
            .download(text_field(&encrypted, "url").context("encrypted media URL missing")?)
            .await?
            .context("encrypted media missing")?;
        assert_ne!(ciphertext.bytes, b"attachment");
        let reply = json!({"msgtype": "m.file", "body": "note.txt", "file": encrypted, "info": {"mimetype": "text/plain"}, "m.relates_to": {"m.in_reply_to": {"event_id": sent}}});
        let reply_id = peer
            .send(id, true, "test-reply", "m.room.message", &reply)
            .await?;
        let sticker =
            json!({"body": "A sticker", "file": encrypted, "info": {"mimetype": "image/png"}});
        let sticker_id = peer
            .send(id, true, "test-sticker", "m.sticker", &sticker)
            .await?;
        let wire: Event = peer.get(&["rooms", id, "event", &sticker_id]).await?;
        assert_eq!(wire.kind, "m.room.encrypted");
        assert!(wire.content.get("file").is_none());
        let (source, url) = peer
            .upload(
                Media {
                    bytes: b"pack image".to_vec(),
                    mime: "image/png".into(),
                },
                "pack.png",
                false,
            )
            .await?
            .context("pack image upload missing")?;
        assert_eq!(source, "url");
        let pack_sticker =
            json!({"body": "Pack sticker", "url": url, "info": {"mimetype": "image/png"}});
        let pack_id = peer
            .send(id, true, "test-pack", "m.sticker", &pack_sticker)
            .await?;
        // Simulate an interruption after the SDK processed the response and
        // before Malta could persist its delivery queue and cursor.
        bridge.sync(Some(&bridge_cursor), &[id]).await?;
        let id = id.to_owned();
        drop(room);
        drop(bridge);
        let bridge = connect(&server, bridge_store.path()).await?;
        let sync = bridge.sync(Some(&bridge_cursor), &[&id]).await?;
        for (event_id, kind, expected, reply_to) in [
            (
                &reply_id,
                "m.room.message",
                b"attachment".as_slice(),
                Some(sent.as_str()),
            ),
            (&sticker_id, "m.sticker", b"attachment".as_slice(), None),
            (&pack_id, "m.sticker", b"pack image".as_slice(), None),
        ] {
            let event = sync.rooms.join[&id]
                .timeline
                .events
                .iter()
                .find(|event| &event.event_id == event_id)
                .context("restored device did not receive the event")?;
            let recovered;
            let event = if event.decrypted {
                event
            } else {
                recovered = bridge
                    .decrypt(&id, event)
                    .await?
                    .context("missing room key")?;
                &recovered
            };
            assert!(event.decrypted);
            assert_eq!(event.kind, kind);
            assert_eq!(event.reply_target(), reply_to);
            assert_eq!(
                bridge
                    .download_attachment(event)
                    .await?
                    .context("attachment missing")?
                    .bytes,
                expected
            );
        }
        Ok(())
    }
}
