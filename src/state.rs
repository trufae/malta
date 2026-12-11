use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;
use uuid::Uuid;

use crate::matrix::{Event, text_field};

#[derive(Clone, Copy, Deserialize, Serialize)]
pub struct Peer {
    pub chat: u32,
    pub contact: u32,
}

#[derive(Deserialize, Serialize)]
pub struct Owner {
    pub peer: Peer,
    pub key: String,
}

#[derive(Deserialize, Serialize)]
pub struct Route {
    pub shortcut: u32,
    pub room: String,
    pub direct_user: Option<String>,
    pub account: Option<u32>,
    pub peer: Option<Peer>,
    pub profile: Option<Profile>,
    pub closing: Option<Close>,
    pub pending: VecDeque<Event>,
    pub matrix_echoes: VecDeque<String>,
    #[serde(default)]
    pub messages: BTreeMap<String, LinkedMessage>,
    #[serde(default, alias = "pending_delta_reactions")]
    pub pending_delta_updates: BTreeSet<u32>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub pending_delta_deletions: BTreeSet<String>,
    #[serde(default)]
    pub reads: ReadSync,
}

#[derive(Default, Deserialize, Serialize)]
pub struct ReadSync {
    recent_matrix_events: VecDeque<(u64, String)>,
    pub pending_matrix_reads: BTreeSet<String>,
    pub delta_read_through: u32,
}

impl ReadSync {
    pub fn observe(&mut self, events: &[Event], messages: &mut BTreeMap<String, LinkedMessage>) {
        let mut observed: BTreeSet<_> = self
            .recent_matrix_events
            .iter()
            .map(|(_, id)| id.clone())
            .collect();
        for event in events {
            let id = &event.event_id;
            if !observed.insert(id.clone())
                || messages
                    .get(id)
                    .is_some_and(|link| link.matrix_position.is_some())
            {
                continue;
            }
            let position = self
                .recent_matrix_events
                .back()
                .map_or(1, |(pos, _)| pos + 1);
            self.recent_matrix_events.push_back((position, id.clone()));
            if let Some(link) = messages.get_mut(id) {
                link.matrix_position.get_or_insert(position);
            }
        }
    }

    fn position(&self, id: &str) -> Option<u64> {
        self.recent_matrix_events
            .iter()
            .rev()
            .find_map(|(pos, event)| (event == id).then_some(*pos))
    }

    pub fn queue<'a>(
        &mut self,
        targets: impl Iterator<Item = &'a str>,
        messages: &BTreeMap<String, LinkedMessage>,
    ) {
        let targets: BTreeSet<_> = targets.collect();
        if !targets.is_empty() {
            let through = targets
                .iter()
                .filter_map(|id| {
                    self.position(id)
                        .or_else(|| messages.get(*id)?.matrix_position)
                })
                .max();
            self.pending_matrix_reads.extend(
                messages
                    .iter()
                    .filter(|(id, link)| {
                        let reached = targets.contains(id.as_str())
                            || link
                                .matrix_position
                                .zip(through)
                                .is_some_and(|(pos, end)| pos <= end);
                        reached
                            && !link.redacted
                            && !link.read_on_matrix
                            && matches!(link.origin, None | Some(MessageOrigin::Delta))
                    })
                    .map(|(id, _)| id.clone()),
            );
        }
        // Keep recent anchors even if nothing was bridged at those positions.
        let excess = self.recent_matrix_events.len().saturating_sub(512);
        self.recent_matrix_events.drain(..excess);
    }
}

#[derive(Clone, Copy, Deserialize, Serialize)]
pub enum MessageOrigin {
    Delta,
    Matrix,
    OwnMatrix,
}

#[derive(Deserialize, Serialize)]
pub struct LinkedMessage {
    pub delta_id: u32,
    pub origin: Option<MessageOrigin>,
    pub matrix_position: Option<u64>,
    #[serde(default)]
    pub read_on_matrix: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub redacted: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub matrix_reactions: Vec<MatrixReaction>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mirrored_delta_reaction: Option<MirroredReaction>,
    // The Matrix sender, so only they can edit the Delta copy. Absent for Delta originals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender: Option<String>,
    // SHA-256 of the last Delta text Malta sent to Matrix as an edit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta_edit: Option<String>,
}

impl LinkedMessage {
    pub fn new(delta_id: u32, origin: MessageOrigin) -> Self {
        Self {
            delta_id,
            origin: Some(origin),
            matrix_position: None,
            read_on_matrix: false,
            redacted: false,
            matrix_reactions: Vec::new(),
            mirrored_delta_reaction: None,
            sender: None,
            delta_edit: None,
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub struct MatrixReaction {
    pub event_id: String,
    pub sender: String,
    pub key: String,
    pub redacted: bool,
}

pub fn latest_matrix_reaction(reactions: &[MatrixReaction]) -> Option<&str> {
    reactions
        .iter()
        .rev()
        .find(|reaction| !reaction.redacted)
        .map(|reaction| reaction.key.as_str())
}

#[derive(Clone, Deserialize, Serialize)]
pub struct MirroredReaction {
    pub key: String,
    pub transaction: Uuid,
    // Absent while the Matrix send is pending. Retries reuse the transaction.
    pub event_id: Option<String>,
    #[serde(default)]
    pub removing: bool,
}

impl Route {
    pub fn matrix_message_id(&self, delta_id: u32) -> Option<&str> {
        self.messages.iter().find_map(|(id, link)| {
            (link.delta_id == delta_id && !link.redacted).then_some(id.as_str())
        })
    }

    pub fn mark_message_redacted(&mut self, event_id: &str) {
        // Keep the ID mapping to deduplicate timeline replays.
        if let Some(link) = self.messages.get_mut(event_id) {
            link.redacted = true;
            link.matrix_reactions.clear();
            link.mirrored_delta_reaction = None;
            self.pending_delta_updates.remove(&link.delta_id);
            self.reads.pending_matrix_reads.remove(event_id);
        }
        self.pending_delta_deletions.remove(event_id);
    }

    pub fn queue_matrix_events(&mut self, events: Vec<Event>, user: &str, txn_prefix: &str) {
        // A redaction can arrive while the target is still queued waiting for room keys.
        let redacted: BTreeSet<_> = self
            .pending
            .iter()
            .chain(&events)
            .filter_map(|event| {
                event
                    .redacted_event()
                    .map(str::to_owned)
                    .or_else(|| event.is_redacted().then(|| event.event_id.clone()))
            })
            .collect();
        let visible = |event: &Event| {
            event.kind == "m.room.redaction"
                || event.is_redacted()
                || !redacted.contains(&event.event_id)
        };
        self.pending.retain(visible);
        if events.is_empty() {
            return;
        }
        let mut seen: BTreeSet<_> = self
            .pending
            .iter()
            .map(|event| event.event_id.clone())
            .collect();
        self.pending.extend(events.into_iter().filter(|event| {
            if event.is_redacted() && event.kind != "m.room.redaction" {
                return self
                    .messages
                    .get(&event.event_id)
                    .is_some_and(|link| !link.redacted)
                    && seen.insert(event.event_id.clone());
            }
            let sent_here = event.sender == user
                && text_field(&event.unsigned, "transaction_id")
                    .is_some_and(|txn| txn.starts_with(txn_prefix));
            !sent_here
                && visible(event)
                && !self.matrix_echoes.contains(&event.event_id)
                && !self.messages.contains_key(&event.event_id)
                && seen.insert(event.event_id.clone())
        }));
    }

    pub fn remember_matrix_echo(&mut self, id: String) {
        if !self.matrix_echoes.contains(&id) {
            self.matrix_echoes.push_back(id);
            if self.matrix_echoes.len() > 256 {
                self.matrix_echoes.pop_front();
            }
        }
    }
}

#[derive(Clone, Copy, Deserialize, Serialize)]
pub enum Close {
    Local,
    Leave,
}

#[derive(Clone, Deserialize, PartialEq, Serialize)]
pub struct Profile {
    pub name: String,
    pub avatar: Option<String>,
}

#[derive(Deserialize, Serialize)]
pub struct State {
    pub instance: Uuid,
    pub matrix_homeserver: String,
    pub matrix_user: String,
    pub chatmail_domain: String,
    pub since: Option<String>,
    pub control: Option<u32>,
    pub owner: Option<Owner>,
    pub next_shortcut: u32,
    pub routes: BTreeMap<u32, Route>,
    pub dm_aliases: BTreeMap<String, String>,
}

pub struct Store {
    path: PathBuf,
    _lock: File,
    write_failed: Cell<bool>,
    pub state: State,
}

impl Store {
    pub fn lock(dir: &Path) -> Result<File> {
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("malta.lock"))?;
        lock.try_lock()
            .context("the Malta data directory is already locked")?;
        Ok(lock)
    }

    pub fn open(dir: &Path, homeserver: &str, user: &str, relay: &str, lock: File) -> Result<Self> {
        let path = dir.join("state.json");
        let state = match File::open(&path) {
            Ok(file) => {
                serde_json::from_reader(BufReader::new(file)).context("read Malta state")?
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => State {
                instance: Uuid::new_v4(),
                matrix_homeserver: homeserver.to_owned(),
                matrix_user: user.to_owned(),
                chatmail_domain: relay.to_owned(),
                since: None,
                control: None,
                owner: None,
                next_shortcut: 1,
                routes: BTreeMap::new(),
                dm_aliases: BTreeMap::new(),
            },
            Err(err) => return Err(err.into()),
        };
        ensure!(
            state.matrix_homeserver == homeserver
                && state.matrix_user == user
                && state.chatmail_domain == relay,
            "the data directory belongs to a different Matrix account, homeserver, or relay"
        );
        let store = Self {
            path,
            _lock: lock,
            write_failed: Cell::new(false),
            state,
        };
        store.save()?;
        Ok(store)
    }

    pub fn check(&self) -> Result<()> {
        ensure!(!self.write_failed.get(), "writing bridge state failed");
        Ok(())
    }

    pub fn save(&self) -> Result<()> {
        self.check()?;
        let result = self.write();
        if result.is_err() {
            self.write_failed.set(true);
        }
        result
    }

    fn write(&self) -> Result<()> {
        let dir = self.path.parent().context("state path has no parent")?;
        let mut file = NamedTempFile::new_in(dir)?;
        serde_json::to_writer(&mut file, &self.state)?;
        file.flush()?;
        file.as_file().sync_all()?;
        file.persist(&self.path).context("save Malta state")?;
        #[cfg(unix)]
        File::open(dir)?.sync_all()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    #[test]
    fn matrix_redactions_cancel_queued_messages_and_keep_delivered_links() -> Result<()> {
        let mut route: Route = serde_json::from_value(json!({
            "shortcut": 1, "room": "!room:example.org", "pending": [],
            "matrix_echoes": [], "messages": {"$delivered": {"delta_id": 10}}
        }))?;
        let user = "@malta:example.org";
        let events = |events: Value| serde_json::from_value::<Vec<Event>>(events);
        route.queue_matrix_events(
            events(json!([
                {"event_id": "$waiting", "sender": user, "type": "m.room.encrypted"}
            ]))?,
            user,
            "malta-",
        );
        assert_eq!(route.pending.len(), 1);
        route.queue_matrix_events(
            events(json!([
                {"event_id": "$redaction", "sender": user, "type": "m.room.redaction",
                 "content": {"redacts": "$waiting"}},
                {"event_id": "$delivered", "sender": user, "type": "m.room.encrypted",
                 "unsigned": {"redacted_because": {"type": "m.room.redaction"}}}
            ]))?,
            user,
            "malta-",
        );
        assert_eq!(
            route
                .pending
                .iter()
                .map(|event| event.event_id.as_str())
                .collect::<Vec<_>>(),
            ["$redaction", "$delivered"]
        );
        route.mark_message_redacted("$delivered");
        assert!(route.messages.contains_key("$delivered"));
        assert_eq!(route.matrix_message_id(10), None);
        Ok(())
    }

    #[test]
    fn a_matrix_read_position_acknowledges_earlier_delta_messages() -> Result<()> {
        let mut reads = ReadSync::default();
        let mut messages = BTreeMap::from([
            (
                "$legacy".into(),
                serde_json::from_value(json!({"delta_id": 9}))?,
            ),
            (
                "$before".into(),
                LinkedMessage::new(10, MessageOrigin::Delta),
            ),
            (
                "$matrix".into(),
                LinkedMessage::new(11, MessageOrigin::Matrix),
            ),
            (
                "$after".into(),
                LinkedMessage::new(12, MessageOrigin::Delta),
            ),
        ]);
        let timeline: Vec<Event> = ["$before", "$matrix", "$anchor", "$after"]
            .into_iter()
            .map(|id| {
                serde_json::from_value(json!({"event_id": id, "sender": "@user:example.org"}))
            })
            .collect::<serde_json::Result<_>>()?;
        reads.observe(&timeline, &mut messages);
        reads.queue(["$anchor", "$legacy", "$unknown"].into_iter(), &messages);
        assert_eq!(
            reads.pending_matrix_reads,
            BTreeSet::from(["$before".into(), "$legacy".into()])
        );

        reads.pending_matrix_reads.clear();
        messages.get_mut("$before").unwrap().read_on_matrix = true;
        reads.queue(["$anchor"].into_iter(), &messages);
        assert!(reads.pending_matrix_reads.is_empty());
        Ok(())
    }

    #[test]
    fn removing_the_latest_matrix_reaction_restores_the_previous_one() {
        let mut reactions: Vec<_> = ["👍", "❤️"]
            .into_iter()
            .enumerate()
            .map(|(index, key)| MatrixReaction {
                event_id: format!("${index}"),
                sender: "@matrix:example.org".into(),
                key: key.into(),
                redacted: false,
            })
            .collect();
        assert_eq!(latest_matrix_reaction(&reactions), Some("❤️"));
        reactions[1].redacted = true;
        assert_eq!(latest_matrix_reaction(&reactions), Some("👍"));
        reactions[0].redacted = true;
        assert_eq!(latest_matrix_reaction(&reactions), None);
    }
}
