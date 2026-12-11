use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::time::timeout;

const SELF_CONTACT: u32 = 1;
const OUT_MDN_RCVD: u32 = 28;

pub struct Delta {
    child: Child,
    input: ChildStdin,
    output: Lines<BufReader<ChildStdout>>,
    sequence: u64,
    event_request: Option<u64>,
    events: DeltaEvents,
    failed: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    pub id: u32,
    pub chat_id: u32,
    pub from_id: u32,
    state: u32,
    pub text: String,
    pub is_info: bool,
    pub show_padlock: bool,
    pub view_type: String,
    pub download_state: String,
    pub is_edited: bool,
    pub file: Option<String>,
    pub file_name: Option<String>,
    pub file_mime: Option<String>,
    pub dimensions_width: Option<i32>,
    pub dimensions_height: Option<i32>,
    pub reactions: Option<Reactions>,
    quote: Option<MessageQuote>,
}

#[derive(Deserialize)]
#[serde(tag = "kind")]
enum MessageQuote {
    #[serde(rename_all = "camelCase")]
    WithMessage { message_id: u32, chat_id: u32 },
    #[serde(other)]
    Other,
}

impl Message {
    pub fn is_outgoing(&self) -> bool {
        self.from_id == SELF_CONTACT
    }

    pub fn has_read_receipt(&self) -> bool {
        self.is_outgoing() && self.state == OUT_MDN_RCVD
    }

    pub fn reply_target(&self) -> Option<u32> {
        match self.quote {
            Some(MessageQuote::WithMessage {
                message_id,
                chat_id,
            }) if chat_id == self.chat_id => Some(message_id),
            _ => None,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Reactions {
    reactions_by_contact: BTreeMap<String, Vec<String>>,
}

impl Reactions {
    pub fn by_contact(&self, contact: u32) -> Option<&str> {
        self.reactions_by_contact
            .get(&contact.to_string())?
            .first()
            .map(String::as_str)
    }
}

#[derive(Default)]
pub struct DeltaEvents {
    pub invites: VecDeque<(u32, u32, u32)>,
    pub reactions: Vec<ReactionChange>,
    // Read receipts and other changes to existing messages.
    pub updates: Vec<(u32, u32, u32)>,
    pub deletions: Vec<(u32, u32, u32)>,
}

pub struct ReactionChange {
    pub account: u32,
    pub chat: u32,
    pub message: u32,
    pub contact: u32,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum MessageResult {
    Message(Message),
    LoadingError { error: String },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Event {
    context_id: u32,
    event: EventKind,
}

#[derive(Deserialize)]
#[serde(tag = "kind")]
enum EventKind {
    #[serde(rename_all = "camelCase")]
    SecurejoinInviterProgress {
        chat_id: u32,
        chat_type: String,
        contact_id: u32,
        progress: u16,
    },
    #[serde(rename_all = "camelCase")]
    ReactionsChanged {
        chat_id: u32,
        msg_id: u32,
        contact_id: u32,
    },
    #[serde(rename_all = "camelCase")]
    MsgRead { chat_id: u32, msg_id: u32 },
    #[serde(rename_all = "camelCase")]
    MsgReadCountChanged { chat_id: u32, msg_id: u32 },
    #[serde(rename_all = "camelCase")]
    MsgsChanged { chat_id: u32, msg_id: u32 },
    #[serde(rename_all = "camelCase")]
    MsgDeleted { chat_id: u32, msg_id: u32 },
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Chat {
    chat_type: String,
    is_encrypted: bool,
    contact_ids: Vec<u32>,
}

impl Delta {
    pub fn spawn(program: &Path, accounts: &Path) -> Result<Self> {
        let mut child = Command::new(program)
            .env("DC_ACCOUNTS_PATH", accounts)
            .env_remove("MALTA_MATRIX_TOKEN")
            .env_remove("MALTA_MATRIX_PASSWORD")
            .env_remove("MALTA_MATRIX_RECOVERY_KEY")
            .env_remove("RUST_LOG")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("start {}", program.display()))?;
        let input = child.stdin.take().context("open Delta RPC stdin")?;
        let output = BufReader::new(child.stdout.take().context("open Delta RPC stdout")?).lines();
        Ok(Self {
            child,
            input,
            output,
            sequence: 0,
            event_request: None,
            events: DeltaEvents::default(),
            failed: false,
        })
    }

    pub fn check_alive(&mut self) -> Result<()> {
        ensure!(!self.failed, "Delta RPC connection failed");
        ensure!(self.child.try_wait()?.is_none(), "Delta RPC server exited");
        Ok(())
    }

    pub async fn call<T: DeserializeOwned>(&mut self, method: &str, params: Value) -> Result<T> {
        self.check_alive()?;
        let response = timeout(Duration::from_secs(90), async {
            let id = self.request(method, params).await?;
            loop {
                let line = self
                    .output
                    .next_line()
                    .await?
                    .context("Delta RPC closed stdout")?;
                let mut response: Value = serde_json::from_str(&line)?;
                let response_id = response["id"].as_u64();
                if response_id == Some(id) {
                    return Ok::<_, anyhow::Error>(response);
                }
                if self.event_request.is_some() && response_id == self.event_request {
                    self.event_request = None;
                    self.record_events(take_result(&mut response, "get_next_event_batch")?)?;
                }
            }
        })
        .await;
        let mut response = match response {
            Ok(Ok(response)) => response,
            other => {
                self.failed = true;
                bail!(
                    "Delta RPC {method} lost its connection: {}",
                    match other {
                        Ok(Err(err)) => err.to_string(),
                        Err(_) => "timed out".to_owned(),
                        Ok(Ok(_)) => unreachable!(),
                    }
                );
            }
        };
        serde_json::from_value(take_result(&mut response, method)?)
            .with_context(|| format!("decode Delta RPC {method}"))
    }

    async fn request(&mut self, method: &str, params: Value) -> Result<u64> {
        self.sequence += 1;
        let id = self.sequence;
        let mut request = serde_json::to_vec(&json!({
            "jsonrpc": "2.0", "id": id, "method": method, "params": params
        }))?;
        request.push(b'\n');
        self.input.write_all(&request).await?;
        Ok(id)
    }

    fn record_events(&mut self, result: Value) -> Result<()> {
        for event in serde_json::from_value::<Vec<Event>>(result)? {
            match event.event {
                EventKind::SecurejoinInviterProgress {
                    chat_id,
                    chat_type,
                    contact_id,
                    progress: 1000,
                } if chat_type == "Single" && chat_id > 9 && contact_id > 9 => {
                    self.events
                        .invites
                        .push_back((event.context_id, chat_id, contact_id));
                }
                EventKind::ReactionsChanged {
                    chat_id,
                    msg_id,
                    contact_id,
                } if contact_id > 9 => {
                    self.events.reactions.push(ReactionChange {
                        account: event.context_id,
                        chat: chat_id,
                        message: msg_id,
                        contact: contact_id,
                    });
                }
                EventKind::MsgRead { chat_id, msg_id }
                | EventKind::MsgReadCountChanged { chat_id, msg_id } => {
                    self.events
                        .updates
                        .push((event.context_id, chat_id, msg_id));
                }
                // Core reports received edits this way. Zero IDs mean "several changed".
                EventKind::MsgsChanged { chat_id, msg_id } if chat_id > 0 && msg_id > 0 => {
                    self.events
                        .updates
                        .push((event.context_id, chat_id, msg_id));
                }
                EventKind::MsgDeleted { chat_id, msg_id } => {
                    self.events
                        .deletions
                        .push((event.context_id, chat_id, msg_id));
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub async fn events(&mut self) -> Result<DeltaEvents> {
        // Keep one long-poll request in flight. Normal RPC calls also collect its reply.
        if self.event_request.is_none() {
            self.event_request = Some(self.request("get_next_event_batch", json!([])).await?);
        }
        self.call::<Vec<u32>>("get_all_account_ids", json!([]))
            .await?;
        Ok(std::mem::take(&mut self.events))
    }

    pub async fn profile_key(&mut self, account: u32, contact: u32) -> Result<Option<String>> {
        let vcard: String = self.call("make_vcard", json!([account, [contact]])).await?;
        let Some(encoded) = vcard
            .lines()
            .find_map(|line| line.strip_prefix(r"KEY:data:application/pgp-keys;base64\,"))
        else {
            return Ok(None);
        };
        let key = STANDARD
            .decode(encoded)
            .context("decode Delta contact key")?;
        let primary = primary_key_packet(&key).context("read Delta primary public key")?;
        Ok(Some(format!("{:x}", Sha256::digest(primary))))
    }

    pub async fn configure(&mut self, account: u32, relay: &str) -> Result<()> {
        self.config(account, "bot", Some("1")).await?;
        self.enable_read_receipts(account).await?;
        // The default bot cursor only returns the newest message on its first call.
        self.config(account, "last_msg_id", Some("0")).await?;
        self.call(
            "add_transport_from_qr",
            json!([account, format!("DCACCOUNT:{relay}")]),
        )
        .await
    }

    pub async fn enable_read_receipts(&mut self, account: u32) -> Result<()> {
        // Core only requests receipts for bot messages when this is explicit.
        self.config(account, "mdns_enabled", Some("1")).await
    }

    pub async fn mark_seen(&mut self, account: u32, ids: &[u32]) -> Result<()> {
        self.call("markseen_msgs", json!([account, ids])).await
    }

    pub async fn read_by(&mut self, account: u32, id: u32, contact: u32) -> Result<bool> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct ReadReceipt {
            contact_id: u32,
        }

        let receipts: Vec<ReadReceipt> = self
            .call("get_message_read_receipts", json!([account, id]))
            .await?;
        Ok(receipts.iter().any(|receipt| receipt.contact_id == contact))
    }

    pub async fn config(&mut self, account: u32, name: &str, value: Option<&str>) -> Result<()> {
        self.call("set_config", json!([account, name, value])).await
    }

    pub async fn send(&mut self, account: u32, chat: u32, data: Value) -> Result<()> {
        self.send_message(account, chat, data).await.map(|_| ())
    }

    pub async fn send_message(&mut self, account: u32, chat: u32, data: Value) -> Result<u32> {
        self.call("send_msg", json!([account, chat, data])).await
    }

    pub async fn edit(&mut self, account: u32, id: u32, text: &str) -> Result<()> {
        self.call("send_edit_request", json!([account, id, text]))
            .await
    }

    pub async fn delete_for_everyone(&mut self, account: u32, id: u32) -> Result<()> {
        self.call("delete_messages_for_all", json!([account, [id]]))
            .await
    }

    pub async fn react(&mut self, account: u32, msg_id: u32, key: Option<&str>) -> Result<()> {
        let keys: Vec<_> = key.into_iter().collect();
        self.call::<u32>("send_reaction", json!([account, msg_id, keys]))
            .await?;
        Ok(())
    }

    pub async fn qr(&mut self, account: u32) -> Result<String> {
        self.call("get_chat_securejoin_qr_code", json!([account, null]))
            .await
    }

    pub async fn messages(&mut self, account: u32) -> Result<Vec<(u32, MessageResult)>> {
        let mut ids: Vec<u32> = self.call("get_next_msgs", json!([account])).await?;
        ids.sort_unstable();
        ids.truncate(50);
        self.messages_by_ids(account, ids).await
    }

    pub async fn messages_by_ids(
        &mut self,
        account: u32,
        ids: Vec<u32>,
    ) -> Result<Vec<(u32, MessageResult)>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut messages: BTreeMap<u32, MessageResult> =
            self.call("get_messages", json!([account, ids])).await?;
        ids.into_iter()
            .map(|id| {
                Ok((
                    id,
                    messages
                        .remove(&id)
                        .context("Delta RPC omitted a requested message")?,
                ))
            })
            .collect()
    }

    pub async fn accept_peer(&mut self, account: u32, chat: u32, contact: u32) -> Result<bool> {
        let info: Chat = self
            .call("get_full_chat_by_id", json!([account, chat]))
            .await?;
        if info.chat_type != "Single" || !info.is_encrypted || info.contact_ids != [contact] {
            return Ok(false);
        }
        self.call::<()>("accept_chat", json!([account, chat]))
            .await?;
        Ok(true)
    }

    pub async fn shutdown(mut self) {
        let _ = timeout(
            Duration::from_secs(3),
            self.call::<()>("stop_io_for_all_accounts", json!([])),
        )
        .await;
        drop(self.input);
        if timeout(Duration::from_secs(5), self.child.wait())
            .await
            .is_err()
        {
            let _ = self.child.kill().await;
        }
    }
}

fn take_result(response: &mut Value, method: &str) -> Result<Value> {
    if !response["error"].is_null() {
        bail!("Delta RPC {method}: {}", response["error"]["message"]);
    }
    response
        .as_object_mut()
        .and_then(|object| object.remove("result"))
        .context("Delta RPC response omitted result")
}

// Core exports a binary OpenPGP certificate with the primary public-key packet first.
// Hash its body so changes to addresses, subkeys, and certificate metadata don't alter identity.
fn primary_key_packet(packet: &[u8]) -> Option<&[u8]> {
    let (&tag, remaining) = packet.split_first()?;
    let (length, start) = match tag {
        0xc6 => match *remaining.first()? {
            length @ 0..=191 => (usize::from(length), 1),
            high @ 192..=223 => (
                (usize::from(high) - 192) * 256 + usize::from(*remaining.get(1)?) + 192,
                2,
            ),
            255 => (
                u32::from_be_bytes(remaining.get(1..5)?.try_into().ok()?) as usize,
                5,
            ),
            _ => return None,
        },
        0x98 => (usize::from(*remaining.first()?), 1),
        0x99 => (
            usize::from(u16::from_be_bytes(remaining.get(..2)?.try_into().ok()?)),
            2,
        ),
        0x9a => (
            u32::from_be_bytes(remaining.get(..4)?.try_into().ok()?) as usize,
            4,
        ),
        _ => return None,
    };
    (length > 0).then_some(())?;
    remaining.get(start..)?.get(..length)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires deltachat-rpc-server on PATH"]
    async fn offline_profile_round_trip() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("accounts");
        let binary = Path::new("deltachat-rpc-server");
        let mut delta = Delta::spawn(binary, &path)?;
        let account: u32 = delta.call("add_account", json!([])).await?;
        delta.config(account, "last_msg_id", Some("0")).await?;
        delta.enable_read_receipts(account).await?;
        delta
            .config(account, "displayname", Some("Malta test"))
            .await?;
        delta
            .call::<()>(
                "add_pseudo_transport",
                json!([account, "malta@example.org"]),
            )
            .await?;
        let key = delta
            .profile_key(account, 1)
            .await?
            .context("missing profile key")?;
        delta
            .call::<()>(
                "add_pseudo_transport",
                json!([account, "malta@second.example"]),
            )
            .await?;
        assert_eq!(
            delta.profile_key(account, 1).await?.as_deref(),
            Some(key.as_str())
        );

        let outsider: u32 = delta.call("add_account", json!([])).await?;
        delta
            .call::<()>(
                "add_pseudo_transport",
                json!([outsider, "malta@example.org"]),
            )
            .await?;
        let outsider_key = delta
            .profile_key(outsider, 1)
            .await?
            .context("missing second profile key")?;
        assert_ne!(key, outsider_key);
        delta
            .call::<()>("remove_account", json!([outsider]))
            .await?;

        assert!(delta.events().await?.invites.is_empty());

        let chat: u32 = delta
            .call("create_chat_by_contact_id", json!([account, 1]))
            .await?;
        let msg_id = delta
            .send_message(account, chat, json!({"text": "offline message"}))
            .await?;
        assert!(!delta.read_by(account, msg_id, 1).await?);
        delta.react(account, msg_id, Some("👍")).await?;
        assert!(
            delta
                .qr(account)
                .await?
                .starts_with("https://i.delta.chat/")
        );
        delta.shutdown().await;

        let mut delta = Delta::spawn(binary, &path)?;
        assert_eq!(
            delta.profile_key(account, 1).await?.as_deref(),
            Some(key.as_str())
        );
        let messages = delta.messages(account).await?;
        let [(id, MessageResult::Message(message))] = messages.as_slice() else {
            bail!("expected a single saved message");
        };
        assert_eq!(
            (*id, chat, "offline message"),
            (message.id, message.chat_id, message.text.as_str())
        );
        assert_eq!(
            message
                .reactions
                .as_ref()
                .and_then(|reactions| reactions.by_contact(1)),
            Some("👍")
        );
        delta.react(account, msg_id, None).await?;
        let reactions: Option<Reactions> = delta
            .call("get_message_reactions", json!([account, msg_id]))
            .await?;
        assert!(reactions.is_none());
        delta.mark_seen(account, &[*id]).await?;
        assert!(delta.messages(account).await?.is_empty());
        let reply_id = delta
            .send_message(
                account,
                chat,
                json!({
                    "text": "offline reply", "quotedMessageId": msg_id
                }),
            )
            .await?;
        let replies = delta.messages_by_ids(account, vec![reply_id]).await?;
        let [(_, MessageResult::Message(reply))] = replies.as_slice() else {
            bail!("expected the saved reply");
        };
        assert_eq!(reply.reply_target(), Some(msg_id));
        delta.edit(account, reply_id, "edited reply").await?;
        let edited = delta.messages_by_ids(account, vec![reply_id]).await?;
        let [(_, MessageResult::Message(edited))] = edited.as_slice() else {
            bail!("expected the edited reply");
        };
        assert!(edited.is_edited);
        assert_eq!(edited.text, "edited reply");
        let attachment = dir.path().join("note.txt");
        std::fs::write(&attachment, "attachment")?;
        let file_id = delta
            .send_message(
                account,
                chat,
                json!({"text": "caption", "file": attachment}),
            )
            .await?;
        delta.edit(account, file_id, "new caption").await?;
        let edited = delta.messages_by_ids(account, vec![file_id]).await?;
        let [(_, MessageResult::Message(edited))] = edited.as_slice() else {
            bail!("expected the edited attachment");
        };
        assert!(edited.is_edited && edited.file.is_some());
        assert_eq!(edited.text, "new caption");
        delta.delete_for_everyone(account, reply_id).await?;
        let deleted = delta.messages_by_ids(account, vec![reply_id]).await?;
        assert!(matches!(
            deleted.as_slice(),
            [(_, MessageResult::LoadingError { error })] if error == "Message does not exist"
        ));
        let deletion = async {
            loop {
                if delta
                    .events()
                    .await?
                    .deletions
                    .contains(&(account, chat, reply_id))
                {
                    return Ok::<(), anyhow::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        timeout(Duration::from_secs(5), deletion).await??;
        delta.call::<()>("remove_account", json!([account])).await?;
        assert!(
            delta
                .call::<Vec<u32>>("get_all_account_ids", json!([]))
                .await?
                .is_empty()
        );
        delta.shutdown().await;
        Ok(())
    }
}
