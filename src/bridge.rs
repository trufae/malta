use std::collections::{BTreeSet, VecDeque};
use std::io::{self, BufRead, IsTerminal, Write};
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use qrcode::{QrCode, render::unicode::Dense1x2};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::{Builder, NamedTempFile};
use tokio::io::AsyncReadExt;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior};
use uuid::Uuid;

use crate::delta::{Delta, Message, MessageResult};
use crate::matrix::{
    self, Event, MEDIA_LIMIT, Matrix, Media, Room, Sync, strip_reply_fallback, text_field,
};
use crate::matrix_verification::VerificationConsole;
use crate::state::{
    Close, LinkedMessage, MatrixReaction, MessageOrigin, MirroredReaction, Owner, Peer, Profile,
    Route, Store, latest_matrix_reaction,
};

const HELP: &str = "/help — show commands\n\
    /users [search] — list known Matrix contacts or search the directory\n\
    /rooms — list joined Matrix rooms\n\
    /invites — list pending Matrix invitations\n\
    /accept <room ID> — accept a Matrix invitation\n\
    /chats — list bridged conversations and their numbers\n\
    /open @user:server — bridge an existing Matrix direct chat\n\
    /open !room — bridge a joined Matrix room\n\
    /join #room:server — join and bridge a Matrix room by ID or alias\n\
    /invite <number> — resend or finish setting up a Chatmail invitation\n\
    /close <number> — stop bridging and remove the local Chatmail profile\n\
    /leave <number> — leave the Matrix room and remove the local Chatmail profile";

const TERMINAL_HELP: &str = "/control — show the main Delta Chat invitation\n/verify — accept a Matrix device verification request\n/quit — stop Malta";
const POLL_INTERVAL: Duration = Duration::from_secs(3);

struct Repl {
    lines: mpsc::Receiver<io::Result<String>>,
    terminal: bool,
}

impl Repl {
    fn start() -> Self {
        let terminal = io::stdin().is_terminal() && io::stdout().is_terminal();
        let (input, lines) = mpsc::channel(16);
        // Keep blocking terminal reads outside the Tokio runtime so signals can stop the daemon.
        std::thread::spawn(move || {
            for line in io::stdin().lock().lines() {
                if input.blocking_send(line).is_err() {
                    break;
                }
            }
        });
        Self { lines, terminal }
    }

    fn prompt(&self) -> Result<()> {
        if self.terminal {
            print!("malta> ");
            io::stdout().flush()?;
        }
        Ok(())
    }
}

pub struct Bridge {
    matrix: Matrix,
    delta: Delta,
    store: Store,
    dir: PathBuf,
}

impl Bridge {
    pub fn new(matrix: Matrix, delta: Delta, store: Store, dir: PathBuf) -> Self {
        Self {
            matrix,
            delta,
            store,
            dir,
        }
    }

    pub async fn run(mut self, interactive: bool) -> Result<()> {
        let result = tokio::select! {
            result = self.serve(interactive) => result,
            result = shutdown_signal() => result,
        };
        self.delta.shutdown().await;
        result
    }

    async fn serve(&mut self, interactive: bool) -> Result<()> {
        self.initialize().await?;
        eprintln!("Malta is running for {}.", self.matrix.user);
        let mut repl = interactive.then(Repl::start);
        let mut verification = repl
            .as_ref()
            .and_then(|_| self.matrix.verification_console());
        if let Some(repl) = &repl {
            println!("Type /help for commands.");
            repl.prompt()?;
        }
        let mut tick = tokio::time::interval(POLL_INTERVAL);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut profiles = Instant::now();
        let mut sync_tasks = JoinSet::new();
        let mut sync_scope = Vec::new();
        let mut next_sync = Instant::now();
        let mut retry_delay = POLL_INTERVAL;
        loop {
            let scope: Vec<_> = self
                .store
                .state
                .routes
                .values()
                .filter(|route| route.closing.is_none())
                .map(|route| (route.shortcut, route.room.clone()))
                .collect();
            if scope != sync_scope {
                sync_tasks.abort_all();
                sync_scope = scope;
                next_sync = Instant::now();
            }
            if sync_tasks.is_empty() && Instant::now() >= next_sync {
                let scope = sync_scope.clone();
                let matrix = self.matrix.clone();
                let since = self.store.state.since.clone();
                sync_tasks.spawn(async move {
                    let rooms: Vec<_> = scope.iter().map(|(_, room)| room.as_str()).collect();
                    let result = matrix.sync(since.as_deref(), &rooms).await;
                    (scope, result)
                });
            }
            let line = tokio::select! {
                Some(reply) = sync_tasks.join_next() => {
                    match reply {
                        Ok((scope, result)) if scope == sync_scope => {
                            let result = result.and_then(|sync| self.apply_matrix_sync(sync));
                            let delay = if result.is_ok() {
                                retry_delay = POLL_INTERVAL;
                                POLL_INTERVAL
                            } else {
                                let delay = retry_delay;
                                retry_delay = (retry_delay * 2).min(Duration::from_secs(60));
                                delay
                            };
                            self.report(&format!("Matrix sync failed (retry in {}s)", delay.as_secs()), result)?;
                            next_sync = Instant::now() + delay;
                        }
                        Ok(_) => {}
                        Err(err) if err.is_cancelled() => {}
                        Err(err) => return Err(err.into()),
                    }
                    continue;
                }
                _ = tick.tick() => {
                    if let Some(verification) = &mut verification {
                        match verification.update().await {
                            Ok(Some(message)) => {
                                println!("\n{message}");
                                if let Some(repl) = &repl {
                                    repl.prompt()?;
                                }
                            }
                            Ok(None) => {}
                            Err(err) => self.report("Matrix verification", Err(err))?,
                        }
                    }
                    let refresh = profiles.elapsed() >= Duration::from_secs(60);
                    self.tick(refresh).await?;
                    if refresh {
                        profiles = Instant::now();
                    }
                    continue;
                }
                line = async {
                    match &mut repl {
                        Some(repl) => repl.lines.recv().await,
                        None => std::future::pending().await,
                    }
                } => line,
            };
            let Some(line) = line else {
                return Ok(());
            };
            let line = line?;
            if !self
                .terminal_command(line.trim(), verification.as_mut())
                .await?
            {
                return Ok(());
            }
            if let Some(repl) = &repl {
                repl.prompt()?;
            }
        }
    }

    async fn tick(&mut self, refresh: bool) -> Result<()> {
        let result = self.handle_delta_events().await;
        self.report("Delta events", result)?;
        if let Some(control) = self.store.state.control
            && self.store.state.owner.is_some()
        {
            let result = self.poll_account(control, None).await;
            self.report("control chat", result)?;
        }
        let shortcuts: Vec<u32> = self.store.state.routes.keys().copied().collect();
        for shortcut in shortcuts {
            let route = &self.store.state.routes[&shortcut];
            let result = if route.closing.is_some() {
                self.finish_close(shortcut).await
            } else if let Some(account) = route.account {
                self.poll_account(account, Some(shortcut)).await
            } else {
                Ok(())
            };
            self.report(&format!("chat {shortcut}"), result)?;
        }

        let shortcuts: Vec<u32> = self.store.state.routes.keys().copied().collect();
        for shortcut in shortcuts {
            let result = self.deliver_matrix(shortcut, refresh).await;
            self.report(&format!("Matrix chat {shortcut}"), result)?;
        }
        Ok(())
    }

    async fn terminal_command(
        &mut self,
        line: &str,
        verification: Option<&mut VerificationConsole>,
    ) -> Result<bool> {
        if line.is_empty() {
            return Ok(true);
        }
        let command = line.strip_prefix('/').unwrap_or(line);
        match command {
            "quit" | "exit" => return Ok(false),
            "help" => println!("{HELP}\n{TERMINAL_HELP}"),
            "control" => {
                let result = self.show_control_invite().await;
                self.report("control invitation", result)?;
            }
            "verify" | "verify yes" | "verify no" | "verify cancel" => {
                if let Some(verification) = verification {
                    match verification.command(command).await {
                        Ok(message) => println!("{message}"),
                        Err(err) => self.report("Matrix verification", Err(err))?,
                    }
                } else {
                    println!("Run --matrix-login to create a Malta device first.");
                }
            }
            _ => match self.command(&format!("/{command}")).await {
                Ok(reply) => {
                    // Matrix labels are remote data. Strip terminal control characters.
                    let printable: String = reply
                        .chars()
                        .filter(|c| !c.is_control() || *c == '\n')
                        .collect();
                    println!("{printable}");
                }
                Err(err) => self.report("command failed", Err(err))?,
            },
        }
        Ok(true)
    }

    fn report(&mut self, action: &str, result: Result<()>) -> Result<()> {
        if let Err(error) = result {
            eprintln!("{action}: {error:#}");
        }
        self.store.check()?;
        self.delta.check_alive()
    }

    async fn initialize(&mut self) -> Result<()> {
        let existing: Vec<u32> = self.delta.call("get_all_account_ids", json!([])).await?;
        if let Some(control) = self.store.state.control {
            ensure!(
                existing.contains(&control),
                "the local control profile is missing from the Delta account store"
            );
        }
        let mut known: BTreeSet<u32> = self.store.state.control.into_iter().collect();
        known.extend(
            self.store
                .state
                .routes
                .values()
                .filter_map(|route| route.account),
        );
        // Recover accounts allocated just before an interrupted state write.
        for id in existing {
            if !known.contains(&id) {
                self.delta.call::<()>("remove_account", json!([id])).await?;
            } else if Some(id) != self.store.state.control {
                self.delta.enable_read_receipts(id).await?;
            }
        }
        // Core only reports live changes. Recheck saved messages after a restart.
        let prefix = self.txn_prefix();
        for route in self.store.state.routes.values_mut() {
            route.queue_matrix_events(Vec::new(), &self.matrix.user, &prefix);
            if route.peer.is_some() {
                route.pending_delta_updates.extend(
                    route
                        .messages
                        .values()
                        .filter(|link| !link.redacted)
                        .map(|link| link.delta_id),
                );
            }
        }
        self.store.save()?;
        self.delta
            .call("start_io_for_all_accounts", json!([]))
            .await
    }

    async fn show_control_invite(&mut self) -> Result<()> {
        if self.store.state.owner.is_some() {
            println!("The main chat already has an owner. Use /invite to open a linked chat.");
            return Ok(());
        }
        let account = if let Some(account) = self.store.state.control {
            account
        } else {
            let account = self.delta.call("add_account", json!([])).await?;
            self.store.state.control = Some(account);
            self.store.save()?;
            account
        };
        self.prepare_account(account, Some("Malta")).await?;
        let qr = self.delta.qr(account).await?;
        let art = QrCode::new(&qr)?.render::<Dense1x2>().build();
        let terminal = io::stdout().is_terminal();
        println!("Scan this SecureJoin QR from Delta Chat to claim the main chat.");
        for line in art.lines() {
            if terminal {
                println!("\x1b[30;47m{line}\x1b[0m");
            } else {
                println!("{line}");
            }
        }
        println!("{qr}");
        Ok(())
    }

    async fn handle_delta_events(&mut self) -> Result<()> {
        let events = self.delta.events().await?;
        let mut queued = false;
        for change in events.reactions {
            if let Some(route) = self.store.state.routes.values_mut().find(|route| {
                route.account == Some(change.account)
                    && route.closing.is_none()
                    && route.peer.is_some_and(|peer| {
                        peer.chat == change.chat && peer.contact == change.contact
                    })
            }) {
                queued |= route.pending_delta_updates.insert(change.message);
            }
        }
        for (account, chat, message) in events.updates {
            if let Some(route) = self.store.state.routes.values_mut().find(|route| {
                route.account == Some(account)
                    && route.closing.is_none()
                    && route.peer.is_some_and(|peer| peer.chat == chat)
            }) {
                queued |= route.pending_delta_updates.insert(message);
            }
        }
        for (account, chat, message) in events.deletions {
            if let Some(route) = self.store.state.routes.values_mut().find(|route| {
                route.account == Some(account)
                    && route.closing.is_none()
                    && route.peer.is_some_and(|peer| peer.chat == chat)
            }) && let Some(id) = route.matrix_message_id(message)
            {
                let origin = route.messages[id].origin;
                if matches!(origin, Some(MessageOrigin::Delta))
                    || (origin.is_none() && route.matrix_echoes.iter().any(|echo| echo == id))
                {
                    queued |= route.pending_delta_deletions.insert(id.to_owned());
                }
            }
        }
        if queued {
            self.store.save()?;
        }
        for (account, chat, contact) in events.invites {
            let peer = Peer { chat, contact };
            if Some(account) == self.store.state.control {
                if self.store.state.owner.is_some() {
                    continue;
                }
                let Some(key) = self.delta.profile_key(account, contact).await? else {
                    continue;
                };
                if !self.delta.accept_peer(account, chat, contact).await? {
                    continue;
                }
                self.store.state.owner = Some(Owner { peer, key });
                self.store.save()?;
                eprintln!("The main Delta Chat is paired.");
                let reply = format!("Paired with {}.\n\n{HELP}", self.matrix.user);
                let result = self.delta.send(account, chat, json!({"text": reply})).await;
                self.report("control welcome message", result)?;
                continue;
            }

            let route = self.store.state.routes.values().find(|route| {
                route.account == Some(account) && route.peer.is_none() && route.closing.is_none()
            });
            if let Some(route) = route {
                let shortcut = route.shortcut;
                if self.link_owner(shortcut, account, peer).await? {
                    let result = self
                        .delta
                        .send(
                            account,
                            chat,
                            json!({
                                "text": "Linked. Messages you send here will be posted to Matrix."
                            }),
                        )
                        .await;
                    self.report("chat welcome message", result)?;
                }
            }
        }
        Ok(())
    }

    async fn link_owner(&mut self, shortcut: u32, account: u32, peer: Peer) -> Result<bool> {
        let Some(owner) = &self.store.state.owner else {
            return Ok(false);
        };
        let key = self.delta.profile_key(account, peer.contact).await?;
        if key.as_deref() != Some(owner.key.as_str())
            || !self
                .delta
                .accept_peer(account, peer.chat, peer.contact)
                .await?
        {
            return Ok(false);
        }
        self.store
            .state
            .routes
            .get_mut(&shortcut)
            .context("chat missing")?
            .peer = Some(peer);
        self.store.save()?;
        Ok(true)
    }

    async fn prepare_account(&mut self, account: u32, name: Option<&str>) -> Result<()> {
        let configured: bool = self.delta.call("is_configured", json!([account])).await?;
        if !configured {
            if let Some(name) = name {
                self.delta
                    .config(account, "displayname", Some(name))
                    .await?;
            }
            self.delta
                .configure(account, &self.store.state.chatmail_domain)
                .await?;
        }
        Ok(())
    }

    async fn poll_account(&mut self, account: u32, shortcut: Option<u32>) -> Result<()> {
        for (id, result) in self.delta.messages(account).await? {
            match result {
                MessageResult::Message(message) => {
                    ensure!(id == message.id, "Delta RPC returned the wrong message ID");
                    let peer = match shortcut {
                        Some(key) => self.store.state.routes[&key].peer,
                        None => self.store.state.owner.as_ref().map(|owner| owner.peer),
                    };
                    let expected = match (peer, shortcut) {
                        (Some(peer), _) => is_peer(peer, &message),
                        // Verify the owner before downloading anything from an unlinked chat.
                        (None, Some(key)) if message.from_id > 9 && !message.is_info => {
                            let peer = Peer {
                                chat: message.chat_id,
                                contact: message.from_id,
                            };
                            self.link_owner(key, account, peer).await?
                        }
                        (None, _) => false,
                    };
                    if expected && message.from_id > 9 && !message.is_info {
                        if message.download_state == "InProgress" {
                            break;
                        }
                        if message.download_state == "Available" {
                            self.delta
                                .call::<()>("download_full_message", json!([account, id]))
                                .await?;
                            break;
                        }
                        if message.download_state == "Done" && message.show_padlock {
                            match shortcut {
                                Some(key) => self.handle_delta(key, account, &message).await?,
                                None => self.handle_control(account, &message).await?,
                            }
                        }
                    }
                }
                MessageResult::LoadingError { error } if error == "Message does not exist" => {}
                MessageResult::LoadingError { error } => bail!("load Delta message {id}: {error}"),
            }
            self.delta
                .config(account, "last_msg_id", Some(&id.to_string()))
                .await?;
        }
        Ok(())
    }

    async fn handle_control(&mut self, account: u32, message: &Message) -> Result<()> {
        // Attachments are read by their caption.
        let reply = if message.text.trim().is_empty() {
            "Malta reads commands from text. Send /help for the list of commands.".to_owned()
        } else {
            match self.command(&message.text).await {
                Ok(reply) => reply,
                Err(err) => {
                    self.report("control command failed", Err(err))?;
                    "The command failed. Check Malta’s terminal output and try again.".to_owned()
                }
            }
        };
        self.delta
            .send(account, message.chat_id, json!({"text": reply}))
            .await?;
        let result = self.delta.mark_seen(account, &[message.id]).await;
        self.report("Delta control receipt", result)
    }

    async fn command(&mut self, text: &str) -> Result<String> {
        let text = text.trim();
        let (command, arg) = text
            .split_once(char::is_whitespace)
            .map_or((text, ""), |(command, arg)| (command, arg.trim()));
        match command {
            "/help" => Ok(HELP.to_owned()),
            "/invites" => {
                let invites = self.matrix.invitations().await?;
                Ok(list_or(
                    invites.into_iter().map(|(id, name)| match name {
                        Some(name) => format!("{name}  {id}"),
                        None => id,
                    }),
                    "No pending Matrix invitations.",
                ))
            }
            "/accept" if room_id(arg) => {
                if !self.matrix.invitations().await?.contains_key(arg) {
                    return Ok("Find a pending Matrix invitation with /invites.".to_owned());
                }
                let room = self.matrix.join(arg).await?;
                Ok(format!(
                    "Accepted the Matrix invitation to {room}. Use /open {room} to bridge it."
                ))
            }
            "/accept" => Ok("Use /accept <room ID> with a room from /invites.".to_owned()),
            "/users" if !arg.is_empty() => {
                let users = self.matrix.search(arg).await?;
                Ok(list_or(
                    users.into_iter().map(|(id, name)| format!("{name}  {id}")),
                    "No Matrix users matched that search.",
                ))
            }
            "/users" => {
                let direct = self.matrix.direct_rooms().await?;
                Ok(list_or(
                    direct.into_keys(),
                    "No known Matrix contacts. Use /users <name> to search.",
                ))
            }
            "/rooms" => {
                let mut rooms = self.matrix.joined_rooms().await?;
                rooms.sort();
                let mut names = Vec::new();
                // Bound the command response for accounts joined to many rooms.
                for id in rooms.iter().take(30) {
                    let room = self.matrix.room(id).await?;
                    let encrypted = if room.encrypted { " (encrypted)" } else { "" };
                    names.push(format!("{}  {id}{encrypted}", room.profile.name));
                }
                if rooms.len() > names.len() {
                    names.push(format!(
                        "Showing 30 of {} rooms. Use /open with the room ID from Matrix.",
                        rooms.len()
                    ));
                }
                Ok(list_or(names.into_iter(), "No joined Matrix rooms."))
            }
            "/chats" => Ok(list_or(
                self.store.state.routes.values().map(|route| {
                    let name = route
                        .profile
                        .as_ref()
                        .map_or(route.room.as_str(), |profile| profile.name.as_str());
                    let status = if route.closing.is_some() {
                        "closing"
                    } else if route.peer.is_some() {
                        "linked"
                    } else {
                        "waiting for setup"
                    };
                    format!("{}  {name}  ({status})", route.shortcut)
                }),
                "No bridged chats. Use /open to start one.",
            )),
            "/open" if matrix_id(arg, '@') && arg != self.matrix.user => {
                self.open_direct(arg).await
            }
            "/open" if room_id(arg) => self.open(arg, None).await,
            "/open" => Ok("Use /open @user:server or /open <room ID>.".to_owned()),
            "/join" if matrix_id(arg, '#') || room_id(arg) => {
                let room = self.matrix.join(arg).await?;
                self.open(&room, None).await
            }
            "/join" => Ok("Use /join #room:server or /join <room ID>.".to_owned()),
            "/invite" | "/close" | "/leave" => {
                let Some(shortcut) = arg
                    .parse::<u32>()
                    .ok()
                    .filter(|key| self.store.state.routes.contains_key(key))
                else {
                    return Ok("Use a chat number from /chats.".to_owned());
                };
                if command == "/invite" {
                    return self.invite(shortcut).await;
                }
                let route = self
                    .store
                    .state
                    .routes
                    .get_mut(&shortcut)
                    .context("chat missing")?;
                route.closing = Some(if command == "/leave" {
                    Close::Leave
                } else {
                    Close::Local
                });
                self.store.save()?;
                self.finish_close(shortcut).await?;
                if command == "/leave" {
                    Ok(format!("Left Matrix room and closed chat {shortcut}."))
                } else {
                    Ok(format!("Closed chat {shortcut}."))
                }
            }
            _ => Ok("Send /help for the list of Malta commands.".to_owned()),
        }
    }

    async fn open_direct(&mut self, user: &str) -> Result<String> {
        let direct = self.matrix.direct_rooms().await?;
        let legacy_alias = self
            .store
            .state
            .dm_aliases
            .get(user)
            .map(|localpart| self.matrix.local_alias(localpart))
            .transpose()?;
        let mut existing = None;
        for id in direct.get(user).into_iter().flatten() {
            let room = match self.matrix.room(id).await {
                Ok(room) => room,
                Err(err) if matrix::missing(&err) || matrix::forbidden(&err) => continue,
                Err(err) => return Err(err),
            };
            if !room.is_direct_between(&self.matrix.user, user)
                || legacy_alias
                    .as_deref()
                    .is_some_and(|alias| room.has_alias(alias))
            {
                continue;
            }
            if room.encrypted {
                if !self.matrix.supports_encryption() {
                    return Ok(encrypted_room(id));
                }
                return self.open(id, Some(user)).await;
            }
            if existing.is_none() {
                existing = Some(id);
            }
        }
        match existing {
            Some(id) => self.open(id, Some(user)).await,
            None => Ok(format!(
                "No existing Matrix DM with {user} is available to bridge. Use /open <room ID> to select a joined room."
            )),
        }
    }

    async fn open(&mut self, room_id: &str, direct_user: Option<&str>) -> Result<String> {
        let room = match self.matrix.room(room_id).await {
            Ok(room) => room,
            Err(err) if matrix::missing(&err) || matrix::forbidden(&err) => {
                return Ok(
                    "That Matrix room is unavailable. Join it before opening a bridge.".to_owned(),
                );
            }
            Err(err) => return Err(err),
        };
        if room.encrypted && !self.matrix.supports_encryption() {
            return Ok(encrypted_room(room_id));
        }
        if !self.matrix.allows(&room, direct_user) {
            return Ok("The Matrix direct chat’s participants changed.".to_owned());
        }
        if let Some(route) = self
            .store
            .state
            .routes
            .values()
            .find(|route| route.room == room_id)
        {
            return self.invite(route.shortcut).await;
        }
        let shortcut = self.store.state.next_shortcut;
        self.store.state.next_shortcut = shortcut.checked_add(1).context("chat number overflow")?;
        self.store.state.routes.insert(
            shortcut,
            Route {
                shortcut,
                room: room_id.to_owned(),
                direct_user: direct_user.map(str::to_owned),
                account: None,
                peer: None,
                profile: None,
                closing: None,
                pending: VecDeque::new(),
                matrix_echoes: VecDeque::new(),
                messages: Default::default(),
                pending_delta_updates: Default::default(),
                pending_delta_deletions: Default::default(),
                reads: Default::default(),
            },
        );
        self.store.save()?;
        self.invite(shortcut).await
    }

    async fn invite(&mut self, shortcut: u32) -> Result<String> {
        let route = &self.store.state.routes[&shortcut];
        if route.closing.is_some() {
            return Ok(format!("Chat {shortcut} is closing."));
        }
        if route.peer.is_some() {
            return Ok(format!("Chat {shortcut} is already linked."));
        }
        if self.store.state.owner.is_none() {
            return Ok(format!(
                "Chat {shortcut} is ready for setup. Claim the main chat with /control, then use /invite {shortcut}."
            ));
        }
        let room = self.matrix.room(&route.room).await?;
        if !self.matrix.allows(&room, route.direct_user.as_deref()) {
            return Ok(
                "This room can no longer be bridged. Use /chats to find and close it.".to_owned(),
            );
        }
        let account = if let Some(id) = route.account {
            id
        } else {
            let id = self.delta.call("add_account", json!([])).await?;
            self.store
                .state
                .routes
                .get_mut(&shortcut)
                .context("chat missing")?
                .account = Some(id);
            self.store.save()?;
            id
        };
        self.prepare_account(account, None).await?;
        let profile_result = self.refresh_profile(shortcut, account, &room).await;
        let route = &self.store.state.routes[&shortcut];
        let name = route.profile.as_ref().map_or_else(
            || {
                route
                    .direct_user
                    .as_deref()
                    .map_or(room.profile.name.as_str(), |user| room.sender_name(user))
            },
            |profile| profile.name.as_str(),
        );
        if let Err(err) = profile_result {
            if !matrix::gateway_failed(&err) {
                return Err(err);
            }
            eprintln!("Could not refresh the Matrix profile for chat {shortcut}. {err:#}");
            if route.profile.is_none() {
                self.delta
                    .config(account, "displayname", Some(name))
                    .await?;
            }
        }
        let qr = self.delta.qr(account).await?;
        Ok(format!(
            "Chat {shortcut} — {}\n\nOpen this invitation in the Delta Chat profile that owns the main chat:\n{qr}",
            name
        ))
    }

    async fn refresh_profile(&mut self, shortcut: u32, account: u32, room: &Room) -> Result<()> {
        let route = &self.store.state.routes[&shortcut];
        let profile = match &route.direct_user {
            Some(user) => self.matrix.profile(user).await?,
            None => room.profile.clone(),
        };
        if route.profile.as_ref() == Some(&profile) {
            return Ok(());
        }
        let previous = route.profile.clone();
        self.apply_profile(account, &profile, previous.as_ref())
            .await?;
        self.store
            .state
            .routes
            .get_mut(&shortcut)
            .context("chat missing")?
            .profile = Some(profile);
        self.store.save()
    }

    async fn apply_profile(
        &mut self,
        account: u32,
        profile: &Profile,
        previous: Option<&Profile>,
    ) -> Result<()> {
        if previous.is_none_or(|old| old.name != profile.name) {
            self.delta
                .config(account, "displayname", Some(&profile.name))
                .await?;
        }
        if previous.is_none_or(|old| old.avatar != profile.avatar) {
            let avatar = match &profile.avatar {
                Some(uri) => self
                    .matrix
                    .download(uri)
                    .await
                    .context("download Matrix profile avatar")?,
                None => None,
            };
            let file = avatar
                .filter(|file| file.mime.starts_with("image/"))
                .map(|file| {
                    let name = match file.mime.split(';').next().unwrap_or_default() {
                        "image/png" => "avatar.png",
                        "image/gif" => "avatar.gif",
                        "image/webp" => "avatar.webp",
                        _ => "avatar.jpg",
                    };
                    self.temp_file(&file.bytes, name)
                })
                .transpose()?;
            let path = file.as_ref().and_then(|file| file.path().to_str());
            self.delta.config(account, "selfavatar", path).await?;
        }
        Ok(())
    }

    async fn finish_close(&mut self, shortcut: u32) -> Result<()> {
        let route = &self.store.state.routes[&shortcut];
        if matches!(route.closing, Some(Close::Leave))
            && let Err(err) = self.matrix.leave(&route.room).await
        {
            let not_joined = matrix::missing(&err) || matrix::forbidden(&err);
            if !not_joined || self.matrix.joined_rooms().await?.contains(&route.room) {
                return Err(err);
            }
        }
        if let Some(account) = route.account {
            let existing: Vec<u32> = self.delta.call("get_all_account_ids", json!([])).await?;
            if existing.contains(&account) {
                self.delta
                    .call::<()>("remove_account", json!([account]))
                    .await?;
            }
        }
        self.store.state.routes.remove(&shortcut);
        self.store.save()
    }

    async fn handle_delta(&mut self, shortcut: u32, account: u32, message: &Message) -> Result<()> {
        let peer = Peer {
            chat: message.chat_id,
            contact: message.from_id,
        };
        if self.store.state.routes[&shortcut].peer.is_none()
            && !self.link_owner(shortcut, account, peer).await?
        {
            return Ok(());
        }
        let route = &self.store.state.routes[&shortcut];
        let room_id = route.room.clone();
        let room = self.matrix.room(&room_id).await?;
        if room.encrypted && !self.matrix.supports_encryption() {
            bail!("{}", encrypted_room(&room_id));
        }
        if !self.matrix.allows(&room, route.direct_user.as_deref()) {
            return self.delta.send(account, peer.chat, json!({
                "text": "Malta could not post this message because the Matrix room is encrypted or no longer a private direct chat."
            })).await;
        }
        let (event_type, mut content) = self.delta_content(message, room.encrypted).await?;
        if let Some(target) = message
            .reply_target()
            .and_then(|id| route.matrix_message_id(id))
        {
            content["m.relates_to"] = json!({"m.in_reply_to": {"event_id": target}});
        }
        let txn = format!("{}{account}-{}", self.txn_prefix(), message.id);
        let id =
            match self
                .matrix
                .send(&room_id, room.encrypted, &txn, event_type, &content)
                .await
            {
                Err(err) if matrix::forbidden(&err) => {
                    return self.delta.send(account, peer.chat, json!({
                    "text": "The Matrix room does not allow this account to post messages."
                })).await;
                }
                result => result?,
            };
        let route = self
            .store
            .state
            .routes
            .get_mut(&shortcut)
            .context("chat missing")?;
        route.remember_matrix_echo(id.clone());
        route
            .messages
            .entry(id)
            .or_insert_with(|| LinkedMessage::new(message.id, MessageOrigin::Delta));
        self.store.save()
    }

    fn txn_prefix(&self) -> String {
        format!("malta-{}-", self.store.state.instance.simple())
    }

    async fn delta_content(
        &self,
        message: &Message,
        encrypted: bool,
    ) -> Result<(&'static str, Value)> {
        if let Some(path) = &message.file {
            let fallback = if message.text.is_empty() {
                "[Attachment unavailable]"
            } else {
                &message.text
            };
            let file = match tokio::fs::File::open(path).await {
                Ok(file) => file,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    return Ok((
                        "m.room.message",
                        json!({"msgtype": "m.text", "body": fallback}),
                    ));
                }
                Err(err) => return Err(err.into()),
            };
            let mut bytes = Vec::new();
            file.take(MEDIA_LIMIT as u64 + 1)
                .read_to_end(&mut bytes)
                .await?;
            if bytes.len() > MEDIA_LIMIT {
                return Ok((
                    "m.room.message",
                    json!({"msgtype": "m.text", "body": format!("{fallback}\n[Attachment exceeds Malta’s 20 MiB limit]")}),
                ));
            }
            let name = message.file_name.as_deref().unwrap_or("attachment");
            let mut mime = message
                .file_mime
                .as_deref()
                .unwrap_or("application/octet-stream");
            let sticker = message.view_type == "Sticker";
            if sticker && let Some(detected) = sticker_mime(&bytes) {
                mime = detected;
            }
            let kind = match mime.split_once('/').map(|(kind, _)| kind) {
                Some("image") => "m.image",
                Some("video") => "m.video",
                Some("audio") => "m.audio",
                _ => "m.file",
            };
            let size = bytes.len();
            let body = if message.text.is_empty() {
                name
            } else {
                &message.text
            };
            let Some((source, file)) = self
                .matrix
                .upload(
                    Media {
                        bytes,
                        mime: mime.to_owned(),
                    },
                    name,
                    encrypted,
                )
                .await?
            else {
                return Ok((
                    "m.room.message",
                    json!({
                        "msgtype": "m.text",
                        "body": format!("{body}\n[The Matrix homeserver rejected the attachment]")
                    }),
                ));
            };
            if sticker && kind == "m.image" {
                let mut info = json!({"mimetype": mime, "size": size});
                if let (Some(w), Some(h)) = (message.dimensions_width, message.dimensions_height)
                    && w > 0
                    && h > 0
                {
                    info["w"] = json!(w);
                    info["h"] = json!(h);
                }
                if source == "url" {
                    info["thumbnail_url"] = file.clone();
                }
                let mut content = json!({"body": body, "info": info});
                content[source] = file;
                return Ok(("m.sticker", content));
            }
            let mut content = json!({
                "msgtype": kind, "body": body, "filename": name,
                "info": {"mimetype": mime, "size": size}
            });
            content[source] = file;
            return Ok(("m.room.message", content));
        }
        let body = if message.text.is_empty() {
            "[Unsupported Delta Chat message]"
        } else {
            &message.text
        };
        Ok(("m.room.message", json!({"msgtype": "m.text", "body": body})))
    }

    fn apply_matrix_sync(&mut self, mut sync: Sync) -> Result<()> {
        if self.store.state.since.as_ref() == Some(&sync.next_batch) {
            return Ok(());
        }
        let prefix = self.txn_prefix();
        if self.store.state.since.is_some() {
            for route in self.store.state.routes.values_mut() {
                if route.closing.is_some() {
                    continue;
                }
                if sync.rooms.leave.contains_key(&route.room) {
                    route.closing = Some(Close::Local);
                    continue;
                }
                let Some(join) = sync.rooms.join.remove(&route.room) else {
                    continue;
                };
                let events = join.timeline.events;
                route.reads.observe(&events, &mut route.messages);
                route.reads.queue(
                    join.ephemeral
                        .read_targets(&self.matrix.user, route.direct_user.as_deref()),
                    &route.messages,
                );
                route.queue_matrix_events(events, &self.matrix.user, &prefix);
            }
        }
        self.store.state.since = Some(sync.next_batch);
        self.store.save()
    }

    async fn deliver_matrix(&mut self, shortcut: u32, refresh: bool) -> Result<()> {
        let route = &self.store.state.routes[&shortcut];
        let Some(account) = route.account else {
            return Ok(());
        };
        if route.closing.is_some()
            || (!refresh
                && (route.peer.is_none()
                    || (route.pending.is_empty()
                        && route.pending_delta_updates.is_empty()
                        && route.pending_delta_deletions.is_empty()
                        && route.reads.pending_matrix_reads.is_empty())))
        {
            return Ok(());
        }
        let room_id = route.room.clone();
        let room = self.matrix.room(&room_id).await?;
        if !self.matrix.allows(&room, route.direct_user.as_deref()) {
            bail!("bridging paused because room encryption or membership changed");
        }
        let peer = route.peer;
        if refresh {
            let result = self.refresh_profile(shortcut, account, &room).await;
            self.report("sync Chatmail profile", result)?;
        }
        if let Some(peer) = peer {
            self.deliver_delta_deletions(shortcut, account, &room_id)
                .await?;
            let result = self.deliver_matrix_reads(shortcut, account, peer).await;
            self.report("Matrix read receipt", result)?;
            let pending = self.store.state.routes[&shortcut].pending.len().min(50);
            let mut waiting_for_keys = false;
            for _ in 0..pending {
                let route = &self.store.state.routes[&shortcut];
                let Some(mut event) = route.pending.front().cloned() else {
                    break;
                };
                if event.kind == "m.room.encrypted" && !event.is_redacted() {
                    let Some(decrypted) = self.matrix.decrypt(&room_id, &event).await? else {
                        // Keep ciphertext queued while the device waits for the room key.
                        waiting_for_keys = true;
                        let queue = &mut self
                            .store
                            .state
                            .routes
                            .get_mut(&shortcut)
                            .context("chat missing")?
                            .pending;
                        queue.rotate_left(1);
                        continue;
                    };
                    event = decrypted;
                }
                let sender = if event.sender == self.matrix.user {
                    Some("You on Matrix")
                } else {
                    route
                        .direct_user
                        .is_none()
                        .then(|| room.sender_name(&event.sender))
                };
                match event.kind.as_str() {
                    "m.room.redaction" => {
                        if let Some(target) = event.redacted_event() {
                            if route.messages.contains_key(target) {
                                self.apply_matrix_message_redaction(
                                    shortcut, account, peer, target,
                                )
                                .await?;
                            } else {
                                self.apply_matrix_reaction(shortcut, account, peer.chat, &event)
                                    .await?;
                            }
                        }
                    }
                    _ if event.is_redacted() => {
                        self.apply_matrix_message_redaction(
                            shortcut,
                            account,
                            peer,
                            &event.event_id,
                        )
                        .await?;
                    }
                    "m.room.message"
                        if (!room.encrypted || event.decrypted)
                            && event.replacement().is_some() =>
                    {
                        let result = self
                            .apply_matrix_edit(shortcut, account, &event, sender)
                            .await;
                        self.report("Matrix edit", result)?;
                    }
                    "m.room.message" | "m.sticker"
                        if (!room.encrypted || event.decrypted)
                            && !route.messages.contains_key(&event.event_id) =>
                    {
                        let origin = if event.sender == self.matrix.user {
                            MessageOrigin::OwnMatrix
                        } else {
                            MessageOrigin::Matrix
                        };
                        let reply_to = event
                            .reply_target()
                            .and_then(|id| route.messages.get(id))
                            .filter(|link| !link.redacted)
                            .map(|link| link.delta_id);
                        if let Some(id) = self
                            .send_delta_message(account, peer.chat, &event, sender, reply_to)
                            .await?
                        {
                            let mut link = LinkedMessage::new(id, origin);
                            link.sender = Some(event.sender.clone());
                            self.store
                                .state
                                .routes
                                .get_mut(&shortcut)
                                .context("chat missing")?
                                .messages
                                .insert(event.event_id, link);
                        }
                    }
                    "m.reaction" => {
                        self.apply_matrix_reaction(shortcut, account, peer.chat, &event)
                            .await?;
                    }
                    _ => {}
                }
                self.store
                    .state
                    .routes
                    .get_mut(&shortcut)
                    .context("chat missing")?
                    .pending
                    .pop_front();
                self.store.save()?;
            }
            if waiting_for_keys && refresh {
                eprintln!(
                    "Matrix chat {shortcut} is waiting for room keys. To verify the Malta device, start verification in Element and use /verify in Malta’s terminal. Use --matrix-recover to restore backed-up keys."
                );
            }
            self.deliver_delta_updates(shortcut, account, peer, &room_id, room.encrypted)
                .await?;
        }
        Ok(())
    }

    async fn deliver_delta_deletions(
        &mut self,
        shortcut: u32,
        account: u32,
        room: &str,
    ) -> Result<()> {
        let route = &self.store.state.routes[&shortcut];
        let targets: Vec<_> = route
            .pending_delta_deletions
            .iter()
            .take(25)
            .cloned()
            .collect();
        let prefix = self.txn_prefix();
        for target in targets {
            let id = self.store.state.routes[&shortcut].messages[&target].delta_id;
            let txn = format!("{prefix}delete-{account}-{id}");
            let result = self.matrix.redact(room, &txn, &target).await;
            let route = self
                .store
                .state
                .routes
                .get_mut(&shortcut)
                .context("chat missing")?;
            if result.is_ok() {
                route.mark_message_redacted(&target);
                self.store.save()?;
            } else if result.as_ref().is_err_and(matrix::forbidden) {
                route.pending_delta_deletions.remove(&target);
                self.store.save()?;
            }
            self.report("Delta message deletion", result)?;
        }
        Ok(())
    }

    async fn apply_matrix_message_redaction(
        &mut self,
        shortcut: u32,
        account: u32,
        peer: Peer,
        target: &str,
    ) -> Result<()> {
        let route = &self.store.state.routes[&shortcut];
        let Some(link) = route.messages.get(target).filter(|link| !link.redacted) else {
            return Ok(());
        };
        if !matches!(link.origin, Some(MessageOrigin::Delta)) {
            let id = link.delta_id;
            let messages = self.delta.messages_by_ids(account, vec![id]).await?;
            match &messages[0].1 {
                MessageResult::Message(message)
                    if message.id == id && message.chat_id == peer.chat =>
                {
                    // Legacy links may have no origin. Only the sender can retract a Chatmail message.
                    if message.is_outgoing() {
                        self.delta.delete_for_everyone(account, id).await?;
                    }
                }
                MessageResult::Message(_) => {
                    bail!("Delta redaction target does not match the linked message")
                }
                MessageResult::LoadingError { error } if error == "Message does not exist" => {}
                MessageResult::LoadingError { error } => {
                    bail!("load Delta redaction target: {error}")
                }
            }
        }
        self.store
            .state
            .routes
            .get_mut(&shortcut)
            .context("chat missing")?
            .mark_message_redacted(target);
        Ok(())
    }

    async fn deliver_matrix_reads(
        &mut self,
        shortcut: u32,
        account: u32,
        peer: Peer,
    ) -> Result<()> {
        let route = &self.store.state.routes[&shortcut];
        let targets: Vec<_> = route
            .reads
            .pending_matrix_reads
            .iter()
            .take(50)
            .map(|event| (event.clone(), route.messages[event].delta_id))
            .collect();
        if targets.is_empty() {
            return Ok(());
        }
        let ids = targets.iter().map(|(_, id)| *id).collect();
        let mut seen = Vec::new();
        for (id, result) in self.delta.messages_by_ids(account, ids).await? {
            match result {
                MessageResult::Message(message) if is_peer(peer, &message) && message.id == id => {
                    seen.push(id);
                }
                MessageResult::LoadingError { error } if error != "Message does not exist" => {
                    bail!("load Delta read receipt target: {error}");
                }
                _ => {}
            }
        }
        if !seen.is_empty() {
            self.delta.mark_seen(account, &seen).await?;
        }
        let route = self
            .store
            .state
            .routes
            .get_mut(&shortcut)
            .context("chat missing")?;
        for (event, _) in targets {
            route.reads.pending_matrix_reads.remove(&event);
            route
                .messages
                .get_mut(&event)
                .context("read receipt target missing")?
                .read_on_matrix = true;
        }
        self.store.save()
    }

    async fn apply_matrix_reaction(
        &mut self,
        shortcut: u32,
        account: u32,
        chat: u32,
        event: &Event,
    ) -> Result<()> {
        let route = &self.store.state.routes[&shortcut];
        let (target, reactions) = if event.kind == "m.reaction" {
            let Some((target, key)) = event.annotation().filter(|(_, key)| valid_reaction(key))
            else {
                return Ok(());
            };
            let Some(link) = route.messages.get(target).filter(|link| !link.redacted) else {
                return Ok(());
            };
            if link
                .mirrored_delta_reaction
                .as_ref()
                .is_some_and(|reaction| reaction.event_id.as_ref() == Some(&event.event_id))
                || link
                    .matrix_reactions
                    .iter()
                    .any(|entry| entry.event_id == event.event_id)
            {
                return Ok(());
            }
            let mut reactions = link.matrix_reactions.clone();
            reactions.push(MatrixReaction {
                event_id: event.event_id.clone(),
                sender: event.sender.clone(),
                key: key.to_owned(),
                redacted: false,
            });
            (target.to_owned(), reactions)
        } else {
            let Some(redacted) = event.redacted_event() else {
                return Ok(());
            };
            let Some((target, reactions)) = route.messages.iter().find_map(|(target, link)| {
                let index = link
                    .matrix_reactions
                    .iter()
                    .position(|entry| entry.event_id == redacted && !entry.redacted)?;
                let mut reactions = link.matrix_reactions.clone();
                reactions[index].redacted = true;
                Some((target.clone(), reactions))
            }) else {
                return Ok(());
            };
            (target, reactions)
        };

        let link = &route.messages[&target];
        let delta_id = link.delta_id;
        let desired = latest_matrix_reaction(&reactions);
        if desired != latest_matrix_reaction(&link.matrix_reactions) {
            let mut messages = self.delta.messages_by_ids(account, vec![delta_id]).await?;
            match messages
                .pop()
                .context("Delta RPC omitted reaction target")?
                .1
            {
                MessageResult::Message(message) if message.chat_id == chat => {
                    let current = message
                        .reactions
                        .as_ref()
                        .and_then(|reactions| reactions.by_contact(1));
                    if current != desired {
                        self.delta.react(account, delta_id, desired).await?;
                    }
                }
                MessageResult::Message(_) => {
                    bail!("Delta reaction target belongs to a different chat")
                }
                MessageResult::LoadingError { error } if error == "Message does not exist" => {}
                MessageResult::LoadingError { error } => {
                    bail!("load Delta reaction target: {error}")
                }
            }
        }
        let route = self
            .store
            .state
            .routes
            .get_mut(&shortcut)
            .context("chat missing")?;
        route
            .messages
            .get_mut(&target)
            .context("reaction target missing")?
            .matrix_reactions = reactions;
        if event.kind == "m.room.redaction" {
            // A previously identical Matrix reaction can have prevented sending the Delta reaction.
            route.pending_delta_updates.insert(delta_id);
        }
        Ok(())
    }

    async fn deliver_delta_updates(
        &mut self,
        shortcut: u32,
        account: u32,
        peer: Peer,
        room: &str,
        encrypted: bool,
    ) -> Result<()> {
        let route = &self.store.state.routes[&shortcut];
        let ids = route
            .pending_delta_updates
            .iter()
            .take(25)
            .copied()
            .collect();
        let mut changed = false;
        for (id, result) in self.delta.messages_by_ids(account, ids).await? {
            let route = &self.store.state.routes[&shortcut];
            let matrix_id = route.matrix_message_id(id).map(str::to_owned);
            let outcome = match (matrix_id, result) {
                (Some(matrix_id), MessageResult::Message(message))
                    if message.chat_id == peer.chat =>
                {
                    if route.messages[&matrix_id].origin.is_none() && is_peer(peer, &message) {
                        // Older links did not record which service sent the original.
                        let route = self
                            .store
                            .state
                            .routes
                            .get_mut(&shortcut)
                            .context("chat missing")?;
                        let link = route
                            .messages
                            .get_mut(&matrix_id)
                            .context("message missing")?;
                        link.origin = Some(MessageOrigin::Delta);
                        changed = true;
                    }
                    let emoji = message
                        .reactions
                        .as_ref()
                        .and_then(|reactions| reactions.by_contact(peer.contact))
                        .filter(|key| valid_reaction(key));
                    let reaction = self
                        .sync_delta_reaction(shortcut, room, &matrix_id, emoji)
                        .await;
                    let read = self
                        .sync_delta_read(shortcut, account, peer, &matrix_id, &message)
                        .await;
                    let edit = self
                        .sync_delta_edit(shortcut, room, encrypted, &matrix_id, &message)
                        .await;
                    reaction.and(read).and(edit)
                }
                (Some(_), MessageResult::LoadingError { error })
                    if error != "Message does not exist" =>
                {
                    Err(anyhow::anyhow!("load Delta message: {error}"))
                }
                _ => Ok(()),
            };
            if outcome.is_ok() {
                self.store
                    .state
                    .routes
                    .get_mut(&shortcut)
                    .context("chat missing")?
                    .pending_delta_updates
                    .remove(&id);
                changed = true;
            }
            self.report("Delta message update", outcome)?;
        }
        if changed {
            self.store.save()?;
        }
        Ok(())
    }

    async fn sync_delta_read(
        &mut self,
        shortcut: u32,
        account: u32,
        peer: Peer,
        event: &str,
        message: &Message,
    ) -> Result<()> {
        let route = &self.store.state.routes[&shortcut];
        if message.id <= route.reads.delta_read_through
            || matches!(route.messages[event].origin, Some(MessageOrigin::OwnMatrix))
            || !message.has_read_receipt()
            || !self
                .delta
                .read_by(account, message.id, peer.contact)
                .await?
        {
            return Ok(());
        }
        self.matrix.send_read_receipt(&route.room, event).await?;
        self.store
            .state
            .routes
            .get_mut(&shortcut)
            .context("chat missing")?
            .reads
            .delta_read_through = message.id;
        self.store.save()
    }

    async fn sync_delta_edit(
        &mut self,
        shortcut: u32,
        room: &str,
        encrypted: bool,
        event: &str,
        message: &Message,
    ) -> Result<()> {
        let link = &self.store.state.routes[&shortcut].messages[event];
        let hash = format!("{:x}", Sha256::digest(&message.text));
        if !message.is_edited
            || !matches!(link.origin, Some(MessageOrigin::Delta))
            || link.delta_edit.as_ref() == Some(&hash)
        {
            return Ok(());
        }
        let new = if message.file.is_some() {
            // A Matrix caption edit repeats the whole media content.
            let original = self
                .matrix
                .event(room, event)
                .await?
                .context("the Matrix room key for the edited attachment is unavailable")?;
            // The homeserver supplies this event. Only copy Malta's own original, decrypted in encrypted rooms.
            ensure!(
                original.event_id == event
                    && original.sender == self.matrix.user
                    && (!encrypted || original.decrypted),
                "the Matrix original of the edited attachment failed verification"
            );
            if original.kind != "m.room.message" {
                return Ok(());
            }
            let mut content = original.content;
            let fields = content.as_object_mut().context("invalid Matrix content")?;
            fields.remove("m.relates_to");
            let body = if message.text.is_empty() {
                text_field(&content, "filename")
                    .unwrap_or("attachment")
                    .to_owned()
            } else {
                message.text.clone()
            };
            content["body"] = json!(body);
            content
        } else {
            json!({"msgtype": "m.text", "body": message.text})
        };
        let mut content = new.clone();
        content["body"] = json!(format!("* {}", new["body"].as_str().unwrap_or_default()));
        content["m.new_content"] = new;
        content["m.relates_to"] = json!({"rel_type": "m.replace", "event_id": event});
        // One transaction per edited text keeps retries idempotent.
        let txn = format!("{}edit-{}-{}", self.txn_prefix(), message.id, &hash[..16]);
        let id = self
            .matrix
            .send(room, encrypted, &txn, "m.room.message", &content)
            .await?;
        let route = self
            .store
            .state
            .routes
            .get_mut(&shortcut)
            .context("chat missing")?;
        route.remember_matrix_echo(id);
        route
            .messages
            .get_mut(event)
            .context("edit target missing")?
            .delta_edit = Some(hash);
        self.store.save()
    }

    async fn apply_matrix_edit(
        &mut self,
        shortcut: u32,
        account: u32,
        event: &Event,
        sender: Option<&str>,
    ) -> Result<()> {
        let Some((target, new)) = event.replacement() else {
            return Ok(());
        };
        // Homeservers don't check who sends an edit. Only the original Matrix sender may edit.
        // Delta originals have no sender, so Matrix edits of their copies stay on Matrix.
        let Some(link) = self.store.state.routes[&shortcut]
            .messages
            .get(target)
            .filter(|link| !link.redacted && link.sender.as_deref() == Some(event.sender.as_str()))
        else {
            return Ok(());
        };
        // Match the caption rule in send_delta_message: a body equal to the file name is no caption.
        let body = text_field(new, "body").unwrap_or_default();
        let text_message = matches!(
            text_field(new, "msgtype"),
            Some("m.text" | "m.notice" | "m.emote")
        );
        let text = if !text_message && text_field(new, "filename").unwrap_or(body) == body {
            sender.unwrap_or_default().to_owned()
        } else {
            let prefix = sender.map_or_else(String::new, |name| format!("{name}: "));
            format!("{prefix}{body}")
        };
        self.delta.edit(account, link.delta_id, &text).await
    }

    async fn sync_delta_reaction(
        &mut self,
        shortcut: u32,
        room: &str,
        matrix_id: &str,
        desired: Option<&str>,
    ) -> Result<()> {
        let prior = self.store.state.routes[&shortcut].messages[matrix_id]
            .mirrored_delta_reaction
            .clone();
        let previous = match prior {
            Some(reaction) if reaction.event_id.is_none() => {
                let pending_is_current = desired == Some(reaction.key.as_str());
                let sent = self
                    .send_mirrored_reaction(shortcut, room, matrix_id, reaction)
                    .await?;
                if sent.is_none() && pending_is_current {
                    return Ok(());
                }
                sent
            }
            other => other,
        };
        if let Some(mut previous) = previous {
            if !previous.removing && desired == Some(previous.key.as_str()) {
                return Ok(());
            }
            if !previous.removing {
                previous.removing = true;
                self.set_mirrored_reaction(shortcut, matrix_id, Some(previous.clone()))?;
            }
            let target = previous.event_id.context("missing mirrored reaction ID")?;
            let txn = format!(
                "{}reaction-{}-remove",
                self.txn_prefix(),
                previous.transaction.simple()
            );
            self.matrix.redact(room, &txn, &target).await?;
            self.set_mirrored_reaction(shortcut, matrix_id, None)?;
        }
        let Some(key) = desired else {
            return Ok(());
        };
        if self.store.state.routes[&shortcut].messages[matrix_id]
            .matrix_reactions
            .iter()
            .any(|reaction| {
                !reaction.redacted && reaction.sender == self.matrix.user && reaction.key == key
            })
        {
            return Ok(());
        }
        let reaction = MirroredReaction {
            key: key.to_owned(),
            transaction: Uuid::new_v4(),
            event_id: None,
            removing: false,
        };
        self.set_mirrored_reaction(shortcut, matrix_id, Some(reaction.clone()))?;
        self.send_mirrored_reaction(shortcut, room, matrix_id, reaction)
            .await?;
        Ok(())
    }

    async fn send_mirrored_reaction(
        &mut self,
        shortcut: u32,
        room: &str,
        matrix_id: &str,
        mut reaction: MirroredReaction,
    ) -> Result<Option<MirroredReaction>> {
        let txn = format!(
            "{}reaction-{}",
            self.txn_prefix(),
            reaction.transaction.simple()
        );
        reaction.event_id = self
            .matrix
            .react(room, &txn, matrix_id, &reaction.key)
            .await?;
        if let Some(id) = &reaction.event_id {
            self.store
                .state
                .routes
                .get_mut(&shortcut)
                .context("chat missing")?
                .remember_matrix_echo(id.clone());
        }
        let result = reaction.event_id.is_some().then_some(reaction);
        self.set_mirrored_reaction(shortcut, matrix_id, result.clone())?;
        Ok(result)
    }

    fn set_mirrored_reaction(
        &mut self,
        shortcut: u32,
        matrix_id: &str,
        reaction: Option<MirroredReaction>,
    ) -> Result<()> {
        self.store
            .state
            .routes
            .get_mut(&shortcut)
            .context("chat missing")?
            .messages
            .get_mut(matrix_id)
            .context("reaction target missing")?
            .mirrored_delta_reaction = reaction;
        self.store.save()
    }

    async fn send_delta_message(
        &mut self,
        account: u32,
        chat: u32,
        event: &Event,
        sender: Option<&str>,
        reply_to: Option<u32>,
    ) -> Result<Option<u32>> {
        let content = &event.content;
        if content["m.relates_to"]["rel_type"] == "m.replace" {
            return Ok(None);
        }
        let sticker = event.kind == "m.sticker";
        let kind = if sticker {
            Some("m.sticker")
        } else {
            text_field(content, "msgtype").filter(|kind| *kind != "m.sticker")
        };
        let quoted = self.delta_reply_target(account, chat, reply_to).await?;
        let body = content
            .get("body")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let body = if quoted.is_some() {
            strip_reply_fallback(body)
        } else {
            body
        };
        let prefix = sender.map_or_else(String::new, |name| format!("{name}: "));
        let text = format!("{prefix}{body}");
        let id = match kind {
            Some("m.text" | "m.notice" | "m.emote") if !body.is_empty() => {
                self.delta
                    .send_message(
                        account,
                        chat,
                        json!({"text": text, "quotedMessageId": quoted}),
                    )
                    .await?
            }
            Some("m.image" | "m.video" | "m.audio" | "m.file" | "m.sticker") => {
                let file = self.matrix.download_attachment(event).await?;
                if let Some(file) = file {
                    let sticker_name = if sticker {
                        sticker_filename(&file, content)
                    } else {
                        None
                    };
                    let name = if sticker {
                        sticker_name.unwrap_or("sticker")
                    } else {
                        text_field(content, "filename").unwrap_or(body)
                    };
                    let name = if name.is_empty() { "attachment" } else { name };
                    let view = match kind {
                        Some("m.sticker") if sticker_name.is_some() => "Sticker",
                        Some("m.image") if file.mime.starts_with("image/") => "Image",
                        Some("m.video") if file.mime.starts_with("video/") => "Video",
                        Some("m.audio") if file.mime.starts_with("audio/") => "Audio",
                        _ => "File",
                    };
                    let file = self.temp_file(&file.bytes, name)?;
                    let caption = if body == name {
                        sender.unwrap_or_default().to_owned()
                    } else {
                        text
                    };
                    self.delta.send_message(account, chat, json!({
                        "text": caption, "file": file.path(), "filename": name, "viewtype": view,
                        "quotedMessageId": quoted
                    })).await?
                } else {
                    let notice =
                        format!("{text}\n[Matrix attachment unavailable or larger than 20 MiB]");
                    self.delta
                        .send_message(
                            account,
                            chat,
                            json!({"text": notice.trim(), "quotedMessageId": quoted}),
                        )
                        .await?
                }
            }
            _ => return Ok(None),
        };
        Ok(Some(id))
    }

    async fn delta_reply_target(
        &mut self,
        account: u32,
        chat: u32,
        target: Option<u32>,
    ) -> Result<Option<u32>> {
        let Some(id) = target else {
            return Ok(None);
        };
        let mut messages = self.delta.messages_by_ids(account, vec![id]).await?;
        match messages.pop().context("Delta RPC omitted reply target")?.1 {
            MessageResult::Message(message) => Ok((message.chat_id == chat).then_some(id)),
            MessageResult::LoadingError { error } if error == "Message does not exist" => Ok(None),
            MessageResult::LoadingError { error } => bail!("load Delta reply target: {error}"),
        }
    }

    fn temp_file(&self, bytes: &[u8], name: &str) -> Result<NamedTempFile> {
        let extension = name
            .rsplit_once('.')
            .map(|(_, ext)| ext)
            .filter(|ext| ext.len() <= 10 && ext.bytes().all(|byte| byte.is_ascii_alphanumeric()));
        let suffix = extension.map_or_else(String::new, |ext| format!(".{ext}"));
        let mut file = Builder::new()
            .prefix("media-")
            .suffix(&suffix)
            .tempfile_in(&self.dir)?;
        file.write_all(bytes)?;
        Ok(file)
    }
}

fn sticker_mime(bytes: &[u8]) -> Option<&'static str> {
    match bytes {
        [0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a, ..] => Some("image/png"),
        [0xff, 0xd8, 0xff, ..] => Some("image/jpeg"),
        [b'G', b'I', b'F', b'8', b'7' | b'9', b'a', ..] => Some("image/gif"),
        [
            b'R',
            b'I',
            b'F',
            b'F',
            _,
            _,
            _,
            _,
            b'W',
            b'E',
            b'B',
            b'P',
            ..,
        ] => Some("image/webp"),
        _ => None,
    }
}

fn sticker_filename(file: &Media, content: &Value) -> Option<&'static str> {
    let filename = |mime: &str| match mime.split(';').next()?.trim() {
        "image/png" | "image/apng" => Some("sticker.png"),
        "image/jpeg" => Some("sticker.jpg"),
        "image/gif" => Some("sticker.gif"),
        "image/webp" => Some("sticker.webp"),
        "image/avif" => Some("sticker.avif"),
        _ => None,
    };
    sticker_mime(&file.bytes)
        .and_then(filename)
        .or_else(|| filename(&file.mime))
        .or_else(|| text_field(&content["info"], "mimetype").and_then(filename))
}

fn is_peer(peer: Peer, message: &Message) -> bool {
    peer.chat == message.chat_id && peer.contact == message.from_id
}

fn encrypted_room(room: &str) -> String {
    format!(
        "Matrix room {room} uses end-to-end encryption. Stop Malta, run it once with --matrix-login, then start it again to bridge this room."
    )
}

fn valid_reaction(key: &str) -> bool {
    !key.is_empty() && key.len() < 30 && !key.chars().any(|c| c.is_whitespace() || c.is_control())
}

fn room_id(value: &str) -> bool {
    value.strip_prefix('!').is_some_and(|id| !id.is_empty())
        && !value.chars().any(|c| c.is_whitespace() || c.is_control())
}

fn matrix_id(value: &str, sigil: char) -> bool {
    value
        .strip_prefix(sigil)
        .and_then(|id| id.split_once(':'))
        .is_some_and(|(local, server)| !local.is_empty() && !server.is_empty())
        && !value.chars().any(|c| c.is_whitespace() || c.is_control())
}

fn list_or(lines: impl Iterator<Item = String>, empty: &str) -> String {
    let list: Vec<String> = lines.collect();
    if list.is_empty() {
        empty.to_owned()
    } else {
        list.join("\n")
    }
}

async fn shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result?,
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}
