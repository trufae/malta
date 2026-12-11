# How the bridge works

## Accounts and ownership

Malta signs in as a separate Matrix device on your account. Replies from Delta Chat appear in Matrix as messages from that account. For Chatmail, Malta starts a local `deltachat-rpc-server` child process and talks to it over standard I/O. [Matrix Client–Server API](https://spec.matrix.org/latest/client-server-api/) · [Chatmail RPC server](https://github.com/chatmail/core/tree/main/deltachat-rpc-server)

The first Delta Chat profile to complete SecureJoin with Malta’s main chat becomes the owner. Malta stores a hash of the profile’s primary public key. When the owner joins a per-conversation chat, Malta checks for that same key. The owner can use several relay addresses on the same Delta Chat profile. A separate profile has its own key and cannot use the bridged conversations.

Each conversation has a separate Chatmail profile. A Matrix direct chat uses the Matrix contact’s display name and avatar. A room uses its room name and avatar, and forwarded room messages identify their senders. Malta checks for profile updates periodically and Delta Chat receives them with subsequent messages.

## Messages and privacy

- Encrypted Matrix rooms use the Malta device’s own Matrix keys. The Delta Chat side uses encrypted one-to-one chats with the owner. Malta decrypts messages locally to forward them and stores queued Matrix messages in its private data directory.
- Malta forwards text and attachments up to 20 MiB, subject to server limits. Replies in either app stay attached to the original message when Malta has a saved link for it in that conversation. Older messages without a saved link receive replies as ordinary messages.
- Individual stickers forward in both directions. Malta sends image stickers to Matrix as `m.sticker` events and sends supported Matrix sticker images to Delta Chat as stickers. Matrix sticker files uploaded by Malta are encrypted in encrypted rooms.
- Reaction adds, changes, and removals sync in both directions for messages with saved bridge IDs. Chatmail supports one reaction per profile per message, so Delta Chat shows the latest active Matrix reaction. Removing it restores the previous active reaction, if any.
- Edits to message text and attachment captions sync in both directions for messages with saved bridge IDs. Only the original sender’s edit is applied.
- For a message sent from Delta Chat, use **Delete for everyone** to retract its Matrix copy. Chatmail also reports expirations to Malta as deletions. A Matrix redaction of a message forwarded to Delta Chat retracts the copy Malta sent. **Delete for me** in Delta Chat affects only that account. Each service controls deletion of messages that originated there.
- Delta Chat’s second tick follows a public Matrix read receipt. In a direct chat the receipt must come from the linked Matrix contact. In a room, a receipt from any other Matrix member counts. When the Delta Chat owner reads a forwarded Matrix message, Malta posts a public read receipt as the linked Matrix account. Malta uses Matrix room and main-timeline receipts. [Delta Chat read receipts](https://delta.chat/en/help#what-do-the-ticks-shown-beside-outgoing-messages-mean)
- Pending messages and sync cursors are saved between runs. Malta uses Matrix transaction IDs when retrying Delta-to-Matrix sends. A crash immediately after enqueueing a Matrix-to-Delta message can cause that message to be sent again after restart.
- Remote mailbox expiry follows the Chatmail relay’s pruning policy. `/close` removes the local profile for the conversation. Use `/leave` when you also want the Matrix account to leave the room.

## Run without a terminal

After pairing the main chat from the console, start Malta with the same configuration and token in daemon mode.

```sh
./target/release/malta --daemon malta.toml
```

Use the main Delta Chat conversation to manage the bridge in daemon mode. Point the service manager at the configuration used for Matrix sign-in and capture standard error for troubleshooting. A deployment using legacy token sign-in also needs `MALTA_MATRIX_TOKEN` in the service environment.

Keep the data directory between restarts. It contains Matrix credentials and encryption keys, Chatmail account databases, and the bridge’s owner binding, room mappings, sync cursors, and queued messages. Use one Malta process per data directory. On Unix, Malta requires an owner-only data directory. Stop the daemon before copying it for backup.

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| Malta cannot start the RPC server | Run `deltachat-rpc-server --version` in the same shell. Check the executable’s permissions, `PATH`, or `delta_rpc`. |
| Matrix authentication fails | Check the homeserver URL and whether the Malta device is still signed in on your Matrix account. For legacy token sign-in, check the token in the service environment. |
| Matrix sync times out | Message sync retries in the background with increasing delays. You can still use the terminal while the homeserver responds. Check the homeserver’s status if timeouts continue. |
| `/open @user:server` asks you to sign in | Stop Malta, run `--matrix-login` with the same Matrix account and configuration, and restart Malta. Then retry `/open`. |
| Encrypted Matrix messages are waiting for keys | [Verify the Malta device](usage.md#verify-the-malta-device) and try a fresh message. Use [Matrix key recovery](usage.md#recover-matrix-keys) to restore backed-up keys for older messages. |
| `/open @user:server` finds no DM | Use `/rooms` and `/open <room ID>` to select an existing joined room. |
| `/control` or `/invite` fails | Check Malta’s terminal output and verify the Chatmail relay hostname and its account registration support. Retry the command after correcting the issue. |
| A chat is stuck waiting for setup | Use `/chats` and `/invite <number>`. Open the invitation from the Delta Chat profile that paired with the main chat. |
| A Matrix room can be joined but not bridged | Check membership. For a direct chat Malta expects the Matrix account and its intended contact. Encrypted rooms also require the saved Malta device. |
| An attachment arrives as a text notice | Check the file size and the homeserver’s media access and upload limits. |
| An outgoing Delta Chat message stays at one tick | Turn on **Settings → Chats → Read Receipts** in Delta Chat and have the Matrix contact open the conversation with public read receipts enabled. Try with a new message after upgrading. |

To exercise the offline RPC round trip, profile persistence, and identity across multiple relay addresses, install the RPC server and run:

```sh
cargo test --locked -- --include-ignored --skip encrypted_dm_round_trip --skip matrix_device_verification_round_trip
```

For the Matrix integration tests, use a throwaway Synapse server with local users `bridge` and `peer`, both with the test password `malta-test`.

```sh
MALTA_TEST_HOMESERVER=http://127.0.0.1:8008 cargo test --locked encrypted_dm_round_trip -- --ignored
MALTA_TEST_HOMESERVER=http://127.0.0.1:8008 cargo test --locked matrix_device_verification_round_trip -- --ignored
```
