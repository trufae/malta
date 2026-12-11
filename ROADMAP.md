# Malta roadmap

Use the stable ID to refer to a task, for example [MALTA-001](#malta-001). Keep the ID when a task moves or its title changes.

Malta already forwards text, attachments, individual stickers, linked replies, reactions, text edits, and deletions of forwarded copies. It syncs public Matrix read receipts for the main timeline and supports encrypted Matrix rooms. [Current bridge behavior](doc/operations.md#messages-and-privacy)

## Everyday messaging

- [x] <a name="malta-001"></a> **MALTA-001 · Message edits.** Update a linked copy when its original text is edited in Matrix or Delta Chat.
- [ ] <a name="malta-002"></a> **MALTA-002 · Voice notes.** Preserve voice-note metadata and duration so recordings open as native voice messages where the receiving app supports them.
- [ ] <a name="malta-003"></a> **MALTA-003 · Rich text.** Preserve formatting such as emphasis, code, and links across the two message formats.
- [ ] <a name="malta-004"></a> **MALTA-004 · Mentions.** Map mentions when the same person can be identified on both sides and preserve the receiving app's notification behavior.
- [ ] <a name="malta-005"></a> **MALTA-005 · Inline custom emoji.** Preserve images and text equivalents for Matrix custom emoji embedded in messages.
- [ ] <a name="malta-006"></a> **MALTA-006 · Threads.** Carry over the Matrix thread root and reply relationships so threaded messages can be followed together from Delta Chat.
- [ ] <a name="malta-007"></a> **MALTA-007 · Typing indicators.** Check what Chatmail exposes for typing and relay short-lived indicators where both sides support them.
- [ ] <a name="malta-008"></a> **MALTA-008 · Thread read receipts.** Use thread-specific receipts to update read state on linked messages once threads have a Delta Chat representation.

## Conversation state

- [ ] <a name="malta-009"></a> **MALTA-009 · Message pins.** Mirror pin and unpin actions for linked messages, subject to the room's permissions.
- [ ] <a name="malta-010"></a> **MALTA-010 · Disappearing-message timers.** Define how chat timers and per-message expiry should appear on the Matrix side. Malta already retracts a linked Matrix copy when Chatmail reports expiry of a Delta Chat original.

## Interactive features

- [ ] <a name="malta-011"></a> **MALTA-011 · Calls.** Determine how to bridge voice and video invitations, call state, and joining across Matrix and Delta Chat.
- [ ] <a name="malta-012"></a> **MALTA-012 · Polls.** Evaluate how to share poll questions, votes, and results between Matrix polls and Delta Chat.
- [ ] <a name="malta-013"></a> **MALTA-013 · Live locations.** Map live location updates and the end of a sharing session where both sides support them.
- [ ] <a name="malta-014"></a> **MALTA-014 · Webxdc app state.** Explore how Matrix participants could open a shared Webxdc app and exchange its state updates.
- [ ] <a name="malta-015"></a> **MALTA-015 · Sticker-pack libraries.** Explore sharing or importing whole sticker packs across platforms. Individual stickers already forward in both directions.

## Room coverage

- [ ] <a name="malta-016"></a> **MALTA-016 · History import.** Let the owner import older Matrix messages when opening a bridge and link them for replies and other message actions.
- [ ] <a name="malta-017"></a> **MALTA-017 · Room membership.** Define how Matrix members could participate as distinct people in a Delta Chat conversation. Today each bridged room appears as a one-to-one chat with the bridge owner.
- [ ] <a name="malta-018"></a> **MALTA-018 · Room roles.** Define how moderator and administrator permissions would map once the bridge supports shared membership.
