# Deploying `whatsapp-daemon`

The daemon owns one WhatsApp linked device, listens for allowlisted groups,
downloads media as it arrives, and writes into the local pipeline DB.

Set the repo root once if you cloned somewhere other than `~/wa-agent-pipeline`:

```sh
export WA_AGENT_PIPELINE_HOME="${WA_AGENT_PIPELINE_HOME:-$HOME/wa-agent-pipeline}"
```

Files it owns:
- `$WA_AGENT_PIPELINE_HOME/whatsapp-daemon/bin/whatsapp-daemon` — the binary
- `$WA_AGENT_PIPELINE_HOME/whatsapp-daemon/auth.db` — whatsmeow auth, created at first pair
- `$WA_AGENT_PIPELINE_HOME/whatsapp-daemon/control.sock` — backfill and change-subscription Unix socket
- `$WA_AGENT_PIPELINE_HOME/whatsapp-daemon/daemon.log` — connection / error log
- `$WA_AGENT_PIPELINE_HOME/whatsapp-daemon/health.json` — status snapshot
- `$WA_AGENT_PIPELINE_HOME/db/wa_pipeline.db` — message store
- `$WA_AGENT_PIPELINE_HOME/media-cache/<jid>/<msg_id>.<ext>` — copied media

## 1. Build

Build with Go 1.26 or later. The daemon uses pure-Go `modernc.org/sqlite` with
built-in FTS5 for both stores. A C toolchain and SQLite headers are unnecessary.

```sh
cd "$WA_AGENT_PIPELINE_HOME/whatsapp-daemon"
CGO_ENABLED=0 go build -o bin/whatsapp-daemon ./cmd/whatsapp-daemon
```

`./bin/whatsapp-daemon help` lists the commands, including `pair`, `serve`,
`backfill`, `unseen`, `cron-check`, and `watch`.

## 2. Pair

```sh
"$WA_AGENT_PIPELINE_HOME/whatsapp-daemon/bin/whatsapp-daemon" pair
```

Scan the QR from WhatsApp → Settings → Linked Devices → Link a Device. If
`auth.db` already has a registered device, `pair` exits without changing it.

## 3. Install as a long-running service

This section is the **macOS launchd** path. On Linux, write an equivalent
systemd user unit that runs `whatsapp-daemon serve` with `Restart=on-failure`
and `WA_AGENT_PIPELINE_HOME` set in `Environment=`; the rest of this guide
applies the same way.

The plist committed in `deploy/launchd/com.openclaw.whatsapp-daemon.plist.example`
is a template. Launchd does not expand shell variables in `ProgramArguments`,
so instantiate it locally before loading:

```sh
python3 - <<'PY'
import os
from pathlib import Path

root = Path(os.environ.get("WA_AGENT_PIPELINE_HOME") or "~/wa-agent-pipeline").expanduser().resolve()
src = root / "deploy/launchd/com.openclaw.whatsapp-daemon.plist.example"
dst = Path.home() / "Library/LaunchAgents/com.openclaw.whatsapp-daemon.plist"
dst.parent.mkdir(parents=True, exist_ok=True)
dst.write_text(src.read_text().replace("__WA_AGENT_PIPELINE_HOME__", str(root)))
PY
launchctl load "$HOME/Library/LaunchAgents/com.openclaw.whatsapp-daemon.plist"
```

The service runs `whatsapp-daemon serve`, restarts on crash, and starts at
login. To stop:

```sh
launchctl unload "$HOME/Library/LaunchAgents/com.openclaw.whatsapp-daemon.plist"
```

## 4. Verify

After about a minute:

```sh
cat "$WA_AGENT_PIPELINE_HOME/whatsapp-daemon/health.json"
tail -n 50 "$WA_AGENT_PIPELINE_HOME/whatsapp-daemon/daemon.log"
"$WA_AGENT_PIPELINE_HOME/whatsapp-daemon/bin/whatsapp-daemon" unseen --tenant family --format json --no-advance
```

Expect `connected: true`, `logged_in: true`, `ipc_listening: true`, and no
message bodies in logs. If WhatsApp reports a permanent disconnect such as a
replaced stream, the daemon writes `connected: false` and `logged_in: false`
before exiting so launchd can restart it instead of leaving stale IPC online.

## Backfill

`whatsapp-daemon backfill` talks to the running `serve` daemon over
`$WA_AGENT_PIPELINE_HOME/whatsapp-daemon/control.sock`; the daemon uses its
existing whatsmeow connection to request older messages for an allowlisted chat.

```sh
cd "$WA_AGENT_PIPELINE_HOME/whatsapp-daemon"
./bin/whatsapp-daemon backfill --chat '<group-jid>@g.us' --tenant family --limit 50
```

Flags:

- `--chat <jid>`: required, must be in `config/whatsapp_groups.json`
- `--tenant <name>`: optional ownership check for the chat JID
- `--before <ts>`: optional anchor ceiling; unix seconds, RFC3339, or `YYYY-MM-DD`
- `--anchor-msg-id <id>`: optional exact local anchor message ID
- `--limit N`: optional; capped at 50 by the daemon
- `--control-socket <path>`: optional; defaults under `$WA_AGENT_PIPELINE_HOME`

Returned messages go through the same allowlist, idempotent upsert, and atomic
media write path as live ingestion. Old WhatsApp media URLs may already be
expired; those rows are kept with `media_hydration_status='failed: expired'`.

## Reading unseen messages

The examples below use `family-school`. Add it to `tenants` on an allowlisted
chat, or substitute a tenant you already configured, such as `family` from
the example allowlist.

Use `unseen --tenant family-school` for Markdown. When older messages are
available for a chat, `### Recent context` appears before `### New messages`.
Replies with captured quotes show an inline `(replying to: "...")` snippet.
Markdown stdout is empty when there are no unseen messages.

Use `unseen --tenant family-school --format json` for one JSON object with
`cutoff`, `count`, and `chats`. Each chat separates `recentContext` from
`messages`. Message objects carry `fromMe`, cleaned `quotedText`, media
metadata and extracted text, and both Unix seconds and a local
`YYYY-MM-DD HH:MM:SS` timestamp. An empty result still has `"chats":[]`.
Use `--no-advance` for verification reads that leave the cursor and media
markers untouched.

## Agent cron

An OpenClaw cron prompt can use the wrapper directly:

```sh
"${WA_AGENT_PIPELINE_HOME:-$HOME/wa-agent-pipeline}/whatsapp-daemon/bin/whatsapp-daemon" cron-check --tenant family-school
```

The agent should open action-relevant `→ file:` paths with its multimodal read
tool, then cache a short interpretation:

```sh
python3 - <<'PY'
import os, sqlite3
from pathlib import Path

root = Path(os.environ.get("WA_AGENT_PIPELINE_HOME") or "~/wa-agent-pipeline").expanduser()
con = sqlite3.connect(root / "db/wa_pipeline.db")
con.execute(
    "update whatsapp_messages set media_extracted_text=?, media_extracted_by=? where id=?",
    ("<brief summary>", "<agent-name>", "<message id from unseen output>"),
)
con.commit()
PY
```

## Event-driven jobs

Run `whatsapp-daemon watch --tenant <name> [--debounce 180s] [--max-wait 600s]`
against the running daemon. The CLI reconnects after a disconnect and emits
newline-delimited JSON batches of changed chats. It emits after 180 seconds of
quiet by default, or 600 seconds after the first change if updates continue.

In OpenClaw, configure `schedule.kind: "stream"` with the watch command as
argv. This example shows the `schedule` portion of the job:

```json
{
  "kind": "stream",
  "command": ["/path/to/wa-agent-pipeline/whatsapp-daemon/bin/whatsapp-daemon", "watch", "--tenant", "family-school"],
  "mode": "match",
  "match": "^\\{\"event\":\"batch\""
}
```

Have the job run `unseen` for the same tenant when a batch arrives. Keep a
periodic catch-up read if you need to cover changes during disconnects.

Custom clients can connect to `whatsapp-daemon/control.sock` and send the
following request with a trailing newline:

```json
{"op":"watch_tenant","tenant":"family-school"}
```

The socket replies with a `ready` event containing the tenant's chat JIDs, then
`changed` events as newline-delimited JSON on the same connection. These
events carry chat JIDs. Read message content through `unseen`.

## Maintenance

Each chat can optionally set `excluded_senders` to an array of authenticated
WhatsApp sender JIDs. `unseen` and `cron-check` omit those senders before emitting
text or media references to an agent. List both the verified phone-number JID
(`447700900100@s.whatsapp.net`) and LID (`100000000000001@lid`) when both are known;
device-qualified forms are matched through the SDK's `ToNonAD` identity. Names,
message wording and quotations are never used for matching. Invalid configured
identities fail the read instead of silently removing the guard.

This is a per-chat agent-read filter. Raw archive rows and incoming parent
messages are preserved. Other chats and tenant ownership are unchanged. The
short-lived reader loads configuration on each invocation, so activating this
filter needs no daemon or OpenClaw restart. Keep a backup of the prior binary
and configuration when deploying a reader update.

- **Re-link** if WhatsApp invalidates the device: rerun `pair`.
- **Adjust the allowlist** in `$WA_AGENT_PIPELINE_HOME/config/whatsapp_groups.json`,
  then send `SIGHUP` to the daemon or wait for the file watcher.
- **Historical media** is best-effort and depends on phone-side retention.

## Rollback

Unload the launchd agent, keep the DB/media cache, and point your cron prompt
away from `whatsapp-daemon cron-check`. The daemon's inserts are idempotent,
so stopping it does not delete data.
