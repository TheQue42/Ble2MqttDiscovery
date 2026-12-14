# Changes

All changes below were made in one review session. None of the code changes
have been run yet: the machine they were written on has no Python
interpreter. Test on one node before rolling out with `syncNodes.sh` and
`syncRestart.sh`.

## Ownership and handoff between nodes

### Other phones were skipped (`PublishDeviceAvailability`)
Two `return` statements inside the loop over phones are now `continue`.

**Why:** when one phone was owned by another node, the node stopped there and
never processed the phones after it in the list.

### Handoff when a node loses sight of a phone (`mqtt_on_message`)
When another node publishes `/presence {"location": null}`:
- The release is always recorded, so the node no longer believes the old
  owner still holds the phone.
- If this node has seen the phone within `awayTimeout`, it sets the state to
  `home` and claims the phone by publishing both `/state` and `/presence`.

**Why:** the releasing node waits 2 s and only publishes `not_home` if nobody
has claimed `/presence` by then. Before, the node that still saw the phone
published only `/state home` (or nothing), so the releasing node never saw a
claim, published `not_home` last, and HA showed `not_home`. The check also
used the node's own `state`, which a non-owner never updates, so the claim
often never happened.

### 3 dB RSSI margin for takeover (new setting `takeoverRssiMargin`, default 3)
A node only takes ownership if its RSSI is at least 3 dB stronger than the
current owner's.

**Why:** before, any difference was enough. RSSI varies by several dB, so two
nodes that both saw a phone kept stealing it from each other.

### Takeover from a silent owner (new internal `ownerStaleTimeout`)
A node only forces a takeover after the owner has been silent for
2.5 × `publishInterval` (150 s by default). Silence is measured with the
receiving node's own clock (`receivedAt`, stored when `/presence` arrives).

**Why:** the owner republishes every 60–70 s (60 s interval, checked every
10 s), but others took over after 60 s, so takeovers fired all the time. The
old check also compared the owner's clock with the local clock, so it depended
on the nodes' clocks being in sync.

### Phones stuck at `home` when the owner dies
Two new mechanisms release a dead owner's phones:
- Every node subscribes to the other nodes' status topics
  (`homeassistant/device_tracker/BleTracker/+/state`). When a node's last-will
  `offline` arrives, its phones are released (`releaseOwner()`).
- If the owner has been silent for 150 s and this node doesn't see the phone
  either, the node releases it and publishes `not_home`.

**Why:** before, nodes that didn't see the phone did nothing ("owned by X,
don't touch"). If the owner crashed and the phone then left, HA showed `home`
forever.

The node's `online` status is now published retained.
**Why:** otherwise a retained `offline` from an earlier crash stayed on the
topic after the node came back, and other nodes would wrongly release its
phones.

## Timing

### `awayTimeout` was ignored (`validateConfiguration`)
The scaling line read `publishInterval` instead of `awayTimeout`, so the away
timeout was always 60 s. It now uses the configured value (default 120 s).
`ble_tracker.json` sets `"awayTimeout" : 60` to keep the previous behaviour.

### Retained messages expired before they were refreshed
- Away states are republished every 3 × `publishInterval` (180 s), was 4 × (240 s).
- Retained state/presence messages expire after 4 × `publishInterval` (240 s),
  was 3 × (180 s).

**Why:** away states were republished after they expired, so HA could find an
empty topic after a restart and show the phone as `unknown`.

## MQTT connection

### Exit when MQTT can't connect (`mqttInit`, `mqtt_on_connect`)
The process exits with code 1 when:
- `connect()` fails (DNS, connection refused, TLS or certificate error),
- the broker refuses the connection (bad credentials, not authorized), also on
  a later reconnect,
- the broker doesn't answer within `mqttConnectTimeout` (new setting, default
  15 s). This replaces the fixed `sleep(2)`.

**Why:** the old `exit(1)` ran in paho's network thread and only ended that
thread. The scanner kept running with MQTT dead, and systemd never noticed.
`os._exit(1)` ends the whole process.

### MQTT password from the environment (`MQTT_PASS`)
If the environment variable `MQTT_PASS` is set, it overrides `mqtt_pass` from
the config, and the log says "Using MQTT password from environment". systemd
sets it from `pass_env` (see "Service file" below).

**Why:** with the password outside the config, the config can be tracked in
git.

### Node-level messages sent once, not once per phone (`publishMqttDeviceConfig`)
The sync subscription, the `online` status and the sync request moved out of
the per-phone loop. The function was split into `publishDiscoveryConfigs()`
and `publishNodeLevelTopics()`.

**Why:** with N phones, every other node got N sync requests and did N forced
publish rounds.

### TLS CA certificates are auto-detected (`createTlsContext`)
The CA bundle is chosen automatically, in this order:
1. `ca_cert` from the config, if set (optional override, e.g. a private CA)
2. the first existing system bundle: `/etc/ssl/ca-bundle.pem` (openSUSE),
   `/etc/ssl/certs/ca-certificates.crt` (Debian, Raspberry Pi OS, Ubuntu,
   Arch), `/etc/pki/tls/certs/ca-bundle.crt` (Fedora, RHEL),
   `/etc/ssl/cert.pem` (Alpine)
3. OpenSSL's default locations

If nothing works, the program exits with code 1. The wrong
`capath="/etc/ssl"` is gone.

**Why:** openSUSE (vimes) and Raspberry Pi OS keep their CA bundles in
different places, which needed separate configs.

## Shutdown

### No more flicker on restart (`timeToTerminate`)
On shutdown the node only releases the phones it owns (`/presence` = null)
and no longer publishes `not_home`. Other nodes:
- claim the phone right away if they see it;
- otherwise wait `awayTimeout` (`releasedAt`) before publishing `not_home`,
  which gives a restarting node time to reclaim it. A claim cancels the wait.

**Why:** HA saw `home → not_home → home` on every restart and deploy, which
can trigger automations such as "everyone left".

### Shutdown messages are delivered, and cleanup runs once
- Shutdown waits up to 2 s per message (`wait_for_publish`), publishes
  `offline` itself (a clean disconnect suppresses the last will), then
  disconnects.
- A `ShutdownDone` flag stops cleanup from running twice (signal handler and
  `atexit`).
- Cleanup no longer calls `sys.exit(0)`. The signal handler still exits with
  0. A scanner crash now exits with an error code, so systemd restarts it.
- If the node never connected (bad config, `--fixRetained`), cleanup does
  nothing.

**Why:** messages were queued and the process exited before they were sent.

## Home Assistant restarts
- The status handler now declares `global HaRunningState`, so the value
  actually updates.
- When HA publishes a fresh (non-retained) `online`, the node resends the
  discovery configs and a forced publish of the states it owns.
- A retained `online` (delivered on every connect) is ignored.

**Why:** HA recommends resending discovery on its birth message. The retained
check stops a freshly started node from publishing `not_home` for phones it
hasn't scanned yet.

## Threading rework: in `ble_tracker_asyncio.py`, NOT applied

This rework is kept in a separate file, `ble_tracker_asyncio.py`: a copy of
`ble_tracker.py` with the changes below on top. `ble_tracker.py` itself does
**not** contain it. It also lacks the later changes to `ble_tracker.py`
(`MQTT_PASS`). To use it, test it on one node, then copy it over
`ble_tracker.py`.

- paho's network thread only receives messages: `mqtt_on_message` hands
  each one to the asyncio loop (`call_soon_threadsafe` into `MqttQueue`).
- A `mqttMessageHandler` task processes them in order with
  `handleMqttMessage` (the old `mqtt_on_message` logic), in the loop.
- The `asyncio.run(...)` calls in the message handler are gone. Sync requests
  and HA restarts start a forced publish round as a separate task (`spawn`),
  so message handling continues while the round runs.
- `publishRound()` takes `PublishRoundLock`, so a periodic round, a sync
  request and an HA restart never interleave. The "Better data" claim skips
  the lock on purpose: it must reach the releasing node within 2 s, and it has
  no await points.
- MQTT is connected from inside the running loop (`runTracker`, async
  `mqttInit`), so every message has a loop to go to. The CONNACK wait runs in
  a worker thread (`asyncio.to_thread`).
- Blocking sleeps removed: the 2 s claim wait and the 5 s startup delay are
  `await asyncio.sleep()`. The BLE callback no longer sleeps or prints twice.

**Why:** paho's thread changed the same device data as the main loop without
locks, and started a second event loop. The blocking 2 s wait froze BLE
scanning, and when it ran from the message handler it blocked the very
message (the claim) it was waiting for.

## Configuration and command line
- `validateConfiguration()` now returns 0 on success. On failure `main` exits
  with code 1 instead of crashing later.
- Every entry under `uuids` must have a `"name"`.
- The config dump printed for a missing setting hides `mqtt_pass`.
- `--port` / `-p` now overrides `mqtt_port` (it was parsed and ignored).
- `lastPublishTime()`: removed an assignment that had no effect, and the
  misleading docstring.

## Configuration file: one shared `ble_tracker.json`
`ble_tracker.json` is now the real config for all five nodes (vimes, gizmo,
igor, nobby, tiffany), merged from the configs downloaded from them. They only
differed in `log_level` and `ca_cert`.
- `log_level` 1 on all nodes (some ran at 2 before, via `-v`).
- `awayTimeout` 60.
- No `mqtt_pass` (it comes from `pass_env`) and no `ca_cert` (auto-detected).

Removed: the example configs `ble_local.json` and the old `ble_tracker.json`,
`ble_tracker_rpi.json` (outdated: it had a different UUID for Rebecca's
phone), and the per-node configs.

**Why:** one file to maintain, safe to track in git because it holds no
password.

## Service file: one `BleTracker.service` for all nodes
- `RestartSec=30`. **Why:** with the default 0.1 s, a connection that fails
  instantly hits systemd's start limit (5 starts in 10 s) and the service
  stops restarting.
- `EnvironmentFile=-/root/repos/Ble2MqttDiscovery/pass_env` sets `MQTT_PASS`.
  The `-` makes the file optional: a node without it still starts, but then
  has no password, since the config doesn't hold one.
- `-v` removed from `ExecStart`: the log level comes from the config.
- The per-node service files were removed; they only differed in `-v`.

### `pass_env`
One line, `MQTT_PASS=<password>`, the same password on all nodes. It lives in
the repo folder, mode `600`. `.gitignore` has `pass_env*`, so it is never
committed. `syncNodes.sh` copies it to the nodes along with the rest of the
folder.

## Logging under systemd (`logPrint`, `loggingToJournal`)
When the output goes to the systemd journal, `logPrint` leaves out its own
time and host-name prefix. The check compares `JOURNAL_STREAM` (set by
systemd) with stderr, once at startup (`JournalLogging`). In a terminal, or
with output piped or redirected, the prefix stays.

**Why:** the journal already adds the time and host name to every line, so
`journalctl -u BleTracker` showed them twice. The journal shows seconds by
default: use `journalctl -u BleTracker -o short-precise` for microseconds.

## Deployment scripts
Deployment is now done with rsync instead of `git pull` on the nodes:
- `syncNodes.sh` (runs on your machine) copies the repo folder with
  `rsync -av` to `repos/Ble2MqttDiscovery/` on the nodes, as root. `py3/` is
  excluded; `pass_env` and `.git` are included. vimes is skipped when the
  script runs on vimes itself.
  - By default it is a dry run (`rsync -n`): it only shows what would change.
    `./syncNodes.sh -force` really copies. Further arguments are passed to rsync.
- `syncRestart.sh` (runs on a node, in the repo folder) installs
  `BleTracker.service` and copies `ble_tracker.json` to
  `/etc/ble_tracker.json`, then restarts the tracker and shows its status.
  It replaces `updateToLatest.sh` (which ran `git clean` and `git pull`).
- `venv.sh` no longer installs the obsolete `asyncio` package from PyPI.

## New settings (all optional)

| Setting | Default | Meaning |
|---|---|---|
| `takeoverRssiMargin` | 3 | dB stronger than the owner before taking over |
| `mqttConnectTimeout` | 15 | Seconds to wait for the broker's answer at startup |
| `ca_cert` | empty | Empty means auto-detect the system CA bundle |

## Deployment notes
1. Check that the broker accepts the password in `pass_env`: vimes used to
   have a different password from the other four nodes. The new config has
   no password, so with a wrong `pass_env` the broker refuses every node, and
   they retry every 30 s.
2. Run `./syncNodes.sh` to see what would be copied, then
   `./syncNodes.sh -force` to copy.
3. On each node: `cd repos/Ble2MqttDiscovery && ./syncRestart.sh`.
4. Check the log for "Using MQTT password from environment":
   `journalctl -u BleTracker -n 50`.

## Still open
- Intervals use wall-clock time, so the daylight-saving change disturbs them
  for an hour (use `time.monotonic()`).
- No RSSI smoothing; takeovers compare single readings.
- In `ble_tracker.py`, the MQTT thread and the asyncio loop share data without
  locks, and blocking `sleep()` calls freeze the loop. A fix exists in
  `ble_tracker_asyncio.py` (see above), not yet applied.
- `--fixRetained` has no TLS or credentials, and ignores `MQTT_PASS`.
- Topic names come straight from phone names (å/ä/ö, possible collisions).
- No `device` block in the discovery payload.
- The BLE callback's catch-all prints errors twice and sleeps.
- After a crash, restart (30 s) plus startup (~25 s) is close to the 60 s
  release wait.
- The bad-JSON error message prints the whole config file.
- `syncNodes.sh` uses rsync without `--delete`, so files removed from the
  repo stay on the nodes.
- `syncRestart.sh` has no `#!` line and doesn't stop on errors (no `set -e`).
- `venv.sh` doesn't pin versions; no `requirements.txt`.
- Service: `After=network-online.target bluetooth.service`, probably doesn't
  need root.
