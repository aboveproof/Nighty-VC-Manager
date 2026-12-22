<div align="center">

# Nighty VC Manager

Voice controls, session tracking, automation, slash commands, and multi-account connections for Nighty.

[![Version](https://img.shields.io/badge/version-5.3.3-5865F2?style=flat-square)](./VCManager.py)
[![NightyScript](https://img.shields.io/badge/NightyScript-5.1-111827?style=flat-square)](https://github.com/aboveproof/nighty-docs)
[![Python](https://img.shields.io/badge/Python-3.14-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![License](https://img.shields.io/badge/license-MIT-22c55e?style=flat-square)](https://github.com/aboveproof/Nighty-VC-Manager/blob/main/LICENSE)

</div>

## About

Nighty VC Manager adds a native-themed voice dashboard to Nighty and a `/vc` slash-command group to Discord. The script tracks voice connections opened through VC Manager while keeping regular Discord calls separate from the dashboard.

You control your primary Nighty account and optional secondary accounts from one tab. VC Manager records session history, resolves cached and uncached participants, edits voice-channel status, runs reconnect and anti-move automation, and works across desktop, browser, and mobile screens.

> [!WARNING]
> Nighty is a Discord selfbot. Selfbots and user-account automation can violate Discord's Terms of Service and put accounts at risk. This project is unaffiliated with Discord or Nighty. You assume responsibility for your usage.

## Changelog (v5.3.3)

### Voice Time Tracking
- Fixed voice time being lost or saved under the wrong channel when switching channels in the same server from VC Manager, when **Lock Channel** pulls you back, and when `/vc load` moves you out of a call.

<details>
<summary><strong>Previous Release: v5.3.2</strong></summary>

### Token Safety, TLS Alignment & Gateway Stability
- Locked **Client Platform** after adding an account (read-only badge in **Account Destination**, removed live platform switching from the **Managed Accounts `⋮`** menu) so live tokens are not revoked by mid-session OS switches.
- Aligned all REST (`build_discord_rest_headers`) and Gateway WebSocket upgrade headers with the live Chrome `web` profile matching `curl_cffi` Chrome TLS, stripped mismatched `Discord-Android/278014;RNA` and `googleRelease` fields from `vr` and `mobile`, and omitted `Origin` on same-origin `GET` requests.
- Fixed `_CurlWSAdapter` to reassemble multi-frame `CONT` WebSocket payloads (>64 KB `READY` frames) and extract close codes from exceptions.
- Added a per-token `IDENTIFY` sliding-window circuit breaker (max 4 `op 2` sign-ins in 5 minutes), unauthenticated-drop backoff (`Sign-in paused` after 4 drops), true exponential backoff (`max(retry_delay, exp_delay)`), clean `code 1000` + `2.0s` teardown on `force_reconnect()`, and `code 4000` session preservation on script reload.
- Persisted `client_launch_id` per account across verification, gateway sessions, and restarts, and fixed `nk_bulk_import` passing `platform` and `client_launch_id` into `GatewayVoiceClient`.
- Hardened `_normalise_gateway_base`, Windows clipboard privacy flags (`ExcludeClipboardContentFromMonitorProcessing = 1`, `CanUploadToCloudClipboard = 0`, reload-safe `threading.Timer` auto-clear), CSV export escaping (`\r`, `\n`, `|`, `%`), and tightened the **Automation & Settings** 7-tab bar and Pacing input labels.

</details>

<details>
<summary><strong>Previous Release: v5.3.1</strong></summary>

### Gateway WebSocket TLS Spoofing & Web Default
- Routed alt Gateway WebSockets (`start_gateway`) through `curl_cffi` `AsyncSession.ws_connect` via `_CurlWSAdapter` so REST and Gateway share the exact same Chrome TLS fingerprint (with automatic fallback to `aiohttp`).
- Changed the default platform in **Add Account** and **Bulk Import** from **Desktop** to **Web** so browser-copied tokens match the Chrome client type that issued them.

</details>

<details>
<summary><strong>Previous Release: v5.3.0</strong></summary>

### New Features
- **Auto-View Stream (`Automation & Settings -> Pacing & View`)**: Added a toggle and optional Target User ID (leave blank for any active streamer) so connected alt accounts join matching Go Live streams when someone starts streaming or when an alt enters a channel with an active stream.
- **Configurable Pacing & Reconnect (`Automation & Settings -> Pacing & View`)**: Added saved controls for Join Stagger Min/Max (`0.2s` to `30s`), Anti-Move Snap Delay (`0.6s` to `30s`), and Gateway Reconnect Base Delay (`1s` to `60s`) across primary and alt accounts.
- **Channel Soundboard Trigger (`Automation & Settings -> Soundboard` & `/vc sound`)**: Loads the active server's soundboard via `/api/v9/guilds/{guild_id}/soundboard-sounds` and plays sounds via `/api/v9/channels/{channel_id}/send-soundboard-sound` using `curl_cffi` TLS spoofing, with `429` cooldown tracking and a `1.5s` playback guard.
- **7-Day Analytics & History Export (`Voice Status -> Analytics`)**: Added a **7-Day Activity** bar chart alongside the 24-hour chart, plus **Export CSV** and **Export JSON** buttons that save timestamped exports in `scripts/json/` with CSV formula-injection neutralization and `0600` POSIX permissions.

### Fixes & Hardening
- Fixed **Update Now** popup feedback to push async completion status over `nk_send` instead of reading a dropped `nk.call` return value, and added `expected_version` and semver validation before replacing the file.
- Prevented Auto-View Stream from thrashing between streamers on voice-state updates (kept current watched stream when target is blank, added `2.5s` per-account cooldown, and triggered Auto-View after `READY_SUPPLEMENTAL`).
- Cleared stale soundboard dropdown IDs on server switches, wrapped the Pacing row for narrow mobile screens, and added `math.isfinite` clamping on startup pacing loads.
- Sanitized remote soundboard names and raw input in `/vc sound` markdown replies and wired `pacing_reconnect_base` into the primary reconnect loop.

</details>

<details>
<summary><strong>Previous Release: v5.2.1</strong></summary>

### 1-Click Script Updater
- Added an **Update Now** button inside the **Update Available** popup alongside **Open GitHub** and **Dismiss**.
- Added active script file detection inside Nighty's `scripts` folder (works even when renamed, such as `Untitled_1.py`).
- Added UTF-8, repository marker, version, and Python `compile()` syntax validation before replacing the file, with an automatic `.py.bak` backup in `scripts/json/` and an atomic `.tmp` swap.

</details>

<details>
<summary><strong>Previous Release: v5.2.0</strong></summary>

### TLS Spoofing, Client Identity & VR Platform
- Added `curl_cffi` Chrome TLS impersonation and persistent per-account cookie jars (`__dcfduid` / `__sdcfduid`) across alt REST requests (`verify_discord_token`, `_api_get`, `_channel_access_error`) and primary voice-channel status updates, with fallback to generic `"chrome"` and `aiohttp`.
- Added live Discord client identity syncing from Nighty's `bot.http` (`User-Agent`, Chrome version, `client_build_number`, and TLS target) so alt profiles stay current instead of relying on stale hardcoded versions.
- Switched REST and Gateway connections to official Discord user-client `v9` endpoints (`/api/v9/`, `/?v=9&encoding=json`) with `capabilities: 30717`, `client_state`, per-account `client_launch_id`, and platform-matched `Sec-CH-UA*`, `Sec-Fetch-*`, `Origin`, `Referer`, and `X-Discord-Timezone` headers.
- Added **VR** (`Discord VR` on Meta Quest / Android) to **Add Account**, **Account Destination**, and the **Managed Accounts** `⋮` platform menu.
- Added cumulative `1.0s–2.0s` staggered delays to **Join All** and `/vc alts join_all`, plus `1.0s` pacing and `429` `Retry-After` handling on **Check All** and **Bulk Import**.

### Reliability & Security Fixes
- Added missing `Optional` import for `/vc alts` type annotations.
- Added a shared `bulk_action_busy` lock and `1.0s` cooldown across UI and slash bulk account actions.
- Prevented `start_gateway()` from resurrecting closed clients, closed `tls_session` and cancelled `_stream_ping_task` on hot-reload, and preserved undecryptable Windows DPAPI blobs on disk instead of wiping them on save.
- Enforced `is_valid_snowflake()` in `fetch_voice_channels()`, added `allow_redirects=False` to update checks, and removed remaining `-ly` adverbs from user-facing error strings.

</details>

<details>
<summary><strong>Previous Release: v5.1.0</strong></summary>

### Alt Stream Viewing
- Added Discord Gateway stream-watching support (`op 20` `STREAM_WATCH`, `op 21` `STREAM_PING` keepalive, and `op 19` `STREAM_DELETE`) so connected alt accounts can view active Go Live streams in their voice channel.
- Added hover **View** / **Stop** toggles for active streamers in **Channel Participants** and an **Alts View** / **Stop Alts** button inside participant profile popups for desktop and mobile.
- Added per-account **View Stream** and **Stop Viewing Stream** actions in the **Managed Accounts** `⋮` menu, plus a live `Viewing <streamer>` status line under each account's destination.
- Added `/vc alts watch [target]` and `/vc alts unwatch` slash actions to control stream viewing from Discord.
- Added per-account stream locks, click cooldowns, ASCII snowflake validation, markdown sanitization, and automatic stream-state cleanup on `STREAM_DELETE`, disconnects, channel moves, and server/channel removals.

</details>

<details>
<summary><strong>Previous Release: v5.0.0</strong></summary>

### NightyKit UI Rework
- Replaced CUI with **NightyKit** (`rzxu`) across 9 native theme-synced Nighty cards (`VC Manager`, `Channel Participants`, `Voice Status`, `Channel Status`, `Voice Controls`, `Automation & Settings`, `Multi-Token Accounts`, `Account Destination`, and `Managed Accounts`) and 5 Shadow-DOM popups.
- Added theme-synced Top-Layer custom dropdowns (`popover="manual"`) with server icons on the left, inline search, account avatars, and live presence status dots.
- Locked desktop card widths (`364px` left column, `256px` Voice Status) with zero hover or toggle width shifts.
- Added responsive layout rules for mobile phones, tablets, and split-screen browsers: single-column stacking below `900px`, viewport-clamped cards, locked horizontal scroll on mobile, `16px` iOS anti-zoom inputs, touch-safe hover resets, soft-keyboard dropdown guards, and guarded context-menu scrolling.
- Moved **Mirror Primary Voice Controls to Alts** into **Multi-Token Accounts -> Bulk Controls**.
- Added `NK.broadcast`, `NK.lastState`, read-only JSON cache reads, instant cached server and account switching, optimistic toggles with failure rollback, and instant participant profile popups with background REST hydration.
- Rewrote visible UI labels, placeholders, empty states, and toasts using Stop Slop prose rules.

### Discord Gateway & Multi-Account Reliability
- Added `READY_SUPPLEMENTAL` voice-state ingestion and primary client voice-cache fallback so already-connected alt accounts no longer loop in voice-reconnect retries.
- Preserved resumable voice state across Gateway `RESUMED` events.
- Added post-loop `aiohttp` WebSocket close-code handling (`4004` terminal token rejection, `4008` 5-minute backoff, `4001–4009` session reset).
- Guarded `VOICE_STATE_UPDATE` leave events across servers so cross-server moves do not wipe active voice state or abort `join_vc()`.
- Defaulted omitted `self_stream` flags to `False` in `READY_SUPPLEMENTAL` and `VOICE_STATE_UPDATE`.
- Updated `join_vc()` fast path to apply differing mute, deafen, stream, and camera states, and finalized voice sessions in `leave_vc()` even when the socket is closed.
- Fixed `gateway_watchdog` to respect per-account Channel Lock, fixed cross-server primary switching session tracking, cached voice-channel status updates, and guarded `nk_dest_refresh` against stale-account races.
- Wrapped `vc_manager_data.json` writes in atomic `update_data()` under `file_lock`.

### Security Hardening
- Encrypted stored alt tokens at rest on Windows with Win32 DPAPI (`CryptProtectData` / `CryptUnprotectData`), migrating existing plaintext token files on the next save.
- Excluded copied tokens from Windows Clipboard History (`Win+V`) and Cloud Sync, with a 25-second auto-clear timer.
- Scoped NightyKit RPC handlers per card and cleaned up popup callbacks on close and hot-reload.
- Enforced numeric Discord snowflake validation on REST paths, watchlist entries, follow targets, and presets.
- Hardened `safe_discord_asset_url()` and profile effect URL checks against backslash and userinfo URL parser differentials.
- Disabled HTTP redirects on authenticated Discord REST requests, capped update-check reads at `8 KB`, capped bulk imports at `50` tokens per batch and `100` accounts total, and bounded session and participant caches.

</details>

## Features

### Voice Connection
- Search servers by name or ID with server icons, select a voice channel, or paste a channel ID or `discord.com/channels/...` URL.
- Click **Join Voice** or **Load Full** (connects with mute, deafen, stream, and camera on).
- View active server, channel, one-click copyable channel ID, live session clock, auto-leave countdown, and total tracked time in **Voice Status**.
- Set or clear the voice-channel status from **Channel Status**.

### Voice Controls
- 4-column control strip (2x2 on narrow viewports) for **Mute**, **Deafen**, **Stream**, and **Camera** with instant feedback and automatic rollback if Discord rejects an update.
- **Mirror Primary Voice Controls to Alts** switch under **Multi-Token Accounts -> Bulk Controls**.
- Explicit `enable` and `disable` choices in slash commands.

The stream and camera toggles update Discord voice-state flags. Media transmission depends on Discord and your Nighty build.

### Channel Participants & Popups
- Loads cached guild members and uncached `_voice_states` entries on tab open.
- Live search, pagination, active voice flags (`Mute`, `S-Mute`, `Deaf`, `S-Deaf`, `Stream`, `Cam`), and desktop hover **View**, **Follow**, and **Watch** actions.
- Instant participant profile popups with background hydration for banners, animated profile effects, avatar decorations, clan tags, badges, pronouns, roles, connections, formatted bios, and shared voice time.
- Popups for **Channel Details** (bitrate, RTC region, user limit, occupancy), **Session Logs**, and **24-Hour Voice Analytics**.

### Automation
- **Auto-Reconnect** for the primary account and **Alt Auto-Reconnect** (global or per-account override) for secondary accounts.
- **Lock Channel (Anti-Move)** snaps primary and secondary accounts back if moved.
- **Leave When Alone** disconnects the primary account when every other user leaves.
- **Voice Activity Alerts**, **Auto-Follow User**, **Auto-Disconnect Timer** (`0` to `120` minutes), **Presets**, **Watchlist**, and **Channel Capacity Sniper**.

### Multi-Account Management
- Add accounts with masked token input, Discord `/users/@me` verification, duplicate checks, and platform selection (**Desktop**, **Web**, **Mobile**, **VR**).
- Bulk-import `token` or `Label:token` lists (up to `50` per batch, `100` accounts total).
- Per-account `curl_cffi` TLS impersonation, cookie jars, `v9` REST and Gateway headers, live `X-Super-Properties`, and Gateway `IDENTIFY` profiles, with unlimited WebSocket frame sizing (`max_msg_size=0`) for large accounts.
- Configure per-account destinations, live presence (`Online`, `Idle`, `DND`, `Invisible`), platform, channel lock, stream viewing, and auto-reconnect overrides.
- Bulk actions: **Join All**, **Apply Controls**, **Check All**, **Reconnect All**, and **Leave All**.

## Requirements

- [Nighty](https://nighty.one/) 2.3.2 or newer
- Python 3.14 in Nighty's runtime
- `aiohttp` (bundled with Nighty)

Install `aiohttp` in Nighty's Python environment if missing:

```bash
pip install aiohttp
```

## Installation

1. Download [`VCManager.py`](./VCManager.py).
2. Import the file in Nighty's script manager or place it in your Nighty scripts folder.
3. Enable the script and open the **VC Manager** tab.
4. Pick a server and voice channel, then click **Join Voice** or **Load Full**.

Nighty registers `/vc` after connecting. If a Nighty build reserves `/vc`, VC Manager falls back to `/vcmanager` and logs a notice in the console.

## Slash Commands

Substitute `/vcmanager` if Nighty reserves `/vc`.

| Command | Arguments | Action |
| --- | --- | --- |
| `/vc join` | `channel` | Join by channel ID, URL, or name with autocomplete. |
| `/vc load` | `channel_id` | Join with mute, deafen, stream, and camera on. |
| `/vc leave` | None | Disconnect the managed voice session. |
| `/vc mute` | `state: enable/disable` | Set microphone mute. |
| `/vc deafen` | `state: enable/disable` | Set audio deafen. |
| `/vc stream` | `state: enable/disable` | Set screen-share state. |
| `/vc camera` | `state: enable/disable` | Set camera state. |
| `/vc alts` | `action`, optional `target` | Check status, join all, leave all, reconnect all, health-check tokens, or watch/unwatch streams. |
| `/vc lock` | `state: enable/disable` | Snap back if dragged out of the managed channel. |
| `/vc follow` | `user_id` | Follow a user across voice channels, or pass `off` to stop. |
| `/vc watch` | `action`, `user_id` | List, add, remove, or join watched users. |
| `/vc snipe` | `channel` | Arm or cancel the full-channel capacity sniper. |
| `/vc timer` | `minutes` | Set or clear the disconnect timer (`0` to `120` minutes). |
| `/vc preset` | `action`, `name` | List, save, load, or delete voice presets. |
| `/vc list` | None | List users in the managed voice channel. |
| `/vc history` | Optional `page` | Browse saved sessions with page buttons. |
| `/vc status` | None | Show the managed connection state. |
| `/vc stats` | None | Show total voice time, session stats, and alt connection counts. |
| `/vc analytics` | None | Show top servers, channels, peak hour, 7-day activity, and shared-VC friends. |
| `/vc sound` | `sound` | Play a server soundboard sound in your current voice channel. |
| `/vc settings` | Optional booleans | View or change slash-response settings. |
| `/vc help` | None | Show the command list. |

### Slash Response Settings

| Option | Default | Effect |
| --- | --- | --- |
| `ephemeral` | `true` | Shows responses to you alone. |
| `theme` | `true` | Applies your active Nighty V2 theme to Components V2 responses. |
| `detailed` | `true` | Includes server, channel ID, and session time in `/vc status`. |

## Architecture

VC Manager targets **NightyScript 5.1** on Python 3.14 inside a single `@nightyScript` entry point (`vc_manager_farm_script()`):

- Runtime globals (`bot`, `discord_bot`, `app_commands`, `slashCommand`, `slashReply`, `UI`, `Tab`, `evaluate_js`, `callback_store`, `socketio`, `getConfigData`, `getScriptsPath`) come from Nighty without importing `discord` or `nighty`.
- **NightyKit** (`rzxu`) mounts Shadow-DOM views next to Nighty's React marker paragraphs instead of replacing React nodes, keeping tab switches fast and reload-safe.
- Persistent state writes through atomic temp-file replacement under `file_lock` with corrupt-file `.backup` recovery.

## Local Data & Security

VC Manager writes two files inside Nighty's `json` script-data folder:

```text
vc_manager_data.json      Session history, presets, watchlist, timers, and settings
vc_manager_tokens.json    Secondary account tokens, platform profiles, and session logs
```

- **Windows token encryption**: `vc_manager_tokens.json` encrypts stored tokens with Win32 DPAPI (`dpapi:...`) tied to your Windows user account. Existing plaintext files migrate on the next save.
- **POSIX permissions**: On Linux and macOS, JSON writes enforce `0600` file permissions.
- **Clipboard protection**: Copying a token excludes it from Windows Clipboard History (`Win+V`) and Cloud Sync and clears the clipboard after `25` seconds.
- Treat every Discord token like a password, restrict access to Nighty's script-data folder, and redact `vc_manager_tokens.json` before sharing logs or screenshots.

## Troubleshooting

<details>
<summary><strong>The /vc command does not appear</strong></summary>

Wait for Nighty's command sync, then reload Discord (`Ctrl+R`). Check the Nighty console for registration errors or a `/vcmanager` fallback notice.

</details>

<details>
<summary><strong>Screen share or camera does not transmit media</strong></summary>

VC Manager sends Discord Gateway voice-state and Go Live flags (`op 4` and `op 18`). The script does not capture audio or video frames.

</details>

<details>
<summary><strong>Channel status input stays disabled</strong></summary>

Connect through VC Manager first. Your Discord account also needs the **Voice Channel Status** permission in that channel.

</details>

<details>
<summary><strong>A secondary account fails to join voice</strong></summary>

Run **Check All** in Bulk Controls or click **Reconnect Gateway** in the account's `⋮` menu. Verify that the account belongs to the target server and has Connect permission in that channel.

</details>

## Credits

- **@rico** for project creation and lead development
- **@snowy** and **@factz** for script development
- **rzxu** for **NightyKit**, the Shadow-DOM UI and popup runtime powering v5.0.0
- **cpores** and [vahrervert/cui](https://github.com/vahrervert/cui) for the UI foundation used in earlier releases
- **nes**, Nighty's creator, for the Nighty Themes V2 layout specification
- [Hardik Pandya's Stop Slop](https://github.com/hardikpandya/stop-slop) for the prose rules used across this repository

## License

Nighty VC Manager ships under the [MIT License](https://github.com/aboveproof/Nighty-VC-Manager/blob/main/LICENSE).
