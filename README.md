<div align="center">

# Nighty VC Manager

Voice controls, session tracking, automation, slash commands, and multi-account connections for Nighty.

[![Version](https://img.shields.io/badge/version-5.0.0--dev-5865F2?style=flat-square)](./VCManager.py)
[![Branch](https://img.shields.io/badge/branch-dev-f59e0b?style=flat-square)](https://github.com/aboveproof/Nighty-VC-Manager/tree/dev)
[![NightyScript](https://img.shields.io/badge/NightyScript-5.1-111827?style=flat-square)](https://github.com/aboveproof/nighty-docs)
[![Python](https://img.shields.io/badge/Python-3.14-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![License](https://img.shields.io/badge/license-MIT-22c55e?style=flat-square)](https://github.com/aboveproof/Nighty-VC-Manager/blob/main/LICENSE)

</div>

> [!NOTE]
> You are viewing the **`dev`** branch for **v5.0.0**. This branch replaces CUI with **NightyKit** (`rzxu`) across 9 native theme-synced Nighty cards, adds responsive mobile and desktop layouts, hardens multi-account Gateway sync, and encrypts saved tokens with Windows DPAPI. Use `main` for the previous stable release.

## About

Nighty VC Manager adds a native-themed NightyKit voice dashboard to Nighty and a `/vc` slash-command group to Discord. The script tracks voice connections opened through VC Manager, keeping your regular Discord calls separate from the dashboard.

You control your primary Nighty session and optional secondary accounts from one panel. The script records session history, resolves cached and uncached channel participants, edits voice-channel status, and manages reconnect and anti-move automation.

## What's New in v5.0.0 (`dev`)

- **NightyKit UI rework**: Replaces CUI with 9 native Nighty cards (`VC Manager`, `Channel Participants`, `Voice Status`, `Channel Status`, `Voice Controls`, `Automation & Settings`, `Multi-Token Accounts`, `Account Destination`, and `Managed Accounts`) plus 5 Shadow-DOM popups.
- **Theme-synced Top-Layer dropdowns**: Server dropdowns render server icons on the left with inline search; account dropdowns render avatars; presence menus show live status dots.
- **Responsive PC, browser, and mobile layout**: Locks card widths on desktop (`> 900px`) with zero hover or toggle width shift, adapts cleanly on split-screen browsers (`901px–1080px`), and stacks into a full-width single column on phones (`<= 900px`) with iOS anti-zoom inputs and touch-safe dropdowns.
- **Fast state sync**: Uses `NK.broadcast`, `NK.lastState`, cached server/account switching, optimistic toggles with failure rollback, and instant participant profile popups with background REST hydration.
- **Hardened Gateway engine**: Ingests `READY_SUPPLEMENTAL` voice states, preserves voice sessions across `RESUMED`, handles post-loop WebSocket close codes (`4004`, `4008`, `4009`), guards cross-server leave events, and falls back to the primary client's voice cache.
- **Security upgrades**: Encrypts `vc_manager_tokens.json` tokens at rest with Win32 DPAPI on Windows, excludes copied tokens from Windows Clipboard History (`Win+V`) and Cloud Sync with 25-second auto-clear, scopes RPC handlers per card, validates Discord snowflake IDs, and blocks URL parser-differential bypasses.

> [!WARNING]
> Nighty is a Discord selfbot. Selfbots and user-account automation can violate Discord's Terms of Service and put accounts at risk. This project is unaffiliated with Discord or Nighty. You assume responsibility for your usage.

## Features

### Voice connection

- Filter servers by name or ID, select a voice channel, or paste a channel ID or `discord.com/channels/...` URL.
- Join voice or use **Load Full** to connect with mute, deafen, screen share, and camera enabled in one click.
- Keep the managed connection separate from voice calls started outside the script.
- View the active server, channel, one-click copyable channel ID, live session clock, auto-leave countdown, and total tracked time in the top status strip.
- Edit or clear voice-channel status from the connection card.

### Voice controls

- 4-column control strip (2x2 on narrow screens) for Mute, Deafen, Stream, and Camera with optimistic state updates and failure rollback
- **Mirror Primary Voice Controls to Alts** switch under **Multi-Token Accounts -> Bulk Controls** to sync primary control changes to connected secondary accounts
- Explicit `enable` and `disable` choices in slash commands

The stream and camera controls update Discord voice-state flags. Media transmission still depends on Discord and your Nighty build.

### Channel participants & details

- Instant participant hydration on tab open, resolving both cached guild members and uncached `_voice_states` entries in large servers
- Live participant search with hover **Follow** and **Watch** buttons on desktop
- Active voice flags for `Mute`, `S-Mute`, `Deaf`, `S-Deaf`, `Stream`, and `Cam`
- Instant participant profile popups with background hydration for banners, animated profile effects, avatar decorations, clan tags, badges, pronouns, roles, connections, Discord bio formatting, and shared voice time
- Channel details popup for bitrate, RTC region, user limit, occupancy, and channel ID
- Session logs popup and 24-hour voice analytics popup

### Automation

- Reconnect the primary account with capped backoff after drops or Nighty restarts
- Recover secondary gateways and voice sessions through global **Alt Auto-Reconnect** or per-account overrides
- Snap primary and secondary accounts back into place with **Channel Lock** (anti-move)
- Leave voice if the primary account ends up alone in the channel
- Show toast alerts as users join or leave your active channel
- Follow a target user across voice channels by user ID
- Schedule an auto-disconnect timer from 0 to 120 minutes with a live top-bar countdown
- Save, load, and delete voice presets from the dashboard or `/vc preset`
- Track specific user IDs on a Watchlist and arm the **Channel Capacity Sniper** on full channels

### Multi-account connections

- Add secondary Discord accounts with masked token input, Discord `/users/@me` verification, duplicate detection, and platform selection
- Bulk-import `token` or `Label:token` lists with rate-limit spacing
- Match client headers, `X-Super-Properties`, and Gateway `IDENTIFY` properties per account across **Desktop**, **Web**, and **Mobile** profiles
- Handle 50 to 200+ server accounts through unlimited WebSocket frame sizing (`max_msg_size=0`) and live `READY` / `GUILD_CREATE` / `CHANNEL_*` caching
- Configure per-account server and channel destinations, live presence (`Online`, `Idle`, `DND`, `Invisible`), client platform, channel lock, and auto-reconnect override
- Run bulk actions (**Join All**, **Apply Controls**, **Check All**, **Reconnect All**, **Leave All**)
- Inspect gateway ping (ms), live session uptime, and per-account session logs
- Check GitHub for script updates and surface an update popup

Secondary accounts connect through Discord's Gateway WebSocket. On Windows, saved tokens are encrypted at rest with Win32 DPAPI (`dpapi:...`); on POSIX systems, the token file uses `0600` permissions.

### Slash commands and Components V2

- Native slash commands registered through Nighty's `@slashCommand` API
- Owner-gated command execution
- Components V2 responses styled with your active Nighty V2 theme
- Ephemeral responses enabled by default
- Dashboard switches and `/vc settings` menus for ephemeral replies, theme rendering, and detailed status
- Paginated `/vc history` view with interactive buttons

## Requirements

- [Nighty](https://nighty.one/) 2.3.2 or newer
- Python 3.14 in Nighty's runtime
- `aiohttp` (bundled with Nighty)

Install `aiohttp` in Nighty's Python environment if missing:

```bash
pip install aiohttp
```

## Architecture

VC Manager targets **NightyScript 5.1** on Python 3.14. Nighty owns the primary Discord client and injects its runtime globals as the script loads:

- `@nightyScript(...)` declares script metadata, and `vc_manager_farm_script()` runs at file load to register the UI, listeners, slash commands, and background tasks.
- `bot`, `discord_bot`, `app_commands`, `slashCommand`, `slashReply`, `UI`, `Tab`, `evaluate_js`, `callback_store`, `socketio`, `getConfigData`, and `getScriptsPath` come from Nighty's runtime without imports.
- The script omits `import discord` and `import nighty`, matching Nighty's modified `discord.py-self` environment.
- **NightyKit** (`rzxu`) powers the dashboard and popups. NightyKit mounts Shadow-DOM hosts next to Nighty's React marker paragraphs instead of overwriting React DOM nodes, keeping tab switches fast and state-safe.
- Persistent data lives in JSON files under `getScriptsPath() / "json"` with atomic temp-file writes and `.bak` recovery.

Runtime flow:

```text
Nighty loads VCManager.py
  -> @nightyScript initializes runtime state and cleans up prior reloads
  -> NightyKit mounts the Shadow-DOM dashboard inside the VC Manager tab
  -> Nighty registers and syncs /vc slash commands
  -> Dashboard RPC calls or slash commands update primary and alt voice state
  -> Discord Gateway WebSockets apply voice, stream, and presence updates
  -> Atomic JSON storage records settings, presets, and session history
```

## Installation

1. Download [`VCManager.py`](./VCManager.py).
2. Import the file in Nighty's script manager or place it in your Nighty scripts folder.
3. Enable the script.
4. Open the **VC Manager** tab in Nighty.
5. Pick a server and voice channel, then click **Join Voice** or **Load Full**.

Nighty registers `/vc` after connecting. If a Nighty build reserves `/vc`, the script registers `/vcmanager` and logs a notice in the console.

## Slash commands

Substitute `/vcmanager` if Nighty reserves `/vc`.

| Command | Arguments | Action |
| --- | --- | --- |
| `/vc join` | `channel` | Join by channel ID, URL, or name with autocomplete. |
| `/vc load` | `channel_id` | Join with mute, deafen, stream, and camera enabled. |
| `/vc leave` | None | Disconnect the managed voice session. |
| `/vc mute` | `state: enable/disable` | Set microphone mute. |
| `/vc deafen` | `state: enable/disable` | Set audio deafen. |
| `/vc stream` | `state: enable/disable` | Set screen-share state. |
| `/vc camera` | `state: enable/disable` | Set camera state. |
| `/vc alts` | `action` | Check status, join all, leave all, reconnect all, or health-check tokens. |
| `/vc lock` | `state: enable/disable` | Snap back if dragged out of the managed channel. |
| `/vc follow` | `user_id` | Follow a user across voice channels, or pass `off` to stop. |
| `/vc watch` | `action`, `user_id` | List, add, remove, or join watched users. |
| `/vc snipe` | `channel` | Arm or cancel the full-channel capacity sniper. |
| `/vc timer` | `minutes` | Set or clear the disconnect timer (0 to 120 minutes). |
| `/vc preset` | `action`, `name` | List, save, load, or delete voice presets. |
| `/vc list` | None | List users in the managed voice channel. |
| `/vc history` | Optional `page` | Browse saved sessions with page buttons. |
| `/vc status` | None | Show the managed connection state. |
| `/vc stats` | None | Show total voice time, session stats, and alt connection counts. |
| `/vc analytics` | None | Show top servers, channels, peak hour, and shared-VC friends. |
| `/vc settings` | Optional booleans | View or change slash-response settings. |
| `/vc help` | None | Show the command list. |

### Slash response settings

| Option | Default | Effect |
| --- | --- | --- |
| `ephemeral` | `true` | Shows responses to you alone. |
| `theme` | `true` | Applies your active Nighty V2 theme to Components V2 responses. |
| `detailed` | `true` | Includes server, channel ID, and session time in `/vc status`. |

## Local data

VC Manager writes two files inside Nighty's `json` script-data folder:

```text
vc_manager_data.json      Session history, presets, watchlist, timers, and settings
vc_manager_tokens.json    Secondary account tokens, platform profiles, and session logs
```

Keep both files private. On Windows, `vc_manager_tokens.json` encrypts stored tokens with Win32 DPAPI tied to your Windows user account (existing plaintext token files migrate on the next save). Copying a token through the UI excludes it from Windows Clipboard History (`Win+V`) and Cloud Sync and clears the clipboard after 25 seconds.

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

## Security

- Treat every Discord token like a password.
- Restrict access to Nighty's script-data folder.
- Redact `vc_manager_tokens.json` before sharing logs or screenshots.
- Audit third-party forks before running them in Nighty.

## Credits

- **@rico** for project creation and lead development
- **@snowy** and **@factz** for script development
- **rzxu** for **NightyKit**, the Shadow-DOM UI and popup runtime powering v5.0.0
- **cpores** and [vahrervert/cui](https://github.com/vahrervert/cui) for the UI foundation used in earlier releases
- **nes**, Nighty's creator, for the Nighty Themes V2 layout specification
- [Hardik Pandya's Stop Slop](https://github.com/hardikpandya/stop-slop) for the prose rules used across this repository

## License

Nighty VC Manager ships under the [MIT License](https://github.com/aboveproof/Nighty-VC-Manager/blob/main/LICENSE).
