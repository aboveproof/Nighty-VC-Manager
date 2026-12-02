<div align="center">

# Nighty VC Manager

Voice controls, session tracking, automation, slash commands, and multi-account connections for Nighty.

[![Version](https://img.shields.io/badge/version-4.8.0-5865F2?style=flat-square)](./VCManager.py)
[![NightyScript](https://img.shields.io/badge/NightyScript-5.1-111827?style=flat-square)](https://github.com/aboveproof/nighty-docs)
[![Python](https://img.shields.io/badge/Python-3.14-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![License](https://img.shields.io/badge/license-MIT-22c55e?style=flat-square)](https://github.com/aboveproof/Nighty-VC-Manager/blob/main/LICENSE)

</div>

## About

Nighty VC Manager adds a dedicated voice dashboard to Nighty and a `/vc` slash-command group to Discord. It tracks only the voice connection opened through the script, so your normal Discord voice session does not take over the manager.

The dashboard handles the primary Nighty account and optional secondary accounts. It also records session time, shows channel participants, edits voice-channel status when your account has permission, and provides reconnect and disconnect automation.

> [!WARNING]
> Nighty is a Discord selfbot. Selfbots and user-account automation can violate Discord's Terms of Service and may put accounts at risk. This project is not affiliated with Discord or Nighty. You are responsible for how you use it.

## Features

### Voice connection

- Select a server and voice channel, or enter a channel ID directly.
- Join and disconnect without using a text command.
- Keep the managed connection separate from voice sessions opened outside the script.
- Refresh cached servers and channels without reloading Nighty.
- View the current server, channel, channel ID, session length, and total tracked time.

### Voice controls

- Microphone mute
- Audio deafen
- Screen-share state
- Camera state
- Explicit `enable` and `disable` choices in slash commands
- Current-state checks that prevent duplicate updates

The stream and camera controls update Discord voice-state flags. Actual media behavior still depends on Discord and the Nighty build in use.

### Channel information

- Fixed-height participant list with four users per page
- Compact participant IDs
- Active voice flags shown as `Mute | Deaf | Stream | Camera`
- Clickable participant profiles with banners, profile effects, decorations, badges, server tags, pronouns, roles, connections, and shared voice history
- Discord markdown and custom emoji rendering in participant bios
- Channel telemetry for bitrate, region, user limit, occupancy, and channel ID
- Voice-channel status editor with permission checks
- Session history with a clear-history action

### Automation

- Reconnect the primary account with capped backoff after an unexpected drop or Nighty restart when Auto-Reconnect is enabled
- Control managed-account gateway and voice recovery with the Alt Auto-Reconnect toggle
- Lock the active channel so VC Manager snaps back if a moderator drags you out
- Restore the saved screen-share setting after the voice join is confirmed
- Leave when the managed account is alone
- Show toast alerts when someone joins or leaves your active voice channel
- Follow a user between voice channels by user ID
- Disconnect timer from 0 to 120 minutes
- Save and load named voice presets with `/vc preset`
- Saved settings that survive script reloads

### Multi-account connections

- Add secondary Discord accounts with masked token input, pre-save Discord verification, duplicate detection, and auto-filled labels
- Give each account its own server and voice-channel destination
- See the selected account's avatar beside its destination picker
- Join or leave all managed accounts together
- Set one bulk mute, deafen, stream, and camera state before joining all accounts
- Join, leave, or force-reconnect one managed account from its table row
- Track live gateway ping (ms) and voice session uptime per account
- Recover from gateway drops, heartbeat timeouts, and voice disconnects when Alt Auto-Reconnect is enabled
- Use non-1000 close codes on Discord op 7 reconnects so sessions resume without dropping voice
- Restart screen share four seconds after a managed account rejoins
- Mirror the primary mute, deafen, stream, and camera controls to connected accounts
- Override mute, deafen, stream, or camera for one account from its table row
- View each account's channel and connection state
- View session history and tracked voice time for each managed account
- Paginated managed-account list
- Remove individual accounts from the manager
- Check the public repository for newer script versions and show an in-app update prompt

Secondary accounts use direct Discord Gateway connections. Tokens stay in a local JSON file and are not encrypted.

### Slash commands and Components V2

- Native slash commands registered through Nighty's `@slashCommand` API
- Owner-only command execution
- Components V2 responses using the active Nighty theme
- Active Nighty V2 theme support
- Ephemeral responses enabled by default
- Dashboard toggles for ephemeral responses, theme use, and detailed status
- Interactive `/vc settings` menus for the same response options
- Every `/vc` response uses Components V2 and the selected Themes V2 layout
- `/vc history` buttons for previous and next pages, with Themes V2 images and separators
- Command synchronization handled by Nighty

## Requirements

- A working [Nighty](https://nighty.one/) installation
- Nighty 2.3.2 or newer for native slash commands and Components V2 controls
- Python 3.14 in Nighty's runtime
- `aiohttp`, normally included with Nighty

If Nighty does not include `aiohttp`, install it in the Python environment used by Nighty:

```bash
pip install aiohttp
```

## Language and architecture

VC Manager is written in **Python for NightyScript 5.0**. NightyScript is Nighty's embedded scripting environment, not a standalone Discord bot framework. Nighty owns the logged-in Discord client and injects its scripting API into the file when the script loads.

That distinction matters if you plan to read, modify, or contribute to the code:

- `@nightyScript(...)` declares the script and its metadata. The decorated entry function is called at the bottom of the file to register the UI, listeners, commands, and background tasks.
- `bot`, `discord_bot`, `app_commands`, `slashCommand`, `slashReply`, `UI`, `Tab`, `getConfigData`, and `getScriptsPath` come from Nighty's runtime. They are available without imports.
- The script must not import `discord`, `nighty`, or symbols from either package. Nighty uses a modified `discord.py-self` environment and provides supported objects itself.
- Discord and Nighty operations are asynchronous. Connection work, API requests, UI callbacks, event listeners, and cleanup run through `async` functions and tasks.
- The dashboard uses CUI. Python classes describe elements with HTML templates, while Nighty connects their callbacks to the embedded web interface.
- Slash commands use Nighty's native `@slashCommand` registration. The active Nighty theme handles normal replies; history adds button callbacks to its Components V2 layout.
- Persistent settings use Nighty's configuration store for simple values and JSON files under `getScriptsPath()` for session history and managed accounts.
- Secondary accounts do not become additional Nighty clients. Each one opens its own authenticated Discord Gateway and voice connection managed by this script.

The main runtime path is:

```text
Nighty loads VCManager.py
  -> @nightyScript initializes the script
  -> CUI registers the VC Manager tab
  -> Nighty registers and synchronizes the slash commands
  -> a dashboard action or slash command updates managed state
  -> Discord Gateway and voice WebSocket tasks apply the change
  -> JSON storage records settings and session history
```

## Installation

1. Download [`VCManager.py`](./VCManager.py).
2. Import the file through Nighty's script manager, or place it in the Nighty scripts directory.
3. Enable the script.
4. Open the **VC Manager** tab in Nighty.
5. Select a server and voice channel, then press **Join Voice**.

Nighty registers `/vc` after connecting. If that name is reserved by the Nighty build, the script registers `/vcmanager` instead and prints a notice in the Nighty console. Wait a few seconds after loading the script, then refresh Discord if the commands have not appeared.

## Slash commands

The table uses `/vc`; substitute `/vcmanager` if Nighty reports that it reserves `/vc`.

| Command | Arguments | Action |
| --- | --- | --- |
| `/vc join` | `channel` | Join by channel ID or name with live autocomplete. |
| `/vc load` | `channel_id` | Join with mute, deafen, stream, and camera enabled. |
| `/vc leave` | None | Disconnect the managed voice session. |
| `/vc mute` | `state: enable/disable` | Set microphone mute. |
| `/vc deafen` | `state: enable/disable` | Set audio deafen. |
| `/vc stream` | `state: enable/disable` | Set screen-share state. |
| `/vc camera` | `state: enable/disable` | Set camera state. |
| `/vc alts` | `action` | Check status, join all, leave all, or reconnect all managed accounts. |
| `/vc lock` | `state: enable/disable` | Lock the managed channel to snap back if dragged out. |
| `/vc follow` | `user_id` | Follow a user between voice channels, or pass `off` to stop. |
| `/vc timer` | `minutes` | Set or clear the disconnect timer (0 to 120 minutes). |
| `/vc preset` | `action`, `name` | List, save, load, or delete quick voice presets with autocomplete. |
| `/vc list` | None | List users in the managed voice channel. |
| `/vc history` | Optional `page` | Browse all tracked sessions with previous and next buttons. |
| `/vc status` | None | Show the managed connection state. |
| `/vc stats` | None | Show total voice time, session statistics, and managed-account usage. |
| `/vc settings` | Optional booleans | View or change slash-response settings. |
| `/vc help` | None | Show the command list. |

### Slash response settings

`/vc settings` accepts three optional values:

| Option | Default | Effect |
| --- | --- | --- |
| `ephemeral` | `true` | Shows responses only to you. |
| `theme` | `true` | Applies the active Nighty V2 theme to Components V2 responses. |
| `detailed` | `true` | Includes server, channel ID, and session time in `/vc status`. |

Run `/vc settings` without arguments to view and change the saved values from dropdown menus. The optional command arguments remain available for direct updates.

## Local data

VC Manager creates these files under Nighty's `json` script-data directory:

```text
vc_manager_data.json      Session history, timers, automation, and slash settings
vc_manager_tokens.json    Secondary account tokens and labels
```

Do not commit or share these files. `vc_manager_tokens.json` contains usable Discord account tokens in plain text.

## Behavior and limits

- VC Manager tracks sessions opened through VC Manager. A normal Discord voice connection does not become the managed session.
- One Discord account can hold one voice state per server. Use a secondary account for two channels in the same server.
- Channel-status editing requires Discord's **Voice Channel Status** permission for the connected channel.
- The script depends on private Nighty and Discord behavior. Client or API updates can break individual controls.
- Slash commands require Nighty's native `@slashCommand` API. The CUI dashboard can still load without it.
- Command visibility in servers, DMs, and group chats also depends on Nighty's application installation and Discord's command registration.
- Global slash-command changes can take time to appear in Discord's cache.

## Troubleshooting

<details>
<summary><strong>The dashboard shows raw <code>__CUI__</code> text</strong></summary>

Update to the latest script and reload the Nighty tab. The CUI recovery layer supports current Chromium, Firefox, and WebKit browsers, including their mobile versions, and retries after background-tab suspension or page-cache restoration. If raw text remains, check the browser console for a blocked Nighty callback bridge or a stale cached script.

</details>

<details>
<summary><strong>The /vc command does not appear</strong></summary>

Wait for Nighty's script command sync, then refresh Discord. Check the Nighty console for a registration error or a notice to use `/vcmanager`. If the command appears in one chat but not another, check where Nighty's application commands are available for your account.

</details>

<details>
<summary><strong>The dashboard shows stale information after replacing the script</strong></summary>

Reload Nighty's private tab. Restart Nighty if the previous script generation left gateway tasks running.

</details>

<details>
<summary><strong>Screen share or camera does not start</strong></summary>

The controls send Discord voice-state flags. Discord may reject the update, and the script does not capture or transmit video. Check the Nighty console for the returned error.

</details>

<details>
<summary><strong>Channel status is disabled</strong></summary>

Connect through VC Manager first. The account also needs the Voice Channel Status permission in that channel.

</details>

<details>
<summary><strong>A managed account will not connect</strong></summary>

Check the token, account access to the server, and channel permissions. Remove and add the account again if its token changed.

</details>

## Security

- Treat every Discord token as a password.
- Keep Nighty's script-data directory private.
- Never post `vc_manager_tokens.json` in an issue or support channel.
- Use secondary accounts at your own risk.
- Review the script before loading updates from a fork.

## Credits

- **@rico** for the project and primary development
- **@snowy** and **@factz** for script development
- [vahrervert/cui](https://github.com/vahrervert/cui) and CUI creator **cpores** for the Nighty UI foundation
- [lord-m1nx/nighty-slash-api](https://github.com/lord-m1nx/nighty-slash-api) for the integration used in earlier versions
- **nes**, Nighty's owner, for the Nighty Themes V2 layout format used by Components V2 responses
- [Hardik Pandya's Stop Slop](https://github.com/hardikpandya/stop-slop) for the prose checklist used on this README

## License

Nighty VC Manager is released under the [MIT License](https://github.com/aboveproof/Nighty-VC-Manager/blob/main/LICENSE).

