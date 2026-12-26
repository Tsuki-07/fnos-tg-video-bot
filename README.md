# fnos-tg-video-bot

<p align="center">
  <b>English</b> | <a href="./README_ZH.md">简体中文</a>
</p>

<p align="center">
  A high-speed, self-hosted Telegram video auto-downloader bot tailored for <b>fnOS (Feiniu NAS)</b> and Docker NAS environments.<br/>
  Built on <b>MTProto (Telethon + cryptg)</b> with parallel chunk downloads, resumable checkpoints, live bandwidth throttling, and an optional <b>Mihomo (Clash Meta)</b> proxy sidecar.
</p>

---

## Key Features

- **Bypass the 20 MB Bot API Limit (Supports 2 GB – 4 GB Videos)**: Connects directly over Telegram MTProto with `cryptg` C-accelerated decryption and multi-connection 512 KB chunk downloads, saturating proxy bandwidth safely.
- **Restricted / No-Forward Channel Support (`/login`)**: Optionally bind your personal Telegram session inside the bot via `/login`, then simply send Telegram message links (public, private `/c/...`, topic links, media groups/albums, or **ID ranges** like `https://t.me/c/123456789/100-115`) to download content from save-restricted channels.
- **Chunk-Bitmap Resumable Downloads & Persistent Queue**: Tracks completed 512 KB chunks in `.part.meta` bitmaps and persists pending tasks in SQLite (`pending_tasks`). Container restarts, upgrades, or transient disconnects resume right where they left off.
- **Live Global Rate Limiting & Time-Window Scheduling**:
  - Shared async token-bucket limiter across all concurrent tasks and chunk workers.
  - Adjust speed on the fly with `/limit 5M`, `/limit 800K`, `/limit 20Mbps`, or `/limit 0` (persisted across restarts).
  - Schedule automatic peak/off-peak throttling with `/schedule 20:00-01:00 2M` (supports overnight wrap-around windows).
- **Interactive Task Control, Live Renaming & Auto-Recovery**: Inline **`✏️ Rename`** and **`❌ Cancel`** buttons on every queued/active card (rename safely while queued, mid-download, or even right after completion); forwarded multi-video albums aggregate in display order with size/duration previews and a **`✏️ Batch Rename`** button (auto `_1`, `_2`, plus `reverse <name>` or per-line naming); `/queue` inspector, `/pause` (live card status refresh) / `/resume` / `/cancel_all`, automatic resume-preserving backoff retries (2 attempts) plus a persistent inline **`🔄 Retry`** button, and auto-registered Telegram slash command menu.
- **Proxy & Telegram Latency Diagnostics (`/ping`)**: Probe proxy TCP reachability, Bot/Userbot MTProto DC RTT (min/avg/max), and live aggregate download speed.
- **Smart Caption Naming & Flexible Folder Modes**:
  - Automatically extracts clean titles from message captions when videos lack descriptive filenames (e.g. `video.mp4`, `IMG_1234.mp4`, numeric IDs).
  - Switch between flat root storage (`/dir flat`), automatic per-channel subfolders (`/dir channel`), or custom subfolders (`/dir Anime`).
- **NAS-Friendly Media Safety**:
  - Writes to `.part` temporary files and atomically renames only after exact byte-size verification, preventing media servers (fnOS Video / Jellyfin / Emby / Plex) from scraping incomplete files.
  - Configurable free-space protection (`MIN_FREE_SPACE_GB`, default 20 GB) that auto-pauses downloads before filling up your NAS.
  - Ad/preview filtering (`/filter size 5M`, `/filter duration 15`), orphan `.part` cleanup (`/clean`), SQLite deduplication, user ID whitelist, and quiet Telethon reconnect logs.
- **All-in-One Docker Compose with Mihomo Sidecar**: Includes an optional `metacubex/mihomo` container sharing the Compose internal network (`socks5://mihomo:7890`) without exposing proxy or controller ports on the host LAN by default.

---

## Architecture

```text
[Forward Video / Send Message Link in Telegram]
                      │
                      ▼ (MTProto via Mihomo SOCKS5 or direct)
┌──────────────────────────────────────────────────────────┐
│  Docker Compose Stack (fnOS / Linux NAS)                 │
│                                                          │
│  ┌────────────────────┐     ┌─────────────────────────┐  │
│  │ tgbot-downloader   │────▶│ tgbot-mihomo (optional) │  │
│  │ • Telethon+cryptg  │     │ • Mixed Proxy :7890     │  │
│  │ • Parallel Chunks  │     │ • Controller  :9090     │  │
│  │ • Token Bucket     │     └─────────────────────────┘  │
│  │ • SQLite Queue/DB  │                                  │
│  └─────────┬──────────┘                                  │
└────────────┼─────────────────────────────────────────────┘
             ▼ (.part + .part.meta -> atomic rename)
   NAS Storage (/vol1/1000/Download/TG_Videos)
```

---

## Prerequisites

1. **`BOT_TOKEN`**: Create a bot via `@BotFather` on Telegram.
2. **`API_ID` & `API_HASH`**: Obtain from [https://my.telegram.org](https://my.telegram.org) (`API development tools`) to unlock MTProto large-file downloads.
3. **`ALLOWED_USER_IDS`**: Your numeric Telegram user ID (query via `@userinfobot`). Only whitelisted users can interact with the bot.
4. *(Optional)* **Mihomo Configuration**: If your NAS requires a proxy to reach Telegram, prepare your `mihomo/config.yaml` (see `mihomo/config.example.yaml`).

---

## Quick Start (Docker Compose / fnOS)

### 1. Clone and Configure

```bash
git clone https://github.com/Tsuki-07/fnos-tg-video-bot.git
cd fnos-tg-video-bot
cp .env.example .env
```

Edit `.env` and fill in `BOT_TOKEN`, `API_ID`, `API_HASH`, `ALLOWED_USER_IDS`, and your NAS directory paths (`HOST_DOWNLOAD_DIR`, `HOST_DATA_DIR`, `HOST_MIHOMO_DIR`).

If using the bundled Mihomo sidecar proxy:

```bash
cp mihomo/config.example.yaml mihomo/config.yaml
# Edit mihomo/config.yaml with your own proxy nodes/subscription
# Ensure `allow-lan: true`, `bind-address: "*"`, and `mixed-port: 7890` are set
```

> If your NAS already has direct access to Telegram (or a transparent gateway proxy), leave `PROXY_HOST=` empty in `.env` and you can remove or skip the `mihomo` service in `docker-compose.yml`.

### 2. Deploy

**On Linux / Standard Docker:**

```bash
docker compose up -d --build
docker compose logs -f tgbot
```

**On fnOS (Feiniu NAS):**

1. Upload the project directory (including `.env` and `mihomo/config.yaml`) to your NAS, e.g. `/vol1/1000/TGBot`.
2. Open **Docker → Compose → Create Project**, set the project name (e.g. `tgbot`), and select `/vol1/1000/TGBot`.
3. Enable **"Start immediately after creation"** and build.
4. Check `tgbot-downloader` logs for:
   ```text
   Bot 已上线：@YourBot (id=...), 下载目录：/downloads，全局限速：不限速
   ```

---

## Bot Commands

| Command | Description |
| --- | --- |
| `/start`, `/help` | Show save mode, proxy, speed limit, schedule, filters, and command list |
| `/status` | View queue state, active download progress/speed, speed limits, session state, and NAS free space |
| `/queue` | Inspect active, queued, and retryable failed tasks with quick cancel/retry buttons |
| `/ping` | Test proxy port TCP reachability, Telegram DC MTProto RTT, and live download speed |
| `/recent` | List the 10 most recently downloaded videos |
| `/limit [speed]` | View or hot-adjust global download speed (e.g. `/limit 5M`, `/limit 800K`, `/limit 20Mbps`, `/limit 0`) |
| `/schedule [HH:MM-HH:MM speed [other] \| off]` | Set daily automatic speed schedule (e.g. `/schedule 20:00-01:00 2M`, `/schedule off`) |
| `/pause` / `/resume` | Pause or resume all downloads immediately without losing downloaded chunks |
| `/cancel_all` | Cancel all active and queued downloads (single tasks can use the inline `❌ Cancel` button) |
| `/dir [flat \| channel \| name]` | Switch between flat root folder, auto per-channel subfolders, or a custom subfolder |
| `/filter [size <size> \| duration <sec> \| off]` | Skip small or short ad/preview videos (e.g. `/filter size 5M`, `/filter duration 15`) |
| `/clean` | Clean orphan `.part` / `.part.meta` files while protecting active & resumable tasks |
| `/login` / `/logout` / `/cancel` | Bind or unbind personal Telegram session for downloading from no-forward channels |

### Downloading Restricted (No-Forward) Videos

1. Send `/login` to your bot and enter your phone number with country code (e.g. `+8613800138000`).
2. Reply to the Telegram verification code **with a letter prefix** (e.g. `c 12345`) so Telegram does not invalidate the code.
3. If 2FA is enabled, reply with your cloud password (delete that message afterward for privacy).
4. Copy any message link from a restricted channel/group and send it to the bot:
   - Single message or full album: `https://t.me/c/123456789/456`
   - Single video from an album: `https://t.me/c/123456789/456?single`
   - Batch range (up to 100 messages): `https://t.me/c/123456789/100-115`

---

## Environment Variables

See [`.env.example`](./.env.example) for the complete annotated template:

- **Telegram**: `BOT_TOKEN`, `API_ID`, `API_HASH`, `ALLOWED_USER_IDS`
- **Paths & Permissions**: `HOST_DOWNLOAD_DIR`, `HOST_DATA_DIR`, `HOST_APP_DIR`, `HOST_MIHOMO_DIR`, `PUID`, `PGID`, `TZ`
- **Proxy**: `PROXY_TYPE` (`socks5`/`socks4`/`http`), `PROXY_HOST`, `PROXY_PORT`, `PROXY_USERNAME`, `PROXY_PASSWORD`
- **Performance & Safety**:
  - `MAX_CONCURRENT_DOWNLOADS` (default `2`)
  - `DOWNLOAD_WORKERS` (default `8`, parallel chunk connections per video)
  - `PARALLEL_THRESHOLD_MB` (default `10`)
  - `PROGRESS_INTERVAL_SEC` (default `5`)
  - `DOWNLOAD_SPEED_LIMIT` (default `0`, e.g. `5M`, `800K`, `20Mbps`)
  - `MIN_FREE_SPACE_GB` (default `20`, `0` disables disk guard)
  - `MIN_VIDEO_SIZE_MB` (default `0`), `MIN_VIDEO_DURATION_SEC` (default `0`)
  - `TELETHON_LOG_LEVEL` (default `ERROR`, suppresses idle reconnect log spam)

---

## Running Tests

Core pure-Python modules (filename/caption sanitization, link & range parsing, token-bucket rate limiter, time-window scheduler, and chunk-bitmap resume) are covered by unit tests with zero external dependencies:

```bash
python -m unittest discover -s tests -v
```

---

## License

This project is licensed under the [MIT License](./LICENSE).
