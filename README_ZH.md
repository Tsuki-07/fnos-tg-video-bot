# fnos-tg-video-bot

<p align="center">
  <a href="./README.md">English</a> | <b>简体中文</b>
</p>

<p align="center">
  专为 <b>飞牛 NAS（fnOS）</b> 与 Docker NAS 打造的 Telegram 高速视频自动下载机器人。<br/>
  基于 <b>MTProto 协议（Telethon + cryptg）</b>，支持 2GB~4GB 超大视频并发分片下载、断点续传、实时全局限速、定时切速、禁止转发频道链接批量抓取，以及可选的 <b>Mihomo（Clash Meta）</b> 同栈代理容器。
</p>

---

## 核心特性

- **突破官方 20MB 限制（支持 2GB~4GB 超大视频）**：基于 MTProto 协议 + `cryptg` C 扩展解密加速 + 512KB 多连接并发分片下载，轻松跑满代理带宽。
- **支持禁止转发/限制保存频道（`/login`）**：在 Bot 内按引导绑定一次个人账号会话后，直接发送频道/群组消息链接（支持公开频道、私有 `/c/...`、话题链接、整组相册，以及**区间批量链接**如 `https://t.me/c/123456789/100-115`）即可高速下载。
- **分片位图断点续传 + SQLite 队列持久化**：使用 `.part.meta` 记录每个 512KB 分片的落盘状态（单流回退也支持偏移续传），并将待下载队列持久化在 SQLite 中；容器重启、升级或断网重发均自动接着上次进度继续下。
- **全局实时限速 & 分时段自动切速**：
  - 所有并发任务与分片连接共享同一个异步令牌桶总上限，绝不抢占家人看剧/打游戏带宽；
  - 下载中途随时发 `/limit 5M`、`/limit 800K`、`/limit 20Mbps`、`/limit 0` 热生效且重启后保持；
  - 支持 `/schedule 20:00-01:00 2M` 跨午夜分时段自动限速（晚高峰自动降速、半夜自动解除限速全速屯片）。
- **交互式任务控制、在线改名与失败自愈**：每条进度卡片下方附带 **`✏️ 改名`** 与 **`❌ 取消下载`** 按钮，排队中、下载中甚至刚下完均可无损修改文件名；转发多视频相册自动按原显示顺序聚合入队并列出体积与时长，支持一键 **`✏️ 批量改名`**（自动命名 `_1`、`_2`，并支持 `倒序 <名称>` 或分行逐一命名）；支持 `/queue` 查看排队与失败列表、`/pause`（实时刷新进度卡）/ `/resume` / `/cancel_all`；网络闪断会自动保进度退避续传重试（2 次），重试仍失败时保留分片并提供 **`🔄 重试下载`** 一键重试按钮；启动上线自动注册 Telegram 斜杠命令菜单。
- **网络与代理诊断（`/ping`）**：一键探测 Mihomo 代理端口连通性、Bot / 个人会话 Telegram DC 延迟（min/avg/max）以及当前实测总下载速度。
- **配文（Caption）智能命名 & 灵活目录归类**：
  - 当视频没有原文件名或原名为 `video.mp4`、`IMG_1234.mp4`、纯数字等泛用名称时，自动提取消息配文第一行清洗后作为文件名；
  - 支持 `/dir flat`（平铺根目录）、`/dir channel`（按来源频道/群组自动建子目录）或 `/dir 动漫`（指定子目录）。
- **面向 NAS 影视库的贴心细节**：
  - 全程先写入 `.part` 临时文件，完整下载并校验字节大小无误后再原子重命名为正式视频文件，**防止飞牛影视 / Jellyfin / Emby / Plex 提前刮削半成品**；
  - 磁盘剩余空间保护红线（`MIN_FREE_SPACE_GB`，默认 20GB），容量不足前自动暂停并告警；
  - 支持广告/预览小视频过滤（`/filter size 5M`、`/filter duration 15`）、孤儿 `.part` 清理（`/clean`）、SQLite 自动去重、白名单鉴权以及 Telethon 闲置重连日志降噪。
- **代理 + Bot 同栈 Docker Compose**：内置可选的 `metacubex/mihomo` 容器（`socks5://mihomo:7890`），默认仅在 Docker 内网通信、不向宿主机局域网/公网暴露代理与面板端口，安全省心。

---

## 系统架构

```text
[你在 Telegram 转发视频 / 发送频道消息链接]
                      │
                      ▼（走同栈 Mihomo SOCKS5 代理或直连）
┌──────────────────────────────────────────────────────────┐
│  Docker Compose 栈（飞牛 fnOS / Linux NAS）               │
│                                                          │
│  ┌────────────────────┐     ┌─────────────────────────┐  │
│  │ tgbot-downloader   │────▶│ tgbot-mihomo（可选）     │  │
│  │ • Telethon+cryptg  │     │ • 混合代理端口 :7890     │  │
│  │ • 多线程分片续传     │     │ • 控制面板 API :9090     │  │
│  │ • 全局令牌桶限速     │     └─────────────────────────┘  │
│  │ • SQLite 队列与去重 │                                  │
│  └─────────┬──────────┘                                  │
└────────────┼─────────────────────────────────────────────┘
             ▼（.part + .part.meta 校验后原子重命名）
   飞牛 NAS 存储目录（/vol1/1000/Download/TG_Videos）
```

---

## 一、 提前准备 3 项凭证

1. **`BOT_TOKEN`**：在 Telegram 找 `@BotFather` 创建或获取你已有的 Bot Token。
2. **`API_ID` 与 `API_HASH`**：打开 [https://my.telegram.org](https://my.telegram.org) 登录账号，进入 `API development tools` 随便创建一个应用即可获取（用于走 MTProto 突破 20MB 限制）。
3. **`ALLOWED_USER_IDS`**：在 Telegram 向 `@userinfobot` 发送任意消息获取你自己的数字 ID（白名单，只响应你本人）。

---

## 二、 快速部署（飞牛 NAS / Docker Compose）

### 1. 准备配置文件

```bash
git clone https://github.com/Tsuki-07/fnos-tg-video-bot.git
cd fnos-tg-video-bot
cp .env.example .env
```

编辑 `.env`，填入你的 `BOT_TOKEN`、`API_ID`、`API_HASH`、`ALLOWED_USER_IDS` 以及 NAS 宿主机路径（`HOST_DOWNLOAD_DIR`、`HOST_DATA_DIR`、`HOST_MIHOMO_DIR`）。

如果使用同栈的 `Mihomo` 代理容器：

```bash
cp mihomo/config.example.yaml mihomo/config.yaml
# 将你的 Clash / Mihomo 节点或订阅配置写入 mihomo/config.yaml
# 请确保开启 allow-lan: true、bind-address: '*' 且 mixed-port: 7890
```

> 如果你的 NAS 宿主机已经能直连 Telegram 或配有旁路由透明代理，可将 `.env` 中的 `PROXY_HOST=` 留空，并按需移除 `docker-compose.yml` 中的 `mihomo` 服务。

### 2. 在飞牛 NAS 启动项目

1. 通过飞牛 **文件管理** 将整个项目目录（含 `.env` 和 `mihomo/config.yaml`）上传到 NAS，例如 `/vol1/1000/TGBot`。
2. 打开飞牛桌面 **Docker → Compose → 新增项目**，项目名称填 `tgbot`，路径选择 `/vol1/1000/TGBot`。
3. 勾选「创建后立即启动」，等待构建并启动完成。
4. 查看 `tgbot-downloader` 运行日志，看到以下输出即表示完全就绪：
   ```text
   Bot 已上线：@你的Bot用户名 (id=...)，下载目录：/downloads，全局限速：不限速
   ```

**在常规 Linux / Docker 环境下也可直接运行：**

```bash
docker compose up -d --build
docker compose logs -f tgbot
```

---

## 三、 日常使用与全部命令

| 指令 | 说明 |
| --- | --- |
| `/start`、`/help` | 查看保存模式、代理通道、限速/定时规则、过滤设置与全部可用命令 |
| `/status` | 查看队列运行/暂停状态、正在下载实时进度与速度、排队数、限速、个人会话与磁盘剩余空间 |
| `/queue` | 查看正在下载与排队等待的完整任务列表（含快捷取消/失败重试按钮） |
| `/ping` | 测试代理端口 TCP 连通性、Bot/个人会话 Telegram DC 延迟与当前总下载速度 |
| `/recent` | 查看最近下载的 10 个视频记录 |
| `/limit [速度]` | 查看或实时调整总下载限速（如 `/limit 5M`、`/limit 800K`、`/limit 20Mbps`、`/limit 0`） |
| `/schedule [时段 速度 [其余速度] \| off]` | 设置分时段自动切速（支持跨午夜，如 `/schedule 20:00-01:00 2M`、`/schedule off`） |
| `/pause` / `/resume` | 一键暂停或恢复全部下载（已下分片完整保留） |
| `/cancel_all` | 取消全部正在下载和排队的任务（单条任务可直接点进度卡片下的 `❌ 取消下载` 按钮） |
| `/dir [flat \| channel \| 子目录名]` | 切换平铺根目录、按频道/群组自动建子目录，或保存到指定子目录 |
| `/filter [size <体积> \| duration <秒数> \| off]` | 自动跳过小体积或短时长广告视频（如 `/filter size 5M`、`/filter duration 15`） |
| `/clean` | 清理孤儿 `.part` / `.part.meta` 残留临时文件（自动保护进行中与待续传任务） |
| `/login` / `/logout` / `/cancel` | 绑定、解绑或取消个人账号会话登录 |

### 如何下载「禁止转发 / 限制保存」频道的视频？

1. 向 Bot 发送 `/login`，按提示回复带国际区号的手机号（例如 `+8613800138000`）。
2. 收到 Telegram 登录验证码后，**务必加上字母前缀回复**（例如 `c 12345`），防止 Telegram 检测聊天里出现纯数字验证码而自动使其失效。
3. 如账号开启了两步验证（2FA），按提示回复云密码（验证完成后建议把聊天里的密码消息删掉）。
4. 复制禁止转发频道/群组中的消息链接直接发给 Bot：
   - 单条视频或整组相册：`https://t.me/c/123456789/456`
   - 只下载相册中的单个视频：`https://t.me/c/123456789/456?single`
   - 批量拉取区间内所有视频（单条最多 100 条消息）：`https://t.me/c/123456789/100-115`

---

## 四、 环境变量说明

完整配置项详见 [`.env.example`](./.env.example)：

- **Telegram 凭证**：`BOT_TOKEN`、`API_ID`、`API_HASH`、`ALLOWED_USER_IDS`
- **路径与权限**：`HOST_DOWNLOAD_DIR`、`HOST_DATA_DIR`、`HOST_APP_DIR`、`HOST_MIHOMO_DIR`、`PUID`、`PGID`、`TZ`
- **代理配置**：`PROXY_TYPE`（`socks5` / `socks4` / `http`）、`PROXY_HOST`、`PROXY_PORT`、`PROXY_USERNAME`、`PROXY_PASSWORD`
- **下载性能与保护**：
  - `MAX_CONCURRENT_DOWNLOADS`（默认 `2`）：同时下载任务数
  - `DOWNLOAD_WORKERS`（默认 `8`）：单个大视频的分片并发连接数
  - `PARALLEL_THRESHOLD_MB`（默认 `10`）：启用并发分片下载的文件大小阈值
  - `PROGRESS_INTERVAL_SEC`（默认 `5`）：进度消息刷新间隔（秒）
  - `DOWNLOAD_SPEED_LIMIT`（默认 `0`）：初始全局限速，如 `5M`、`800K`、`20Mbps`
  - `MIN_FREE_SPACE_GB`（默认 `20`）：磁盘剩余空间保护阈值（GB），设为 `0` 关闭
  - `MIN_VIDEO_SIZE_MB`（默认 `0`）、`MIN_VIDEO_DURATION_SEC`（默认 `0`）：默认视频过滤阈值
  - `TELETHON_LOG_LEVEL`（默认 `ERROR`）：屏蔽 Telethon 底层闲置重连刷屏日志

---

## 五、 本地单元测试

核心纯标准库模块（智能命名、区间链接解析、全局令牌桶限速、定时切速调度、分片位图续传与残留清理）均配有完整单元测试，无需安装第三方依赖即可直接运行：

```bash
python -m unittest discover -s tests -v
```

---

## 开源协议

本项目基于 [MIT License](./LICENSE) 开源。
