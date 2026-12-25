"""Personal Telegram Userbot session login state machine."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from telethon import TelegramClient, events
from telethon.errors import (
    FloodWaitError,
    PasswordHashInvalidError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    PhoneNumberInvalidError,
    SessionPasswordNeededError,
)


@dataclass
class LoginState:
    step: str  # "phone" | "code" | "password"
    phone: str = ""
    phone_code_hash: str = ""


def format_user_identity(me: object) -> str:
    username = getattr(me, "username", None)
    first_name = getattr(me, "first_name", None) or "Telegram 用户"
    if username:
        return f"{first_name} (@{username})"
    return f"{first_name} (id={getattr(me, 'id', '?')})"


class LoginManager:
    """Manages interactive /login, /logout, and /cancel flow for optional Userbot session."""

    def __init__(
        self,
        user_client: TelegramClient | None,
        ensure_connected: Callable[[], Awaitable[TelegramClient]],
    ) -> None:
        self._user_client = user_client
        self._ensure_connected = ensure_connected
        self._states: dict[int, LoginState] = {}

    def is_active(self, sender_id: int) -> bool:
        return sender_id in self._states

    def cancel(self, sender_id: int) -> bool:
        return self._states.pop(sender_id, None) is not None

    async def get_status_text(self) -> str:
        if self._user_client is None:
            return "未启用"
        try:
            user_client = await self._ensure_connected()
            if not await user_client.is_user_authorized():
                return "未登录（发送 `/login` 绑定后可解析禁止转发链接）"
            me = await user_client.get_me()
            return f"已登录：{format_user_identity(me)}"
        except Exception as exc:
            return f"状态异常（{exc}）"

    async def start_login(self, event: events.NewMessage.Event, sender_id: int) -> None:
        if self._user_client is None:
            await event.reply("⚠️ 当前未配置个人账号会话客户端。")
            return
        try:
            user_client = await self._ensure_connected()
            if await user_client.is_user_authorized():
                me = await user_client.get_me()
                await event.reply(
                    f"✅ 个人账号已登录：{format_user_identity(me)}\n"
                    "如需解绑或换号，请先发送 `/logout`。"
                )
                return
        except Exception as exc:
            await event.reply(f"❌ 连接 Telegram 失败：`{exc}`")
            return

        self._states[sender_id] = LoginState(step="phone")
        await event.reply(
            "📱 **绑定个人账号会话（用于下载禁止转发的视频链接）**\n"
            "请回复你的 Telegram 手机号（需带国家区号，例如 `+8613800138000`），或发送 `/cancel` 取消："
        )

    async def logout(self, event: events.NewMessage.Event, sender_id: int) -> None:
        self._states.pop(sender_id, None)
        if self._user_client is None:
            await event.reply("当前没有个人账号会话。")
            return
        try:
            user_client = await self._ensure_connected()
            if await user_client.is_user_authorized():
                await user_client.log_out()
                await user_client.connect()
                await event.reply("✅ 已退出并清理个人账号会话。之后转发功能不受影响，需要时可再 `/login`。")
            else:
                await event.reply("当前本来就未登录个人账号会话。")
        except Exception as exc:
            await event.reply(f"❌ 退出登录失败：`{exc}`")

    async def handle_input(
        self, event: events.NewMessage.Event, sender_id: int, text: str
    ) -> None:
        state = self._states.get(sender_id)
        if state is None:
            return

        try:
            user_client = await self._ensure_connected()
        except Exception as exc:
            self._states.pop(sender_id, None)
            await event.reply(f"❌ 连接 Telegram 失败，已取消登录：`{exc}`")
            return

        if state.step == "phone":
            phone = "".join(ch for ch in text if ch.isdigit() or ch == "+")
            if not phone or len(phone) < 7:
                await event.reply(
                    "⚠️ 手机号格式不对，请带国家区号重新输入（例如 `+8613800138000`），或发送 `/cancel` 取消。"
                )
                return
            try:
                sent = await user_client.send_code_request(phone)
            except PhoneNumberInvalidError:
                await event.reply("⚠️ 手机号无效，请检查区号后重试，或发送 `/cancel` 取消。")
                return
            except FloodWaitError as exc:
                self._states.pop(sender_id, None)
                await event.reply(f"⏳ 触发 Telegram 发送频率限制，请等待 {exc.seconds} 秒后再发 `/login`。")
                return
            except Exception as exc:
                self._states.pop(sender_id, None)
                await event.reply(f"❌ 发送验证码失败：`{exc}`")
                return

            self._states[sender_id] = LoginState(
                step="code",
                phone=phone,
                phone_code_hash=sent.phone_code_hash,
            )
            await event.reply(
                "📩 验证码已发送到你的 Telegram 客户端。\n"
                "⚠️ **重要提示**：直接在 Telegram 聊天里发纯数字验证码可能会被官方判定为泄漏而立即失效，"
                "请**加上字母前缀或空格**回复，例如 `c 12345`（我会自动提取数字）。"
            )
            return

        if state.step == "code":
            code = "".join(ch for ch in text if ch.isdigit())
            if not code:
                await event.reply("⚠️ 没有识别到数字验证码，请像 `c 12345` 这样重新发送，或 `/cancel` 取消。")
                return
            try:
                await user_client.sign_in(
                    phone=state.phone,
                    code=code,
                    phone_code_hash=state.phone_code_hash,
                )
            except SessionPasswordNeededError:
                self._states[sender_id] = LoginState(step="password", phone=state.phone)
                await event.reply(
                    "🔐 你的账号开启了两步验证（2FA），请回复你的云密码（验证完成后会自动尝试清理或请自行删掉，或发送 `/cancel` 取消）："
                )
                return
            except PhoneCodeInvalidError:
                await event.reply("⚠️ 验证码不正确，请核对后加上前缀再试一次（例如 `c 12345`）。")
                return
            except PhoneCodeExpiredError:
                self._states.pop(sender_id, None)
                await event.reply("⚠️ 验证码已过期，请重新发送 `/login` 获取新验证码。")
                return
            except FloodWaitError as exc:
                self._states.pop(sender_id, None)
                await event.reply(f"⏳ 触发 Telegram 频率限制，请等待 {exc.seconds} 秒后再试。")
                return
            except Exception as exc:
                self._states.pop(sender_id, None)
                await event.reply(f"❌ 登录失败：`{exc}`")
                return

            self._states.pop(sender_id, None)
            me = await user_client.get_me()
            await event.reply(
                f"✅ **个人账号登录成功**：{format_user_identity(me)}\n"
                "现在遇到禁止转发的视频，直接「复制消息链接」发给我就能高速存进飞牛 NAS！"
            )
            return

        if state.step == "password":
            deleted_pwd = False
            try:
                await event.delete()
                deleted_pwd = True
            except Exception:
                deleted_pwd = False

            try:
                await user_client.sign_in(password=text)
            except PasswordHashInvalidError:
                await event.reply("⚠️ 两步验证密码不正确，请重新输入或发送 `/cancel` 取消。")
                return
            except Exception as exc:
                self._states.pop(sender_id, None)
                await event.reply(f"❌ 两步验证失败：`{exc}`")
                return

            self._states.pop(sender_id, None)
            me = await user_client.get_me()
            pwd_hint = (
                "（已自动删除你的密码消息）"
                if deleted_pwd
                else "建议顺手把上面那条两步验证密码消息删掉。"
            )
            await event.reply(
                f"✅ **个人账号登录成功**：{format_user_identity(me)}\n"
                f"{pwd_hint}现在可以直接发禁止转发的视频链接给我了！"
            )
