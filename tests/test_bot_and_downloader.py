"""Unit tests for hardened parallel downloader, bot queue/retry/reservation, and /ping."""

from __future__ import annotations

import asyncio
import importlib
import sys
import tempfile
import types
import unittest
from dataclasses import dataclass
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

# Reuse the stdlib aiosqlite shim if aiosqlite isn't installed locally.
import tests.test_db  # noqa: F401,E402


def _install_telethon_and_dotenv_shims_if_needed() -> None:
    if "dotenv" not in sys.modules:
        try:
            importlib.import_module("dotenv")
        except ImportError:
            dotenv_mod = types.ModuleType("dotenv")
            dotenv_mod.load_dotenv = lambda *a, **kw: None  # type: ignore[attr-defined]
            sys.modules["dotenv"] = dotenv_mod

    if "telethon" in sys.modules:
        return
    try:
        importlib.import_module("telethon")
        return
    except ImportError:
        pass

    telethon_mod = types.ModuleType("telethon")
    errors_mod = types.ModuleType("telethon.errors")
    network_mod = types.ModuleType("telethon.network")
    tl_mod = types.ModuleType("telethon.tl")
    tl_funcs_mod = types.ModuleType("telethon.tl.functions")
    tl_funcs_bots_mod = types.ModuleType("telethon.tl.functions.bots")
    tl_funcs_upload_mod = types.ModuleType("telethon.tl.functions.upload")
    tl_types_mod = types.ModuleType("telethon.tl.types")

    class _DummyButton:
        @staticmethod
        def inline(text: str, data: bytes = b"") -> dict[str, object]:
            return {"text": text, "data": data}

    class _DummyEvents:
        class NewMessage:
            class Event:
                pass

            def __init__(self, *args: object, **kwargs: object) -> None:
                pass

        class CallbackQuery:
            class Event:
                pass

            def __init__(self, *args: object, **kwargs: object) -> None:
                pass

    class _DummyTelegramClient:
        pass

    class _DummyMTProtoSender:
        pass

    class AuthKeyUnregisteredError(Exception):
        pass

    class FileMigrateError(Exception):
        def __init__(self, new_dc: int) -> None:
            super().__init__(f"migrate to {new_dc}")
            self.new_dc = new_dc

    class FileReferenceExpiredError(Exception):
        def __init__(self, request: object = None) -> None:
            super().__init__("file reference expired")

    class FloodWaitError(Exception):
        def __init__(self, seconds: int = 1) -> None:
            super().__init__(f"flood wait {seconds}")
            self.seconds = seconds

    class ChannelPrivateError(Exception):
        pass

    class MessageNotModifiedError(Exception):
        pass

    class PasswordHashInvalidError(Exception):
        pass

    class PhoneCodeExpiredError(Exception):
        pass

    class PhoneCodeInvalidError(Exception):
        pass

    class PhoneNumberInvalidError(Exception):
        pass

    class SessionPasswordNeededError(Exception):
        pass

    class DocumentAttributeAnimated:
        pass

    class DocumentAttributeFilename:
        def __init__(self, file_name: str) -> None:
            self.file_name = file_name

    class DocumentAttributeVideo:
        def __init__(self, duration: float = 0.0) -> None:
            self.duration = duration

    class Document:
        def __init__(
            self,
            *,
            id: int,
            size: int,
            mime_type: str = "video/mp4",
            dc_id: int = 2,
            access_hash: int = 1,
            file_reference: bytes = b"ref1",
            attributes: list[object] | None = None,
        ) -> None:
            self.id = id
            self.size = size
            self.mime_type = mime_type
            self.dc_id = dc_id
            self.access_hash = access_hash
            self.file_reference = file_reference
            self.attributes = attributes or []

    class Message:
        def __init__(
            self,
            *,
            id: int,
            chat_id: int = 100,
            document: Document | None = None,
            video: bool = True,
            raw_text: str = "",
            grouped_id: int | None = None,
            fwd_from: object = None,
        ) -> None:
            self.id = id
            self.chat_id = chat_id
            self.document = document
            self.video = video if document is not None else False
            self.raw_text = raw_text
            self.message = raw_text
            self.grouped_id = grouped_id
            self.fwd_from = fwd_from
            self.edits: list[tuple[str, object]] = []

        async def edit(self, text: str, **kwargs: object) -> None:
            self.edits.append((text, kwargs.get("buttons")))

    class InputDocumentFileLocation:
        def __init__(
            self,
            *,
            id: int,
            access_hash: int,
            file_reference: bytes,
            thumb_size: str = "",
        ) -> None:
            self.id = id
            self.access_hash = access_hash
            self.file_reference = file_reference
            self.thumb_size = thumb_size

    class GetFileRequest:
        def __init__(self, *, location: object, offset: int, limit: int) -> None:
            self.location = location
            self.offset = offset
            self.limit = limit

    class PingRequest:
        def __init__(self, *, ping_id: int) -> None:
            self.ping_id = ping_id

    class BotCommand:
        def __init__(self, *, command: str, description: str) -> None:
            self.command = command
            self.description = description

    class BotCommandScopeDefault:
        pass

    class SetBotCommandsRequest:
        def __init__(self, *, scope: object, lang_code: str, commands: list[object]) -> None:
            self.scope = scope
            self.lang_code = lang_code
            self.commands = commands

    telethon_mod.Button = _DummyButton  # type: ignore[attr-defined]
    telethon_mod.TelegramClient = _DummyTelegramClient  # type: ignore[attr-defined]
    telethon_mod.events = _DummyEvents  # type: ignore[attr-defined]

    errors_mod.AuthKeyUnregisteredError = AuthKeyUnregisteredError  # type: ignore[attr-defined]
    errors_mod.ChannelPrivateError = ChannelPrivateError  # type: ignore[attr-defined]
    errors_mod.FileMigrateError = FileMigrateError  # type: ignore[attr-defined]
    errors_mod.FileReferenceExpiredError = FileReferenceExpiredError  # type: ignore[attr-defined]
    errors_mod.FloodWaitError = FloodWaitError  # type: ignore[attr-defined]
    errors_mod.MessageNotModifiedError = MessageNotModifiedError  # type: ignore[attr-defined]
    errors_mod.PasswordHashInvalidError = PasswordHashInvalidError  # type: ignore[attr-defined]
    errors_mod.PhoneCodeExpiredError = PhoneCodeExpiredError  # type: ignore[attr-defined]
    errors_mod.PhoneCodeInvalidError = PhoneCodeInvalidError  # type: ignore[attr-defined]
    errors_mod.PhoneNumberInvalidError = PhoneNumberInvalidError  # type: ignore[attr-defined]
    errors_mod.SessionPasswordNeededError = SessionPasswordNeededError  # type: ignore[attr-defined]

    network_mod.MTProtoSender = _DummyMTProtoSender  # type: ignore[attr-defined]

    tl_funcs_mod.PingRequest = PingRequest  # type: ignore[attr-defined]
    tl_funcs_bots_mod.SetBotCommandsRequest = SetBotCommandsRequest  # type: ignore[attr-defined]
    tl_funcs_upload_mod.GetFileRequest = GetFileRequest  # type: ignore[attr-defined]

    tl_types_mod.BotCommand = BotCommand  # type: ignore[attr-defined]
    tl_types_mod.BotCommandScopeDefault = BotCommandScopeDefault  # type: ignore[attr-defined]
    tl_types_mod.Document = Document  # type: ignore[attr-defined]
    tl_types_mod.DocumentAttributeAnimated = DocumentAttributeAnimated  # type: ignore[attr-defined]
    tl_types_mod.DocumentAttributeFilename = DocumentAttributeFilename  # type: ignore[attr-defined]
    tl_types_mod.DocumentAttributeVideo = DocumentAttributeVideo  # type: ignore[attr-defined]
    tl_types_mod.InputDocumentFileLocation = InputDocumentFileLocation  # type: ignore[attr-defined]
    tl_types_mod.Message = Message  # type: ignore[attr-defined]

    sys.modules["telethon"] = telethon_mod
    sys.modules["telethon.errors"] = errors_mod
    sys.modules["telethon.network"] = network_mod
    sys.modules["telethon.tl"] = tl_mod
    sys.modules["telethon.tl.functions"] = tl_funcs_mod
    sys.modules["telethon.tl.functions.bots"] = tl_funcs_bots_mod
    sys.modules["telethon.tl.functions.upload"] = tl_funcs_upload_mod
    sys.modules["telethon.tl.types"] = tl_types_mod


_install_telethon_and_dotenv_shims_if_needed()

from telethon.errors import FileMigrateError, FileReferenceExpiredError, FloodWaitError, MessageNotModifiedError  # noqa: E402
from telethon.tl.types import Document, Message  # noqa: E402

import app.downloader as downloader_mod  # noqa: E402
from app.bot import ActiveProgressState, SpeedSmoother, VideoBotService, safe_edit_message  # noqa: E402
from app.commands import build_ping_report, handle_command  # noqa: E402
from app.config import Config  # noqa: E402
from app.db import DownloadDB  # noqa: E402
from app.links import ParsedMessageLink  # noqa: E402
from app.resume import ResumeBitmap, meta_path_for  # noqa: E402


class _FakeEvent:
    def __init__(
        self,
        *,
        sender_id: int = 1,
        chat_id: int = 100,
        message: Message | None = None,
    ) -> None:
        self.sender_id = sender_id
        self.chat_id = chat_id
        self.message = message or Message(id=1, chat_id=chat_id, document=None)
        self.raw_text = self.message.raw_text
        self.replies: list[Message] = []
        self._next_id = 500

    async def reply(self, text: str, buttons: object = None) -> Message:
        self._next_id += 1
        msg = Message(id=self._next_id, chat_id=self.chat_id, document=None, raw_text=text)
        msg.edits.append((text, buttons))
        self.replies.append(msg)
        return msg


class _FakeClient:
    def __init__(self, *, dc_id: int = 5, messages: dict[tuple[int | str, int], Message] | None = None) -> None:
        self.session = types.SimpleNamespace(dc_id=dc_id)
        self._messages = messages or {}
        self.sent_messages: list[Message] = []
        self._next_msg_id = 900
        self._connected = True
        self._authorized = True

    def is_connected(self) -> bool:
        return self._connected

    async def connect(self) -> None:
        self._connected = True

    async def is_user_authorized(self) -> bool:
        return self._authorized

    async def get_me(self) -> object:
        return types.SimpleNamespace(id=1, first_name="Tester", username="tester")

    async def __call__(self, request: object) -> object:
        return types.SimpleNamespace(ok=True, request=request)

    async def get_messages(self, peer: int | str, ids: int | list[int]) -> Message | list[Message | None] | None:
        if isinstance(ids, list):
            return [self._messages.get((peer, mid)) for mid in ids]
        return self._messages.get((peer, ids))

    async def send_message(self, chat_id: int, text: str, buttons: object = None) -> Message:
        self._next_msg_id += 1
        msg = Message(id=self._next_msg_id, chat_id=chat_id, document=None, raw_text=text)
        msg.edits.append((text, buttons))
        self.sent_messages.append(msg)
        return msg


def _make_config(root: Path, *, proxy_host: str | None = None, proxy_port: int | None = None) -> Config:
    return Config(
        bot_token="123:ABC",
        api_id=12345,
        api_hash="hash",
        allowed_user_ids=frozenset({1}),
        download_dir=root / "downloads",
        data_dir=root / "data",
        proxy_type="socks5" if proxy_host else None,
        proxy_host=proxy_host,
        proxy_port=proxy_port,
        proxy_username=None,
        proxy_password=None,
        max_concurrent_downloads=1,
        download_workers=4,
        parallel_threshold_bytes=1024,
        progress_interval_sec=2.0,
        download_speed_limit_bps=0,
        min_free_space_bytes=0,
    )


class DownloaderResilienceTests(unittest.IsolatedAsyncioTestCase):
    async def test_parallel_download_handles_file_migrate_and_dedupes_file_ref_refresh(self) -> None:
        payload = bytes(range(256)) * 8  # 2048 bytes -> 4 chunks of 512 bytes
        with tempfile.TemporaryDirectory() as tmp:
            part_path = Path(tmp) / "movie.mp4.part"
            final_path = Path(tmp) / "movie.mp4"
            doc = Document(id=77, size=len(payload), dc_id=2, file_reference=b"old_ref")
            msg = Message(id=10, chat_id=100, document=doc)

            refresh_calls = 0
            opened_dcs: list[int] = []
            closed_count = 0

            class _ClientStub:
                async def get_messages(self, chat_id: int, ids: int) -> Message:
                    nonlocal refresh_calls
                    refresh_calls += 1
                    await asyncio.sleep(0.02)
                    fresh_doc = Document(id=77, size=len(payload), dc_id=4, file_reference=b"fresh_ref")
                    return Message(id=ids, chat_id=chat_id, document=fresh_doc)

            class _FakeSender:
                def __init__(self, dc_id: int) -> None:
                    self.dc_id = dc_id
                    self._connected = True

                def is_connected(self) -> bool:
                    return self._connected

                async def disconnect(self) -> None:
                    nonlocal closed_count
                    self._connected = False
                    closed_count += 1

                async def send(self, req: object) -> object:
                    if self.dc_id == 2:
                        raise FileMigrateError(new_dc=4)
                    loc = getattr(req, "location")
                    if getattr(loc, "file_reference") == b"old_ref":
                        raise FileReferenceExpiredError()
                    offset = getattr(req, "offset")
                    limit = getattr(req, "limit")
                    return types.SimpleNamespace(bytes=payload[offset : offset + limit])

            async def _fake_open_sender(client: object, dc_id: int) -> _FakeSender:
                opened_dcs.append(dc_id)
                return _FakeSender(dc_id)

            with (
                patch.object(downloader_mod, "CHUNK_SIZE", 512),
                patch.object(downloader_mod, "_open_dc_sender", side_effect=_fake_open_sender),
            ):
                await downloader_mod.download_video_to_nas(
                    _ClientStub(),  # type: ignore[arg-type]
                    msg,
                    doc,
                    part_path,
                    final_path,
                    workers=2,
                    parallel_threshold_bytes=512,
                    file_unique_id="77",
                )

            self.assertEqual(final_path.read_bytes(), payload)
            self.assertFalse(part_path.exists())
            self.assertFalse(meta_path_for(part_path).exists())
            self.assertIn(2, opened_dcs)
            self.assertIn(4, opened_dcs)
            # Both workers hit FileReferenceExpiredError concurrently, but only 1 refresh RPC ran.
            self.assertEqual(refresh_calls, 1)
            self.assertEqual(closed_count, len(opened_dcs))

    async def test_parallel_download_preserves_partial_progress_on_mid_failure(self) -> None:
        payload = b"A" * 512 + b"B" * 512
        with tempfile.TemporaryDirectory() as tmp:
            part_path = Path(tmp) / "partial.mp4.part"
            final_path = Path(tmp) / "partial.mp4"
            doc = Document(id=88, size=len(payload), dc_id=2)
            msg = Message(id=11, chat_id=100, document=doc)

            class _FlakySender:
                def is_connected(self) -> bool:
                    return True

                async def disconnect(self) -> None:
                    pass

                async def send(self, req: object) -> object:
                    offset = getattr(req, "offset")
                    if offset == 0:
                        return types.SimpleNamespace(bytes=payload[:512])
                    raise ConnectionError("proxy dropped")

            async def _fake_open_sender(client: object, dc_id: int) -> _FlakySender:
                return _FlakySender()

            async def _fast_sleep(_: float) -> None:
                return None

            with (
                patch.object(downloader_mod, "CHUNK_SIZE", 512),
                patch.object(downloader_mod, "_open_dc_sender", side_effect=_fake_open_sender),
                patch.object(downloader_mod.asyncio, "sleep", side_effect=_fast_sleep),
            ):
                with self.assertRaises(RuntimeError):
                    await downloader_mod.download_video_to_nas(
                        object(),  # type: ignore[arg-type]
                        msg,
                        doc,
                        part_path,
                        final_path,
                        workers=2,
                        parallel_threshold_bytes=512,
                        file_unique_id="88",
                    )

            # Mid-download failure must NOT delete .part or .part.meta!
            self.assertTrue(part_path.exists())
            bm = ResumeBitmap.load(
                meta_path_for(part_path),
                file_unique_id="88",
                file_size=len(payload),
                chunk_size=512,
            )
            self.assertIsNotNone(bm)
            assert bm is not None
            self.assertEqual(bm.completed_bytes(), 512)
            self.assertEqual(bm.pending_parts(), [1])

    async def test_cross_dc_senders_export_auth_once_and_reuse_key(self) -> None:
        export_calls = 0
        connect_keys: list[object] = []

        class _ExportedSender:
            def __init__(self, auth_key: object) -> None:
                self.auth_key = auth_key
                self._connected = True

            async def connect(self, conn: object) -> None:
                connect_keys.append(self.auth_key)

            async def disconnect(self) -> None:
                self._connected = False

        class _ForeignDCClient:
            def __init__(self) -> None:
                self.session = types.SimpleNamespace(dc_id=5, auth_key="home_key")
                self._log = None
                self._proxy = None

            async def _get_dc(self, dc_id: int) -> object:
                return types.SimpleNamespace(id=dc_id, ip_address="149.154.167.50", port=443)

            def _connection(self, *args: object, **kwargs: object) -> object:
                return ("conn", args, kwargs)

            async def _create_exported_sender(self, dc_id: int) -> _ExportedSender:
                nonlocal export_calls
                export_calls += 1
                await asyncio.sleep(0.02)
                return _ExportedSender(auth_key=f"exported_dc{dc_id}_key")

        client = _ForeignDCClient()
        with patch.object(downloader_mod, "MTProtoSender", side_effect=lambda key, **kw: _ExportedSender(key)):
            # Two concurrent tasks each opening 4 senders to foreign DC 4 -> 8 senders total.
            s1, s2 = await asyncio.gather(
                downloader_mod._open_dc_senders(client, 4, 4),  # type: ignore[arg-type]
                downloader_mod._open_dc_senders(client, 4, 4),  # type: ignore[arg-type]
            )
            self.assertEqual(len(s1), 4)
            self.assertEqual(len(s2), 4)
            # ExportAuthorization / ImportAuthorization must run EXACTLY ONCE across all 8 senders!
            self.assertEqual(export_calls, 1)
            # The other 7 senders reused the cached auth_key directly.
            self.assertEqual(len(connect_keys), 7)
            self.assertTrue(all(k == "exported_dc4_key" for k in connect_keys))
            await downloader_mod._close_senders(s1 + s2)


class BotServiceAndCommandsTests(unittest.IsolatedAsyncioTestCase):
    async def test_speed_smoother_and_safe_edit(self) -> None:
        smoother = SpeedSmoother(initial_bytes=0, now=10.0, alpha=0.5)
        self.assertAlmostEqual(smoother.update(1000, now=11.0), 1000.0)
        # Second sample instant = 3000 B/s -> EMA = 0.5*3000 + 0.5*1000 = 2000 B/s
        self.assertAlmostEqual(smoother.update(4000, now=12.0), 2000.0)
        smoother.reset_sample(4000, now=20.0)
        self.assertAlmostEqual(smoother.update(6000, now=21.0), 2000.0)

        class _BadMsg:
            def __init__(self, exc: Exception) -> None:
                self._exc = exc

            async def edit(self, text: str, **kwargs: object) -> None:
                raise self._exc

        self.assertTrue(await safe_edit_message(_BadMsg(MessageNotModifiedError()), "hi"))  # type: ignore[arg-type]
        self.assertFalse(await safe_edit_message(_BadMsg(FloodWaitError(5)), "hi"))  # type: ignore[arg-type]
        self.assertFalse(await safe_edit_message(_BadMsg(RuntimeError("deleted")), "hi"))  # type: ignore[arg-type]

    async def test_batch_album_reserves_unique_paths_suppresses_spam_and_tracks_cancel(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg = _make_config(root)
            cfg.download_dir.mkdir(parents=True, exist_ok=True)
            db = DownloadDB(cfg.data_dir / "tgbot.db")
            await db.init()
            try:
                peer = -100999
                msgs = {
                    (peer, 10): Message(id=10, chat_id=peer, document=Document(id=101, size=2048), raw_text="合集标题", grouped_id=55),
                    (peer, 11): Message(id=11, chat_id=peer, document=Document(id=102, size=2048), raw_text="", grouped_id=55),
                    (peer, 12): Message(id=12, chat_id=peer, document=Document(id=103, size=2048), raw_text="", grouped_id=55),
                }
                bot_client = _FakeClient()
                user_client = _FakeClient(messages=msgs)
                service = VideoBotService(bot_client, cfg, db, user_client=user_client)  # type: ignore[arg-type]

                event = _FakeEvent()
                link = ParsedMessageLink(raw_url="https://t.me/c/999/10-12", peer=peer, msg_id=10, end_msg_id=12)
                await service._handle_links(event, [link])

                # Only ONE batch summary message was sent (no 3-message spam).
                self.assertEqual(len(event.replies), 1)
                self.assertIn("入队 3 个", event.replies[0].raw_text)

                # All 3 queued tasks reserved distinct filenames even though nothing touched disk yet!
                queued = service.list_queued_tasks()
                names = [t.final_path.name for t in queued]
                self.assertEqual(names, ["合集标题.mp4", "合集标题_2.mp4", "合集标题_3.mp4"])
                self.assertTrue(all(t.status_message is None for t in queued))
                self.assertEqual(service.queued_count, 3)

                # Cancelling one queued task updates queued_count immediately and frees its reserved path.
                self.assertTrue(await service.cancel_task("102"))
                self.assertEqual(service.queued_count, 2)
                self.assertNotIn(cfg.download_dir / "合集标题_2.mp4", service._all_reserved_paths())

                # /queue shows accurate count and remaining tasks.
                q_event = _FakeEvent()
                await handle_command(service, q_event, "/queue")  # type: ignore[arg-type]
                self.assertIn("排队等待（2）", q_event.replies[0].raw_text)
            finally:
                await db.close()

    async def test_auto_retry_manual_retry_and_pause_card_refresh(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg = _make_config(root)
            cfg.download_dir.mkdir(parents=True, exist_ok=True)
            db = DownloadDB(cfg.data_dir / "tgbot.db")
            await db.init()
            try:
                doc = Document(id=201, size=1024)
                src_msg = Message(id=20, chat_id=100, document=doc, raw_text="测试片")
                bot_client = _FakeClient(messages={(100, 20): src_msg})
                service = VideoBotService(bot_client, cfg, db)  # type: ignore[arg-type]
                service.AUTO_RETRY_DELAYS = (0.0, 0.0)

                # Test pause/resume immediately refreshes active cards.
                fake_card = Message(id=800, chat_id=100, document=None)
                from app.bot import VideoTask

                dummy_task = VideoTask(
                    source_client=bot_client,  # type: ignore[arg-type]
                    source_kind="bot",
                    message=src_msg,
                    doc=doc,
                    file_unique_id="active1",
                    target_filename="a.mp4",
                    subdir="",
                    part_path=cfg.download_dir / "a.mp4.part",
                    final_path=cfg.download_dir / "a.mp4",
                    reply_chat_id=100,
                    status_message=fake_card,
                )
                service._active_tasks["active1"] = dummy_task
                service._active_progress["active1"] = ActiveProgressState(512, 1024, 256.0)
                service.active_files["active1"] = "a.mp4"

                p_event = _FakeEvent()
                await handle_command(service, p_event, "/pause")  # type: ignore[arg-type]
                self.assertIn("已暂停", fake_card.edits[-1][0])
                await handle_command(service, p_event, "/resume")  # type: ignore[arg-type]
                self.assertIn("正在下载", fake_card.edits[-1][0])
                service._active_tasks.clear()
                service._active_progress.clear()
                service.active_files.clear()

                # Test failing all auto-retries -> persisted in failed_tasks -> manual retry succeeds.
                attempts = 0

                async def _flaky_dl(*args: object, **kwargs: object) -> None:
                    nonlocal attempts
                    attempts += 1
                    final_path: Path = args[4]  # type: ignore[assignment]
                    if attempts <= 3:
                        raise ConnectionError("temporary failure")
                    final_path.write_bytes(b"z" * 1024)

                with (
                    patch("app.bot.download_video_to_nas", side_effect=_flaky_dl),
                    self.assertLogs("app.bot", level="WARNING"),
                ):
                    service.start_workers()
                    try:
                        ev = _FakeEvent()
                        await service._enqueue_video(ev, src_msg, bot_client, "bot", (doc, "demo.mp4"))  # type: ignore[arg-type]
                        await asyncio.wait_for(service.queue.join(), timeout=5.0)

                        # 1 initial + 2 auto retries = 3 attempts -> failed_tasks populated
                        self.assertEqual(attempts, 3)
                        failed = await db.get_failed_task("201")
                        self.assertIsNotNone(failed)

                        # Trigger manual retry button -> attempt #4 succeeds!
                        outcome = await service.retry_failed_task("201")
                        self.assertEqual(outcome, "queued")
                        await asyncio.wait_for(service.queue.join(), timeout=5.0)

                        self.assertEqual(attempts, 4)
                        self.assertTrue((cfg.download_dir / "demo.mp4").exists())
                        self.assertIsNone(await db.get_failed_task("201"))
                        rec = await db.get_by_unique_id("201")
                        self.assertIsNotNone(rec)
                    finally:
                        await service.stop_workers()
            finally:
                await db.close()

    async def test_ping_report_checks_proxy_tcp_and_mtproto_rtt(self) -> None:
        server = await asyncio.start_server(lambda r, w: w.close(), "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        try:
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                cfg = _make_config(root, proxy_host="127.0.0.1", proxy_port=port)
                db = DownloadDB(cfg.data_dir / "tgbot.db")
                await db.init()
                try:
                    bot_client = _FakeClient(dc_id=5)
                    user_client = _FakeClient(dc_id=2)
                    service = VideoBotService(bot_client, cfg, db, user_client=user_client)  # type: ignore[arg-type]

                    report = await build_ping_report(service)
                    self.assertIn("代理端口", report)
                    self.assertIn("可达", report)
                    self.assertIn("Bot 会话 (DC5)", report)
                    self.assertIn("个人会话 (DC2)", report)
                finally:
                    await db.close()
        finally:
            server.close()
            await server.wait_closed()

    async def test_forwarded_album_aggregates_videos_shares_caption_and_filters_small(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg = _make_config(root)
            cfg.download_dir.mkdir(parents=True, exist_ok=True)
            db = DownloadDB(cfg.data_dir / "tgbot.db")
            await db.init()
            try:
                bot_client = _FakeClient()
                # Filter out small videos (< 5000 B)
                service = VideoBotService(
                    bot_client, cfg, db, min_video_size_bytes=5000  # type: ignore[arg-type]
                )
                service.ALBUM_DEBOUNCE_SEC = 0.05

                m1 = Message(id=101, chat_id=100, document=Document(id=301, size=20_000), raw_text="转发合集", grouped_id=888)
                m2 = Message(id=102, chat_id=100, document=Document(id=302, size=15_000), raw_text="", grouped_id=888)
                m3 = Message(id=103, chat_id=100, document=Document(id=303, size=1_000), raw_text="", grouped_id=888)
                e1 = _FakeEvent(message=m1)
                e2 = _FakeEvent(message=m2)
                e3 = _FakeEvent(message=m3)

                await service._handle_incoming_message(e1)  # type: ignore[arg-type]
                await service._handle_incoming_message(e2)  # type: ignore[arg-type]
                await service._handle_incoming_message(e3)  # type: ignore[arg-type]
                await asyncio.sleep(0.15)

                # Two large videos queued with shared caption; small 1000B video skipped!
                queued = service.list_queued_tasks()
                self.assertEqual([t.final_path.name for t in queued], ["转发合集.mp4", "转发合集_2.mp4"])
                self.assertEqual(len(e1.replies), 1)
                self.assertIn("入队 2 个", e1.replies[0].raw_text)
                self.assertIn("按过滤跳过 1 个", e1.replies[0].raw_text)
            finally:
                await db.close()

    async def test_single_forwarded_channel_video_expands_full_album_and_handles_caption_links(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg = _make_config(root)
            cfg.download_dir.mkdir(parents=True, exist_ok=True)
            db = DownloadDB(cfg.data_dir / "tgbot.db")
            await db.init()
            try:
                peer = -100123456
                # Original channel album has 3 videos (one small)
                channel_msgs = {
                    (peer, 50): Message(id=50, chat_id=peer, document=Document(id=401, size=30_000), raw_text="频道相册", grouped_id=777),
                    (peer, 51): Message(id=51, chat_id=peer, document=Document(id=402, size=25_000), raw_text="", grouped_id=777),
                    (peer, 52): Message(id=52, chat_id=peer, document=Document(id=403, size=500), raw_text="", grouped_id=777),
                    (peer, 99): Message(id=99, chat_id=peer, document=Document(id=499, size=40_000), raw_text="附带链接视频"),
                }
                bot_client = _FakeClient()
                user_client = _FakeClient(messages=channel_msgs)
                service = VideoBotService(
                    bot_client, cfg, db, user_client=user_client, min_video_size_bytes=5000  # type: ignore[arg-type]
                )

                # User only forwarded 1 bubble (msg 50) from that channel album, plus a link in caption!
                fwd_meta = types.SimpleNamespace(
                    from_id=types.SimpleNamespace(channel_id=123456),
                    channel_post=50,
                )
                fwd_msg = Message(
                    id=200,
                    chat_id=100,
                    document=Document(id=401, size=30_000),
                    raw_text="频道相册 https://t.me/c/123456/99",
                    fwd_from=fwd_meta,
                )
                ev = _FakeEvent(message=fwd_msg)
                await service._handle_incoming_message(ev)  # type: ignore[arg-type]

                # Expanded 2 big videos from original album + 1 video from caption link (small 500B skipped)!
                queued = service.list_queued_tasks()
                fids = [t.file_unique_id for t in queued]
                self.assertEqual(fids, ["401", "402", "499"])
                self.assertTrue(any("检测到原频道相册" in r.raw_text for r in ev.replies))
            finally:
                await db.close()

    async def test_rename_queued_active_and_completed_tasks(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg = _make_config(root)
            cfg.download_dir.mkdir(parents=True, exist_ok=True)
            db = DownloadDB(cfg.data_dir / "tgbot.db")
            await db.init()
            try:
                bot_client = _FakeClient()
                service = VideoBotService(bot_client, cfg, db)  # type: ignore[arg-type]

                # 1) Queued task rename (moves existing .part + .meta and updates DB & card)
                doc_q = Document(id=501, size=2048)
                msg_q = Message(id=51, chat_id=100, document=doc_q, raw_text="原排队视频")
                ev_q = _FakeEvent(message=msg_q)
                await service._enqueue_video(ev_q, msg_q, bot_client, "bot", (doc_q, "old_q.mp4"))  # type: ignore[arg-type]
                q_task = service._queued_tasks["501"]
                q_task.part_path.write_bytes(b"partial")
                meta_path_for(q_task.part_path).write_text("{}", encoding="utf-8")

                ok, new_name, tag = await service.rename_single_task("501", "新排队名")
                self.assertTrue(ok)
                self.assertEqual(new_name, "新排队名.mp4")
                self.assertEqual(tag, "queued")
                self.assertTrue((cfg.download_dir / "新排队名.mp4.part").exists())
                self.assertTrue(meta_path_for(cfg.download_dir / "新排队名.mp4.part").exists())
                pending = await db.list_pending_tasks()
                self.assertEqual(pending[0].target_filename, "新排队名.mp4")

                # 2) Active mid-download rename: downloader finishes into new final_path!
                started_evt = asyncio.Event()
                release_evt = asyncio.Event()

                async def _paused_dl(*args: object, **kwargs: object) -> Path:
                    part_path: Path = args[3]  # type: ignore[assignment]
                    final_path: Path = args[4]  # type: ignore[assignment]
                    provider = kwargs.get("final_path_provider")
                    part_path.write_bytes(b"d" * 2048)
                    started_evt.set()
                    await release_evt.wait()
                    resolved = provider() if callable(provider) else final_path
                    part_path.replace(resolved)
                    return resolved

                with patch("app.bot.download_video_to_nas", side_effect=_paused_dl):
                    service.start_workers()
                    try:
                        await asyncio.wait_for(started_evt.wait(), timeout=5.0)
                        ok_a, active_name, tag_a = await service.rename_single_task("501", "下载中改名")
                        self.assertTrue(ok_a)
                        self.assertEqual(active_name, "下载中改名.mp4")
                        self.assertEqual(tag_a, "active")
                        # Active .part path stayed untouched while final_path updated!
                        self.assertEqual(service._active_tasks["501"].part_path.name, "新排队名.mp4.part")
                        self.assertEqual(service._active_tasks["501"].final_path.name, "下载中改名.mp4")

                        release_evt.set()
                        await asyncio.wait_for(service.queue.join(), timeout=5.0)
                    finally:
                        await service.stop_workers()

                self.assertTrue((cfg.download_dir / "下载中改名.mp4").exists())
                rec = await db.get_by_unique_id("501")
                self.assertIsNotNone(rec)
                assert rec is not None
                self.assertEqual(rec.file_name, "下载中改名.mp4")

                # 3) Post-completion rename on NAS + DB
                ok_c, done_name, tag_c = await service.rename_single_task("501", "完成后再改名")
                self.assertTrue(ok_c)
                self.assertEqual(done_name, "完成后再改名.mp4")
                self.assertEqual(tag_c, "completed")
                self.assertTrue((cfg.download_dir / "完成后再改名.mp4").exists())
                self.assertFalse((cfg.download_dir / "下载中改名.mp4").exists())
                rec2 = await db.get_by_unique_id("501")
                assert rec2 is not None
                self.assertEqual(rec2.file_name, "完成后再改名.mp4")
            finally:
                await db.close()

    async def test_batch_rename_order_reverse_and_multiline_with_mixed_states(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg = _make_config(root)
            cfg.download_dir.mkdir(parents=True, exist_ok=True)
            db = DownloadDB(cfg.data_dir / "tgbot.db")
            await db.init()
            try:
                bot_client = _FakeClient()
                service = VideoBotService(bot_client, cfg, db)  # type: ignore[arg-type]
                service.ALBUM_DEBOUNCE_SEC = 0.03

                # Forward 2-video album in order msg 601 (part 1), msg 602 (part 2)
                m1 = Message(id=601, chat_id=100, document=Document(id=701, size=10_000), raw_text="合集原名", grouped_id=909)
                m2 = Message(id=602, chat_id=100, document=Document(id=702, size=12_000), raw_text="", grouped_id=909)
                e1 = _FakeEvent(message=m1)
                e2 = _FakeEvent(message=m2)
                await service._handle_incoming_message(e1)  # type: ignore[arg-type]
                await service._handle_incoming_message(e2)  # type: ignore[arg-type]
                await asyncio.sleep(0.1)

                # Batch summary registered a BatchGroup with 2 items
                self.assertEqual(len(service._batches), 1)
                batch_id = next(iter(service._batches.keys()))

                # Simulate video 1 already finished on disk while video 2 is still queued
                t1 = service._queued_tasks.pop("701")
                service._in_flight_ids.discard("701")
                service._release_paths("701")
                t1.final_path.write_bytes(b"v1")
                await db.record_download("701", t1.final_path.name, str(t1.final_path), 2)
                await db.remove_pending_task("701")

                # 1) Normal batch rename -> _1, _2
                ok, res, err = await service.rename_batch_tasks(batch_id, "海贼王剧场版")
                self.assertTrue(ok, err)
                self.assertEqual([r[1] for r in res], ["海贼王剧场版_1.mp4", "海贼王剧场版_2.mp4"])
                self.assertTrue((cfg.download_dir / "海贼王剧场版_1.mp4").exists())
                self.assertEqual(service._queued_tasks["702"].final_path.name, "海贼王剧场版_2.mp4")

                # 2) Reverse batch rename -> swaps _1 <-> _2 cleanly without _2_2!
                ok_rev, res_rev, err_rev = await service.rename_batch_tasks(batch_id, "倒序 海贼王剧场版")
                self.assertTrue(ok_rev, err_rev)
                self.assertEqual([r[1] for r in res_rev], ["海贼王剧场版_2.mp4", "海贼王剧场版_1.mp4"])
                self.assertTrue((cfg.download_dir / "海贼王剧场版_2.mp4").exists())
                self.assertEqual(service._queued_tasks["702"].final_path.name, "海贼王剧场版_1.mp4")

                # 3) Multi-line per-item rename
                ok_ml, res_ml, err_ml = await service.rename_batch_tasks(batch_id, "上集\n下集")
                self.assertTrue(ok_ml, err_ml)
                self.assertEqual([r[1] for r in res_ml], ["上集.mp4", "下集.mp4"])
                self.assertTrue((cfg.download_dir / "上集.mp4").exists())
                self.assertEqual(service._queued_tasks["702"].final_path.name, "下集.mp4")

                # 4) /cancel cancels active rename state
                from app.bot import RenameState
                service._rename_states[1] = RenameState(kind="batch", target_id=batch_id)
                cancel_ev = _FakeEvent()
                await handle_command(service, cancel_ev, "/cancel")  # type: ignore[arg-type]
                self.assertNotIn(1, service._rename_states)
                self.assertIn("已取消修改文件名", cancel_ev.replies[0].raw_text)
            finally:
                await db.close()


if __name__ == "__main__":
    unittest.main()
