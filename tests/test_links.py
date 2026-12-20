"""Unit tests for Telegram message link parsing."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.links import ParsedMessageLink, extract_telegram_links, parse_telegram_link


class LinkParserTests(unittest.TestCase):
    def test_private_channel_and_topic_links(self) -> None:
        self.assertEqual(
            parse_telegram_link("https://t.me/c/1234567890/45"),
            ParsedMessageLink(
                raw_url="https://t.me/c/1234567890/45",
                peer=-1001234567890,
                msg_id=45,
                single=False,
            ),
        )
        self.assertEqual(
            parse_telegram_link("t.me/c/987654321/12/345?single"),
            ParsedMessageLink(
                raw_url="https://t.me/c/987654321/12/345?single",
                peer=-100987654321,
                msg_id=345,
                single=True,
            ),
        )

    def test_public_channel_and_group_links(self) -> None:
        self.assertEqual(
            parse_telegram_link("https://t.me/some_channel/88"),
            ParsedMessageLink(
                raw_url="https://t.me/some_channel/88",
                peer="some_channel",
                msg_id=88,
                single=False,
            ),
        )
        self.assertEqual(
            parse_telegram_link("https://telegram.me/some_group/5/99"),
            ParsedMessageLink(
                raw_url="https://telegram.me/some_group/5/99",
                peer="some_group",
                msg_id=99,
                single=False,
            ),
        )

    def test_ignores_invite_and_non_message_links(self) -> None:
        self.assertIsNone(parse_telegram_link("https://t.me/+AbCdEfG"))
        self.assertIsNone(parse_telegram_link("https://t.me/joinchat/AbCdEfG"))
        self.assertIsNone(parse_telegram_link("https://t.me/some_channel"))
        self.assertIsNone(parse_telegram_link("https://example.com/c/123/45"))

    def test_extract_telegram_links_deduplicates_in_order(self) -> None:
        text = (
            "看看这几个视频：\n"
            "https://t.me/c/111222/10\n"
            "重复的 https://t.me/c/111222/10。\n"
            "第二个 https://t.me/demo_pub/20?single！\n"
            "邀请链接 https://t.me/+xyz"
        )
        links = extract_telegram_links(text)
        self.assertEqual(len(links), 2)
        self.assertEqual((links[0].peer, links[0].msg_id), (-100111222, 10))
        self.assertEqual((links[1].peer, links[1].msg_id, links[1].single), ("demo_pub", 20, True))

    def test_range_links_and_safety_cap(self) -> None:
        r1 = parse_telegram_link("https://t.me/c/123456789/100-105")
        self.assertIsNotNone(r1)
        assert r1 is not None
        self.assertTrue(r1.is_range)
        self.assertEqual(r1.iter_message_ids(), [100, 101, 102, 103, 104, 105])

        # Reversed range normalizes automatically
        r2 = parse_telegram_link("https://t.me/pub_chan/50-48")
        self.assertIsNotNone(r2)
        assert r2 is not None
        self.assertEqual(r2.iter_message_ids(), [48, 49, 50])

        # Identical bounds collapse to single message
        r3 = parse_telegram_link("https://t.me/c/123456789/10/77-77")
        self.assertIsNotNone(r3)
        assert r3 is not None
        self.assertFalse(r3.is_range)
        self.assertEqual(r3.msg_id, 77)

        # Oversized range (> 100 messages) is rejected
        self.assertIsNone(parse_telegram_link("https://t.me/c/123456789/1-500"))


if __name__ == "__main__":
    unittest.main()
