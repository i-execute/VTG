import asyncio
import json
import os
import threading

import pytest

from vtg import core, store
from vtg.core import handle_tg_message, handle_tg_update
from vtg.vk import TG_TO_VK


class FakeMsg:
    def __init__(self, from_id=111111111, chat_id=-100123, text="привет",
                 topic=21, msg_id=6115, media=None, reply_to=None):
        self.from_id = from_id
        self.chat_id = chat_id
        self.text = text
        self.msg_id = msg_id
        self.media = media
        self.reply_to = reply_to if reply_to is not None else {"message_thread_id": topic}
        self.raw = {"message": {"message_thread_id": topic}, "msg_id": msg_id}


class FakeBridge:
    def __init__(self):
        self.sent = []
        self.reactions = []
        self.threads = []
        self.vk = None

    def send(self, peer_id, text, reply_to=None, tg_id=None):
        self.threads.append(threading.current_thread().name)
        self.sent.append((peer_id, text, reply_to, tg_id))
        return {"response": 1}

    def schedule_cmid_lookup(self, peer_id, tg_id):
        return None

    async def react(self, peer_id, cmid, reaction_id):
        self.reactions.append((peer_id, cmid, reaction_id))
        return True


@pytest.fixture
def bridge(monkeypatch):
    fake = FakeBridge()
    monkeypatch.setattr(core, "vk_bridge", fake)
    monkeypatch.setitem(store.S.cfg, "bridge_group", -100123)
    monkeypatch.setitem(store.S.cfg, "owner_id", 111111111)
    monkeypatch.setitem(store.S.cfg, "linked", {"111111111": 21})
    return fake


def test_message_is_forwarded_off_the_event_loop(bridge):
    asyncio.run(handle_tg_message(FakeMsg(text="тест")))
    assert bridge.sent == [(111111111, "тест", None, 6115)]
    assert bridge.threads and bridge.threads[0] != threading.main_thread().name


def test_message_from_foreign_user_is_dropped(bridge):
    asyncio.run(handle_tg_message(FakeMsg(from_id=123456)))
    assert bridge.sent == []


def test_message_without_topic_is_dropped(bridge):
    msg = FakeMsg()
    msg.reply_to = None
    msg.raw = {"message": {}}
    asyncio.run(handle_tg_message(msg))
    assert bridge.sent == []


def test_message_to_unlinked_topic_is_dropped(bridge):
    asyncio.run(handle_tg_message(FakeMsg(topic=999)))
    assert bridge.sent == []


def test_status_command_goes_to_the_chat_not_to_vk(bridge, monkeypatch):
    sent = []

    class FakeTG:
        async def resolve(self, peer):
            return peer

        async def send_plain(self, peer, text):
            sent.append(text)
            return True

    monkeypatch.setattr(core, "TG_S", FakeTG())
    asyncio.run(handle_tg_message(FakeMsg(text="/status")))
    assert sent and "111111111 → topic 21" in sent[0]
    assert bridge.sent == []


class FakeUpdate:
    def __init__(self, emoji="🔥", msg_id=4938, chat_id=-100123,
                 update_type="updateBotMessageReaction"):
        self.update_type = update_type
        self.msg_id = msg_id
        self.chat_id = chat_id
        self.raw_update = {"reactions": {"new_reactions": [{"emoticon": emoji}]}}
        self.reactions = {"new_reactions": [{"emoticon": emoji}]}


def test_reaction_is_mapped_to_vk(bridge, monkeypatch):
    monkeypatch.setitem(store.S.cfg, "tg_cmid_map", {"4938": [21199, 2000000002]})
    asyncio.run(handle_tg_update(FakeUpdate(emoji="🔥")))
    assert bridge.reactions == [(2000000002, 21199, TG_TO_VK["🔥"])]


def test_reaction_for_unknown_emoji_is_ignored(bridge, monkeypatch):
    monkeypatch.setitem(store.S.cfg, "tg_cmid_map", {"4938": [21199, 2000000002]})
    asyncio.run(handle_tg_update(FakeUpdate(emoji="🍕")))
    assert bridge.reactions == []


def test_reaction_outside_bridge_chat_is_ignored(bridge, monkeypatch):
    monkeypatch.setitem(store.S.cfg, "tg_cmid_map", {"4938": [21199, 2000000002]})
    asyncio.run(handle_tg_update(FakeUpdate(chat_id=-100999)))
    assert bridge.reactions == []


def test_example_config_is_valid_and_anonymous():
    path = os.path.join(os.path.dirname(os.path.abspath(store.__file__)),
                        "..", "data", "config.example.json")
    with open(path, encoding="utf-8") as f:
        cfg = json.load(f)
    for key in ("bridge_group", "owner_id", "vk_profile_dir", "linked", "topics"):
        assert key in cfg
    assert cfg["owner_id"] == "<telegram_user_id>"
    assert not str(cfg.get("api_hash", "")).startswith("0123456789abcdef")
