import asyncio
import json

import pytest

from vtg import store
from vtg.store import Store, topic_title_from_update, ts_fmt


@pytest.fixture
def fresh_store(tmp_path, monkeypatch):
    monkeypatch.setattr(store, "DATA_DIR", str(tmp_path))
    monkeypatch.setattr(store, "CONFIG_PATH", str(tmp_path / "config.json"))
    monkeypatch.setattr(store, "TOKEN_PATH", str(tmp_path / "web_token.json"))
    return Store()


def test_store_returns_defaults_when_config_missing(fresh_store):
    assert fresh_store.get("bridge_group") is None
    assert fresh_store.get("topics") == {}
    assert fresh_store.get("unknown-key", "fallback") == "fallback"


def test_store_set_persists_and_writes_backup(fresh_store, tmp_path):
    fresh_store.set("bridge_group", -100123)
    fresh_store.set("bridge_group", -100124)
    assert json.loads((tmp_path / "config.json").read_text())["bridge_group"] == -100124
    assert (tmp_path / "config.json.bak").exists()
    reloaded = Store()
    assert reloaded.get("bridge_group") == -100124


def test_store_recovers_from_corrupted_config(fresh_store, tmp_path):
    (tmp_path / "config.json").write_text("{not json")
    (tmp_path / "config.json.bak").write_text(json.dumps({"bridge_group": -100999}))
    reloaded = Store()
    assert reloaded.get("bridge_group") == -100999


def test_store_empty_config_falls_back_to_backup(fresh_store, tmp_path):
    (tmp_path / "config.json").write_text("")
    (tmp_path / "config.json.bak").write_text(json.dumps({"bridge_group": -7}))
    assert Store().get("bridge_group") == -7


def test_message_maps_roundtrip(fresh_store):
    fresh_store.map_tg_vk(1390, 8733)
    assert fresh_store.vk_for_tg(1390) == 8733
    assert fresh_store.tg_for_vk(8733) == 1390
    fresh_store.map_vk_tg(500, 900)
    assert fresh_store.tg_for_vk(500) == 900
    fresh_store.map_tg_cmid(4938, 21199, 2000000002)
    assert fresh_store.cmid_for_tg(4938) == (21199, 2000000002)
    fresh_store.map_cmid_tg(21199, 4938)
    assert fresh_store.tg_for_cmid(21199) == 4938


def test_links_are_added_and_removed(fresh_store):
    fresh_store.link(111111111, 21)
    assert fresh_store.topic_for(111111111) == 21
    fresh_store.unlink(111111111)
    assert fresh_store.topic_for(111111111) is None


def test_maps_are_trimmed(fresh_store):
    for i in range(2100):
        fresh_store.map_tg_vk(i, i + 1)
    assert len(fresh_store.get("msg_map")) <= 1100


def test_topic_title_from_update_parses_topic_create():
    res = {"updates": [{"_": "updateNewChannelMessage", "message": {
        "id": 21, "action": {"_": "messageActionTopicCreate", "title": "Иван"}}}]}
    assert topic_title_from_update(res) == (21, "Иван")
    assert topic_title_from_update(None) == (None, None)
    assert topic_title_from_update({"updates": []}) == (None, None)


def test_ts_fmt_handles_bad_values():
    assert ts_fmt(0)
    assert isinstance(ts_fmt(None), str)
    assert ts_fmt("not-a-timestamp") == ""


def test_profile_dir_prefers_config_then_env(monkeypatch):
    monkeypatch.setitem(store.S.cfg, "vk_profile_dir", "/custom/profile")
    assert store.profile_dir() == "/custom/profile"
    monkeypatch.setitem(store.S.cfg, "vk_profile_dir", None)
    monkeypatch.setenv("VTG_VK_PROFILE", "/env/profile")
    assert store.profile_dir() == "/env/profile"


def test_get_refresher_is_singleton(monkeypatch, tmp_path):
    monkeypatch.setattr(store, "_refresher", None)
    monkeypatch.setattr(store, "_refresher_key", None)
    monkeypatch.setitem(store.S.cfg, "vk_profile_dir", str(tmp_path / "prof"))
    first = store.get_refresher()
    second = store.get_refresher()
    assert first is second
    assert first.profile_dir == str(tmp_path / "prof")


def test_refresh_token_passes_stale_token(monkeypatch):
    calls = []

    class FakeRefresher:
        last_error = None

        def refresh(self, stale_token=None):
            calls.append(stale_token)
            return "verified-token"

    monkeypatch.setattr(store, "get_refresher", lambda: FakeRefresher())
    assert store._refresh_token(stale_token="dead") == "verified-token"
    assert calls == ["dead"]


def test_refresh_token_returns_none_and_logs_reason(monkeypatch, caplog):
    class FakeRefresher:
        last_error = "localStorage still holds the expired token"

        def refresh(self, stale_token=None):
            return None

    monkeypatch.setattr(store, "get_refresher", lambda: FakeRefresher())
    with caplog.at_level("WARNING"):
        assert store._refresh_token(stale_token="dead") is None
    assert "localStorage still holds the expired token" in caplog.text


def test_refresh_token_survives_refresher_crash(monkeypatch):
    class Boom:
        def refresh(self, stale_token=None):
            raise RuntimeError("playwright exploded")

    monkeypatch.setattr(store, "get_refresher", lambda: Boom())
    assert store._refresh_token() is None


def test_resolve_title_refreshes_token_on_auth_error(monkeypatch):
    class FakeClient:
        token = "dead"

        def reset_refresh_failures(self):
            pass

    class FakeVK:
        client = FakeClient()

        def __init__(self):
            self.calls = 0

        def request(self, method, **kw):
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("VK API error 5: access_token has expired")
            return [{"first_name": "Иван", "last_name": "Петров"}]

    monkeypatch.setattr(store, "_refresh_token", lambda stale_token=None: "ok")
    vk = FakeVK()
    assert store._resolve_title(vk, 123) == "Иван Петров"
    assert vk.client.token == "ok"


def test_resolve_title_falls_back_to_placeholder(monkeypatch):
    class FakeVK:
        class client:
            token = "dead"

        def request(self, method, **kw):
            raise RuntimeError("VK API error 5")

    monkeypatch.setattr(store, "_refresh_token", lambda stale_token=None: None)
    assert store._resolve_title(FakeVK(), 555) == "peer_555"
