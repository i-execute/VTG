import threading
import time

import pytest

from vkover import TokenExpired, VKError

from vtg_helpers import expired, make_bridge, run
from vtg import store


def test_send_records_random_id_and_maps_message(monkeypatch):
    bridge, refresher = make_bridge(monkeypatch, responses=[{"response": 8733}])
    bridge.send(111111111, "привет", tg_id=1390)
    method, peer_id, text, kw = bridge.vk.calls[0]
    assert method == "send_full" and peer_id == 111111111 and text == "привет"
    assert isinstance(kw["random_id"], int) and kw["random_id"] > 0
    assert store.S.vk_for_tg(1390) == 8733
    assert refresher.stales == []


def test_send_retries_with_same_random_id_after_refresh(monkeypatch):
    bridge, refresher = make_bridge(monkeypatch, responses=[expired(), {"response": 42}])
    result = bridge.send(1, "x")
    assert result == {"response": 42}
    assert len(bridge.vk.calls) == 2
    first, second = bridge.vk.calls[0][3], bridge.vk.calls[1][3]
    assert first["random_id"] == second["random_id"]
    assert refresher.stales == ["tok"]
    assert bridge.vk.client.token == "fresh"


def test_send_raises_when_refresh_returns_nothing(monkeypatch, caplog):
    bridge, refresher = make_bridge(monkeypatch, tokens=(), responses=[expired()])
    with caplog.at_level("WARNING"):
        with pytest.raises(TokenExpired):
            bridge.send(1, "x")
    assert "refresh returned nothing on error 5" in caplog.text
    assert len(bridge.vk.calls) == 1


def test_send_does_not_retry_non_auth_errors(monkeypatch):
    bridge, refresher = make_bridge(
        monkeypatch, responses=[VKError(100, "one of the parameters specified was missing")])
    with pytest.raises(VKError):
        bridge.send(1, "x")
    assert len(bridge.vk.calls) == 1
    assert refresher.stales == []


def test_send_keeps_reply_to(monkeypatch):
    bridge, _ = make_bridge(monkeypatch, responses=[{"response": 5}])
    bridge.send(1, "x", reply_to=777)
    assert bridge.vk.calls[0][3]["reply_to"] == 777


def test_react_retries_once_after_refresh(monkeypatch):
    bridge, refresher = make_bridge(monkeypatch, responses=[expired(), {"response": 1}])
    assert run(bridge.react(1, 555, 4)) is True
    assert [c[0] for c in bridge.vk.calls] == ["messages.sendReaction"] * 2
    assert bridge.vk.calls[0][1]["cmid"] == 555
    assert refresher.stales == ["tok"]


def test_react_returns_false_when_refresh_fails(monkeypatch):
    bridge, _ = make_bridge(monkeypatch, tokens=(), responses=[expired()])
    assert run(bridge.react(1, 555, 4)) is False


def test_vk_call_retries_once(monkeypatch):
    bridge, _ = make_bridge(monkeypatch)
    attempts = []

    def flaky():
        attempts.append(1)
        if len(attempts) == 1:
            raise expired()
        return "ok"

    monkeypatch.setattr(bridge, "_refresh", lambda: "fresh")
    assert bridge._vk_call(flaky) == "ok"
    assert len(attempts) == 2


def test_send_album_sends_photos_with_refresh(monkeypatch, tmp_path):
    bridge, refresher = make_bridge(monkeypatch, responses=[expired(), {"response": 99}])
    paths = []
    for i in range(2):
        p = tmp_path / f"p{i}.jpg"
        p.write_bytes(b"jpeg")
        paths.append(str(p))
    assert run(bridge.send_album(1, paths, "album")) == {"response": 99}
    assert bridge.vk.calls[0][0] == "send_photos"
    assert refresher.stales == ["tok"]
    assert not any(p.exists() for p in [tmp_path / "p0.jpg", tmp_path / "p1.jpg"])


def test_probe_me_refreshes_when_startup_token_is_dead(monkeypatch):
    bridge, refresher = make_bridge(monkeypatch)
    bridge.vk._me = expired()
    monkeypatch.setattr(bridge, "_refresh", lambda: "fresh")
    bridge.vk._me = {"id": 5}
    assert bridge._probe_me() == {"id": 5}


def test_probe_me_logs_error_when_refresh_fails(monkeypatch, caplog):
    bridge, _ = make_bridge(monkeypatch)
    bridge.vk._me = expired()
    monkeypatch.setattr(bridge, "_refresh", lambda: None)
    with caplog.at_level("ERROR"):
        assert bridge._probe_me() is None
    assert "startup refresh returned nothing" in caplog.text


def test_token_alive_swallows_probe_errors(monkeypatch):
    bridge, _ = make_bridge(monkeypatch)

    def boom(token):
        raise RuntimeError("probe down")

    bridge._probe = boom
    assert bridge._token_alive() is False


def test_is_auth_error_variants():
    from vtg.vk import VKBridge

    assert VKBridge._is_auth_error(TokenExpired(5, "expired"))
    assert VKBridge._is_auth_error(VKError(1110, "token expired"))
    assert VKBridge._is_auth_error(RuntimeError("VK API error 5: authorization failed"))
    assert not VKBridge._is_auth_error(VKError(100, "bad param"))


def test_proactive_refresh_validates_before_reporting_ok(monkeypatch, caplog):
    bridge, _ = make_bridge(monkeypatch)
    state = {"alive": False}
    bridge._probe = lambda token: state["alive"]

    def fake_refresh(stale_token=None):
        state["alive"] = True
        return "fresh"

    monkeypatch.setattr(store, "_refresh_token", fake_refresh)
    with caplog.at_level("INFO"):
        thread = threading.Thread(target=bridge._run_refresh, daemon=True)
        thread.start()
        time.sleep(0.2)
        bridge.stop()
        thread.join(5)
    assert not thread.is_alive()
    assert "proactive token refresh ok (validated)" in caplog.text


def test_proactive_skips_refresh_when_token_is_alive(monkeypatch, caplog):
    bridge, refresher = make_bridge(monkeypatch, probe=True)
    with caplog.at_level("INFO"):
        thread = threading.Thread(target=bridge._run_refresh, daemon=True)
        thread.start()
        time.sleep(0.1)
        bridge.stop()
        thread.join(5)
    assert "proactive token check: token is alive" in caplog.text
    assert refresher.stales == []


def test_proactive_keeps_token_when_probe_is_inconclusive(monkeypatch, caplog):
    bridge, refresher = make_bridge(monkeypatch, probe=None)
    with caplog.at_level("WARNING"):
        thread = threading.Thread(target=bridge._run_refresh, daemon=True)
        thread.start()
        time.sleep(0.1)
        bridge.stop()
        thread.join(5)
    assert "inconclusive" in caplog.text
    assert refresher.stales == []


def test_token_state_distinguishes_unknown_from_dead(monkeypatch):
    bridge, _ = make_bridge(monkeypatch)
    bridge._probe = lambda token: None
    assert bridge._token_state() == "unknown"
    assert bridge._token_alive() is False
    bridge._probe = lambda token: False
    assert bridge._token_state() == "dead"
    bridge._probe = lambda token: True
    assert bridge._token_state() == "alive"


def test_proactive_reports_failure_reason(monkeypatch, caplog):
    bridge, _ = make_bridge(monkeypatch, probe=False, tokens=())
    with caplog.at_level("ERROR"):
        thread = threading.Thread(target=bridge._run_refresh, daemon=True)
        thread.start()
        time.sleep(0.1)
        bridge.stop()
        thread.join(5)
    assert "proactive token refresh failed" in caplog.text


def test_longpoll_restarts_after_token_refresh(monkeypatch):
    bridge, refresher = make_bridge(monkeypatch, probe=lambda token: token == "fresh")
    calls = {"run": 0}

    def second_run():
        calls["run"] += 1
        bridge.stop()
        return None

    bridge.vk.run_effects = [expired(), second_run]
    thread = threading.Thread(target=bridge._run_lp, daemon=True)
    thread.start()
    thread.join(10)
    assert not thread.is_alive()
    assert refresher.stales == ["tok"]
    assert bridge.vk.client.token == "fresh"
    assert calls["run"] == 1


def test_bridge_stop_event_releases_threads(monkeypatch):
    bridge, _ = make_bridge(monkeypatch, interval=60)
    thread = threading.Thread(target=bridge._run_refresh, daemon=True)
    thread.start()
    bridge.stop()
    thread.join(5)
    assert not thread.is_alive()
