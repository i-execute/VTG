import asyncio
import threading

from vkover import TokenExpired, VKError


def run(coro):
    return asyncio.run(coro)


class FakeClient:
    def __init__(self, token="tok"):
        self.token = token
        self._refresh_failures = 0
        self.last_refresh_error = None
        self._http = None

    def reset_refresh_failures(self):
        self._refresh_failures = 0
        self.last_refresh_error = None


class FakeVK:
    """Stand-in for VKover: scripted responses, no HTTP, no Long Poll."""

    def __init__(self, token="tok"):
        self.client = FakeClient(token)
        self.calls = []
        self.responses = []
        self._me = {"id": 1, "first_name": "Test"}
        self.run_effects = []
        self.last_pts = 0
        self.on_pts = None

    @property
    def me(self):
        if isinstance(self._me, Exception):
            raise self._me
        return self._me

    def _next(self):
        if not self.responses:
            return {"response": 1}
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    def send_full(self, peer_id, text, **kw):
        self.calls.append(("send_full", peer_id, text, kw))
        return self._next()

    def request(self, method, **kw):
        self.calls.append((method, kw))
        return self._next()

    def send_photo(self, peer_id, path, text=""):
        self.calls.append(("send_photo", peer_id, path, text))
        return self._next()

    def send_video(self, peer_id, path, text=""):
        self.calls.append(("send_video", peer_id, path, text))
        return self._next()

    def send_photos(self, peer_id, paths, text=""):
        self.calls.append(("send_photos", peer_id, tuple(paths), text))
        return self._next()

    def run(self, catch_up=True):
        effect = self.run_effects.pop(0) if self.run_effects else None
        if isinstance(effect, Exception):
            raise effect
        if callable(effect):
            return effect()
        return None


class FakeRefresher:
    def __init__(self, tokens=("fresh-token-value",)):
        self.tokens = list(tokens)
        self.stales = []
        self.last_error = None

    def refresh(self, stale_token=None):
        self.stales.append(stale_token)
        if not self.tokens:
            self.last_error = "no more tokens in script"
            return None
        return self.tokens.pop(0)

    def hook(self):
        def _h(client):
            return self.refresh(stale_token=getattr(client, "token", None))
        return _h


def make_bridge(monkeypatch, token="tok", me=None, probe=True, tokens=("fresh",),
                interval=0.01, responses=None):
    from vtg import store
    from vtg.vk import VKBridge

    bridge = VKBridge.__new__(VKBridge)
    bridge.vk = FakeVK(token)
    bridge.vk.responses = list(responses or [])
    bridge.vk._me = me if me is not None else {"id": 1}
    bridge._probe = (lambda tok: probe) if not callable(probe) else probe
    bridge._stop = threading.Event()
    bridge._sent = set()
    bridge._refresh_interval = interval
    bridge.me = None
    refresher = FakeRefresher(tokens)

    def _fake_refresh(stale_token=None):
        new = refresher.refresh(stale_token=stale_token)
        if new:
            bridge.vk.client.token = new
            bridge.vk.client.reset_refresh_failures()
        return new

    monkeypatch.setattr(store, "_refresh_token", _fake_refresh)
    return bridge, refresher


def expired():
    return TokenExpired(5, "User authorization failed: access_token has expired.")
