import json
import logging
import os
import shutil
import threading
import time

log = logging.getLogger("vtg.store")

DATA_DIR = os.environ.get("VTG_DATA_DIR") or os.path.join(os.path.dirname(__file__), "..", "data")
CONFIG_PATH = os.path.join(DATA_DIR, "config.json")
TOKEN_PATH = os.path.join(DATA_DIR, "web_token.json")
SESSION_NAME = "vtg"

DEFAULTS = {
    "owner_id": 0,
    "api_id": None,
    "api_hash": None,
    "bridge_group": None,
    "topics": {},
    "vk_profile_dir": None,
    "linked": {},
    "started_at": 0,
}


def _load():
    cfg = dict(DEFAULTS)
    data = None
    for p in (CONFIG_PATH, CONFIG_PATH + ".bak"):
        try:
            if os.path.exists(p) and os.path.getsize(p) > 0:
                with open(p, encoding="utf-8") as f:
                    data = json.load(f)
                if data:
                    break
        except (OSError, ValueError):
            data = None
    if data:
        cfg.update(data)
    return cfg


def _save(cfg):
    os.makedirs(DATA_DIR, exist_ok=True)
    tmp = CONFIG_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False, indent=1)
        f.flush()
        os.fsync(f.fileno())
    try:
        if os.path.getsize(CONFIG_PATH) > 0:
            with open(CONFIG_PATH, encoding="utf-8") as src:
                with open(CONFIG_PATH + ".bak", "w", encoding="utf-8") as dst:
                    shutil.copyfileobj(src, dst)
    except (OSError, ValueError):
        pass
    os.replace(tmp, CONFIG_PATH)


class Store:
    def __init__(self):
        self._lock = threading.Lock()
        self.cfg = _load()

    def get(self, key, default=None):
        with self._lock:
            return self.cfg.get(key, DEFAULTS.get(key, default))

    def set(self, key, value):
        with self._lock:
            self.cfg[key] = value
            _save(self.cfg)

    def topic_for(self, vk_peer: int) -> int | None:
        with self._lock:
            return self.cfg.get("linked", {}).get(str(vk_peer))

    def link(self, vk_peer: int, topic_id: int):
        with self._lock:
            linked = self.cfg.setdefault("linked", {})
            linked[str(vk_peer)] = topic_id
            _save(self.cfg)

    def unlink(self, vk_peer: int):
        with self._lock:
            linked = self.cfg.setdefault("linked", {})
            linked.pop(str(vk_peer), None)
            _save(self.cfg)

    def map_tg_vk(self, tg_id: int, vk_id: int):
        with self._lock:
            m = self.cfg.setdefault("msg_map", {})
            m[str(tg_id)] = vk_id
            m2 = self.cfg.setdefault("msg_map_vk", {})
            m2[str(vk_id)] = tg_id
            if len(m) > 2000:
                for k in list(m)[:1000]:
                    v = m.pop(k, None)
                    if v is not None:
                        m2.pop(str(v), None)
            _save(self.cfg)

    def vk_for_tg(self, tg_id: int) -> int | None:
        with self._lock:
            return self.cfg.get("msg_map", {}).get(str(tg_id))

    def map_vk_tg(self, vk_id: int, tg_id: int):
        with self._lock:
            m = self.cfg.setdefault("msg_map_vk", {})
            m[str(vk_id)] = tg_id
            if len(m) > 2000:
                for k in list(m)[:1000]:
                    m.pop(k, None)
            _save(self.cfg)


    def map_cmid_tg(self, cmid: int, tg_id: int):
        with self._lock:
            m = self.cfg.setdefault("cmid_map", {})
            m[str(cmid)] = tg_id
            if len(m) > 2000:
                for k in list(m)[:1000]:
                    m.pop(k, None)
            _save(self.cfg)

    def tg_for_cmid(self, cmid: int) -> int | None:
        with self._lock:
            return self.cfg.get("cmid_map", {}).get(str(cmid))

    def cmid_for_tg(self, tg_id: int):
        with self._lock:
            v = self.cfg.get("tg_cmid_map", {}).get(str(tg_id))
            return tuple(v) if isinstance(v, list) else (v, None)

    def map_tg_cmid(self, tg_id: int, cmid: int, peer: int | None = None):
        with self._lock:
            m = self.cfg.setdefault("tg_cmid_map", {})
            m[str(tg_id)] = [cmid, peer]
            if len(m) > 2000:
                for k in list(m)[:1000]:
                    m.pop(k, None)
            _save(self.cfg)

    def tg_for_vk(self, vk_id: int) -> int | None:
        with self._lock:
            return self.cfg.get("msg_map_vk", {}).get(str(vk_id))


S = Store()


def topic_title_from_update(res):
    if not isinstance(res, dict):
        return None, None
    if "result" in res and isinstance(res.get("result"), dict):
        res = res["result"]
    topic_id = None
    title = None
    for u in res.get("updates", []):
        if isinstance(u, dict) and u.get("_") == "updateNewChannelMessage":
            m = u.get("message", {})
            action = m.get("action", {})
            if action.get("_") == "messageActionTopicCreate":
                topic_id = m.get("id")
                title = action.get("title")
    return topic_id, title


def profile_dir() -> str:
    """Chromium profile with the logged-in VK web session."""
    return (S.get("vk_profile_dir") or os.environ.get("VTG_VK_PROFILE")
            or "/home/forget/VTG/data/vk_profile")


_refresher_lock = threading.Lock()
_refresher = None
_refresher_key = None


def get_refresher():
    """Shared TokenRefresher: one instance => one lock => one Chromium launch."""
    global _refresher, _refresher_key
    key = (os.path.abspath(profile_dir()), os.path.abspath(TOKEN_PATH))
    with _refresher_lock:
        if _refresher is None or _refresher_key != key:
            from vkover.auth import TokenRefresher, default_probe
            _refresher = TokenRefresher(profile_dir(), TOKEN_PATH, probe=default_probe)
            _refresher_key = key
            log.info("token refresher bound to profile %s", profile_dir())
        return _refresher


def _refresh_token(stale_token: str | None = None):
    """Refresh the VK web token through the shared single-flight refresher."""
    try:
        refresher = get_refresher()
    except Exception:
        log.exception("cannot build token refresher")
        return None
    try:
        token = refresher.refresh(stale_token=stale_token)
    except Exception as exc:
        log.warning("web token refresh raised: %s: %s", type(exc).__name__, str(exc)[:160])
        return None
    if not token:
        log.warning("web token refresh failed: %s", refresher.last_error or "unknown reason")
        return None
    log.info("web token refreshed and verified")
    return token


PROFILE_DIR = S.get("vk_profile_dir") or os.environ.get("VTG_VK_PROFILE") or "/home/forget/VTG/data/vk_profile"

_title_cache: dict = {}
_title_cache_at: dict = {}


def vk_peer_title(vk, peer_id: int) -> str:
    now = time.time()
    if peer_id in _title_cache and now - _title_cache_at.get(peer_id, 0) < 3600:
        return _title_cache[peer_id]
    title = _resolve_title(vk, peer_id)
    _title_cache[peer_id] = title
    _title_cache_at[peer_id] = now
    return title


def _resolve_title(vk, peer_id: int) -> str:
    for _ in range(2):
        try:
            if peer_id > 2_000_000_000:
                cid = peer_id - 2_000_000_000
                r = vk.request("messages.getConversationsById", peer_ids=peer_id)
                items = r.get("items", []) if isinstance(r, dict) else []
                cs = items[0].get("chat_settings", {}) if items else {}
                return cs.get("title") or f"chat_{cid}"
            if peer_id < 0:
                gid = -peer_id
                r = vk.request("groups.getById", group_ids=gid)
                grps = r.get("groups", []) if isinstance(r, dict) else []
                return grps[0].get("name") if grps else f"group_{gid}"
            r = vk.request("users.get", user_ids=peer_id)
            resp = r if isinstance(r, list) else r.get("items", r.get("response", []))
            u = resp[0] if isinstance(resp, list) and resp else {}
            name = f"{u.get('first_name', '')} {u.get('last_name', '')}".strip()
            return name or f"peer_{peer_id}"
        except Exception as exc:
            log.warning("title resolve failed for %s: %s", peer_id, str(exc)[:120])
            try:
                new = _refresh_token(stale_token=getattr(getattr(vk, "client", None), "token", None))
                if new:
                    vk.client.token = new
                    vk.client.reset_refresh_failures()
            except Exception:
                log.exception("title resolve refresh failed")
    return f"peer_{peer_id}"


def ts_fmt(ts: int) -> str:
    try:
        return time.strftime("%d.%m %H:%M", time.localtime(ts))
    except Exception:
        return ""
