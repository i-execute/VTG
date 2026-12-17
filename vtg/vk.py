import asyncio
import logging
import os
import threading
import time

from vkover import VKError, VKover
from vkover.auth import TokenRefresher, default_probe

try:
    from vkover.api import new_random_id
except ImportError:
    def new_random_id() -> int:
        """Fallback for a VKover build without the shared helper."""
        return int(time.time() * 1000) % 2 ** 31
from vkover.client import AUTH_CODES
from vkover.handlers import NewMessage

from .store import S, TOKEN_PATH, vk_peer_title, ts_fmt
from .tg import TG_S, ensure_topic

log = logging.getLogger("vtg.vk")


VK_REACTIONS = {1: "❤", 2: "🔥", 3: "🤣", 4: "👍", 5: "💩", 6: "🤨", 7: "😢", 8: "🤬", 9: "👎", 10: "👌", 11: "😁", 12: "🤔", 13: "🙏", 14: "😘", 15: "😍", 16: "🎉", 17: "🤡"}
TG_TO_VK = {"❤": 1, "🔥": 2, "🤣": 3, "😂": 3, "👍": 4, "💩": 5, "🤨": 6, "🤔": 12, "😢": 7, "😭": 7, "🤬": 8, "😡": 8, "👎": 9, "👌": 10, "😁": 11, "🙏": 13, "😘": 14, "😍": 15, "🥰": 15, "🎉": 16, "🤡": 17, "🤩": 15, "🤯": 2, "😱": 7, "🥱": 12, "🥴": 11, "👏": 11, "🖤": 1, "💯": 4, "💪": 4, "😅": 3, "☀": 16, "⚡": 2, "🏆": 16, "🤝": 13}


class VKBridge:
    def __init__(self, token: str, profile_dir: str | None, *, refresher=None,
                 probe=None, refresh_interval: float | None = None):
        refresher = refresher or (TokenRefresher(profile_dir, TOKEN_PATH) if profile_dir else None)
        self.vk = VKover(token, token_refresher=refresher)
        self.vk.last_pts = int(S.get("vk_pts") or 0)
        self.vk.on_pts = lambda p: S.set("vk_pts", p)
        self._probe = probe or default_probe
        self._stop = threading.Event()
        self._sent: set = set()
        self._refresh_interval = float(
            refresh_interval or S.get("token_refresh_interval") or 1500)
        self.me = self._probe_me()

    def _probe_me(self):
        try:
            return self.vk.me
        except Exception as exc:
            log.warning("VK token is not usable at startup (%s); refreshing", str(exc)[:140])
            if self._refresh():
                try:
                    self.vk._me = None
                    return self.vk.me
                except Exception:
                    log.exception("VK still unusable after startup refresh")
            else:
                log.error("startup refresh returned nothing: %s", self.last_refresh_error)
            return None

    @property
    def last_refresh_error(self) -> str:
        return getattr(getattr(self.vk, "client", None), "last_refresh_error", None) or "unknown"

    def _refresh(self):
        """Single entry point: refresh + install token + reset failure counter."""
        from .store import _refresh_token
        stale = getattr(self.vk.client, "token", None)
        new = _refresh_token(stale_token=stale)
        if new:
            self.vk.client.token = new
            self.vk.client.reset_refresh_failures()
        return new

    def _token_state(self) -> str:
        """alive / dead / unknown (probe could not decide — do not churn)."""
        try:
            verdict = self._probe(self.vk.client.token)
        except Exception:
            log.exception("token probe failed")
            return "unknown"
        if verdict is True:
            return "alive"
        if verdict is None:
            return "unknown"
        return "dead"

    def _token_alive(self) -> bool:
        return self._token_state() == "alive"

    @staticmethod
    def _is_auth_error(exc: Exception) -> bool:
        code = getattr(exc, "code", None)
        if code in AUTH_CODES:
            return True
        text = str(exc).lower()
        return "error 5" in text or "expired" in text or "authorization failed" in text

    def _vk_call(self, fn, *args, **kwargs):
        """Run a VK call; on auth error refresh once and retry the same call."""
        for attempt in range(2):
            try:
                return fn(*args, **kwargs)
            except Exception as exc:
                if attempt or not self._is_auth_error(exc):
                    raise
                log.warning("VK auth error (%s), refreshing token", str(exc)[:140])
                if not self._refresh():
                    raise
        return None

    def stop(self):
        """Ask background threads to exit."""
        self._stop.set()

    def start(self, loop: asyncio.AbstractEventLoop):
        def _raw(u):
            try:
                asyncio.run_coroutine_threadsafe(self._on_raw(u), loop).result()
            except Exception:
                log.exception("raw dispatch failed")
        self.vk.dispatcher.on_raw(_raw)
        threading.Thread(target=self._run_lp, daemon=True, name="vk-lp").start()
        threading.Thread(target=self._run_refresh, daemon=True, name="vk-refresh").start()

    def _run_refresh(self):
        interval = self._refresh_interval
        log.info("proactive token refresh every %.0fs", interval)
        if self._token_state() == "dead":
            log.warning("proactive: token is dead at startup, refreshing now")
            if self._refresh() and self._token_alive():
                log.info("proactive token refresh ok (validated)")
            else:
                log.error("proactive startup refresh failed: %s", self.last_refresh_error)
        while not self._stop.wait(interval):
            state = self._token_state()
            if state == "alive":
                log.info("proactive token check: token is alive")
                continue
            if state == "unknown":
                log.warning("proactive token check inconclusive, keeping current token")
                continue
            log.warning("proactive: VK rejects the current token, refreshing")
            if self._refresh() and self._token_alive():
                log.info("proactive token refresh ok (validated)")
                continue
            log.error("proactive token refresh failed: %s", self.last_refresh_error)
            self._stop.wait(60)

    def _run_lp(self):
        backoff = 5.0
        while not self._stop.is_set():
            try:
                self.vk.run()
                if self._stop.is_set():
                    return
                log.warning("vk lp: run() returned without error, restarting")
            except Exception as exc:
                log.error("vk lp: %s: %s", type(exc).__name__, str(exc)[:150])
            if self._stop.is_set():
                return
            http = getattr(self.vk.client, "_http", None)
            if http is not None and getattr(http, "is_closed", False):
                log.warning("vk lp: http session was closed, reopening")
                self.vk.client.reopen()
            if self._token_state() == "dead":
                log.warning("vk lp: token looks dead, refreshing before restart")
                if not self._refresh():
                    log.error("vk lp: refresh failed (%s), retry in %.0fs",
                              self.last_refresh_error, backoff)
                    self._stop.wait(backoff)
                    backoff = min(backoff * 2, 120)
                    continue
                log.info("vk token refreshed, restarting LP")
            backoff = 5.0
            self._stop.wait(1.0)

    def schedule_cmid_lookup(self, peer_id: int, tg_id: int):
        async def _job():
            try:
                await asyncio.sleep(2)
                r = await asyncio.to_thread(self._vk_call, self.vk.request,
                                            "messages.getHistory", peer_id=peer_id, count=5)
                for m in r.get("items", []):
                    if m.get("out"):
                        S.map_tg_cmid(tg_id, m.get("conversation_message_id"), peer_id)
                        return
            except Exception:
                log.exception("cmid lookup failed")
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(_job())
        except RuntimeError:
            pass

    async def react(self, peer_id: int, cmid: int, reaction_id: int):
        try:
            await asyncio.to_thread(self._vk_call, self.vk.request,
                                    "messages.sendReaction", peer_id=peer_id,
                                    cmid=cmid, reaction_id=reaction_id)
            return True
        except Exception as e:
            log.error("vk react: %s", str(e)[:120])
            return False

    async def _on_vk_reaction(self, u: list):
        try:
            peer_id = u[2]
            cmid = u[3]
            rid = (u[4] if len(u) <= 11 else u[-1]) if len(u) > 4 else None
            if rid is None:
                return
            from_id = None
            for extra in u[5:]:
                if isinstance(extra, dict):
                    from_id = extra.get("from")
                    break
            tg_id = S.tg_for_cmid(cmid)
            if not tg_id:
                return
            emoji = VK_REACTIONS.get(rid)
            if not emoji:
                return
            grp = S.get("bridge_group")
            tid = S.topic_for(peer_id)
            if tid and grp:
                await TG_S.core.bot_req("setMessageReaction", chat_id=grp, message_id=tg_id, reaction=[{"type": "emoji", "emoji": emoji}])
                log.info("reaction vk->tg cmid=%s -> tg=%s %s", cmid, tg_id, emoji)
        except Exception:
            log.exception("vk reaction failed")

    async def _on_raw(self, u: list):
        try:
            code = u[0]
            if code != 4:
                log.info("LP event code=%s u=%s", code, str(u)[:160])
            if code == 601:
                await self._on_vk_reaction(u)
                return
            if code != 4:
                return
            f = u[1:]
            if len(f) < 5:
                return
            msg_id, flags, peer_id, ts, text = f[0], f[1], f[2], f[3], (f[4] if len(f) > 4 else "")
            out = bool(flags & 2)
            from_id = None
            reply_vk = None
            for extra in f[5:]:
                if isinstance(extra, dict):
                    if from_id is None:
                        from_id = extra.get("from")
                    if reply_vk is None:
                        reply_vk = extra.get("reply_msg_id") or extra.get("reply_to")
                    break
            if msg_id in self._sent:
                return
            if from_id is None:
                from_id = peer_id if peer_id < 2_000_000_000 else 0
            if out:
                who = "✎ я"
            else:
                who = "__LATER__"
            body = text if text else ""
            media_paths = []
            self._pending_sticker = None
            try:
                full = await asyncio.to_thread(self._vk_call, self.vk.request,
                                               "messages.getById", message_ids=msg_id)
                items = full.get("items", []) if isinstance(full, dict) else []
                if who == "__LATER__" and items:
                    real_from = items[0].get("from_id") or 0
                    who = (await asyncio.to_thread(vk_peer_title, self.vk, real_from)
                           if (peer_id > 2_000_000_000 and real_from) else "")
                elif who == "__LATER__":
                    who = ""
                if items:
                    stack = [items[0]]
                    all_atts = []
                    while stack:
                        m = stack.pop(0)
                        stack.extend(m.get("fwd_messages", []) or [])
                        all_atts.extend(m.get("attachments", []) or [])
                    for a in all_atts:
                        ph = a.get("photo")
                        if isinstance(ph, dict) and ph.get("sizes"):
                            big = max(ph["sizes"], key=lambda s: s.get("width", 0) or 0)
                            if big.get("url"):
                                p = f"/tmp/vtg_up_{msg_id}_{len(media_paths)}.jpg"
                                import httpx as _hx
                                d = _hx.get(big["url"], timeout=90, follow_redirects=True)
                                if d.status_code == 200 and d.content:
                                    with open(p, "wb") as fh:
                                        fh.write(d.content)
                                    media_paths.append(p)
                        vid = a.get("video")
                        if isinstance(vid, dict):
                            files = vid.get("files", {})
                            vurl = files.get("mp4_1080") or files.get("mp4_720") or files.get("mp4_480") or files.get("mp4_360")
                            if vurl:
                                p = f"/tmp/vtg_up_{msg_id}_{len(media_paths)}.mp4"
                                import httpx as _hx
                                d = _hx.get(vurl, timeout=300, follow_redirects=True)
                                if d.status_code == 200 and d.content:
                                    with open(p, "wb") as fh:
                                        fh.write(d.content)
                                    media_paths.append(p)
                        st = a.get("sticker")
                        if isinstance(st, dict):
                            imgs = st.get("images") or []
                            anims = st.get("animations") or []
                            src = None
                            if anims:
                                src = max(anims, key=lambda s: s.get("width", 0) or 0).get("url")
                            if not src and imgs:
                                src = max(imgs, key=lambda s: s.get("width", 0) or 0).get("url")
                            if src:
                                import httpx as _hx
                                from PIL import Image as _PILImage
                                try:
                                    d = _hx.get(src, timeout=90, follow_redirects=True)
                                    if d.status_code == 200 and d.content:
                                        pngp = f"/tmp/vtg_up_{msg_id}_st.png"
                                        with open(pngp, "wb") as fh:
                                            fh.write(d.content)
                                        webp = pngp.replace(".png", ".webp")
                                        im = _PILImage.open(pngp)
                                        if im.mode not in ("RGBA", "RGB"):
                                            im = im.convert("RGBA")
                                        im.save(webp, "WEBP", quality=85, method=4)
                                        self._pending_sticker = webp
                                except Exception:
                                    log.exception("sticker download failed")
            except Exception:
                log.exception("vk media fetch failed")
            text_out = f"{who}: {body}".strip() if who else body
            tid = await ensure_topic(self.vk, peer_id)
            if tid and getattr(self, "_pending_sticker", None) and not media_paths:
                webp = self._pending_sticker
                self._pending_sticker = None
                grp = S.get("bridge_group")
                sid = await TG_S.send_sticker_to_topic(grp, tid, webp, reply_to_msg_id=reply_tg)
                if sid:
                    S.map_vk_tg(msg_id, sid)
                S.set(f"last_tg_{peer_id}", tid)
                log.info("relayed sticker peer=%s -> topic=%s", peer_id, tid)
                return
            if tid:
                grp = S.get("bridge_group")
                peer = await TG_S.resolve(grp)
                reply_tg = S.tg_for_vk(reply_vk) if reply_vk else None
                if media_paths:
                    sent_id = await TG_S.send_media_to_topic(grp, tid, text_out, media_paths, reply_to_msg_id=reply_tg)
                else:
                    peer = await TG_S.resolve(grp)
                    sent_id = await TG_S.send_to_topic(peer, tid, text_out or "[медиа не поддерживается]", reply_to_msg_id=reply_tg)
                if sent_id:
                    S.map_vk_tg(msg_id, sent_id)
                    try:
                        full2 = await asyncio.to_thread(self._vk_call, self.vk.request,
                                                        "messages.getById", message_ids=msg_id)
                        it = full2.get("items", []) if isinstance(full2, dict) else []
                        if it and it[0].get("conversation_message_id"):
                            cm = it[0]["conversation_message_id"]
                            S.map_cmid_tg(cm, sent_id)
                            S.map_tg_cmid(sent_id, cm, peer_id)
                    except Exception:
                        pass
                S.set(f"last_tg_{peer_id}", tid)
                log.info("relayed peer=%s -> topic=%s", peer_id, tid)
            else:
                log.warning("no topic for peer %s", peer_id)
        except Exception:
            log.exception("on_raw failed")

    def send(self, peer_id: int, text: str, reply_to=None, tg_id=None):
        rid = new_random_id()
        for attempt in range(2):
            try:
                kw = {"random_id": rid}
                if reply_to:
                    kw["reply_to"] = reply_to
                res = self.vk.send_full(peer_id, text, **kw)
                try:
                    mid = res.get("response", res) if isinstance(res, dict) else res
                    if isinstance(mid, int):
                        self._sent.add(mid)
                        if tg_id:
                            S.map_tg_vk(tg_id, mid)
                except Exception:
                    log.exception("send bookkeeping failed")
                return res
            except Exception as e:
                if attempt == 0 and self._is_auth_error(e):
                    log.warning("vk send auth error, refreshing token: %s", str(e)[:140])
                    if self._refresh():
                        log.info("token refreshed, retrying messages.send (same random_id=%s)", rid)
                        continue
                    log.warning("refresh returned nothing on error 5: %s", self.last_refresh_error)
                raise

    async def _download_botapi_photo(self, photo: dict, path: str):
        from .tg import TG_S
        sizes = photo.get("sizes") or []
        biggest = max(sizes, key=lambda s: s.get("width", 0) or 0) if sizes else {}
        fid = biggest.get("file_id") or photo.get("file_id")
        if not fid:
            raise ValueError("no file_id")
        info = await TG_S.core.bot_req("getFile", file_id=fid)
        fp = info.get("file_path")
        if not fp:
            raise ValueError("no file_path")
        import httpx as _hx
        d = await asyncio.to_thread(_hx.get,
            f"https://api.telegram.org/file/bot{os.environ['BOT_TOKEN']}/{fp}",
            timeout=120, follow_redirects=True)
        if d.status_code != 200 or not d.content:
            raise ValueError(f"download http {d.status_code}")
        with open(path, "wb") as fh:
            fh.write(d.content)

    async def _download_direct(self, media: dict, path: str):
        from .tg import TG_S
        ph = media.get("photo") if isinstance(media.get("photo"), dict) else None
        if ph is not None:
            biggest = None
            for s in ph.get("sizes", []):
                if isinstance(s, dict) and s.get("_", "").startswith("photoSize"):
                    if biggest is None or (s.get("w") or 0) > (biggest.get("w") or 0):
                        biggest = s
            loc = {"_": "inputPhotoFileLocation", "id": ph["id"], "access_hash": ph["access_hash"],
                   "file_reference": ph.get("file_reference", b""), "thumb_size": (biggest or {}).get("type", "")}
            await TG_S.core.mt.download_file(loc, path)
            return
        doc = media.get("document") if isinstance(media.get("document"), dict) else None
        if doc is not None:
            loc = {"_": "inputDocumentFileLocation", "id": doc["id"], "access_hash": doc["access_hash"],
                   "file_reference": doc.get("file_reference", b""), "thumb_size": ""}
            await TG_S.core.mt.download_file(loc, path)
            return
        raise ValueError("no direct media")

    async def _download_and_save(self, media, msg, path):
        from .tg import TG_S
        raw = msg.raw if hasattr(msg, "raw") and isinstance(msg.raw, dict) else {}
        try:
            fresh = await TG_S.core.get_msg(raw.get("chat_id"), raw.get("msg_id"))
            if isinstance(fresh, dict) and isinstance(fresh.get("media"), dict):
                raw = {**raw, "media": fresh["media"]}
        except Exception:
            pass
        media_now = raw.get("media") or {}
        bapi_photo = raw.get("photo") if isinstance(raw.get("photo"), dict) else None
        if bapi_photo:
            try:
                await self._download_botapi_photo(bapi_photo, path)
            except Exception:
                await TG_S.core.download_media(raw, path)
        else:
            try:
                await self._download_direct(media_now, path)
            except Exception:
                await TG_S.core.download_media(raw, path)

    async def send_album(self, peer_id: int, paths: list, text: str = ""):
        res = await asyncio.to_thread(self._vk_call, self.vk.send_photos,
                                      peer_id, paths, text)
        try:
            mid = res.get("response", res) if isinstance(res, dict) else res
            if isinstance(mid, int):
                self._sent.add(mid)
        except Exception:
            pass
        for p in paths:
            try:
                os.unlink(p)
            except OSError:
                pass
        return res

    async def send_media(self, peer_id: int, text: str, media, msg, reply_to=None):
        if not media:
            return self.send(peer_id, text)
        kind = media.get("_") if isinstance(media, dict) else ""
        doc = media.get("document") if isinstance(media.get("document"), dict) else None
        if kind == "messageMediaDocument" and doc is None:
            doc = media
        is_video = bool(doc) and any(a.get("_", "").lower().find("video") > -1 or a.get("mime_type", "").startswith("video") for a in doc.get("attributes", []) if isinstance(a, dict))
        ext = ".mp4" if is_video else ".jpg"
        path = f"/tmp/vtg_dl_{int(time.time() * 1000)}{ext}"
        from .tg import TG_S
        raw = msg.raw if hasattr(msg, "raw") and isinstance(msg.raw, dict) else {}
        try:
            fresh = await TG_S.core.get_msg(raw.get("chat_id"), raw.get("msg_id"))
            if isinstance(fresh, dict) and isinstance(fresh.get("media"), dict):
                raw = {**raw, "media": fresh["media"]}
        except Exception:
            pass
        media_now = raw.get("media") or {}
        bapi_photo = raw.get("photo") if isinstance(raw.get("photo"), dict) else None
        if bapi_photo:
            try:
                await self._download_botapi_photo(bapi_photo, path)
            except Exception:
                await TG_S.core.download_media(raw, path)
        else:
            try:
                await self._download_direct(media_now, path)
            except Exception:
                await TG_S.core.download_media(raw, path)
        if path.endswith(".jpg"):
            try:
                from PIL import Image as _PILImage
                im = _PILImage.open(path)
                if im.format != "JPEG":
                    im.convert("RGB").save(path, "JPEG", quality=90)
            except Exception:
                pass
        try:
            kw = {"reply_to": reply_to} if reply_to else {}
            if is_video:
                res = await asyncio.to_thread(self._vk_call, self.vk.send_video,
                                              peer_id, path, text)
            else:
                res = await asyncio.to_thread(self._vk_call, self.vk.send_photo,
                                              peer_id, path, text)
            try:
                mid = res.get("response", res) if isinstance(res, dict) else res
                if isinstance(mid, int):
                    self._sent.add(mid)
                    if msg is not None:
                        raw = msg.raw if hasattr(msg, "raw") and isinstance(msg.raw, dict) else {}
                        if raw.get("msg_id"):
                            S.map_tg_vk(raw["msg_id"], mid)
            except Exception:
                pass
            return res
        finally:
            try:
                os.unlink(path)
            except OSError:
                pass
