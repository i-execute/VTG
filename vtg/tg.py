import asyncio
import logging
import os
import secrets

from goygram import GoyGram
from goygram.security import bootstrap_session

from .store import S, topic_title_from_update, vk_peer_title

log = logging.getLogger("vtg")

TOPIC_ICON_DM = 5312138559556164615
TOPIC_ICON_CHAT = 5417915203100613993


class TG:
    def __init__(self):
        self.core = None
        self.app = None

    async def start(self, token: str, api_id, api_hash):
        self.app = GoyGram(bot_token=token, api_id=api_id, api_hash=api_hash,
                           default_transport="mtproto", session_name="vtg")
        self.core = self.app.core
        await bootstrap_session(self.core, api_id=api_id, api_hash=api_hash,
                                session_name="vtg", bot_token=token)
        await self.core.mt.start()
        try:
            await self.core.mt.call("updates.getState", api_id=self.core.api_id)
        except Exception:
            pass
        log.info("TG core started")

    async def create_topic(self, peer, title, icon=None):
        try:
            res = await self.core.mt.call(
                "messages.createForumTopic", peer=peer, title=title,
                icon_emoji_id=icon or TOPIC_ICON_DM, random_id=secrets.randbits(63))
            tid, _ = topic_title_from_update(res)
            return tid
        except Exception as e:
            log.error("create topic: %s", str(e)[:120])
            return None

    async def send_media_to_topic(self, peer, topic_id, text, paths, reply_to_msg_id=None):
        try:
            media = []
            files = {}
            for n, p in enumerate(paths):
                data = open(p, "rb").read()
                name = f"f{n}"
                kind = "video" if p.endswith(".mp4") else "photo"
                item = {"type": kind, "media": f"attach://{name}"}
                if n == 0 and text:
                    item["caption"] = text
                media.append(item)
                files[name] = (f"{name}.jpg", data)
            kw = {"chat_id": peer, "media": media, "message_thread_id": topic_id, **files}
            if reply_to_msg_id:
                kw["reply_parameters"] = {"message_id": reply_to_msg_id}
            r = await self.core.bot_req("sendMediaGroup", **kw)
            items = r if isinstance(r, list) else [r]
            return items[0].get("message_id") if items else None
        except Exception as e:
            log.error("send media topic: %s", str(e)[:150])
            try:
                return await self.send_to_topic(peer, topic_id, text)
            except Exception:
                return None

    async def send_sticker_to_topic(self, peer, topic_id, path, reply_to_msg_id=None):
        with open(path, "rb") as fh:
            data = fh.read()
        kw = {"chat_id": peer, "message_thread_id": topic_id, "sticker": ("sticker.webp", data)}
        if reply_to_msg_id:
            kw["reply_to_message_id"] = reply_to_msg_id
        r = await self.core.bot_req("sendSticker", **kw)
        return r.get("message_id") if isinstance(r, dict) else None

    async def send_to_topic(self, peer, topic_id, text, reply_to_msg_id=None):
        try:
            reply = {"_": "inputReplyToMessage", "reply_to_msg_id": reply_to_msg_id or topic_id}
            if reply_to_msg_id:
                reply["reply_to_top_id"] = topic_id
            r = await self.core.mt.call(
                "messages.sendMessage", peer=peer, message=text,
                random_id=secrets.randbits(63), reply_to=reply)
            res = r.get("result", r) if isinstance(r, dict) else r
            if isinstance(res, dict):
                for u in res.get("updates", []) or []:
                    if isinstance(u, dict) and u.get("_") == "updateMessageID":
                        return u.get("id")
            return None
        except Exception as e:
            log.error("send topic: %s", str(e)[:120])
            return None

    async def send_plain(self, peer, text):
        try:
            await self.core.mt.call(
                "messages.sendMessage", peer=peer, message=text,
                random_id=secrets.randbits(63))
            return True
        except Exception as e:
            log.error("send plain: %s", str(e)[:120])
            return False

    async def resolve(self, peer_id):
        return await self.core.mt.resolve_peer(peer_id)


TG_S = TG()


async def ensure_topic(vk, vk_peer: int) -> int | None:
    tid = S.topic_for(vk_peer)
    if tid:
        return tid
    grp = S.get("bridge_group")
    if not grp:
        return None
    title = await asyncio.to_thread(vk_peer_title, vk, vk_peer)
    icon = TOPIC_ICON_CHAT if vk_peer > 2_000_000_000 else TOPIC_ICON_DM
    peer = await TG_S.resolve(grp)
    tid = await TG_S.create_topic(peer, title, icon=icon)
    if tid:
        S.link(vk_peer, tid)
        log.info("linked peer %s -> topic %s", vk_peer, tid)
    return tid


async def bootstrap_topics(vk) -> int:
    grp = S.get("bridge_group")
    if not grp:
        return 0
    peer = await TG_S.resolve(grp)
    try:
        convos = await asyncio.to_thread(vk.request, "messages.getConversations", count=100)
    except Exception as e:
        log.error("list convos: %s", str(e)[:120])
        return 0
    items = convos.get("items", [])
    created = 0
    for it in items:
        p = it.get("conversation", {}).get("peer", {})
        pid = p.get("id")
        ptype = p.get("type", "user")
        if pid is None or ptype in ("notify",):
            continue
        if ptype == "user" and pid < 0:
            continue
        if S.topic_for(pid):
            continue
        title = await asyncio.to_thread(vk_peer_title, vk, pid)
        if title.startswith("peer_"):
            continue
        icon = TOPIC_ICON_CHAT if ptype == "chat" else TOPIC_ICON_DM
        tid = await TG_S.create_topic(peer, title, icon=icon)
        if tid:
            S.link(pid, tid)
            created += 1
            log.info("bootstrap: peer %s (%s) -> topic %s", pid, ptype, tid)
        await asyncio.sleep(0.4)
    log.info("bootstrap done: %d topics", created)
    return created
