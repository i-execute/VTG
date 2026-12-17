import asyncio
import logging
import os

from .store import S, TOKEN_PATH, vk_peer_title
from .tg import TG_S, ensure_topic, bootstrap_topics
from .vk import VKBridge, TG_TO_VK

log = logging.getLogger("vtg.core")

_album: dict = {}
vk_bridge = None


def _as_peer(value):
    """Linked peers are stored as strings; VK and the maps want ints."""
    if value is None:
        return None
    if isinstance(value, int):
        return value
    text = str(value).strip()
    return int(text) if text.lstrip("-").isdigit() else value


async def handle_tg_update(update):
    try:
        ut = getattr(update, "update_type", None)
        log.info("TG update: type=%s msg_id=%s from=%s", ut, getattr(update, "msg_id", None), getattr(update, "from_id", None))
        if ut not in ("updateBotMessageReaction", "updateBotMessageReactions"):
            return
        raw = getattr(update, "raw_update", None) or {}
        log.info("reaction raw: %s", str(raw)[:300])
        grp = S.get("bridge_group")
        if not grp or not getattr(update, "chat_id", None) or int(update.chat_id) != int(grp):
            return
        msg_id = getattr(update, "msg_id", None)
        reactions = getattr(update, "reactions", None)
        if not msg_id or not reactions:
            return
        new_r = reactions
        if isinstance(reactions, dict):
            new_r = reactions.get("new_reactions") or reactions.get("reactions") or []
        if not new_r:
            return
        r = new_r[-1]
        emoji = (r.get("emoticon") or r.get("emoji")) if isinstance(r, dict) else (getattr(r, "emoticon", None) or getattr(r, "emoji", None))
        if not emoji:
            return
        rid = TG_TO_VK.get(emoji)
        cmid, peer = S.cmid_for_tg(msg_id)
        if not rid or not cmid or not peer:
            return
        if vk_bridge:
            await vk_bridge.react(peer, cmid, rid)
            log.info("reaction tg->vk tg=%s -> cmid=%s %s", msg_id, cmid, emoji)
    except Exception:
        log.exception("tg reaction handler failed")


async def handle_tg_message(msg):
    try:
        uid = msg.from_id
        if not uid or int(uid) != int(S.get("owner_id")):
            log.info("tg msg drop: uid=%s", uid)
            return
        grp = S.get("bridge_group")
        if not grp or not getattr(msg, "chat_id", None) or int(msg.chat_id) != int(grp):
            log.info("tg msg drop: chat=%s grp=%s", getattr(msg, "chat_id", None), grp)
            return
        reply = getattr(msg, "reply_to", None)
        if isinstance(reply, dict):
            topic = reply.get("reply_to_top_id") or reply.get("reply_to_msg_id") or reply.get("reply_to_message_id") or reply.get("message_thread_id")
        else:
            topic = getattr(reply, "reply_to_top_id", None) or getattr(reply, "reply_to_msg_id", None) or getattr(reply, "reply_to_message_id", None) or getattr(msg, "thread_id", None)
        if topic is None:
            raw_t = msg.raw if isinstance(msg.raw, dict) else {}
            if isinstance(raw_t.get("message"), dict):
                topic = raw_t["message"].get("message_thread_id")
        if topic is None:
            log.info("tg msg drop: no topic (msg=%s)", getattr(msg, "msg_id", None))
            return
        text = (msg.text or "").strip()
        raw0 = msg.raw if isinstance(msg.raw, dict) else {}
        if isinstance(raw0.get("message"), dict):
            raw0 = {**raw0.get("message", {}), **{"update_id": raw0.get("update_id")}}
        media = raw0.get("media")
        if not text and not media:
            return

        if text.startswith("/start"):
            await TG_S.send_plain(await TG_S.resolve(grp),
                                  "VTG мост. Пиши в топик чата — сообщение уйдёт в ВК. /link <peer> здесь, /status.")
            return

        if text.startswith("/status"):
            linked = S.get("linked", {})
            lines = [f"peer {p} → topic {t}" for p, t in linked.items()]
            await TG_S.send_plain(await TG_S.resolve(grp),
                                  "Связки:\n" + ("\n".join(lines) or "пусто"))
            return

        if text.startswith("/link "):
            try:
                peer = int(text.split()[1])
            except (ValueError, IndexError):
                return
            linked = S.get("linked", {})
            inv = {t: p for p, t in linked.items()}
            if topic in inv:
                S.unlink(inv[topic])
            tid = await ensure_topic(vk_bridge.vk, peer) if vk_bridge else None
            if tid:
                title = await asyncio.to_thread(vk_peer_title, vk_bridge.vk, peer)
                await TG_S.send_to_topic(await TG_S.resolve(grp), tid,
                                         f"🔗.Linked to {title}")
            return

        linked = S.get("linked", {})
        inv = {t: p for p, t in linked.items()}
        target = _as_peer(inv.get(topic))
        if target and vk_bridge:
            raw = raw0
            grouped = raw.get("media_group_id") or raw.get("grouped_id")
            if grouped:
                _album.setdefault(grouped, []).append((target, text, media, msg))
                if len(_album[grouped]) == 1:
                    await asyncio.sleep(1.5)
                    batch = _album.pop(grouped, [])
                    if batch:
                        paths = []
                        caption = ""
                        first = batch[0]
                        tgt = first[0]
                        for tgt_i, txt, media_i, msg_i in batch:
                            p = f"/tmp/vtg_album_{grouped % 10**6}_{len(paths)}.jpg"
                            try:
                                await vk_bridge._download_and_save(media_i, msg_i, p)
                                paths.append(p)
                                if txt and not caption:
                                    caption = txt
                            except Exception:
                                log.exception("album download failed")
                        if paths:
                            await vk_bridge.send_album(tgt, paths, caption)
                            log.info("album %s -> vk peer %s (%s photos)", grouped, tgt, len(paths))
                return
            reply_tg = None
            r = raw.get("reply_to")
            if isinstance(r, dict):
                reply_tg = r.get("reply_to_msg_id") or r.get("message_id")
            reply_vk = S.vk_for_tg(reply_tg) if reply_tg and int(reply_tg) != int(topic) else None
            tg_id = raw.get("msg_id") or getattr(msg, "msg_id", None)
            if media:
                await vk_bridge.send_media(target, text, media, msg, reply_to=reply_vk)
            else:
                await asyncio.to_thread(vk_bridge.send, target, text,
                                        reply_to=reply_vk, tg_id=tg_id)
            if tg_id:
                vk_bridge.schedule_cmid_lookup(target, tg_id)
            log.info("tg topic %s -> vk peer %s (media=%s)", topic, target, bool(media))
    except Exception:
        log.exception("tg handler failed")


vk_bridge: VKBridge | None = None


async def main():
    global vk_bridge
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")
    token = os.environ.get("BOT_TOKEN")
    if not token:
        raise SystemExit("BOT_TOKEN not set")

    await TG_S.start(token, S.get("api_id"), S.get("api_hash"))
    TG_S.core.hook.append(handle_tg_message)
    TG_S.core.update_hook.append(handle_tg_update)
    disp_task = asyncio.create_task(TG_S.core.disp.consume())
    try:
        await TG_S.app.bot_req("deleteWebhook", drop_pending_updates=False)
        bot_task = asyncio.create_task(TG_S.app.bot.spin(), name="bot")
    except Exception as e:
        log.error("bot spin fail: %r", e)

    import json
    if not os.path.exists(TOKEN_PATH):
        raise SystemExit(f"no web token at {TOKEN_PATH}")
    with open(TOKEN_PATH) as f:
        vk_token = json.load(f)["access_token"]
    profile = S.get("vk_profile_dir")
    vk_bridge = VKBridge(vk_token, profile)
    if vk_bridge.me is None:
        log.error("VK identity is unavailable after startup refresh; "
                  "bridge will keep retrying in background")
    loop = asyncio.get_running_loop()
    vk_bridge.start(loop)
    log.info("VTG bridge running")

    n = await bootstrap_topics(vk_bridge.vk)
    log.info("bootstrapped %s topics", n)

    try:
        await disp_task
    except asyncio.CancelledError:
        pass
