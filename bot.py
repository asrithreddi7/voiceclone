#!/usr/bin/env python3
"""VoiceClone — private Telegram voice-cloning bot ($0, no Mac inference).

Flow: send a source voice (voice note OR audio file) -> send text -> get the
text back spoken in the cloned voice (Telegram voice message).

Engine = the VoiceStudio OmniVoice Space (Apache-2.0, k2-fsa/OmniVoice), the
same Space the video pipelines narrate with. This bot is a thin client:
download reference -> upload to Space -> `POST /gradio_api/call/studio` ->
SSE -> wav -> ffmpeg -> OGG/Opus -> sendVoice.

Hosted in 5-minute GitHub Actions slices that self-chain (see
.github/workflows/voiceclone.yml). The saved reference survives slice
boundaries because it is sealed (libsodium SealedBox) into state/ref.enc and
committed back to the repo at the end of each run — ciphertext only, the
private key lives in a repo secret.

Personal use only: clone voices you have permission to use.
"""
import base64
import json
import logging
import os
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor

import requests
from nacl.public import PrivateKey, PublicKey, SealedBox

# ---------------------------------------------------------------- config
TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
API = f"https://api.telegram.org/bot{TOKEN}"
ALLOWED = {int(x) for x in os.environ.get("ALLOWED_USERS", "").replace(" ", "").split(",") if x}
HF_TOKEN = os.environ.get("HF_TOKEN", "")
SPACE = os.environ.get("SPACE_URL", "https://asrithreddi-voicestudio.hf.space").rstrip("/")
STATE_DIR = os.environ.get("STATE_DIR", "state")
KEY_PUB = os.path.join(STATE_DIR, "key.pub")
REF_ENC = os.path.join(STATE_DIR, "ref.enc")
RUN_SECS = int(os.environ.get("RUN_SECS", "0"))   # >0: exit after N seconds (slice mode)

REF_MAX_SECS = 20      # keep only the first 20 s of the reference (3–15 s is ideal)
REF_TTL_SECS = 900     # a saved voice expires after 15 min (freshness + privacy)
TEXT_MAX = 1500        # one clone per message, keep it one paragraph
SR = 24000

HELP = """🎙 *VoiceClone* — speak in any voice

1. Send a *voice note* (or an audio file — mp3/wav/m4a/ogg)
2. Send the *text* you want spoken
3. Get it back as a voice message

Shortcuts:
• Audio file *with a caption* = instant clone (voice + text in one message)
• /forget — clear the saved voice
• /status — show the saved voice

Tips: clean speech, 5–15 s of talking works best. Personal use only —
clone voices you have permission to use."""

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("voiceclone")
pool = ThreadPoolExecutor(max_workers=2)


# ---------------------------------------------------------------- telegram
def tg(method, **kw):
    r = requests.post(f"{API}/{method}", json=kw, timeout=90)
    j = r.json()
    if not j.get("ok"):
        raise RuntimeError(j.get("description", "tg error"))
    return j["result"]


def send(chat_id, text):
    text = str(text) if text else "(empty)"
    for i in range(0, len(text), 4000):
        try:
            requests.post(f"{API}/sendMessage", json={
                "chat_id": chat_id, "text": text[i:i + 4000],
                "parse_mode": "Markdown", "disable_web_page_preview": True}, timeout=60)
        except Exception as e:
            log.warning("send failed: %s", e)


def send_voice(chat_id, ogg_path):
    with open(ogg_path, "rb") as f:
        r = requests.post(f"{API}/sendVoice",
                          data={"chat_id": chat_id}, files={"voice": ("voice.ogg", f, "audio/ogg")},
                          timeout=180)
    j = r.json()
    if not j.get("ok"):
        # fall back to sendAudio (some clients accept the ogg there too)
        with open(ogg_path, "rb") as f:
            r = requests.post(f"{API}/sendAudio",
                              data={"chat_id": chat_id}, files={"audio": ("voice.ogg", f, "audio/ogg")},
                              timeout=180)
        j = r.json()
        if not j.get("ok"):
            raise RuntimeError("send failed: " + j.get("description", "?"))


def norm_cmd(t):
    return t.split()[0].split("@")[0].strip() if t and t.split() else ""


def download_tg(file_id):
    f = tg("getFile", file_id=file_id)
    r = requests.get(f"https://api.telegram.org/file/bot{TOKEN}/{f['file_path']}", timeout=120)
    r.raise_for_status()
    return r.content


# ---------------------------------------------------------------- ffmpeg
def _ffmpeg(args, timeout=120):
    p = subprocess.run(["ffmpeg", "-y", "-hide_banner", "-loglevel", "error"] + args,
                       capture_output=True, text=True, timeout=timeout)
    if p.returncode != 0:
        raise RuntimeError("ffmpeg: " + (p.stderr or "")[-300:])
    return p


def prep_reference(raw):
    """Any audio -> 24 kHz mono wav, first REF_MAX_SECS only. Returns (wav_bytes, duration_s)."""
    with tempfile.TemporaryDirectory() as td:
        src = os.path.join(td, "src")
        # sniff container from magic bytes so the extension never lies
        if raw[:4] == b"RIFF":
            src += ".wav"
        elif raw[:4] == b"fLaC":
            src += ".flac"
        elif raw[4:8] == b"ftyp":
            src += ".m4a"
        elif raw[:3] == b"ID3" or raw[:2] in (b"\xff\xfb", b"\xff\xf3", b"\xff\xf2"):
            src += ".mp3"
        else:
            src += ".ogg"   # ogg/opus (Telegram voice notes) and everything else
        open(src, "wb").write(raw)
        out = os.path.join(td, "ref.wav")
        _ffmpeg(["-i", src, "-t", str(REF_MAX_SECS), "-ac", "1", "-ar", str(SR),
                 "-f", "wav", out])
        wav = open(out, "rb").read()
        d = _ffmpeg(["-i", out, "-f", "null", "-"], timeout=60)
        dur = 0.0
        try:
            import re
            m = re.findall(r"time=(\d+):(\d+):(\d+\.?\d*)", d.stderr or "")
            if m:
                h, mnt, s = m[-1]
                dur = int(h) * 3600 + int(mnt) * 60 + float(s)
        except Exception:
            pass
        if dur < 0.5:
            raise RuntimeError("that audio has no speech in it (too short)")
        return wav, round(dur, 1)


def wav_to_ogg(wav_bytes, dst):
    with tempfile.TemporaryDirectory() as td:
        src = os.path.join(td, "in.wav")
        open(src, "wb").write(wav_bytes)
        _ffmpeg(["-i", src, "-c:a", "libopus", "-b:a", "32k", "-ar", "48000",
                 "-ac", "1", dst], timeout=120)
    return dst


# ---------------------------------------------------------------- state (sealed)
def _public_key():
    return PublicKey(base64.b64decode(open(KEY_PUB).read().strip()))


def _private_key():
    raw = os.environ.get("STATE_PRIVATE_KEY", "").strip()
    if not raw:
        raise RuntimeError("STATE_PRIVATE_KEY missing")
    return PrivateKey(base64.b64decode(raw))


def save_ref(wav_bytes, meta):
    payload = json.dumps(meta).encode() + b"\n" + wav_bytes
    blob = SealedBox(_public_key()).encrypt(payload)
    os.makedirs(STATE_DIR, exist_ok=True)
    tmp = REF_ENC + ".tmp"
    open(tmp, "wb").write(blob)
    os.replace(tmp, REF_ENC)   # atomic: a crash never leaves half a state file


def load_ref():
    """-> (meta, wav_bytes) or (None, None). Expired/foreign refs are discarded."""
    if not os.path.exists(REF_ENC):
        return None, None
    try:
        data = SealedBox(_private_key()).decrypt(open(REF_ENC, "rb").read())
    except Exception as e:
        log.warning("state decrypt failed: %s", e)
        return None, None
    head, _, wav = data.partition(b"\n")
    try:
        meta = json.loads(head)
    except Exception:
        return None, None
    if time.time() - float(meta.get("ts", 0)) > REF_TTL_SECS:
        clear_ref()
        return None, None
    return meta, wav


def clear_ref():
    try:
        os.remove(REF_ENC)
    except FileNotFoundError:
        pass


# ---------------------------------------------------------------- VoiceStudio Space
def space_upload(wav_bytes, name="ref.wav"):
    boundary = "----vc" + str(os.getpid())
    body = (b"--" + boundary.encode() + b"\r\n"
            b'Content-Disposition: form-data; name="files"; filename="' + name.encode() + b'"\r\n'
            b"Content-Type: audio/wav\r\n\r\n" + wav_bytes + b"\r\n--" + boundary.encode() + b"--\r\n")
    headers = {"Content-Type": "multipart/form-data; boundary=" + boundary}
    if HF_TOKEN:
        headers["Authorization"] = "Bearer " + HF_TOKEN
    r = requests.post(SPACE + "/gradio_api/upload", data=body, headers=headers, timeout=120)
    r.raise_for_status()
    p = r.json()[0]
    return {"path": p, "url": SPACE + "/gradio_api/file=" + p, "orig_name": name,
            "size": len(wav_bytes), "mime_type": "audio/wav",
            "meta": {"_type": "gradio.FileData"}}


def space_clone(text, fd, retries=3):
    """12-input studio contract (must match voicestudio-space/app.py + voice.py)."""
    auth = {"Authorization": "Bearer " + HF_TOKEN} if HF_TOKEN else {}
    body = json.dumps({"data": [text, "Auto", fd, "", "", 32, 2.0, True, 1.0,
                                None, True, True]}).encode()
    last = None
    for attempt in range(retries):
        try:
            r = requests.post(SPACE + "/gradio_api/call/studio", data=body,
                              headers={**auth, "Content-Type": "application/json"}, timeout=60)
            r.raise_for_status()
            event_id = r.json()["event_id"]
            result = None
            with requests.get(SPACE + "/gradio_api/call/studio/" + event_id,
                              headers=auth, stream=True, timeout=180) as sr:
                cur = None
                for raw in sr.iter_lines(decode_unicode=True):
                    if not raw:
                        continue
                    line = raw.strip()
                    if line.startswith("event:"):
                        cur = line[6:].strip()
                    elif line.startswith("data:"):
                        data = json.loads(line[5:].strip())
                        if cur == "complete":
                            result = data
                            break
                        if cur == "error":
                            msg = data.get("error") if isinstance(data, dict) else str(data)
                            raise RuntimeError(str(msg)[:300])
            if not result or not isinstance(result, list) or not result[0]:
                raise RuntimeError("Space returned no audio: " + str(result)[:200])
            url = result[0]["url"] if isinstance(result[0], dict) else result[0]
            dl = requests.get(url, headers=auth, timeout=120)
            dl.raise_for_status()
            return dl.content
        except Exception as e:
            last = e
            if "quota" in str(e).lower() or "402" in str(e):
                raise RuntimeError(
                    "engine GPU quota used up for today (shared with the video "
                    "pipelines) — try again in a few hours") from e
            if attempt + 1 < retries:
                time.sleep(4 * (attempt + 1))
    raise RuntimeError(str(last)[:300])


# ---------------------------------------------------------------- clone flow
def do_clone(chat_id, text):
    text = (text or "").strip()
    if not text:
        send(chat_id, "Send the *text* you want spoken.")
        return
    if len(text) > TEXT_MAX:
        send(chat_id, f"❌ That's {len(text)} characters — keep it under {TEXT_MAX} "
                      f"(one paragraph clones best).")
        return
    meta, wav = load_ref()
    if wav is None:
        send(chat_id, "🎤 No saved voice yet — send a voice note (or audio file) first.")
        return
    if meta.get("chat") != chat_id:
        send(chat_id, "🎤 The saved voice belongs to another chat — send a new one here.")
        return
    send(chat_id, "⏳ cloning… (~15 s)")
    fd = space_upload(wav)
    out = space_clone(text, fd)
    with tempfile.TemporaryDirectory() as td:
        ogg = wav_to_ogg(out, os.path.join(td, "out.ogg"))
        send_voice(chat_id, ogg)
    log.info("cloned %d chars -> chat %s", len(text), chat_id)


def handle_reference(msg, chat_id, caption=None):
    att = msg.get("voice") or msg.get("audio") or msg.get("document") or {}
    file_id = att.get("file_id")
    if not file_id:
        send(chat_id, "Couldn't read that attachment.")
        return
    send(chat_id, "⏳ reading voice…")
    try:
        raw = download_tg(file_id)
        wav, dur = prep_reference(raw)
    except Exception as e:
        log.exception("reference prep failed")
        send(chat_id, f"⚠️ Couldn't read that audio: {e}")
        return
    save_ref(wav, {"chat": chat_id, "ts": time.time(), "dur": dur})
    if caption and caption.strip():
        send(chat_id, f"🎙 voice saved ({dur} s) — cloning your caption…")
        do_clone(chat_id, caption)
    else:
        send(chat_id, f"🎙 voice saved ({dur} s). Now send the text to speak it "
                      f"(within 15 min, or /forget to clear).")


# ---------------------------------------------------------------- router
def dispatch(msg):
    chat_id = msg["chat"]["id"]
    uid = msg.get("from", {}).get("id", 0)
    text = (msg.get("text") or "").strip()
    caption = (msg.get("caption") or "").strip()
    setup_phase = not ALLOWED

    # audio attachments (voice note / audio file / audio document)
    if msg.get("voice") or msg.get("audio") or (msg.get("document") and (
            (msg["document"].get("mime_type") or "").startswith("audio/")
            or (msg["document"].get("file_name") or "").lower().endswith(
                (".mp3", ".wav", ".m4a", ".ogg", ".opus", ".flac")))):
        if setup_phase:
            log.warning("SETUP_CANDIDATE uid=%s", uid)
            return
        if uid not in ALLOWED:
            log.warning("BLOCKED voice uid=%s", uid)
            return
        try:
            handle_reference(msg, chat_id, caption=caption)
        except Exception as e:
            log.exception("voice handler error")
            send(chat_id, f"⚠️ Error: {e}")
        return

    if not text:
        return

    if text.startswith("/"):
        cmd = norm_cmd(text)
        log.info("cmd=%s uid=%s", cmd, uid)
        if cmd in ("/start", "/help"):
            if setup_phase:
                send(chat_id, f"🔧 SETUP MODE\n\nYour Telegram ID: {uid}\n"
                              f"Adding it to ALLOWED_USERS locks this bot to you alone.")
                log.warning("SETUP_CANDIDATE uid=%s", uid)
                return
            if uid not in ALLOWED:
                log.warning("BLOCKED cmd=%s uid=%s", cmd, uid)
                return
            send(chat_id, HELP)
            return
        if setup_phase or uid not in ALLOWED:
            log.warning("BLOCKED cmd=%s uid=%s", cmd, uid)
            return
        if cmd == "/forget":
            clear_ref()
            send(chat_id, "🗑 saved voice cleared.")
        elif cmd == "/status":
            meta, _ = load_ref()
            if meta:
                age = int(time.time() - float(meta.get("ts", 0)))
                send(chat_id, f"🎙 voice saved: {meta.get('dur', '?')} s, "
                              f"{max(0, REF_TTL_SECS - age)} s left before it expires.")
            else:
                send(chat_id, "🎤 No voice saved.")
        elif cmd in ("/clone", "/say"):
            parts = text.split(None, 1)
            if len(parts) > 1:
                try:
                    do_clone(chat_id, parts[1])
                except Exception as e:
                    log.exception("clone error")
                    send(chat_id, f"⚠️ {e}")
            else:
                send(chat_id, "Usage: /clone the text to speak")
        else:
            send(chat_id, "Unknown command. /help")
        return

    # plain text -> clone with the saved voice
    if setup_phase or uid not in ALLOWED:
        log.warning("BLOCKED text uid=%s", uid)
        return
    try:
        do_clone(chat_id, text)
    except Exception as e:
        log.exception("clone error")
        send(chat_id, f"⚠️ {e}")


# ---------------------------------------------------------------- main
def main():
    assert TOKEN, "TELEGRAM_BOT_TOKEN missing"
    assert os.path.exists(KEY_PUB), f"missing {KEY_PUB}"
    offset = 0
    log.info("voiceclone up | allowed=%s | space=%s | run_secs=%s",
             ALLOWED or "SETUP-MODE", SPACE, RUN_SECS or "∞")
    start = time.time()
    while True:
        if RUN_SECS and time.time() - start > RUN_SECS:
            log.info("run limit reached, draining clones, exiting cleanly")
            pool.shutdown(wait=True)
            return
        try:
            r = requests.get(f"{API}/getUpdates",
                             params={"offset": offset, "timeout": 50,
                                     "allowed_updates": ["message"]}, timeout=70)
            j = r.json()
            if not j.get("ok"):
                log.warning("getUpdates: %s", j)
                time.sleep(5)
                continue
            for u in j.get("result", []):
                offset = u["update_id"] + 1   # confirm immediately (server-side)
                m = u.get("message")
                if m and not m.get("service_message"):
                    pool.submit(dispatch, m)
        except Exception as e:
            log.warning("poll error: %s", e)
            time.sleep(3)


if __name__ == "__main__":
    main()
