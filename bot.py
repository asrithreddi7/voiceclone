#!/usr/bin/env python3
"""VoiceClone — private Telegram voice-cloning bot ($0, no Mac inference).

Send a source voice (voice note OR audio file, up to 60 s) -> send text ->
get the text back spoken in the cloned voice as a Telegram voice message.

Engine = the VoiceStudio OmniVoice Space (Apache-2.0), same contract the
video pipelines use: upload ref -> POST /gradio_api/call/studio -> SSE -> wav.

Features
  * One-off clone: voice note, then any text.
  * One-shot: audio file with a caption = voice + text in one message.
  * Named library: after a voice arrives the bot asks keep/name it;
    /save <name> stores it permanently, then /<name> <text> clones with it.
    /voices lists, /delete and /rename manage, /retrain or a fresh /save
    replaces a voice. A short preview voice-note plays right after saving.
  * /speed 0.7–1.3, /repeat (last text again), reply-to-a-voice-note cloning,
    long texts split into chunks, joined into one voice note.

Hosted in 5-minute GitHub Actions slices that self-chain. All voice state is
sealed (libsodium SealedBox) into state/ and committed as ciphertext only:
pending.enc (staging, 24 h), voices/<name>.enc (library), meta.enc (settings).

Personal use only — clone voices you have permission to use.
"""
import base64
import io
import json
import logging
import os
import re
import subprocess
import tempfile
import time
import wave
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
PENDING_ENC = os.path.join(STATE_DIR, "pending.enc")
LEGACY_REF_ENC = os.path.join(STATE_DIR, "ref.enc")   # v1 state, migrated on load
VOICES_DIR = os.path.join(STATE_DIR, "voices")
META_ENC = os.path.join(STATE_DIR, "meta.enc")
RUN_SECS = int(os.environ.get("RUN_SECS", "0"))   # >0: exit after N seconds (slice mode)

REF_MAX_SECS = 60        # full minute of source voice (better clone accuracy)
PENDING_TTL_SECS = 86400 # unstaged voice kept 24 h; named voices never expire
TEXT_MAX = 4000          # total per clone request (auto-chunked at 600)
CHUNK_MAX = 600
SR = 24000

RESERVED = {"start", "help", "clone", "say", "forget", "status", "voices", "library",
            "list", "save", "use", "delete", "remove", "rename", "retrain",
            "speed", "repeat", "whoami"}
NAME_RE = re.compile(r"^[a-z][a-z0-9_]{1,19}$")

HELP = """🎙 *VoiceClone* — speak in any voice

*Quick clone*
Send a voice note (or audio file), then send any text → hear it in that voice.
Audio file *with a caption* = voice + text in one message.
You can also *reply to a voice note* with your text to clone it.

*Named voices*
After a voice arrives, tap 💾 *Keep & name it* (or /save <name>).
Then: /<name> <text> — e.g. /rahul Hello there
/voices — library · /retrain <name> — replace a voice · /delete <name>
/rename <old> <new> · /forget — clear staging · /forget all — wipe everything

*More*
/speed 0.9 — slower/faster (0.7–1.3) · /repeat — say the last text again
/status — what's saved

Tips: clean speech, up to 60 s. Personal use only."""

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


def send(chat_id, text, markup=None):
    text = str(text) if text else "(empty)"
    for i in range(0, len(text), 4000):
        body = {"chat_id": chat_id, "text": text[i:i + 4000],
                "parse_mode": "Markdown", "disable_web_page_preview": True}
        if markup and i == 0:
            body["reply_markup"] = markup
        try:
            requests.post(f"{API}/sendMessage", json=body, timeout=60)
        except Exception as e:
            log.warning("send failed: %s", e)


def send_voice(chat_id, ogg_path):
    with open(ogg_path, "rb") as f:
        r = requests.post(f"{API}/sendVoice",
                          data={"chat_id": chat_id},
                          files={"voice": ("voice.ogg", f, "audio/ogg")}, timeout=180)
    j = r.json()
    if not j.get("ok"):
        with open(ogg_path, "rb") as f:
            r = requests.post(f"{API}/sendAudio",
                              data={"chat_id": chat_id},
                              files={"audio": ("voice.ogg", f, "audio/ogg")}, timeout=180)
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


SILENCE_TRIM = ("silenceremove=start_periods=1:start_threshold=-50dB:start_silence=0.1,"
                "areverse,"
                "silenceremove=start_periods=1:start_threshold=-50dB:start_silence=0.1,"
                "areverse")


def _wav_duration(wav_bytes):
    try:
        with wave.open(io.BytesIO(wav_bytes), "rb") as w:
            return w.getnframes() / float(w.getframerate() or SR)
    except Exception:
        return 0.0


def prep_reference(raw):
    """Any audio -> 24 kHz mono wav, silence-trimmed, first REF_MAX_SECS only."""
    with tempfile.TemporaryDirectory() as td:
        src = os.path.join(td, "src")
        if raw[:4] == b"RIFF":
            src += ".wav"
        elif raw[:4] == b"fLaC":
            src += ".flac"
        elif raw[4:8] == b"ftyp":
            src += ".m4a"
        elif raw[:3] == b"ID3" or raw[:2] in (b"\xff\xfb", b"\xff\xf3", b"\xff\xf2"):
            src += ".mp3"
        else:
            src += ".ogg"   # ogg/opus (voice notes) and anything else
        open(src, "wb").write(raw)
        out = os.path.join(td, "ref.wav")
        base = ["-i", src, "-t", str(REF_MAX_SECS)]
        try:
            _ffmpeg(base + ["-af", SILENCE_TRIM, "-ac", "1", "-ar", str(SR), "-f", "wav", out])
        except Exception:
            _ffmpeg(base + ["-ac", "1", "-ar", str(SR), "-f", "wav", out])
        wav = open(out, "rb").read()
        dur = _wav_duration(wav)
        if dur < 0.5:
            raise RuntimeError("that audio has no speech in it (too short)")
        return wav, round(dur, 1)


def wav_to_ogg(wav_bytes, dst):
    with tempfile.TemporaryDirectory() as td:
        src = os.path.join(td, "in.wav")
        open(src, "wb").write(wav_bytes)
        _ffmpeg(["-i", src, "-c:a", "libopus", "-b:a", "32k", "-ar", "48000",
                 "-ac", "1", dst])
    return dst


def concat_wavs(parts):
    """Join same-format wav byte blobs (from the Space) into one."""
    if len(parts) == 1:
        return parts[0]
    params, frames = None, []
    for p in parts:
        with wave.open(io.BytesIO(p), "rb") as w:
            if params is None:
                params = w.getparams()
            frames.append(w.readframes(w.getnframes()))
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setparams(params)
        for f in frames:
            w.writeframes(f)
    return buf.getvalue()


def split_chunks(text, max_len=CHUNK_MAX):
    """Pack sentences into <=max_len chunks; hard-split overlong sentences."""
    sentences = re.findall(r"[^.!?]+(?:[.!?]+[\"')\]]*|$)", text.strip())
    if not sentences:
        sentences = [text.strip()]
    chunks, cur = [], ""
    for s in sentences:
        s = s.strip()
        while len(s) > max_len:            # one huge sentence -> word-split
            cut = s.rfind(" ", 0, max_len)
            cut = cut if cut > max_len // 2 else max_len
            piece, s = s[:cut].strip(), s[cut:].strip()
            if cur:
                chunks.append(cur)
                cur = ""
            chunks.append(piece)
        if not s:
            continue
        if cur and len(cur) + 1 + len(s) > max_len:
            chunks.append(cur)
            cur = s
        else:
            cur = (cur + " " + s).strip()
    if cur:
        chunks.append(cur)
    return [c for c in chunks if c]


# ---------------------------------------------------------------- sealed state
def _public_key():
    return PublicKey(base64.b64decode(open(KEY_PUB).read().strip()))


def _private_key():
    raw = os.environ.get("STATE_PRIVATE_KEY", "").strip()
    if not raw:
        raise RuntimeError("STATE_PRIVATE_KEY missing")
    return PrivateKey(base64.b64decode(raw))


def seal(payload_bytes):
    return SealedBox(_public_key()).encrypt(payload_bytes)


def unseal(blob):
    return SealedBox(_private_key()).decrypt(blob)


def save_blob(path, payload_bytes):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = path + ".tmp"
    open(tmp, "wb").write(seal(payload_bytes))
    os.replace(tmp, path)   # atomic: a crash never leaves half a state file


def load_blob(path):
    if not os.path.exists(path):
        return None
    try:
        return unseal(open(path, "rb").read())
    except Exception as e:
        log.warning("state decrypt failed (%s): %s", path, e)
        return None


def _pack(meta, wav_bytes):
    return json.dumps(meta).encode() + b"\n" + wav_bytes


def _unpack(data):
    if not data:
        return None, None
    head, _, wav = data.partition(b"\n")
    try:
        return json.loads(head), wav
    except Exception:
        return None, None


# pending (staging) voice -------------------------------------------------
def save_pending(wav_bytes, meta):
    save_blob(PENDING_ENC, _pack(meta, wav_bytes))


def load_pending():
    path = PENDING_ENC if os.path.exists(PENDING_ENC) else LEGACY_REF_ENC
    meta, wav = _unpack(load_blob(path))
    if wav is None:
        return None, None
    if time.time() - float(meta.get("ts", 0)) > PENDING_TTL_SECS:
        clear_pending()
        return None, None
    return meta, wav


def clear_pending():
    for p in (PENDING_ENC, LEGACY_REF_ENC):
        try:
            os.remove(p)
        except FileNotFoundError:
            pass


# named voice library ---------------------------------------------------
def voice_path(name):
    return os.path.join(VOICES_DIR, name + ".enc")


def save_voice(name, wav_bytes, meta):
    meta = dict(meta, name=name)
    save_blob(voice_path(name), _pack(meta, wav_bytes))


def load_voice(name):
    return _unpack(load_blob(voice_path(name)))


def delete_voice(name):
    try:
        os.remove(voice_path(name))
        return True
    except FileNotFoundError:
        return False


def list_voices(chat_id):
    out = []
    if os.path.isdir(VOICES_DIR):
        for fn in sorted(os.listdir(VOICES_DIR)):
            if not fn.endswith(".enc"):
                continue
            meta, _ = _unpack(load_blob(os.path.join(VOICES_DIR, fn)))
            if meta and meta.get("chat") == chat_id:
                out.append((fn[:-4], meta.get("dur", "?"), meta.get("ts", 0)))
    return out


# per-chat settings (sealed JSON) ----------------------------------------
def load_settings():
    data = load_blob(META_ENC)
    if not data:
        return {}
    try:
        return json.loads(data)
    except Exception:
        return {}


def chat_settings(chat_id):
    return load_settings().get(str(chat_id), {})


def update_setting(chat_id, **kw):
    all_s = load_settings()
    cur = all_s.setdefault(str(chat_id), {})
    for k, v in kw.items():
        if v is None:
            cur.pop(k, None)
        else:
            cur[k] = v
    save_blob(META_ENC, json.dumps(all_s).encode())
    return cur


def valid_name(name):
    name = (name or "").strip().lower()
    return name if NAME_RE.match(name) and name not in RESERVED else None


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


def space_clone(text, fd, speed=1.0, retries=3):
    """12-input studio contract — must match voicestudio-space/app.py + voice.py."""
    auth = {"Authorization": "Bearer " + HF_TOKEN} if HF_TOKEN else {}
    body = json.dumps({"data": [text, "Auto", fd, "", "", 32, 2.0, True,
                                float(speed), None, True, True]}).encode()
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


# ---------------------------------------------------------------- clone core
def clone_speech(chat_id, text, wav, record=True):
    """Speak `text` with reference wav. Handles chunking + voice-note send."""
    speed = float(chat_settings(chat_id).get("speed", 1.0))
    chunks = split_chunks(text)
    fd = space_upload(wav)
    outs = [space_clone(c, fd, speed=speed) for c in chunks]
    out = concat_wavs(outs)
    with tempfile.TemporaryDirectory() as td:
        ogg = wav_to_ogg(out, os.path.join(td, "out.ogg"))
        send_voice(chat_id, ogg)
    if record:
        update_setting(chat_id, last_text=text[:TEXT_MAX])
    log.info("cloned %d chars (%d chunk(s)) -> chat %s", len(text), len(chunks), chat_id)


def do_clone(chat_id, text, voice_name=None):
    text = (text or "").strip()
    if not text:
        send(chat_id, "Send the *text* you want spoken.")
        return
    if len(text) > TEXT_MAX:
        send(chat_id, f"❌ That's {len(text)} characters — keep it under {TEXT_MAX}.")
        return
    if voice_name:
        meta, wav = load_voice(voice_name)
        if wav is None or meta.get("chat") != chat_id:
            send(chat_id, f"❌ No saved voice `/{voice_name}`. See /voices.")
            return
        update_setting(chat_id, last_voice=voice_name)
    else:
        meta, wav = load_pending()
        if wav is None:   # fall back to the last named voice used
            last = chat_settings(chat_id).get("last_voice")
            if last:
                meta, wav = load_voice(last)
                if wav is not None and meta.get("chat") != chat_id:
                    wav = None
        if wav is None:
            send(chat_id, "🎤 No voice yet — send a voice note first, or /save <name> one.")
            return
    send(chat_id, "⏳ cloning… (~15 s, longer texts take a bit more)")
    clone_speech(chat_id, text, wav)


def preview_voice(chat_id, name, wav):
    """Short confirmation voice-note after a save. Failure never un-saves."""
    try:
        clone_speech(chat_id, f"Hello! This is your cloned voice, {name}.", wav, record=False)
    except Exception as e:
        log.warning("preview failed: %s", e)


def save_named(chat_id, name):
    """Promote the pending voice to a named library entry (overwrite = retrain)."""
    name = valid_name(name)
    if not name:
        send(chat_id, "❌ Name must be 2–20 chars, start with a letter, letters/digits/_ "
                      "only, and not clash with a bot command.")
        return
    meta, wav = load_pending()
    if wav is None:
        send(chat_id, "🎤 Nothing staged — send a voice note first, then /save <name>.")
        return
    existed = os.path.exists(voice_path(name))
    save_voice(name, wav, {"chat": chat_id, "ts": time.time(), "dur": meta.get("dur")})
    clear_pending()
    update_setting(chat_id, await_name=None, last_voice=name)
    verb = "re-trained" if existed else "saved"
    send(chat_id, f"✅ Voice `/{name}` {verb} ({meta.get('dur', '?')} s). "
                  f"Use: /{name} <text> · /voices to list. Preview:")
    preview_voice(chat_id, name, wav)


ASK_MARKUP = {"inline_keyboard": [
    [{"text": "💾 Keep & name it", "callback_data": "vc_keep"},
     {"text": "🎙 Clone another voice", "callback_data": "vc_another"}],
    [{"text": "🗑 Discard", "callback_data": "vc_discard"}],
]}


def ask_what_next(chat_id, dur, cloned=False):
    head = "🎙 Cloned!" if cloned else f"🎙 Voice received ({dur} s)."
    send(chat_id, head + "\n\nTap below to *keep & name* it for later texts, "
                        "*clone another voice* instead, or just send text now to "
                        "use it once. /save <name> also works.",
         markup=ASK_MARKUP)


def handle_reference(msg, chat_id, caption=None, source_msg=None):
    att = audio_attachment(source_msg or msg)
    if not att or not att.get("file_id"):
        send(chat_id, "Couldn't read that attachment.")
        return
    send(chat_id, "⏳ reading voice…")
    try:
        wav, dur = prep_reference(download_tg(att["file_id"]))
    except Exception as e:
        log.exception("reference prep failed")
        send(chat_id, f"⚠️ Couldn't read that audio: {e}")
        return

    st = chat_settings(chat_id)
    target = st.get("retrain")
    if target:   # this clip IS the retrain for a named voice
        save_voice(target, wav, {"chat": chat_id, "ts": time.time(), "dur": dur})
        update_setting(chat_id, retrain=None, last_voice=target, await_name=None)
        clear_pending()
        send(chat_id, f"✅ `/{target}` re-trained on the new clip ({dur} s). Preview:")
        if caption and caption.strip():
            clone_speech(chat_id, caption.strip(), wav)
        else:
            preview_voice(chat_id, target, wav)
        return

    save_pending(wav, {"chat": chat_id, "ts": time.time(), "dur": dur})
    if caption and caption.strip():
        send(chat_id, f"🎙 voice saved ({dur} s) — cloning your caption…")
        do_clone(chat_id, caption)
        ask_what_next(chat_id, dur, cloned=True)
    else:
        ask_what_next(chat_id, dur)


# ---------------------------------------------------------------- commands
def cmd_voices(chat_id):
    vs = list_voices(chat_id)
    if not vs:
        send(chat_id, "📭 No named voices yet.\nSend a voice note, then /save <name> "
                      "(later: /<name> <text>).")
        return
    lines = ["🎙 *Your voices*", ""]
    for name, dur, ts in vs:
        try:
            age = time.strftime("%b %d", time.localtime(ts))
        except Exception:
            age = "?"
        lines.append(f"/{name} — {dur} s · saved {age}\n   use: /{name} <text>")
    send(chat_id, "\n".join(lines))


def cmd_forget(chat_id, arg):
    arg = (arg or "").strip().lower()
    if arg == "all":
        n = 0
        for name, _, _ in list_voices(chat_id):
            delete_voice(name)
            n += 1
        clear_pending()
        update_setting(chat_id, await_name=None, retrain=None, last_voice=None, last_text=None)
        send(chat_id, f"🗑 Wiped {n} saved voice(s) + staged voice.")
    elif arg:
        name = valid_name(arg)
        if name and delete_voice(name):
            send(chat_id, f"🗑 `/{name}` deleted.")
        else:
            send(chat_id, f"❌ No voice `/{arg}`.")
    else:
        clear_pending()
        update_setting(chat_id, await_name=None)
        send(chat_id, "🗑 Staged voice cleared. (Named voices untouched — /forget <name> or /forget all.)")


def cmd_rename(chat_id, arg):
    parts = (arg or "").split()
    if len(parts) != 2:
        send(chat_id, "Usage: /rename <old> <new>")
        return
    old, new = valid_name(parts[0]), valid_name(parts[1])
    if not new:
        send(chat_id, "❌ New name invalid (2–20 chars, letters/digits/_, no command clash).")
        return
    meta, wav = load_voice(old) if old else (None, None)
    if wav is None or meta.get("chat") != chat_id:
        send(chat_id, f"❌ No voice `/{parts[0]}`.")
        return
    if os.path.exists(voice_path(new)):
        send(chat_id, f"❌ `/{new}` already exists — /delete it first or /retrain it.")
        return
    save_voice(new, wav, meta)
    delete_voice(old)
    if chat_settings(chat_id).get("last_voice") == old:
        update_setting(chat_id, last_voice=new)
    send(chat_id, f"✅ Renamed to `/{new}`.")


def cmd_speed(chat_id, arg):
    cur = chat_settings(chat_id).get("speed", 1.0)
    arg = (arg or "").strip()
    if not arg:
        send(chat_id, f"⏩ Speed: {cur}x · change with /speed 0.7–1.3")
        return
    try:
        v = float(arg)
    except ValueError:
        send(chat_id, "❌ /speed needs a number, e.g. /speed 0.9")
        return
    if not 0.7 <= v <= 1.3:
        send(chat_id, "❌ Speed must be 0.7–1.3.")
        return
    update_setting(chat_id, speed=v)
    send(chat_id, f"⏩ Speed set to {v}x for future clones.")


def cmd_status(chat_id):
    meta, _ = load_pending()
    lines = []
    if meta:
        left = int(PENDING_TTL_SECS - (time.time() - float(meta.get("ts", 0))))
        lines.append(f"🎙 Staged voice: {meta.get('dur', '?')} s ({max(left, 0) // 60} min left)")
    else:
        lines.append("🎙 Staged voice: none — send a voice note")
    vs = list_voices(chat_id)
    lines.append(f"📚 Named voices: {len(vs)}" + (f" ({', '.join('/' + n for n, _, _ in vs[:8])})" if vs else ""))
    st = chat_settings(chat_id)
    if st.get("last_voice"):
        lines.append(f"🔁 Last used: /{st['last_voice']}")
    lines.append(f"⏩ Speed: {st.get('speed', 1.0)}x")
    send(chat_id, "\n".join(lines))


# ---------------------------------------------------------------- router
def audio_attachment(m):
    if not m:
        return None
    if m.get("voice"):
        return m["voice"]
    if m.get("audio"):
        return m["audio"]
    doc = m.get("document") or {}
    mime = doc.get("mime_type") or ""
    fname = (doc.get("file_name") or "").lower()
    if mime.startswith("audio/") or fname.endswith(
            (".mp3", ".wav", ".m4a", ".ogg", ".opus", ".flac")):
        return doc
    return None


def dispatch_callback(cb):
    data = cb.get("data", "")
    chat_id = (cb.get("message") or {}).get("chat", {}).get("id", 0)
    uid = (cb.get("from") or {}).get("id", 0)
    try:
        tg("answerCallbackQuery", callback_query_id=cb["id"])
    except Exception:
        pass
    if not ALLOWED or uid not in ALLOWED:
        log.warning("BLOCKED callback uid=%s", uid)
        return
    try:
        if data == "vc_keep":
            _, wav = load_pending()
            if wav is None:
                send(chat_id, "⌛ That staged voice expired — send a new voice note.")
                return
            update_setting(chat_id, await_name=True)
            send(chat_id, "✏️ Send the voice name now, just the name — e.g. `voice1` or `rahul`. "
                          "Then /<name> <text> anytime.")
        elif data == "vc_another":
            clear_pending()
            update_setting(chat_id, await_name=None)
            send(chat_id, "🎙 Send a new voice note (or audio file, up to 60 s).")
        elif data == "vc_discard":
            clear_pending()
            update_setting(chat_id, await_name=None)
            send(chat_id, "🗑 Discarded.")
    except Exception as e:
        log.exception("callback error")
        send(chat_id, f"⚠️ {e}")


def dispatch(msg):
    chat_id = msg["chat"]["id"]
    uid = msg.get("from", {}).get("id", 0)
    text = (msg.get("text") or "").strip()
    caption = (msg.get("caption") or "").strip()
    setup_phase = not ALLOWED
    replied_att = audio_attachment(msg.get("reply_to_message"))

    # audio attachments (voice note / audio file / audio document)
    if audio_attachment(msg):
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
        parts = text.split(None, 1)
        arg = parts[1].strip() if len(parts) > 1 else ""
        name = cmd[1:].lower()
        try:
            if cmd in ("/clone", "/say"):
                if replied_att:
                    handle_reference(msg, chat_id, caption=arg, source_msg=msg.get("reply_to_message"))
                else:
                    do_clone(chat_id, arg)
            elif cmd == "/save":
                save_named(chat_id, arg)
            elif cmd == "/retrain":
                nm = valid_name(arg)
                if not nm:
                    send(chat_id, "Usage: /retrain <name> — then send the new voice note.")
                else:
                    update_setting(chat_id, retrain=nm, await_name=None)
                    send(chat_id, f"🎙 Send a new voice note now to re-train `/{nm}` "
                                  f"(replaces the old one).")
            elif cmd == "/use":
                p = arg.split(None, 1)
                if len(p) < 2:
                    send(chat_id, "Usage: /use <name> <text>")
                else:
                    do_clone(chat_id, p[1], voice_name=valid_name(p[0]) or p[0].lower())
            elif cmd in ("/voices", "/library", "/list"):
                cmd_voices(chat_id)
            elif cmd == "/forget":
                cmd_forget(chat_id, arg)
            elif cmd in ("/delete", "/remove"):
                cmd_forget(chat_id, arg)
            elif cmd == "/rename":
                cmd_rename(chat_id, arg)
            elif cmd == "/speed":
                cmd_speed(chat_id, arg)
            elif cmd == "/repeat":
                last = chat_settings(chat_id).get("last_text")
                if not last:
                    send(chat_id, "🔁 Nothing cloned yet.")
                else:
                    do_clone(chat_id, last,
                             voice_name=chat_settings(chat_id).get("last_voice"))
            elif cmd == "/status":
                cmd_status(chat_id)
            elif valid_name(name):
                # /<voicename> <text> — do_clone reports a clean error if missing
                if not arg:
                    send(chat_id, f"Usage: /{name} <text to speak>")
                else:
                    do_clone(chat_id, arg, voice_name=name)
            else:
                send(chat_id, "Unknown command. /help or /voices.")
        except Exception as e:
            log.exception("handler error")
            send(chat_id, f"⚠️ {e}")
        return

    # plain text
    if setup_phase or uid not in ALLOWED:
        log.warning("BLOCKED text uid=%s", uid)
        return
    try:
        st = chat_settings(chat_id)
        if st.get("await_name") and " " not in text:
            nm = valid_name(text)
            if nm:
                update_setting(chat_id, await_name=None)
                save_named(chat_id, nm)
                return
            send(chat_id, "❌ That name isn't valid — letters/digits/_, "
                          "2–20 chars, starting with a letter. Try again or /status.")
            return
        if replied_att:
            handle_reference(msg, chat_id, caption=text,
                             source_msg=msg.get("reply_to_message"))
        else:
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
            log.info("run limit reached, draining, exiting cleanly")
            pool.shutdown(wait=True)
            return
        try:
            r = requests.get(f"{API}/getUpdates",
                             params={"offset": offset, "timeout": 50,
                                     "allowed_updates": ["message", "callback_query"]},
                             timeout=70)
            j = r.json()
            if not j.get("ok"):
                log.warning("getUpdates: %s", j)
                time.sleep(5)
                continue
            for u in j.get("result", []):
                offset = u["update_id"] + 1   # confirm immediately (server-side)
                cb = u.get("callback_query")
                if cb:
                    pool.submit(dispatch_callback, cb)
                    continue
                m = u.get("message")
                if m and not m.get("service_message"):
                    pool.submit(dispatch, m)
        except Exception as e:
            log.warning("poll error: %s", e)
            time.sleep(3)


if __name__ == "__main__":
    main()
