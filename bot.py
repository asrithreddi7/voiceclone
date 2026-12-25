#!/usr/bin/env python3
"""VoiceClone — private Telegram voice-cloning bot ($0, no Mac inference).

Send a source voice (voice note OR audio file, up to 60 s) -> send text ->
get the text back spoken in the cloned voice as a Telegram voice message.

Engine = VoiceStudio OmniVoice Space (Apache-2.0), same 12-input /studio
contract the video pipelines use.

Quality pipeline (per reference clip)
  * Voice Doctor: grades the recording (speech amount, noise, clipping,
    loudness) and gives specific re-record tips.
  * Cleanup: silence trim -> high-pass -> gentle denoise -> loudnorm.
  * Best-speech selection: clearest ~25 s of speech is what gets cloned.
  * Transcript: Whisper (faster-whisper, cached model) transcribes the clip;
    the text is sent as ref_text and can be corrected with /transcript.
    If you read one of the bot's scripts, match % is reported.

Speaking pipeline (per clone)
  * normalize_text: numbers/dates/currency/percent/abbreviations spoken right.
  * /style (instruct), /quality presets (steps/guidance), /speed.
  * Optional /autofix AI polish (Pollinations, keyless) before cloning.
  * Long texts chunked (600 chars) and joined into one voice note.
  * 👍/👎 buttons: like saves the settings as best-for-that-voice,
    dislike auto-retries one notch clearer with the new settings.

Library & extras
  * Named voices: /save <name> -> /<name> <text>; /voices, /retrain,
    /delete, /rename, /forget. Preview voice-note right after saving.
  * /script short|full|consent|random — ElevenLabs-style read-aloud scripts.
  * /history + /redo, /repeat, /batch (txt file -> zip of voice notes),
    reply-to-a-voice-note cloning, file-with-caption one-shot cloning.

Hosting: 5-min GitHub Actions slices, self-chaining. All state is sealed
(libsodium SealedBox) into state/ and committed as ciphertext only:
pending.enc (staged voice, 24 h), voices/<name>.enc (library), meta.enc
(settings/history/doctor reports).

Personal use only — clone voices you have permission to use.
"""
import base64
import io
import json
import logging
import math
import os
import random
import re
import subprocess
import tempfile
import threading
import time
import wave
import zipfile
from array import array
from concurrent.futures import ThreadPoolExecutor
from difflib import SequenceMatcher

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

REF_MAX_SECS = 60        # accept a full minute of source voice
PENDING_TTL_SECS = 86400  # staged (unnamed) voice kept 24 h; named voices never expire
TEXT_MAX = 4000          # per clone request (auto-chunked)
CHUNK_MAX = 600
BATCH_MAX_LINES = 10
SR = 24000

AI_URL = "https://text.pollinations.ai/openai"

RESERVED = {"start", "help", "clone", "say", "sayas", "polish", "autofix",
            "forget", "status", "doctor", "transcript", "script", "scripts",
            "samples", "practice", "voices", "library", "list", "save", "use",
            "delete", "remove", "rename", "retrain", "speed", "style",
            "quality", "repeat", "history", "redo", "batch"}
NAME_RE = re.compile(r"^[a-z][a-z0-9_]{1,19}$")

QUALITY_PRESETS = {
    "low": {"steps": 16, "guidance": 1.8},
    "balanced": {"steps": 32, "guidance": 2.0},
    "high": {"steps": 48, "guidance": 2.5},
}
NEXT_QUALITY = {"low": "balanced", "balanced": "high", "high": "high"}

# ElevenLabs-style read-aloud scripts: varied sounds, numbers, questions,
# pauses and expression, sized to typical speaking pace (~150 wpm).
CONSENT_LINE = ("I confirm that this is my own voice, or I have permission to clone "
                "this voice, and I will use this clone only for personal, lawful purposes.")
SCRIPTS = {
    "short": ("😀 Short script (~15 s)\n\n"
              "Hello, this is my voice. The quick brown fox jumps over the lazy dog, "
              "and five boxing wizards jump quickly through the bright morning light."),
    "medium": ("🎙 Medium script (~30 s)\n\n"
              "Welcome to my voice clone test. On a quiet evening in twenty twenty-six, "
              "we drove through the hills, stopped for coffee, and laughed about the "
              "strange little shop that sold maps, clocks, and old wooden radios. "
              "Wasn't that journey wonderful? Yes, it truly was."),
    "full": ("📜 Full script (~60 s)\n\n"
             + CONSENT_LINE + " "
             "The sun rose slowly over the harbour, and the fishing boats moved "
             "quietly across the silver water. Maria carried a basket of oranges, "
             "three letters, and a small brass key. 'We leave at seven,' she said, "
             "'so please hurry, the train to the city costs only forty-two rupees, "
             "and it never waits!' He smiled, checked his watch twice, and ran "
             "toward the station as the church bell struck eight."),
    "consent": ("✅ Consent line (~12 s)\n\n" + CONSENT_LINE),
}
PRACTICE_LINES = [
    "Prices rose by twelve percent, from forty rupees to forty-five, at the city market.",
    "Can you believe it? She finished the marathon in under three hours flat!",
    "Doctor Smith's prescription says take two tablets twice daily after meals.",
    "On the fifth of May, twenty twenty-five, the library opens its new reading room.",
    "Peter Piper picked a peck of pickled peppers by the peppery seashore.",
    "The meeting moves from Tuesday to Thursday at half past four in the afternoon.",
    "Wow, look at that rainbow stretching all the way over the valley!",
    "Please remember to water the plants, feed the cat, and lock the back door.",
]

HELP = """🎙 *VoiceClone* — speak in any voice

*New voice?* /script — pick a read-aloud script (short/full/consent/random),
record yourself reading it, send the voice note. The bot grades the
recording, transcribes it, and tells you how well you matched the script.

*Quick clone:* send a voice note (or audio file), then send any text.
File *with caption* = both in one message. Replying to a voice note with
text also works.

*Named voices:* tap 💾 after sending a voice (or /save <name>), then
/<name> <text> anytime. /voices lists · /retrain <name> replaces a voice ·
/delete, /rename, /forget manage them.

*Sound better:* /style whisper|excited|calm… · /quality low|balanced|high ·
/speed 0.7–1.3 · /polish <text> AI-rewrites it speakable · /autofix on
Numbers, dates, money and abbreviations are fixed automatically.

*More:* /history + /redo <n> · /repeat · /batch (txt file → zip of voice
notes) · /doctor (last recording grade) · /transcript <fixed text>
Rate any clone with 👍/👎 — the bot remembers each voice's best settings.

Personal use only — clone voices you have permission to use."""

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


def send_voice(chat_id, ogg_path, feedback=False):
    data = {"chat_id": chat_id}
    if feedback:
        data["reply_markup"] = json.dumps(FEEDBACK_MARKUP)
    with open(ogg_path, "rb") as f:
        r = requests.post(f"{API}/sendVoice", data=data,
                          files={"voice": ("voice.ogg", f, "audio/ogg")}, timeout=180)
    j = r.json()
    if not j.get("ok"):
        with open(ogg_path, "rb") as f:
            r = requests.post(f"{API}/sendAudio", data={"chat_id": chat_id},
                              files={"audio": ("voice.ogg", f, "audio/ogg")}, timeout=180)
        j = r.json()
        if not j.get("ok"):
            raise RuntimeError("send failed: " + j.get("description", "?"))


def send_document(chat_id, path, caption=None):
    data = {"chat_id": chat_id}
    if caption:
        data["caption"] = caption[:1024]
    with open(path, "rb") as f:
        r = requests.post(f"{API}/sendDocument", data=data,
                          files={"document": (os.path.basename(path), f)}, timeout=300)
    j = r.json()
    if not j.get("ok"):
        raise RuntimeError("sendDocument failed: " + j.get("description", "?"))


def norm_cmd(t):
    return t.split()[0].split("@")[0].strip() if t and t.split() else ""


def download_tg(file_id):
    f = tg("getFile", file_id=file_id)
    r = requests.get(f"https://api.telegram.org/file/bot{TOKEN}/{f['file_path']}", timeout=120)
    r.raise_for_status()
    return r.content


# ---------------------------------------------------------------- ffmpeg / audio
def _ffmpeg(args, timeout=120):
    p = subprocess.run(["ffmpeg", "-y", "-hide_banner", "-loglevel", "error"] + args,
                       capture_output=True, text=True, timeout=timeout)
    if p.returncode != 0:
        raise RuntimeError("ffmpeg: " + (p.stderr or "")[-300:])
    return p


def _wav_params(wav_bytes):
    with wave.open(io.BytesIO(wav_bytes), "rb") as w:
        return w.getparams(), w.readframes(w.getnframes())


def _wav_duration(wav_bytes):
    try:
        with wave.open(io.BytesIO(wav_bytes), "rb") as w:
            return w.getnframes() / float(w.getframerate() or SR)
    except Exception:
        return 0.0


SILENCE_TRIM = ("silenceremove=start_periods=1:start_threshold=-50dB:start_silence=0.1,"
                "areverse,"
                "silenceremove=start_periods=1:start_threshold=-50dB:start_silence=0.1,"
                "areverse")
CLEAN_CHAIN = "highpass=f=80,afftdn=nr=8,loudnorm=I=-16:TP=-1.5:LRA=11"


def _samples(wav_bytes):
    """int16 mono samples + params, or (None, None) if not 16-bit wav."""
    try:
        params, frames = _wav_params(wav_bytes)
    except Exception:
        return None, None
    if params.sampwidth != 2:
        return None, params
    a = array("h")
    a.frombytes(frames[:len(frames) - (len(frames) % 2)])
    if params.nchannels > 1:   # downmix crudely (take ch0) — prep output is mono anyway
        a = a[::params.nchannels]
    return a, params


def _window_dbs(samples, sr, win_s=0.1):
    win = max(1, int(sr * win_s))
    out = []
    for i in range(0, len(samples) - win + 1, win):
        seg = samples[i:i + win]
        rms = math.sqrt(sum(x * x for x in seg) / len(seg)) if seg else 0.0
        out.append(20 * math.log10(rms / 32768.0) if rms > 0 else -80.0)
    return out


def _pct(sorted_vals, p):
    if not sorted_vals:
        return -80.0
    return sorted_vals[min(len(sorted_vals) - 1, max(0, int(p * len(sorted_vals))))]


def analyze_wav(wav_bytes):
    """Voice-Doctor metrics from a 16-bit wav. Pure stdlib, no numpy needed."""
    samples, params = _samples(wav_bytes)
    if samples is None or not len(samples):
        return {"duration": 0.0, "speech_secs": 0.0, "silence_pct": 100.0,
                "peak_db": -80.0, "rms_db": -80.0, "clip_pct": 0.0,
                "noise_db": -80.0, "snr_db": 0.0}
    sr = params.framerate
    peak = max(max(samples), -min(samples)) if samples else 0
    clip = sum(1 for x in samples if abs(x) >= 32760) / len(samples) * 100
    rms = math.sqrt(sum(x * x for x in samples) / len(samples))
    dbs = _window_dbs(samples, sr)
    srt = sorted(dbs)
    noise = _pct(srt, 0.10)
    speech_db = _pct(srt, 0.90)
    # absolute-capped threshold: continuous loud speech has no quiet windows,
    # so a purely relative threshold would call everything silence
    thresh = min(-40.0, max(-58.0, noise + 10.0))
    speech_secs = sum(1 for d in dbs if d > thresh) * 0.1
    silence_pct = (sum(1 for d in dbs if d < -50.0) / len(dbs) * 100) if dbs else 100.0
    return {
        "duration": round(len(samples) / sr, 1),
        "speech_secs": round(speech_secs, 1),
        "silence_pct": round(silence_pct, 1),
        "peak_db": round(20 * math.log10(peak / 32768.0) if peak else -80.0, 1),
        "rms_db": round(20 * math.log10(rms / 32768.0) if rms else -80.0, 1),
        "clip_pct": round(clip, 2),
        "noise_db": round(noise, 1),
        "snr_db": round(max(0.0, speech_db - noise), 1),
    }


def doctor_grade(m):
    """-> (grade letter, [tips]) from analyze_wav metrics."""
    tips = []
    score = 0
    if m["speech_secs"] >= 25:
        score += 2
    elif m["speech_secs"] >= 12:
        score += 1
    elif m["speech_secs"] < 4:
        score -= 2
        tips.append("Too little speech — read for at least 20–30 seconds.")
    if m["snr_db"] >= 18:
        score += 2
    elif m["snr_db"] >= 12:
        score += 1
    elif m["snr_db"] < 6 and m["silence_pct"] >= 10:
        # (with <10% silence the noise floor is unmeasurable — continuous speech)
        score -= 2
        tips.append("Background is noisy — record in a quiet room, soft furnishings help.")
    if m["clip_pct"] > 1.0:
        score -= 2
        tips.append("Audio is clipping/distorting — move the phone a little farther away.")
    elif m["clip_pct"] > 0.1:
        score -= 1
    if m["rms_db"] < -28:
        score -= 1
        tips.append("Very quiet — speak louder and closer to the microphone.")
    if m["silence_pct"] > 60:
        score -= 1
        tips.append("Lots of silence — pause less between sentences.")
    if m["duration"] > 55:
        tips.append("Over ~55 s — the bot keeps the clearest speech (that's fine).")
    grade = "A" if score >= 4 else "B" if score >= 2 else "C" if score >= 0 else "D"
    if grade == "A":
        tips.append("Excellent recording — this should clone well.")
    elif grade == "B":
        tips.append("Good recording.")
    return grade, tips


def select_best_speech(wav_bytes, target_secs=25.0):
    """Keep the clearest speech runs (up to ~target_secs), joined with short gaps."""
    samples, params = _samples(wav_bytes)
    if samples is None or not len(samples):
        return wav_bytes
    sr = params.framerate
    win = max(1, int(sr * 0.1))
    dbs = _window_dbs(samples, sr)
    if not dbs:
        return wav_bytes
    noise = _pct(sorted(dbs), 0.10)
    thresh = min(-32.0, max(-58.0, noise + 12.0))
    speech = [d > thresh for d in dbs]
    # runs of speech, merging gaps <=0.3 s
    runs, i = [], 0
    while i < len(speech):
        if not speech[i]:
            i += 1
            continue
        j = i
        gap = 0
        while j < len(speech):
            if speech[j]:
                gap = 0
            else:
                gap += 1
                if gap > 3:
                    break
            j += 1
        end = j - gap
        if end - i >= 8:   # >=0.8 s of speech
            seg = samples[i * win:end * win]
            seg_db = [d for d in dbs[i:end] if d > thresh]
            mean_db = sum(seg_db) / len(seg_db) if seg_db else noise
            clip_frac = (sum(1 for x in seg if abs(x) >= 32760) / len(seg)) if seg else 0
            score = ((end - i) * 0.1) * (0.5 + max(0.0, mean_db - noise) / 25.0) \
                * (1 - min(0.9, clip_frac * 20))
            runs.append((score, i * win, end * win))
        i = j
    if not runs:
        return wav_bytes
    runs.sort(key=lambda r: -r[0])
    picked, total = [], 0.0
    for score, a, b in runs:
        dur = (b - a) / sr
        if total >= target_secs:
            break
        if total + dur > target_secs + 5 and picked:
            continue
        picked.append((a, b))
        total += dur
    if not picked or total < 2.0:
        return wav_bytes
    picked.sort()
    gap = array("h", [0] * int(sr * 0.2))
    out = array("h")
    for k, (a, b) in enumerate(picked):
        if k:
            out.extend(gap)
        out.extend(samples[a:b])
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(sr)
        w.writeframes(out.tobytes())
    return buf.getvalue()


_WHISPER = {"model": None}
_WHISPER_LOCK = threading.Lock()


def transcribe_audio(wav_bytes):
    """faster-whisper 'base' on CPU int8. Failure -> '' (clone still works).

    Feeds the model a decoded 16 kHz float waveform (stdlib wave + numpy)
    instead of a file path, avoiding faster-whisper's PyAV decode path,
    which breaks across PyAV versions (metadata_errors kwarg removed).
    """
    try:
        import numpy as np
        samples, params = _samples(wav_bytes)
        if samples is None or not len(samples):
            return ""
        arr = np.asarray(samples, dtype=np.float32) / 32768.0
        sr = params.framerate
        if sr != 16000:
            n_out = max(1, int(len(arr) * 16000 / sr))
            arr = np.interp(np.linspace(0, len(arr) - 1, n_out),
                            np.arange(len(arr)), arr).astype(np.float32)
        with _WHISPER_LOCK:
            if _WHISPER["model"] is None:
                from faster_whisper import WhisperModel
                _WHISPER["model"] = WhisperModel("base", device="cpu", compute_type="int8")
            model = _WHISPER["model"]
        segs, _info = model.transcribe(arr, beam_size=1, vad_filter=True)
        return " ".join(s.text.strip() for s in segs).strip()
    except Exception as e:
        log.warning("transcription unavailable: %s", e)
        return ""


def _script_match(expected, heard):
    def words(t):
        return re.findall(r"[a-z0-9']+", (t or "").lower())
    a, b = words(expected), words(heard)
    if not a or not b:
        return None
    return round(SequenceMatcher(None, a, b).ratio() * 100)


def prep_reference(raw, expected_text=None):
    """Any audio -> (clone-ready wav, duration_s, doctor_report).

    Pipeline: silence-trim -> analyze (doctor) -> clean -> best-speech
    selection -> Whisper transcript (+ script match when one was issued).
    """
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
            src += ".ogg"
        open(src, "wb").write(raw)
        stage = os.path.join(td, "stage.wav")
        conv = ["-ac", "1", "-ar", str(SR), "-f", "wav"]
        try:
            _ffmpeg(["-i", src, "-t", str(REF_MAX_SECS), "-af", SILENCE_TRIM] + conv + [stage])
        except Exception:
            _ffmpeg(["-i", src, "-t", str(REF_MAX_SECS)] + conv + [stage])
        stage_wav = open(stage, "rb").read()
        metrics = analyze_wav(stage_wav)
        grade, tips = doctor_grade(metrics)

        clean = os.path.join(td, "clean.wav")
        try:
            _ffmpeg(["-i", stage, "-af", CLEAN_CHAIN] + conv + [clean])
            selected = select_best_speech(open(clean, "rb").read())
        except Exception:
            selected = stage_wav
        if _wav_duration(selected) < 0.5:
            selected = stage_wav
        dur = _wav_duration(selected)
        if dur < 0.5:
            raise RuntimeError("that audio has no speech in it (too short)")

        transcript = transcribe_audio(selected)
        report = {"grade": grade, "tips": tips, "metrics": metrics,
                  "transcript": transcript,
                  "match": _script_match(expected_text, transcript) if expected_text else None,
                  "dur": round(dur, 1)}
        return selected, round(dur, 1), report


def wav_to_ogg(wav_bytes, dst):
    dur = _wav_duration(wav_bytes)
    chain = "loudnorm=I=-16:TP=-1.5:LRA=11"
    if dur > 0.3:
        chain += f",afade=t=in:st=0:d=0.05,afade=t=out:st={max(0.0, dur - 0.08):.2f}:d=0.05"
    with tempfile.TemporaryDirectory() as td:
        src = os.path.join(td, "in.wav")
        open(src, "wb").write(wav_bytes)
        try:
            _ffmpeg(["-i", src, "-af", chain, "-c:a", "libopus", "-b:a", "32k",
                     "-ar", "48000", "-ac", "1", dst])
        except Exception:
            _ffmpeg(["-i", src, "-c:a", "libopus", "-b:a", "32k", "-ar", "48000",
                     "-ac", "1", dst])
    return dst


def concat_wavs(parts):
    if len(parts) == 1:
        return parts[0]
    params, frames = None, []
    for p in parts:
        prm, fr = _wav_params(p)
        if params is None:
            params = prm
        frames.append(fr)
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setparams(params)
        for f in frames:
            w.writeframes(f)
    return buf.getvalue()


def split_chunks(text, max_len=CHUNK_MAX):
    sentences = re.findall(r"[^.!?]+(?:[.!?]+[\"')\]]*|$)", text.strip())
    if not sentences:
        sentences = [text.strip()]
    chunks, cur = [], ""
    for s in sentences:
        s = s.strip()
        while len(s) > max_len:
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


# ---------------------------------------------------------------- say-it-right
_ONES = ["zero", "one", "two", "three", "four", "five", "six", "seven", "eight",
         "nine", "ten", "eleven", "twelve", "thirteen", "fourteen", "fifteen",
         "sixteen", "seventeen", "eighteen", "nineteen"]
_TENS = ["", "", "twenty", "thirty", "forty", "fifty", "sixty", "seventy",
         "eighty", "ninety"]
_MONTHS = ["January", "February", "March", "April", "May", "June", "July",
           "August", "September", "October", "November", "December"]
_ABBR = {
    "mr": "Mister", "dr": "Doctor", "prof": "Professor", "vs": "versus",
    "etc": "et cetera", "eg": "for example", "ie": "that is",
    "approx": "approximately", "dept": "department", "govt": "government",
    "inc": "incorporated", "ltd": "limited",
}
_EMOJI_RE = re.compile(
    "[\U0001F000-\U0001FAFF\u2600-\u27BF\uFE0F\u200d\u2190-\u21FF\u2300-\u23FF]+")


def _num_words(n):
    n = int(n)
    if n == 0:
        return "zero"
    if n < 0:
        return "minus " + _num_words(-n)
    if n < 20:
        return _ONES[n]
    if n < 100:
        q, r = divmod(n, 10)
        return _TENS[q] + ((" " + _ONES[r]) if r else "")
    if n < 1000:
        q, r = divmod(n, 100)
        return _ONES[q] + " hundred" + ((" " + _num_words(r)) if r else "")
    for scale, name in ((10**9, "billion"), (10**6, "million"), (10**3, "thousand")):
        if n >= scale:
            q, r = divmod(n, scale)
            return _num_words(q) + " " + name + ((" " + _num_words(r)) if r else "")
    return str(n)


def _year_words(y):
    y = int(y)
    if 2000 <= y <= 2099:
        return "two thousand" if y == 2000 else "twenty " + _num_words(y - 2000)
    if 1900 <= y <= 1999:
        return "nineteen hundred" if y == 1900 else "nineteen " + _num_words(y - 1900)
    if 1100 <= y <= 1999 and y % 100 == 0:
        return _num_words(y // 100) + " hundred"
    return _num_words(y)


def _ordinal_words(n):
    words = _num_words(abs(int(n))).split()
    irregular = {"one": "first", "two": "second", "three": "third", "five": "fifth",
                 "eight": "eighth", "nine": "ninth", "twelve": "twelfth"}
    last = words[-1]
    if last in irregular:
        words[-1] = irregular[last]
    elif last == "hundred":
        words[-1] = "hundredth"
    elif last in ("thousand", "million", "billion"):
        words[-1] = last + "th"
    elif last.endswith("y") and last in _TENS:
        words[-1] = last[:-1] + "ieth"
    else:
        words[-1] = last + "th"
    return ("minus " if n < 0 else "") + " ".join(words)


def _amount_words(s):
    s = str(s).replace(",", "")
    neg = s.startswith("-")
    s = s.lstrip("-")
    if "." in s:
        ip, fp = s.split(".", 1)
        words = _num_words(int(ip or 0))
        fp = fp.rstrip("0")
        if fp:
            words += " point " + " ".join(_ONES[int(d)] for d in fp)
    else:
        words = _num_words(int(s or 0))
    return ("minus " + words) if neg else words


def normalize_text(text):
    """Rewrite text the way it should be *spoken* (numbers, dates, money…)."""
    t = (text or "").strip()
    t = re.sub(r"https?://\S+|www\.\S+", " link ", t)
    t = re.sub(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+",
               lambda m: m.group(0).replace("_", " ").replace("-", " ")
               .replace("@", " at ").replace(".", " dot "), t)
    t = re.sub(r"(₹|Rs\.?|INR|\$|USD)\s*(-?\d[\d,]*(?:\.\d+)?)",
               lambda m: ("rupees " if m.group(1).lower().startswith(("₹", "rs", "inr"))
                          else "dollars ") + _amount_words(m.group(2)),
               t, flags=re.I)
    def _date(m):
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
        if 1 <= mo <= 12 and 1 <= d <= 31:
            return f"{_num_words(d)} {_MONTHS[mo - 1]} {_year_words(y)}"
        return m.group(0)
    t = re.sub(r"\b(\d{4})-(\d{1,2})-(\d{1,2})\b", _date, t)
    t = re.sub(r"\b(\d{1,2})/(\d{1,2})/(\d{4})\b",
               lambda m: (f"{_num_words(int(m.group(1)))} {_MONTHS[int(m.group(2)) - 1]} "
                          f"{_year_words(int(m.group(3)))}"
                          if 1 <= int(m.group(2)) <= 12 else m.group(0)), t)
    t = re.sub(r"(-?\d[\d,]*(?:\.\d+)?)\s*%",
               lambda m: _amount_words(m.group(1)) + " percent", t)
    def _time(m):
        h, mi = int(m.group(1)), int(m.group(2))
        if mi == 0:
            return _num_words(h) + " o'clock"
        if mi < 10:
            return f"{_num_words(h)} oh {_num_words(mi)}"
        return f"{_num_words(h)} {_amount_words(str(mi))}"
    t = re.sub(r"\b(\d{1,2}):(\d{2})\b", _time, t)
    t = re.sub(r"\b(\d[\d,]*)(st|nd|rd|th)\b",
               lambda m: _ordinal_words(int(m.group(1).replace(",", ""))), t, flags=re.I)
    t = re.sub(r"-?\d[\d,]*(?:\.\d+)?", lambda m: _amount_words(m.group(0)), t)
    def _abbr(m):
        w = m.group(1).lower()
        rep = _ABBR[w]
        return rep.title() if m.group(1)[0].isupper() else rep
    t = re.sub(r"\be\.g\.", "for example", t, flags=re.I)
    t = re.sub(r"\bi\.e\.", "that is", t, flags=re.I)
    t = re.sub(r"\b(" + "|".join(_ABBR) + r")\b\.?",
               lambda m: _abbr(m), t, flags=re.I)
    t = t.replace("&", " and ")
    t = t.replace("...", ", ").replace("…", ", ")
    t = re.sub(r"([!?])\1+", r"\1", t)
    t = _EMOJI_RE.sub(" ", t)
    t = re.sub(r"\s+", " ", t)
    t = re.sub(r"\s+([,.!?])", r"\1", t)
    return t.strip()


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
    os.replace(tmp, path)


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


def voice_path(name):
    return os.path.join(VOICES_DIR, name + ".enc")


def save_voice(name, wav_bytes, meta):
    save_blob(voice_path(name), _pack(dict(meta, name=name), wav_bytes))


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


def next_suggested_name(chat_id):
    n = 1
    while os.path.exists(voice_path(f"voice{n}")):
        n += 1
    return f"voice{n}"


# ---------------------------------------------------------------- VoiceStudio Space
def space_upload(wav_bytes, name="ref.wav"):
    boundary = "----vc" + str(os.getpid())
    body = (b"--" + boundary.encode() + b"\r\n"
            b'Content-Disposition: form-data; name="files"; filename="' + name.encode() + b'"\r\n'
            b"Content-Type: audio/wav\r\n\r\n" + wav_bytes
            + b"\r\n--" + boundary.encode() + b"--\r\n")
    headers = {"Content-Type": "multipart/form-data; boundary=" + boundary}
    if HF_TOKEN:
        headers["Authorization"] = "Bearer " + HF_TOKEN
    r = requests.post(SPACE + "/gradio_api/upload", data=body, headers=headers, timeout=120)
    r.raise_for_status()
    p = r.json()[0]
    return {"path": p, "url": SPACE + "/gradio_api/file=" + p, "orig_name": name,
            "size": len(wav_bytes), "mime_type": "audio/wav",
            "meta": {"_type": "gradio.FileData"}}


def space_clone(text, fd, speed=1.0, steps=32, guidance=2.0, instruct="",
                ref_text="", retries=3):
    """12-input studio contract — must match voicestudio-space/app.py + voice.py."""
    auth = {"Authorization": "Bearer " + HF_TOKEN} if HF_TOKEN else {}
    body = json.dumps({"data": [text, "Auto", fd, ref_text or "", instruct or "",
                                int(steps), float(guidance), True, float(speed),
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


# ---------------------------------------------------------------- AI polish (Pollinations)
def ai_call(messages, max_tokens=500):
    payload = {"model": "openai", "messages": messages,
               "max_tokens": max_tokens, "temperature": 0.3}
    last = None
    for attempt in range(3):
        try:
            r = requests.post(AI_URL, headers={"Content-Type": "application/json"},
                              json=payload, timeout=90)
        except Exception as e:
            last = e
            time.sleep(5)
            continue
        if r.status_code == 402:
            wait = 46
            m = re.search(r"Retry after (\d+)s", r.text)
            if m:
                wait = int(m.group(1)) + 2
            time.sleep(wait)
            last = RuntimeError("AI free limit")
            continue
        if r.status_code != 200:
            last = RuntimeError(f"AI HTTP {r.status_code}: {r.text[:120]}")
            time.sleep(5)
            continue
        return r.json()["choices"][0]["message"]["content"]
    raise RuntimeError(str(last) if last else "AI unavailable")


def polish_text(text):
    reply = ai_call([
        {"role": "system", "content":
         "Rewrite the user's text so it sounds natural when spoken aloud by a "
         "voice actor: fix grammar, make sentences flow, keep ALL meaning and "
         "numbers exactly. Reply with ONLY the rewritten text, no quotes, no "
         "explanation, no markdown."},
        {"role": "user", "content": text}], max_tokens=600)
    return reply.strip().strip('"').strip() or text


# ---------------------------------------------------------------- clone core
def effective_params(chat_id, voice_name=None):
    st = chat_settings(chat_id)
    params = {"speed": float(st.get("speed", 1.0)),
              "quality": st.get("quality", "balanced"),
              "style": st.get("style", "")}
    best = st.get("best") or {}
    saved = best.get(voice_name) if voice_name else best.get("__staged__")
    if saved:
        params.update({k: saved[k] for k in ("speed", "quality", "style", "guidance")
                       if k in saved})
    return params


def synthesize(text, wav, ref_text="", params=None):
    """Speak text with reference wav. Returns joined wav bytes."""
    params = params or {}
    preset = QUALITY_PRESETS.get(params.get("quality", "balanced"), QUALITY_PRESETS["balanced"])
    chunks = split_chunks(normalize_text(text))
    if not chunks:
        raise RuntimeError("nothing to speak after cleanup")
    fd = space_upload(wav)
    outs = [space_clone(c, fd, speed=params.get("speed", 1.0),
                         steps=params.get("steps", preset["steps"]),
                         guidance=params.get("guidance", preset["guidance"]),
                         instruct=params.get("style", ""), ref_text=ref_text)
            for c in chunks]
    return concat_wavs(outs)


FEEDBACK_MARKUP = {"inline_keyboard": [[
    {"text": "👍 Good", "callback_data": "vc_like"},
    {"text": "👎 Bad — redo better", "callback_data": "vc_dislike"},
]]}


def clone_speech(chat_id, text, wav, voice_name=None, ref_text="",
                 params_override=None, record=True, feedback=True):
    params = effective_params(chat_id, voice_name)
    if params_override:
        params.update(params_override)
    out = synthesize(text, wav, ref_text=ref_text, params=params)
    with tempfile.TemporaryDirectory() as td:
        ogg = wav_to_ogg(out, os.path.join(td, "out.ogg"))
        send_voice(chat_id, ogg, feedback=record and feedback)
    if record:
        used = {k: params[k] for k in ("speed", "quality", "style") if k in params}
        if "guidance" in params:
            used["guidance"] = params["guidance"]
        st = chat_settings(chat_id)
        hist = (st.get("history") or []) + [{
            "text": text[:500], "voice": voice_name or "staged",
            "ts": int(time.time())}]
        update_setting(chat_id, last_text=text[:TEXT_MAX],
                       last_voice=voice_name,
                       last_clone={"voice": voice_name or "__staged__",
                                   "text": text[:1000], "params": used},
                       history=hist[-20:])
    log.info("cloned %d chars -> chat %s", len(text), chat_id)
    return params


def resolve_voice(chat_id, voice_name=None):
    """-> (meta, wav, label_or_None, ref_text). Named chat must own the voice."""
    if voice_name:
        meta, wav = load_voice(voice_name)
        if wav is None or meta.get("chat") != chat_id:
            return None, None, None, ""
        return meta, wav, voice_name, meta.get("ref_text", "")
    meta, wav = load_pending()
    if wav is not None and meta.get("chat") == chat_id:
        return meta, wav, None, meta.get("ref_text", "")
    last = chat_settings(chat_id).get("last_voice")
    if last:
        meta, wav = load_voice(last)
        if wav is not None and meta.get("chat") == chat_id:
            return meta, wav, last, meta.get("ref_text", "")
    return None, None, None, ""


def do_clone(chat_id, text, voice_name=None, style_override=None, skip_autofix=False):
    text = (text or "").strip()
    if not text:
        send(chat_id, "Send the *text* you want spoken.")
        return
    if len(text) > TEXT_MAX:
        send(chat_id, f"❌ That's {len(text)} characters — keep it under {TEXT_MAX}.")
        return
    st = chat_settings(chat_id)
    if st.get("autofix") and not skip_autofix:
        try:
            polished = polish_text(text)
            if polished and polished != text:
                text = polished
                send(chat_id, "🤖 Auto-polished your text for speaking.")
        except Exception as e:
            log.warning("autofix failed: %s", e)
    meta, wav, label, ref_text = resolve_voice(chat_id, voice_name)
    if wav is None:
        if voice_name:
            send(chat_id, f"❌ No saved voice `/{voice_name}`. /voices to list.")
        else:
            send(chat_id, "🎤 No voice yet — send a voice note first (or /script for a text to read).")
        return
    send(chat_id, "⏳ cloning… (~15 s; longer texts take a bit more)")
    override = {}
    if style_override:
        override["style"] = style_override
    clone_speech(chat_id, text, wav, voice_name=label, ref_text=ref_text,
                 params_override=override or None)


def preview_voice(chat_id, name, wav, ref_text=""):
    try:
        clone_speech(chat_id, f"Hello! This is your cloned voice, {name}.", wav,
                     voice_name=name, ref_text=ref_text, record=False)
    except Exception as e:
        log.warning("preview failed: %s", e)


def save_named(chat_id, name):
    name = valid_name(name)
    if not name:
        send(chat_id, "❌ Name: 2–20 chars, starts with a letter, letters/digits/_ "
                      "only, and no clash with bot commands.")
        return
    meta, wav = load_pending()
    if wav is None:
        send(chat_id, "🎤 Nothing staged — send a voice note first, then /save <name>.")
        return
    existed = os.path.exists(voice_path(name))
    save_meta = {"chat": chat_id, "ts": time.time(), "dur": meta.get("dur"),
                 "ref_text": meta.get("ref_text", ""), "grade": meta.get("grade")}
    save_voice(name, wav, save_meta)
    clear_pending()
    update_setting(chat_id, await_name=None, last_voice=name)
    send(chat_id, f"✅ Voice `/{name}` {'re-trained' if existed else 'saved'} "
                  f"({meta.get('dur', '?')} s). Use /{name} <text> anytime. Preview:")
    preview_voice(chat_id, name, wav, ref_text=meta.get("ref_text", ""))


ASK_MARKUP = {"inline_keyboard": [
    [{"text": "💾 Keep & name it", "callback_data": "vc_keep"},
     {"text": "💾 Save as voice", "callback_data": "vc_keep_auto"}],
    [{"text": "🎙 Clone another voice", "callback_data": "vc_another"},
     {"text": "🗑 Discard", "callback_data": "vc_discard"}],
]}


def ask_what_next(chat_id, dur, cloned=False):
    sug = next_suggested_name(chat_id)
    update_setting(chat_id, suggest_name=sug)
    head = "🎙 Cloned!" if cloned else f"🎙 Voice received ({dur} s)."
    send(chat_id, head + f"\n\nTap below to *keep* it (named `/{sug}` ready-made, "
                        "or your own name), *clone another*, or just send text "
                        "now to use it once. /save <name> works too.",
         markup=ASK_MARKUP)


def format_report(report):
    if not report:
        return "🎤 Voice received."
    m = report.get("metrics") or {}
    emoji = {"A": "🟢", "B": "🔵", "C": "🟠", "D": "🔴"}.get(report.get("grade"), "🎤")
    lines = [f"{emoji} *Voice check — grade {report.get('grade', '?')}* · "
             f"{m.get('speech_secs', '?')}s speech · SNR {m.get('snr_db', '?')} dB · "
             f"{report.get('dur', m.get('duration', '?'))}s used"]
    for tip in report.get("tips") or []:
        lines.append(f"• {tip}")
    if report.get("transcript"):
        lines.append(f"📝 Heard: “{report['transcript'][:300]}”")
        lines.append("Wrong words? Fix with /transcript <correct text> — improves the clone.")
    if report.get("match") is not None:
        verdict = "great match" if report["match"] >= 90 else \
            "mostly there" if report["match"] >= 70 else "lots missed — check the script"
        lines.append(f"🎯 Script match: {report['match']}% ({verdict})")
    return "\n".join(lines)


def handle_reference(msg, chat_id, caption=None, source_msg=None):
    att = audio_attachment(source_msg or msg)
    if not att or not att.get("file_id"):
        send(chat_id, "Couldn't read that attachment.")
        return
    send(chat_id, "⏳ reading voice… (grading + transcribing)")
    st = chat_settings(chat_id)
    try:
        wav, dur, report = prep_reference(download_tg(att["file_id"]),
                                          expected_text=st.get("expected_text"))
    except Exception as e:
        log.exception("reference prep failed")
        send(chat_id, f"⚠️ Couldn't read that audio: {e}")
        return
    update_setting(chat_id, expected_text=None, last_report=report,
                   suggest_name=next_suggested_name(chat_id))
    send(chat_id, format_report(report))

    target = st.get("retrain")
    if target:
        save_voice(target, wav, {"chat": chat_id, "ts": time.time(), "dur": dur,
                                 "ref_text": report.get("transcript", ""),
                                 "grade": report.get("grade")})
        update_setting(chat_id, retrain=None, last_voice=target, await_name=None)
        clear_pending()
        send(chat_id, f"✅ `/{target}` re-trained ({dur} s). Preview:")
        if caption and caption.strip():
            clone_speech(chat_id, caption.strip(), wav, voice_name=target,
                         ref_text=report.get("transcript", ""))
        else:
            preview_voice(chat_id, target, wav, ref_text=report.get("transcript", ""))
        return

    save_pending(wav, {"chat": chat_id, "ts": time.time(), "dur": dur,
                       "ref_text": report.get("transcript", ""),
                       "grade": report.get("grade")})
    if caption and caption.strip():
        send(chat_id, "🎙 cloning your caption…")
        do_clone(chat_id, caption)
        ask_what_next(chat_id, dur, cloned=True)
    else:
        ask_what_next(chat_id, dur)


def handle_batch(msg, chat_id, caption="", source_msg=None):
    doc = (source_msg or msg).get("document") or {}
    if not doc.get("file_id"):
        send(chat_id, "📦 Usage: send a .txt file with caption /batch [voicename], "
                      "or reply to a .txt with /batch [voicename].")
        return
    tokens = (caption or "").split()
    voice_name = None
    if len(tokens) > 1:
        voice_name = valid_name(tokens[1])
        if not voice_name:
            send(chat_id, "❌ Bad voice name in /batch. /voices to list.")
            return
    try:
        raw = download_tg(doc["file_id"]).decode("utf-8", errors="replace")
    except Exception as e:
        send(chat_id, f"⚠️ Couldn't read that file: {e}")
        return
    lines = [l.strip() for l in raw.splitlines() if l.strip()][:BATCH_MAX_LINES]
    if not lines:
        send(chat_id, "📄 That file has no text lines.")
        return
    meta, wav, label, ref_text = resolve_voice(chat_id, voice_name)
    if wav is None:
        send(chat_id, "🎤 No voice to batch with — send a voice note first or name one.")
        return
    send(chat_id, f"📦 Batch-cloning {len(lines)} line(s)… this can take a few minutes. "
                  "You'll get one zip file.")
    params = effective_params(chat_id, label)
    with tempfile.TemporaryDirectory() as td:
        zip_path = os.path.join(td, "voice_notes.zip")
        with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
            for i, line in enumerate(lines, 1):
                out = synthesize(line[:2000], wav, ref_text=ref_text, params=params)
                ogg = wav_to_ogg(out, os.path.join(td, f"{i:02d}.ogg"))
                zf.write(ogg, f"{i:02d}.ogg")
        send_document(chat_id, zip_path,
                      caption=f"🎙 {len(lines)} voice note(s)" + (f" in /{label}" if label else ""))
    # remember the last batch text batch as history-less; individual lines stay out of /history
    log.info("batch done: %d lines -> chat %s", len(lines), chat_id)


# ---------------------------------------------------------------- scripts (ElevenLabs-style onboarding)
SCRIPT_MARKUP = {"inline_keyboard": [
    [{"text": "⚡ Short (~15 s)", "callback_data": "vc_script_short"},
     {"text": "📜 Full (~60 s)", "callback_data": "vc_script_full"}],
    [{"text": "✅ Consent line", "callback_data": "vc_script_consent"},
     {"text": "🎲 Random practice", "callback_data": "vc_script_random"}],
]}


def send_script(chat_id, kind):
    kind = (kind or "").strip().lower()
    if kind == "random":
        text = random.choice(PRACTICE_LINES)
        update_setting(chat_id, expected_text=text, expected_kind="practice")
        send(chat_id, "🎲 *Practice line* — read this aloud:\n\n" + text +
                      "\n\n🎙 Send it back as a voice note and I'll check your match.")
        return
    if kind not in SCRIPTS:
        send(chat_id, "📄 Pick a script to read aloud — clear speech, normal pace:\n"
                      "⚡ short · 📜 full 60s · ✅ consent · 🎲 random practice",
             markup=SCRIPT_MARKUP)
        return
    update_setting(chat_id, expected_text=SCRIPTS[kind], expected_kind=kind)
    send(chat_id, SCRIPTS[kind] + "\n\n🎙 Now record yourself reading it exactly "
                                  "like that, in a quiet place, and send the voice note.")


# ---------------------------------------------------------------- commands
def cmd_voices(chat_id):
    vs = list_voices(chat_id)
    if not vs:
        send(chat_id, "📭 No named voices yet.\nSend a voice note, tap 💾, or /save <name>.")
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
        update_setting(chat_id, await_name=None, retrain=None, last_voice=None,
                       last_text=None, last_clone=None, expected_text=None)
        send(chat_id, f"🗑 Wiped {n} saved voice(s) + staged voice. History kept (/history).")
    elif arg:
        name = valid_name(arg)
        if name and delete_voice(name):
            send(chat_id, f"🗑 `/{name}` deleted.")
        else:
            send(chat_id, f"❌ No voice `/{arg}`.")
    else:
        clear_pending()
        update_setting(chat_id, await_name=None)
        send(chat_id, "🗑 Staged voice cleared. Named voices untouched "
                      "(/forget <name> or /forget all).")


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
        send(chat_id, f"❌ `/{new}` exists — /delete it first or /retrain it.")
        return
    save_voice(new, wav, meta)
    delete_voice(old)
    if chat_settings(chat_id).get("last_voice") == old:
        update_setting(chat_id, last_voice=new)
    send(chat_id, f"✅ Renamed to `/{new}`.")


def cmd_status(chat_id):
    meta, _ = load_pending()
    lines = []
    if meta:
        left = int(PENDING_TTL_SECS - (time.time() - float(meta.get("ts", 0))))
        lines.append(f"🎙 Staged voice: {meta.get('dur', '?')} s ({max(left, 0) // 3600}h left)"
                     + (f" · grade {meta['grade']}" if meta.get("grade") else ""))
    else:
        lines.append("🎙 Staged voice: none — send a voice note")
    vs = list_voices(chat_id)
    lines.append(f"📚 Named voices: {len(vs)}"
                 + (f" ({', '.join('/' + n for n, _, _ in vs[:8])})" if vs else ""))
    st = chat_settings(chat_id)
    if st.get("last_voice"):
        lines.append(f"🔁 Last used: /{st['last_voice']}")
    lines.append(f"⚙️ speed {st.get('speed', 1.0)}x · quality {st.get('quality', 'balanced')}"
                 + (f" · style “{st['style']}”" if st.get("style") else "")
                 + (f" · autofix {'on' if st.get('autofix') else 'off'}"))
    send(chat_id, "\n".join(lines))


def cmd_transcript(chat_id, arg):
    text = (arg or "").strip()
    if not text:
        send(chat_id, "Usage: /transcript <exact words spoken in the staged voice clip>")
        return
    meta, wav = load_pending()
    if wav is not None and meta.get("chat") == chat_id:
        meta = dict(meta, ref_text=text)
        save_pending(wav, meta)
        send(chat_id, "📝 Transcript updated for the staged voice — future clones use it.")
        return
    last = chat_settings(chat_id).get("last_voice")
    if last:
        meta, wav = load_voice(last)
        if wav is not None and meta.get("chat") == chat_id:
            save_voice(last, wav, dict(meta, ref_text=text))
            send(chat_id, f"📝 Transcript updated for `/{last}`.")
            return
    send(chat_id, "🎤 No voice to attach a transcript to yet.")


def cmd_history(chat_id):
    hist = chat_settings(chat_id).get("history") or []
    if not hist:
        send(chat_id, "📜 No clones yet. Send a voice + text to start.")
        return
    lines = ["📜 *Recent clones* (newest last)", ""]
    for i, h in enumerate(hist, 1):
        lines.append(f"{i}. [{h.get('voice') or 'staged'}] {h.get('text', '')[:90]}")
    lines.append("\nRedo one: /redo <number>")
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


def is_txt_document(m):
    doc = (m or {}).get("document") or {}
    return bool(doc) and ((doc.get("mime_type") or "") == "text/plain"
                          or (doc.get("file_name") or "").lower().endswith(".txt"))


def _authorized(uid):
    return bool(ALLOWED) and uid in ALLOWED


def dispatch_callback(cb):
    data = cb.get("data", "")
    chat_id = (cb.get("message") or {}).get("chat", {}).get("id", 0)
    uid = (cb.get("from") or {}).get("id", 0)
    try:
        tg("answerCallbackQuery", callback_query_id=cb["id"])
    except Exception:
        pass
    if not _authorized(uid):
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
                          "You'll use it as /<name> <text>.")
        elif data == "vc_keep_auto":
            name = chat_settings(chat_id).get("suggest_name") or next_suggested_name(chat_id)
            save_named(chat_id, name)
        elif data == "vc_another":
            clear_pending()
            update_setting(chat_id, await_name=None)
            send(chat_id, "🎙 Send a new voice note (or /script for a text to read).")
        elif data == "vc_discard":
            clear_pending()
            update_setting(chat_id, await_name=None)
            send(chat_id, "🗑 Discarded.")
        elif data.startswith("vc_script_"):
            send_script(chat_id, data[len("vc_script_"):])
        elif data == "vc_like":
            st = chat_settings(chat_id)
            lc = st.get("last_clone") or {}
            if not lc:
                send(chat_id, "⌛ That clone is too old to rate — clone something fresh.")
                return
            best = dict(st.get("best") or {})
            best[lc.get("voice") or "__staged__"] = lc.get("params") or {}
            update_setting(chat_id, best=best)
            send(chat_id, "👍 Saved! I'll use those exact settings for that voice from now on.")
        elif data == "vc_dislike":
            st = chat_settings(chat_id)
            lc = st.get("last_clone") or {}
            if not lc or not lc.get("text"):
                send(chat_id, "⌛ Nothing fresh to redo — send a text to clone.")
                return
            vname = lc.get("voice") if lc.get("voice") not in (None, "__staged__") else None
            meta, wav, label, ref_text = resolve_voice(chat_id, vname)
            if wav is None:
                send(chat_id, "🎤 That voice is gone — send a new voice note.")
                return
            p = lc.get("params") or {}
            q = p.get("quality", "balanced")
            override = {"quality": NEXT_QUALITY.get(q, "high")}
            if q == "high":
                override["guidance"] = 3.0
            send(chat_id, "👎 Retrying clearer (quality up)…")
            clone_speech(chat_id, lc["text"], wav, voice_name=label,
                         ref_text=ref_text, params_override=override)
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
    replied_txt = is_txt_document(msg.get("reply_to_message"))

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

    # .txt batch file (caption = /batch [name])
    if is_txt_document(msg):
        if setup_phase or uid not in ALLOWED:
            log.warning("BLOCKED batch uid=%s", uid)
            return
        try:
            handle_batch(msg, chat_id, caption=caption)
        except Exception as e:
            log.exception("batch error")
            send(chat_id, f"⚠️ {e}")
        return

    if not text:
        return

    if text.startswith("/"):
        cmd = norm_cmd(text)
        log.info("cmd=%s uid=%s", cmd, uid)
        if cmd in ("/start", "/help"):
            if setup_phase:
                send(chat_id, f"🔧 SETUP MODE\n\nYour Telegram ID: {uid}\n"
                              "Adding it to ALLOWED_USERS locks this bot to you alone.")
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
                    handle_reference(msg, chat_id, caption=arg,
                                       source_msg=msg.get("reply_to_message"))
                else:
                    do_clone(chat_id, arg)
            elif cmd == "/sayas":
                style, sep, body = arg.partition(":")
                style = style.strip()
                if not sep or not style or len(style.split()) > 5 or not body.strip():
                    send(chat_id, "Usage: /sayas <style>: <text> — e.g. /sayas whispering: meet me at midnight")
                else:
                    do_clone(chat_id, body.strip(), style_override=style)
            elif cmd == "/polish":
                if not arg:
                    send(chat_id, "Usage: /polish <text> — AI rewrites it speakable, then clones it.")
                else:
                    try:
                        polished = polish_text(arg)
                    except Exception as e:
                        send(chat_id, f"⚠️ Polish unavailable: {e}")
                    else:
                        send(chat_id, f"🤖 Polished:\n{polished}")
                        do_clone(chat_id, polished, skip_autofix=True)
            elif cmd == "/autofix":
                a = arg.lower()
                if a in ("on", "off"):
                    update_setting(chat_id, autofix=(a == "on"))
                    send(chat_id, f"🤖 Autofix {'ON — texts get polished before cloning.' if a == 'on' else 'OFF.'}")
                else:
                    cur = chat_settings(chat_id).get("autofix")
                    send(chat_id, f"🤖 Autofix: {'on' if cur else 'off'} · /autofix on|off")
            elif cmd == "/save":
                save_named(chat_id, arg)
            elif cmd == "/retrain":
                nm = valid_name(arg)
                if not nm:
                    send(chat_id, "Usage: /retrain <name> — then send the new voice note.")
                else:
                    update_setting(chat_id, retrain=nm, await_name=None)
                    send(chat_id, f"🎙 Send a new voice note now to re-train `/{nm}` "
                                  f"(replaces the old recording). /script for a text to read.")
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
            elif cmd == "/doctor":
                rep = chat_settings(chat_id).get("last_report")
                send(chat_id, format_report(rep) if rep else "🎤 No recording graded yet — send a voice note.")
            elif cmd == "/transcript":
                cmd_transcript(chat_id, arg)
            elif cmd in ("/script", "/scripts", "/samples"):
                send_script(chat_id, arg)
            elif cmd == "/practice":
                send_script(chat_id, "random")
            elif cmd == "/speed":
                cur = chat_settings(chat_id).get("speed", 1.0)
                try:
                    v = float(arg) if arg else None
                except ValueError:
                    v = None
                if arg and (v is None or not 0.7 <= v <= 1.3):
                    send(chat_id, "❌ /speed needs 0.7–1.3, e.g. /speed 0.9")
                elif not arg:
                    send(chat_id, f"⏩ Speed: {cur}x · /speed 0.9 to change")
                else:
                    update_setting(chat_id, speed=v)
                    send(chat_id, f"⏩ Speed {v}x for future clones.")
            elif cmd == "/style":
                a = arg.strip()
                if not a:
                    cur = chat_settings(chat_id).get("style", "")
                    send(chat_id, f"🎭 Style: {cur or '(none)'} · "
                                  f"/style whispering|excited|calm narrator… · /style off clears")
                elif a.lower() == "off":
                    update_setting(chat_id, style="")
                    send(chat_id, "🎭 Style cleared.")
                elif len(a) > 60 or "/" in a:
                    send(chat_id, "❌ Keep style short, e.g. /style whispering")
                else:
                    update_setting(chat_id, style=a)
                    send(chat_id, f"🎭 Style set: “{a}” for future clones.")
            elif cmd == "/quality":
                a = arg.strip().lower()
                if a in QUALITY_PRESETS:
                    update_setting(chat_id, quality=a)
                    send(chat_id, f"⚙️ Quality: {a} (steps {QUALITY_PRESETS[a]['steps']}).")
                elif not a:
                    send(chat_id, f"⚙️ Quality: {chat_settings(chat_id).get('quality', 'balanced')} "
                                  "· /quality low|balanced|high")
                else:
                    send(chat_id, "❌ /quality low|balanced|high")
            elif cmd == "/history":
                cmd_history(chat_id)
            elif cmd == "/redo":
                hist = chat_settings(chat_id).get("history") or []
                try:
                    idx = int(arg)
                except ValueError:
                    idx = 0
                if not (1 <= idx <= len(hist)):
                    send(chat_id, "Usage: /redo <number from /history>")
                else:
                    entry = hist[idx - 1]
                    vn = entry.get("voice")
                    if vn in (None, "staged"):
                        vn = None
                    do_clone(chat_id, entry.get("text", ""), voice_name=vn)
            elif cmd == "/repeat":
                last = chat_settings(chat_id).get("last_text")
                if not last:
                    send(chat_id, "🔁 Nothing cloned yet.")
                else:
                    do_clone(chat_id, last,
                             voice_name=chat_settings(chat_id).get("last_voice"))
            elif cmd == "/batch":
                if replied_txt:
                    handle_batch(msg, chat_id, caption=text,
                                 source_msg=msg.get("reply_to_message"))
                else:
                    send(chat_id, "📦 Send a .txt file with caption /batch [voicename], "
                                   "one line per voice note (max 10 lines).")
            elif cmd == "/status":
                cmd_status(chat_id)
            elif valid_name(name):
                # /<voicename> <text>
                if not arg:
                    send(chat_id, f"Usage: /{name} <text to speak>")
                else:
                    do_clone(chat_id, arg, voice_name=name)
            else:
                send(chat_id, "Unknown command. /help · /voices · /script")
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
            else:
                send(chat_id, "❌ Invalid name — 2–20 chars, starts with a letter, "
                              "letters/digits/_ only. Try again.")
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
    log.info("voiceclone v3 up | allowed=%s | space=%s | run_secs=%s",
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
                offset = u["update_id"] + 1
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
