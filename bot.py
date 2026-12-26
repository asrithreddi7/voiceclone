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
  * Language routing: script detection sends each segment to the Space in
    its own language (Hindi/Telugu/Tamil/Hinglish/…); /lang locks it.
    Same voice can be trained per language (/retrain <name> hi) and the
    matching recording is picked per message. /pronounce teaches the bot
    your way of saying specific words (global or per voice).
  * Timing profile: the reference pace (words/s, pause %) sets clone speed
    and sentence-gap length; /mode faithful keeps contiguous natural
    timing in training instead of cleanest-speech selection.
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
CLIPS_DIR = os.path.join(STATE_DIR, "clips")   # multi-audio pools: clips/<pool>/<id>.enc
JOBS_DIR = os.path.join(STATE_DIR, "jobs")     # sealed retry-queue job snapshots
POOL_MAX_CLIPS = 20
QUEUE_MAX_PER_CHAT = 5
KOKORO_DIR = os.environ.get("KOKORO_DIR", "kokoro-models")
KOKORO_FILES = {
    "kokoro-v1.0.onnx": "https://github.com/thewh1teagle/kokoro-onnx/releases/download/model-files-v1.0/kokoro-v1.0.onnx",
    "voices-v1.0.bin": "https://github.com/thewh1teagle/kokoro-onnx/releases/download/model-files-v1.0/voices-v1.0.bin",
}
KOKORO_VOICE_RE = re.compile(r"^[ab][fm]_[a-z0-9]+$")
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
            "quality", "repeat", "history", "redo", "batch", "lang",
            "pronounce", "mode", "to", "autotranslate", "stack", "collect",
            "add", "done", "cancelstack", "pool", "stackmode", "stacking",
            "restart", "jobs", "canceljob", "clearjobs", "fallback"}

# Language codes -> exact labels the VoiceStudio Space dropdown accepts
# (verified against /gradio_api/info: 647 languages incl. these).
LANG_CODES = {
    "en": "English", "hi": "Hindi", "mr": "Marathi", "sa": "Sanskrit",
    "ne": "Nepali", "te": "Telugu", "ta": "Tamil", "kn": "Kannada",
    "ml": "Malayalam", "bn": "Bengali", "gu": "Gujarati", "pa": "Panjabi",
    "ur": "Urdu", "as": "Assamese", "or": "Odia", "es": "Spanish",
    "fr": "French", "de": "German", "pt": "Portuguese", "zh": "Chinese",
    "ja": "Japanese", "ko": "Korean", "ru": "Russian",
}
LANG_LABEL_TO_CODE = {v.lower(): k for k, v in LANG_CODES.items()}

# Unicode ranges -> (space label, code) for unambiguous scripts.
_SCRIPT_LANGS = [
    (0x0980, 0x09FF, "Bengali", "bn"),
    (0x0A01, 0x0A7F, "Panjabi", "pa"),
    (0x0A80, 0x0AFF, "Gujarati", "gu"),
    (0x0B00, 0x0B7F, "Odia", "or"),
    (0x0B80, 0x0BFF, "Tamil", "ta"),
    (0x0C00, 0x0C7F, "Telugu", "te"),
    (0x0C80, 0x0CFF, "Kannada", "kn"),
    (0x0D00, 0x0D7F, "Malayalam", "ml"),
    (0x4E00, 0x9FFF, "Chinese", "zh"),
    (0x3040, 0x30FF, "Japanese", "ja"),
    (0xAC00, 0xD7AF, "Korean", "ko"),
    (0x0400, 0x04FF, "Russian", "ru"),
]
_HINGLISH = {"hai", "hain", "kya", "mera", "meri", "mujhe", "tum", "aap",
             "nahi", "aur", "bhi", "raha", "rahi", "hoga", "hogi", "wala",
             "wali", "bahut", "accha", "theek", "abhi", "kab", "kyun",
             "kaise", "kidhar", "idhar", "udhar", "aaj", "kal", "ghar",
             "ka", "ki", "ke", "mein", "main", "se", "ko", "na", "yaar", "bhai",
             "diya", "liya", "tha", "thi", "the", "tha", "kar", "ho", "hu",
             "namaste", "namaskar", "subah", "suba", "shaam", "sham",
             "awaaz", "awaz", "avaaz", "yeh", "yah", "hoon", "karna",
             "karke", "chahiye"}

# Roman Hindi -> Devanagari (common words). English loanwords (office,
# meeting, phone...) deliberately absent: they stay Latin and the model
# gives them Indian-English flavour inside a Hindi segment.
_HINGLISH_DEVA = {
    "main": "मैं", "mai": "मैं", "mujhe": "मुझे", "mujhko": "मुझको",
    "mera": "मेरा", "meri": "मेरी", "mere": "मेरे", "hum": "हम",
    "humein": "हमें", "hamein": "हमें", "hamara": "हमारा", "hamari": "हमारी",
    "tum": "तुम", "tumhe": "तुम्हें", "tumhara": "तुम्हारा", "tumhari": "तुम्हारी",
    "aap": "आप", "aapko": "आपको", "aapka": "आपका", "aapki": "आपकी",
    "woh": "वह", "voh": "वह", "usko": "उसको", "use": "उसे", "isko": "इसको",
    "ise": "इसे", "yeh": "यह", "yah": "यह", "ye": "यह",
    "kya": "क्या", "kyun": "क्यों", "kyon": "क्यों", "kab": "कब",
    "kahan": "कहाँ", "kidhar": "किधर", "kaun": "कौन", "kaunsa": "कौनसा",
    "kitna": "कितना", "kitni": "कितनी", "kitne": "कितने", "kaisa": "कैसा",
    "kaisi": "कैसी", "kaise": "कैसे",
    "nahi": "नहीं", "na": "ना", "bilkul": "बिल्कुल", "bahut": "बहुत",
    "thoda": "थोड़ा", "kuch": "कुछ", "sab": "सब", "sabhi": "सभी",
    "koi": "कोई", "aur": "और", "ya": "या", "bhi": "भी", "toh": "तो",
    "lekin": "लेकिन", "par": "पर", "kyunki": "क्योंकि", "isliye": "इसलिए",
    "phir": "फिर", "ab": "अब", "abhi": "अभी", "aaj": "आज", "kal": "कल",
    "parson": "परसों", "subah": "सुबह", "dopahar": "दोपहर", "shaam": "शाम",
    "raat": "रात", "din": "दिन", "hafta": "हफ्ता", "hafte": "हफ्ते",
    "mahina": "महीना", "saal": "साल", "ghante": "घंटे", "minute": "मिनट",
    "baar": "बार", "baad": "बाद", "pehle": "पहले", "andar": "अंदर",
    "bahar": "बाहर", "upar": "ऊपर", "neeche": "नीचे", "paas": "पास",
    "saath": "साथ", "bina": "बिना", "liye": "लिए", "ka": "का", "ki": "की",
    "ke": "के", "mein": "में", "se": "से", "ko": "को", "tak": "तक",
    "yahan": "यहाँ", "wahan": "वहाँ", "yahin": "यहीं", "wahin": "वहीं",
    "tab": "तब", "jab": "जब", "kabhi": "कभी", "hamesha": "हमेशा",
    "aksar": "अक्सर", "roz": "रोज़",
    "hai": "है", "hain": "हैं", "tha": "था", "thi": "थी", "hoga": "होगा",
    "hogi": "होगी", "honge": "होंगे", "raha": "रहा", "rahi": "रही",
    "rahe": "रहे", "kar": "कर", "karo": "करो", "kijiye": "कीजिए",
    "kiya": "किया", "karke": "करके", "hua": "हुआ", "hui": "हुई",
    "hue": "हुए", "ho": "हो", "hote": "होते", "hoti": "होती",
    "hota": "होता", "hone": "होने", "hona": "होना", "chahiye": "चाहिए",
    "sakta": "सकता", "sakti": "सकती", "sakte": "सकते", "gaya": "गया",
    "gayi": "गई", "gaye": "गए", "ja": "जा", "jaa": "जा", "jao": "जाओ",
    "aaya": "आया", "aayi": "आई", "aaye": "आए", "aa": "आ", "aao": "आओ",
    "de": "दे", "diya": "दिया", "liya": "लिया", "lo": "लो", "le": "ले",
    "dekho": "देखो", "dekha": "देखा", "dekhta": "देखता", "suno": "सुनो",
    "suna": "सुना", "sunta": "सुनता", "bolo": "बोलो", "bola": "बोला",
    "bolta": "बोलता", "bolti": "बोलती", "baitho": "बैठो", "khao": "खाओ",
    "khata": "खाता", "peeyo": "पियो", "piyo": "पियो", "chal": "चल",
    "chalo": "चलो", "chala": "चला", "chalti": "चलती", "jaata": "जाता",
    "jaati": "जाती", "aata": "आता", "aati": "आती", "khelta": "खेलता",
    "padhta": "पढ़ता", "likhta": "लिखता", "rakha": "राखा", "rakhi": "राखी",
    "band": "बंद", "khula": "खुला", "toota": "टूटा", "mila": "मिला",
    "mili": "मिली", "mile": "मिले", "banao": "बनाओ", "banaya": "बनाया",
    "hoon": "हूँ", "hu": "हूँ",
    "ghar": "घर", "log": "लोग", "aadmi": "आदमी", "aurat": "औरत",
    "dost": "दोस्त", "bhai": "भाई", "behan": "बहन", "maa": "माँ",
    "papa": "पापा", "baccha": "बच्चा", "bacche": "बच्चे", "paisa": "पैसा",
    "paise": "पैसे", "kaam": "काम", "naukri": "नौकरी", "kitaab": "किताब",
    "paani": "पानी", "pani": "पानी", "khana": "खाना", "khaana": "खाना",
    "chai": "चाय", "awaaz": "आवाज़", "awaaj": "आवाज़",
    "bharosa": "भरोसा", "zindagi": "ज़िंदगी", "mohabbat": "मोहब्बत",
    "accha": "अच्छा", "achha": "अच्छा", "acha": "अच्छा", "bura": "बुरा",
    "bada": "बड़ा", "badaa": "बड़ा", "chota": "छोटा", "chhota": "छोटा",
    "naya": "नया", "purana": "पुराना", "puraana": "पुराना", "garam": "गरम",
    "thanda": "ठंडा", "tez": "तेज़", "dheere": "धीरे", "jaldi": "जल्दी",
    "khush": "खुश", "dukhi": "दुखी", "pareshan": "परेशान", "mast": "मस्त",
    "sahi": "सही", "galat": "गलत", "mushkil": "मुश्किल", "asaan": "आसान",
    "ek": "एक", "teen": "तीन", "chaar": "चार", "paanch": "पाँच",
    "chhah": "छह", "cheh": "छह", "saat": "सात", "aath": "आठ", "nau": "नौ",
    "dus": "दस", "gyarah": "ग्यारह", "baarah": "बारह", "bees": "बीस",
    "tees": "तीस", "chaalis": "चालीस", "pachaas": "पचास", "sattar": "सत्तर",
    "assi": "अस्सी", "nabbe": "नब्बे", "sau": "सौ", "hazaar": "हज़ार",
    "lakh": "लाख", "crore": "करोड़",
}
_TANGLISH = {"enna", "eppa", "eppo", "romba", "nalla", "konjam", "inga",
             "anga", "ipdi", "apdi", "mudiyum", "theriyum", "illai",
             "irukka", "irukken", "saapten", "sapten", "ponga", "vaanga",
             "kekren", "seiren", "panren", "epdi", "evlo", "mudiyathu",
             "kelambi", "vandhen", "poren", "varen"}
_TELUGLISH = {"enti", "ela", "ante", "nenu", "meeru", "unnaru", "undi",
              "unda", "chestunna", "chesanu", "ekkada", "ivvala", "baaga",
              "chala", "ippudu", "appudu", "undali", "kadhu", "avunu",
              "telusu", "cheppu", "elaa", "unnava", "unna"}


def parse_lang_token(token):
    """'hi' / 'Hindi' / 'te' -> language code, 'auto' -> 'auto', else None."""
    tok = (token or "").strip().lower()
    if tok == "auto":
        return "auto"
    if tok in LANG_CODES:
        return tok
    return LANG_LABEL_TO_CODE.get(tok)


def _script_counts(text):
    counts = {"devanagari": 0, "arabic": 0, "latin": 0}
    specific = {}
    for ch in text:
        o = ord(ch)
        if 0x0900 <= o <= 0x097F:
            counts["devanagari"] += 1
        elif 0x0600 <= o <= 0x06FF:
            counts["arabic"] += 1
        elif ("a" <= ch <= "z") or ("A" <= ch <= "Z"):
            counts["latin"] += 1
        else:
            for lo, hi, label, code in _SCRIPT_LANGS:
                if lo <= o <= hi:
                    specific[code] = specific.get(code, 0) + 1
                    break
    return counts, specific


def _roman_indic_code(text):
    """Marker-word language guess for Roman Indic text.

    Whisper garbles code-switched speech ('Yehmeri', 'Awazhai', 'Suba'), so
    merged/near-miss tokens also count: a long token containing a marker
    ('yehmeri' contains 'meri') counts as a hit for that marker.
    """
    tokens = set(re.findall(r"[a-z']+", (text or "").lower()))
    hits = {}
    for code, markers in (("hi", _HINGLISH), ("ta", _TANGLISH), ("te", _TELUGLISH)):
        matched = set()
        for tok in tokens:
            if tok in markers:
                matched.add(tok)
            elif len(tok) >= 6:
                for mk in markers:
                    if len(mk) >= 4 and mk in tok:
                        matched.add(mk)
                        break
        hits[code] = len(matched)
    best = max(hits, key=hits.get)
    return best if hits[best] >= 2 else None


def detect_language(text, override_code=None):
    """Space language label for a piece of text (script-first, then Roman markers)."""
    counts, specific = _script_counts(text)
    if specific:
        code = max(specific, key=specific.get)
        if specific[code] >= 3:
            return LANG_CODES[code]
    if counts["devanagari"] >= 3:
        if override_code in ("mr", "sa", "ne", "hi"):
            return LANG_CODES[override_code]
        return "Hindi"
    if counts["arabic"] >= 3:
        return "Urdu"   # Space has no generic 'Arabic'; Urdu is the Indian-context fit
    if counts["latin"] >= 3:
        if override_code in LANG_CODES:
            return LANG_CODES[override_code]
        code = _roman_indic_code(text)
        return LANG_CODES[code] if code else "English"
    return LANG_CODES[override_code] if override_code in LANG_CODES else "Auto"


def dominant_lang_code(text, override_code=None):
    """Single best language code for a whole message (for voice-variant choice)."""
    label = detect_language(text, override_code)
    return LANG_LABEL_TO_CODE.get(label.lower())


def segment_by_language(text, override_code=None):
    """-> [(space_label, segment_text)] grouping consecutive same-language sentences."""
    sentences = re.findall(r"[^\.!?।\n]+(?:[.!?।]+[\"')\]]*|$)", text or "")
    out = []
    for s in sentences:
        s = s.strip()
        if not s:
            continue
        label = detect_language(s, override_code)
        if out and out[-1][0] == label:
            out[-1] = (label, out[-1][1] + " " + s)
        else:
            out.append((label, s))
    return out or [("Auto", (text or "").strip())]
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
    "hi": ("🪔 Hindi script (~30 s)\n\n"
           "नमस्ते, यह मेरी आवाज़ है। आज सुबह बाज़ार में हमें ताज़े फूल, गर्म रोटी "
           "और मीठे आम मिले। क्या आप भी शाम को पहाड़ों की सैर पर चलेंगे? मुझे वह "
           "पुरानी हवेली और उसका बड़ा आँगन बहुत याद आता है।"),
    "hinglish": ("🇮🇳 Hinglish script (~30 s)\n\n"
                 "Namaste, yeh meri awaaz hai. Aaj subah hum bazaar gaye, phir chai pee "
                 "aur bahut saari baatein keen. Kya aap bhi shaam ko pahadon par "
                 "ghumne chalenge? Mujhe woh purani haveli aur uska bada aangan "
                 "bahut yaad aata hai."),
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

HELP = """🎙 *VoiceClone* — any voice, speaking any text

━━━━━━━━━━━━━━━
*1 · TEACH IT A VOICE* 🎓
Send a voice note or audio file (up to 60 s). You get a recording
grade 🩺 + transcript 📝 back. Tips:
• `/script` — read-aloud texts (short · full · consent · Hindi ·
  Hinglish · random). Record yourself reading one; bot scores your match %
• Language is auto-detected from your recording (Whisper + script check) —
  if it guesses wrong, set `/lang hi|te|ta|en` before sending the clip
• `/stackmode on` then `/stack` — stacking: send MANY clips one by one,
  then `/done` learns from the best speech across *all* clips. OFF (default)
  = each voice note simply replaces the staged one, no stacking at all
• `/mode faithful` — keep natural timing · `/mode clean` — clearest speech

━━━━━━━━━━━━━━━
*2 · SAVE & REUSE VOICES* 💾
After a clip, tap 💾 to keep it — or:
• `/save <name>` — save staged clips as `/<name>`
• `/<name> <text>` — speak in that voice, e.g. `/rahul Hello!`
• `/voices` — your voice list · `/pool <name>` — its stacked clips
• `/add <name>` — stack MORE clips onto a saved voice, anytime
• `/retrain <name> [lang] [faithful|clean]` — rebuild a voice from new clips
• `/delete <name>` · `/rename <old> <new>` · `/forget` (clear staged) ·
  `/forget all` (wipe everything)

━━━━━━━━━━━━━━━
*3 · QUICK CLONE (no saving)* ⚡
Voice note → any text. Or file *with caption* = both in one message.
Reply to someone's voice note with your text = clones that voice.

━━━━━━━━━━━━━━━
*4 · MAKE IT SOUND RIGHT* 🎛
• `/lang hi|te|ta|en|auto` — language for your clones (auto = detect)
• `/to hi <text>` — translate to Hindi, then speak it in the voice
• `/autotranslate on` — auto-translate other-language texts to your /lang
• `/fallback am_onyx|off` — if the voice engine is quota-busy, English
  texts are spoken instantly in a local stock voice while your clone queues
• `/pronounce schedule=sked-jool` — teach YOUR pronunciation of a word
  (add a voice: `/pronounce rahul.schedule=sked-jool`)
• `/style whispering|excited|calm…` — delivery mood for future clones
• `/sayas excited: <text>` — one-off mood, just for that line
• `/quality low|balanced|high` — speed vs clarity · `/speed 0.9` — pace
• `/polish <text>` — AI rewrites it speakable, then clones ·
  `/autofix on` — polish every text automatically
Numbers, dates, money, % and abbreviations are spoken correctly for you.
Your speaking pace & pauses are measured and matched automatically.

━━━━━━━━━━━━━━━
*5 · HANDY EXTRAS* 🧰
• `/jobs` — clones waiting for engine quota (auto-retry) ·
  `/canceljob <id>` cancels one
• `/history` then `/redo <n>` — repeat an old clone · `/repeat` — last one again
• `/batch` — caption a .txt file: get a zip of voice notes back
• `/stackmode on|off` — stacking toggle (see section 1)
• `/restart` — restart the bot process (fresh slice, settings kept)
• `/doctor` — last recording grade + tips · `/transcript <text>` — fix a
  mis-heard transcript · `/status` — voices + settings at a glance
• 👍/👎 on any voice reply — 👍 remembers that voice's best settings,
  👎 auto-retries one notch clearer

Personal use only 🎧 — clone voices you have permission to use."""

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


def err_text(e):
    """User-safe error string: never 'None', never empty."""
    s = str(e).strip() if e is not None else ""
    if not s or s == "None":
        return f"{type(e).__name__ if e is not None else 'Error'} (no detail returned) — try again in a bit"
    if s.endswith(": None"):
        s = s[: -len(": None")].strip()
    return s[:300]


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
FAITHFUL_CHAIN = "highpass=f=80,loudnorm=I=-16:TP=-1.5:LRA=11"  # no denoise, keeps timing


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


def _speech_runs(wav_bytes):
    """-> (samples, params, [{score,a,b}]) speech runs in chronological order."""
    samples, params = _samples(wav_bytes)
    if samples is None or not len(samples):
        return None, None, []
    sr = params.framerate
    win = max(1, int(sr * 0.1))
    dbs = _window_dbs(samples, sr)
    if not dbs:
        return samples, params, []
    noise = _pct(sorted(dbs), 0.10)
    thresh = min(-32.0, max(-58.0, noise + 12.0))
    speech = [d > thresh for d in dbs]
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
            runs.append({"score": score, "a": i * win, "b": end * win})
        i = j
    return samples, params, runs


def _join_sample_runs(samples, params, picked):
    """picked: [(a,b)] sample-index ranges, chronological. Joins with 0.2 s gaps."""
    sr = params.framerate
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


def select_best_speech(wav_bytes, target_secs=25.0):
    """Keep the clearest speech runs (up to ~target_secs), joined with short gaps."""
    samples, params, runs = _speech_runs(wav_bytes)
    if samples is None or not runs:
        return wav_bytes
    sr = params.framerate
    picked, total = [], 0.0
    for r in sorted(runs, key=lambda r: -r["score"]):
        dur = (r["b"] - r["a"]) / sr
        if total >= target_secs:
            break
        if total + dur > target_secs + 5 and picked:
            continue
        picked.append((r["a"], r["b"]))
        total += dur
    if not picked or total < 2.0:
        return wav_bytes
    picked.sort()
    return _join_sample_runs(samples, params, picked)


def _combined_meta(clips, dur):
    """Aggregate timing/transcript/grade metadata across pool clips."""
    texts, seen = [], set()
    for c in clips:
        t = (c["meta"].get("ref_text") or "").strip()
        key = re.sub(r"\W+", " ", t.lower()).strip()
        if t and key not in seen:
            seen.add(key)
            texts.append(t)
    words = sum(((c["meta"].get("timing") or {}).get("words")
                or len((c["meta"].get("ref_text") or "").split())) for c in clips)
    speech_secs, pause_weighted, pause_total = 0.0, 0.0, 0.0
    for c in clips:
        t = c["meta"].get("timing") or {}
        w = t.get("words") or len((c["meta"].get("ref_text") or "").split())
        speech_secs += (w / t["wps"]) if t.get("wps") else float(c["meta"].get("dur") or 0)
        d = float(c["meta"].get("dur") or 0)
        pause_weighted += float(t.get("pause_pct") or 0) * d
        pause_total += d
    wps = round(words / speech_secs, 2) if speech_secs and words else 0.0
    timing = {"words": words, "wps": wps,
              "pause_pct": round(pause_weighted / pause_total, 1) if pause_total else 0.0,
              "pace_speed": round(min(1.25, max(0.85, (wps / 2.5) if wps else 1.0)), 2)}
    # dominant clip language by total duration
    lang_dur = {}
    for c in clips:
        lang = c["meta"].get("lang") or dominant_lang_code(c["meta"].get("ref_text", ""))
        if lang:
            lang_dur[lang] = lang_dur.get(lang, 0.0) + float(c["meta"].get("dur") or 0)
    grade = max(clips, key=lambda c: float(c["meta"].get("dur") or 0))["meta"].get("grade")
    return {"dur": round(dur, 1), "ref_text": " ".join(texts)[:1500],
            "grade": grade, "timing": timing,
            "lang": max(lang_dur, key=lang_dur.get) if lang_dur else None,
            "mode": "multi" if len(clips) > 1 else clips[0]["meta"].get("mode", "clean"),
            "ts": max(float(c["meta"].get("ts", 0)) for c in clips),
            "_count": len(clips),
            "_clip_ids": [c["id"] for c in clips]}


def aggregate_clips(clips, target_secs=30.0):
    """Build ONE composite reference wav from many clips.

    Round-robin by clip (best run of clip1, best of clip2, ... then next
   best) so no single recording dominates; runs sorted back into order.
    Returns (wav_bytes, combined_meta) or (None, None).
    """
    if not clips:
        return None, None
    if len(clips) == 1:
        meta = dict(clips[0]["meta"])
        meta.setdefault("_count", 1)
        meta.setdefault("_clip_ids", [clips[0]["id"]])
        return clips[0]["wav"], meta
    per_clip, clip_samples, sr = [], [], SR
    for idx, c in enumerate(clips):
        samples, params, runs = _speech_runs(c["wav"])
        clip_samples.append(samples)
        if params is not None:
            sr = params.framerate
        per_clip.append(sorted(
            [(r["score"], r["a"], r["b"], idx) for r in runs], key=lambda r: -r[0]))
    ordered = []
    for rank in range(max((len(x) for x in per_clip), default=0)):
        for lst in per_clip:
            if rank < len(lst):
                ordered.append(lst[rank])
    picked, total = [], 0.0
    for score, a, b, idx in ordered:
        if clip_samples[idx] is None:
            continue
        dur = (b - a) / sr
        if total >= target_secs:
            break
        if picked and total + dur > target_secs + 5:
            continue
        picked.append((idx, a, b))
        total += dur
    if not picked or total < 2.0:
        wav = concat_wavs([c["wav"] for c in clips])
        return wav, _combined_meta(clips, _wav_duration(wav))
    picked.sort(key=lambda x: (x[0], x[1]))
    gap = array("h", [0] * int(sr * 0.2))
    out = array("h")
    for k, (idx, a, b) in enumerate(picked):
        if k:
            out.extend(gap)
        out.extend(clip_samples[idx][a:b])
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(sr)
        w.writeframes(out.tobytes())
    wav = buf.getvalue()
    return wav, _combined_meta(clips, _wav_duration(wav))


_WHISPER = {"model": None}
_WHISPER_LOCK = threading.Lock()


# Native-script primer sentences used as Whisper initial_prompt on forced
# re-runs: steers output into the target script (e.g. Devanagari for Hinglish).
_WHISPER_PROMPTS = {
    "hi": "नमस्ते, यह मेरी आवाज़ है। आज सुबह बाज़ार में बहुत भीड़ थी।",
    "mr": "नमस्कार, हा माझा आवाज आहे. आज सकाळी बाजारात खूप गर्दी होती.",
    "te": "నమస్కారం, ఇది నా వాయిస్. ఈ రోజు ఉదయం బజారులో చాలా జనం ఉన్నారు.",
    "ta": "வணக்கம், இது எனது குரல். இன்று காலை சந்தையில் நிறைய கூட்டம் இருந்தது.",
    "kn": "ನಮಸ್ಕಾರ, ಇದು ನನ್ನ ಧ್ವನಿ. ಇಂದು ಬೆಳಿಗ್ಗೆ ಮಾರುಕಟ್ಟೆಯಲ್ಲಿ ಬಹಳ ಜನರಿದ್ದರು.",
    "ml": "നമസ്കാരം, ഇത് എന്റെ ശബ്ദമാണ്. ഇന്ന് രാവിലെ ചന്തയിൽ നല്ല തിരക്കുണ്ടായിരുന്നു.",
    "bn": "নমস্কার, এটি আমার কণ্ঠস্বর। আজ সকালে বাজারে ভীষণ ভিড় ছিল।",
    "gu": "નમસ્તે, આ મારો અવાજ છે. આજે સવારે બજારમાં ખૂબ ભીડ હતી.",
    "pa": "ਸਤਿ ਸ੍ਰੀ ਅਕਾਲ, ਇਹ ਮੇਰੀ ਆਵਾਜ਼ ਹੈ। ਅੱਜ ਸਵੇਰੇ ਬਾਜ਼ਾਰ ਵਿੱਚ ਬਹੁਤ ਭੀੜ ਸੀ।",
    "ur": "السلام علیکم، یہ میری آواز ہے۔ آج صبح بازار میں بہت رش تھا۔",
}


def _whisper_model():
    with _WHISPER_LOCK:
        if _WHISPER["model"] is None:
            from faster_whisper import WhisperModel
            _WHISPER["model"] = WhisperModel("base", device="cpu", compute_type="int8")
        return _WHISPER["model"]


def transcribe_audio_full(wav_bytes, hint_code=None, force_code=None):
    """One Whisper pass -> {text, language, probability}.

    Feeds the model a decoded 16 kHz float waveform (stdlib wave + numpy)
    instead of a file path, avoiding faster-whisper's PyAV decode path,
    which breaks across PyAV versions. A forced/hinted language that the
    model rejects falls back to auto detection. Failure -> empties.
    """
    empty = {"text": "", "language": None, "probability": None}
    try:
        import numpy as np
        samples, params = _samples(wav_bytes)
        if samples is None or not len(samples):
            return empty
        arr = np.asarray(samples, dtype=np.float32) / 32768.0
        sr = params.framerate
        if sr != 16000:
            n_out = max(1, int(len(arr) * 16000 / sr))
            arr = np.interp(np.linspace(0, len(arr) - 1, n_out),
                            np.arange(len(arr)), arr).astype(np.float32)
        model = _whisper_model()
        lang = force_code or (hint_code if hint_code in LANG_CODES else None)
        try:
            segs, info = model.transcribe(
                arr, beam_size=1, vad_filter=True, language=lang,
                initial_prompt=_WHISPER_PROMPTS.get(lang or ""))
        except Exception:
            if lang is None:
                raise
            segs, info = model.transcribe(arr, beam_size=1, vad_filter=True)
        prob = getattr(info, "language_probability", None)
        return {"text": " ".join(s.text.strip() for s in segs).strip(),
                "language": getattr(info, "language", None),
                "probability": round(prob, 3) if prob is not None else None}
    except Exception as e:
        log.warning("transcription unavailable: %s", e)
        return empty


def transcribe_audio(wav_bytes, hint_code=None):
    return transcribe_audio_full(wav_bytes, hint_code=hint_code)["text"]


def _script_match(expected, heard):
    def words(t):
        return re.findall(r"[^\W_]+", (t or "").lower(), flags=re.UNICODE)
    a, b = words(expected), words(heard)
    if not a or not b:
        return None
    return round(SequenceMatcher(None, a, b).ratio() * 100)


def prep_reference(raw, expected_text=None, mode="clean", hint_lang_code=None):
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
        chain = CLEAN_CHAIN if mode != "faithful" else FAITHFUL_CHAIN
        try:
            _ffmpeg(["-i", stage, "-af", chain] + conv + [clean])
            cleaned = open(clean, "rb").read()
            # faithful mode keeps the contiguous delivery (timing/accents intact);
            # clean mode keeps only the clearest speech runs
            selected = select_best_speech(cleaned) if mode != "faithful" else cleaned
        except Exception:
            selected = stage_wav
        if _wav_duration(selected) < 0.5:
            selected = stage_wav
        dur = _wav_duration(selected)
        if dur < 0.5:
            raise RuntimeError("that audio has no speech in it (too short)")

        # --- two-pass language ID: auto-detect, then forced re-run when the
        #     transcript script / hint disagrees or Whisper confidence is low.
        #     (Whisper often calls Roman Hinglish "English" with high confidence;
        #      the marker check catches that, /lang hint overrides everything.)
        # A bot-issued native-script script tells us the expected language
        hint_from_expected = False
        if not hint_lang_code and expected_text and not _latin_dominant(expected_text):
            hint_lang_code = dominant_lang_code(expected_text)
            hint_from_expected = True
        res = transcribe_audio_full(selected, hint_code=hint_lang_code)
        transcript = res["text"]
        w_lang, w_prob = res.get("language"), res.get("probability")
        script_code = dominant_lang_code(transcript) if transcript else None
        candidate = None
        if hint_lang_code and hint_lang_code != "en":
            if w_lang != hint_lang_code and (w_prob is None or w_prob < 0.9
                                             or script_code != hint_lang_code
                                             or (hint_from_expected and _latin_dominant(transcript))):
                candidate = hint_lang_code
        elif transcript:
            if script_code and w_lang and script_code != w_lang:
                candidate = script_code
            elif w_prob is not None and w_prob < 0.75 and script_code and script_code != "en":
                candidate = script_code
        if candidate and candidate != w_lang:
            res2 = transcribe_audio_full(selected, force_code=candidate)
            # accept the forced transcript only if it didn't truncate badly;
            # otherwise keep the fuller auto text (language tag still comes
            # from the script/hint evidence below)
            if res2["text"] and len(res2["text"]) >= 0.6 * len(transcript):
                transcript = res2["text"]
                w_lang, w_prob = res2.get("language"), res2.get("probability")
                script_code = dominant_lang_code(transcript)
        if hint_lang_code and hint_lang_code != "auto":
            lang_code = hint_lang_code
        elif script_code and script_code != "en":
            lang_code = script_code
        elif w_lang in LANG_CODES and (w_prob is None or w_prob >= 0.6):
            lang_code = w_lang
        else:
            lang_code = script_code

        words = len(transcript.split()) if transcript else 0
        speech_secs = metrics.get("speech_secs") or dur or 1.0
        wps = round(words / max(speech_secs, 0.1), 2) if words else 0.0
        timing = {"words": words, "wps": wps,
                  "pause_pct": metrics.get("silence_pct", 0.0),
                  "pace_speed": round(min(1.25, max(0.85, (wps / 2.5) if wps else 1.0)), 2)}
        report = {"grade": grade, "tips": tips, "metrics": metrics,
                  "transcript": transcript,
                  "match": _script_match(expected_text, transcript) if expected_text else None,
                  "dur": round(dur, 1), "mode": mode, "timing": timing,
                  "lang_code": lang_code,
                  "whisper_lang": w_lang, "whisper_prob": w_prob,
                  "detected_lang": (LANG_CODES.get(lang_code)
                                    or (detect_language(transcript) if transcript else None))}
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


_PROTECT_RE = re.compile(
    r"\b(?:Mr|Mrs|Ms|Dr|Prof|Sr|Jr|St|vs|etc|approx|dept|govt|Inc|Ltd)\."
    r"|(?:[A-Z]\.\s*){1,3}|\d+\.\d+")


def _ends_with_placeholder(s):
    t = s.rstrip()
    if not t.endswith(chr(2)):
        return False
    i = t.rfind(chr(1))
    return i >= 0 and t[i + 1:-1].isdigit()


def split_chunks(text, max_len=CHUNK_MAX):
    saved = []

    def _keep(m):
        saved.append(m.group(0))
        return f"\x01{len(saved) - 1}\x02"

    protected = _PROTECT_RE.sub(_keep, text.strip())

    def _restore(s):
        for i, orig in enumerate(saved):
            s = s.replace(f"\x01{i}\x02", orig)
        return s

    sentences = re.findall(r"[^.!?।…]+(?:[.!?।…]+[\"')\]]*|$)", protected)
    if not sentences:
        sentences = [text.strip()]
    chunks, cur = [], ""
    for s in sentences:
        s = s.strip()
        while len(s) > max_len:
            cut = s.rfind(" ", 0, max_len)
            cut = cut if cut > max_len // 2 else max_len
            # never end a chunk right after an abbreviation/initials
            while cut > 0 and _ends_with_placeholder(s[:cut]):
                prev = s.rfind(" ", 0, cut - 1)
                if prev <= 0:
                    break
                cut = prev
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
    return [_restore(c) for c in chunks if c.strip()]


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


def _apply_pronunciations(t, pronunciations):
    if not pronunciations:
        return t
    for word, respell in sorted(pronunciations.items(), key=lambda kv: -len(kv[0])):
        def _rep(m, r=respell):
            return r.capitalize() if m.group(0)[:1].isupper() else r
        t = re.sub(r"\b" + re.escape(word) + r"\b", _rep, t, flags=re.I)
    return t


def _tidy_punctuation(t):
    """Punctuation -> natural spoken pauses. Abbreviations/initials/decimals
    are protected so their dots survive; dashes/colons/semicolons/brackets
    become comma pauses; quotes are dropped (text inside is still spoken)."""
    saved = []

    def _keep(m):
        saved.append(m.group(0))
        return f"\x01{len(saved) - 1}\x02"

    t = _PROTECT_RE.sub(_keep, t)
    t = t.replace("...", ", ").replace("…", ", ")
    t = re.sub(r"\s*[—–]\s*", ", ", t)            # em/en dash -> pause
    t = re.sub(r"(\d)\s*-\s*(\d)", r"\1 to \2", t)  # numeric range (light-normalize path)
    t = re.sub(r"[:;](?=\s)", ", ", t)            # colon/semicolon -> pause
    t = re.sub(r"[\(\)\[\]\{\}]", ", ", t)        # brackets -> pause
    t = re.sub(r"[“”«»\"]", "", t)                 # double quotes dropped
    t = re.sub(r",\s*,+", ", ", t)
    t = re.sub(r",\s+([,.!?।])", r"\1", t)
    for i, orig in enumerate(saved):
        t = t.replace(f"\x01{i}\x02", orig)
    return t


def normalize_text(text, pronunciations=None):
    """Rewrite text the way it should be *spoken* (numbers, dates, money…)."""
    t = (text or "").strip()
    t = re.sub(r"https?://\S+|www\.\S+", " link ", t)
    t = re.sub(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+",
               lambda m: m.group(0).replace("_", " ").replace("-", " ")
               .replace("@", " at ").replace(".", " dot "), t)
    t = re.sub(r"(-?\d[\d,]*(?:\.\d+)?)\s+[-–—]\s+(-?\d[\d,]*(?:\.\d+)?)",
               lambda m: _amount_words(m.group(1)) + " to " + _amount_words(m.group(2)), t)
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
    t = _apply_pronunciations(t, pronunciations)
    t = _tidy_punctuation(t)
    t = re.sub(r"\s+", " ", t)
    t = re.sub(r"\s+([,.!?])", r"\1", t)
    return t.strip()


def _latin_dominant(text):
    counts, specific = _script_counts(text)
    native = counts["devanagari"] + counts["arabic"] + sum(specific.values())
    return counts["latin"] > max(3, native)


def _digits_to_words(text):
    return re.sub(r"-?\d[\d,]*(?:\.\d+)?", lambda m: _amount_words(m.group(0)), text)


def hinglish_to_devanagari(text):
    """Roman Hindi words -> Devanagari; English loanwords stay Latin.

    Roman Hinglish is phonetically ambiguous for TTS ('kal subah' guessed as
    English words). Native script is what multilingual models pronounce
    reliably, while retained Latin loanwords keep their natural flavour.
    """
    t = _digits_to_words(text or "")

    def _rep(m):
        w = m.group(0)
        return _HINGLISH_DEVA.get(w.lower(), w)

    return re.sub(r"[A-Za-z']+", _rep, t)


def light_normalize(text, pronunciations=None):
    """Non-English segments: punctuation/spacing tidy only (keep script+digits)."""
    t = (text or "").strip()
    t = t.replace("...", ", ").replace("…", ", ")
    t = re.sub(r"([!?])\1+", r"\1", t)
    t = _EMOJI_RE.sub(" ", t)
    t = _apply_pronunciations(t, pronunciations)
    t = _tidy_punctuation(t)
    t = re.sub(r"[ \t]+", " ", t)
    t = re.sub(r"\s+([,.!?।])", r"\1", t)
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


def clip_path(pool, cid):
    return os.path.join(CLIPS_DIR, pool, f"{cid}.enc")


def save_clip(pool, wav_bytes, meta, cid=None):
    """Append one clip to a pool ('pending' or '<name>' / '<name>__<lang>')."""
    cid = cid or str(time.time_ns())
    save_blob(clip_path(pool, cid), _pack(meta, wav_bytes))
    return cid


def load_pool(pool, chat_id=None):
    """-> [{id, meta, wav}] chronological. chat_id filters by owner if given."""
    d = os.path.join(CLIPS_DIR, pool)
    out = []
    if os.path.isdir(d):
        for fn in sorted(os.listdir(d)):
            if not fn.endswith(".enc"):
                continue
            meta, wav = _unpack(load_blob(os.path.join(d, fn)))
            if wav is None or meta is None:
                continue
            if chat_id is not None and meta.get("chat") != chat_id:
                continue
            out.append({"id": fn[:-4], "meta": meta, "wav": wav})
    out.sort(key=lambda c: float(c["meta"].get("ts", 0)))
    return out[:POOL_MAX_CLIPS]


def delete_clip(pool, cid):
    try:
        os.remove(clip_path(pool, cid))
        return True
    except FileNotFoundError:
        return False


def clear_pool(pool):
    d = os.path.join(CLIPS_DIR, pool)
    if os.path.isdir(d):
        for fn in os.listdir(d):
            try:
                os.remove(os.path.join(d, fn))
            except OSError:
                pass


def pool_key_for(name=None, lang=None):
    if not name:
        return "pending"
    return f"{name}__{lang}" if lang and lang != "en" else name


def _load_pending_single():
    """Legacy single-file pending voice (pending.enc / ref.enc)."""
    path = PENDING_ENC if os.path.exists(PENDING_ENC) else LEGACY_REF_ENC
    meta, wav = _unpack(load_blob(path))
    if wav is None:
        return []
    if time.time() - float(meta.get("ts", 0)) > PENDING_TTL_SECS:
        return []
    return [{"id": "legacy", "meta": meta, "wav": wav}]


def load_pending_pool(chat_id=None):
    clips = load_pool("pending", chat_id)
    if clips:
        # expire the whole staging pool 24 h after its FIRST clip
        if time.time() - float(clips[0]["meta"].get("ts", 0)) > PENDING_TTL_SECS:
            clear_pool("pending")
            return []
        return clips
    return _load_pending_single()


def save_pending(wav_bytes, meta):
    """Append a clip to the pending pool (stacking)."""
    return save_clip("pending", wav_bytes, meta)


def load_pending():
    """Aggregated staged voice -> (meta, wav). Meta carries _count/_clip_ids."""
    clips = load_pending_pool()
    if not clips:
        return None, None
    wav, meta = aggregate_clips(clips)
    return meta, wav


def clear_pending():
    clear_pool("pending")
    for p in (PENDING_ENC, LEGACY_REF_ENC):
        try:
            os.remove(p)
        except FileNotFoundError:
            pass


def voice_path(name, lang=None):
    fn = f"{name}__{lang}.enc" if lang else f"{name}.enc"
    return os.path.join(VOICES_DIR, fn)


def save_voice(name, wav_bytes, meta, lang=None):
    save_blob(voice_path(name, lang),
              _pack(dict(meta, name=name, lang=lang or meta.get("lang")), wav_bytes))


def load_voice(name, lang=None):
    return _unpack(load_blob(voice_path(name, lang)))


def delete_voice(name, lang=None):
    try:
        os.remove(voice_path(name, lang))
        return True
    except FileNotFoundError:
        return False


def _parse_voice_filename(fn):
    """'voice1__hi.enc' -> ('voice1','hi'); 'voice1.enc' -> ('voice1',None)."""
    stem = fn[:-4] if fn.endswith(".enc") else fn
    if "__" in stem:
        base, _, code = stem.rpartition("__")
        if code in LANG_CODES and valid_name(base):
            return base, code
    return stem, None


def voice_entries(chat_id):
    """All voice files owned by chat: [{name, lang, dur, ts, meta, wav?}] (no wav)."""
    out = []
    if os.path.isdir(VOICES_DIR):
        for fn in sorted(os.listdir(VOICES_DIR)):
            if not fn.endswith(".enc"):
                continue
            name, lang = _parse_voice_filename(fn)
            meta, _ = _unpack(load_blob(os.path.join(VOICES_DIR, fn)))
            if meta and meta.get("chat") == chat_id:
                out.append({"name": name, "lang": lang,
                            "dur": meta.get("dur", "?"), "ts": meta.get("ts", 0),
                            "meta": meta})
    return out


def list_voices(chat_id):
    """Default (un-suffixed) voices only: [(name, dur, ts)] — backward compatible."""
    return [(e["name"], e["dur"], e["ts"]) for e in voice_entries(chat_id)
            if not e["lang"]]


def store_trained_voice(chat_id, name, wav, dur, ref_text="", grade=None,
                        lang_code=None, mode="clean", timing=None):
    """Save a trained voice. Non-English training also stores a per-language
    variant (<name>__<lang>.enc); the default file is created if absent so
    /<name> keeps working. Returns True if something was overwritten."""
    meta = {"chat": chat_id, "ts": time.time(), "dur": dur,
            "ref_text": ref_text or "", "grade": grade,
            "lang": lang_code, "mode": mode, "timing": timing}
    if lang_code and lang_code != "en":
        existed = os.path.exists(voice_path(name, lang_code))
        save_voice(name, wav, meta, lang=lang_code)
        if load_voice(name)[1] is None:
            save_voice(name, wav, meta)
            existed = existed or False
        return existed
    existed = load_voice(name)[1] is not None
    save_voice(name, wav, meta)
    return existed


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
    taken = {e["name"] for e in voice_entries(chat_id)}
    n = 1
    while f"voice{n}" in taken:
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
                ref_text="", language="Auto", retries=3):
    """12-input studio contract — must match voicestudio-space/app.py + voice.py."""
    auth = {"Authorization": "Bearer " + HF_TOKEN} if HF_TOKEN else {}
    last = None
    steps_eff = int(steps)
    stepped_down = False
    for attempt in range(retries):
        body = json.dumps({"data": [text, language or "Auto", fd, ref_text or "", instruct or "",
                                    steps_eff, float(guidance), True, float(speed),
                                    None, True, True]}).encode()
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
                            # Gradio error events: data may be null (GPU quota /
                            # session failures) or a dict with error/message/html.
                            msg = ""
                            if isinstance(data, dict):
                                msg = (data.get("error") or data.get("message")
                                       or data.get("html") or "")
                            elif data is not None:
                                msg = str(data)
                            msg = re.sub(r"<[^>]+>", " ", str(msg)).strip()
                            if not msg or msg == "None":
                                msg = "GPU engine unavailable (quota/session error, no detail returned)"
                            raise RuntimeError(msg[:300])
            if not result or not isinstance(result, list) or not result[0]:
                raise RuntimeError("Space returned no audio: " + str(result)[:200])
            url = result[0]["url"] if isinstance(result[0], dict) else result[0]
            dl = requests.get(url, headers=auth, timeout=120)
            dl.raise_for_status()
            return dl.content
        except Exception as e:
            last = e
            es = str(e).lower()
            if any(h in es for h in ("quota", "402", "gpu", "429", "rate limit",
                                     "session", "unavailable")):
                if steps_eff > 16 and not stepped_down:
                    # fewer GPU-seconds may fit the remaining quota slice
                    stepped_down = True
                    steps_eff = 16
                    log.info("quota at %s steps; stepping down to 16 and retrying", steps)
                    continue
                raise RuntimeError(
                    "voice engine GPU quota/session used up right now (shared "
                    "with the video pipelines) — queued for automatic retry") from e
            if attempt + 1 < retries:
                time.sleep(4 * (attempt + 1))
    raise RuntimeError(err_text(last) if last is not None else "voice engine failed without details")


# ---------------------------------------------------------------- Kokoro emergency fallback (no HF)
_KOKORO = {"model": None}
_KOKORO_LOCK = threading.Lock()


def _ensure_kokoro_files():
    os.makedirs(KOKORO_DIR, exist_ok=True)
    for name, url in KOKORO_FILES.items():
        p = os.path.join(KOKORO_DIR, name)
        if os.path.exists(p) and os.path.getsize(p) > 1_000_000:
            continue
        tmp = p + ".part"
        with requests.get(url, stream=True, timeout=300) as r:
            r.raise_for_status()
            with open(tmp, "wb") as f:
                for chunk in r.iter_content(1 << 20):
                    f.write(chunk)
        os.replace(tmp, p)


def kokoro_say(text, voice="am_onyx"):
    """English stock-voice speech on the runner CPU (Kokoro-82M, Apache-2.0).

    Emergency fallback only — NOT a clone. Used while the HF engine is
    quota-busy; the real clone stays queued. Returns 24 kHz wav bytes.
    """
    if not KOKORO_VOICE_RE.match(voice or ""):
        voice = "am_onyx"
    with _KOKORO_LOCK:
        if _KOKORO["model"] is None:
            _ensure_kokoro_files()
            from kokoro_onnx import Kokoro
            _KOKORO["model"] = Kokoro(os.path.join(KOKORO_DIR, "kokoro-v1.0.onnx"),
                                      os.path.join(KOKORO_DIR, "voices-v1.0.bin"))
        model = _KOKORO["model"]
    import numpy as np
    lang = "en-gb" if voice.startswith("b") else "en-us"
    outs, sr = [], SR
    for chunk in split_chunks(normalize_text(text)):
        samples, sr = model.create(chunk, voice=voice, speed=1.0, lang=lang)
        outs.append(np.asarray(samples, dtype=np.float32))
    if not outs:
        raise RuntimeError("fallback voice produced no audio")
    y = np.concatenate(outs) if len(outs) > 1 else outs[0]
    peak = float(np.abs(y).max()) if len(y) else 0.0
    if peak > 0:
        y = y / peak * 0.9
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(int(sr))
        w.writeframes((np.clip(y, -1, 1) * 32767).astype(np.int16).tobytes())
    return buf.getvalue()


def cmd_fallback(chat_id, arg):
    a = (arg or "").strip().lower()
    cur = chat_settings(chat_id).get("fallback_voice", "am_onyx")
    if not a:
        state = "OFF" if cur == "off" else f"ON (voice {cur})"
        send(chat_id, f"🔊 Emergency fallback voice: {state}\n"
                      "When the clone engine is quota-busy, English texts are "
                      "spoken immediately in this stock voice while your real "
                      "clone waits in the queue (/jobs).\n"
                      "/fallback off · /fallback am_onyx|af_heart|am_michael|bm_george…")
        return
    if a in ("off", "none"):
        update_setting(chat_id, fallback_voice="off")
        send(chat_id, "🔊 Fallback voice OFF — quota-busy clones only queue, nothing speaks immediately.")
        return
    if KOKORO_VOICE_RE.match(a):
        update_setting(chat_id, fallback_voice=a)
        send(chat_id, f"🔊 Fallback voice set: {a} (stock voice, English only, used only when the engine is busy).")
        return
    send(chat_id, "❌ Unknown voice — try am_onyx, af_heart, am_michael, bm_george, bf_emma… or /fallback off")


# ---------------------------------------------------------------- quota retry queue
QUOTA_HINTS = ("quota", "402", "gpu", "429", "rate limit", "session", "unavailable")


def _is_quota_error(e):
    s = str(e).lower()
    return any(h in s for h in QUOTA_HINTS)


def _job_path(jid):
    return os.path.join(JOBS_DIR, f"{jid}.enc")


def list_jobs(chat_id=None):
    out = []
    if os.path.isdir(JOBS_DIR):
        for fn in sorted(os.listdir(JOBS_DIR)):
            if not fn.endswith(".enc"):
                continue
            meta, _wav = _unpack(load_blob(os.path.join(JOBS_DIR, fn)))
            if meta and (chat_id is None or meta.get("chat") == chat_id):
                meta["_id"] = fn[:-4]
                out.append(meta)
    out.sort(key=lambda m: float(m.get("ts", 0)))
    return out


def enqueue_job(chat_id, text, wav, voice_name, ref_text, params_override, voice_meta):
    if len(list_jobs(chat_id)) >= QUEUE_MAX_PER_CHAT:
        return None
    jid = str(time.time_ns())
    meta = {"chat": chat_id, "ts": time.time(), "text": text[:TEXT_MAX],
            "voice_name": voice_name, "ref_text": ref_text or "",
            "params_override": params_override or {},
            "voice_meta": voice_meta or {},
            "attempts": 0, "next_try": time.time() + 300,
            "last_error": "GPU quota/session busy"}
    save_blob(_job_path(jid), _pack(meta, wav))
    return jid


def delete_job(jid):
    try:
        os.remove(_job_path(jid))
        return True
    except FileNotFoundError:
        return False


def _reschedule_job(jid, meta, wav, attempts, delay, error):
    meta = dict(meta, attempts=attempts, next_try=time.time() + delay,
                last_error=err_text(error)[:200])
    meta.pop("_id", None)
    save_blob(_job_path(jid), _pack(meta, wav))


_JOB_RUNNING = {"on": False}


def _run_job(jid):
    try:
        meta, wav = _unpack(load_blob(_job_path(jid)))
        if wav is None or meta is None:
            return
        chat_id = meta.get("chat")
        try:
            clone_speech(chat_id, meta.get("text", ""), wav,
                         voice_name=meta.get("voice_name"),
                         ref_text=meta.get("ref_text", ""),
                         params_override=meta.get("params_override") or None,
                         record=True, voice_meta=meta.get("voice_meta") or None)
        except Exception as e:
            attempts = int(meta.get("attempts") or 0) + 1
            if _is_quota_error(e):
                # quota errors never expire the job — backoff 5m..60m, retry forever
                delay = min(3600, 300 * (2 ** max(0, attempts - 1)))
                _reschedule_job(jid, meta, wav, attempts, delay, e)
                log.info("job %s quota-busy, retry in %ss (attempt %s)",
                         jid[-6:], delay, attempts)
                _dispatch_cpu_fallback(jid)   # HF-free CPU clone attempt in parallel
            elif attempts >= 3:
                delete_job(jid)
                send(chat_id, f"❌ Queued clone failed after retries: {err_text(e)}\n"
                              f"Text was: {(meta.get('text') or '')[:200]}")
            else:
                _reschedule_job(jid, meta, wav, attempts, 300, e)
                log.warning("job %s failed (attempt %s): %s", jid[-6:], attempts, e)
            return
        delete_job(jid)
        send(chat_id, "✅ Your queued clone is ready (sent above). "
                      "No need to re-send — the bot retried it automatically.")
    finally:
        _JOB_RUNNING["on"] = False


def maybe_process_queue():
    """Called from the poll loop: start ONE due job in the pool if idle."""
    if _JOB_RUNNING["on"]:
        return
    now = time.time()
    due = [j for j in list_jobs() if float(j.get("next_try") or 0) <= now]
    if not due:
        return
    _JOB_RUNNING["on"] = True
    pool.submit(_run_job, due[0]["_id"])


def _dispatch_cpu_fallback(jid):
    """Ask the cpu-fallback workflow to clone this job on runner CPU (no HF GPU)."""
    token = os.environ.get("GH_TOKEN", "")
    repo = os.environ.get("GITHUB_REPOSITORY", "")
    if not token or not repo:
        log.info("cpu fallback dispatch skipped (no GH token/repo in env)")
        return False
    try:
        r = requests.post(
            f"https://api.github.com/repos/{repo}/actions/workflows/cpu-fallback.yml/dispatches",
            headers={"Authorization": f"Bearer {token}",
                     "Accept": "application/vnd.github+json"},
            json={"ref": "main", "inputs": {"job_id": jid}}, timeout=30)
        log.info("cpu fallback dispatched for job %s: HTTP %s", jid[-6:], r.status_code)
        return r.status_code in (200, 204)
    except Exception as e:
        log.warning("cpu fallback dispatch failed: %s", e)
        return False


def cmd_jobs(chat_id):
    jobs = list_jobs(chat_id)
    if not jobs:
        send(chat_id, "📭 No queued clones. Quota-failed clones wait here automatically — /jobs to check.")
        return
    lines = ["⏳ *Queued clones* (auto-retry when the voice engine frees up)", ""]
    now = time.time()
    for j in jobs:
        wait = max(0, int(float(j.get("next_try") or now) - now)) // 60
        lines.append(f"• `{j['_id'][-6:]}` [{j.get('voice_name') or 'staged'}] "
                     f"{(j.get('text') or '')[:70]}\n"
                     f"  attempts {j.get('attempts', 0)} · next try ~{wait} min · "
                     f"cancel: /canceljob {j['_id'][-6:]}")
    send(chat_id, "\n".join(lines))


def cmd_canceljob(chat_id, arg):
    token = (arg or "").strip()
    if not token:
        send(chat_id, "Usage: /canceljob <id from /jobs> · /clearjobs cancels all yours.")
        return
    for j in list_jobs(chat_id):
        if j["_id"].endswith(token) or j["_id"] == token:
            delete_job(j["_id"])
            send(chat_id, f"🗑 Queued clone `{token}` cancelled.")
            return
    send(chat_id, f"❌ No queued clone matching `{token}`. /jobs to list.")


def cmd_clearjobs(chat_id):
    jobs = list_jobs(chat_id)
    for j in jobs:
        delete_job(j["_id"])
    send(chat_id, f"🗑 Cleared {len(jobs)} queued clone(s)." if jobs else "📭 Queue already empty.")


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
    raise RuntimeError(err_text(last) if last is not None else "AI unavailable")


def polish_text(text):
    reply = ai_call([
        {"role": "system", "content":
         "Rewrite the user's text so it sounds natural when spoken aloud by a "
         "voice actor: fix grammar, make sentences flow, keep ALL meaning and "
         "numbers exactly. Reply with ONLY the rewritten text, no quotes, no "
         "explanation, no markdown."},
        {"role": "user", "content": text}], max_tokens=600)
    return reply.strip().strip('"').strip() or text


def translate_text(text, target_code):
    """Translate text into the target language (free AI). Names/numbers kept."""
    label = LANG_CODES.get(target_code, target_code)
    reply = ai_call([
        {"role": "system", "content":
         f"Translate the user's text into {label}. Preserve all names, numbers, "
         "tone and meaning. Use the native script of the target language where "
         "it has one (Hindi=Devanagari, Telugu=Telugu script, Tamil=Tamil "
         "script). English loanwords commonly used in the target language may "
         "stay in English words. Reply with ONLY the translation: no quotes, "
         "no explanation, no markdown."},
        {"role": "user", "content": text}], max_tokens=800)
    return reply.strip().strip('"').strip() or text


# ---------------------------------------------------------------- clone core
def effective_params(chat_id, voice_name=None, voice_meta=None):
    st = chat_settings(chat_id)
    # speed: explicit /speed wins, else the voice's measured natural pace
    if "speed" in st:
        speed = float(st["speed"])
    else:
        timing = (voice_meta or {}).get("timing") or {}
        speed = float(timing.get("pace_speed", 1.0))
    params = {"speed": speed,
              "quality": st.get("quality", "balanced"),
              "style": st.get("style", ""),
              "lang": st.get("lang") or None}   # None = auto-detect per segment
    best = st.get("best") or {}
    saved = best.get(voice_name) if voice_name else best.get("__staged__")
    if saved:
        params.update({k: saved[k] for k in ("speed", "quality", "style", "guidance")
                       if k in saved})
    return params


def effective_pronunciations(chat_id, voice_name=None):
    st = chat_settings(chat_id)
    merged = dict(st.get("pronunciations") or {})
    per_voice = (st.get("pronounce_voice") or {}).get(voice_name or "", {})
    merged.update(per_voice)
    return merged


def _silence_like(wav_bytes, secs):
    params, _frames = _wav_params(wav_bytes)
    n = int(params.framerate * secs)
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setparams(params)
        w.writeframes(b"\x00" * (n * params.nchannels * params.sampwidth))
    return buf.getvalue()


def synthesize(text, wav, ref_text="", params=None, pronunciations=None):
    """Speak text with reference wav, routing each segment to its language.

    English segments get full say-it-right normalization; other languages get
    light cleanup. Chunk outputs are joined with a pause gap sized by params.
    """
    params = params or {}
    preset = QUALITY_PRESETS.get(params.get("quality", "balanced"), QUALITY_PRESETS["balanced"])
    segments = segment_by_language(text, params.get("lang"))
    fd = space_upload(wav)
    outs = []
    for label, seg in segments:
        if label == "English":
            body = normalize_text(seg, pronunciations)
        elif label == "Hindi" and _latin_dominant(seg):
            body = light_normalize(hinglish_to_devanagari(seg), pronunciations)
        elif label in ("Tamil", "Telugu") and _latin_dominant(seg):
            body = light_normalize(_digits_to_words(seg), pronunciations)
        else:
            body = light_normalize(seg, pronunciations)
        for chunk in split_chunks(body):
            outs.append(space_clone(
                chunk, fd, speed=params.get("speed", 1.0),
                steps=params.get("steps", preset["steps"]),
                guidance=params.get("guidance", preset["guidance"]),
                instruct=params.get("style", ""), ref_text=ref_text,
                language=label))
    if not outs:
        raise RuntimeError("nothing to speak after cleanup")
    gap = float(params.get("gap", 0.15) or 0)
    if len(outs) > 1 and gap > 0:
        sil = _silence_like(outs[0], gap)
        parts = []
        for i, o in enumerate(outs):
            if i:
                parts.append(sil)
            parts.append(o)
        return concat_wavs(parts)
    return concat_wavs(outs)


FEEDBACK_MARKUP = {"inline_keyboard": [[
    {"text": "👍 Good", "callback_data": "vc_like"},
    {"text": "👎 Bad — redo better", "callback_data": "vc_dislike"},
]]}


def clone_speech(chat_id, text, wav, voice_name=None, ref_text="",
                 params_override=None, record=True, feedback=True, voice_meta=None):
    params = effective_params(chat_id, voice_name, voice_meta)
    if params_override:
        params.update(params_override)
    if "gap" not in params:
        pause_pct = float(((voice_meta or {}).get("timing") or {}).get("pause_pct", 20) or 20)
        params["gap"] = 0.28 if pause_pct >= 35 else 0.10 if pause_pct <= 12 else 0.18
    out = synthesize(text, wav, ref_text=ref_text, params=params,
                     pronunciations=effective_pronunciations(chat_id, voice_name))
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


def _load_named(chat_id, name, lang_code=None):
    """Try (in order): requested-language variant, chat-language variant,
    any variant, default file. Returns (meta, wav) or (None, None)."""
    candidates = []
    if lang_code and lang_code != "en":
        candidates.append(lang_code)
    chat_lang = chat_settings(chat_id).get("lang")
    if chat_lang and chat_lang not in ("en", "auto") and chat_lang not in candidates:
        candidates.append(chat_lang)
    for code in candidates:
        meta, wav = load_voice(name, code)
        if wav is not None and meta.get("chat") == chat_id:
            return meta, wav
    meta, wav = load_voice(name)
    if wav is not None and meta.get("chat") == chat_id:
        return meta, wav
    for e in voice_entries(chat_id):
        if e["name"] == name:
            meta, wav = load_voice(name, e["lang"])
            if wav is not None and meta.get("chat") == chat_id:
                return meta, wav
    return None, None


def resolve_voice(chat_id, voice_name=None, text=""):
    """-> (meta, wav, label_or_None, ref_text). Picked by text language when named."""
    req_code = dominant_lang_code(text) if text else None
    if voice_name:
        meta, wav = _load_named(chat_id, voice_name, req_code)
        if wav is None:
            return None, None, None, ""
        return meta, wav, voice_name, meta.get("ref_text", "")
    meta, wav = load_pending()
    if wav is not None and meta.get("chat") == chat_id:
        return meta, wav, None, meta.get("ref_text", "")
    last = chat_settings(chat_id).get("last_voice")
    if last:
        meta, wav = _load_named(chat_id, last, req_code)
        if wav is not None:
            return meta, wav, last, meta.get("ref_text", "")
    return None, None, None, ""


def do_clone(chat_id, text, voice_name=None, style_override=None, skip_autofix=False,
             lang_override=None, translate_to=None):
    text = (text or "").strip()
    if not text:
        send(chat_id, "Send the *text* you want spoken.")
        return
    if len(text) > TEXT_MAX:
        send(chat_id, f"❌ That's {len(text)} characters — keep it under {TEXT_MAX}.")
        return
    st = chat_settings(chat_id)
    translated = False
    target = None
    if translate_to and translate_to != "auto":
        target = translate_to
    elif st.get("autotranslate") and st.get("lang") and st["lang"] != "auto":
        dom = dominant_lang_code(text)
        if dom and dom != st["lang"]:
            target = st["lang"]
    if target:
        try:
            rendered = translate_text(text, target)
            if rendered and rendered != text:
                text = rendered
                translated = True
                lang_override = target
                send(chat_id, f"🌍 Translated to {LANG_CODES.get(target, target)}:\n"
                              f"{text[:600]}")
        except Exception as e:
            log.warning("translate failed: %s", e)
            send(chat_id, f"⚠️ Translation failed ({e}) — speaking your original text.")
    if st.get("autofix") and not skip_autofix and not translated:
        try:
            polished = polish_text(text)
            if polished and polished != text:
                text = polished
                send(chat_id, "🤖 Auto-polished your text for speaking.")
        except Exception as e:
            log.warning("autofix failed: %s", e)
    meta, wav, label, ref_text = resolve_voice(chat_id, voice_name, text=text)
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
    if lang_override and lang_override != "auto":
        override["lang"] = lang_override
    try:
        clone_speech(chat_id, text, wav, voice_name=label, ref_text=ref_text,
                     params_override=override or None, voice_meta=meta)
    except Exception as e:
        if not _is_quota_error(e):
            raise
        q_override = dict(override)
        q_override.setdefault("steps", 16)   # retry cheap first when quota frees
        jid = enqueue_job(chat_id, text, wav, label, ref_text, q_override, meta)
        if jid:
            send(chat_id, "⏳ Voice engine GPU quota/session is busy right now — "
                          "your clone is *QUEUED* and retries automatically. "
                          "You'll get the voice note here when it's ready. "
                          "/jobs to track · /canceljob <id> to cancel.")
        else:
            send(chat_id, "⏳ Voice engine busy and your queue is full (5) — "
                          "/jobs to see it, /canceljob to free a slot, then resend.")
        fb_voice = st.get("fallback_voice", "am_onyx") or "am_onyx"
        if fb_voice != "off" and dominant_lang_code(text) == "en":
            try:
                fb_wav = kokoro_say(text, fb_voice)
                with tempfile.TemporaryDirectory() as td:
                    fb_ogg = wav_to_ogg(fb_wav, os.path.join(td, "fallback.ogg"))
                    send_voice(chat_id, fb_ogg)
                send(chat_id, "🔊 That was the emergency stock voice (Kokoro, local) "
                              "while your real clone waits in the queue. "
                              "/fallback off disables this.")
            except Exception as fe:
                log.warning("kokoro fallback failed: %s", err_text(fe))


def preview_voice(chat_id, name, wav, ref_text="", voice_meta=None):
    try:
        clone_speech(chat_id, f"Hello! This is your cloned voice, {name}.", wav,
                     voice_name=name, ref_text=ref_text, record=False,
                     voice_meta=voice_meta)
    except Exception as e:
        log.warning("preview failed: %s", e)


def save_named(chat_id, name, lang_token=None):
    name = valid_name(name)
    if not name:
        send(chat_id, "❌ Name: 2–20 chars, starts with a letter, letters/digits/_ "
                      "only, and no clash with bot commands.")
        return
    lang_code = None
    if lang_token:
        lang_code = parse_lang_token(lang_token)
        if not lang_code or lang_code == "auto":
            send(chat_id, "❌ Unknown language — try /save <name> hi|te|ta|en…")
            return
    meta, wav = load_pending()
    if wav is None:
        send(chat_id, "🎤 Nothing staged — send a voice note first, then /save <name>.")
        return
    if not lang_code:
        lang_code = meta.get("lang") or dominant_lang_code(meta.get("ref_text", ""))
    existed = store_trained_voice(chat_id, name, wav, meta.get("dur"),
                                  ref_text=meta.get("ref_text", ""),
                                  grade=meta.get("grade"), lang_code=lang_code,
                                  mode=meta.get("mode", "clean"),
                                  timing=meta.get("timing"))
    # move the stacked clips into this voice's own pool (future /add appends here)
    target_pool = pool_key_for(name, lang_code)
    for clip in load_pending_pool(chat_id):
        save_clip(target_pool, clip["wav"], clip["meta"])
    clear_pending()
    update_setting(chat_id, await_name=None, collect=None, train_mode=None,
                   last_voice=name)
    extra = ""
    if lang_code and lang_code != "en":
        extra = f" Also saved as the {LANG_CODES.get(lang_code, lang_code)} variant — " \
                f"send {LANG_CODES.get(lang_code, lang_code)} text (or /lang {lang_code})."
    n_clips = meta.get("_count", 1)
    send(chat_id, f"✅ Voice `/{name}` {'re-trained' if existed else 'saved'} "
                  f"({meta.get('dur', '?')} s composite from {n_clips} clip(s)).{extra} "
                  f"Use /{name} <text> anytime — /add {name} stacks more clips later. Preview:")
    preview_voice(chat_id, name, wav, ref_text=meta.get("ref_text", ""),
                  voice_meta=dict(meta, lang=lang_code))


ASK_MARKUP = {"inline_keyboard": [
    [{"text": "💾 Keep & name it", "callback_data": "vc_keep"},
     {"text": "💾 Save as voice", "callback_data": "vc_keep_auto"}],
    [{"text": "🎙 Add another clip", "callback_data": "vc_another"},
     {"text": "✅ Done stacking", "callback_data": "vc_done"}],
    [{"text": "🗑 Discard stack", "callback_data": "vc_discard"}],
]}
ASK_MARKUP_SINGLE = {"inline_keyboard": [
    [{"text": "💾 Keep & name it", "callback_data": "vc_keep"},
     {"text": "💾 Save as voice", "callback_data": "vc_keep_auto"}],
    [{"text": "🗑 Discard", "callback_data": "vc_discard"}],
]}


def stacking_on(chat_id):
    return bool(chat_settings(chat_id).get("stack_on"))
STACK_MARKUP = {"inline_keyboard": [
    [{"text": "✅ Done stacking — train voice", "callback_data": "vc_done"},
     {"text": "🎙 Add another clip", "callback_data": "vc_another"}],
    [{"text": "🗑 Discard these clips", "callback_data": "vc_discard"}],
]}


def ask_what_next(chat_id, dur, cloned=False, count=1):
    sug = next_suggested_name(chat_id)
    update_setting(chat_id, suggest_name=sug)
    head = "🎙 Cloned!" if cloned else f"🎙 Voice received ({dur} s)."
    clips = f" · 🧩 {count} clips stacked" if count > 1 else ""
    if stacking_on(chat_id):
        body = (f"\n\nTap below to *keep* it (ready-made `/{sug}`, or your own "
                "name), *add more clips* and stack them into a stronger "
                "voice, or just send text now to use it once. /save <name> works too.")
        markup = ASK_MARKUP
    else:
        body = (f"\n\nTap below to *keep* it (ready-made `/{sug}`, or your own "
                "name), or just send text now to use it once. "
                "(/stackmode on = stack multiple clips into one voice.)")
        markup = ASK_MARKUP_SINGLE
    send(chat_id, head + clips + body, markup=markup)


def _active_collect(chat_id):
    """Current stacking session, converting legacy retrain settings if present.
    Empty when stacking is OFF (stale sessions are ignored, never auto-applied)."""
    st = chat_settings(chat_id)
    if not st.get("stack_on"):
        return {}
    coll = dict(st.get("collect") or {})
    if not coll and st.get("retrain"):
        coll = {"pool": pool_key_for(st["retrain"], st.get("retrain_lang")),
                "name": st["retrain"], "lang": st.get("retrain_lang"),
                "action": "retrain", "clip_ids": []}
    return coll


def cmd_stackmode(chat_id, arg):
    a = (arg or "").strip().lower()
    if a in ("on", "true", "yes"):
        update_setting(chat_id, stack_on=True)
        send(chat_id, "🧩 *Stacking ON* — voice notes pile into one pooled voice "
                      "and train together.\n/stack starts a session · /add <name> "
                      "appends to a saved voice · new clips offer Add/Done buttons.\n"
                      "/stackmode off turns it fully off again.")
        return
    if a in ("off", "false", "no"):
        coll = _active_collect(chat_id)
        pool = coll.get("pool") or "pending"
        if pool == "pending":
            clear_pending()
        else:
            for cid in coll.get("clip_ids") or []:
                delete_clip(pool, cid)
        update_setting(chat_id, stack_on=False, collect=None, train_mode=None,
                       retrain=None, retrain_lang=None, await_name=None)
        send(chat_id, "🧩 *Stacking OFF* — every voice note now replaces the staged "
                      "voice (single-clip mode, no stacking buttons). "
                      "Any active stacking session was cancelled and its "
                      "session clips discarded; saved voices untouched. "
                      "/stackmode on re-enables.")
        return
    if a in ("", "status"):
        state = "ON" if stacking_on(chat_id) else "OFF"
        pend = len(load_pending_pool(chat_id))
        send(chat_id, f"🧩 Stacking: *{state}*\n"
                      + ("Voice notes pile into one pooled voice; /done trains from all clips."
                         if state == "ON" else
                         "Each voice note replaces the staged voice (single-clip mode). "
                         "No stacking buttons, /stack and /add are paused.")
                      + f"\nStaged clips now: {pend}\n/stackmode on|off to change.")
        return
    send(chat_id, "Usage: /stackmode on · /stackmode off · /stackmode (status)")


def _hard_exit():
    os._exit(0)   # workflow persist step (if: always) + chain step (if: success) relaunch a fresh slice


def cmd_restart(chat_id):
    send(chat_id, "🔄 Restarting the bot… back in a few seconds. "
                  "Saved voices and settings are already stored safely.")
    log.warning("restart requested by chat %s", chat_id)
    threading.Timer(1.5, _hard_exit).start()


def finish_collection(chat_id):
    """Train from the stacked pool: pending -> preview+ask, named -> save+preview."""
    if not stacking_on(chat_id):
        update_setting(chat_id, collect=None)
        send(chat_id, "🧩 Stacking is OFF — nothing to finish. /stackmode on to enable stacking.")
        return
    coll = _active_collect(chat_id)
    pool = coll.get("pool") or "pending"
    name = coll.get("name")
    clips = (load_pending_pool(chat_id) if pool == "pending"
             else load_pool(pool, chat_id))
    if not clips:
        update_setting(chat_id, collect=None)
        send(chat_id, "🧩 No clips stacked yet — send a voice note first.")
        return
    wav, meta = aggregate_clips(clips)
    if name:
        lang_code = coll.get("lang") or meta.get("lang")
        existed = store_trained_voice(chat_id, name, wav, meta.get("dur"),
                                      ref_text=meta.get("ref_text", ""),
                                      grade=meta.get("grade"), lang_code=lang_code,
                                      mode=meta.get("mode", "clean"),
                                      timing=meta.get("timing"))
        update_setting(chat_id, collect=None, train_mode=None, retrain=None,
                       retrain_lang=None, await_name=None, last_voice=name)
        send(chat_id, f"✅ `/{name}` trained from 🧩 {len(clips)} clip(s) "
                      f"({meta.get('dur', '?')} s composite)"
                      + (" — re-trained." if existed else ".") + " Preview:")
        preview_voice(chat_id, name, wav, ref_text=meta.get("ref_text", ""),
                      voice_meta=meta)
    else:
        update_setting(chat_id, collect=None, train_mode=None)
        send(chat_id, f"🧩 {len(clips)} clip(s) stacked → {meta.get('dur', '?')} s "
                      "composite. Listen to the preview:")
        try:
            clone_speech(chat_id,
                         "Hello! This is your cloned voice, learned from multiple clips.",
                         wav, voice_name=None, ref_text=meta.get("ref_text", ""),
                         record=False, voice_meta=meta)
        except Exception as e:
            log.warning("stack preview failed: %s", e)
            send(chat_id, f"⚠️ Preview failed: {e}")
        ask_what_next(chat_id, meta.get("dur", "?"), count=len(clips))


def cmd_stack(chat_id, arg, add_only=False):
    if not stacking_on(chat_id):
        send(chat_id, "🧩 Stacking is OFF — turn it on first: /stackmode on")
        return
    tokens = (arg or "").split()
    name, lang = None, None
    if tokens:
        name = valid_name(tokens[0])
        if not name:
            send(chat_id, "Usage: /stack [voicename] [lang] — e.g. /stack rahul hi · "
                          "just /stack stacks clips for a new voice.")
            return
        if len(tokens) > 1:
            lang = parse_lang_token(tokens[1])
            if not lang or lang == "auto":
                send(chat_id, "❌ Unknown language — codes: hi te ta kn ml bn en…")
                return
    exists = bool(name) and any(e["name"] == name for e in voice_entries(chat_id))
    if add_only and not exists:
        send(chat_id, f"❌ No saved voice `/{name}` yet — use /stack {name} to start a new one.")
        return
    pool = pool_key_for(name, lang)
    existing = load_pending_pool(chat_id) if pool == "pending" else load_pool(pool, chat_id)
    action = "pending" if not name else ("add" if exists else "new")
    update_setting(chat_id,
                   collect={"pool": pool, "name": name, "lang": lang,
                            "action": action,
                            "clip_ids": [c["id"] for c in existing] if pool == "pending" else []},
                   await_name=None, retrain=None, retrain_lang=None)
    target = f"`/{name}`" if name else "a new voice"
    already = f" ({len(existing)} clip(s) already stacked)" if existing else ""
    verb = "added to" if action == "add" else "stacking for"
    send(chat_id, f"🧩 *Stacking ON* — {verb} {target}{already}.\n"
                  "Send voice notes / audio files one by one. Each gets graded. "
                  "When done: /done (or the ✅ Done button). /cancelstack abandons this session.")


def cmd_cancel_stack(chat_id):
    coll = _active_collect(chat_id)
    if not coll:
        send(chat_id, "🧩 No stacking session active. /stack to start one.")
        return
    pool = coll.get("pool") or "pending"
    if pool == "pending":
        clear_pending()
    else:
        for cid in coll.get("clip_ids") or []:
            delete_clip(pool, cid)
    update_setting(chat_id, collect=None, train_mode=None, retrain=None,
                   retrain_lang=None, await_name=None)
    send(chat_id, "🧩 Stacking cancelled — session clips discarded. "
                  "Previously saved voices are untouched.")


def cmd_pool(chat_id, arg):
    name = valid_name((arg or "").split()[0]) if (arg or "").split() else None
    if not name:
        send(chat_id, "Usage: /pool <voicename> — shows its stacked clips.")
        return
    entries = [e for e in voice_entries(chat_id) if e["name"] == name]
    if not entries and not load_pool(name):
        send(chat_id, f"📭 No stacked clips for `/{name}` yet. /stack {name} then send clips.")
        return
    lines = [f"🧩 *Clip pool for /{name}*", ""]
    pools = [(name, None)] + [(pool_key_for(name, e["lang"]), e["lang"])
                               for e in entries if e["lang"]]
    seen = set()
    for pool, lang in pools:
        if pool in seen:
            continue
        seen.add(pool)
        clips = load_pool(pool, chat_id)
        if not clips:
            continue
        lines.append(f"Pool {pool} ({LANG_CODES.get(lang or '', lang or 'default')}): {len(clips)} clip(s)")
        for i, c in enumerate(clips, 1):
            m = c["meta"]
            lines.append(f"  {i}. {m.get('dur', '?')}s · grade {m.get('grade', '?')} · "
                         f"“{(m.get('ref_text') or '')[:60]}”")
    send(chat_id, "\n".join(lines))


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
    timing = report.get("timing") or {}
    if timing.get("words"):
        pace = "fast" if timing["wps"] > 2.8 else "slow" if timing["wps"] < 2.0 else "normal"
        lines.append(f"⏱ Pace: {timing['wps']} words/s ({pace}) · pauses {timing.get('pause_pct', '?')}% "
                     f"— clones of this voice will match it")
    if report.get("mode") == "faithful":
        lines.append("🎛 Mode: faithful (natural timing kept)")
    if report.get("lang_code"):
        label = LANG_CODES.get(report["lang_code"], report["lang_code"])
        conf = ""
        if report.get("whisper_lang") == report["lang_code"] and report.get("whisper_prob") is not None:
            conf = f" (Whisper {round(report['whisper_prob'] * 100)}%)"
        lines.append(f"🌍 Language: {label}{conf}")
        if report.get("whisper_prob") is not None and report["whisper_prob"] < 0.75:
            lines.append("• Not fully sure — if wrong, set /lang <code> before re-sending the clip.")
    elif report.get("detected_lang") and report["detected_lang"] not in ("English", "Auto"):
        lines.append(f"🌍 Heard language: {report['detected_lang']}")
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
    _coll0 = st.get("collect") or {}
    hint_lang = (_coll0.get("lang") or st.get("retrain_lang") or st.get("lang"))
    if hint_lang == "auto":
        hint_lang = None
    try:
        wav, dur, report = prep_reference(download_tg(att["file_id"]),
                                          expected_text=st.get("expected_text"),
                                          mode=st.get("train_mode") or "clean",
                                          hint_lang_code=hint_lang)
    except Exception as e:
        log.exception("reference prep failed")
        send(chat_id, f"⚠️ Couldn't read that audio: {e}")
        return
    # stacking session? explicit /stack|/add|/retrain > legacy retrain > pending pool
    stack_on = bool(st.get("stack_on"))
    collect = dict(st.get("collect") or {}) if stack_on else {}
    if not collect and stack_on and st.get("retrain"):
        collect = {"pool": pool_key_for(st["retrain"], st.get("retrain_lang")),
                   "name": st["retrain"], "lang": st.get("retrain_lang"),
                   "action": "retrain", "clip_ids": []}
    pool = collect.get("pool") or "pending"
    if not collect and not stack_on:
        clear_pending()   # single-clip mode: newest note replaces the staged voice
    cid = save_clip(pool, wav, {"chat": chat_id, "ts": time.time(), "dur": dur,
                                "ref_text": report.get("transcript", ""),
                                "grade": report.get("grade"),
                                "lang": collect.get("lang") or report.get("lang_code")
                                or dominant_lang_code(report.get("transcript", "")),
                                "mode": report.get("mode", "clean"),
                                "timing": report.get("timing")})
    upd = {"expected_text": None, "last_report": report,
           "suggest_name": next_suggested_name(chat_id),
           "retrain": None, "retrain_lang": None}
    if collect:
        ids = list(collect.get("clip_ids") or [])
        ids.append(cid)
        collect["clip_ids"] = ids
        upd["collect"] = collect   # train_mode persists for the whole session
    else:
        upd["train_mode"] = None
        upd["collect"] = None   # clear any stale stacking session
    update_setting(chat_id, **upd)
    send(chat_id, format_report(report))

    clips_now = (load_pending_pool(chat_id) if pool == "pending"
                 else load_pool(pool, chat_id))
    count = len(clips_now)
    if collect:
        label = f"`/{collect['name']}`" if collect.get("name") else "the staged voice"
        if caption and caption.strip():
            agg_wav, agg_meta = aggregate_clips(clips_now)
            send(chat_id, f"🎙 cloning with all {count} clip(s) so far…")
            clone_speech(chat_id, caption.strip(), agg_wav,
                         voice_name=collect.get("name"),
                         ref_text=agg_meta.get("ref_text", ""), voice_meta=agg_meta)
        send(chat_id, f"🧩 Clip {count} stacked for {label}. "
                      "Send more clips, or tap Done / /done to train from all of them.",
             markup=STACK_MARKUP)
        return

    if st.get("retrain"):
        # stacking OFF legacy path: this single clip re-trains immediately
        target = st["retrain"]
        lang_code = (st.get("retrain_lang") or report.get("lang_code")
                     or dominant_lang_code(report.get("transcript", "")))
        rmeta = {"chat": chat_id, "dur": dur, "ref_text": report.get("transcript", ""),
                 "grade": report.get("grade"), "lang": lang_code,
                 "mode": report.get("mode", "clean"), "timing": report.get("timing")}
        store_trained_voice(chat_id, target, wav, dur,
                            ref_text=report.get("transcript", ""),
                            grade=report.get("grade"), lang_code=lang_code,
                            mode=report.get("mode", "clean"),
                            timing=report.get("timing"))
        update_setting(chat_id, collect=None, train_mode=None, retrain=None,
                       retrain_lang=None, last_voice=target, await_name=None)
        clear_pending()
        lang_note = (f" ({LANG_CODES.get(lang_code, lang_code)} variant)"
                     if lang_code and lang_code != "en" else "")
        send(chat_id, f"✅ `/{target}` re-trained from this clip ({dur} s){lang_note}. Preview:")
        if caption and caption.strip():
            clone_speech(chat_id, caption.strip(), wav, voice_name=target,
                         ref_text=report.get("transcript", ""), voice_meta=rmeta)
        else:
            preview_voice(chat_id, target, wav,
                          ref_text=report.get("transcript", ""), voice_meta=rmeta)
        return

    if caption and caption.strip():
        send(chat_id, "🎙 cloning your caption…")
        do_clone(chat_id, caption)
        ask_what_next(chat_id, dur, cloned=True, count=count)
    else:
        ask_what_next(chat_id, dur, count=count)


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
    meta, wav, label, ref_text = resolve_voice(chat_id, voice_name,
                                               text="\n".join(lines))
    if wav is None:
        send(chat_id, "🎤 No voice to batch with — send a voice note first or name one.")
        return
    send(chat_id, f"📦 Batch-cloning {len(lines)} line(s)… this can take a few minutes. "
                  "You'll get one zip file.")
    params = effective_params(chat_id, label, meta)
    if "gap" not in params:
        pause_pct = float(((meta or {}).get("timing") or {}).get("pause_pct", 20) or 20)
        params["gap"] = 0.28 if pause_pct >= 35 else 0.10 if pause_pct <= 12 else 0.18
    prons = effective_pronunciations(chat_id, label)
    with tempfile.TemporaryDirectory() as td:
        zip_path = os.path.join(td, "voice_notes.zip")
        with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
            for i, line in enumerate(lines, 1):
                out = synthesize(line[:2000], wav, ref_text=ref_text, params=params,
                                 pronunciations=prons)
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
    [{"text": "🪔 Hindi", "callback_data": "vc_script_hi"},
     {"text": "🇮🇳 Hinglish", "callback_data": "vc_script_hinglish"}],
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
    entries = voice_entries(chat_id)
    if not entries:
        send(chat_id, "📭 No named voices yet.\nSend a voice note, tap 💾, or /save <name>.")
        return
    by_name = {}
    for e in entries:
        by_name.setdefault(e["name"], []).append(e)
    lines = ["🎙 *Your voices*", ""]
    for name in sorted(by_name):
        group = by_name[name]
        main = next((e for e in group if not e["lang"]), group[0])
        try:
            age = time.strftime("%b %d", time.localtime(main["ts"]))
        except Exception:
            age = "?"
        variants = [e["lang"] for e in group if e["lang"]]
        suffix = f" · also: {', '.join(variants)}" if variants else ""
        lines.append(f"/{name} — {main['dur']} s · saved {age}{suffix}\n"
                     f"   use: /{name} <text>")
    send(chat_id, "\n".join(lines))


def cmd_forget(chat_id, arg):
    tokens = (arg or "").strip().lower().split()
    if tokens and tokens[0] == "all":
        entries = voice_entries(chat_id)
        for e in entries:
            delete_voice(e["name"], e["lang"])
        clear_pending()
        update_setting(chat_id, await_name=None, retrain=None, retrain_lang=None,
                       last_voice=None, last_text=None, last_clone=None,
                       expected_text=None)
        send(chat_id, f"🗑 Wiped {len(entries)} saved voice file(s) + staged voice. "
                      "History kept (/history).")
        return
    if tokens:
        name = valid_name(tokens[0])
        lang = parse_lang_token(tokens[1]) if len(tokens) > 1 else None
        if len(tokens) > 1 and (not lang or lang == "auto"):
            send(chat_id, "❌ Unknown language — /forget <name> <hi|te|en…> deletes one variant.")
            return
        if not name:
            send(chat_id, f"❌ No voice `/{tokens[0]}`.")
            return
        if lang:
            if delete_voice(name, lang):
                send(chat_id, f"🗑 `/{name}` ({LANG_CODES.get(lang, lang)} variant) deleted.")
            else:
                send(chat_id, f"❌ No `/{name}` {LANG_CODES.get(lang, lang)} variant.")
            return
        n = 0
        for e in voice_entries(chat_id):
            if e["name"] == name and delete_voice(name, e["lang"]):
                n += 1
        send(chat_id, f"🗑 `/{name}` deleted ({n} file(s))." if n else f"❌ No voice `/{name}`.")
        return
    clear_pending()
    update_setting(chat_id, await_name=None)
    send(chat_id, "🗑 Staged voice cleared. Named voices untouched "
                  "(/forget <name> · /forget <name> <lang> · /forget all).")


def cmd_rename(chat_id, arg):
    parts = (arg or "").split()
    if len(parts) != 2:
        send(chat_id, "Usage: /rename <old> <new>")
        return
    old, new = valid_name(parts[0]), valid_name(parts[1])
    if not new:
        send(chat_id, "❌ New name invalid (2–20 chars, letters/digits/_, no command clash).")
        return
    entries = [e for e in voice_entries(chat_id) if e["name"] == old] if old else []
    if not entries:
        send(chat_id, f"❌ No voice `/{parts[0]}`.")
        return
    if voice_entries(chat_id) and any(e["name"] == new for e in voice_entries(chat_id)):
        send(chat_id, f"❌ `/{new}` exists — /delete it first or /retrain it.")
        return
    for e in entries:
        meta, wav = load_voice(old, e["lang"])
        if wav is not None:
            save_voice(new, wav, meta, lang=e["lang"])
        delete_voice(old, e["lang"])
    st = chat_settings(chat_id)
    kw = {}
    if st.get("last_voice") == old:
        kw["last_voice"] = new
    best = dict(st.get("best") or {})
    if old in best:
        best[new] = best.pop(old)
        kw["best"] = best
    pv = dict(st.get("pronounce_voice") or {})
    if old in pv:
        pv[new] = pv.pop(old)
        kw["pronounce_voice"] = pv
    if kw:
        update_setting(chat_id, **kw)
    send(chat_id, f"✅ Renamed to `/{new}` ({len(entries)} file(s), language variants kept).")


def cmd_status(chat_id):
    meta, _ = load_pending()
    lines = []
    if meta:
        left = int(PENDING_TTL_SECS - (time.time() - float(meta.get("ts", 0))))
        lines.append(f"🎙 Staged voice: {meta.get('dur', '?')} s composite "
                     f"from {meta.get('_count', 1)} clip(s) ({max(left, 0) // 3600}h left)"
                     + (f" · grade {meta['grade']}" if meta.get("grade") else ""))
    else:
        lines.append("🎙 Staged voice: none — send a voice note")
    vs = list_voices(chat_id)
    lines.append(f"📚 Named voices: {len(vs)}"
                 + (f" ({', '.join('/' + n for n, _, _ in vs[:8])})" if vs else ""))
    _stack_on = bool(chat_settings(chat_id).get("stack_on"))
    lines.append(f"🧩 Stacking: {'ON' if _stack_on else 'OFF'} "
                 f"(/stackmode {'off' if _stack_on else 'on'})")
    _queued = len(list_jobs(chat_id))
    if _queued:
        lines.append(f"⏳ Queued clones: {_queued} (auto-retrying — /jobs)")
    st = chat_settings(chat_id)
    if st.get("last_voice"):
        lines.append(f"🔁 Last used: /{st['last_voice']}")
    lines.append(f"⚙️ speed {st.get('speed', 1.0)}x · quality {st.get('quality', 'balanced')}"
                 + (f" · lang {LANG_CODES.get(st.get('lang') or '', st.get('lang'))}" if st.get("lang") else " · lang auto")
                 + (f" · style “{st['style']}”" if st.get("style") else "")
                 + (f" · autofix {'on' if st.get('autofix') else 'off'}")
                 + (" · 🌍 autotranslate ON" if st.get("autotranslate") else ""))
    send(chat_id, "\n".join(lines))


def cmd_transcript(chat_id, arg):
    text = (arg or "").strip()
    if not text:
        send(chat_id, "Usage: /transcript <exact words spoken in the staged voice clip>")
        return
    clips = load_pending_pool(chat_id)
    if clips:
        latest = clips[-1]
        save_clip("pending", latest["wav"],
                  dict(latest["meta"], ref_text=text), cid=latest["id"])
        send(chat_id, f"📝 Transcript updated for the latest staged clip "
                      f"({len(clips)} stacked) — future clones use it.")
        return
    last = chat_settings(chat_id).get("last_voice")
    if last:
        entries = [e for e in voice_entries(chat_id) if e["name"] == last]
        entries.sort(key=lambda e: 0 if not e["lang"] else 1)   # default variant first
        for e in entries:
            meta, wav = load_voice(last, e["lang"])
            if wav is not None and meta.get("chat") == chat_id:
                save_voice(last, wav, dict(meta, ref_text=text), lang=e["lang"])
                send(chat_id, f"📝 Transcript updated for `/{last}`"
                              + (f" ({LANG_CODES.get(e['lang'], e['lang'])} variant)"
                                 if e["lang"] else "") + ".")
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


def cmd_lang(chat_id, arg):
    a = (arg or "").strip()
    if not a:
        cur = chat_settings(chat_id).get("lang")
        send(chat_id, f"🌍 Language: {LANG_CODES.get(cur, cur) if cur else 'Auto (per message)'}"
                      " · /lang hi|en|te|ta|kn|ml|bn|gu|mr|pa|ur|auto")
        return
    code = parse_lang_token(a)
    if not code:
        send(chat_id, "❌ Unknown language. Codes: hi en te ta kn ml bn gu mr pa ur "
                      "es fr de zh ja ko — or full names like Hindi, Telugu.")
        return
    if code == "auto":
        update_setting(chat_id, lang=None)
        send(chat_id, "🌍 Language: Auto — detected from each message's script.")
    else:
        update_setting(chat_id, lang=code)
        send(chat_id, f"🌍 Language locked to {LANG_CODES[code]} for your clones "
                      "(/lang auto to release).")


def cmd_autotranslate(chat_id, arg):
    a = (arg or "").strip()
    st = chat_settings(chat_id)
    if not a:
        cur = LANG_CODES.get(st.get("lang") or "", st.get("lang")) if st.get("lang") else "not set"
        send(chat_id, f"🌍 Autotranslate: {'ON' if st.get('autotranslate') else 'OFF'} "
                      f"(target: {cur})\n/autotranslate on|off — needs /lang <code> first, "
                      "or /autotranslate hi to set both. One-off: /to hi <text>")
        return
    code = parse_lang_token(a)
    if code and code not in ("auto", "on", "off"):
        update_setting(chat_id, lang=code, autotranslate=True)
        send(chat_id, f"🌍 Autotranslate ON — texts in other languages are translated to "
                      f"{LANG_CODES.get(code, code)} before speaking. /autotranslate off stops it.")
        return
    if a.lower() == "on":
        if not st.get("lang"):
            send(chat_id, "🌍 Set the target first: /lang hi (then /autotranslate on), "
                          "or just /autotranslate hi.")
            return
        update_setting(chat_id, autotranslate=True)
        send(chat_id, f"🌍 Autotranslate ON → {LANG_CODES.get(st['lang'], st['lang'])}.")
        return
    if a.lower() == "off":
        update_setting(chat_id, autotranslate=False)
        send(chat_id, "🌍 Autotranslate OFF — texts are spoken as written. "
                      "(Your /lang lock, if set, still applies — /lang auto releases it.)")
        return
    send(chat_id, "Usage: /autotranslate on|off|<langcode> — e.g. /autotranslate hi")


def cmd_pronounce(chat_id, arg):
    a = (arg or "").strip()
    st = chat_settings(chat_id)
    if not a:
        lines = ["🗣 *Pronunciations* (your way of saying words)", ""]
        glob = st.get("pronunciations") or {}
        lines.append("Global: " + (", ".join(f"{k} = {v}" for k, v in sorted(glob.items())) or "(none)"))
        for voice, d in sorted((st.get("pronounce_voice") or {}).items()):
            if d:
                lines.append(f"/{voice}: " + ", ".join(f"{k} = {v}" for k, v in sorted(d.items())))
        lines.append("\nAdd: /pronounce schedule=sked-jool · per voice: "
                     "/pronounce voice1.schedule=sked-jool · remove: /pronounce schedule=")
        send(chat_id, "\n".join(lines))
        return
    if "=" in a:
        left, resp = a.split("=", 1)
        left, resp = left.strip(), resp.strip()
    else:
        parts = a.split(None, 1)
        if len(parts) < 2:
            send(chat_id, "Usage: /pronounce word=respelling (e.g. /pronounce schedule=sked-jool)")
            return
        left, resp = parts[0].strip(), parts[1].strip()
    voice = None
    word = left
    if ":" in left or "." in left:
        sep = ":" if ":" in left else "."
        vpart, _, wpart = left.partition(sep)
        v = valid_name(vpart)
        if v and wpart:
            voice, word = v, wpart
        elif ":" in left:
            send(chat_id, "❌ Unknown voice in /pronounce — check /voices.")
            return
    word = word.strip().lower()
    if not re.match(r"^[a-z][a-z0-9'\-]*$", word) or len(resp) > 40:
        send(chat_id, "❌ Word must be one word (letters/-/' only), respelling short.")
        return
    if voice:
        all_pv = dict(st.get("pronounce_voice") or {})
        d = dict(all_pv.get(voice) or {})
        if resp:
            d[word] = resp
        else:
            d.pop(word, None)
        all_pv[voice] = d
        update_setting(chat_id, pronounce_voice=all_pv)
        where = f"for /{voice}"
    else:
        d = dict(st.get("pronunciations") or {})
        if resp:
            d[word] = resp
        else:
            d.pop(word, None)
        update_setting(chat_id, pronunciations=d)
        where = "globally"
    if resp:
        send(chat_id, f"🗣 Pronunciation saved {where}: *{word}* → “{resp}”. "
                      f"Future clones of {'that voice' if voice else 'all voices'} use it.")
    else:
        send(chat_id, f"🗣 Pronunciation removed {where}: *{word}*.")


def cmd_mode(chat_id, arg):
    tokens = (arg or "").strip().lower().split()
    st = chat_settings(chat_id)
    if not tokens:
        last = st.get("last_voice")
        info = ""
        if last:
            for e in voice_entries(chat_id):
                if e["name"] == last and not e["lang"]:
                    info = (f" · /{last} trained in {e['meta'].get('mode', 'clean')} mode")
                    break
        send(chat_id, f"🎛 Training mode for your NEXT voice note: {st.get('train_mode') or 'clean'}"
                      f"{info}\n/mode clean = clearest speech · /mode faithful = natural timing\n"
                      "/mode <voice> faithful = re-train that voice faithfully on your next note")
        return
    if len(tokens) == 1 and tokens[0] in ("clean", "faithful"):
        update_setting(chat_id, train_mode=tokens[0])
        send(chat_id, f"🎛 Next voice note will train in *{tokens[0]}* mode "
                      f"({'natural pauses/pace kept' if tokens[0] == 'faithful' else 'clearest speech selected'}).")
        return
    if len(tokens) == 2 and tokens[1] in ("clean", "faithful") and valid_name(tokens[0]):
        if stacking_on(chat_id):
            update_setting(chat_id, train_mode=tokens[1],
                           collect={"pool": pool_key_for(valid_name(tokens[0])),
                                    "name": valid_name(tokens[0]), "lang": None,
                                    "action": "retrain", "clip_ids": []},
                           retrain=None, retrain_lang=None, await_name=None)
            send(chat_id, f"🧩 Stacking re-train for `/{tokens[0]}` in "
                          f"*{tokens[1]}* mode: send voice note(s), then /done.")
        else:
            update_setting(chat_id, train_mode=tokens[1], retrain=valid_name(tokens[0]),
                           retrain_lang=None, collect=None, await_name=None)
            send(chat_id, f"🎙 Send a new voice note now to re-train `/{tokens[0]}` in "
                          f"*{tokens[1]}* mode from that single clip "
                          f"(stacking OFF — /stackmode on to stack many).")
        return
    if len(tokens) == 1 and valid_name(tokens[0]):
        entries = [e for e in voice_entries(chat_id) if e["name"] == tokens[0]]
        if not entries:
            send(chat_id, f"❌ No voice `/{tokens[0]}`.")
            return
        e = next((x for x in entries if not x["lang"]), entries[0])
        meta = e["meta"]
        t = meta.get("timing") or {}
        lines = [f"🎛 `/{tokens[0]}` profile:",
                 f"• mode: {meta.get('mode', 'clean')}",
                 f"• language: {LANG_CODES.get(meta.get('lang') or '', meta.get('lang')) or 'auto'}"]
        if t.get("words"):
            lines.append(f"• pace: {t['wps']} words/s · pauses {t.get('pause_pct', '?')}%")
        variants = [x["lang"] for x in entries if x["lang"]]
        if variants:
            lines.append(f"• language variants: {', '.join(variants)}")
        send(chat_id, "\n".join(lines))
        return
    send(chat_id, "Usage: /mode clean|faithful · /mode <voice> · /mode <voice> clean|faithful")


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
            coll = _active_collect(chat_id)
            if coll.get("name"):
                finish_collection(chat_id)
            else:
                _, wav = load_pending()
                if wav is None:
                    send(chat_id, "⌛ That staged voice expired — send a new voice note.")
                    return
                update_setting(chat_id, await_name=True)
                send(chat_id, "✏️ Send the voice name now, just the name — e.g. `voice1` or `rahul`. "
                              "You'll use it as /<name> <text>.")
        elif data == "vc_keep_auto":
            coll = _active_collect(chat_id)
            if coll.get("name"):
                finish_collection(chat_id)
            else:
                name = chat_settings(chat_id).get("suggest_name") or next_suggested_name(chat_id)
                save_named(chat_id, name)
        elif data == "vc_another" and not stacking_on(chat_id):
            send(chat_id, "🧩 Stacking is OFF — turn it on with /stackmode on "
                          "to stack multiple clips into one voice.")
        elif data == "vc_another":
            coll = _active_collect(chat_id)
            if not coll:
                clips = load_pending_pool(chat_id)
                coll = {"pool": "pending", "name": None, "lang": None,
                        "action": "pending",
                        "clip_ids": [c["id"] for c in clips]}
                update_setting(chat_id, collect=coll)
            target = f"`/{coll['name']}`" if coll.get("name") else "the staged voice"
            send(chat_id, f"🧩 Stacking for {target} — send another clip "
                          "(voice note or audio file). Tap ✅ Done or /done when finished.")
        elif data == "vc_done":
            finish_collection(chat_id)
        elif data == "vc_discard":
            coll = _active_collect(chat_id)
            pool = coll.get("pool") or "pending"
            if pool == "pending":
                clear_pending()
            else:
                for cid in coll.get("clip_ids") or []:
                    delete_clip(pool, cid)
            update_setting(chat_id, collect=None, await_name=None, train_mode=None,
                           retrain=None, retrain_lang=None)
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
            meta, wav, label, ref_text = resolve_voice(chat_id, vname,
                                                      text=lc.get("text", ""))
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
                         ref_text=ref_text, params_override=override, voice_meta=meta)
    except Exception as e:
        log.exception("callback error")
        send(chat_id, f"⚠️ {err_text(e)}")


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
            send(chat_id, f"⚠️ Error: {err_text(e)}")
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
            send(chat_id, f"⚠️ {err_text(e)}")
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
                p = arg.split()
                save_named(chat_id, p[0] if p else "", p[1] if len(p) > 1 else None)
            elif cmd == "/retrain":
                p = arg.split()
                nm = valid_name(p[0]) if p else None
                if not nm:
                    send(chat_id, "Usage: /retrain <name> [lang] [faithful|clean] — then send the new voice note.")
                else:
                    kw = {"await_name": None, "retrain": None, "retrain_lang": None,
                          "collect": None}
                    notes, lang_code, mode_tok = [], None, None
                    for tok in p[1:]:
                        low = tok.lower()
                        if low in ("faithful", "clean"):
                            mode_tok = low
                            notes.append(low + " mode")
                        else:
                            code = parse_lang_token(low)
                            if code and code != "auto":
                                lang_code = code
                                notes.append(LANG_CODES.get(code, code) + " variant")
                            else:
                                send(chat_id, f"❌ Unknown token `{tok}` — language codes "
                                               "hi|te|ta|en… or faithful|clean.")
                                return
                    if stacking_on(chat_id):
                        kw["collect"] = {"pool": pool_key_for(nm, lang_code), "name": nm,
                                         "lang": lang_code, "action": "retrain",
                                         "clip_ids": []}
                        if mode_tok:
                            kw["train_mode"] = mode_tok
                        update_setting(chat_id, **kw)
                        extra = f" ({', '.join(notes)})" if notes else ""
                        send(chat_id, f"🧩 Stacking re-train for `/{nm}`{extra}: send one or "
                                      f"more voice notes, then /done. /script for a text to read.")
                    else:
                        kw["retrain"] = nm
                        kw["retrain_lang"] = lang_code
                        if mode_tok:
                            kw["train_mode"] = mode_tok
                        update_setting(chat_id, **kw)
                        extra = f" ({', '.join(notes)})" if notes else ""
                        send(chat_id, f"🎙 Send a new voice note now to re-train `/{nm}`{extra} "
                                      f"from that single clip (stacking is OFF — /stackmode on "
                                      f"to stack many clips). /script for a text to read.")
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
            elif cmd == "/jobs":
                cmd_jobs(chat_id)
            elif cmd == "/canceljob":
                cmd_canceljob(chat_id, arg)
            elif cmd == "/clearjobs":
                cmd_clearjobs(chat_id)
            elif cmd == "/fallback":
                cmd_fallback(chat_id, arg)
            elif cmd == "/lang":
                cmd_lang(chat_id, arg)
            elif cmd == "/pronounce":
                cmd_pronounce(chat_id, arg)
            elif cmd == "/mode":
                cmd_mode(chat_id, arg)
            elif cmd in ("/stack", "/collect"):
                cmd_stack(chat_id, arg)
            elif cmd == "/add":
                cmd_stack(chat_id, arg, add_only=True)
            elif cmd == "/done":
                finish_collection(chat_id)
            elif cmd == "/cancelstack":
                cmd_cancel_stack(chat_id)
            elif cmd == "/pool":
                cmd_pool(chat_id, arg)
            elif cmd in ("/stackmode", "/stacking"):
                cmd_stackmode(chat_id, arg)
            elif cmd == "/restart":
                cmd_restart(chat_id)
            elif cmd == "/to":
                p = arg.split(None, 1)
                code = parse_lang_token(p[0]) if p else None
                if len(p) < 2 or not code or code == "auto":
                    send(chat_id, "Usage: /to <lang> <text> — e.g. /to hi Hello, how are you? "
                                  "(translates to Hindi, then clones it in Hindi)")
                else:
                    do_clone(chat_id, p[1], translate_to=code)
            elif cmd == "/autotranslate":
                cmd_autotranslate(chat_id, arg)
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
            send(chat_id, f"⚠️ {err_text(e)}")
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
        send(chat_id, f"⚠️ {err_text(e)}")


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
            maybe_process_queue()
        except Exception as e:
            log.warning("queue process check failed: %s", e)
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
