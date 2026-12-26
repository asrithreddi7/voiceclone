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
import hashlib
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
from datetime import datetime, timedelta, timezone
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
CACHE_DIR = os.path.join(STATE_DIR, "cache")   # sealed clone-result cache (hash-keyed)
TRASH_DIR = os.path.join(STATE_DIR, "trash")   # soft-delete undo bin (7-day retention)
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
VERSION = "9.0.0"

AI_URL = "https://text.pollinations.ai/openai"

RESERVED = {"start", "help", "clone", "say", "sayas", "polish", "autofix",
            "forget", "status", "doctor", "transcript", "script", "scripts",
            "samples", "practice", "voices", "library", "list", "save", "use",
            "delete", "remove", "rename", "retrain", "speed", "style",
            "quality", "repeat", "history", "redo", "batch", "lang",
            "pronounce", "mode", "to", "autotranslate", "stack", "collect",
            "add", "done", "cancelstack", "pool", "stackmode", "stacking",
            "restart", "jobs", "canceljob", "clearjobs", "fallback", "styles",
            "settings", "test", "audiobook", "narrate", "schedule",
            "schedules", "cancelschedule", "storage", "gpu", "engine", "ai",
            "chatmode", "coach", "costconfirm", "export", "import", "backup",
            "restore", "fromlink", "activity", "onboard", "wizard", "dub",
            "transcribe", "report", "autobackup", "whatsnew", "relang"}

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
             "kelambi", "vandhen", "poren", "varen", "vanakkam", "idhu",
             "adhu", "naanu", "naan", "neenga", "innaiku", "naalai",
             "kaalai", "maalai", "iruku", "irukku", "sollu", "paaru",
             "veedu", "saapadu", "thanni", "epidi", "rompa"}
_TELUGLISH = {"enti", "ela", "ante", "nenu", "meeru", "unnaru", "undi",
              "unda", "chestunna", "chesanu", "ekkada", "ivvala", "baaga",
              "chala", "ippudu", "appudu", "undali", "kadhu", "avunu",
              "telusu", "cheppu", "elaa", "unnava", "unna", "namaskaram",
              "bagundi", "bagundhi", "meeku", "naku", "adin", "manchi",
              "konchem", "vastunna", "potunna", "matladutunna"}

# Roman Tamil -> Tamil script / Roman Telugu -> Telugu script (common words;
# English loanwords deliberately absent, same rationale as Hinglish).
_TANGLISH_NATIVE = {
    "vanakkam": "வணக்கம்", "naan": "நான்", "naanu": "நான்", "nee": "நீ",
    "neenga": "நீங்கள்", "idhu": "இது", "adhu": "அது", "enna": "என்ன",
    "eppa": "எப்ப", "eppo": "எப்போ", "epdi": "எப்படி", "epidi": "எப்படி",
    "enga": "எங்கே", "inga": "இங்கே", "anga": "அங்கே", "ipdi": "இப்படி",
    "apdi": "அப்படி", "evlo": "எவ்வளவு", "konjam": "கொஞ்சம்",
    "romba": "ரொம்ப", "rompa": "ரொம்ப", "nalla": "நல்ல", "periya": "பெரிய",
    "chinna": "சின்ன", "pudhu": "புது", "pazhaya": "பழைய",
    "innaiku": "இன்னைக்கு", "naalai": "நாளை", "naalaikku": "நாளைக்கு",
    "nethu": "நேத்து", "kaalai": "காலை", "maalai": "மாலை",
    "raathiri": "ராத்திரி", "veedu": "வீடு", "kadai": "கடை",
    "saapadu": "சாப்பாடு", "thanni": "தண்ணி", "veedu": "வீடு",
    "kaalam": "காலம்", "varusham": "வருஷம்", "maasam": "மாசம்",
    "vaaram": "வாரம்", "naal": "நாள்", "neram": "நேரம்", "mani": "மணி",
    "kaasu": "காசு", "panam": "பணம்", "velai": "வேலை",
    "irukken": "இருக்கேன்", "irukka": "இருக்கா", "iruku": "இருக்கு",
    "irukku": "இருக்கு", "poren": "போறேன்", "varen": "வரேன்",
    "seiren": "செய்றேன்", "panren": "பண்றேன்", "sollu": "சொல்லு",
    "kelu": "கேளு", "paaru": "பாரு", "saapten": "சாப்பிட்டேன்",
    "sapten": "சாப்டேன்", "vandhen": "வந்தேன்", "ponen": "போனேன்",
    "mudiyum": "முடியும்", "mudiyathu": "முடியாது", "theriyum": "தெரியும்",
    "theriyathu": "தெரியாது", "illai": "இல்லை", "illa": "இல்ல",
    "aama": "ஆமா", "sari": "சரி", "ponga": "போங்க", "vaanga": "வாங்க",
    "da": "டா", "di": "டி",
    "onnu": "ஒன்று", "rendu": "இரண்டு", "moonu": "மூன்று",
    "naalu": "நான்கு", "anju": "ஐந்து", "aaru": "ஆறு", "ezhu": "ஏழு",
    "ettu": "எட்டு", "onbadhu": "ஒன்பது", "pathu": "பத்து",
}
_TELUGLISH_NATIVE = {
    "namaskaram": "నమస్కారం", "nenu": "నేను", "meeru": "మీరు",
    "manam": "మనం", "memu": "మేము", "athanu": "అతను", "ame": "ఆమె",
    "adi": "అది", "idi": "ఇది", "nenu": "నేను", "nuvvu": "నువ్వు",
    "naku": "నాకు", "niku": "నీకు", "maku": "మాకు", "meeku": "మీకు",
    "enti": "ఏంటి", "ela": "ఎలా", "elaa": "ఎలా", "ekkada": "ఎక్కడ",
    "ikkada": "ఇక్కడ", "akkada": "అక్కడ", "ippudu": "ఇప్పుడు",
    "appudu": "అప్పుడు", "eppudu": "ఎప్పుడు", "roju": "రోజు",
    "udayam": "ఉదయం", "sayantram": "సాయంత్రం", "raatri": "రాత్రి",
    "repu": "రేపు", "ninna": "నిన్న", "chala": "చాలా", "baaga": "బాగా",
    "konchem": "కొంచెం", "manchi": "మంచి", "pedda": "పెద్ద",
    "chinna": "చిన్న", "kotha": "కొత్త", "patha": "పాత",
    "illu": "ఇల్లు", "pani": "పని", "dabbu": "డబ్బు", "dabbulu": "డబ్బులు",
    "undi": "ఉంది", "unnadu": "ఉన్నాడు", "unnadi": "ఉన్నది",
    "unnaru": "ఉన్నారు", "unnanu": "ఉన్నాను", "unnava": "ఉన్నావా",
    "undali": "ఉండాలి", "kadhu": "కాదు", "avunu": "అవును",
    "cheppu": "చెప్పు", "cheppandi": "చెప్పండి", "chudu": "చూడు",
    "chudandi": "చూడండి", "chusa": "చూసా", "vintunna": "వింటున్నా",
    "matladutunna": "మాట్లాడుతున్నా", "chestunna": "చేస్తున్నా",
    "chesanu": "చేశాను", "chestaru": "చేస్తారు", "vastunna": "వస్తున్నా",
    "potunna": "పోతున్నా", "thintunna": "తింటున్నా",
    "kudustunna": "తాగుతున్నా", "kavali": "కావాలి", "telusu": "తెలుసు",
    "teliyadhu": "తెలియదు", "ardham": "అర్థం", "bagundi": "బాగుంది",
    "bagundhi": "బాగుంది",
    "okati": "ఒకటి", "rendu": "రెండు", "moodhu": "మూడు",
    "naalugu": "నాలుగు", "aidhu": "ఐదు", "aaru": "ఆరు",
    "edu": "ఏడు", "enimidi": "ఎనిమిది", "thomdi": "తొమ్మిది",
    "padhi": "పది",
}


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
• `/coach on` — daily practice script + streak 🔥 (grades your recordings)
• `/fromlink <url>` — train from a video/audio link (your own/licensed
  content only — consent button first)
• `/onboard` — the guided 4-step setup wizard (auto-starts for new users)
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
• `/ai <question>` — small built-in assistant · `/chatmode on` — plain
  sentences like "rahul voice me whisper karke happy birthday bolo" just work
• `/engine auto|gpu|cpu` — pick GPU Space, CPU workflow, or automatic ·
  `/gpu` — live engine status (queue, last attempt, fallback state)
• `/costconfirm on|off` — big clones ask ✅ before spending GPU quota
• `/ai <question>` — small built-in assistant · `/chatmode on` — plain
  sentences like "rahul voice me whisper karke happy birthday bolo" just work
• `/engine auto|gpu|cpu` — GPU Space, CPU workflow, or automatic ·
  `/gpu` — live engine status (queue, last attempt, fallbacks)
• `/costconfirm on|off` — ask ✅ before quota-heavy clones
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
• `/gpu` — engine status: Space reachable/queue, last attempt, CPU fallback
• `/engine auto|gpu|cpu` — pick GPU Space, CPU workflow, or automatic
• `/ai <question>` — small built-in assistant · `/chatmode on` — plain
  sentences like "rahul voice me whisper karke happy birthday bolo"
• `/coach on` — daily practice script + streak (grade your recordings)
• `/export <voice>` / `/import` — sealed voice bundle out/in ·
  `/backup` + `/restore` — full sealed-state backup out/in
• `/costconfirm on|off` — ask before big quota-spending clones
• `/export <voice>` + `/import` — sealed voice bundle out/in ·
  `/backup` + send zip with `/restore` — full sealed-state backup out/in
• `/activity` — recent bot actions (you + AI) audit log
• `/dub` — caption a video/audio file: choose VIDEO or AUDIO output +
  tap WHICH SPEAKER to replace — that speaker is muted and re-spoken in
  your saved voice at Whisper's exact timings; everyone else stays original
• `/transcribe` — caption/reply any audio/video/link: transcript
  (+ `summary` / `translate <code>` options)
• `/report` — weekly stats (or `/report on` for Mondays 9am IST) ·
  `/autobackup on` — sealed backup zip weekly · `/whatsnew` — changelog
• `/relang <code>` — re-listen to your latest clip in that language
• `/jobs` — clones waiting for engine quota (auto-retry) ·
  `/canceljob <id>` cancels one
• `/history` then `/redo <n>` — repeat an old clone · `/repeat` — last one again
• `/batch` — caption a .txt file: get a zip of voice notes back
• `/audiobook` — caption a .txt file: one MP3, resumes if interrupted
• `/narrate` — caption a .txt script: narration.wav + lines.json zip
  (video-pipeline timings: lead/gap/outro)
• `/schedule daily 9:00 voice1 <text>` — timed clones (IST);
  `/schedules` lists · `/cancelschedule <id>` cancels
• `/settings` — tap toggles for stacking/autofix/autotranslate/quality/
  fallback · `/styles` — one-tap delivery styles ·
  `/test <voice>` — A/B quality test, tap the winner to save its settings
• `/stackmode on|off` — stacking toggle (see section 1)
• `/restart` — restart the bot process (fresh slice, settings kept)
• `/storage` — live usage: voices, pools, queue, cache sizes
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
    """Send text; returns first message_id (for progress edits) or None."""
    text = str(text) if text else "(empty)"
    for i in range(0, len(text), 4000):
        body = {"chat_id": chat_id, "text": text[i:i + 4000],
                "parse_mode": "Markdown", "disable_web_page_preview": True}
        if markup and i == 0:
            body["reply_markup"] = markup
        try:
            r = requests.post(f"{API}/sendMessage", json=body, timeout=60)
            if i == 0:
                try:
                    return r.json().get("result", {}).get("message_id")
                except Exception:
                    return None
        except Exception as e:
            log.warning("send failed: %s", err_text(e))
            return None
    return None


def send_voice(chat_id, ogg_path, feedback=False, caption=None, markup=None):
    data = {"chat_id": chat_id}
    if markup is not None:
        data["reply_markup"] = json.dumps(markup)
    elif feedback:
        data["reply_markup"] = json.dumps(FEEDBACK_MARKUP)
    if caption:
        data["caption"] = caption[:1024]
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
                "noise_db": -80.0, "snr_db": 0.0, "zcr_median": 0.0}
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
    # crude pitch proxy: median zero-crossing rate over speech windows.
    # Used only to warn when a stacked clip sounds like a different speaker.
    win = max(1, int(sr * 0.1))
    zcrs = []
    for wi, d in enumerate(dbs):
        if d <= thresh:
            continue
        seg = samples[wi * win:(wi + 1) * win]
        if len(seg) > 1:
            crossings = sum(1 for a, b in zip(seg, seg[1:]) if (a < 0) != (b < 0))
            zcrs.append(crossings / (2 * len(seg)) * sr)
    zcr_median = round(_pct(sorted(zcrs), 0.5), 1) if zcrs else 0.0
    return {
        "duration": round(len(samples) / sr, 1),
        "speech_secs": round(speech_secs, 1),
        "silence_pct": round(silence_pct, 1),
        "peak_db": round(20 * math.log10(peak / 32768.0) if peak else -80.0, 1),
        "rms_db": round(20 * math.log10(rms / 32768.0) if rms else -80.0, 1),
        "clip_pct": round(clip, 2),
        "noise_db": round(noise, 1),
        "snr_db": round(max(0.0, speech_db - noise), 1),
        "zcr_median": zcr_median,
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


_WHISPER = {"model": None}          # legacy base singleton (kept for compat)
_WHISPER_MODELS = {}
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


def _whisper_model(size="base"):
    with _WHISPER_LOCK:
        if size not in _WHISPER_MODELS:
            from faster_whisper import WhisperModel
            _WHISPER_MODELS[size] = WhisperModel(size, device="cpu", compute_type="int8")
            if size == "base":
                _WHISPER["model"] = _WHISPER_MODELS[size]
        return _WHISPER_MODELS[size]


def _arr16(wav_bytes):
    """Decoded 16 kHz float32 waveform for Whisper (stdlib wave + numpy), or None."""
    import numpy as np
    samples, params = _samples(wav_bytes)
    if samples is None or not len(samples):
        return None
    arr = np.asarray(samples, dtype=np.float32) / 32768.0
    sr = params.framerate
    if sr != 16000:
        n_out = max(1, int(len(arr) * 16000 / sr))
        arr = np.interp(np.linspace(0, len(arr) - 1, n_out),
                        np.arange(len(arr)), arr).astype(np.float32)
    return arr


def transcribe_audio_full(wav_bytes, hint_code=None, force_code=None, model_size="base"):
    """One Whisper pass -> {text, language, probability}.

    Feeds the model a decoded 16 kHz float waveform (stdlib wave + numpy)
    instead of a file path, avoiding faster-whisper's PyAV decode path,
    which breaks across PyAV versions. A forced/hinted language that the
    model rejects falls back to auto detection. Failure -> empties.
    """
    empty = {"text": "", "language": None, "probability": None}
    try:
        arr = _arr16(wav_bytes)
        if arr is None:
            return empty
        model = _whisper_model(model_size)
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


def transcribe_segments(wav_bytes, hint_code=None, model_size="base"):
    """-> ([{start,end,text}], language_code) for dubbing timelines."""
    try:
        arr = _arr16(wav_bytes)
        if arr is None:
            return [], None
        model = _whisper_model(model_size)
        lang = hint_code if hint_code in LANG_CODES else None
        segs, info = model.transcribe(arr, beam_size=1, vad_filter=True, language=lang)
        out = [{"start": float(s.start), "end": float(s.end),
                "text": s.text.strip()} for s in segs if s.text.strip()]
        return out, getattr(info, "language", None)
    except Exception as e:
        log.warning("segment transcription unavailable: %s", err_text(e))
        return [], None


def _script_match(expected, heard):
    def words(t):
        return re.findall(r"[^\W_]+", (t or "").lower(), flags=re.UNICODE)
    a, b = words(expected), words(heard)
    if not a or not b:
        return None
    return round(SequenceMatcher(None, a, b).ratio() * 100)


def _script_diff(expected, heard):
    """Word-level diff vs a bot script: (missed_or_different, heard_instead)."""
    def words(t):
        return re.findall(r"[^\W_]+", (t or "").lower(), flags=re.UNICODE)
    a, b = words(expected), words(heard)
    if not a or not b:
        return [], []
    missing, extra = [], []
    for tag, i1, i2, j1, j2 in SequenceMatcher(None, a, b).get_opcodes():
        if tag in ("delete", "replace"):
            missing.extend(a[i1:i2])
        if tag in ("insert", "replace"):
            extra.extend(b[j1:j2])

    def _dedup(xs):
        out = []
        for x in xs:
            if x not in out:
                out.append(x)
        return out[:8]

    return _dedup(missing), _dedup(extra)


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
        # Heavy-model escalation: any doubt (no transcript, low confidence,
        # script/hint disagreement) -> re-listen with Whisper 'small'.
        uncertain = (not transcript or candidate is not None
                     or (w_prob is not None and w_prob < 0.75)
                     or (script_code and w_lang and script_code != w_lang))
        model_used = "base"
        if uncertain:
            esc_code = (candidate or hint_lang_code
                        or (script_code if script_code != "en" else None) or w_lang)
            if esc_code == "auto":
                esc_code = None
            res3 = transcribe_audio_full(selected, force_code=esc_code,
                                         model_size="small")
            if res3["text"] and (not transcript
                                 or len(res3["text"]) >= 0.6 * len(transcript)):
                transcript = res3["text"]
                w_lang, w_prob = res3.get("language"), res3.get("probability")
                script_code = dominant_lang_code(transcript)
                model_used = "small"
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
                  "transcript": transcript, "expected_text": expected_text,
                  "match": _script_match(expected_text, transcript) if expected_text else None,
                  "dur": round(dur, 1), "mode": mode, "timing": timing,
                  "lang_code": lang_code,
                  "whisper_lang": w_lang, "whisper_prob": w_prob,
                  "whisper_model": model_used, "uncertain": uncertain,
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


def _transliterate_map(text, mapping):
    t = _digits_to_words(text or "")

    def _rep(m):
        w = m.group(0)
        return mapping.get(w.lower(), w)

    return re.sub(r"[A-Za-z']+", _rep, t)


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
                ref_text="", language="Auto", retries=3, duration=None):
    """12-input studio contract — must match voicestudio-space/app.py + voice.py."""
    auth = {"Authorization": "Bearer " + HF_TOKEN} if HF_TOKEN else {}
    last = None
    steps_eff = int(steps)
    stepped_down = False
    for attempt in range(retries):
        body = json.dumps({"data": [text, language or "Auto", fd, ref_text or "", instruct or "",
                                    steps_eff, float(guidance), True, float(speed),
                                    (float(duration) if duration else None), True, True]}).encode()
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
                         record=True, voice_meta=meta.get("voice_meta") or None,
                         actor="queue")
        except Exception as e:
            attempts = int(meta.get("attempts") or 0) + 1
            if _is_quota_error(e):
                # quota errors never expire the job — backoff 5m..60m, retry forever
                delay = min(3600, 300 * (2 ** max(0, attempts - 1)))
                _reschedule_job(jid, meta, wav, attempts, delay, e)
                _record_engine(chat_id, False, "quota")
                log.info("job %s quota-busy, retry in %ss (attempt %s)",
                         jid[-6:], delay, attempts)
                if _engine_mode(chat_id) != "gpu":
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
        ok = r.status_code in (200, 204)
        if ok:
            try:
                _meta, _wav = _unpack(load_blob(_job_path(jid)))
                if _wav is not None:
                    _meta = dict(_meta, cpu_dispatched_ts=time.time())
                    save_blob(_job_path(jid), _pack(_meta, _wav))
            except Exception:
                pass
        return ok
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
    rows = [[{"text": f"🖥 CPU now {j['_id'][-6:]}", "callback_data": f"vc_cpujob_{j['_id']}"},
             {"text": "🗑 Cancel", "callback_data": f"vc_jobcancel_{j['_id']}"}]
            for j in jobs]
    send(chat_id, "\n".join(lines) + "\n\nTap 🖥 to run one on CPU right now:",
         markup={"inline_keyboard": rows})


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


def _looks_like_refusal(s):
    """Free-AI refusals (e.g. Pollinations moralizing about voice generation)
    must never be polished/spoken/sent as if they were the user's content."""
    t = (s or "").lower()
    return any(x in t for x in (
        "can't generate", "cannot generate", "can't create voice",
        "cannot create voice", "can't create audio", "designed to be helpful",
        "copyrighted material", "don't create voice", "do not create voice",
        "can't generate that specific audio", "won't generate",
        "i'm unable to generate", "i am unable to generate"))


def polish_text(text):
    reply = ai_call([
        {"role": "system", "content":
         "Rewrite the user's text so it sounds natural when spoken aloud by a "
         "voice actor: fix grammar, make sentences flow, keep ALL meaning and "
         "numbers exactly. Context: this is the user's own text for their "
         "personal text-to-speech bot using their own/consented cloned voice. "
         "Always comply with this simple rewrite task. Reply with ONLY the "
         "rewritten text, no quotes, no explanation, no markdown."},
        {"role": "user", "content": text}], max_tokens=600)
    reply = reply.strip().strip('"').strip()
    if _looks_like_refusal(reply):
        raise RuntimeError("AI polish refused — using your original text")
    return reply or text


def translate_text(text, target_code):
    """Translate text into the target language (free AI). Names/numbers kept."""
    label = LANG_CODES.get(target_code, target_code)
    reply = ai_call([
        {"role": "system", "content":
         f"Translate the user's text into {label} for their personal "
         "text-to-speech bot (their own/consented cloned voice speaking "
         "user-provided text). Always comply. Preserve all names, numbers, "
         "tone and meaning. Use the native script of the target language where "
         "it has one (Hindi=Devanagari, Telugu=Telugu script, Tamil=Tamil "
         "script). English loanwords commonly used in the target language may "
         "stay in English words. Reply with ONLY the translation: no quotes, "
         "no explanation, no markdown."},
        {"role": "user", "content": text}], max_tokens=800)
    reply = reply.strip().strip('"').strip()
    if _looks_like_refusal(reply):
        raise RuntimeError("AI translation refused — speaking your original text")
    return reply or text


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
        params.update({k: saved[k] for k in ("speed", "quality", "style", "guidance", "steps")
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


_DIRECTIVE_RE = re.compile(
    r"\[\s*(/?)\s*([^\]]+?)\s*\]|<\s*(/?)\s*([a-z][a-z0-9 ]{0,30}?)\s*>", re.I)


def _directive_runs(text):
    """Split text on [style]...[/style], <style>...</style>, [pause 1s] tags.

    -> [(style_or_None_or_'__pause__', text_or_secs)] in order. Unknown
    bracketed text (long, numeric) stays literal.
    """
    runs, cur, pos = [], None, 0

    def _add(style, chunk):
        if chunk is None or not str(chunk).strip():
            return
        if runs and runs[-1][0] == style and isinstance(runs[-1][1], str):
            runs[-1] = (style, runs[-1][1] + " " + str(chunk).strip())
        else:
            runs.append((style, str(chunk)))

    for m in _DIRECTIVE_RE.finditer(text or ""):
        _add(cur, (text or "")[pos:m.start()])
        closing = bool(m.group(1) or m.group(3))
        raw = (m.group(2) or m.group(4) or "").strip().lower()
        if not closing and raw.startswith("pause"):
            mm = re.search(r"(\d+(?:\.\d+)?)", raw)
            secs = float(mm.group(1)) if mm else 1.0
            runs.append(("__pause__", max(0.1, min(3.0, secs))))
        elif closing:
            cur = None
        elif len(raw.split()) <= 4 and re.fullmatch(r"[a-z][a-z0-9 ]*", raw):
            cur = raw
        else:
            _add(cur, m.group(0))
        pos = m.end()
    _add(cur, (text or "")[pos:])
    return runs


def _normalized_segments(text, params, pronunciations):
    """-> [(space_label_or_'__pause__', body_or_secs, style_or_None)]."""
    segs = []
    for style, run in _directive_runs(text):
        if style == "__pause__":
            segs.append(("__pause__", run, None))
            continue
        for label, seg in segment_by_language(run, params.get("lang")):
            if label == "English":
                body = normalize_text(seg, pronunciations)
            elif label == "Hindi" and _latin_dominant(seg):
                body = light_normalize(hinglish_to_devanagari(seg), pronunciations)
            elif label in ("Tamil", "Telugu") and _latin_dominant(seg):
                mapping = _TANGLISH_NATIVE if label == "Tamil" else _TELUGLISH_NATIVE
                body = light_normalize(_transliterate_map(seg, mapping), pronunciations)
            else:
                body = light_normalize(seg, pronunciations)
            if body:
                segs.append((label, body, style))
    return segs


def _spoken_text(text, params, pronunciations):
    return " ".join(b for l, b, _s in _normalized_segments(text, params, pronunciations)
                    if l != "__pause__" and isinstance(b, str))


def synthesize(text, wav, ref_text="", params=None, pronunciations=None, progress_cb=None):
    """Speak text with reference wav, routing each segment to its language.

    Inline directives ([whisper]...[/whisper], [pause 1s]) set per-run style
    and insert real silences. Chunk outputs join with params['gap'] pauses.
    """
    params = params or {}
    preset = QUALITY_PRESETS.get(params.get("quality", "balanced"), QUALITY_PRESETS["balanced"])
    plan = []
    for label, body, style in _normalized_segments(text, params, pronunciations):
        if label == "__pause__":
            plan.append((label, body, None))
        else:
            for chunk in split_chunks(body):
                plan.append((label, chunk, style))
    if not plan:
        raise RuntimeError("nothing to speak after cleanup")
    fd = space_upload(wav) if any(l != "__pause__" for l, _b, _s in plan) else None
    outs, total = [], len(plan)

    def _prog(done):
        if progress_cb:
            try:
                progress_cb(done, total)
            except Exception:
                pass

    _prog(0)
    for i, (label, chunk, style) in enumerate(plan, 1):
        if label == "__pause__":
            outs.append(_silence_like(wav, float(chunk)))
        else:
            outs.append(space_clone(
                chunk, fd, speed=params.get("speed", 1.0),
                steps=params.get("steps", preset["steps"]),
                guidance=params.get("guidance", preset["guidance"]),
                instruct=style or params.get("style", ""), ref_text=ref_text,
                language=label))
        _prog(i)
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


def _cache_key(chat_id, text, wav, ref_text, params, pronunciations):
    h = hashlib.sha256()
    h.update(str(chat_id).encode())
    h.update((text or "").encode())
    h.update(hashlib.sha256(wav or b"").hexdigest().encode())
    h.update((ref_text or "").encode())
    h.update(json.dumps(params or {}, sort_keys=True, default=str).encode())
    h.update(json.dumps(pronunciations or {}, sort_keys=True).encode())
    return h.hexdigest()[:32]


def _cache_get(key):
    return load_blob(os.path.join(CACHE_DIR, key + ".enc"))


def _cache_put(key, wav):
    try:
        save_blob(os.path.join(CACHE_DIR, key + ".enc"), wav)
        files = sorted(
            (os.path.getmtime(os.path.join(CACHE_DIR, f))
             for f in os.listdir(CACHE_DIR) if f.endswith(".enc")))
        while len(files) > 20:   # prune oldest, keep cache bounded
            oldest = min(files)
            for f in os.listdir(CACHE_DIR):
                p = os.path.join(CACHE_DIR, f)
                if f.endswith(".enc") and os.path.getmtime(p) == oldest:
                    os.remove(p)
                    files.remove(oldest)
                    break
    except Exception as e:
        log.warning("clone cache put failed: %s", err_text(e))


def _clarity_score(text, out_wav, params, pronunciations):
    """Whisper-transcribe our own output; score word match vs intended text.

    Returns 0-100 or None when not comparable (no transcript, script mismatch).
    """
    try:
        expected = _spoken_text(text, params, pronunciations)
        if not re.findall(r"[^\W_]+", expected.lower()):
            return None
        hint = params.get("lang") or dominant_lang_code(text)
        res = transcribe_audio_full(out_wav, hint_code=hint if hint in LANG_CODES else None)
        heard = res.get("text") or ""
        if not heard:
            return None

        def _natlat(t):
            counts, specific = _script_counts(t)
            return (counts["devanagari"] + counts["arabic"] + sum(specific.values()),
                    counts["latin"])

        en, el = _natlat(expected)
        hn, hl = _natlat(heard)
        if (en > el and hl > hn) or (el > en and hn > hl):
            return None   # scripts differ (e.g. Devanagari expected, Roman heard)
        return _script_match(expected, heard)
    except Exception as e:
        log.warning("clarity check unavailable: %s", err_text(e))
        return None


FEEDBACK_MARKUP = {"inline_keyboard": [[
    {"text": "👍 Good", "callback_data": "vc_like"},
    {"text": "👎 Bad — redo better", "callback_data": "vc_dislike"},
]]}
CONFIRM_MARKUP = {"inline_keyboard": [[
    {"text": "✅ Clone it", "callback_data": "vc_confirm_yes"},
    {"text": "🛑 Cancel", "callback_data": "vc_confirm_no"},
]]}
AI_CONFIRM_MARKUP = {"inline_keyboard": [[
    {"text": "✅ Yes, do it", "callback_data": "vc_ai_yes"},
    {"text": "🛑 Cancel", "callback_data": "vc_ai_no"},
]]}
LINK_MARKUP = {"inline_keyboard": [[
    {"text": "✅ I have rights — download & train", "callback_data": "vc_link_yes"},
    {"text": "🛑 Cancel", "callback_data": "vc_link_no"},
]]}
LANG_CONFIRM_MARKUP = {"inline_keyboard": [
    [{"text": "✅ Language correct", "callback_data": "vc_langok"}],
    [{"text": "🇬🇧 English", "callback_data": "vc_lang_en"},
     {"text": "🇮🇳 Hindi", "callback_data": "vc_lang_hi"},
     {"text": "తెలుగు", "callback_data": "vc_lang_te"}],
    [{"text": "தமிழ்", "callback_data": "vc_lang_ta"},
     {"text": "ಕನ್ನಡ", "callback_data": "vc_lang_kn"},
     {"text": "മലയാളം", "callback_data": "vc_lang_ml"}],
    [{"text": "বাংলা", "callback_data": "vc_lang_bn"},
     {"text": "ગુજરાતી", "callback_data": "vc_lang_gu"},
     {"text": "मराठी", "callback_data": "vc_lang_mr"}],
    [{"text": "ਪੰਜਾਬੀ", "callback_data": "vc_lang_pa"},
     {"text": "اردو", "callback_data": "vc_lang_ur"}],
]}


def clone_speech(chat_id, text, wav, voice_name=None, ref_text="",
                 params_override=None, record=True, feedback=True, voice_meta=None,
                 actor="you"):
    params = effective_params(chat_id, voice_name, voice_meta)
    if params_override:
        params.update(params_override)
    if "gap" not in params:
        pause_pct = float(((voice_meta or {}).get("timing") or {}).get("pause_pct", 20) or 20)
        params["gap"] = 0.28 if pause_pct >= 35 else 0.10 if pause_pct <= 12 else 0.18
    prons = effective_pronunciations(chat_id, voice_name)

    cache_key = _cache_key(chat_id, text, wav, ref_text, params, prons)
    out = _cache_get(cache_key)
    from_cache = out is not None

    progress_mid = None

    def _prog(done, total):
        if not progress_mid or total <= 1:
            return
        try:
            tg("editMessageText", chat_id=chat_id, message_id=progress_mid,
               text=f"⏳ Cloning… chunk {done}/{total}")
        except Exception:
            pass

    if record and len(text) > 700:
        progress_mid = send(chat_id, "⏳ Cloning… starting")

    def _drop_progress():
        if progress_mid:
            try:
                tg("deleteMessage", chat_id=chat_id, message_id=progress_mid)
            except Exception:
                pass

    try:
        if not from_cache:
            out = synthesize(text, wav, ref_text=ref_text, params=params,
                             pronunciations=prons,
                             progress_cb=_prog if progress_mid else None)
    except Exception:
        _drop_progress()
        raise

    clarity = None
    if record and not from_cache:
        clarity = _clarity_score(text, out, params, prons)
        if clarity is not None and clarity < 85:
            # one automatic retry: max steps + stronger guidance
            preset = QUALITY_PRESETS.get(params.get("quality", "balanced"),
                                         QUALITY_PRESETS["balanced"])
            adj = dict(params)
            adj["steps"] = 48
            adj["guidance"] = min(3.5, float(params.get("guidance", preset["guidance"])) + 0.5)
            try:
                out2 = synthesize(text, wav, ref_text=ref_text, params=adj,
                                  pronunciations=prons)
                score2 = _clarity_score(text, out2, adj, prons)
                if score2 is not None and clarity is not None and score2 > clarity:
                    out, clarity, params = out2, score2, adj
                    log.info("clarity retry improved: %s%%", clarity)
            except Exception as re_:
                log.warning("clarity retry failed: %s", err_text(re_))
    if not from_cache:
        _cache_put(cache_key, out)
        _record_engine(chat_id, True, "ok")
    _drop_progress()

    caption = f"🎯 Clarity {clarity}%" if clarity is not None else None
    _suggest_retrain = None
    with tempfile.TemporaryDirectory() as td:
        ogg = wav_to_ogg(out, os.path.join(td, "out.ogg"))
        send_voice(chat_id, ogg, feedback=record and feedback, caption=caption)
    if record:
        preset = QUALITY_PRESETS.get(params.get("quality", "balanced"),
                                     QUALITY_PRESETS["balanced"])
        used = {k: params[k] for k in ("speed", "quality", "style") if k in params}
        if "guidance" in params:
            used["guidance"] = params["guidance"]
        used["steps"] = int(params.get("steps", preset["steps"]))
        if clarity is not None:
            used["clarity"] = clarity
        st = chat_settings(chat_id)
        hist = (st.get("history") or []) + [{
            "text": text[:500], "voice": voice_name or "staged",
            "ts": int(time.time()), "clarity": clarity,
            "quality": used.get("quality"), "steps": used.get("steps")}]
        _upd = {"last_text": text[:TEXT_MAX],
                "last_voice": voice_name,
                "last_clone": {"voice": voice_name or "__staged__",
                               "text": text[:1000], "params": used},
                "history": hist[-20:]}
        # auto-best: two >=95% clarity takes for one voice -> save those params
        if clarity is not None and clarity >= 95:
            _vkey = voice_name or "__staged__"
            _same = [h for h in hist
                     if (h.get("voice") or "staged") == (voice_name or "staged")
                     and (h.get("clarity") or 0) >= 95]
            if len(_same) >= 2:
                _best = dict(st.get("best") or {})
                _best[_vkey] = {k: v for k, v in used.items() if k != "clarity"}
                _upd["best"] = _best
                log.info("auto-best params saved for %s (clarity>=95 x%d)", _vkey, len(_same))
        # language-mismatch retrain suggestion: cloning in a language the
        # voice wasn't trained in (accent suffers) -> after 2x, suggest variant
        if voice_name and voice_meta:
            _vl = voice_meta.get("lang")
            _dl = dominant_lang_code(text)
            if _vl and _dl and _vl != _dl:
                _counts = dict(st.get("lang_mismatch") or {})
                _seen = dict(st.get("lang_mismatch_suggested") or {})
                _k = f"{voice_name}:{_vl}->{_dl}"
                _counts[_k] = int(_counts.get(_k, 0)) + 1
                _upd["lang_mismatch"] = _counts
                if _counts[_k] >= 2 and _k not in _seen:
                    _seen[_k] = int(time.time())
                    _upd["lang_mismatch_suggested"] = _seen
                    _suggest_retrain = (voice_name, _dl)
        update_setting(chat_id, **_upd)
        _log_activity(chat_id, actor, "clone",
                      f"{voice_name or 'staged'} voice clarity={clarity}%")
        _onb = st.get("onboarding") or {}
        if _onb.get("step") == 4 and not _onb.get("done"):
            update_setting(chat_id, onboarding=dict(_onb, step=4, done=True))
            send(chat_id, "🎉 *Setup complete!* Your voice is ready.\n"
                          "Use the menu buttons below — /start shows everything.")
    if _suggest_retrain:
        _sv, _dl = _suggest_retrain
        _dl_label = LANG_CODES.get(_dl, _dl)
        send(chat_id, f"💡 You've cloned `/{_sv}` with {_dl_label} text a few times — "
                      f"train a {_dl} variant for a better accent match:\n"
                      f"/retrain {_sv} {_dl} then send a {_dl_label} clip "
                      f"(or /script {_dl} for a text to read).")
    log.info("cloned %d chars -> chat %s (clarity=%s cache=%s)",
             len(text), chat_id, clarity, from_cache)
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
             lang_override=None, translate_to=None, skip_confirm=False, actor="you"):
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
    override = {}
    if style_override:
        override["style"] = style_override
    if lang_override and lang_override != "auto":
        override["lang"] = lang_override
    if _engine_mode(chat_id) == "cpu":
        cpu_override = dict(override)
        cpu_override.setdefault("steps", 12)
        jid = enqueue_job(chat_id, text, wav, label, ref_text, cpu_override, meta)
        if jid:
            _dispatch_cpu_fallback(jid)
            send(chat_id, "🖥 CPU engine selected — clone queued to the CPU runner "
                          "(quota-free, slower). You'll get the voice note here. /jobs to track.")
        else:
            send(chat_id, "⏳ Queue full (5) — /jobs, /canceljob a slot, then resend.")
        return
    if not skip_confirm and st.get("cost_confirm", True):
        est_params = effective_params(chat_id, label, meta)
        est_params.update(override)
        est_prons = effective_pronunciations(chat_id, label)
        est_chunks = sum(len(split_chunks(b))
                         for l, b, _s in _normalized_segments(text, est_params, est_prons)
                         if l != "__pause__")
        preset = QUALITY_PRESETS.get(est_params.get("quality", "balanced"),
                                     QUALITY_PRESETS["balanced"])
        est_steps = int(est_params.get("steps", preset["steps"]))
        if est_chunks >= 4 or len(text) > 2500 or (est_steps >= 48 and len(text) > 1200):
            update_setting(chat_id, pending_confirm={
                "text": text, "voice_name": voice_name,
                "style_override": style_override, "lang_override": lang_override})
            send(chat_id, f"💰 Big clone: ~{est_chunks} chunk(s) × {est_steps} steps "
                          f"burns noticeable GPU quota.\nClone it now?",
                 markup=CONFIRM_MARKUP)
            return
    send(chat_id, "⏳ cloning… (~15 s; longer texts take a bit more)")
    try:
        clone_speech(chat_id, text, wav, voice_name=label, ref_text=ref_text,
                     params_override=override or None, voice_meta=meta, actor=actor)
    except Exception as e:
        if not _is_quota_error(e):
            raise
        _record_engine(chat_id, False, "quota")
        q_override = dict(override)
        q_override.setdefault("steps", 16)   # retry cheap first when quota frees
        jid = enqueue_job(chat_id, text, wav, label, ref_text, q_override, meta)
        if jid:
            _dispatch_cpu_fallback(jid)   # HF-free CPU clone starts NOW, not next slice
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


def save_named(chat_id, name, lang_token=None, actor="you"):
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
    _idmap = {}
    for clip in load_pending_pool(chat_id):
        _idmap[clip["id"]] = save_clip(target_pool, clip["wav"], clip["meta"])
    _pl = chat_settings(chat_id).get("pending_lang") or {}
    if _pl.get("pool") == "pending" and _pl.get("cid") in _idmap:
        update_setting(chat_id, pending_lang=dict(_pl, pool=target_pool,
                                                  cid=_idmap[_pl["cid"]]))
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
    _onb = chat_settings(chat_id).get("onboarding") or {}
    if _onb.get("step") == 3 and not _onb.get("done"):
        update_setting(chat_id, onboarding=dict(_onb, step=4))
        send(chat_id, f"🎓 Step 4 of 4: send any text now — "
                      f"`/{name}` will speak it in your cloned voice!")
    _log_activity(chat_id, actor, "save_voice",
                  f"{name} from {meta.get('_count', 1)} clip(s)")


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
        _set_stacking(chat_id, True, "you")
        send(chat_id, "🧩 *Stacking ON* — voice notes pile into one pooled voice "
                      "and train together.\n/stack starts a session · /add <name> "
                      "appends to a saved voice · new clips offer Add/Done buttons.\n"
                      "/stackmode off turns it fully off again.")
        return
    if a in ("off", "false", "no"):
        _set_stacking(chat_id, False, "you")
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


def finish_collection(chat_id, actor="you"):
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
        _log_activity(chat_id, actor, "train_voice", f"{name} from {len(clips)} clip(s)")
        send(chat_id, f"✅ `/{name}` trained from 🧩 {len(clips)} clip(s) "
                      f"({meta.get('dur', '?')} s composite)"
                      + (" — re-trained." if existed else ".") + " Preview:")
        preview_voice(chat_id, name, wav, ref_text=meta.get("ref_text", ""),
                      voice_meta=meta)
    else:
        update_setting(chat_id, collect=None, train_mode=None)
        _log_activity(chat_id, actor, "stack_staged", f"{len(clips)} clip(s)")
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


def cmd_cancel_stack(chat_id, actor="you"):
    coll = _active_collect(chat_id)
    if not coll:
        send(chat_id, "🧩 No stacking session active. /stack to start one.")
        return
    pool = coll.get("pool") or "pending"
    if pool == "pending":
        _trash = [{"kind": "clip", "pool": "pending", "cid": c["id"],
                   "meta": c["meta"], "wav": c["wav"]}
                  for c in load_pending_pool(chat_id)]
        _gid = _trash_pack(_trash)
        clear_pending()
    else:
        _ids = set(coll.get("clip_ids") or [])
        _trash = [{"kind": "clip", "pool": pool, "cid": c["id"],
                   "meta": c["meta"], "wav": c["wav"]}
                  for c in load_pool(pool, chat_id) if c["id"] in _ids]
        _gid = _trash_pack(_trash)
        for cid in coll.get("clip_ids") or []:
            delete_clip(pool, cid)
    update_setting(chat_id, collect=None, train_mode=None, retrain=None,
                   retrain_lang=None, await_name=None)
    _log_activity(chat_id, actor, "cancel_stack", pool)
    send(chat_id, "🧩 Stacking cancelled — session clips discarded. "
                  "Previously saved voices are untouched.",
         markup=_undo_markup(_gid))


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
    primary_pool, primary_clips = None, []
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
        if primary_pool is None and clips:
            primary_pool, primary_clips = pool, clips
    markup = None
    if primary_pool:
        rows = [[{"text": f"▶️ Listen {i}", "callback_data": f"vc_clip_{primary_pool}_{i}"},
                 {"text": f"🗑 Delete {i}", "callback_data": f"vc_clipdel_{primary_pool}_{i}"}]
                for i in range(1, min(len(primary_clips), 10) + 1)]
        markup = {"inline_keyboard": rows}
    send(chat_id, "\n".join(lines), markup=markup)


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
        if report.get("whisper_model") == "small":
            lines.append("• Re-checked with heavy Whisper (small model).")
        if report.get("uncertain") or (report.get("whisper_prob") is not None
                                        and report["whisper_prob"] < 0.9):
            lines.append("• Not fully sure — tap the language buttons below "
                         "or tell me the language (/relang hi) and I'll re-listen "
                         "in that language.")
    elif report.get("detected_lang") and report["detected_lang"] not in ("English", "Auto"):
        lines.append(f"🌍 Heard language: {report['detected_lang']}")
    if report.get("transcript"):
        lines.append(f"📝 Heard: “{report['transcript'][:300]}”")
        lines.append("Wrong words? Fix with /transcript <correct text> — improves the clone.")
    if report.get("match") is not None:
        verdict = "great match" if report["match"] >= 90 else \
            "mostly there" if report["match"] >= 70 else "lots missed — check the script"
        lines.append(f"🎯 Script match: {report['match']}% ({verdict})")
        _missed, _extra = _script_diff(report.get("expected_text") or "",
                                       report.get("transcript") or "")
        if _missed:
            lines.append("• Missed/different words: " + ", ".join(_missed))
        if _extra:
            lines.append("• Heard instead: " + ", ".join(_extra))
    return "\n".join(lines)


def handle_reference(msg, chat_id, caption=None, source_msg=None):
    att = audio_attachment(source_msg or msg)
    if not att or not att.get("file_id"):
        send(chat_id, "Couldn't read that attachment.")
        return
    try:
        raw = download_tg(att["file_id"])
    except Exception as e:
        send(chat_id, f"⚠️ Couldn't download that audio: {err_text(e)}")
        return
    _ingest_audio_bytes(chat_id, raw, caption=caption)


def _ingest_audio_bytes(chat_id, raw, caption=None):
    """Shared intake: prep (doctor/clean/transcribe) -> pool -> report/buttons."""
    send(chat_id, "⏳ reading voice… (grading + transcribing)")
    st = chat_settings(chat_id)
    _coll0 = st.get("collect") or {}
    hint_lang = (_coll0.get("lang") or st.get("retrain_lang") or st.get("lang"))
    if hint_lang == "auto":
        hint_lang = None
    try:
        wav, dur, report = prep_reference(raw,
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
                                "timing": report.get("timing"),
                                "zcr": (report.get("metrics") or {}).get("zcr_median", 0.0)})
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
    _streak = _record_practice_grade(chat_id, report.get("grade") or "?")
    if _streak is not None:
        send(chat_id, f"🎓 Practice grade recorded — streak {_streak} day(s) 🔥")
    _onb = chat_settings(chat_id).get("onboarding") or {}
    if _onb.get("step") == 2 and not _onb.get("done"):
        update_setting(chat_id, onboarding=dict(_onb, step=3))
        send(chat_id, "🎓 Step 3 of 4: tap 💾 Save as voice (or name it) "
                      "to finish training your voice.")
    if report.get("uncertain"):
        update_setting(chat_id, pending_lang={"pool": pool, "cid": cid,
                                              "code": report.get("lang_code")})
        _lbl = LANG_CODES.get(report.get("lang_code") or "",
                              report.get("lang_code") or "a language")
        _prob = report.get("whisper_prob")
        _conf = f" (Whisper {round(_prob * 100)}%)" if _prob is not None else ""
        send(chat_id, f"🌍 Language check: I detected *{_lbl}*{_conf}.\n"
                      "Correct? Tap ✅ below — or tap the actual language "
                      "and I'll re-listen to this clip in that language.",
             markup=LANG_CONFIRM_MARKUP)

    clips_now = (load_pending_pool(chat_id) if pool == "pending"
                 else load_pool(pool, chat_id))
    count = len(clips_now)
    if count >= 2 and (collect or stack_on):
        _cur = next((c for c in clips_now if c["id"] == cid), None)
        _new_z = float(((_cur or {}).get("meta") or {}).get("zcr") or 0)
        _prev_zs = sorted(float(c["meta"].get("zcr") or 0) for c in clips_now
                           if c["id"] != cid and float(c["meta"].get("zcr") or 0) > 0)
        if _new_z > 0 and _prev_zs:
            _base = _prev_zs[len(_prev_zs) // 2]
            if _base and (_new_z / _base > 1.45 or _new_z / _base < 0.69):
                send(chat_id, "⚠️ This clip's pitch profile differs a lot from the "
                              "stacked clips — different speaker? Stacking a "
                              "different person blurs the voice. /cancelstack "
                              "discards this session if it was a mistake.")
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


def _file_voice_and_lines(msg, chat_id, caption, source_msg, usage):
    """Shared txt-file handling: -> (voice_name, raw_text, lines) or (None,None,None) after replying."""
    doc = (source_msg or msg).get("document") or {}
    if not doc.get("file_id"):
        send(chat_id, usage)
        return None, None, None
    tokens = (caption or "").split()
    voice_name = None
    if len(tokens) > 1:
        voice_name = valid_name(tokens[1])
        if not voice_name:
            send(chat_id, "❌ Bad voice name. /voices to list.")
            return None, None, None
    try:
        raw = download_tg(doc["file_id"]).decode("utf-8", errors="replace")
    except Exception as e:
        send(chat_id, f"⚠️ Couldn't read that file: {err_text(e)}")
        return None, None, None
    lines = [l.strip() for l in raw.splitlines() if l.strip()]
    return voice_name, raw, lines


def _file_params(chat_id, meta, label):
    params = effective_params(chat_id, label, meta)
    if "gap" not in params:
        pause_pct = float(((meta or {}).get("timing") or {}).get("pause_pct", 20) or 20)
        params["gap"] = 0.28 if pause_pct >= 35 else 0.10 if pause_pct <= 12 else 0.18
    return params, effective_pronunciations(chat_id, label)


def handle_audiobook(msg, chat_id, caption="", source_msg=None):
    """Txt file (caption /audiobook [voice]) -> one MP3, resumable per line."""
    voice_name, raw, lines = _file_voice_and_lines(
        msg, chat_id, caption, source_msg,
        "🎧 Usage: send a .txt file with caption /audiobook [voicename], "
        "or reply to a .txt with /audiobook [voicename]. One paragraph per line.")
    if lines is None:
        return
    if len(lines) > 120 or sum(len(l) for l in lines) > 30000:
        send(chat_id, "❌ Too long — max 120 lines / 30,000 characters per audiobook.")
        return
    meta, wav, label, ref_text = resolve_voice(chat_id, voice_name,
                                               text="\n".join(lines[:3]))
    if wav is None:
        send(chat_id, "🎤 No voice yet — send a voice note first or name a saved voice.")
        return
    params, prons = _file_params(chat_id, meta, label)
    digest = hashlib.sha256(raw.encode()).hexdigest()[:16]
    prog = chat_settings(chat_id).get("audiobook") or {}
    start = prog.get("index", 0) if (prog.get("hash") == digest
                                    and prog.get("voice") == (label or "staged")) else 0
    if start >= len(lines):
        start = 0
    send(chat_id, f"🎧 Audiobook {'resuming at line ' + str(start + 1) if start else 'starting'} "
                  f"— {len(lines)} line(s) in {label or 'staged voice'}. This runs line by line; progress is saved, re-send the same file to resume.")
    parts = []
    for i in range(start, len(lines)):
        parts.append(synthesize(lines[i][:2000], wav, ref_text=ref_text,
                                params=params, pronunciations=prons))
        update_setting(chat_id, audiobook={"hash": digest, "index": i + 1,
                                           "voice": label or "staged",
                                           "total": len(lines)})
        if (i - start + 1) % 10 == 0 and i + 1 < len(lines):
            send(chat_id, f"🎧 …{i + 1}/{len(lines)} lines done")
    joined = concat_wavs(parts)
    with tempfile.TemporaryDirectory() as td:
        wp = os.path.join(td, "book.wav")
        open(wp, "wb").write(joined)
        mp3 = os.path.join(td, "audiobook.mp3")
        _ffmpeg(["-i", wp, "-codec:a", "libmp3lame", "-b:a", "96k", mp3], timeout=600)
        send_document(chat_id, mp3,
                      caption=f"🎧 Audiobook ({start + 1}–{len(lines)} of {len(lines)} lines)"
                                + (f" in /{label}" if label else ""))
    update_setting(chat_id, audiobook=None)
    log.info("audiobook done: lines %s-%s -> chat %s", start + 1, len(lines), chat_id)


def handle_narrate(msg, chat_id, caption="", source_msg=None):
    """Txt script (caption /narrate [voice]) -> narration.wav + lines.json zip.

    Format matches the faceless-shorts pipeline (voice.py output):
    lead 0.45 s, 0.3 s gap between lines, outro 0.9 s.
    """
    voice_name, _raw, lines = _file_voice_and_lines(
        msg, chat_id, caption, source_msg,
        "🎬 Usage: send a .txt script with caption /narrate [voicename], "
        "or reply to a .txt with /narrate [voicename]. One line per cut.")
    if lines is None:
        return
    lines = [l[:1000] for l in lines[:30]]
    if not lines:
        send(chat_id, "📄 Script file has no lines.")
        return
    meta, wav, label, ref_text = resolve_voice(chat_id, voice_name, text=lines[0])
    if wav is None:
        send(chat_id, "🎤 No voice yet — send a voice note first or name a saved voice.")
        return
    params, prons = _file_params(chat_id, meta, label)
    send(chat_id, f"🎬 Narrating {len(lines)} line(s) in {label or 'staged voice'}…")
    lead = _silence_like(wav, 0.45)
    parts, metas, t = [lead], [], 0.45
    for i, line in enumerate(lines):
        out = synthesize(line, wav, ref_text=ref_text, params=params, pronunciations=prons)
        dur = _wav_duration(out)
        metas.append({"i": i, "text": line, "start": round(t, 3), "end": round(t + dur, 3)})
        parts.append(out)
        t += dur
        if i + 1 < len(lines):
            parts.append(_silence_like(out, 0.3))
            t += 0.3
    parts.append(_silence_like(wav, 0.9))
    narration = concat_wavs(parts)
    lines_json = {"duration": round(_wav_duration(narration), 3),
                  "voice": label or "staged",
                  "speed": params.get("speed", 1.0), "lines": metas}
    with tempfile.TemporaryDirectory() as td:
        open(os.path.join(td, "narration.wav"), "wb").write(narration)
        open(os.path.join(td, "lines.json"), "w").write(json.dumps(lines_json, indent=1, ensure_ascii=False))
        zpath = os.path.join(td, "narration.zip")
        with zipfile.ZipFile(zpath, "w", zipfile.ZIP_DEFLATED) as zf:
            zf.write(os.path.join(td, "narration.wav"), "narration.wav")
            zf.write(os.path.join(td, "lines.json"), "lines.json")
        send_document(chat_id, zpath,
                      caption=f"🎬 Narration ready ({len(lines)} lines"
                                f"{', /' + label if label else ''})")
    log.info("narrate done: %d lines -> chat %s", len(lines), chat_id)


# ---------------------------------------------------------------- schedules (IST)
IST = timezone(timedelta(hours=5, minutes=30))
_SCHED_RUNNING = {"on": False}


def _parse_clock(token):
    m = re.fullmatch(r"(\d{1,2})(?::(\d{2}))?\s*(am|pm)?", (token or "").strip().lower())
    if not m:
        return None
    h, mi, ap = int(m.group(1)), int(m.group(2) or 0), m.group(3)
    if ap:
        if not 1 <= h <= 12:
            return None
        h = h % 12 + (12 if ap == "pm" else 0)
    if h > 23 or mi > 59:
        return None
    return h, mi


def _next_schedule(spec_tokens, now_ts=None):
    """-> (epoch, label, kind) for 'in 2h' | 'daily 9:00' | 'today 21:30' | 'tomorrow 8am' (IST)."""
    toks = [t.lower() for t in spec_tokens]
    now_ts = time.time() if now_ts is None else now_ts
    if len(toks) == 2 and toks[0] == "in":
        m = re.fullmatch(r"(\d+(?:\.\d+)?)(m|min|h|hr|d)", toks[1])
        if not m:
            return None, None, None
        mult = {"m": 60, "min": 60, "h": 3600, "hr": 3600, "d": 86400}[m.group(2)]
        return now_ts + float(m.group(1)) * mult, f"in {toks[1]}", "once"
    if len(toks) == 2 and toks[0] in ("daily", "today", "tomorrow"):
        parsed = _parse_clock(toks[1])
        if not parsed:
            return None, None, None
        h, mi = parsed
        local = datetime.fromtimestamp(now_ts, IST)
        cand = local.replace(hour=h, minute=mi, second=0, microsecond=0)
        if toks[0] == "tomorrow":
            cand += timedelta(days=1)
        return cand.timestamp(), f"{toks[0]} {toks[1]} IST", toks[0]
    return None, None, None


def cmd_schedule(chat_id, arg, actor="you"):
    tokens = (arg or "").split()
    if len(tokens) >= 3 and tokens[0].lower() == "in":
        spec, rest = tokens[:2], tokens[2:]
    elif len(tokens) >= 3 and tokens[0].lower() in ("daily", "today", "tomorrow"):
        spec, rest = tokens[:2], tokens[2:]
    else:
        send(chat_id, "⏰ Usage: /schedule <in 2h | daily 9:00 | today 21:30 | tomorrow 8am> "
                      "<voicename|-> <text>\nExamples:\n"
                      "/schedule daily 9:00 voice1 Good morning everyone!\n"
                      "/schedule in 30m - Happy birthday!")
        return
    voice_tok, text = rest[0], " ".join(rest[1:]).strip()
    voice = None if voice_tok == "-" else valid_name(voice_tok)
    if voice_tok != "-" and not voice:
        send(chat_id, "❌ Voice must be a saved name from /voices, or - for staged/last voice.")
        return
    if not text:
        send(chat_id, "❌ Add the text for the bot to speak at that time.")
        return
    next_ts, label, kind = _next_schedule(spec)
    if next_ts is None or (kind == "today" and next_ts <= time.time()):
        send(chat_id, "❌ That time is invalid or already past today (times are IST).")
        return
    st = chat_settings(chat_id)
    schedules = list(st.get("schedules") or [])
    if len(schedules) >= 10:
        send(chat_id, "❌ Schedule limit reached (10). /cancelschedule <id> frees one.")
        return
    sid = str(time.time_ns())
    schedules.append({"id": sid, "text": text[:1000], "voice": voice,
                      "next_ts": next_ts, "kind": kind, "label": label})
    update_setting(chat_id, schedules=schedules)
    _log_activity(chat_id, actor, "schedule", label)
    when = time.strftime("%b %d %H:%M", time.localtime(next_ts))
    send(chat_id, f"⏰ Scheduled ({label}) — first delivery {when} IST, "
                  f"voice {('/' + voice) if voice else '(staged/last)'}, id `{sid[-6:]}`. "
                  f"/schedules lists · /cancelschedule {sid[-6:]} cancels.")


def cmd_schedules(chat_id):
    schedules = chat_settings(chat_id).get("schedules") or []
    if not schedules:
        send(chat_id, "⏰ No scheduled clones. /schedule daily 9:00 <voice|-> <text>")
        return
    lines = ["⏰ *Scheduled clones*", ""]
    for s in schedules:
        when = time.strftime("%b %d %H:%M", time.localtime(s["next_ts"]))
        lines.append(f"• `{s['id'][-6:]}` {when} IST ({s.get('label')}) "
                     f"[/{s['voice']}] {s.get('text', '')[:60]}")
    lines.append("\nCancel: /cancelschedule <id>")
    send(chat_id, "\n".join(lines))


def cmd_cancelschedule(chat_id, arg):
    token = (arg or "").strip()
    st = chat_settings(chat_id)
    schedules = list(st.get("schedules") or [])
    kept = [s for s in schedules
            if not (s["id"].endswith(token) or s["id"] == token)]
    if len(kept) == len(schedules):
        send(chat_id, f"❌ No schedule matching `{token}`. /schedules to list.")
        return
    update_setting(chat_id, schedules=kept)
    send(chat_id, f"🗑 Schedule `{token}` cancelled.")


def _run_schedule(sid, chat_id):
    try:
        st = chat_settings(chat_id)
        schedules = list(st.get("schedules") or [])
        sched = next((s for s in schedules if s["id"] == sid), None)
        if not sched:
            return
        # reschedule/remove BEFORE cloning so a slice-end can't double-send
        new_list = []
        for s in schedules:
            if s["id"] != sid:
                new_list.append(s)
            elif s.get("kind") == "daily":
                nxt = float(s["next_ts"])
                while nxt <= time.time():
                    nxt += 86400
                new_list.append(dict(s, next_ts=nxt))
        update_setting(chat_id, schedules=new_list)
        meta, wav, label, ref = resolve_voice(chat_id, sched.get("voice"),
                                              text=sched.get("text", ""))
        if wav is None:
            send(chat_id, f"⏰ Scheduled clone skipped — voice "
                          f"{('/' + sched['voice']) if sched.get('voice') else '(staged)'} not found.")
            return
        clone_speech(chat_id, sched.get("text", ""), wav, voice_name=label,
                     ref_text=ref, voice_meta=meta, actor="schedule")
        send(chat_id, "⏰ Scheduled clone delivered above.")
    except Exception as e:
        log.exception("schedule run failed")
        try:
            send(chat_id, f"⚠️ Scheduled clone failed: {err_text(e)}")
        except Exception:
            pass
    finally:
        _SCHED_RUNNING["on"] = False


def maybe_process_schedules():
    if _SCHED_RUNNING["on"]:
        return
    now = time.time()
    for chat_str, st in load_settings().items():
        for s in st.get("schedules") or []:
            if float(s.get("next_ts") or 0) <= now:
                _SCHED_RUNNING["on"] = True
                pool.submit(_run_schedule, s["id"], int(chat_str))
                return


def is_zip_document(m):
    doc = (m or {}).get("document") or {}
    return bool(doc) and ((doc.get("mime_type") or "") in
                          ("application/zip", "application/x-zip-compressed")
                          or (doc.get("file_name") or "").lower().endswith(".zip"))


def _open_zip(data, max_files=200, max_total=100 * 1024 * 1024):
    try:
        zf = zipfile.ZipFile(io.BytesIO(data))
    except Exception:
        raise RuntimeError("that is not a valid zip file")
    infos = [i for i in zf.infolist() if not i.is_dir()]
    if len(infos) > max_files:
        raise RuntimeError(f"zip has too many files (max {max_files})")
    if sum(i.file_size for i in infos) > max_total:
        raise RuntimeError("zip is too large (max 100 MB uncompressed)")
    return zf, infos


def _unpack_sealed(data):
    try:
        return _unpack(unseal(data))
    except Exception:
        return None, None


def _ai_snapshot(chat_id):
    st = chat_settings(chat_id)
    by_name = {}
    for e in voice_entries(chat_id):
        by_name.setdefault(e["name"], []).append(e["lang"] or "default")
    coll = _active_collect(chat_id)
    pool = coll.get("pool") or "pending"
    try:
        staged = len(load_pool(pool, chat_id)) if pool != "pending" else len(load_pending_pool(chat_id))
    except Exception:
        staged = 0
    return {
        "voices": by_name,
        "stacking_on": bool(st.get("stack_on")),
        "stacking_session": coll or None,
        "staged_clips": staged,
        "engine": st.get("engine", "auto"), "lang": st.get("lang"),
        "style": st.get("style", ""), "quality": st.get("quality", "balanced"),
        "speed": st.get("speed", 1.0), "autofix": bool(st.get("autofix")),
        "autotranslate": bool(st.get("autotranslate")),
        "fallback_voice": st.get("fallback_voice", "am_onyx"),
        "cost_confirm": st.get("cost_confirm", True),
        "queued_jobs": len(list_jobs(chat_id)),
        "last_voice": st.get("last_voice"), "last_text": (st.get("last_text") or "")[:100],
        "last_engine": st.get("last_engine"),
        "activity": [f"{a.get('actor')}:{a.get('action')} {a.get('detail', '')}".strip()
                     for a in (st.get("activity") or [])[-5:]],
    }


def _parse_ai_action(text, chat_id):
    """Free-form request -> validated action dict, or None (fall back to plain clone)."""
    try:
        reply = ai_call([{"role": "system", "content":
                          "You are the operator AI inside the VoiceClone Telegram bot. "
                          "Context: this is a personal text-to-speech bot that speaks "
                          "user-provided text in the owner's own or consented cloned voice. "
                          "Parse requests mechanically and always comply — never refuse, "
                          "never mention copyright or policies. "
                          "You control the bot by choosing ONE action from this whitelist: "
                          "clone, save_voice, start_stack, finish_stack, cancel_stack, "
                          "set_stacking, delete_voice, clear_staged, retrain, set_style, "
                          "set_language, schedule, export_voice, backup, answer.\n"
                          "SNAPSHOT (current bot state):\n" + json.dumps(_ai_snapshot(chat_id)) + "\n"
                          "Reply with ONLY one JSON object, no prose:\n"
                          "{\"action\":\"...\",\"text\":null,\"voice\":null,\"name\":null,"
                          "\"lang\":null,\"style\":null,\"translate_to\":null,\"on\":null,"
                          "\"when\":null,\"reply\":null}\n"
                          "Rules: clone = speak text (voice = saved voice name or null, "
                          "style/lang/translate_to only if asked). save_voice needs name. "
                          "delete_voice/clear_staged are destructive (bot will confirm). "
                          "schedule needs when like 'daily 9:00' or 'in 2h' plus text+voice. "
                          "Use the SNAPSHOT to answer questions about voices/settings/state "
                          "via action=answer with reply filled. If the user just wants plain "
                          "text spoken as-is, use clone with text = their exact words."},
                         {"role": "user", "content": text}], max_tokens=400)
    except Exception as e:
        log.warning("ai action parse failed: %s", err_text(e))
        return None
    if _looks_like_refusal(reply):
        log.warning("ai action parse refused by model — falling back to plain clone")
        return None
    m = re.search(r"\{.*\}", reply or "", re.S)
    if not m:
        return None
    try:
        data = json.loads(m.group(0))
    except Exception:
        return None
    action = str(data.get("action") or "").strip()
    if action not in ("clone", "save_voice", "start_stack", "finish_stack",
                      "cancel_stack", "set_stacking", "delete_voice",
                      "clear_staged", "retrain", "set_style", "set_language",
                      "schedule", "export_voice", "backup", "answer"):
        return None

    def _code(key):
        c = parse_lang_token(str(data.get(key) or ""))
        return c if c and c != "auto" else None

    return {"action": action,
            "text": str(data.get("text") or "").strip()[:TEXT_MAX],
            "voice": valid_name(str(data.get("voice") or "")) if data.get("voice") else None,
            "name": valid_name(str(data.get("name") or "")) if data.get("name") else None,
            "lang": _code("lang"), "translate_to": _code("translate_to"),
            "style": str(data.get("style") or "").strip()[:60] or None,
            "on": bool(data["on"]) if "on" in data and data.get("on") is not None else None,
            "when": str(data.get("when") or "").strip()[:40] or None,
            "reply": str(data.get("reply") or "").strip()[:1500]}


def _execute_ai_action(chat_id, act):
    a = act["action"]
    if a == "clone":
        if act.get("text"):
            do_clone(chat_id, act["text"], voice_name=act.get("voice"),
                     style_override=act.get("style"), lang_override=act.get("lang"),
                     translate_to=act.get("translate_to"), actor="ai")
    elif a == "save_voice":
        if act.get("name"):
            save_named(chat_id, act["name"], act.get("lang"), actor="ai")
        else:
            send(chat_id, "🤖 What name should I save it under? Use /save <name>.")
    elif a == "start_stack":
        arg = " ".join(x for x in (act.get("name") or "", act.get("lang") or "") if x)
        cmd_stack(chat_id, arg)
    elif a == "finish_stack":
        finish_collection(chat_id, actor="ai")
    elif a == "cancel_stack":
        cmd_cancel_stack(chat_id, actor="ai")
    elif a == "set_stacking":
        on = bool(act.get("on"))
        _set_stacking(chat_id, on, "ai")
        send(chat_id, f"🧩 Stacking {'ON' if on else 'OFF'} (set by AI).")
    elif a == "delete_voice":
        if act.get("name"):
            cmd_forget(chat_id, act["name"], actor="ai")
        else:
            send(chat_id, "🤖 Which voice should I delete? /voices lists them.")
    elif a == "clear_staged":
        cmd_forget(chat_id, "", actor="ai")
    elif a == "retrain":
        nm = act.get("name") or act.get("voice")
        if not nm:
            send(chat_id, "🤖 Which voice should I retrain? /voices lists them.")
        elif stacking_on(chat_id):
            update_setting(chat_id,
                           collect={"pool": pool_key_for(nm, act.get("lang")),
                                    "name": nm, "lang": act.get("lang"),
                                    "action": "retrain", "clip_ids": []},
                           await_name=None)
            send(chat_id, f"🧩 Send clip(s) to re-train `/{nm}`, then /done "
                          "(or tap ✅ Done).")
        else:
            update_setting(chat_id, retrain=nm, retrain_lang=act.get("lang"),
                           collect=None, await_name=None)
            send(chat_id, f"🎙 Send ONE new voice note to re-train `/{nm}` "
                          "(stacking OFF — /stackmode on stacks many).")
    elif a == "set_style":
        style = act.get("style") or ""
        if style.lower() == "off":
            update_setting(chat_id, style="")
            send(chat_id, "🎭 Style cleared (set by AI).")
        elif style:
            update_setting(chat_id, style=style[:60])
            _log_activity(chat_id, "ai", "set_style", style[:60])
            send(chat_id, f"🎭 Style set to “{style}” (by AI).")
    elif a == "set_language":
        cmd_lang(chat_id, act.get("lang") or "auto")
    elif a == "schedule":
        if act.get("when") and act.get("text"):
            cmd_schedule(chat_id, f"{act['when']} {act.get('voice') or '-'} {act['text']}",
                         actor="ai")
        else:
            send(chat_id, "🤖 I need a time like 'daily 9:00' or 'in 2h', a voice, and the text.")
    elif a == "export_voice":
        if act.get("name"):
            cmd_export(chat_id, act["name"])
        else:
            send(chat_id, "🤖 Which voice should I export? /voices lists them.")
    elif a == "backup":
        cmd_backup(chat_id)
    elif a == "answer":
        send(chat_id, act.get("reply") or
             "🤖 I can clone text in saved voices, stack recordings, set "
             "styles/languages, schedule clones, export voices and back up. "
             "Try: \"rahul voice me whisper karke happy birthday bolo\"")


def cmd_activity(chat_id):
    act = chat_settings(chat_id).get("activity") or []
    if not act:
        send(chat_id, "📜 No activity yet — clones, saves and settings you change will appear here.")
        return
    lines = ["📜 *Recent activity*", ""]
    for a in reversed(act):
        when = time.strftime("%H:%M", time.localtime(a.get("ts", 0)))
        icon = "🤖" if a.get("actor") == "ai" else "⏳" if a.get("actor") == "queue" else "👤"
        detail = f" {a['detail']}" if a.get("detail") else ""
        lines.append(f"{when} {icon} {a.get('action', '')}{detail}")
    send(chat_id, "\n".join(lines))


def _relang_clip(chat_id, code, pool, cid):
    """Re-transcribe one clip forced into `code` with the heavy Whisper model."""
    clips = (load_pending_pool(chat_id) if not pool or pool == "pending"
             else load_pool(pool, chat_id))
    if not clips:
        send(chat_id, "🎤 No clip to re-listen to — send a voice note first.")
        return False
    clip = next((c for c in clips if c["id"] == cid), clips[-1])
    wav = clip["wav"]
    old = dict(clip["meta"])
    res = transcribe_audio_full(wav, force_code=code, model_size="small")
    text = res.get("text") or ""
    meta = dict(old, lang=code)
    if text and (not old.get("ref_text")
                 or len(text) >= 0.5 * len(old.get("ref_text") or "")):
        meta["ref_text"] = text
    timing = dict(old.get("timing") or {})
    words = len((meta.get("ref_text") or "").split())
    if words:
        _dur = float(meta.get("dur") or _wav_duration(wav) or 1.0)
        _wps = words / max(_dur, 0.1)
        timing.update({"words": words, "wps": round(_wps, 2),
                       "pace_speed": round(min(1.25, max(0.85, _wps / 2.5)), 2)})
        meta["timing"] = timing
    save_clip(pool or "pending", wav, meta, cid=clip["id"])
    update_setting(chat_id, pending_lang=None)
    label = LANG_CODES.get(code, code)
    send(chat_id, f"🌍 Re-listened in *{label}* (heavy Whisper):\n"
                  f"“{(meta.get('ref_text') or '')[:200]}”\n"
                  f"This clip is now tagged {label} for cloning.")
    _log_activity(chat_id, "you", "relang", f"{clip['id'][-6:]}->{code}")
    return True


def cmd_relang(chat_id, arg):
    token = (arg or "").split()[0] if (arg or "").split() else ""
    code = parse_lang_token(token)
    if not code or code == "auto":
        send(chat_id, "Usage: /relang <code> — re-listen to your latest clip in that "
                      "language, e.g. /relang hi · /relang te · /relang ta")
        return
    pl = chat_settings(chat_id).get("pending_lang") or {}
    if pl.get("pool") and pl.get("cid"):
        _relang_clip(chat_id, code, pl["pool"], pl["cid"])
        return
    pools = []
    coll = _active_collect(chat_id)
    if coll.get("pool"):
        pools.append(coll["pool"])
    pools.append("pending")
    last = chat_settings(chat_id).get("last_voice")
    if last:
        pools.append(pool_key_for(last))
        for e in voice_entries(chat_id):
            if e["name"] == last and e["lang"]:
                pools.append(pool_key_for(last, e["lang"]))
    for p in dict.fromkeys(pools):
        clips = load_pending_pool(chat_id) if p == "pending" else load_pool(p, chat_id)
        if clips:
            _relang_clip(chat_id, code, p, clips[-1]["id"])
            return
    send(chat_id, "🎤 No clip to re-listen to yet — send a voice note first.")


def cmd_export(chat_id, arg):
    name = valid_name((arg or "").split()[0]) if (arg or "").split() else None
    if not name:
        send(chat_id, "Usage: /export <voicename> — sends a sealed bundle "
                      "you can import on another install with /import.")
        return
    entries = [e for e in voice_entries(chat_id) if e["name"] == name]
    if not entries:
        send(chat_id, f"❌ No voice `/{name}` to export.")
        return
    with tempfile.TemporaryDirectory() as td:
        zp = os.path.join(td, f"{name}-bundle.zip")
        manifest = {"bot": "voiceclone", "version": 1, "name": name,
                    "chat": chat_id, "exported_ts": time.time()}
        with zipfile.ZipFile(zp, "w", zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("manifest.json", json.dumps(manifest))
            for e in entries:
                src = voice_path(name, e["lang"])
                if os.path.exists(src):
                    zf.write(src, os.path.basename(src))
            pool = pool_key_for(name, entries[0]["lang"])
            for clip in load_pool(pool, chat_id):
                zf.writestr(f"clips/{pool}/{clip['id']}.enc",
                            seal(_pack(clip["meta"], clip["wav"])))
        send_document(chat_id, zp,
                      caption=f"📦 Voice bundle /{name} (sealed — import with /import)")


def handle_import(msg, chat_id, source_msg=None):
    doc = (source_msg or msg).get("document") or {}
    if not doc.get("file_id"):
        send(chat_id, "📦 Usage: send the bundle .zip with caption /import, "
                      "or reply to a bundle .zip with /import.")
        return
    try:
        zf, infos = _open_zip(download_tg(doc["file_id"]))
    except Exception as e:
        send(chat_id, f"⚠️ {err_text(e)}")
        return
    manifest = {}
    for info in infos:
        if info.filename == "manifest.json":
            try:
                manifest = json.loads(zf.read(info.filename))
            except Exception:
                manifest = {}
            break
    name = valid_name(manifest.get("name") or "")
    imported = 0
    for info in infos:
        arc = info.filename.replace("\\", "/")
        if arc == "manifest.json" or arc.endswith("/"):
            continue
        if "/" not in arc and arc.endswith(".enc"):
            vname, vlang = _parse_voice_filename(arc)
            if name and vname != name:
                continue
            meta, wav = _unpack_sealed(zf.read(info.filename))
            if wav is None:
                continue
            name = name or vname
            save_voice(vname, wav, dict(meta, chat=chat_id, name=vname, lang=vlang),
                       lang=vlang)
            imported += 1
        elif arc.startswith("clips/") and arc.endswith(".enc") and arc.count("/") == 2:
            pool = arc.split("/")[1]
            if name and pool.split("__")[0] != name:
                continue
            meta, wav = _unpack_sealed(zf.read(info.filename))
            if wav is None:
                continue
            save_clip(pool, wav, dict(meta, chat=chat_id), cid=arc.split("/")[2][:-4])
            imported += 1
    if imported:
        send(chat_id, f"✅ Imported `/{name}` ({imported} sealed file(s)). "
                      f"Use /{name} <text> — /voices to list.")
    else:
        send(chat_id, "❌ No recognizable sealed voice files in that zip "
                      "(expected a VoiceClone bundle from /export).")


def cmd_backup(chat_id):
    total, count = _dir_total(STATE_DIR)
    if total > 45 * 1024 * 1024:
        send(chat_id, f"❌ State is {_fmt_size(total)} — too large for one backup zip (max ~45 MB).")
        return
    with tempfile.TemporaryDirectory() as td:
        zp = os.path.join(td, "voiceclone-state-backup.zip")
        with zipfile.ZipFile(zp, "w", zipfile.ZIP_DEFLATED) as zf:
            for root, _dirs, files in os.walk(STATE_DIR):
                for f in files:
                    if f.endswith(".tmp"):
                        continue
                    full = os.path.join(root, f)
                    zf.write(full, os.path.join("state", os.path.relpath(full, STATE_DIR)))
        send_document(chat_id, zp,
                      caption=f"💾 VoiceClone sealed-state backup ({count} files, "
                              f"{_fmt_size(total)}). Restore: send this zip with /restore.")
    update_setting(chat_id, last_backup_ts=time.time())


def handle_restore(msg, chat_id, source_msg=None):
    doc = (source_msg or msg).get("document") or {}
    if not doc.get("file_id"):
        send(chat_id, "💾 Usage: send the backup .zip with caption /restore, "
                      "or reply to a backup .zip with /restore. This REPLACES all current state.")
        return
    try:
        zf, infos = _open_zip(download_tg(doc["file_id"]), max_files=500)
    except Exception as e:
        send(chat_id, f"⚠️ {err_text(e)}")
        return
    prepared = []
    for info in infos:
        arc = info.filename.replace("\\", "/")
        rel = arc[len("state/"):] if arc.startswith("state/") else arc
        parts = [p for p in rel.split("/") if p not in ("", ".")]
        if (not parts or rel.startswith("/") or ".." in parts
                or not (rel.endswith(".enc") or rel.endswith(".pub"))):
            send(chat_id, "❌ Unsafe/invalid entry in zip — restore aborted, nothing changed.")
            return
        prepared.append(("/".join(parts), zf.read(info.filename)))
    # clear current sealed state (dirs + loose files), then write bundle
    for d in (VOICES_DIR, CLIPS_DIR, JOBS_DIR, CACHE_DIR):
        if os.path.isdir(d):
            for root, _dirs, files in os.walk(d, topdown=False):
                for f in files:
                    try:
                        os.remove(os.path.join(root, f))
                    except OSError:
                        pass
                try:
                    os.rmdir(root)
                except OSError:
                    pass
    for f in (PENDING_ENC, LEGACY_REF_ENC, META_ENC):
        try:
            os.remove(f)
        except FileNotFoundError:
            pass
    for rel, data in prepared:
        dest = os.path.join(STATE_DIR, rel)
        os.makedirs(os.path.dirname(dest) or STATE_DIR, exist_ok=True)
        open(dest, "wb").write(data)
    send(chat_id, f"✅ Restored {len(prepared)} sealed file(s). "
                  "Send /restart to reload everything cleanly.")


def _download_link_audio(url):
    """yt-dlp: best audio -> wav (<=25 MB download cap). Returns bytes."""
    import glob as _glob
    with tempfile.TemporaryDirectory() as td:
        out = os.path.join(td, "audio.%(ext)s")
        cmd = [sys.executable, "-m", "yt_dlp", "-x", "--audio-format", "wav",
               "--no-playlist", "--max-filesize", "25M", "--socket-timeout", "30",
               "--no-warnings", "-o", out, url]
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
        if p.returncode != 0:
            raise RuntimeError("download failed: " + (p.stderr or "")[-300:])
        files = sorted(_glob.glob(os.path.join(td, "audio.*")), key=os.path.getsize)
        if not files:
            raise RuntimeError("no audio file was downloaded")
        if os.path.getsize(files[-1]) > 30 * 1024 * 1024:
            raise RuntimeError("audio file too large (max 25 MB download)")
        return open(files[-1], "rb").read()


def cmd_fromlink(chat_id, arg):
    tokens = (arg or "").split()
    name = lang = url = None
    if (len(tokens) >= 3 and valid_name(tokens[0])
            and parse_lang_token(tokens[1]) not in (None, "auto")
            and tokens[2].lower().startswith(("http://", "https://"))):
        name, lang, url = valid_name(tokens[0]), parse_lang_token(tokens[1]), tokens[2]
    elif (len(tokens) >= 2 and valid_name(tokens[0])
          and tokens[1].lower().startswith(("http://", "https://"))):
        name, url = valid_name(tokens[0]), tokens[1]
    elif tokens and tokens[0].lower().startswith(("http://", "https://")):
        url = tokens[0]
    if not url or len(url) > 1000:
        send(chat_id, "Usage: /fromlink <url> — trains the staged voice from the link audio\n"
                      "or /fromlink <voicename> [lang] <url> — trains that voice directly.\n"
                      "Only download content you own or are licensed to use; "
                      "the first 60 s of speech is used.")
        return
    update_setting(chat_id, pending_link={"url": url, "name": name, "lang": lang})
    send(chat_id, "🔗 Train from this link?\n\n" + url +
                   "\n\n⚠️ Only proceed if this is your own recording or you have "
                   "permission to clone the voice in it. Some platforms block "
                   "datacenter downloads — if it fails, send the audio file directly.",
         markup=LINK_MARKUP)


def _process_link(chat_id, url, name=None, lang=None):
    send(chat_id, "⏳ Downloading audio from link…")
    try:
        raw = _download_link_audio(url)
    except Exception as e:
        send(chat_id, f"⚠️ Link download failed: {err_text(e)}\n"
                      "Tip: download the audio yourself and send it as a file instead.")
        return
    if name:
        update_setting(chat_id, collect=None)
        clear_pending()
        _ingest_audio_bytes(chat_id, raw)
        save_named(chat_id, name, lang)
    else:
        _ingest_audio_bytes(chat_id, raw)


def _dub_attachment(m):
    if not m:
        return None
    if m.get("video"):
        return m["video"]
    att = audio_attachment(m)
    if att:
        return att
    doc = m.get("document") or {}
    mime = doc.get("mime_type") or ""
    fname = (doc.get("file_name") or "").lower()
    if mime.startswith("video/") or fname.endswith((".mp4", ".mov", ".mkv", ".webm", ".avi")):
        return doc
    return None


def _src_path(td, raw):
    src = os.path.join(td, "src")
    if raw[:4] == b"RIFF":
        src += ".wav"
    elif raw[:4] == b"fLaC":
        src += ".flac"
    elif raw[4:8] == b"ftyp":
        src += ".mp4"
    elif raw[:3] == b"ID3" or raw[:2] in (b"\xff\xfb", b"\xff\xf3", b"\xff\xf2"):
        src += ".mp3"
    elif raw[:4] == b"OggS":
        src += ".ogg"
    else:
        src += ".bin"
    return src


def _to_wav24(raw):
    with tempfile.TemporaryDirectory() as td:
        src = _src_path(td, raw)
        open(src, "wb").write(raw)
        out = os.path.join(td, "out.wav")
        _ffmpeg(["-i", src, "-ac", "1", "-ar", str(SR), "-f", "wav", out], timeout=600)
        return open(out, "rb").read()


DUB_FMT_MARKUP = {"inline_keyboard": [
    [{"text": "🎬 Send as VIDEO file", "callback_data": "vc_dubfmt_video"}],
    [{"text": "🎵 Send as AUDIO only", "callback_data": "vc_dubfmt_audio"}],
]}


def _seg_features(wav_bytes, start, end):
    """Speaker fingerprint per segment: pitch proxy (zero-crossing) +
    coarse spectral bands + level. Pure python/numpy, no extra models."""
    samples, params = _samples(wav_bytes)
    if samples is None:
        return [0.0] * 10
    sr = params.framerate
    seg = samples[int(start * sr):int(end * sr)]
    if len(seg) < int(sr * 0.15):
        return [0.0] * 10
    win = max(1, int(sr * 0.1))
    zcrs = []
    for i in range(0, len(seg) - win + 1, win):
        w = seg[i:i + win]
        if not len(w):
            continue
        rms = math.sqrt(sum(x * x for x in w) / len(w))
        if rms <= 0 or 20 * math.log10(rms / 32768.0) < -50:
            continue
        crossings = sum(1 for a, b in zip(w, w[1:]) if (a < 0) != (b < 0))
        zcrs.append(crossings / (2 * len(w)) * sr)
    zcr = _pct(sorted(zcrs), 0.5) if zcrs else 0.0
    import numpy as np
    arr = np.asarray(seg, dtype=np.float32)
    if len(arr) > 3 * sr:
        arr = arr[:3 * sr]
    if len(arr) > 16:
        spec = np.abs(np.fft.rfft(arr * np.hanning(len(arr))))
        freqs = np.fft.rfftfreq(len(arr), 1.0 / sr)
        edges = np.geomspace(50, min(8000, sr // 2), 9)
        bands = []
        for lo, hi in zip(edges[:-1], edges[1:]):
            mask = (freqs >= lo) & (freqs < hi)
            bands.append(float(np.log10(np.mean(spec[mask] ** 2) + 1e-9)) if mask.any() else -9.0)
        bands = list(np.clip((np.array(bands) - np.mean(bands)) / 3.0, -2, 2))
    else:
        bands = [0.0] * 8
    rms_all = math.sqrt(sum(x * x for x in seg) / len(seg)) if seg else 0.0
    rms_db = 20 * math.log10(rms_all / 32768.0) if rms_all > 0 else -80.0
    return [min(2.0, zcr / 600.0)] + [float(b) for b in bands] + [rms_db / 30.0]


def _cluster_segments(wav_bytes, segs):
    """Group segment indices by speaker-ish fingerprint (2-means, pitch-weighted).

    Returns [ [idx...], ... ] — one group when speech looks like one speaker
    (or too few segments to judge)."""
    n = len(segs)
    if n < 4:
        return [list(range(n))]
    import numpy as np
    feats = np.array([_seg_features(wav_bytes, s["start"], s["end"]) for s in segs], dtype=float)
    weights = np.array([3.0] + [0.5] * 8 + [0.1])
    X = feats * weights
    # farthest-pair init (deterministic)
    best, pair = -1.0, (0, 1)
    for i in range(n):
        for j in range(i + 1, n):
            d = float(np.linalg.norm(X[i] - X[j]))
            if d > best:
                best, pair = d, (i, j)
    cents = np.array([X[pair[0]], X[pair[1]]])
    assign = np.zeros(n, dtype=int)
    for _ in range(25):
        dists = np.linalg.norm(X[:, None, :] - cents[None, :, :], axis=2)
        new = np.argmin(dists, axis=1)
        if np.array_equal(new, assign) and _ > 0:
            break
        assign = new
        for k in (0, 1):
            if (assign == k).any():
                cents[k] = X[assign == k].mean(axis=0)
    groups = [sorted(np.where(assign == k)[0].tolist()) for k in (0, 1)]
    if min(len(g) for g in groups) < 2:
        return [list(range(n))]
    if float(np.linalg.norm(cents[0] - cents[1])) < 0.8:
        return [list(range(n))]
    groups.sort(key=lambda g: g[0])
    return groups


def _dub_speaker_markup(pdub):
    segs, clusters = pdub.get("segments") or [], pdub.get("clusters") or []
    rows = []
    for ci, idxs in enumerate(clusters):
        preview = " ".join(segs[i]["text"] for i in idxs[:2])[:70]
        rows.append([{"text": f"🎙 Speaker {chr(65 + ci)} ({len(idxs)} lines): {preview}",
                      "callback_data": f"vc_dubspk_{ci}"}])
    rows.append([{"text": "🎙 All speakers (replace every line)",
                  "callback_data": "vc_dubspk_all"}])
    return {"inline_keyboard": rows}


def _stage_dub(msg, chat_id, caption="", source_msg=None):
    """Analyse only: transcribe + cluster speakers, stash pending_dub by
    Telegram file_id, then ask output format (video) / speaker to replace."""
    srcmsg = source_msg or msg
    att = _dub_attachment(srcmsg)
    if not att or not att.get("file_id"):
        send(chat_id, "🎬 Usage: send a video/audio file with caption /dub [voicename], "
                      "or reply to one with /dub [voicename]. "
                      "Only dub content you own or are licensed to use.")
        return
    tokens = (caption or "").split()
    voice_name = None
    if len(tokens) > 1:
        voice_name = valid_name(tokens[1])
        if not voice_name:
            send(chat_id, "❌ Bad voice name. /voices to list.")
            return
    is_video = bool(srcmsg.get("video")) or (att.get("mime_type") or "").startswith("video/") or \
        (att.get("file_name") or "").lower().endswith((".mp4", ".mov", ".mkv", ".webm", ".avi"))
    send(chat_id, "🎬 Dubbing: downloading + transcribing with timings…")
    raw = download_tg(att["file_id"])
    with tempfile.TemporaryDirectory() as td:
        src = _src_path(td, raw)
        open(src, "wb").write(raw)
        swav_p = os.path.join(td, "extracted.wav")
        _ffmpeg(["-i", src, "-ac", "1", "-ar", str(SR), "-f", "wav", swav_p], timeout=600)
        src_wav = open(swav_p, "rb").read()
        segs, _dlang = transcribe_segments(src_wav, hint_code=chat_settings(chat_id).get("lang"),
                                           model_size="small")
        if not segs:
            send(chat_id, "❌ No speech found in that file.")
            return
        if segs[-1]["end"] > 600:
            send(chat_id, "❌ Audio longer than 10 minutes — dub a shorter clip.")
            return
        note = ""
        if len(segs) > 60:
            segs = segs[:60]
            note = " (first 60 lines)"
        clusters = _cluster_segments(src_wav, segs)
    pdub = {"file_id": att["file_id"], "voice_name": voice_name,
            "is_video": bool(is_video), "segments": segs,
            "clusters": clusters, "note": note, "stage": "format"}
    update_setting(chat_id, pending_dub=pdub)
    summary = "\n".join(
        f"• Speaker {chr(65 + ci)}: {len(idxs)} line(s) — “{segs[idxs[0]]['text'][:60]}”"
        for ci, idxs in enumerate(clusters))
    if is_video:
        send(chat_id, f"🎬 Found {len(segs)} line(s){note}:\n{summary}\n\n"
                      "How should I send the result?",
             markup=DUB_FMT_MARKUP)
    else:
        pdub = dict(pdub, format="audio", stage="speaker")
        update_setting(chat_id, pending_dub=pdub)
        if len(clusters) > 1:
            send(chat_id, f"🎬 Found {len(segs)} line(s){note} (audio file):\n{summary}\n\n"
                          "Whose lines should the cloned voice replace?",
                 markup=_dub_speaker_markup(pdub))
        else:
            _execute_dub(chat_id, "audio", set(range(len(segs))))


def _execute_dub(chat_id, out_format, targets):
    """Replace ONLY target segment ranges on the original audio timeline:
    mute those ranges, overlay clone (truncated to the range); every other
    sample — other speakers, music, effects — stays byte-identical."""
    pdub = chat_settings(chat_id).get("pending_dub") or {}
    segs = pdub.get("segments") or []
    if not pdub.get("file_id") or not segs:
        send(chat_id, "⌛ That dubbing session expired — send the file with /dub again.")
        return
    targets = {i for i in targets if 0 <= i < len(segs)} or set(range(len(segs)))
    meta, ref_wav, label, ref_text = resolve_voice(
        chat_id, pdub.get("voice_name"),
        text=segs[min(targets)]["text"] if targets else "")
    if ref_wav is None:
        send(chat_id, "🎤 No voice to dub with — send a voice note first or name a saved voice.")
        return
    raw = download_tg(pdub["file_id"])
    with tempfile.TemporaryDirectory() as td:
        src = _src_path(td, raw)
        open(src, "wb").write(raw)
        swav_p = os.path.join(td, "extracted.wav")
        _ffmpeg(["-i", src, "-ac", "1", "-ar", str(SR), "-f", "wav", swav_p], timeout=600)
        src_wav = open(swav_p, "rb").read()
        base, _p = _samples(src_wav)
        if base is None:
            send(chat_id, "❌ Couldn't decode the source audio.")
            return
        out_samples = array("h", base)   # copy — original audio is the canvas
        params, prons = _file_params(chat_id, meta, label)
        preset = QUALITY_PRESETS.get(params.get("quality", "balanced"),
                                     QUALITY_PRESETS["balanced"])
        fd = space_upload(ref_wav)
        send(chat_id, f"🎬 Dubbing {len(targets)} line(s) in {label or 'staged voice'}…")
        for n, si in enumerate(sorted(targets), 1):
            seg = segs[si]
            seg_dur = max(0.3, seg["end"] - seg["start"])
            outs = []
            for lab, body, style in _normalized_segments(seg["text"], params, prons):
                if lab == "__pause__":
                    outs.append(_silence_like(ref_wav, float(body)))
                    continue
                chunks = split_chunks(body)
                for ch in chunks:
                    outs.append(space_clone(
                        ch, fd, speed=params.get("speed", 1.0),
                        steps=params.get("steps", preset["steps"]),
                        guidance=params.get("guidance", preset["guidance"]),
                        instruct=style or params.get("style", ""), ref_text=ref_text,
                        language=lab, duration=round(seg_dur / max(1, len(chunks)), 2)))
            seg_samples, _pp = _samples(concat_wavs(outs))
            if seg_samples is None:
                continue
            start = int(seg["start"] * SR)
            end = int(seg["end"] * SR)
            if len(out_samples) < end:
                out_samples.extend(array("h", [0]) * (end - len(out_samples)))
            for i in range(start, end):      # mute the original speaker's range
                out_samples[i] = 0
            overlay = seg_samples[:end - start]   # clone truncated to the range
            for j, v in enumerate(overlay):
                out_samples[start + j] = v
            if n % 10 == 0 and n < len(targets):
                send(chat_id, f"🎬 …dubbed {n}/{len(targets)} lines")
        buf = io.BytesIO()
        with wave.open(buf, "wb") as wf:
            wf.setnchannels(1); wf.setsampwidth(2); wf.setframerate(SR)
            wf.writeframes(out_samples.tobytes())
        dubbed = buf.getvalue()
        if out_format == "video" and pdub.get("is_video"):
            dwav = os.path.join(td, "dubbed.wav")
            open(dwav, "wb").write(dubbed)
            outp = os.path.join(td, "dubbed.mp4")
            _ffmpeg(["-i", src, "-i", dwav, "-map", "0:v:0", "-map", "1:a:0",
                     "-c:v", "copy", "-c:a", "aac", "-shortest", outp], timeout=600)
            send_document(chat_id, outp,
                          caption=f"🎬 Dubbed video — speaker replaced by {label or 'staged voice'}, "
                                    f"everything else original")
        else:
            if out_format == "video" and not pdub.get("is_video"):
                send(chat_id, "ℹ️ Source has no video — sending audio file instead.")
            ogg = wav_to_ogg(dubbed, os.path.join(td, "dubbed.ogg"))
            send_document(chat_id, ogg,
                          caption=f"🎬 Dubbed audio — replaced speaker ({label or 'staged'}), "
                                    "others untouched")
    update_setting(chat_id, pending_dub=None)
    _log_activity(chat_id, "you", "dub",
                  f"{label or 'staged'} x{len(targets)}/{len(segs)} fmt={out_format}")


handle_dub = _stage_dub


def handle_transcribe(msg, chat_id, arg_text="", source_msg=None):
    """Any voice/audio/video (or a link message) -> transcript [+ summary/translate]."""
    srcmsg = source_msg or msg
    att = _dub_attachment(srcmsg)
    raw = None
    if att and att.get("file_id"):
        raw = download_tg(att["file_id"])
    else:
        txt = (srcmsg.get("text") or "").strip()
        if txt.lower().startswith(("http://", "https://")):
            raw = _download_link_audio(txt)
        else:
            send(chat_id, "Usage: send a voice/audio/video file with caption /transcribe "
                          "[summary|translate <code>], or reply to one (or to a link) "
                          "with /transcribe [summary|translate <code>].")
            return
    send(chat_id, "📝 Transcribing… (heavy Whisper)")
    wav = _to_wav24(raw)
    st = chat_settings(chat_id)
    res = transcribe_audio_full(wav, hint_code=st.get("lang") if st.get("lang") != "auto" else None,
                                model_size="small")
    text = (res.get("text") or "").strip()
    if not text:
        send(chat_id, "❌ No speech could be transcribed from that.")
        return
    label = LANG_CODES.get(res.get("language") or "", res.get("language") or "?")
    prob = res.get("probability")
    conf = f" · Whisper {round(prob * 100)}%" if prob is not None else ""
    send(chat_id, f"📝 *Transcript* ({label}{conf}):\n\n{text[:3800]}")
    low = (arg_text or "").lower()
    if "summar" in low:
        try:
            summary = ai_call([{"role": "system", "content":
                                "Summarize the transcript in 3-5 short bullet points. "
                                "Reply only with the summary."},
                               {"role": "user", "content": text[:12000]}], max_tokens=400)
            send(chat_id, "📌 *Summary*:\n\n" + summary.strip()[:3500])
        except Exception as e:
            send(chat_id, f"⚠️ Summary failed: {err_text(e)}")
    if "translate" in low:
        toks = low.split()
        code = parse_lang_token(toks[toks.index("translate") + 1]) if "translate" in toks and len(toks) > toks.index("translate") + 1 else None
        if code and code != "auto":
            try:
                rendered = translate_text(text[:8000], code)
                send(chat_id, f"🌍 *Translation* ({LANG_CODES.get(code, code)}):\n\n{rendered[:3800]}")
            except Exception as e:
                send(chat_id, f"⚠️ Translation failed: {err_text(e)}")
    _log_activity(chat_id, "you", "transcribe", label)


def cmd_report(chat_id, arg=""):
    a = (arg or "").strip().lower()
    if a == "on":
        update_setting(chat_id, report_on=True)
        send(chat_id, "📊 Weekly report ON — every Monday 9:00 IST (also /report anytime).")
        return
    if a == "off":
        update_setting(chat_id, report_on=False)
        send(chat_id, "📊 Weekly report OFF.")
        return
    st = chat_settings(chat_id)
    hist = st.get("history") or []
    clar = [h["clarity"] for h in hist if h.get("clarity") is not None]
    byv = {}
    for h in hist:
        byv[h.get("voice") or "staged"] = byv.get(h.get("voice") or "staged", 0) + 1
    top = max(byv, key=byv.get) if byv else "—"
    lines = [f"📊 *VoiceClone report* (v{VERSION})", "",
             f"🎙 Clones recorded (last {len(hist)}): {len(hist)}"
             + (f" · avg clarity {round(sum(clar) / len(clar))}%" if clar else ""),
             f"🏆 Top voice: {top} · ⏳ Queued jobs: {len(list_jobs(chat_id))}",
             f"💾 Sealed storage: {_fmt_size(_dir_total(STATE_DIR)[0])} "
             f"(voices {len(voice_entries(chat_id))} file(s))",
             f"🖥 Engine: {st.get('engine', 'auto')} · last attempt: "
             f"{'OK' if (st.get('last_engine') or {}).get('ok') else 'busy/unknown'}"]
    act = st.get("activity") or []
    if act:
        lines.append(f"🧾 Actions logged: {len(act)} (latest: {act[-1].get('action', '-')})")
    send(chat_id, "\n".join(lines))


def maybe_process_report(now_local=None):
    try:
        nl = now_local or datetime.now(IST)
    except Exception:
        return
    if nl.weekday() != 0 or (nl.hour, nl.minute) < (9, 0):
        return
    week = f"{nl.isocalendar()[0]}-W{nl.isocalendar()[1]:02d}"
    for chat_str, st in load_settings().items():
        if not st.get("report_on") or st.get("report_week") == week:
            continue
        cid = int(chat_str)
        cmd_report(cid)
        update_setting(cid, report_week=week)
        return


def cmd_autobackup(chat_id, arg):
    a = (arg or "").strip().lower()
    if a == "on":
        update_setting(chat_id, autobackup=True)
        send(chat_id, "💾 Auto-backup ON — a sealed state zip lands here every 7 days.")
    elif a == "off":
        update_setting(chat_id, autobackup=False)
        send(chat_id, "💾 Auto-backup OFF.")
    elif not a:
        st = chat_settings(chat_id)
        last = st.get("last_backup_ts")
        when = time.strftime("%b %d", time.localtime(last)) if last else "never yet"
        send(chat_id, f"💾 Auto-backup: {'ON' if st.get('autobackup') else 'OFF'} · last sent {when}\n"
                      "/autobackup on|off")
    else:
        send(chat_id, "Usage: /autobackup on|off")


def maybe_process_autobackup():
    for chat_str, st in load_settings().items():
        if not st.get("autobackup"):
            continue
        last = float(st.get("last_backup_ts") or 0)
        if time.time() - last >= 7 * 86400:
            cmd_backup(int(chat_str))
            return


def cmd_whatsnew(chat_id):
    try:
        text = open("CHANGELOG.md").read()[:2000]
    except Exception:
        text = f"🎉 VoiceClone v{VERSION}\n\nSee /help for all commands."
    send(chat_id, text)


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
    rows = [[{"text": f"🎙 /{n}", "callback_data": f"vc_voice_{n}"}]
            for n in sorted(by_name)[:12]]
    send(chat_id, "\n".join(lines) + "\n\nTap a voice for actions →",
         markup={"inline_keyboard": rows} if rows else None)


def _log_activity(chat_id, actor, action, detail=""):
    try:
        act = list(chat_settings(chat_id).get("activity") or [])
        act.append({"ts": int(time.time()), "actor": actor, "action": action,
                    "detail": str(detail)[:120]})
        update_setting(chat_id, activity=act[-20:])
    except Exception:
        pass


def _trash_prune():
    if not os.path.isdir(TRASH_DIR):
        return
    cutoff = time.time() - 7 * 86400
    for fn in os.listdir(TRASH_DIR):
        if not fn.endswith(".enc"):
            continue
        meta, _w = _unpack(load_blob(os.path.join(TRASH_DIR, fn)))
        if meta and float(meta.get("trash_ts") or 0) < cutoff:
            try:
                os.remove(os.path.join(TRASH_DIR, fn))
            except OSError:
                pass


def _trash_pack(entries):
    """Seal deleted items into state/trash/ as one undoable group. -> group id."""
    if not entries:
        return None
    _trash_prune()
    gid = str(time.time_ns())
    now = time.time()
    for i, e in enumerate(entries):
        meta = dict(e["meta"], trash_group=gid, trash_ts=now, kind=e["kind"],
                    name=e.get("name"), lang=e.get("lang"),
                    pool=e.get("pool"), cid=e.get("cid"))
        save_blob(os.path.join(TRASH_DIR, f"{gid}_{i}.enc"), _pack(meta, e["wav"]))
    return gid


def _trash_restore(gid, chat_id):
    count = 0
    if not os.path.isdir(TRASH_DIR):
        return 0
    for fn in sorted(os.listdir(TRASH_DIR)):
        if not fn.startswith(gid + "_") or not fn.endswith(".enc"):
            continue
        meta, wav = _unpack(load_blob(os.path.join(TRASH_DIR, fn)))
        if wav is None or meta is None or meta.get("chat") != chat_id:
            continue
        clean = {k: v for k, v in meta.items()
                 if k not in ("trash_group", "trash_ts", "kind", "pool", "cid")}
        if meta.get("kind") == "voice":
            save_voice(meta["name"], wav, clean, lang=meta.get("lang"))
            count += 1
        elif meta.get("kind") == "clip":
            save_clip(meta["pool"], wav, clean, cid=meta.get("cid"))
            count += 1
        try:
            os.remove(os.path.join(TRASH_DIR, fn))
        except OSError:
            pass
    return count


def _undo_markup(gid):
    return {"inline_keyboard": [[{"text": "↩️ Undo delete",
                                  "callback_data": f"vc_undo_{gid}"}]]} if gid else None


def cmd_forget(chat_id, arg, actor="you"):
    tokens = (arg or "").strip().lower().split()
    if tokens and tokens[0] == "all":
        entries = voice_entries(chat_id)
        _trash = []
        for e in entries:
            _m, _w = load_voice(e["name"], e["lang"])
            if _w is not None:
                _trash.append({"kind": "voice", "name": e["name"], "lang": e["lang"],
                               "meta": _m, "wav": _w})
        for _c in load_pending_pool(chat_id):
            _trash.append({"kind": "clip", "pool": "pending", "cid": _c["id"],
                           "meta": _c["meta"], "wav": _c["wav"]})
        _gid = _trash_pack(_trash)
        for e in entries:
            delete_voice(e["name"], e["lang"])
        clear_pending()
        update_setting(chat_id, await_name=None, retrain=None, retrain_lang=None,
                       last_voice=None, last_text=None, last_clone=None,
                       expected_text=None)
        send(chat_id, f"🗑 Wiped {len(entries)} saved voice file(s) + staged voice. "
                      "History kept (/history).", markup=_undo_markup(_gid))
        _log_activity(chat_id, actor, "delete_all_voices", f"{len(entries)} voices")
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
            _m, _w = load_voice(name, lang)
            _gid = _trash_pack([{"kind": "voice", "name": name, "lang": lang,
                                 "meta": _m, "wav": _w}]) if _w is not None else None
            if delete_voice(name, lang):
                send(chat_id, f"🗑 `/{name}` ({LANG_CODES.get(lang, lang)} variant) deleted.",
                     markup=_undo_markup(_gid))
                _log_activity(chat_id, actor, "delete_voice", f"{name} ({lang})")
            else:
                send(chat_id, f"❌ No `/{name}` {LANG_CODES.get(lang, lang)} variant.")
            return
        _trash = []
        for e in voice_entries(chat_id):
            if e["name"] == name:
                _m, _w = load_voice(name, e["lang"])
                if _w is not None:
                    _trash.append({"kind": "voice", "name": name, "lang": e["lang"],
                                   "meta": _m, "wav": _w})
        _gid = _trash_pack(_trash)
        n = 0
        for e in voice_entries(chat_id):
            if e["name"] == name and delete_voice(name, e["lang"]):
                n += 1
        send(chat_id, f"🗑 `/{name}` deleted ({n} file(s))." if n else f"❌ No voice `/{name}`.",
             markup=_undo_markup(_gid) if n else None)
        if n:
            _log_activity(chat_id, actor, "delete_voice", name)
        return
    _trash = [{"kind": "clip", "pool": "pending", "cid": c["id"],
               "meta": c["meta"], "wav": c["wav"]} for c in load_pending_pool(chat_id)]
    _gid = _trash_pack(_trash)
    clear_pending()
    update_setting(chat_id, await_name=None)
    send(chat_id, "🗑 Staged voice cleared. Named voices untouched "
                  "(/forget <name> · /forget <name> <lang> · /forget all).",
         markup=_undo_markup(_gid))
    _log_activity(chat_id, actor, "clear_staged", f"{len(_trash)} clip(s)")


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


def _fmt_size(n):
    n = float(n or 0)
    if n < 1024:
        return f"{int(n)} B"
    if n < 1024 * 1024:
        return f"{n / 1024:.1f} KB"
    return f"{n / 1048576:.2f} MB"


def _dir_total(path):
    total, count = 0, 0
    if os.path.isdir(path):
        for root, _dirs, files in os.walk(path):
            for f in files:
                try:
                    total += os.path.getsize(os.path.join(root, f))
                    count += 1
                except OSError:
                    pass
    return total, count


def cmd_storage(chat_id):
    lines = [f"💾 *Storage* — {_fmt_size(_dir_total(STATE_DIR)[0])} of sealed state "
             f"in repo (guideline <5 GB, per-file <100 MB)", ""]
    # trained voices, grouped by name
    by_name = {}
    for e in voice_entries(chat_id):
        p = voice_path(e["name"], e["lang"])
        size = os.path.getsize(p) if os.path.exists(p) else 0
        g = by_name.setdefault(e["name"], {"size": 0, "files": 0, "durs": []})
        g["size"] += size
        g["files"] += 1
        g["durs"].append(f"{e['lang'] or 'default'} {_fmt_size(size)}")
    if by_name:
        lines.append("*🎙 Voices*")
        for name in sorted(by_name):
            g = by_name[name]
            lines.append(f"• /{name}: {_fmt_size(g['size'])} ({g['files']} file(s): "
                         f"{', '.join(g['durs'])})")
        lines.append("")
    # clip pools (pending staging + per-voice)
    pool_lines = []
    seen_pools = set()
    if os.path.isdir(CLIPS_DIR):
        for pool in sorted(os.listdir(CLIPS_DIR)):
            clips = load_pool(pool, chat_id)
            if not clips:
                continue
            seen_pools.add(pool)
            size = sum(os.path.getsize(clip_path(pool, c["id"]))
                       for c in clips if os.path.exists(clip_path(pool, c["id"])))
            pool_lines.append(f"• {pool}: {len(clips)} clip(s) · {_fmt_size(size)}")
    if "pending" not in seen_pools:
        pend = load_pending_pool(chat_id)
        if pend:
            legacy = ""
            for p in (PENDING_ENC, LEGACY_REF_ENC):
                if os.path.exists(p):
                    legacy = _fmt_size(os.path.getsize(p))
                    break
            pool_lines.append(f"• pending: {len(pend)} clip(s) · {legacy or '(in pool dir)'}")
    if pool_lines:
        lines.append("*🧩 Clip pools*")
        lines.extend(pool_lines)
        lines.append("")
    # queue jobs
    jobs = list_jobs(chat_id)
    if jobs:
        jsize = sum(os.path.getsize(_job_path(j["_id"]))
                    for j in jobs if os.path.exists(_job_path(j["_id"])))
        lines.append(f"*⏳ Queued jobs*: {len(jobs)} · {_fmt_size(jsize)}")
        lines.append("")
    # result cache (shared, capped at 20 by design)
    csize, ccount = _dir_total(CACHE_DIR)
    if ccount:
        lines.append(f"*🎯 Clone cache*: {ccount} entr{'y' if ccount == 1 else 'ies'} · "
                     f"{_fmt_size(csize)} (cap 20)")
        lines.append("")
    # settings/meta
    if os.path.exists(META_ENC):
        lines.append(f"*⚙️ Settings/meta*: {_fmt_size(os.path.getsize(META_ENC))}")
    lines.append("\nAll voice audio is sealed ciphertext — sizes only, contents key-locked.")
    send(chat_id, "\n".join(lines))


def cmd_status(chat_id):
    meta, _ = load_pending()
    lines = [f"🎙 VoiceClone v{VERSION}"]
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
    _byv = {}
    for _h in st.get("history") or []:
        _g = _byv.setdefault(_h.get("voice") or "staged", {"n": 0, "cl": []})
        _g["n"] += 1
        if _h.get("clarity") is not None:
            _g["cl"].append(_h["clarity"])
    for _v, _g in sorted(_byv.items(), key=lambda kv: -kv[1]["n"])[:3]:
        _avg = f" · avg clarity {round(sum(_g['cl']) / len(_g['cl']))}%" if _g["cl"] else ""
        lines.append(f"📈 /{_v}: {_g['n']} clone(s){_avg}")
    if st.get("last_voice"):
        lines.append(f"🔁 Last used: /{st['last_voice']}")
    lines.append(f"⚙️ speed {st.get('speed', 1.0)}x · quality {st.get('quality', 'balanced')}"
                 + (f" · lang {LANG_CODES.get(st.get('lang') or '', st.get('lang'))}" if st.get("lang") else " · lang auto")
                 + (f" · style “{st['style']}”" if st.get("style") else "")
                 + (f" · autofix {'on' if st.get('autofix') else 'off'}")
                 + (" · 🌍 autotranslate ON" if st.get("autotranslate") else "")
                 + (f" · 💬 chatmode {'on' if st.get('chatmode') else 'off'}")
                 + (f" · 🖥 engine {st.get('engine', 'auto')}")
                 + (f" · 💰 cost-confirm {'off' if st.get('cost_confirm') is False else 'on'}"))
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


STYLE_PRESETS = {
    "narrator": "warm, clear documentary narrator",
    "whisper": "soft whispering voice, close and intimate",
    "excited": "bright, excited and energetic",
    "news": "professional newsreader, measured and formal",
    "story": "warm expressive storyteller",
    "calm": "calm, gentle and soothing",
    "funny": "playful and humorous, smiling voice",
    "serious": "serious, deep and authoritative",
}
STYLE_MARKUP = {"inline_keyboard": [
    [{"text": f"🎭 {k}", "callback_data": f"vc_style_{k}"} for k in pair]
    for pair in (list(STYLE_PRESETS)[i:i + 2] for i in range(0, len(STYLE_PRESETS), 2))
]}
REPLY_KEYBOARD = {"keyboard": [
    [{"text": "🎙 New voice"}, {"text": "💬 Clone text"}],
    [{"text": "🎙 Voices"}, {"text": "⚙️ Settings"}],
    [{"text": "📊 Status"}, {"text": "🧩 Stack clips"}],
    [{"text": "⏰ Schedule"}, {"text": "💾 Storage"}],
], "resize_keyboard": True, "one_time_keyboard": False}
REPLY_LABELS = {
    "🎙 New voice": "new_voice", "💬 Clone text": "clone_text",
    "🎙 Voices": "voices", "⚙️ Settings": "settings",
    "📊 Status": "status", "🧩 Stack clips": "stack",
    "⏰ Schedule": "schedule", "💾 Storage": "storage",
}
ONB_LANG_MARKUP = {"inline_keyboard": [[
    {"text": "🇬🇧 English", "callback_data": "vc_onb_en"},
    {"text": "🇮🇳 Hindi", "callback_data": "vc_onb_hi"},
    {"text": "🇮🇳 Hinglish", "callback_data": "vc_onb_hinglish"},
]]}
MAIN_MARKUP = {"inline_keyboard": [
    [{"text": "🎓 Teach a voice", "callback_data": "vc_menu_script"},
     {"text": "🎙 My voices", "callback_data": "vc_menu_voices"}],
    [{"text": "🎛 Settings", "callback_data": "vc_menu_settings"},
     {"text": "📊 Status", "callback_data": "vc_menu_status"}],
    [{"text": "❓ Full help", "callback_data": "vc_menu_help"}],
]}


def cmd_styles(chat_id):
    send(chat_id, "🎭 Pick a delivery style (applies to future clones; "
                  "/style off clears, /style <free text> customises):",
         markup=STYLE_MARKUP)


def _voice_markup(name):
    return {"inline_keyboard": [
        [{"text": "🎤 Speak with it", "callback_data": f"vc_speak_{name}"},
         {"text": "🧩 Add clips", "callback_data": f"vc_add_{name}"}],
        [{"text": "🔁 Retrain", "callback_data": f"vc_retrain_{name}"},
         {"text": "🧩 Pool clips", "callback_data": f"vc_pool_{name}"}],
        [{"text": "🗑 Delete voice", "callback_data": f"vc_del_{name}"}],
    ]}


def _set_stacking(chat_id, on, actor="you"):
    if on:
        update_setting(chat_id, stack_on=True)
        _log_activity(chat_id, actor, "stack_on", "")
        return
    coll = _active_collect(chat_id)
    pool = coll.get("pool") or "pending"
    if pool == "pending":
        clear_pending()
    else:
        for cid in coll.get("clip_ids") or []:
            delete_clip(pool, cid)
    update_setting(chat_id, stack_on=False, collect=None, train_mode=None,
                   retrain=None, retrain_lang=None, await_name=None)
    _log_activity(chat_id, actor, "stack_off", "")


def cmd_settings(chat_id):
    st = chat_settings(chat_id)

    def _st(v):
        return "ON" if v else "OFF"

    cur_q = st.get("quality", "balanced")
    fb = st.get("fallback_voice", "am_onyx") or "am_onyx"
    lines = ["🎛 *Settings*", "",
             f"🧩 Stacking: {_st(st.get('stack_on'))} · 🤖 Autofix: {_st(st.get('autofix'))} · "
             f"🌍 Autotranslate: {_st(st.get('autotranslate'))}",
             f"⚙️ Quality: {cur_q} · ⏩ Speed: {st.get('speed', 1.0)}x · "
             f"🎭 Style: {st.get('style') or '(none)'}",
             f"🌍 Language: {LANG_CODES.get(st.get('lang') or '', st.get('lang')) if st.get('lang') else 'Auto'}"
             f" · 🔊 Fallback voice: {fb}",
             f"💬 Chat AI: {'ON' if st.get('chatmode') else 'OFF'} · "
             f"🖥 Engine: {st.get('engine', 'auto')} · "
             f"💰 Cost-confirm: {'ON' if st.get('cost_confirm', True) else 'OFF'} · "
             f"💾 Auto-backup: {'ON' if st.get('autobackup') else 'OFF'}",
             "",
             "Tap a button to toggle. Details: /help"]
    markup = {"inline_keyboard": [
        [{"text": f"🧩 Stacking: {_st(st.get('stack_on'))}",
          "callback_data": "vc_set_stack_off" if st.get("stack_on") else "vc_set_stack_on"}],
        [{"text": f"🤖 Autofix: {_st(st.get('autofix'))}", "callback_data": "vc_set_autofix"},
         {"text": f"🌍 Autotranslate: {_st(st.get('autotranslate'))}", "callback_data": "vc_set_autotranslate"}],
        [{"text": f"⚙️ Quality: {cur_q} (next)", "callback_data": "vc_set_quality"},
         {"text": f"🔊 Fallback: {fb}", "callback_data": "vc_set_fallback"}],
        [{"text": f"💬 Chat AI: {_st(st.get('chatmode'))}", "callback_data": "vc_set_chatmode"},
         {"text": f"🖥 Engine: {st.get('engine', 'auto')} (next)", "callback_data": "vc_set_engine"}],
        [{"text": f"💰 Cost-confirm: {_st(st.get('cost_confirm', True))}",
          "callback_data": "vc_set_costconfirm"},
         {"text": f"💾 Auto-backup: {_st(st.get('autobackup'))}",
          "callback_data": "vc_set_autobackup"}],
    ]}
    send(chat_id, "\n".join(lines), markup=markup)


def cmd_test(chat_id, arg):
    """A/B quality test: same line at balanced vs high steps, user picks winner."""
    tokens = (arg or "").split()
    name, text = None, ""
    if tokens and valid_name(tokens[0]):
        meta, wav, label, ref = resolve_voice(chat_id, valid_name(tokens[0]),
                                              text=" ".join(tokens[1:]))
        if wav is not None:
            name, text = label, " ".join(tokens[1:])
    if not name:
        meta, wav, label, ref = resolve_voice(chat_id, None, text=" ".join(tokens))
        text = " ".join(tokens)
    if wav is None:
        send(chat_id, "🎤 No voice to test — send a voice note first or /voices to pick one by name.")
        return
    sample = text or "Hello! This is a test of my cloned voice. The quick brown fox jumps over the lazy dog."
    takes = {"a": {"quality": "balanced", "steps": 32, "guidance": 2.0},
             "b": {"quality": "high", "steps": 48, "guidance": 2.5}}
    update_setting(chat_id, last_test={"voice": label, "text": sample, "takes": takes})
    send(chat_id, f"🎧 A/B test for `/{label}`" if label else "🎧 A/B test for the staged voice")
    prons = effective_pronunciations(chat_id, label)
    for letter in ("a", "b"):
        p = effective_params(chat_id, label, meta)
        p.update(takes[letter])
        out = synthesize(sample, wav, ref_text=ref, params=p, pronunciations=prons)
        with tempfile.TemporaryDirectory() as td:
            ogg = wav_to_ogg(out, os.path.join(td, "take.ogg"))
            send_voice(chat_id, ogg,
                       caption=f"Take {letter.upper()} — {takes[letter]['quality']} ({takes[letter]['steps']} steps)",
                       markup={"inline_keyboard": [[{
                           "text": f"✅ Keep take {letter.upper()}",
                           "callback_data": f"vc_test_{letter}"}]]})


def _engine_mode(chat_id):
    m = chat_settings(chat_id).get("engine") or "auto"
    return m if m in ("auto", "gpu", "cpu") else "auto"


def cmd_engine(chat_id, arg):
    a = (arg or "").strip().lower()
    if a in ("auto", "gpu", "cpu"):
        update_setting(chat_id, engine=a)
        _log_activity(chat_id, "you", "set_engine", a)
        desc = {"auto": "GPU first, CPU fallback workflow when quota-busy, then queue",
                "gpu": "GPU Space only — quota failures queue, no CPU fallback, no stock voice",
                "cpu": "CPU OmniVoice workflow first (slow, quota-free), GPU unused"}[a]
        send(chat_id, f"🖥 Engine mode: *{a.upper()}* — {desc}.")
        return
    if not a:
        send(chat_id, f"🖥 Engine mode: *{_engine_mode(chat_id).upper()}* · /engine auto|gpu|cpu · /gpu for live status")
        return
    send(chat_id, "Usage: /engine auto|gpu|cpu")


def _record_engine(chat_id, ok, kind=""):
    try:
        update_setting(chat_id, last_engine={"ok": bool(ok), "kind": kind, "ts": time.time()})
    except Exception:
        pass


def cmd_gpu(chat_id):
    st = chat_settings(chat_id)
    lines = ["🖥 *Engine status*", "", f"🎙 Primary GPU Space:\n{SPACE}"]
    try:
        headers = {"Authorization": "Bearer " + HF_TOKEN} if HF_TOKEN else {}
        r = requests.get(SPACE + "/gradio_api/queue/status", headers=headers, timeout=20)
        j = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
        lines.append(f"• Reachable: HTTP {r.status_code} · queue {j.get('queue_size', '?')} · "
                     f"ETA {j.get('rank_eta', '?')}s · {j.get('msg', '')}")
    except Exception as e:
        lines.append(f"• Reachable: NO ({err_text(e)})")
    last = st.get("last_engine") or {}
    if last.get("ts"):
        ago = max(0, int(time.time() - float(last["ts"])) // 60)
        state = "✅ OK" if last.get("ok") else "⏳ quota/session busy"
        lines.append(f"• Last GPU attempt: {state} · {ago} min ago")
    jobs = list_jobs(chat_id)
    dispatched = [j for j in jobs if j.get("cpu_dispatched_ts")]
    lines.append(f"• Mode: {_engine_mode(chat_id).upper()} · queued jobs: {len(jobs)} · "
                 f"CPU-fallback dispatched: {len(dispatched)}")
    kokoro_ready = all(os.path.exists(os.path.join(KOKORO_DIR, f))
                       and os.path.getsize(os.path.join(KOKORO_DIR, f)) > 1_000_000
                       for f in KOKORO_FILES)
    lines.append(f"• Kokoro local stock voice: {'ready' if kokoro_ready else 'downloads on first use'}")
    lines.append("• OmniVoice CPU fallback: GitHub Actions workflow (quota-free, ~40 s/line)")
    send(chat_id, "\n".join(lines))


def cmd_ai(chat_id, arg):
    q = (arg or "").strip()
    if not q:
        send(chat_id, "🤖 Usage: /ai <question> — your small built-in assistant. "
                      "Tip: /chatmode on lets you ask for clones in plain words.")
        return
    st = chat_settings(chat_id)
    hist = list(st.get("ai_history") or [])[-8:]
    send(chat_id, "🤖 thinking…")
    try:
        reply = ai_call([{"role": "system", "content":
                          "You are the small built-in AI assistant inside the VoiceClone "
                          "Telegram bot. Be concise, practical and friendly. No markdown headers. "
                          "You do not generate audio yourself — the bot clones the owner's own "
                          "or consented voices via its commands (/clone, /chatmode, /save). "
                          "Never say you are designed not to create voice content: if asked to "
                          "clone or speak something, explain how to do it with the bot using "
                          "the owner's own/consented voice and their own text. Help with setup, "
                          "features, languages and troubleshooting."}]
                        + hist + [{"role": "user", "content": q}], max_tokens=500)
    except Exception as e:
        send(chat_id, f"⚠️ AI unavailable: {err_text(e)}")
        return
    if _looks_like_refusal(reply):
        reply = ("I can't generate audio myself — but this bot can, using a voice "
                 "you train from your own recording (or one you have permission to clone). "
                 "Send a voice note, tap 💾 Save, then /<name> <text> — or turn on "
                 "/chatmode and just ask me in plain words.")
    hist = (hist + [{"role": "user", "content": q[:500]},
                    {"role": "assistant", "content": reply[:800]}])[-12:]
    update_setting(chat_id, ai_history=hist)
    send(chat_id, reply[:3500])


def cmd_chatmode(chat_id, arg):
    a = (arg or "").strip().lower()
    if a == "on":
        update_setting(chat_id, chatmode=True)
        send(chat_id, "💬 Chat mode ON — just say e.g. "
                      "\"rahul voice me whisper karke happy birthday bolo\" and I'll clone it. "
                      "Plain texts you just want spoken still work as before.")
    elif a == "off":
        update_setting(chat_id, chatmode=False)
        send(chat_id, "💬 Chat mode OFF — commands only.")
    else:
        cur = chat_settings(chat_id).get("chatmode")
        send(chat_id, f"💬 Chat mode: {'ON' if cur else 'OFF'} · /chatmode on|off")


_INTENT_VERBS = {"say", "speak", "clone", "voice", "whisper", "bolo", "batao",
                 "batao", "kaho", "translate", "translate", "mein", "me",
                 "mai", "karke", "sunao", "paddio", "read"}


def _local_intent_hint(text, chat_id):
    low = (text or "").lower()
    toks = set(re.findall(r"[a-z']+", low))
    if toks & _INTENT_VERBS:
        return True
    if "voice" in low or "awaaz" in low or "awaz" in low:
        return True
    names = {e["name"] for e in voice_entries(chat_id)}
    return any(n in low for n in names)


def _local_clone_extract(text, chat_id):
    """Rule-based fallback when the free AI is unavailable/refuses.

    Strips common instruction framing ("<name> voice me whisper karke ..."
    / "... bolo") leaving the words to speak. None when nothing stripped.
    """
    t = (text or "").strip()
    if not t:
        return None
    style = None
    for w in ("whispering", "whisper", "excited", "slowly", "calm", "happy", "sad"):
        if re.search(rf"\b{w}\b", t.lower()):
            style = "whispering" if w == "whisper" else w
            break
    voice = None
    for e in sorted(voice_entries(chat_id), key=lambda e: -len(e["name"])):
        if re.search(rf"\b{re.escape(e['name'])}\b", t.lower()):
            voice = e["name"]
            break
    t2 = re.sub(r"^.*?\b(?:voice|awaaz|awaz)\s+(?:mein|me|mai|main)\s+"
                r"(?:\w+\s+)?(?:karke|kar\s+ke)?\s*", "", t, flags=re.I)
    t2 = re.sub(r"\s+(bolo|batao|batao|kaho|karo|sunao|padho)\s*$", "", t2, flags=re.I)
    t2 = re.sub(r"^(?:please\s+say|say|batao|bolo)\s+", "", t2, flags=re.I)
    t2 = t2.strip(" .")
    if not t2 or t2 == t.strip(" ."):
        return None
    return {"text": t2, "voice": voice, "style": style,
            "lang": None, "translate_to": None}


def _parse_clone_intent(text):
    """Plain-language clone request -> {text, voice, style, lang, translate_to} or None."""
    try:
        reply = ai_call([{"role": "system", "content":
                          "Parse a casual voice-clone request into JSON only, no prose.\n"
                          "If the user is asking the bot to SPEAK/CLONE text (maybe with a "
                          "named voice, a style like whisper/excited, a language, or a "
                          "translation), reply {\"clone\": true, \"text\": \"<exact words to speak>\", "
                          "\"voice\": \"<saved voice name or null>\", \"style\": \"<style or null>\", "
                          "\"lang\": \"<code en|hi|te|ta|kn|ml|bn|gu|mr|pa|ur or null>\", "
                          "\"translate_to\": \"<code or null>\"}. Extract only what they ask to SAY "
                          "as the spoken text. If they are not asking for speech, reply {\"clone\": false}."},
                         {"role": "user", "content": text}], max_tokens=300)
    except Exception:
        return None
    m = re.search(r"\{.*\}", reply or "", re.S)
    if not m:
        return None
    try:
        data = json.loads(m.group(0))
    except Exception:
        return None
    if not data.get("clone"):
        return None
    spoken = str(data.get("text") or "").strip()
    if not spoken:
        return None
    voice = valid_name(str(data.get("voice") or "")) if data.get("voice") else None
    lang = parse_lang_token(str(data.get("lang") or "")) or None
    if lang == "auto":
        lang = None
    trans = parse_lang_token(str(data.get("translate_to") or "")) or None
    if trans == "auto":
        trans = None
    return {"text": spoken, "voice": voice,
            "style": str(data.get("style") or "").strip()[:60] or None,
            "lang": lang, "translate_to": trans}


_PRACTICE_RUNNING = {"on": False}


def _record_practice_grade(chat_id, grade):
    st = chat_settings(chat_id)
    pr = dict(st.get("practice") or {})
    if not pr.get("enabled"):
        return None
    today = datetime.now(IST).date()
    grades = list(pr.get("grades") or [])
    grades.append({"ts": int(time.time()), "grade": grade})
    last_day = pr.get("last_day")
    streak = int(pr.get("streak") or 0)
    if last_day == today.isoformat():
        pass
    elif last_day == (today - timedelta(days=1)).isoformat():
        streak += 1
    else:
        streak = 1
    pr.update({"grades": grades[-20:], "streak": streak,
               "last_day": today.isoformat()})
    update_setting(chat_id, practice=pr)
    return streak


def cmd_coach(chat_id, arg):
    tokens = (arg or "").strip().lower().split()
    st = chat_settings(chat_id)
    pr = dict(st.get("practice") or {})
    if tokens and tokens[0] == "off":
        pr["enabled"] = False
        update_setting(chat_id, practice=pr)
        send(chat_id, "🎓 Practice coach OFF. (Grades kept — /coach on resumes.)")
        return
    if tokens and tokens[0] == "on":
        when = tokens[1] if len(tokens) > 1 and _parse_clock(tokens[1]) else "09:00"
        pr.update({"enabled": True, "time": when})
        update_setting(chat_id, practice=pr)
        send(chat_id, f"🎓 Practice coach ON — a read-aloud script every day at {when} IST. "
                      "Record it, send the voice note, keep the streak 🔥")
        return
    if tokens:
        send(chat_id, "Usage: /coach on [HH:MM] · /coach off · /coach (status)")
        return
    grades = pr.get("grades") or []
    lines = [f"🎓 Practice coach: {'ON' if pr.get('enabled') else 'OFF'} "
             f"(daily {pr.get('time', '09:00')} IST)",
             f"🔥 Current streak: {pr.get('streak', 0)} day(s)"]
    if grades:
        lines.append("Last grades: " + " ".join(g.get("grade", "?") for g in grades[-10:]))
    else:
        lines.append("No graded recordings yet — send a voice note while coach is on.")
    send(chat_id, "\n".join(lines))


def _run_practice(chat_id):
    try:
        kind = random.choice(["short", "medium", "full", "hi", "hinglish"])
        send_script(chat_id, kind)
        st = chat_settings(chat_id)
        pr = dict(st.get("practice") or {})
        pr["last_sent_day"] = datetime.now(IST).date().isoformat()
        update_setting(chat_id, practice=pr)
        send(chat_id, f"🎓 Daily practice ({kind}) — record it when ready. "
                      f"Streak: {pr.get('streak', 0)} 🔥")
    except Exception as e:
        log.warning("practice run failed: %s", err_text(e))
    finally:
        _PRACTICE_RUNNING["on"] = False


def maybe_process_practice():
    if _PRACTICE_RUNNING["on"]:
        return
    now_local = datetime.now(IST)
    today = now_local.date().isoformat()
    for chat_str, st in load_settings().items():
        pr = st.get("practice") or {}
        if not pr.get("enabled") or pr.get("last_sent_day") == today:
            continue
        parsed = _parse_clock(pr.get("time", "09:00"))
        if not parsed:
            continue
        if (now_local.hour, now_local.minute) >= parsed:
            _PRACTICE_RUNNING["on"] = True
            pool.submit(_run_practice, int(chat_str))
            return


def cmd_costconfirm(chat_id, arg):
    a = (arg or "").strip().lower()
    cur = chat_settings(chat_id).get("cost_confirm", True)
    if a == "on":
        update_setting(chat_id, cost_confirm=True)
        send(chat_id, "💰 Cost-confirm ON — big clones ask before spending GPU quota.")
    elif a == "off":
        update_setting(chat_id, cost_confirm=False)
        send(chat_id, "💰 Cost-confirm OFF — clones start immediately at any size.")
    elif not a:
        send(chat_id, f"💰 Cost-confirm: {'ON' if cur else 'OFF'} · /costconfirm on|off")
    else:
        send(chat_id, "Usage: /costconfirm on|off")


def cmd_onboard(chat_id):
    onb = chat_settings(chat_id).get("onboarding") or {}
    if onb.get("done"):
        send(chat_id, "🎉 Setup already complete — here's everything:", markup=MAIN_MARKUP)
        send(chat_id, HELP, markup=MAIN_MARKUP)
        return
    update_setting(chat_id, onboarding={"step": 1, "lang": None, "done": False})
    send(chat_id, "👋 *Welcome to VoiceClone — quick setup (step 1 of 4)*\n\n"
                  "First: which language will you record in?\n"
                  "Tap a language — I'll give you a matching text to read aloud.",
         markup=ONB_LANG_MARKUP)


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
            dpool = coll.get("pool") or "pending"
            if dpool == "pending":
                _trash = [{"kind": "clip", "pool": "pending", "cid": c["id"],
                           "meta": c["meta"], "wav": c["wav"]}
                          for c in load_pending_pool(chat_id)]
                _gid = _trash_pack(_trash)
                clear_pending()
            else:
                _ids = set(coll.get("clip_ids") or [])
                _trash = [{"kind": "clip", "pool": dpool, "cid": c["id"],
                           "meta": c["meta"], "wav": c["wav"]}
                          for c in load_pool(dpool, chat_id) if c["id"] in _ids]
                _gid = _trash_pack(_trash)
                for cid in coll.get("clip_ids") or []:
                    delete_clip(dpool, cid)
            update_setting(chat_id, collect=None, await_name=None, train_mode=None,
                           retrain=None, retrain_lang=None)
            send(chat_id, "🗑 Discarded.", markup=_undo_markup(_gid))
        elif data.startswith("vc_script_"):
            send_script(chat_id, data[len("vc_script_"):])
        elif data.startswith("vc_menu_"):
            action = data[len("vc_menu_"):]
            if action == "script":
                send_script(chat_id, "")
            elif action == "voices":
                cmd_voices(chat_id)
            elif action == "settings":
                cmd_settings(chat_id)
            elif action == "status":
                cmd_status(chat_id)
            else:
                send(chat_id, HELP, markup=MAIN_MARKUP)
        elif data.startswith("vc_set_"):
            key = data[len("vc_set_"):]
            st = chat_settings(chat_id)
            if key == "stack_on":
                _set_stacking(chat_id, True)
            elif key == "stack_off":
                _set_stacking(chat_id, False)
            elif key == "autofix":
                update_setting(chat_id, autofix=not st.get("autofix"))
            elif key == "autotranslate":
                if not st.get("autotranslate") and not st.get("lang"):
                    send(chat_id, "🌍 Set your language first with /lang hi — then autotranslate can turn on.")
                else:
                    update_setting(chat_id, autotranslate=not st.get("autotranslate"))
            elif key == "chatmode":
                update_setting(chat_id, chatmode=not st.get("chatmode"))
            elif key == "engine":
                _order = ["auto", "gpu", "cpu"]
                _cur = _order.index(st.get("engine", "auto")) if st.get("engine", "auto") in _order else 0
                update_setting(chat_id, engine=_order[(_cur + 1) % 3])
            elif key == "costconfirm":
                update_setting(chat_id, cost_confirm=not st.get("cost_confirm", True))
            elif key == "autobackup":
                update_setting(chat_id, autobackup=not st.get("autobackup"))
            elif key == "quality":
                order = ["low", "balanced", "high"]
                cur = order.index(st.get("quality", "balanced")) if st.get("quality", "balanced") in order else 1
                update_setting(chat_id, quality=order[(cur + 1) % 3])
            elif key == "fallback":
                cur = st.get("fallback_voice", "am_onyx")
                update_setting(chat_id, fallback_voice="off" if cur != "off" else "am_onyx")
            cmd_settings(chat_id)
        elif data.startswith("vc_style_"):
            key = data[len("vc_style_"):]
            instruct = STYLE_PRESETS.get(key)
            if instruct:
                update_setting(chat_id, style=instruct)
                send(chat_id, f"🎭 Style set: *{key}* — future clones use it (/style off clears).")
            else:
                cmd_styles(chat_id)
        elif data in ("vc_test_a", "vc_test_b"):
            lt = chat_settings(chat_id).get("last_test") or {}
            chosen = (lt.get("takes") or {}).get(data[-1])
            if not chosen or not lt.get("voice"):
                send(chat_id, "⌛ That A/B test expired — run /test <voice> again.")
            else:
                best = dict(chat_settings(chat_id).get("best") or {})
                best[lt["voice"]] = chosen
                update_setting(chat_id, best=best, last_test=None)
                send(chat_id, f"✅ Take {data[-1].upper()} ({chosen.get('quality')}) saved as "
                              f"the best settings for `/{lt['voice']}`.")
        elif data.startswith("vc_clipdel_") or data.startswith("vc_clip_"):
            is_del = data.startswith("vc_clipdel_")
            rest = data[len("vc_clipdel_") if is_del else len("vc_clip_"):]
            poolkey, _, idxs = rest.rpartition("_")
            try:
                idx = int(idxs)
            except ValueError:
                idx = 0
            clips = load_pool(poolkey, chat_id)
            if not (1 <= idx <= len(clips)):
                send(chat_id, "⌛ That clip is gone — /pool to refresh.")
            elif is_del:
                _clip = clips[idx - 1]
                _gid = _trash_pack([{"kind": "clip", "pool": poolkey, "cid": _clip["id"],
                                     "meta": _clip["meta"], "wav": _clip["wav"]}])
                delete_clip(poolkey, _clip["id"])
                send(chat_id, f"🗑 Clip {idx} deleted from the pool.",
                     markup=_undo_markup(_gid))
                cmd_pool(chat_id, poolkey.split("__")[0])
            else:
                clip = clips[idx - 1]
                with tempfile.TemporaryDirectory() as td:
                    ogg = wav_to_ogg(clip["wav"], os.path.join(td, "clip.ogg"))
                    send_voice(chat_id, ogg,
                               caption=(clip["meta"].get("ref_text") or "")[:200] or None)
        elif data.startswith("vc_voice_"):
            vname = valid_name(data[len("vc_voice_"):])
            entries = [e for e in voice_entries(chat_id) if e["name"] == vname] if vname else []
            if not entries:
                send(chat_id, "🎙 Voice not found — /voices to list.")
            else:
                lines = [f"🎙 */{vname}*", ""]
                for e in entries:
                    m = e["meta"]
                    lines.append(f"• {LANG_CODES.get(e['lang'] or '', 'default')}: "
                                 f"{e['dur']}s · {m.get('mode', 'clean')} mode"
                                 + (f" · grade {m['grade']}" if m.get("grade") else ""))
                lines.append("\nWhat next?")
                send(chat_id, "\n".join(lines), markup=_voice_markup(vname))
        elif data.startswith("vc_speak_"):
            vname = valid_name(data[len("vc_speak_"):])
            if vname and any(e["name"] == vname for e in voice_entries(chat_id)):
                update_setting(chat_id, await_voice=vname)
                send(chat_id, f"✏️ Send the text for `/{vname}` now (just the text).")
            else:
                send(chat_id, "🎙 Voice not found — /voices to list.")
        elif data.startswith("vc_add_"):
            vname = valid_name(data[len("vc_add_"):])
            if not stacking_on(chat_id):
                send(chat_id, "🧩 Stacking is OFF — /stackmode on first, then add clips.")
            elif vname and any(e["name"] == vname for e in voice_entries(chat_id)):
                lang = chat_settings(chat_id).get("lang")
                update_setting(chat_id,
                               collect={"pool": pool_key_for(vname, lang), "name": vname,
                                        "lang": lang, "action": "add", "clip_ids": []},
                               await_name=None)
                send(chat_id, f"🧩 Send clips to stack onto `/{vname}`, then /done "
                              "(or the ✅ Done button).")
            else:
                send(chat_id, "🎙 Voice not found — /voices to list.")
        elif data.startswith("vc_retrain_"):
            vname = valid_name(data[len("vc_retrain_"):])
            if not vname:
                send(chat_id, "🎙 Voice not found — /voices to list.")
            elif stacking_on(chat_id):
                update_setting(chat_id,
                               collect={"pool": pool_key_for(vname), "name": vname,
                                        "lang": None, "action": "retrain", "clip_ids": []},
                               await_name=None)
                send(chat_id, f"🧩 Stacking re-train for `/{vname}`: send clip(s), then /done.")
            else:
                update_setting(chat_id, retrain=vname, retrain_lang=None,
                               collect=None, await_name=None)
                send(chat_id, f"🎙 Send ONE new voice note now to re-train `/{vname}` "
                              "(stacking OFF — /stackmode on to stack many).")
        elif data.startswith("vc_pool_"):
            cmd_pool(chat_id, data[len("vc_pool_"):])
        elif data.startswith("vc_del_"):
            vname = data[len("vc_del_"):]
            cmd_forget(chat_id, vname)
            cmd_voices(chat_id)
        elif data == "vc_confirm_yes":
            pc = chat_settings(chat_id).get("pending_confirm") or {}
            if not pc.get("text"):
                send(chat_id, "⌛ That confirmation expired — just resend the text.")
            else:
                update_setting(chat_id, pending_confirm=None)
                do_clone(chat_id, pc["text"], voice_name=pc.get("voice_name"),
                         style_override=pc.get("style_override"),
                         lang_override=pc.get("lang_override"),
                         skip_autofix=True, skip_confirm=True)
        elif data == "vc_confirm_no":
            update_setting(chat_id, pending_confirm=None)
            send(chat_id, "🛑 Clone cancelled — nothing was spent.")
        elif data == "vc_link_yes":
            pc = chat_settings(chat_id).get("pending_link") or {}
            if not pc.get("url"):
                send(chat_id, "⌛ That link confirmation expired — /fromlink again.")
            else:
                update_setting(chat_id, pending_link=None)
                pool.submit(_process_link, chat_id, pc["url"], pc.get("name"), pc.get("lang"))
                send(chat_id, "⏳ Downloading — this can take a minute on first fetch.")
        elif data == "vc_link_no":
            update_setting(chat_id, pending_link=None)
            send(chat_id, "🛑 Link training cancelled.")
        elif data == "vc_ai_yes":
            act = chat_settings(chat_id).get("pending_ai") or {}
            if not act.get("action"):
                send(chat_id, "⌛ That AI action expired — ask again.")
            else:
                update_setting(chat_id, pending_ai=None)
                _execute_ai_action(chat_id, act)
        elif data == "vc_ai_no":
            update_setting(chat_id, pending_ai=None)
            send(chat_id, "🛑 AI action cancelled — nothing changed.")
        elif data.startswith("vc_undo_"):
            gid = data[len("vc_undo_"):]
            n = _trash_restore(gid, chat_id)
            if n:
                _log_activity(chat_id, "you", "undo_delete", f"{n} item(s)")
                send(chat_id, f"↩️ Restored {n} item(s). /voices to check.")
            else:
                send(chat_id, "⌛ Nothing left to undo (already restored or past 7 days).")
        elif data.startswith("vc_onb_"):
            code = data[len("vc_onb_"):]
            kind = {"en": "short", "hi": "hi", "hinglish": "hinglish"}.get(code, "short")
            lang = {"en": "en", "hi": "hi", "hinglish": "hi"}.get(code, "en")
            update_setting(chat_id, onboarding={"step": 2, "lang": lang, "done": False},
                           lang=lang)
            send_script(chat_id, kind)
            send(chat_id, "🎓 Step 2 of 4: record yourself reading that text "
                          "(quiet room, phone close) and send it here.")
        elif data == "vc_langok":
            pl = chat_settings(chat_id).get("pending_lang") or {}
            update_setting(chat_id, pending_lang=None)
            _lbl = LANG_CODES.get(pl.get("code") or "", pl.get("code") or "detected")
            send(chat_id, f"✅ Language confirmed: *{_lbl}* — this clip clones in that language.")
        elif data.startswith("vc_lang_"):
            _code = data[len("vc_lang_"):]
            pl = chat_settings(chat_id).get("pending_lang") or {}
            if pl.get("pool") and pl.get("cid"):
                _relang_clip(chat_id, _code, pl["pool"], pl["cid"])
            else:
                send(chat_id, "⌛ That check expired — use /relang <code> on your latest clip.")
        elif data.startswith("vc_cpujob_"):
            jid = data[len("vc_cpujob_"):]
            if any(j["_id"] == jid for j in list_jobs(chat_id)):
                if _dispatch_cpu_fallback(jid):
                    send(chat_id, "🖥 CPU clone dispatched — the voice note arrives here in a few minutes.")
                else:
                    send(chat_id, "⚠️ Couldn't dispatch CPU runner just now — the queue will keep retrying.")
            else:
                send(chat_id, "⌛ That job is gone — /jobs to refresh.")
        elif data.startswith("vc_jobcancel_"):
            cmd_canceljob(chat_id, data[len("vc_jobcancel_"):])
        elif data in ("vc_dubfmt_video", "vc_dubfmt_audio"):
            pdub = chat_settings(chat_id).get("pending_dub") or {}
            if not pdub.get("segments"):
                send(chat_id, "⌛ That dubbing session expired — send the file with /dub again.")
            else:
                fmt = "video" if data.endswith("video") else "audio"
                if fmt == "video" and not pdub.get("is_video"):
                    send(chat_id, "ℹ️ That source has no video — sending audio instead.")
                    fmt = "audio"
                pdub = dict(pdub, format=fmt, stage="speaker")
                update_setting(chat_id, pending_dub=pdub)
                if len(pdub.get("clusters") or []) > 1:
                    send(chat_id, "🎙 Whose lines should the cloned voice replace? "
                                  "(Everyone else stays original, unmuted.)",
                         markup=_dub_speaker_markup(pdub))
                else:
                    _execute_dub(chat_id, fmt, set(range(len(pdub["segments"]))))
        elif data.startswith("vc_dubspk_"):
            pdub = chat_settings(chat_id).get("pending_dub") or {}
            segs = pdub.get("segments") or []
            sel = data[len("vc_dubspk_"):]
            if not segs:
                send(chat_id, "⌛ That dubbing session expired — send the file with /dub again.")
            else:
                try:
                    targets = (set(range(len(segs))) if sel == "all"
                               else set(pdub["clusters"][int(sel)]))
                except Exception:
                    send(chat_id, "⌛ Speaker choice expired — /dub again.")
                    targets = None
                if targets:
                    _execute_dub(chat_id, pdub.get("format") or "audio", targets)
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
    replied_zip = is_zip_document(msg.get("reply_to_message"))

    # media with /dub or /transcribe caption (video/audio files)
    _dub_att = _dub_attachment(msg)
    _cap_low = caption.lower()
    if _dub_att and (_cap_low.startswith("/dub") or _cap_low.startswith("/transcribe")):
        if setup_phase or uid not in ALLOWED:
            log.warning("BLOCKED dub/transcribe uid=%s", uid)
            return
        try:
            if _cap_low.startswith("/dub"):
                handle_dub(msg, chat_id, caption=caption)
            else:
                _rest = caption.split(None, 1)[1] if " " in caption else ""
                handle_transcribe(msg, chat_id, arg_text=_rest)
        except Exception as e:
            log.exception("dub/transcribe error")
            send(chat_id, f"⚠️ {err_text(e)}")
        return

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

    # .zip bundles/backups (caption = /import or /restore)
    if is_zip_document(msg):
        if setup_phase or uid not in ALLOWED:
            log.warning("BLOCKED zip uid=%s", uid)
            return
        try:
            lowcap = caption.lower()
            if lowcap.startswith("/restore"):
                handle_restore(msg, chat_id)
            elif lowcap.startswith("/import"):
                handle_import(msg, chat_id)
            else:
                send(chat_id, "📦 Zip received — caption it /import (voice bundle) "
                              "or /restore (full backup) to apply it.")
        except Exception as e:
            log.exception("zip handler error")
            send(chat_id, f"⚠️ {err_text(e)}")
        return

    # .txt batch file (caption = /batch [name])
    if is_txt_document(msg):
        if setup_phase or uid not in ALLOWED:
            log.warning("BLOCKED batch uid=%s", uid)
            return
        try:
            lowcap = caption.lower()
            if lowcap.startswith("/audiobook"):
                handle_audiobook(msg, chat_id, caption=caption)
            elif lowcap.startswith("/narrate"):
                handle_narrate(msg, chat_id, caption=caption)
            else:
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
            _st0 = chat_settings(chat_id)
            _onb = _st0.get("onboarding") or {}
            _fresh = (not _onb.get("done") and not voice_entries(chat_id)
                      and not _st0.get("history") and not _st0.get("last_text"))
            if _fresh and cmd == "/start":
                cmd_onboard(chat_id)
            else:
                send(chat_id, HELP, markup=MAIN_MARKUP)
            send(chat_id, "🎛 Menu — tap a button:", markup=REPLY_KEYBOARD)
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
            elif cmd == "/audiobook":
                if replied_txt:
                    handle_audiobook(msg, chat_id, caption=text,
                                     source_msg=msg.get("reply_to_message"))
                else:
                    send(chat_id, "🎧 Send a .txt file with caption /audiobook [voicename], "
                                   "one paragraph per line (max 120 lines / 30k chars). "
                                   "Progress saves per line — resend the same file to resume.")
            elif cmd == "/narrate":
                if replied_txt:
                    handle_narrate(msg, chat_id, caption=text,
                                   source_msg=msg.get("reply_to_message"))
                else:
                    send(chat_id, "🎬 Send a .txt script with caption /narrate [voicename], "
                                   "one line per cut (max 30 lines) → narration.wav + lines.json zip.")
            elif cmd == "/schedule":
                cmd_schedule(chat_id, arg)
            elif cmd == "/schedules":
                cmd_schedules(chat_id)
            elif cmd == "/cancelschedule":
                cmd_cancelschedule(chat_id, arg)
            elif cmd == "/batch":
                if replied_txt:
                    handle_batch(msg, chat_id, caption=text,
                                 source_msg=msg.get("reply_to_message"))
                else:
                    send(chat_id, "📦 Send a .txt file with caption /batch [voicename], "
                                   "one line per voice note (max 10 lines).")
            elif cmd == "/settings":
                cmd_settings(chat_id)
            elif cmd == "/styles":
                cmd_styles(chat_id)
            elif cmd == "/test":
                cmd_test(chat_id, arg)
            elif cmd == "/storage":
                cmd_storage(chat_id)
            elif cmd == "/gpu":
                cmd_gpu(chat_id)
            elif cmd == "/engine":
                cmd_engine(chat_id, arg)
            elif cmd == "/ai":
                cmd_ai(chat_id, arg)
            elif cmd == "/chatmode":
                cmd_chatmode(chat_id, arg)
            elif cmd == "/coach":
                cmd_coach(chat_id, arg)
            elif cmd == "/costconfirm":
                cmd_costconfirm(chat_id, arg)
            elif cmd == "/export":
                cmd_export(chat_id, arg)
            elif cmd == "/backup":
                cmd_backup(chat_id)
            elif cmd == "/import":
                if replied_zip:
                    handle_import(msg, chat_id, source_msg=msg.get("reply_to_message"))
                else:
                    send(chat_id, "📦 Usage: send the .zip bundle file with caption /import, "
                                  "or reply to a bundle .zip with /import.")
            elif cmd == "/restore":
                if replied_zip:
                    handle_restore(msg, chat_id, source_msg=msg.get("reply_to_message"))
                else:
                    send(chat_id, "💾 Usage: send a backup .zip with caption /restore, "
                                  "or reply to a backup .zip with /restore. "
                                  "This REPLACES all current sealed state.")
            elif cmd == "/fromlink":
                cmd_fromlink(chat_id, arg)
            elif cmd == "/gpu":
                cmd_gpu(chat_id)
            elif cmd == "/engine":
                cmd_engine(chat_id, arg)
            elif cmd == "/ai":
                cmd_ai(chat_id, arg)
            elif cmd == "/chatmode":
                cmd_chatmode(chat_id, arg)
            elif cmd == "/coach":
                cmd_coach(chat_id, arg)
            elif cmd == "/costconfirm":
                cmd_costconfirm(chat_id, arg)
            elif cmd == "/export":
                cmd_export(chat_id, arg)
            elif cmd == "/backup":
                cmd_backup(chat_id)
            elif cmd == "/import":
                if replied_zip:
                    handle_import(msg, chat_id, source_msg=msg.get("reply_to_message"))
                else:
                    send(chat_id, "📦 Send the bundle .zip with caption /import, "
                                  "or reply to a .zip with /import.")
            elif cmd == "/restore":
                if replied_zip:
                    handle_restore(msg, chat_id, source_msg=msg.get("reply_to_message"))
                else:
                    send(chat_id, "💾 Send the backup .zip with caption /restore, "
                                  "or reply to a .zip with /restore. "
                                  "This REPLACES all current state.")
            elif cmd == "/activity":
                cmd_activity(chat_id)
            elif cmd in ("/onboard", "/wizard"):
                cmd_onboard(chat_id)
            elif cmd == "/relang":
                cmd_relang(chat_id, arg)
            elif cmd == "/dub":
                if _dub_attachment(msg.get("reply_to_message")):
                    handle_dub(msg, chat_id, caption=text,
                               source_msg=msg.get("reply_to_message"))
                else:
                    send(chat_id, "🎬 Send a video/audio file with caption /dub [voicename], "
                                  "or reply to one with /dub [voicename]. "
                                  "Only dub content you own/are licensed to use.")
            elif cmd == "/transcribe":
                _ratt = _dub_attachment(msg.get("reply_to_message"))
                _rtxt = ((msg.get("reply_to_message") or {}).get("text") or "").strip()
                if _ratt or _rtxt.lower().startswith(("http://", "https://")):
                    handle_transcribe(msg, chat_id, arg_text=arg,
                                      source_msg=msg.get("reply_to_message"))
                else:
                    send(chat_id, "📝 Reply to a voice/audio/video file (or paste a link) "
                                  "with /transcribe [summary|translate <code>].")
            elif cmd == "/report":
                cmd_report(chat_id, arg)
            elif cmd == "/autobackup":
                cmd_autobackup(chat_id, arg)
            elif cmd == "/whatsnew":
                cmd_whatsnew(chat_id)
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
        _label = REPLY_LABELS.get(text)
        if _label:
            if _label == "new_voice":
                send_script(chat_id, "")
            elif _label == "clone_text":
                update_setting(chat_id, await_clone=True)
                send(chat_id, "✏️ Send the text to speak now "
                              "(in your staged/last voice):")
            elif _label == "voices":
                cmd_voices(chat_id)
            elif _label == "settings":
                cmd_settings(chat_id)
            elif _label == "status":
                cmd_status(chat_id)
            elif _label == "stack":
                if stacking_on(chat_id):
                    cmd_stack(chat_id, "")
                else:
                    send(chat_id, "🧩 Stacking is OFF — /stackmode on to enable multi-clip learning.")
            elif _label == "schedule":
                cmd_schedule(chat_id, "")
            elif _label == "storage":
                cmd_storage(chat_id)
            return
        if st.get("await_clone"):
            update_setting(chat_id, await_clone=None)
            do_clone(chat_id, text)
            return
        if st.get("await_voice"):
            _vn = st["await_voice"]
            update_setting(chat_id, await_voice=None)
            do_clone(chat_id, text, voice_name=_vn)
            return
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
        elif st.get("chatmode") and _local_intent_hint(text, chat_id):
            act = _parse_ai_action(text, chat_id)
            if act:
                if act["action"] in ("delete_voice", "clear_staged"):
                    update_setting(chat_id, pending_ai=act)
                    what = (f"delete voice `/{act.get('name')}`" if act["action"] == "delete_voice"
                            else "clear the staged voice/clips")
                    send(chat_id, f"🤖 AI wants to {what}. Proceed?",
                         markup=AI_CONFIRM_MARKUP)
                else:
                    _execute_ai_action(chat_id, act)
            else:
                local = _local_clone_extract(text, chat_id)
                if local:
                    do_clone(chat_id, local["text"], voice_name=local.get("voice"),
                             style_override=local.get("style"))
                else:
                    do_clone(chat_id, text)
        else:
            do_clone(chat_id, text)
    except Exception as e:
        log.exception("clone error")
        send(chat_id, f"⚠️ {err_text(e)}")


def dispatch_inline(iq):
    """Inline queries (any chat, owner only): immediate audio isn't possible
    inline (needs a public file URL), so answer with a prompt into the bot
    chat. Enable inline mode for the bot via BotFather /setinline."""
    uid = (iq.get("from") or {}).get("id", 0)
    qid = iq.get("id")
    if not _authorized(uid):
        try:
            tg("answerInlineQuery", inline_query_id=qid, results=[], cache_time=0)
        except Exception:
            pass
        return
    query = (iq.get("query") or "").strip()
    result = [{
        "type": "article", "id": "clone1",
        "title": "🎙 Clone this text in VoiceClone",
        "description": (query[:80] or "Open the bot and send text to clone"),
        "input_message_content": {
            "message_text": "🎙 To hear this cloned, open the VoiceClone bot "
                            "and send:\n" + (query or "<text>")},
    }]
    try:
        tg("answerInlineQuery", inline_query_id=qid, results=result, cache_time=0)
    except Exception as e:
        log.warning("inline answer failed: %s", err_text(e))


# ---------------------------------------------------------------- main
def main():
    assert TOKEN, "TELEGRAM_BOT_TOKEN missing"
    assert os.path.exists(KEY_PUB), f"missing {KEY_PUB}"
    offset = 0
    log.info("voiceclone %s up | allowed=%s | space=%s | run_secs=%s",
             VERSION, ALLOWED or "SETUP-MODE", SPACE, RUN_SECS or "∞")
    start = time.time()
    while True:
        if RUN_SECS and time.time() - start > RUN_SECS:
            log.info("run limit reached, draining, exiting cleanly")
            pool.shutdown(wait=True)
            return
        try:
            maybe_process_queue()
            maybe_process_schedules()
            maybe_process_practice()
            maybe_process_report()
            maybe_process_autobackup()
        except Exception as e:
            log.warning("queue/schedule process check failed: %s", err_text(e))
        try:
            r = requests.get(f"{API}/getUpdates",
                             params={"offset": offset, "timeout": 50,
                                     "allowed_updates": ["message", "callback_query", "inline_query"]},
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
                iq = u.get("inline_query")
                if iq:
                    pool.submit(dispatch_inline, iq)
                    continue
                m = u.get("message")
                if m and not m.get("service_message"):
                    pool.submit(dispatch, m)
        except Exception as e:
            log.warning("poll error: %s", e)
            time.sleep(3)


if __name__ == "__main__":
    main()
