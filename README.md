# 🎙 VoiceClone

Private Telegram voice-cloning bot. Send a source voice (voice note or audio
file, up to 60 s), send text, get the text back spoken in the cloned voice
as a Telegram voice message.

- **Model:** [OmniVoice](https://github.com/k2-fsa/OmniVoice) (Apache-2.0) on
  the `asrithreddi/voicestudio` Hugging Face Space — same engine the video
  pipelines narrate with.
- **Hosting:** GitHub Actions, 5-minute self-chaining slices. $0, no Mac load.
- **State:** everything sealed with libsodium SealedBox (`state/key.pub`
  encrypts; private key is a repo secret), committed back as ciphertext only.

## Quality pipeline (per reference clip)

1. **Voice Doctor** — grades the recording (speech amount, SNR, clipping,
   loudness) with specific re-record tips (`/doctor` replays the last grade).
2. **Cleanup** — silence trim → high-pass → gentle denoise → loudnorm.
3. **Best-speech selection** — the clearest ~25 s of speech is what is cloned.
4. **Transcript** — faster-whisper `base` (model cached in Actions) transcribes
   the clip; sent to the Space as `ref_text`, fixable via `/transcript <text>`.
5. **Script match** — recordings made from `/script` texts are scored against
   the script (ElevenLabs-style guided onboarding).

## Speaking pipeline (per clone)

- Say-it-right text normalization: numbers, Indian/Western comma grouping,
  dates (`2026-12-25` → "twenty five December twenty twenty six"), times,
  %, ₹/$ currencies, ordinals, abbreviations, e.g./etc., emoji stripped.
- `/style <direction>` (Space `instruct`), `/sayas <style>: <text>` one-shot.
- `/quality low|balanced|high` (16/32/48 steps), `/speed 0.7–1.3`.
- `/polish <text>` AI-rewrites the text speakable then clones it;
  `/autofix on` does it for every clone (Pollinations, keyless).
- Long texts chunked at 600 chars and joined into one voice note;
  output loudnorm + fades.
- 👍/👎 on every clone: 👍 saves those settings as best-for-that-voice,
  👎 auto-retries one quality notch clearer.

## Commands

| Action | Result |
|---|---|
| voice note / audio file | doctor report + staged voice, buttons: keep & name / save as voiceN / another / discard |
| audio file **with caption** | stage + clone caption in one message |
| reply to a voice note with text | clone that voice immediately |
| `/script [short\|full\|consent\|random]` | read-aloud script (expected-text match scoring) |
| plain text | clone with staged (or last named) voice |
| `/save <name>` · `/<name> <text>` | named library + use by name |
| `/retrain <name>` · `/delete <name>` · `/rename <a> <b>` | manage voices |
| `/voices` · `/forget` · `/forget all` | list · clear staged · wipe all |
| `/history` · `/redo <n>` · `/repeat` | recent clones, redo, repeat last |
| `/batch [name]` on a .txt file | zip of voice notes (≤10 lines) |
| `/doctor` · `/transcript <text>` | last grade · fix reference transcript |
| `/style` · `/quality` · `/speed` · `/polish` · `/autofix` · `/sayas` · `/status` | delivery controls |

## Setup (repo secrets)

- `TELEGRAM_BOT_TOKEN` — BotFather token
- `ALLOWED_USERS` — owner Telegram ID(s)
- `HF_TOKEN` — HF token with read access to the private Space
- `STATE_PRIVATE_KEY` — SealedBox private key matching `state/key.pub`

Personal use only — clone voices you have permission to use.
