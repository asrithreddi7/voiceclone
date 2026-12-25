# 🎙 VoiceClone

Private Telegram voice-cloning bot. Send a source voice (voice note or audio
file, up to 60 s), send text, get the text back spoken in the cloned voice —
as a Telegram voice message.

- **Model:** [OmniVoice](https://github.com/k2-fsa/OmniVoice) (Apache-2.0) on
  the `asrithreddi/voicestudio` Hugging Face Space — the same engine the
  video pipelines narrate with.
- **Hosting:** GitHub Actions, 5-minute slices that self-chain
  (`.github/workflows/voiceclone.yml`). $0, nothing runs on any Mac.
- **State:** everything is sealed with libsodium SealedBox (`state/key.pub`
  encrypts; the private key is a repo secret) and committed back as
  **ciphertext only** at the end of each slice:
  - `state/pending.enc` — staged, unnamed voice (24 h)
  - `state/voices/<name>.enc` — named library (permanent until deleted)
  - `state/meta.enc` — per-chat settings (speed, last voice/text)

## Usage

| Action | Result |
|---|---|
| voice note / audio file | stage the voice (bot asks: keep & name / another / discard) |
| audio file **with caption** | stage + clone in one message |
| reply to a voice note with text | clone that voice immediately |
| plain text | clone with staged (or last named) voice |
| `/save <name>` | keep staged voice in the library (+ preview voice-note) |
| `/<name> <text>` | clone with that named voice |
| `/retrain <name>` | next voice note replaces that voice |
| `/voices` | list the library |
| `/delete <name>` · `/rename <a> <b>` | manage the library |
| `/forget` · `/forget all` | clear staged voice · wipe everything |
| `/speed 0.7–1.3` · `/repeat` · `/status` | settings & replay |

Long texts (>600 chars) are cloned in chunks and joined into one voice note.

## Setup (repo secrets)

- `TELEGRAM_BOT_TOKEN` — BotFather token
- `ALLOWED_USERS` — owner Telegram ID(s), comma-separated
- `HF_TOKEN` — Hugging Face token with read access to the private Space
- `STATE_PRIVATE_KEY` — SealedBox private key matching `state/key.pub`

Personal use only — clone voices you have permission to use.
