# 🎙 VoiceClone

Private Telegram voice-cloning bot. Send a source voice (voice note or audio
file), send text, get the text back spoken in the cloned voice — as a Telegram
voice message.

- **Model:** [OmniVoice](https://github.com/k2-fsa/OmniVoice) (Apache-2.0),
  running on the `asrithreddi/voicestudio` Hugging Face Space — the same
  engine the video pipelines narrate with.
- **Hosting:** GitHub Actions, 5-minute slices that self-chain
  (`.github/workflows/voiceclone.yml`). $0, nothing runs on any personal Mac.
- **State:** the saved reference voice is sealed with libsodium SealedBox
  (`state/key.pub` encrypts, the private key is a repo secret) and committed
  as ciphertext at the end of each run, so it survives slice boundaries.
  Plaintext voice data is never committed.

## Commands

| Command | What it does |
|---|---|
| voice note / audio file | save the source voice (15 min TTL) |
| audio file **with caption** | save + clone in one message |
| any text | speak it in the saved voice |
| `/clone <text>` | same, command form |
| `/forget` | clear the saved voice |
| `/status` | what's saved right now |

## Setup (repo secrets)

- `TELEGRAM_BOT_TOKEN` — BotFather token
- `ALLOWED_USERS` — comma-separated Telegram user IDs (owner lock)
- `HF_TOKEN` — Hugging Face token with read access to the private Space
- `STATE_PRIVATE_KEY` — SealedBox private key matching `state/key.pub`

Personal use only — clone voices you have permission to use.
