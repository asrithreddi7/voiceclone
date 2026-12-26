# VoiceClone changelog

## v9.0.0 — Dubbing, watchdog & recording language certainty
- `/dub` — re-speak a video/audio file line-by-line in a saved voice at the original timings
- `/transcribe` anything (file/link/reply) + optional summary/translation
- Recording language certainty: uncertain transcripts escalate to heavy Whisper `small`;
  language-confirm buttons after uncertain clips + `/relang <code>` re-listens forced in your language
- `/report` weekly stats (+ Monday auto-report), `/autobackup` weekly sealed backup
- Watchdog workflow alerts the owner on Telegram if bot slices stop chaining
- `/whatsnew`, CPU-now buttons on queued jobs, auto-retrain variant suggestions

## v8.0.0 — Professional AI operator
- AI operator mode: state-aware tool actions with confirmations + receipts, `/activity` audit log
- Small built-in AI assistant `/ai` with memory; `/chatmode` plain-sentence cloning
- `/engine auto|gpu|cpu` toggle + `/gpu` live engine status
- Practice coach (`/coach`), voice export/import bundles, full backup/restore
- Trash + Undo on deletes, reply-keyboard menu, first-run onboarding wizard
- Cost-confirm gate for quota-heavy clones, clone-from-link (`/fromlink`),
  per-voice analytics + auto-best settings, inline-query answers
- Bot version now shown in `/status` and logs

## v7.0.0 — quota-proofing
- Persistent sealed retry queue (`/jobs`) with backoff; 16-step quota step-down
- Kokoro local emergency stock voice (`/fallback`)
- Fixed Gradio `data: null` errors surfacing as "None" — now friendly quota messages

## v6.0.0 — quality & schedules
- Clarity self-check (Whisper scores the output, auto-retry), clone cache
- Inline directives `[whisper]…[/whisper]`, `[pause 1s]`; Roman Tamil/Telugu transliteration
- Button menus everywhere (`/settings`, `/styles`, voice actions, pool clips)
- `/audiobook` (resumable MP3), `/narrate` (wav + lines.json), `/schedule` timed clones
- A/B quality test (`/test`), script word-diff in doctor reports, pitch-profile speaker guard

## v5.x — stacking & language intelligence
- Multi-audio stacking (`/stack`, `/add`, `/done`, `/pool`) with cross-clip aggregation; stacking toggle (`/stackmode`, OFF by default)
- Two-pass recording language ID (Whisper auto + script/fuzzy-marker cross-check + forced re-run with primer prompts, soon heavy-model escalation)
- Hinglish → Devanagari transliteration, punctuation/prosody rules, `/to` translation + `/autotranslate`
- `/storage` live sealed-state usage report · `/restart`

## v4.x — languages & accents
- 647-language routing by script + Roman Hinglish/Tanglish/Teluglish detection
- Per-language voice variants, pronunciation dictionary, speaking-pace timing profiles, faithful/clean training modes
- Hindi/Hinglish read-aloud scripts

## v3.0.0 — quality pipeline
- Voice Doctor grading, cleanup chain, best-speech selection, Whisper transcripts sent as reference text
- Say-it-right text normalization, style/quality/speed controls, AI polish/autofix
- 👍/👎 feedback learning, history/redo, batch txt → zip

## v1–v2 — foundations
- Telegram voice-clone bot on OmniVoice Space via self-chaining GitHub Actions slices
- Named voice library, sealed (libsodium) state in repo, owner-locked
