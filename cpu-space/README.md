---
title: VoiceClone CPU Fallback
emoji: 🎙️
colorFrom: blue
colorTo: indigo
sdk: gradio
sdk_version: 6.10.0
app_file: app.py
pinned: false
license: apache-2.0
short_description: CPU OmniVoice fallback for VoiceClone bot
---

# 🎙️ VoiceClone CPU Fallback

Quota-free CPU copy of the VoiceStudio OmniVoice Space (Apache-2.0,
k2-fsa/OmniVoice). Identical `studio` API contract; used by the VoiceClone
Telegram bot only when the GPU Space is quota/session-busy. Slow by design:
callers should use ≤16 steps.
