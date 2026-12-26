#!/usr/bin/env python3
"""VoiceClone CPU fallback Space — OmniVoice clone on CPU (no ZeroGPU quota).

Identical 12-input `studio` API contract as the primary GPU VoiceStudio
Space, so scripts/voiceclone bot.py can fail over to this Space unchanged:

  [text, language, ref_audio, ref_text, instruct, steps, guidance_scale,
   denoise, speed, duration, preprocess_prompt, postprocess_output]

Differences vs the GPU Space: device_map="cpu", float32, no @spaces.GPU,
ASR model whisper-base (bot always sends ref_text; ASR is only a safety net).
CPU generation is slow (tens of seconds per short line) — that is acceptable
for a fallback whose job is availability, not speed. Callers should use
low steps (<=16) against this Space.

Source of truth: asrithreddi7/voiceclone cpu-space/ (app.py + requirements.txt
here; omnivoice/ package vendored from k2-fsa/OmniVoice Space, Apache-2.0).
"""

import logging
import os

logging.basicConfig(level=logging.WARNING)
logging.getLogger("omnivoice").setLevel(logging.DEBUG)

import gradio as gr
import numpy as np
import torch

from omnivoice import OmniVoice, OmniVoiceGenerationConfig
from omnivoice.cli.demo import _ALL_LANGUAGES

CHECKPOINT = os.environ.get("OMNIVOICE_MODEL", "k2-fsa/OmniVoice")

print(f"Loading model from {CHECKPOINT} to cpu ...", flush=True)
model = OmniVoice.from_pretrained(
    CHECKPOINT, device_map="cpu", dtype=torch.float32,
    load_asr=True, asr_model_name="openai/whisper-base",
)
sampling_rate = model.sampling_rate
print("Model loaded successfully!", flush=True)


def studio_fn(text, language, ref_audio, ref_text, instruct,
              steps, guidance_scale, denoise, speed, duration,
              preprocess_prompt, postprocess_output):
    """Clone-mode synthesis — same contract as the GPU Space."""
    if not text or not text.strip():
        return None, "Please enter the text to synthesize."

    gen_config = OmniVoiceGenerationConfig(
        num_step=int(steps or 32),
        guidance_scale=float(guidance_scale) if guidance_scale is not None else 2.0,
        denoise=bool(denoise) if denoise is not None else True,
        preprocess_prompt=bool(preprocess_prompt),
        postprocess_output=bool(postprocess_output),
    )
    lang = language if (language and language != "Auto") else None
    kw = dict(text=text.strip(), language=lang, generation_config=gen_config)
    if speed is not None and float(speed) != 1.0:
        kw["speed"] = float(speed)
    if duration is not None and float(duration) > 0:
        kw["duration"] = float(duration)
    if ref_audio:
        kw["voice_clone_prompt"] = model.create_voice_clone_prompt(
            ref_audio=ref_audio, ref_text=ref_text or None
        )
    if instruct and instruct.strip():
        kw["instruct"] = instruct.strip()
    try:
        audio = model.generate(**kw)
    except Exception as e:
        return None, f"Error: {type(e).__name__}: {e}"
    return (sampling_rate, (audio[0] * 32767).astype(np.int16)), "Done."


with gr.Blocks(title="VoiceClone CPU Fallback") as demo:
    gr.Markdown(
        "# 🎙️ VoiceClone CPU Fallback\n"
        "OmniVoice voice cloning on CPU — quota-free fallback for the "
        "VoiceClone Telegram bot. API: `POST /gradio_api/call/studio`."
    )
    with gr.Row():
        with gr.Column(scale=1):
            text = gr.Textbox(label="Text to synthesize", lines=4)
            ref_audio = gr.Audio(label="Reference audio (3–10 s)", type="filepath")
            ref_text = gr.Textbox(
                label="Reference transcript", lines=2,
                placeholder="The average blue whale is bigger than a school bus.")
            language = gr.Dropdown(choices=_ALL_LANGUAGES, value="Auto",
                                   label="Language", allow_custom_value=False)
            instruct = gr.Textbox(label="Instruct (optional)", lines=2)
            steps = gr.Slider(4, 64, value=16, step=1, label="Inference steps")
            guidance_scale = gr.Slider(0.0, 4.0, value=2.0, step=0.1,
                                       label="Guidance scale")
            denoise = gr.Checkbox(value=True, label="Denoise")
            speed = gr.Slider(0.5, 1.5, value=1.0, step=0.05, label="Speed")
            duration = gr.Number(value=None, label="Duration (s, optional)")
            preprocess_prompt = gr.Checkbox(value=True, label="Preprocess prompt")
            postprocess_output = gr.Checkbox(value=True, label="Postprocess output")
            btn = gr.Button("Generate", variant="primary")
        with gr.Column(scale=1):
            out = gr.Audio(label="Output", type="numpy")
            status = gr.Textbox(label="Status", lines=2)
    btn.click(
        studio_fn,
        inputs=[text, language, ref_audio, ref_text, instruct, steps,
                guidance_scale, denoise, speed, duration,
                preprocess_prompt, postprocess_output],
        outputs=[out, status],
        api_name="studio",
    )

if __name__ == "__main__":
    demo.queue().launch()
