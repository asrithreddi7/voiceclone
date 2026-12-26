#!/usr/bin/env python3
"""CPU fallback clone runner — OmniVoice on GitHub Actions CPU cores.

Triggered by .github/workflows/cpu-fallback.yml (workflow_dispatch with a
job_id, dispatched by bot.py when a queued clone keeps hitting HF GPU
quota). Loads one sealed job from state/jobs/<job_id>.enc (reference wav +
text + params snapshot taken at enqueue time), synthesizes the clone with
CPU OmniVoice (vendored from the k2-fsa/OmniVoice Space), sends the voice
note, deletes the job file and pushes the deletion.

Exit codes: 0 delivered/aborted-duplicate, 2 job missing, 1 error.
"""
import os
import subprocess
import sys
import tempfile
import time
import wave
from array import array

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import bot  # noqa: E402  (sealed-state helpers, chunking, ogg encode, Telegram send)


def _git(*args, timeout=180):
    return subprocess.run(["git"] + list(args), capture_output=True, text=True,
                          timeout=timeout)


def _job_still_on_main(jid):
    """Race guard: primary engine may have delivered + deleted the job already."""
    try:
        _git("fetch", "-q", "origin", "main", timeout=120)
        out = _git("ls-tree", "--name-only", "origin/main", "--",
                   f"state/jobs/{jid}.enc")
        return bool(out.stdout.strip())
    except Exception as e:
        print(f"race-check failed (continuing): {e}", flush=True)
        return True


def _commit_job_deletion(jid):
    _git("config", "user.name", "voiceclone-cpu-fallback")
    _git("config", "user.email", "voiceclone-cpu-fallback@users.noreply.github.com")
    _git("add", "-A", "state/jobs")
    _git("commit", "-m", f"state: cpu fallback delivered job {jid[-6:]}")
    _git("pull", "--rebase", "origin", "main", timeout=180)
    r = _git("push", "origin", "HEAD:main", timeout=180)
    print("push:", r.returncode, (r.stderr or "")[-200:], flush=True)


def main():
    jid = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("JOB_ID", "")
    if not jid:
        print("no job id given", flush=True)
        return 2
    path = bot._job_path(jid)          # noqa: SLF001 - same-repo internal helper
    meta, wav = bot._unpack(bot.load_blob(path))  # noqa: SLF001
    if wav is None or meta is None:
        print(f"job {jid} not found / undecryptable at {path}", flush=True)
        return 2
    chat_id = meta.get("chat")
    text = meta.get("text") or ""
    ref_text = meta.get("ref_text") or ""
    params = meta.get("params_override") or {}
    print(f"job {jid[-6:]} chat={chat_id} text={text[:80]!r} "
          f"ref={len(wav)}B params={params}", flush=True)

    if not _job_still_on_main(jid):
        print("job already delivered by primary engine — aborting duplicate", flush=True)
        return 0

    vendor = os.environ.get("OMNIVENDOR", "/tmp/omnivendor")
    if os.path.isdir(vendor):
        sys.path.insert(0, vendor)
    import torch  # noqa: E402
    from omnivoice import OmniVoice, OmniVoiceGenerationConfig  # noqa: E402

    steps = int(params.get("steps") or 16)
    steps = max(4, min(16, steps))   # CPU fallback always cheap
    cfg = OmniVoiceGenerationConfig(
        num_step=steps,
        guidance_scale=float(params.get("guidance", 2.0)),
        denoise=True, preprocess_prompt=True, postprocess_output=True)
    lang_code = params.get("lang") or bot.dominant_lang_code(text)
    language = bot.LANG_CODES.get(lang_code or "", lang_code) if lang_code else None

    print("loading OmniVoice on CPU...", flush=True)
    t0 = time.time()
    load_asr = not ref_text
    extra = {"asr_model_name": "openai/whisper-base"} if load_asr else {}
    model = OmniVoice.from_pretrained(
        "k2-fsa/OmniVoice", device_map="cpu", dtype=torch.float32,
        load_asr=load_asr, **extra)
    print(f"model loaded in {time.time()-t0:.0f}s; sr={model.sampling_rate}", flush=True)

    with tempfile.TemporaryDirectory() as td:
        ref_path = os.path.join(td, "ref.wav")
        open(ref_path, "wb").write(wav)
        prompt = model.create_voice_clone_prompt(ref_audio=ref_path,
                                                 ref_text=ref_text or None)
        kw = dict(voice_clone_prompt=prompt, generation_config=cfg)
        if language:
            kw["language"] = language
        if params.get("style"):
            kw["instruct"] = params["style"]
        if params.get("speed"):
            kw["speed"] = float(params["speed"])
        outs = []
        for chunk in bot.split_chunks(bot.normalize_text(text)):
            t1 = time.time()
            audio = model.generate(text=chunk, **kw)
            print(f"chunk {chunk[:40]!r}... generated in {time.time()-t1:.0f}s", flush=True)
            import io as _io
            import numpy as _np
            arr = audio[0]
            if hasattr(arr, "detach"):
                arr = arr.detach().cpu().numpy()
            pcm = (_np.clip(_np.asarray(arr, dtype=_np.float32), -1, 1) * 32767).astype(_np.int16)
            buf = _io.BytesIO()
            with wave.open(buf, "wb") as wf:
                wf.setnchannels(1); wf.setsampwidth(2)
                wf.setframerate(model.sampling_rate); wf.writeframes(pcm.tobytes())
            outs.append(buf.getvalue())
        joined = bot.concat_wavs(outs)
        ogg = bot.wav_to_ogg(joined, os.path.join(td, "out.ogg"))

        if not _job_still_on_main(jid):
            print("job delivered by primary during generation — skipping send", flush=True)
            return 0
        bot.send_voice(chat_id, ogg, feedback=True)
        bot.send(chat_id, "✅ CPU-fallback clone ready (generated on GitHub CPU "
                          "while the GPU engine was quota-busy). Rate it 👍/👎 as usual.")
    try:
        os.remove(path)
    except FileNotFoundError:
        pass
    _commit_job_deletion(jid)
    print("CPU fallback delivered + job deleted", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
