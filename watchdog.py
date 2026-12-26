#!/usr/bin/env python3
"""Watchdog: alert the owner on Telegram if bot slices stop chaining.

Runs every 15 min via .github/workflows/watchdog.yml (and on demand).
Logic: find the latest successful `voiceclone` run; if it finished more
than 15 minutes ago (slices normally chain every ~6 min), check previous
watchdog runs *after* that bot run — if one already sent an alert for this
outage (its log contains "ALERT SENT"), stay quiet; otherwise send one
Telegram alert and print ALERT SENT (which the next check will see).
Stdlib only. Env: GH_TOKEN (or GITHUB_TOKEN), GITHUB_REPOSITORY,
TELEGRAM_BOT_TOKEN, ALLOWED_USERS (first id is the alert chat).
"""
import io
import json
import os
import time
import urllib.request
import zipfile
from datetime import datetime, timezone

API = "https://api.github.com"
STALE_SECS = 900


def _parse_ts(s):
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp()


def _should_alert(bot_latest_ts, last_alert_ts, now, stale_secs=STALE_SECS):
    if bot_latest_ts is None:
        return not (last_alert_ts and now - last_alert_ts < 3600)
    if now - bot_latest_ts <= stale_secs:
        return False
    if last_alert_ts and last_alert_ts > bot_latest_ts:
        return False  # already alerted for this outage
    return True


def _get(path, token, accept="application/vnd.github+json"):
    req = urllib.request.Request(
        API + path,
        headers={"Authorization": f"Bearer {token}", "Accept": accept})
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.status(), r.read()


def _latest_bot_success(token, repo):
    data = json.loads(_get(f"/repos/{repo}/actions/workflows/voiceclone.yml/runs?per_page=5&status=success", token)[1])
    runs = data.get("workflow_runs") or []
    if not runs:
        return None
    return _parse_ts(runs[0].get("updated_at") or runs[0]["created_at"])


def _last_alert_ts(token, repo, after_ts):
    """Timestamp of the first watchdog alert sent after `after_ts`, or None."""
    try:
        data = json.loads(_get(f"/repos/{repo}/actions/workflows/watchdog.yml/runs?per_page=20", token)[1])
    except Exception:
        return None
    my_id = os.environ.get("GITHUB_RUN_ID", "")
    for run in data.get("workflow_runs") or []:
        if str(run.get("id")) == str(my_id):
            continue
        created = _parse_ts(run["created_at"])
        if after_ts is not None and created <= after_ts:
            continue
        if run.get("status") != "completed" or run.get("conclusion") != "success":
            continue
        try:
            _s, raw = _get(f"/repos/{repo}/actions/runs/{run['id']}/logs", token,
                           accept="application/vnd.github+json")
            zf = zipfile.ZipFile(io.BytesIO(raw))
            text = "\n".join(
                zf.read(n).decode("utf-8", "ignore") for n in zf.namelist()
                if n.endswith(".txt"))
            if "ALERT SENT" in text:
                return created
        except Exception:
            continue
    return None


def _send_telegram(token, chat_id, text):
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{token}/sendMessage",
        data=json.dumps({"chat_id": chat_id, "text": text}).encode(),
        headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.status()


def main():
    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN", "")
    repo = os.environ.get("GITHUB_REPOSITORY", "asrithreddi7/voiceclone")
    if not token:
        print("no GH token — cannot check runs")
        return 1
    now = time.time()
    latest = _latest_bot_success(token, repo)
    print(f"latest successful bot run: {latest} (now {now:.0f})")
    if latest is not None and now - latest <= STALE_SECS:
        print("bot healthy — no alert")
        return 0
    last_alert = _last_alert_ts(token, repo, latest or 0)
    if not _should_alert(latest, last_alert, now):
        print("already alerted for this outage — staying quiet")
        return 0
    bot_token = os.environ.get("TELEGRAM_BOT_TOKEN", "")
    chat = (os.environ.get("WATCHDOG_CHAT_ID", "")
            or (os.environ.get("ALLOWED_USERS", "").split(",")[0].strip()))
    if not bot_token or not chat:
        print("ALERT condition met but Telegram env missing — printing only")
        print("ALERT SENT (stdout fallback)")
        return 0
    ago = int((now - latest) // 60) if latest else -1
    text = (f"⚠️ VoiceClone watchdog: no successful bot slice for ~{ago} min. "
            "The slice chain may have stalled — check Actions, then re-dispatch "
            "the voiceclone workflow if needed.")
    _send_telegram(bot_token, chat, text)
    print("ALERT SENT:", text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
