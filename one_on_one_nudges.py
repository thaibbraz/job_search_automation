"""A 1:1 with Adnan for every new paid customer.

When their first-matches email goes out (first_match.send_first_match_email),
schedule() writes two times for them in run_logs/one_on_one_nudges.json:
  +24h  a reminder email with Adnan's booking link
  +5d   a calendar invite for a 15-minute 1:1 in a free slot on his calendar

Hetzner's cron runs this file once a day at 10:00 Madrid (python3 one_on_one_nudges.py),
so everything lands in Adnan's working morning. Anything due within the next 12h goes
out that morning (a reminder ~12-36h after the first email, the invite ~4.5-5.5 days). It only
reads that file; the backend is called just when a time is due, and it checks
first: already booked a 1:1, not a paying customer, or unsubscribed -> nothing is
sent and they're done. So at most 2 calls per customer, ever.
"""
from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

FILE = Path(__file__).resolve().parent / "run_logs" / "one_on_one_nudges.json"
BACKEND = os.getenv("JOBBYO_BACKEND_URL", "https://fastapi-service-03-160893319817.europe-southwest1.run.app").rstrip("/")
KEY = os.getenv("JOBBYO_ADMIN_API_KEY", "")
REMINDER_AFTER = timedelta(hours=24)
INVITE_AFTER = timedelta(days=5)
ON = os.getenv("ONE_ON_ONE_NUDGES", "1") == "1"
EARLY = timedelta(hours=12)  # one run a day: what falls due before the next run goes now


def _now():
    return datetime.now(timezone.utc)


def _load() -> dict:
    try:
        return json.loads(FILE.read_text())
    except (OSError, ValueError):
        return {}


def _save(data: dict) -> None:
    tmp = FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=1))
    tmp.replace(FILE)


def schedule(uid: str, email: str, name: str = "") -> None:
    """Their first-matches email just went out: start their clock (once)."""
    if not ON or not uid or not email:
        return
    data = _load()
    if uid in data:
        return
    sent = _now()
    data[uid] = {"email": email, "name": name, "first_email_at": sent.isoformat(),
                 "reminder_at": (sent + REMINDER_AFTER).isoformat(), "invite_at": (sent + INVITE_AFTER).isoformat()}
    _save(data)


def run() -> None:
    """Daily (cron): whatever is due goes to the backend, which checks and sends."""
    data = _load()
    now, changed = _now(), False
    soon = now + EARLY
    for uid, row in data.items():
        if row.get("done"):
            continue
        step = "invite" if soon >= datetime.fromisoformat(row["invite_at"]) and not row.get("invite_sent") \
            else "reminder" if soon >= datetime.fromisoformat(row["reminder_at"]) and not row.get("reminder_sent") else None
        if not step:
            continue
        try:
            r = requests.post(f"{BACKEND}/api/staff-calendar/adnan/nudge", headers={"X-Admin-Key": KEY}, timeout=60,
                              json={"uid": uid, "email": row["email"], "name": row.get("name") or "", "step": step})
            out = r.json() if r.ok else {"result": "error", "detail": r.text[:200]}
        except Exception as e:
            out = {"result": "error", "detail": str(e)[:200]}
        result = out.get("result")
        print(f"{now:%Y-%m-%d %H:%M} {uid} {step}: {result} {out.get('detail') or ''}".strip())
        if result == "error":
            continue  # tried again next hour
        if result == "sent":
            row[f"{step}_sent"] = now.isoformat()
            if step == "invite":
                row["done"] = "invited"
        else:  # booked / not paying / unsubscribed: nothing more for them
            row["done"] = result
        changed = True
    if changed:
        _save(data)


if __name__ == "__main__":
    if "--list" in sys.argv:
        print(json.dumps(_load(), indent=1))
    else:
        run()
