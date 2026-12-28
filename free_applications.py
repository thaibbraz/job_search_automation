"""
free_applications.py — the free applications (the sequences' feedback-form thank-you).

People without a plan who said yes on the form: their search (send_jobbyo.py with
JOBBYO_FREE_APPLICATIONS=1) saves their jobs approved; then this
  - remembers them, so the Auto-Apply admin lists them for the team (GET /admin/search/free-applications)
  - starts their approved jobs in Auto-Apply, exactly like the admin's Start button
    (same application id, so pressing Start later is a no-op, never a second application)

Only these people: everyone else without a plan is untouched.
"""

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

FILE = Path("run_logs/free_applications.json")  # run_logs is a volume; only job_run_* / run_costs_* are pruned
LISTED_DAYS = 14   # how long they stay in the Auto-Apply admin's list
MOST = 50          # never more than the biggest offer (cancelled: 50)
AUTOFILL_URL = os.getenv("AUTOFILL_BASE_URL", "").rstrip("/")
AUTOFILL_KEY = os.getenv("AUTOFILL_API_KEY", "")


def _load() -> dict:
    try:
        return json.loads(FILE.read_text())
    except (OSError, ValueError):
        return {}


def add(uid: str, email: str = "", name: str = "") -> None:
    people = _load()
    person = people.get(uid) or {"since": datetime.now(timezone.utc).isoformat()}
    person.update({"uid": uid, "email": email or person.get("email", ""), "name": name or person.get("name", ""),
                   "last_run": datetime.now(timezone.utc).isoformat()})
    people[uid] = person
    FILE.parent.mkdir(parents=True, exist_ok=True)
    FILE.write_text(json.dumps(people, indent=2))


def listed() -> list[dict]:
    """The people the Auto-Apply admin shows: added in the last LISTED_DAYS days."""
    cutoff = datetime.now(timezone.utc) - timedelta(days=LISTED_DAYS)
    out = []
    for person in _load().values():
        try:
            since = datetime.fromisoformat(person.get("last_run") or person["since"])
        except (KeyError, ValueError):
            continue
        if since >= cutoff:
            out.append(person)
    return out


def application_id(uid: str, job_url: str) -> str:
    """Same id as the admin's applicationIdFor (AutoApplyReview.js): djb2-xor over
    the URL's UTF-16 code units, as hex."""
    h = 5381
    data = job_url.encode("utf-16-le")
    for i in range(0, len(data), 2):
        h = ((h * 33) ^ int.from_bytes(data[i:i + 2], "little")) & 0xFFFFFFFF
    return f"{uid}_{h:x}"


def start(uid: str) -> dict:
    """Starts every approved job in their list in Auto-Apply (idempotent: one
    already started just comes back as it is)."""
    import send_jobbyo as sj
    if not AUTOFILL_URL:
        return {"started": 0, "failed": 0, "error": "AUTOFILL_BASE_URL is not set"}
    jobs = [j for j in sj.extract_selected_jobs(sj.get_user_automation(uid) or {})
            if str(j.get("status", "")).lower() == "approved" and j.get("job_url")][:MOST]
    started = failed = 0
    for job in jobs:
        try:
            r = requests.post(f"{AUTOFILL_URL}/apply", timeout=20,
                              headers={"X-Api-Key": AUTOFILL_KEY} if AUTOFILL_KEY else {},
                              json={"user_id": uid, "application_id": application_id(uid, job["job_url"]),
                                    "job_url": job["job_url"], "company": job.get("company") or "",
                                    "title": job.get("title") or "", "auto_submit": True, "model": None})
            r.raise_for_status()
            started += 1
        except Exception as e:
            failed += 1
            print(f"[free_applications] couldn't start {job.get('job_url')} for {uid}: {e}")
    return {"started": started, "failed": failed, "approved": len(jobs)}
