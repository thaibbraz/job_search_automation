"""
free_applications.py — the free applications (the sequences' feedback-form thank-you).

People without a plan who said yes on the form: their search (send_jobbyo.py with
JOBBYO_FREE_APPLICATIONS=1) saves their jobs approved; then this
  - remembers them, so the Auto-Apply admin lists them for the team (GET /admin/search/free-applications)
  - starts their approved jobs in Auto-Apply, exactly like the admin's Start button
    (same application id, so pressing Start later is a no-op, never a second application)

Only these people: everyone else without a plan is untouched.
"""

import html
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


def _save(people: dict) -> None:
    FILE.parent.mkdir(parents=True, exist_ok=True)
    FILE.write_text(json.dumps(people, indent=2))


def add(uid: str, email: str = "", name: str = "", wanted: int = 0) -> None:
    """wanted: how many we promised (10, or 50 for cancels): the "they're out" email goes at that number."""
    people = _load()
    person = people.get(uid) or {"since": datetime.now(timezone.utc).isoformat()}
    person.update({"uid": uid, "email": email or person.get("email", ""), "name": name or person.get("name", ""),
                   "wanted": max(wanted, person.get("wanted") or 0) or 10,
                   "last_run": datetime.now(timezone.utc).isoformat()})
    people[uid] = person
    _save(people)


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


# ---- "your applications are out" -------------------------------------------------

BREVO_KEY = os.getenv("BREVO_API_KEY", "")
SLACK_HOOK = os.getenv("SLACK_WEBHOOK_URL_CUSTOMER_SUCCESS", "")
APP_URL = "https://app.jobbyo.ai"
LATE_AFTER = timedelta(days=3)  # not all out by then: the team hears it, once


def _slack(text: str) -> None:
    print(f"[free_applications] {text}")
    if SLACK_HOOK:
        try:
            requests.post(SLACK_HOOK, json={"text": text}, timeout=10)
        except Exception as e:
            print(f"[free_applications] Slack failed: {e}")


def _when(value) -> datetime | None:
    try:
        d = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def applied_since(uid: str, since: datetime) -> list[dict]:
    """Jobs in their list applied since they got the offer: by Auto-Apply or by the team."""
    import send_jobbyo as sj
    out = []
    for job in sj.extract_selected_jobs(sj.get_user_automation(uid) or {}):
        when = _when(job.get("appliedDate") or job.get("updatedAt") or "")
        if str(job.get("status", "")).lower() == "applied" and when and when >= since:
            out.append(job)
    return out


def _esc(text) -> str:
    return html.escape(str(text or ""))


def done_email(person: dict, jobs: list[dict], paid: bool) -> tuple[str, str]:
    first = ((person.get("name") or person.get("email") or "").split() or ["there"])[0].title()
    n = len(jobs)
    rows = "".join(f"<li><b>{_esc(j.get('title'))}</b> at {_esc(j.get('company'))}</li>" for j in jobs)
    keep_going = ("" if paid else
                  f'<p>If you\'d like us to keep going, we can apply for you every day, with the same care, until you land your next role.</p>'
                  f'<p><a href="{APP_URL}" style="display:inline-block;background:#1F1B16;color:#fff;padding:10px 18px;'
                  f'border-radius:6px;text-decoration:none">Keep applying with Jobbyo</a></p>')
    body = (f"<p>Hi {_esc(first)},</p>"
            f"<p>Done: your {n} free applications are out. Here's where they went:</p><ul>{rows}</ul>"
            f"<p>Each one went out with a resume and cover letter tailored to that job.</p>"
            f"<p>Companies usually reply within 1 to 3 weeks. As soon as one does, we'll let you know.</p>"
            f"{keep_going}<p>Rooting for you,<br>Thiago<br>CEO, Jobbyo</p>")
    return f"{first}, your {n} applications are out", body


def _send(to: str, name: str, subject: str, body: str) -> bool:
    if not BREVO_KEY:
        print("[free_applications] BREVO_API_KEY not set")
        return False
    r = requests.post("https://api.brevo.com/v3/smtp/email", timeout=20,
                      headers={"accept": "application/json", "api-key": BREVO_KEY, "content-type": "application/json"},
                      json={"sender": {"name": "Thiago from Jobbyo", "email": "hello@jobbyo.ai"},
                            "to": [{"email": to, "name": name or to}], "subject": subject, "htmlContent": body})
    if r.status_code >= 300:
        print(f"[free_applications] Brevo {r.status_code}: {r.text[:200]}")
    return r.status_code < 300


def check(dry_run: bool = False) -> dict:
    """Everyone still waiting: all out -> the email (once) and Slack; 3 days and
    not there yet -> Slack for the team (once). dry_run: says what it would do."""
    import send_jobbyo as sj
    people, now = _load(), datetime.now(timezone.utc)
    paid = {u.get("uid") for u in (sj.get_paid_users() or [])}
    report = []
    for uid, person in people.items():
        if person.get("done_at"):
            continue
        since, wanted = _when(person.get("since")), person.get("wanted") or 10
        if not since or not person.get("email"):
            continue
        try:
            jobs = applied_since(uid, since)
        except Exception as e:
            report.append({"uid": uid, "error": str(e)})
            continue
        who = f"{person.get('name') or person['email']} <{person['email']}>"
        if len(jobs) >= wanted:
            subject, body = done_email(person, jobs, uid in paid)
            if dry_run:
                report.append({"uid": uid, "would_email": subject, "applied": len(jobs)})
                continue
            if _send(person["email"], person.get("name", ""), subject, body):
                person["done_at"] = now.isoformat()
                _slack(f"🎉 *Free applications done* – {who}: {len(jobs)} of {wanted} sent. They got the \"your applications are out\" email.")
            report.append({"uid": uid, "emailed": bool(person.get("done_at")), "applied": len(jobs)})
        elif now - since > LATE_AFTER and not person.get("late_at"):
            if not dry_run:
                person["late_at"] = now.isoformat()
                _slack(f"⏰ *Free applications late* – {who}: only {len(jobs)} of {wanted} sent after 3 days. "
                       f"*Nadia:* check Auto-Apply for stuck ones. *Galih:* add and send replacements until {wanted}.")
            report.append({"uid": uid, "late": True, "applied": len(jobs)})
        else:
            report.append({"uid": uid, "applied": len(jobs), "wanted": wanted})
    if not dry_run:
        _save(people)
    return {"checked": len(report), "people": report}
