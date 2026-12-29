"""
laras_watch.py — Laras keeps an eye on Assisted Applications all day.

Every hour (jobbyo-laras-watch.timer), during the team's day (08:00-20:00 Brunei):
  - someone on a plan has fewer jobs than their daily number   -> ping Galih
  - someone has approved jobs that aren't applied after 3h       -> ping Nadia
Each problem is pinged once in #auto-apply, reminded after 3h, and sent to Thiago
privately after 6h. When it's fixed Laras says so. At 20:00 Brunei she posts the
day's report and starts fresh the next morning.

Plain code, no AI: one read per paid person per hour.
State: run_logs/laras_watch.json.
"""

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List

import requests

import approval_hold
import daily_targets
from date_utils import parse_utc_timestamp

BACKEND = os.getenv("JOBBYO_BACKEND_URL", "https://fastapi-service-03-160893319817.europe-southwest1.run.app")
CHANNEL = os.getenv("SLACK_WEBHOOK_URL_AUTO_APPLY", "").strip()       # #auto-apply
THIAGO = os.getenv("SLACK_WEBHOOK_URL_THIAGO", "").strip()            # Thiago's private DM
GALIH = os.getenv("SLACK_USER_ID_GALIH", "").strip()
NADIA = os.getenv("SLACK_USER_ID_NADIA", "").strip()

BRUNEI = timezone(timedelta(hours=8))   # no daylight saving
START_HOUR, REPORT_HOUR = 8, 20
WAIT_HOURS = 3          # approved and not applied after this -> Nadia
REMIND_HOURS = 3        # after the first ping
THIAGO_HOURS = 6        # after the first ping
FOUND = {"applied", "approved", "pending", "waiting_approval", "pending_review", "legacy"}
FILE = Path("run_logs") / "laras_watch.json"
SKIP = {"FHMjmWzGu7YN0M1LsyJP9rDXMle2"}   # Thiago's own account


def _tag(uid: str, name: str) -> str:
    return f"<@{uid}>" if uid else f"@{name}"


def _load() -> Dict[str, Any]:
    try:
        return json.loads(FILE.read_text())
    except (OSError, ValueError):
        return {}


def _save(state: Dict[str, Any]) -> None:
    FILE.parent.mkdir(exist_ok=True)
    FILE.write_text(json.dumps(state, indent=1))


def _post(url: str, text: str, dry_run: bool) -> None:
    if dry_run or not url:
        print(f"[laras] {'(dry run) ' if dry_run else '(no webhook) '}{text}")
        return
    try:
        requests.post(url, json={"text": text, "username": "Laras", "icon_emoji": ":bar_chart:"}, timeout=10)
    except requests.RequestException as exc:
        print(f"[laras] Slack failed: {exc}")


def _people() -> List[Dict[str, Any]]:
    r = requests.get(f"{BACKEND}/users/paid", timeout=30)
    r.raise_for_status()
    data = r.json()
    return data if isinstance(data, list) else data.get("users", [])


def _automation(uid: str) -> Dict[str, Any]:
    r = requests.get(f"{BACKEND}/automations/users/{uid}", timeout=30)
    if r.status_code == 404:
        return {}
    r.raise_for_status()
    return r.json()


def look(now: datetime) -> Dict[str, Any]:
    """What's wrong right now, plus what was applied today (for the report)."""
    problems: Dict[str, Dict[str, Any]] = {}
    applied_today: Dict[str, int] = {}
    day_start = now.astimezone(BRUNEI).replace(hour=0, minute=0, second=0, microsecond=0)
    for p in _people():
        uid = p.get("uid") or p.get("id") or p.get("_id")
        if not uid or uid in SKIP:
            continue
        try:
            a = _automation(uid)
        except requests.RequestException as exc:
            print(f"[laras] couldn't read {uid}: {exc}")
            continue
        if not a:
            continue
        name = p.get("displayName") or p.get("name") or p.get("email") or uid
        jobs = a.get("selectedJobs") or []

        applied = 0
        for j in jobs:
            when = parse_utc_timestamp(j.get("appliedDate") or "") if j.get("status") == "applied" else None
            if when and when >= day_start:
                applied += 1
        if applied:
            applied_today[name] = applied

        # Waiting: approved, not applied after 3h.
        waiting = []
        for j in jobs:
            if j.get("status") != "approved":
                continue
            since = parse_utc_timestamp(j.get("approvedAt") or j.get("addedAt") or "")
            if since and now - since >= timedelta(hours=WAIT_HOURS):
                waiting.append(since)
        if waiting:
            hours = int((now - min(waiting)).total_seconds() // 3600)
            age = f"{hours // 24} days" if hours >= 48 else f"{hours}h"
            problems[f"wait:{uid}"] = {"kind": "wait", "name": name,
                                       "detail": f"{len(waiting)} approved, waiting {age}"}

        # Short on jobs: only people the search is meant to fill (job titles set, not on hold).
        prefs = (a.get("settings") or {}).get("jobPreferences") or a.get("jobPreferences") or {}
        titles = prefs.get("jobTitles") or a.get("jobTitles") or a.get("job_titles")
        if not titles or approval_hold.check(a).get("held"):
            continue
        found = 0
        for j in jobs:
            added = parse_utc_timestamp(j.get("addedAt") or "")
            if j.get("status") in FOUND and added and now - added < timedelta(hours=24):
                found += 1
        target = daily_targets.for_user(uid)
        if found < target:
            problems[f"short:{uid}"] = {"kind": "short", "name": name, "detail": f"{found} of {target} jobs today"}
    return {"problems": problems, "applied_today": applied_today}


def _lines(items: List[Dict[str, Any]]) -> str:
    return "\n".join(f"  • {i['name']} – {i['detail']}" for i in items)


def check(dry_run: bool = False, now: datetime = None) -> Dict[str, Any]:
    now = now or datetime.now(timezone.utc)
    hour = now.astimezone(BRUNEI).hour
    if hour < START_HOUR or hour > REPORT_HOUR:
        return {"skipped": "outside 08:00-20:00 Brunei"}

    state = _load()
    open_ = state.get("open", {})
    day = state.setdefault("day", {"fixed": {"short": 0, "wait": 0}, "to_thiago": 0})
    seen = look(now)
    found = seen["problems"]
    who = {"short": _tag(GALIH, "Galih"), "wait": _tag(NADIA, "Nadia")}
    head = {"short": "🔍 {who} – short on jobs today:", "wait": "⏳ {who} – approved jobs not applied after 3h:"}

    # Fixed since last look.
    fixed = [open_.pop(k) for k in list(open_) if k not in found]
    for f in fixed:
        day["fixed"][f["kind"]] = day["fixed"].get(f["kind"], 0) + 1
    if fixed:
        _post(CHANNEL, "✅ Fixed:\n" + _lines(fixed), dry_run)

    # New problems, one message per person to ping.
    new = {k: v for k, v in found.items() if k not in open_}
    for kind in ("short", "wait"):
        items = [v for v in new.values() if v["kind"] == kind]
        if items:
            _post(CHANNEL, head[kind].format(who=who[kind]) + "\n" + _lines(items), dry_run)
    for k, v in new.items():
        open_[k] = {**v, "since": now.isoformat()}
    for k, v in found.items():          # keep numbers current
        open_[k]["detail"] = v["detail"]

    # Reminders (3h) and Thiago (6h).
    remind = {"short": [], "wait": []}
    thiago = []
    for v in open_.values():
        age = now - datetime.fromisoformat(v["since"])
        if age >= timedelta(hours=THIAGO_HOURS) and not v.get("to_thiago"):
            v["to_thiago"] = now.isoformat()
            thiago.append(v)
        elif age >= timedelta(hours=REMIND_HOURS) and not v.get("reminded"):
            v["reminded"] = now.isoformat()
            remind[v["kind"]].append(v)
    for kind, items in remind.items():
        if items:
            _post(CHANNEL, f"⏰ {who[kind]} – still open after 3h:\n" + _lines(items), dry_run)
    if thiago:
        day["to_thiago"] += len(thiago)
        text = "🚨 Still open after 6h, nobody acted:\n" + "\n".join(
            f"  • {v['name']} – {v['detail']} ({'Galih' if v['kind'] == 'short' else 'Nadia'})" for v in thiago)
        _post(THIAGO, text, dry_run)

    report = None
    if hour == REPORT_HOUR and state.get("reported") != now.astimezone(BRUNEI).date().isoformat():
        report = _report(now, open_, day, seen["applied_today"])
        _post(CHANNEL, report, dry_run)
        state = {"reported": now.astimezone(BRUNEI).date().isoformat()}   # fresh start tomorrow
    else:
        state["open"] = open_
        state["day"] = day
    if not dry_run:
        _save(state)
    return {"open": list(open_.values()), "new": len(new), "fixed": len(fixed),
            "reminded": sum(map(len, remind.values())), "to_thiago": len(thiago), "report": report}


def _report(now: datetime, open_: Dict[str, Any], day: Dict[str, Any], applied: Dict[str, int]) -> str:
    date = now.astimezone(BRUNEI).strftime("%b %d")
    short = [v for v in open_.values() if v["kind"] == "short"]
    wait = [v for v in open_.values() if v["kind"] == "wait"]
    text = (f"📊 Laras – end of day ({date})\n"
            f"✅ Applied today: {sum(applied.values())} across {len(applied)} people\n"
            f"🔍 Short on jobs: {day['fixed'].get('short', 0)} fixed, {len(short)} still open\n"
            f"⏳ Waiting 3h+: {day['fixed'].get('wait', 0)} fixed, {len(wait)} still open\n"
            f"🚨 Sent to Thiago: {day.get('to_thiago', 0)}")
    if short or wait:
        text += "\n\n*Still open:*\n" + _lines(short + wait)
    return text
