"""approval_hold.py - no new jobs for people who don't approve the ones they have.

A person with HOLD_AT or more jobs waiting for their approval for more than
WAIT_HOURS (48h), counting the last HOLD_DAYS (14) days only, who hasn't approved or
skipped anything in the last WAIT_HOURS either,
is "on hold": the nightly search skips them (send_jobbyo.py), the 10:00 email
asks them to go through their jobs instead of listing new ones (approve_jobs.py),
and the WhatsApp morning message sends the waiting ones (wa_agent.py has the same
rule inline - it runs in its own container). Approving or skipping in the app or
on WhatsApp brings them under HOLD_AT, and the next night's search runs again.

Only people who approve their jobs (control / approve mode): Auto Mode jobs are
never waiting. Jobs a person on our team removed, or closed postings, don't count.

Off unless JOBBYO_APPROVAL_HOLD=1.
"""

import json
import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

ENABLED = os.getenv("JOBBYO_APPROVAL_HOLD", "0").strip().lower() in ("1", "true", "yes")
HOLD_AT = int(os.getenv("JOBBYO_APPROVAL_HOLD_AT", "10") or 10)
# Only jobs added in the last HOLD_DAYS days count (older ones are stale, not a backlog).
HOLD_DAYS = int(os.getenv("JOBBYO_APPROVAL_HOLD_DAYS", "14") or 14)
# Only jobs waiting longer than this count (fresh ones had no time to be looked at).
WAIT_HOURS = int(os.getenv("JOBBYO_APPROVAL_HOLD_HOURS", "48") or 48)
# Waiting for the person's yes or no (what the app shows with Approve / Skip).
# "pending_review" is the search's own staging status, not shown yet: not counted.
WAITING = {"", "pending", "waiting_approval", "in_queue"}
RUN_LOGS = Path("run_logs")


def _when(value: Any) -> Optional[datetime]:
    """A job's added time as an aware UTC datetime (a bare date = midnight UTC)."""
    if not value:
        return None
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    try:
        d = datetime.fromisoformat(str(value).replace("Z", "+00:00")[:32])
        return d.astimezone(timezone.utc) if d.tzinfo else d.replace(tzinfo=timezone.utc)
    except ValueError:
        try:
            return datetime.combine(date.fromisoformat(str(value)[:10]), datetime.min.time(), timezone.utc)
        except ValueError:
            return None


def _added(job: Dict[str, Any]) -> Optional[datetime]:
    for k in ("addedAt", "createdAt", "added_at", "created_at"):
        d = _when(job.get(k))
        if d:
            return d
    return None


def waiting_old(jobs: Iterable[Dict[str, Any]], today: Any = None) -> List[Dict[str, Any]]:
    """Jobs waiting for their approval for more than WAIT_HOURS (and added in the last
    HOLD_DAYS days), oldest first. `today` is ignored (kept for callers): it's always now."""
    now = datetime.now(timezone.utc)
    start, cutoff = now - timedelta(days=HOLD_DAYS), now - timedelta(hours=WAIT_HOURS)
    out = []
    for j in jobs or []:
        if not isinstance(j, dict) or j.get("removedByOperator") or j.get("jobClosed"):
            continue
        if str(j.get("status") or "").strip().lower() not in WAITING:
            continue
        added = _added(j)
        if added and start <= added < cutoff:
            out.append(j)
    return sorted(out, key=lambda j: str(j.get("addedAt") or j.get("createdAt") or ""))


def active_recently(jobs: Iterable[Dict[str, Any]]) -> bool:
    """Approved or skipped anything in the last WAIT_HOURS (approvedAt / rejectedAt,
    set by the backend from the app and WhatsApp): someone still going through their jobs."""
    since = datetime.now(timezone.utc) - timedelta(hours=WAIT_HOURS)
    for j in jobs or []:
        if isinstance(j, dict):
            for k in ("approvedAt", "rejectedAt"):
                t = _when(j.get(k))
                if t and t >= since:
                    return True
    return False


def _mode(automation: Dict[str, Any]) -> str:
    """Same reading as send_jobbyo.py / approve_jobs.py get_automation_mode."""
    cfg = (automation or {}).get("applyConfig")
    if not cfg:
        return "approve"
    if cfg.get("reviewBeforeSubmit") is not False:
        return "control"
    if cfg.get("requireApproval") is not False:
        return "approve"
    return "auto"


def override(automation: Dict[str, Any]) -> str:
    """The team's choice in the admin (automation.approvalHold.mode): "off" = never on
    hold (search runs), "on" = job search paused by hand, "" = the rule decides."""
    o = (automation or {}).get("approvalHold") or {}
    m = str(o.get("mode") or "").lower() if isinstance(o, dict) else ""
    return m if m in ("on", "off") else ""


def check(automation: Dict[str, Any], today: Any = None, mode: Optional[str] = None) -> Dict[str, Any]:
    """{held, waiting, by} for one person. by: "rule" (10+ waiting 48h+, quiet 48h) or
    "team" (paused by hand in the admin). The hold emails / WhatsApp go only for "rule".
    mode: pass the caller's own reading of it."""
    a = automation or {}
    o = override(a)
    jobs = a.get("selectedJobs") or (a.get("automation_data") or {}).get("selectedJobs") or []
    n = len(waiting_old(jobs, today))
    if o == "on":
        return {"held": True, "waiting": n, "by": "team", "override": o}
    if o == "off" or (mode or _mode(a)) == "auto":
        return {"held": False, "waiting": n if o == "off" else 0, "by": "", "override": o}
    held = n >= HOLD_AT and not active_recently(jobs)
    return {"held": held, "waiting": n, "by": "rule" if held else "", "override": o}


def save_held(held: List[Dict[str, Any]], day: date) -> None:
    """run_logs/held_<day>.json: who the search skipped tonight (the email and Slack read it)."""
    try:
        RUN_LOGS.mkdir(exist_ok=True)
        (RUN_LOGS / f"held_{day.isoformat()}.json").write_text(json.dumps(held, indent=1))
    except OSError:
        pass


def load_held(day: date) -> List[Dict[str, Any]]:
    try:
        return json.loads((RUN_LOGS / f"held_{day.isoformat()}.json").read_text())
    except (OSError, ValueError):
        return []
