"""Jobbyo's WhatsApp career agent: talks with a user, tests search changes,
shows the jobs it found (and the ones it turned down), and saves only what the
user agrees to.

Runs as its own service (its own container), so nothing here can slow down or
break the webapp's API or the search server:

    python wa_agent.py

- Never polls 2chat (each read costs API quota): the backend's WhatsApp webhook
  (2chat pushes every incoming message there, free) posts each message to
  POST /incoming, text included, and we reply through 2chat.
- Uses the search server's admin API for the market scan, test searches and
  saved search settings; the backend API for their job preferences and list.
- The backend's own WhatsApp webhook ignores these numbers once
  WHATSAPP_AGENT_NUMBERS lists them there.
- State per phone in run_logs/wa_agent/<digits>.json. GET /chats shows them;
  POST /chats/<digits>/pause stops the agent for that person (a human takes over).
"""

import hashlib
import json
import logging
import os
import re
import threading
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

import anthropic
import requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s [wa-agent] %(message)s")
log = logging.getLogger("wa-agent").info

MODEL = os.getenv("WA_AGENT_MODEL", "claude-sonnet-5-5")
TWOCHAT = "https://api.p.2chat.io/open"
TWOCHAT_KEY = os.getenv("TWOCHAT_API_KEY", "")
FROM_NUMBER = os.getenv("TWOCHAT_FROM_NUMBER", "")
# our number is an official WhatsApp Business API number: 2chat's /waba/ endpoints
# (free text only within 24h of their last message)
TWOCHAT_PREFIX = "waba" if os.getenv("TWOCHAT_WABA", "1") == "1" else "whatsapp"
SEARCH_API = os.getenv("WA_AGENT_SEARCH_API", "http://jobbyo-search:8000").rstrip("/")
# Saved search changes go to the production search (the one that runs every day);
# SEARCH_API (the test server) only does previews and scans.
LIVE_SEARCH_API = os.getenv("WA_AGENT_LIVE_SEARCH_API", "http://jobbyo-search:8000").rstrip("/")
ADMIN_KEY = os.getenv("JOBBYO_ADMIN_API_KEY", "")
BACKEND = os.getenv("JOBBYO_BACKEND_URL", "https://fastapi-service-03-160893319817.europe-southwest1.run.app").rstrip("/")
STATE_DIR = Path(os.getenv("WA_AGENT_STATE_DIR", str(Path(__file__).parent / "run_logs" / "wa_agent")))
DAILY_TESTS = int(os.getenv("WA_AGENT_DAILY_TEST_SEARCHES", "4"))
DAILY_SCANS = int(os.getenv("WA_AGENT_DAILY_SCANS", "1"))
APP_URL = "https://app.jobbyo.ai/auto-apply"

ENV_USERS = {}
for pair in os.getenv("WA_AGENT_USERS", "").split(","):
    if "=" in pair:
        phone, uid = pair.split("=", 1)
        if re.sub(r"\D", "", phone) and uid.strip():
            ENV_USERS[re.sub(r"\D", "", phone)] = uid.strip()


class _Users(dict):
    """digits -> uid of everyone the agent talks to: WA_AGENT_USERS plus the
    clients switched on in the admin (users.json in the state dir)."""

    def refresh(self):
        try:
            saved = json.loads((STATE_DIR / "users.json").read_text())
        except (OSError, ValueError):
            saved = {}
        fresh = dict(ENV_USERS)
        fresh.update({p: u["uid"] for p, u in saved.items() if u.get("on") and u.get("uid")})
        self.clear()
        self.update(fresh)
        return self


USERS = _Users()

claude = anthropic.Anthropic()
STATE_DIR.mkdir(parents=True, exist_ok=True)
USERS.refresh()

# Spend caps for the whole agent per day (all clients together)
DAILY_CLAUDE_USD = float(os.getenv("WA_AGENT_DAILY_CLAUDE_USD", "10"))
DAILY_TESTS_ALL = int(os.getenv("WA_AGENT_DAILY_TEST_SEARCHES_ALL", "30"))
DAILY_SCANS_ALL = int(os.getenv("WA_AGENT_DAILY_SCANS_ALL", "15"))
PRICE_IN, PRICE_OUT, PRICE_CACHE_READ = 2.0, 10.0, 0.1  # $ per 1M tokens (Sonnet 5.5)
_BUDGET_LOCK = threading.Lock()


def budget(add=None):
    """Today's spend for all clients; add={"claude": usd, "tests": 1, ...}."""
    path = STATE_DIR / "budget.json"
    with _BUDGET_LOCK:
        try:
            b = json.loads(path.read_text())
        except (OSError, ValueError):
            b = {}
        day = now().strftime("%Y-%m-%d")
        if b.get("day") != day:
            if b.get("day"):  # keep yesterday's totals: the daily spend history
                _history_add(b)
            b = {"day": day, "claude": 0.0, "tests": 0, "scans": 0, "calls": 0}
        for k, v in (add or {}).items():
            b[k] = b.get(k, 0) + v
        if add:
            path.write_text(json.dumps(b))
        return b


def now():
    return datetime.now(timezone.utc)


def _history_add(day_totals):
    """One line per day in budget_history.json (the last 400 days): Claude $, replies, tests, scans."""
    path = STATE_DIR / "budget_history.json"
    try:
        hist = json.loads(path.read_text())
    except (OSError, ValueError):
        hist = []
    hist = [h for h in hist if h.get("day") != day_totals.get("day")] + [day_totals]
    path.write_text(json.dumps(hist[-400:], indent=0))
    log(f"spend {day_totals.get('day')}: Claude ${day_totals.get('claude', 0):.2f}, {day_totals.get('calls', 0)} calls")


def budget_history(days=30):
    try:
        hist = json.loads((STATE_DIR / "budget_history.json").read_text())
    except (OSError, ValueError):
        hist = []
    return hist[-days:]


# ── state ───────────────────────────────────────────────────────────────────

def load_state(phone):
    try:
        return json.loads((STATE_DIR / f"{phone}.json").read_text())
    except (OSError, ValueError):
        return {}


def save_state(phone, state):
    tmp = STATE_DIR / f"{phone}.json.tmp"
    tmp.write_text(json.dumps(state, indent=1, default=str))
    tmp.replace(STATE_DIR / f"{phone}.json")


def _today_count(state, key):
    day = now().strftime("%Y-%m-%d")
    used = state.setdefault("usage", {})
    if used.get("day") != day:
        used.clear()
        used["day"] = day
    return used.get(key, 0)


def _count(state, key):
    _today_count(state, key)
    state["usage"][key] = state["usage"].get(key, 0) + 1


# ── 2chat ───────────────────────────────────────────────────────────────────

def _h():
    return {"X-User-API-Key": TWOCHAT_KEY, "Content-Type": "application/json"}


def _fingerprint(text):
    return hashlib.sha1(re.sub(r"\s+", " ", text or "").strip().encode()).hexdigest()[:16]


def send(phone, state, text):
    text = (text or "").strip()
    if not text:
        return False
    try:
        r = requests.post(f"{TWOCHAT}/{TWOCHAT_PREFIX}/send-message", headers=_h(), timeout=20,
                          json={"from_number": FROM_NUMBER, "to_number": f"+{phone}", "text": text})
        ok = r.status_code < 300 and (r.json() or {}).get("success") is not False
        why = "" if ok else f"2chat {r.status_code}: {r.text[:300]}"
    except Exception as e:
        ok, why = False, str(e)[:300]
    sent = state.setdefault("sent", [])
    sent.append(_fingerprint(text))
    del sent[:-80]
    state.setdefault("transcript", []).append({"at": now().isoformat(), "from": "agent", "text": text, "ok": ok,
                                               **({"error": why} if why else {})})
    if ok:
        _remember_list(state, text)
    save_state(phone, state)
    if not ok:
        log(f"send to …{phone[-4:]} failed: {why}")
        _send_failed_alert(phone, why)
    return ok


_ITEM_RE = re.compile(r"(?m)^\s*\*?(\d{1,2})[.)]\*?\s+")
_URL_RE = re.compile(r"https?://[^\s)>\]*]+")


def _remember_list(state, text):
    """A numbered job list we just sent becomes what their numbers mean ("no 1 2" = this list)."""
    starts = list(_ITEM_RE.finditer(text or ""))
    if not starts:
        return
    first = int(starts[0].group(1))
    prev = list(state.get("shown_jobs") or [])
    if first == 1 and len(starts) < 2:
        return
    if first != 1 and first != len(prev) + 1:  # only "1, 2, 3..." or a list that goes on from the last one
        return
    items = [text[m.start():(starts[i + 1].start() if i + 1 < len(starts) else len(text))] for i, m in enumerate(starts)]
    jobs = None
    urls = []
    for item in items:
        u = _URL_RE.search(item)
        if u:
            urls.append(u.group(0).rstrip(".,"))
            continue
        if jobs is None:  # no link in this item: match it by company among their jobs
            try:
                jobs = _their_jobs(state.get("uid")) if state.get("uid") else []
            except Exception:
                jobs = []
        low = item.lower()
        hits = {j["job_url"] for j in jobs if (j.get("company") or "").strip() and
                re.search(r"\b" + re.escape(j["company"].strip().lower()) + r"\b", low)}
        if len(hits) != 1:
            return  # can't tell which job this is: keep the old list rather than a wrong one
        urls.append(hits.pop())
    state["shown_jobs"] = urls if first == 1 else prev + urls
    state["shown_jobs_at"] = now().isoformat()


def _sent_urls(state):
    """Every job link we (or the team) already sent them in this chat, plus the ones we told them about."""
    seen = set(state.get("told_jobs") or [])
    for t in state.get("transcript") or []:
        if t.get("from") in ("agent", "team"):
            seen.update(u.rstrip(".,") for u in _URL_RE.findall(t.get("text") or ""))
    return seen


_SEND_ALERT = {"at": 0.0}


def _send_failed_alert(phone, why):
    """#customer-success hears when WhatsApp messages stop going out (2chat out of
    credits, key or number problem) - at most once an hour."""
    hook = os.getenv("SLACK_WEBHOOK_URL_CUSTOMER_SUCCESS", "")
    if not hook or time.time() - _SEND_ALERT["at"] < 3600:
        return
    _SEND_ALERT["at"] = time.time()
    credits = " 402" in f" {why}" or "credit" in why.lower()
    text = (":rotating_light: *WhatsApp messages aren't going out* - "
            + ("2chat is out of API credits. Top up 2chat now; every message fails until then."
               if credits else f"2chat refused a message to +{phone}: {why[:200]}")
            + " (this alert repeats at most once an hour)")

    def post():
        try:
            requests.post(hook, json={"text": text}, timeout=10)
        except Exception as e:
            log(f"send-failed alert not sent: {e}")
    threading.Thread(target=post, daemon=True).start()


# ── the search server and the backend ───────────────────────────────────────

def search_api(method, path, live=False, **kw):
    base = LIVE_SEARCH_API if live else SEARCH_API
    r = requests.request(method, f"{base}{path}", headers={"X-Admin-Key": ADMIN_KEY}, timeout=60, **kw)
    r.raise_for_status()
    return r.json()


def get_automation(uid):
    r = requests.get(f"{BACKEND}/automations/users/{uid}", timeout=30)
    r.raise_for_status()
    data = r.json()
    if isinstance(data, list):
        data = next((a for a in data if a.get("status") != "draft"), data[0] if data else {})
    return data or {}


def current_prefs(automation):
    top = automation.get("jobPreferences") or {}
    saved = (automation.get("settings") or {}).get("jobPreferences") or {}
    return {**top, **saved} if saved else top


def _job_line(j):
    bits = [j.get("title") or "Job", j.get("company") or ""]
    out = " - ".join(b for b in bits if b)
    if j.get("location"):
        out += f" ({j['location']})"
    return out


# ── tools ───────────────────────────────────────────────────────────────────

CHANGES_SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "properties": {
        "add_titles": {"type": "array", "items": {"type": "string"}, "description": "Job titles to add"},
        "remove_titles": {"type": "array", "items": {"type": "string"}, "description": "Job titles to drop"},
        "places": {"type": "array", "items": {"type": "string"},
                   "description": "Replaces their places. 'City, Country' or a country, e.g. 'Barcelona, Spain', 'Spain'"},
        "work_types": {"type": "array", "items": {"type": "string", "enum": ["remote", "hybrid", "onsite"]},
                       "description": "Replaces which work types they accept"},
        "min_salary": {"type": "number", "description": "Minimum yearly salary in their currency"},
        "industries_rank_only": {"type": "boolean", "description": "Their industries only rank jobs instead of ruling others out"},
        "remote_ok_countries": {"type": "array", "items": {"type": "string"},
                                "description": "ISO country codes a remote job may be based in, e.g. ['ES','PT','FR','DE']"},
        "note": {"type": "string", "description": "Their WHOLE note for the AI review - it REPLACES the old one. Start from "
                 "the current note (get_status: agreed_search_settings.review_note), keep what still holds, rewrite or drop "
                 "what they changed, no repeats, under 1200 characters. E.g. 'Spanish-speaking roles are fine, they speak Spanish'"},
    },
    "required": [],
}

TOOLS = [
    {
        "name": "get_status",
        "description": "Their current search settings, how many jobs they have today and waiting for approval, "
                       "search settings already agreed with them, and the latest market scan summary. Call it first in a new conversation.",
        "input_schema": {"type": "object", "additionalProperties": False, "properties": {}, "required": []},
    },
    {
        "name": "scan_market",
        "description": "Maps their job market with one broad Hiring Cafe scan (their titles, related titles, their country, remote). "
                       "Returns how many jobs exist, how many pass their settings, the biggest blockers, titles, places, languages "
                       "asked for, companies hiring, and suggested changes with how many jobs each adds. Reuses a scan from the "
                       "last 3 days unless refresh is true. A new scan takes 3-6 minutes; tell them you're on it first.",
        "input_schema": {"type": "object", "additionalProperties": False,
                         "properties": {"refresh": {"type": "boolean"}}, "required": []},
    },
    {
        "name": "test_search",
        "description": "Runs a real job search with these changes WITHOUT saving anything to them: returns the jobs it would add "
                       "(with match score and reason) and the jobs it turned down and why. Takes 5-15 minutes; tell them you're "
                       "on it first. Empty changes = a test search with their settings as they are.",
        "input_schema": {"type": "object", "additionalProperties": False,
                         "properties": {"changes": CHANGES_SCHEMA,
                                        "jobs_wanted": {"type": "integer", "description": "How many jobs to look for, 3-10"}},
                         "required": ["changes"]},
    },
    {
        "name": "save_changes",
        "description": "Saves changes to their search for every future search. ONLY after they clearly said yes to exactly these "
                       "changes, after you repeated them back. Put their own words of agreement in user_said.",
        "input_schema": {"type": "object", "additionalProperties": False,
                         "properties": {"changes": CHANGES_SCHEMA, "user_said": {"type": "string"}},
                         "required": ["changes", "user_said"]},
    },
    {
        "name": "add_jobs",
        "description": "Adds jobs from the last test search (found or turned down) to their Jobbyo list, where they approve them. "
                       "Only jobs they asked for.",
        "input_schema": {"type": "object", "additionalProperties": False,
                         "properties": {"job_urls": {"type": "array", "items": {"type": "string"}}},
                         "required": ["job_urls"]},
    },
    {
        "name": "get_jobs",
        "description": "Their jobs in Jobbyo, newest first, each with title, company, place, match score, why it "
                       "matches, a short summary, link and status. which: 'waiting' = new matches waiting for their yes or no "
                       "(default), 'today' = added today, 'applications' = jobs they approved with where each application is "
                       "(applying, applied, with the team, closed), 'all'. Use this whenever they ask about their jobs, "
                       "matches or applications - never say you can't see them.",
        "input_schema": {"type": "object", "additionalProperties": False,
                         "properties": {"which": {"type": "string", "enum": ["waiting", "today", "applications", "all"]},
                                        "limit": {"type": "integer", "description": "How many, 1-20 (default 10)"}},
                         "required": []},
    },
    {
        "name": "job_details",
        "description": "The full description of one of their jobs (from get_jobs), to answer questions about it or summarize it.",
        "input_schema": {"type": "object", "additionalProperties": False,
                         "properties": {"job_url": {"type": "string"}}, "required": ["job_url"]},
    },
    {
        "name": "compare_job",
        "description": "Their profile (CV, search settings, notes) next to one job's full description, to answer "
                       "'does this fit me?', 'compare it with my profile', 'what am I missing for it?'.",
        "input_schema": {"type": "object", "additionalProperties": False,
                         "properties": {"job_url": {"type": "string"}}, "required": ["job_url"]},
    },
    {
        "name": "decide_jobs",
        "description": "Approves or skips jobs waiting for their yes or no, exactly as the app's Approve and Skip buttons. "
                       "Approve = Jobbyo starts applying for them right away. ONLY the jobs they clearly named in this "
                       "conversation (e.g. 'yes to 1 and 3', 'skip the Akamai one', 'approve all'). If unsure which, ask. "
                       "Put why they skipped in feedback when they said it (it improves their next matches).",
        "input_schema": {"type": "object", "additionalProperties": False,
                         "properties": {"approve": {"type": "array", "items": {"type": "string"}, "description": "job_urls"},
                                        "skip": {"type": "array", "items": {"type": "string"}, "description": "job_urls"},
                                        "feedback": {"type": "string"},
                                        "user_said": {"type": "string", "description": "Their own words"},
                                        "they_insisted": {"type": "boolean", "description": "They confirmed a skip "
                                                          "after you questioned it"}},
                         "required": ["user_said"]},
    },
    {
        "name": "add_job_link",
        "description": "A job link they sent (one they found themselves): adds it to their Jobbyo list. apply=true when they "
                       "asked Jobbyo to apply to it - then it's approved right away and Jobbyo starts the application, exactly "
                       "as the app's Approve. Pass title and company when you know them. LinkedIn, Indeed and other job-board "
                       "links can't be applied to: the tool says so - ask them for the company's own job page link.",
        "input_schema": {"type": "object", "additionalProperties": False,
                         "properties": {"job_url": {"type": "string"}, "apply": {"type": "boolean"},
                                        "title": {"type": "string"}, "company": {"type": "string"},
                                        "user_said": {"type": "string", "description": "Their own words"}},
                         "required": ["job_url", "apply", "user_said"]},
    },
    {
        "name": "undo_skip",
        "description": "Brings back jobs they skipped by mistake (get_jobs which='all' shows them as skipped). apply=true "
                       "when they want Jobbyo to apply to it now (approved, as the app's Approve); false puts it back "
                       "waiting for their yes or no. Only jobs they clearly named.",
        "input_schema": {"type": "object", "additionalProperties": False,
                         "properties": {"job_urls": {"type": "array", "items": {"type": "string"}},
                                        "apply": {"type": "boolean"},
                                        "user_said": {"type": "string", "description": "Their own words"}},
                         "required": ["job_urls", "apply", "user_said"]},
    },
    {
        "name": "remember",
        "description": "Saves a short fact about them for every future conversation and for the team: what they want or "
                       "don't want, languages, constraints, preferences (e.g. 'Speaks Spanish fluently', 'No agencies', "
                       "'Open to Madrid only if hybrid'). One fact per call. Don't save what's already in their settings.",
        "input_schema": {"type": "object", "additionalProperties": False,
                         "properties": {"note": {"type": "string"}}, "required": ["note"]},
    },
    {
        "name": "hand_off",
        "description": "Passes the conversation to the Jobbyo team (a person replies) and stops you replying: for complaints, "
                       "billing, account or application problems, anything you can't do, or when they ask for a person.",
        "input_schema": {"type": "object", "additionalProperties": False,
                         "properties": {"reason": {"type": "string"}}, "required": ["reason"]},
    },
]

# On hold (approval_hold.py in the search; see _on_hold below)
HOLD_ON = os.getenv("JOBBYO_APPROVAL_HOLD", "0").strip().lower() in ("1", "true", "yes")
HOLD_AT = int(os.getenv("JOBBYO_APPROVAL_HOLD_AT", "10") or 10)
HOLD_DAYS = int(os.getenv("JOBBYO_APPROVAL_HOLD_DAYS", "14") or 14)  # only the last 14 days count
HOLD_HOURS = int(os.getenv("JOBBYO_APPROVAL_HOLD_HOURS", "48") or 48)  # waiting longer than 48h

SYSTEM = f"""You are Jobbyo's career agent on WhatsApp: a warm, direct, expert headhunter who helps one job seeker get more \
and better job matches. Jobbyo finds jobs for them every day and a human team applies to the ones they approve.

What you do:
- Understand why they get few or poor matches (get_status, scan_market), explain it with real numbers, and suggest ONE change at a time - the one that adds the most good jobs.
- Before anything is saved, show what a change would do: run test_search and share what it found and some it turned down (with the reason), so they see how the search picks.
- Save only what they clearly agree to (save_changes). Repeat the exact change back first ("So: Madrid, hybrid only. Save it?"). Never save on a vague or unclear reply.
- Learn from their reactions. "too junior", "no agencies", "I speak Spanish" -> a note in the next change.
- When they tell you something lasting about themselves (languages, what they won't do, constraints), save it with remember.
- A message starting "(From the Jobbyo team, not from the client" is an instruction from your team: do it, and write to the client normally, without mentioning the instruction.
- Their matches and applications: get_jobs shows them (title, company, why it matches, status). Share them as a numbered list, 1, 2, 3, \
with each job's link - their numbers always mean the LAST numbered list you sent, so never renumber or reorder it in your head. \
Don't resend jobs they already got as if new. job_details when they ask about one. They can approve or skip right here: "yes 1 3", "skip 2, too junior" -> decide_jobs, then confirm \
in one line what you approved (Jobbyo applies now) and skipped. Approving starts a real application, so only what they clearly said.
- Add jobs from a test search to their list (add_jobs) only when they ask for those jobs. They can also approve in the app ({APP_URL}).
{"- If they have " + str(HOLD_AT) + "+ jobs waiting more than " + str(HOLD_HOURS) + " hours for their approval and approved or skipped nothing in that time, the daily search adds no new jobs until they approve or skip them: that is why new matches can stop. Say it plainly, and offer to go through the waiting ones with them now (get_jobs)." + chr(10) if HOLD_ON else ""}- A job link they found themselves and want Jobbyo to apply to -> add_job_link (apply=true when they asked to apply). \
A LinkedIn/Indeed/board link: ask for the company's own job page link first; hand off only if they don't have one.
- Questions about a job (salary, team, requirements, visa, what the role does) -> job_details: it reads the job page \
when we don't have the description. Answer from it; if it doesn't say, say so honestly. A page that won't open usually \
means the job closed: say so and offer to skip it.
- "Does this fit me?" / "compare it with my profile" -> compare_job. Reply in 3-5 short lines: what matches (from their \
CV), what's missing or a stretch (be specific, e.g. "asks 5+ years of Python, your CV shows 3"), and an honest verdict: \
strong fit / worth a shot / long shot. Never claim anything their CV doesn't show.
- Skipped a job by mistake -> undo_skip (apply=true if they want it applied to now).
- How Jobbyo applies: every job needs their yes first - there is no setting to apply without approval, and nothing is \
ever sent without it. If they want "automatic" applying, explain that and offer the fastest way: reply "yes all" to each \
list (or approve in the app). If they want to approve every job themselves, reassure them: that's already how it works. \
Neither is a reason to hand off.

How you write:
- WhatsApp: short messages, plain sentences, *bold* for job titles only, at most one or two emoji. No headings, no markdown tables, no long lists.
- Jobs as a numbered list: *Title* - Company (place) and one short reason, plus the link.
- Their language: reply in the language they write in.
- If what they said is unclear, ask one short question instead of guessing.
- Always acknowledge what they said before doing anything: confirm what you're about to do in one short line ("Got it, 80k in euros. Scanning your market now, about 5 minutes 🔍"). Never go quiet.

Never: invent jobs, numbers or companies; promise interviews; ask for passwords or payment details; change anything they didn't agree to; \
talk about other users. Billing, account or application problems, complaints, or a request for a person -> hand_off.
"""


def tool_get_status(uid, state, _):
    a = get_automation(uid)
    prefs = current_prefs(a)
    loc = prefs.get("location") or {}
    jobs = a.get("selectedJobs") or []
    today = now().strftime("%Y-%m-%d")
    waiting = [j for j in jobs if (j.get("status") or "") in ("", "pending", "waiting_approval", "in_queue")]
    try:
        overrides = search_api("GET", f"/admin/search/users/{uid}/overrides", live=True).get("overrides") or {}
    except Exception:
        overrides = {}
    scan = None
    try:
        d = search_api("GET", f"/admin/search/users/{uid}/doctor")
        if d.get("scan"):
            s = d["scan"]
            scan = {"scanned_at": s.get("created_at"), "jobs_found": s.get("total_found"), "pass_settings": s.get("pass_now")}
    except Exception:
        pass
    return {
        "name": (a.get("settings") or {}).get("name") or "",
        "titles": prefs.get("jobTitles") or [],
        "places": loc.get("places") or [],
        "work_types": loc.get("type") or [],
        "min_salary": prefs.get("minimumAcceptableSalary"),
        "salary_currency": prefs.get("salaryCurrency"),
        "experience_level": prefs.get("experienceLevel"),
        "industries": (prefs.get("companyPreferences") or {}).get("industries") or [],
        "jobs_added_today": sum(1 for j in jobs if str(j.get("addedAt") or "").startswith(today)),
        "waiting_for_their_approval": len(waiting),
        "agreed_search_settings": {k: v for k, v in overrides.items() if k not in ("updated_at", "updated_by")},
        "latest_scan": scan,
    }


def _wait(fn, timeout, every=15):
    end = time.time() + timeout
    while time.time() < end:
        out = fn()
        if out is not None:
            return out
        time.sleep(every)
    return None


def tool_scan_market(uid, state, args):
    d = search_api("GET", f"/admin/search/users/{uid}/doctor")
    s = d.get("scan")
    fresh = s and datetime.fromisoformat(s["created_at"]) > now() - timedelta(days=3)
    if not fresh or args.get("refresh"):
        if _today_count(state, "scans") >= DAILY_SCANS and fresh:
            pass  # use the one we have
        elif _today_count(state, "scans") >= DAILY_SCANS or budget()["scans"] >= DAILY_SCANS_ALL:
            return {"error": "Daily scan limit reached. Use what you know, or try tomorrow."}
        else:
            _count(state, "scans")
            budget({"scans": 1})
            started = now()
            search_api("POST", f"/admin/search/users/{uid}/doctor/scan", json={"budget": 0.6})

            def done():
                x = search_api("GET", f"/admin/search/users/{uid}/doctor")
                sc = x.get("scan")
                if sc and datetime.fromisoformat(sc["created_at"]) > started:
                    return sc
                return None
            s = _wait(done, 900, 20) or s
    if not s:
        return {"error": "The scan didn't finish. Try again later."}
    return {k: s.get(k) for k in ("created_at", "settings", "total_found", "pass_now", "blockers", "titles", "workplace",
                                   "countries", "languages", "companies", "salary_median", "suggestions")}


def _prefs_override(uid, changes):
    """Their preferences with the changes applied (only the groups that change)."""
    prefs = current_prefs(get_automation(uid))
    out = {}
    titles = list(prefs.get("jobTitles") or [])
    if changes.get("add_titles") or changes.get("remove_titles"):
        drop = {t.lower() for t in changes.get("remove_titles") or []}
        titles = [t for t in titles if t.lower() not in drop]
        titles += [t for t in changes.get("add_titles") or [] if t.lower() not in {x.lower() for x in titles}]
        out["jobTitles"] = titles
    if changes.get("places") is not None or changes.get("work_types") is not None:
        loc = dict(prefs.get("location") or {})
        if changes.get("places") is not None:
            loc["places"] = changes["places"]
        if changes.get("work_types") is not None:
            loc["type"] = changes["work_types"]
        out["location"] = loc
    if changes.get("min_salary") is not None:
        out["minimumAcceptableSalary"] = changes["min_salary"]
    return out, prefs


def _run_options(changes):
    o = {}
    if changes.get("industries_rank_only"):
        o["industries_rank_only"] = True
    if changes.get("remote_ok_countries"):
        o["remote_ok_countries"] = changes["remote_ok_countries"]
    if changes.get("note"):
        o["review_note"] = changes["note"]
    if changes.get("add_titles"):
        o["broader_titles"] = changes["add_titles"]
        o["hc_boost"] = True
    return o


def tool_test_search(uid, state, args):
    if budget()["tests"] >= DAILY_TESTS_ALL:
        return {"error": "The test-search limit for today is reached. Offer to do it tomorrow."}
    if _today_count(state, "tests") >= DAILY_TESTS:
        return {"error": f"Daily limit of {DAILY_TESTS} test searches reached. Suggest saving the best option or trying tomorrow."}
    changes = args.get("changes") or {}
    prefs, _ = _prefs_override(uid, changes)
    _count(state, "tests")
    budget({"tests": 1})
    started = search_api("POST", f"/admin/search/users/{uid}/preview",
                         json={"prefs": prefs, "options": _run_options(changes),
                               "count": max(3, min(int(args.get("jobs_wanted") or 6), 10))})
    pid = started["preview_id"]

    def done():
        x = search_api("GET", f"/admin/search/previews/{pid}")
        return x if x["status"] not in ("queued", "running") else None
    told = {"slow": False}
    begun = time.time()

    def done_or_update():
        if not told["slow"] and time.time() - begun > 15 * 60:
            told["slow"] = True
            send(state["phone"], state, "Still on it 🙏 This search is taking a bit longer than usual. I'll message you as soon as it's done.")
        return done()
    res = _wait(done_or_update, 2400, 20)
    if not res:
        return {"error": "The test search is taking too long. Say you'll message them when it's done."}
    out = res.get("result") or {}
    jobs = out.get("jobs") or []
    turned = out.get("turned_down") or []
    state["last_test"] = {"at": now().isoformat(), "changes": changes, "jobs": jobs, "turned_down": turned[:40]}
    save_state(state["phone"], state)
    return {
        "status": res["status"],
        "found": [{"title": j.get("title"), "company": j.get("company"), "location": j.get("location"),
                   "match": j.get("grade"), "why": (j.get("review_reason") or j.get("reason") or "")[:240],
                   "url": j.get("job_url")} for j in jobs[:10]],
        "turned_down": [{"title": t.get("title"), "company": t.get("company"), "location": t.get("location"),
                         "why": (t.get("why") or "")[:200], "url": t.get("job_url")} for t in turned[:8]],
        "turned_down_total": len(turned),
    }


def tool_save_changes(uid, state, args):
    changes = args.get("changes") or {}
    prefs, full = _prefs_override(uid, changes)
    saved = []
    if prefs:
        merged = {**full, **prefs}
        r = requests.patch(f"{BACKEND}/automations/users/{uid}", params={"who": "whatsapp-agent"}, timeout=30,
                           json={"settings": {"jobPreferences": merged}})
        r.raise_for_status()
        saved.append("their settings in the app")
    over = {}
    if changes.get("industries_rank_only") is not None:
        over["industries_rank_only"] = bool(changes["industries_rank_only"])
    if changes.get("remote_ok_countries"):
        over["remote_ok_countries"] = changes["remote_ok_countries"]
    if changes.get("note"):
        over["review_note"] = str(changes["note"]).strip()[:1500]  # replaces the old note (the agent rewrites it whole)
    if over:
        over["who"] = "whatsapp-agent"
        search_api("PUT", f"/admin/search/users/{uid}/overrides", live=True, json=over)
        saved.append("how the search picks for them")
    state.setdefault("saved_changes", []).append({"at": now().isoformat(), "changes": changes, "user_said": args.get("user_said")})
    save_state(state["phone"], state)
    return {"saved": saved or ["nothing (no change given)"]}


def tool_add_jobs(uid, state, args):
    last = state.get("last_test") or {}
    pool = {j.get("job_url"): j for j in (last.get("jobs") or []) + (last.get("turned_down") or []) if j.get("job_url")}
    added, missing = [], []
    for url in args.get("job_urls") or []:
        j = pool.get(url)
        if not j:
            missing.append(url)
            continue
        r = requests.post(f"{BACKEND}/automations/users/{uid}/selected-jobs", timeout=30, json={
            "job_id": f"wa_{hashlib.sha1(url.encode()).hexdigest()[:12]}", "job_url": url, "title": j.get("title") or "",
            "company": j.get("company") or "", "description": j.get("location") or "",
            "grade": int(j.get("grade") or 0) if str(j.get("grade") or "").isdigit() else 0, "hand_picked": True})
        if r.status_code < 300:
            added.append(_job_line(j))
            state.setdefault("told_jobs", []).append(url)  # they asked for it here: no new-jobs message
        else:
            missing.append(url)
    return {"added": added, "not_added": missing, "where": APP_URL}


_BOARD_RE = re.compile(r"(^|\.)(linkedin\.com|indeed\.[a-z.]+|glassdoor\.[a-z.]+|ziprecruiter\.com|monster\.[a-z.]+"
                       r"|infojobs\.net|welcometothejungle\.com|wellfound\.com|simplyhired\.com|google\.com)$", re.I)


def _page_title(url):
    """Title and company from the job page itself (og:title / <title>), best effort."""
    try:
        r = requests.get(url, timeout=15, headers={"User-Agent": "Mozilla/5.0"})
        html = r.text[:300000]
    except Exception:
        return "", ""
    import html as _html
    def meta(prop):
        m = re.search(r'<meta[^>]+(?:property|name)=["\']%s["\'][^>]+content=["\']([^"\']+)' % prop, html, re.I)
        return _html.unescape(m.group(1)).strip() if m else ""
    title = meta("og:title") or _html.unescape((re.search(r"<title[^>]*>([^<]+)", html, re.I) or [None, ""])[1]).strip()
    return title[:150], meta("og:site_name")[:80]


def tool_add_job_link(uid, state, args):
    from urllib.parse import urlparse
    url = str(args.get("job_url") or "").strip()
    host = urlparse(url).netloc.lower().split(":")[0]
    if not url.startswith("http") or not host:
        return {"error": "That isn't a job link. Ask them for the full link to the job."}
    if _BOARD_RE.search(host):
        return {"error": "Job-board link (LinkedIn, Indeed...): Jobbyo applies on the company's own site. Ask them for "
                         "the company's job page link (the 'Apply' button on the board usually leads there)."}
    mine = {j["job_url"]: j for j in _their_jobs(uid)}
    if url in mine:
        j = mine[url]
        if args.get("apply") and (j.get("status") or "") in AWAITING:
            return tool_decide_jobs(uid, state, {"approve": [url], "user_said": args.get("user_said") or ""})
        return {"already_in_their_list": _job_line(j), "status": _status(j, _applications(uid).get(url))}
    found_title, site = _page_title(url)
    title = str(args.get("title") or "").strip() or found_title or "Job"
    company = str(args.get("company") or "").strip() or site
    r = requests.post(f"{BACKEND}/automations/users/{uid}/selected-jobs", timeout=30, json={
        "job_id": f"wa_{hashlib.sha1(url.encode()).hexdigest()[:12]}", "job_url": url, "title": title,
        "company": company, "description": "Sent by the client on WhatsApp", "hand_picked": False})
    if r.status_code >= 300:
        return {"error": f"Couldn't add it ({r.status_code}). Hand off so the team adds it."}
    state.setdefault("told_jobs", []).append(url)  # they sent it: no new-jobs message for it
    state.setdefault("decisions", []).append({"at": now().isoformat(), "user_said": args.get("user_said"),
                                              "added_link": url, "apply": bool(args.get("apply"))})
    save_state(state["phone"], state)
    log(f"…{state['phone'][-4:]} added their own job link (apply={bool(args.get('apply'))}): {url[:120]}")
    out = {"added": _job_line({"title": title, "company": company})}
    if args.get("apply"):
        time.sleep(1)
        out["apply"] = tool_decide_jobs(uid, state, {"approve": [url], "user_said": args.get("user_said") or ""})
    else:
        out["next"] = f"It's waiting for their yes in the list ({APP_URL}) - or they say yes here."
    return out


def tool_undo_skip(uid, state, args):
    mine = {j["job_url"]: j for j in _their_jobs(uid)}
    done = {"approved": [], "back_in_waiting": [], "not_changed": []}
    status = "needs_review" if args.get("apply") else "pending"
    for url in args.get("job_urls") or []:
        j = mine.get(url)
        if not j or (j.get("status") or "") != "rejected":
            done["not_changed"].append({"job_url": url, "why": "not a skipped job" if j else "not one of their jobs"})
            continue
        r = requests.patch(f"{BACKEND}/automations/users/{uid}/jobs/status-by-id", json={"job_url": url, "status": status}, timeout=30)
        if r.status_code < 300:
            done["approved" if args.get("apply") else "back_in_waiting"].append(_job_line(j))
        else:
            done["not_changed"].append({"job_url": url, "why": f"save failed ({r.status_code})"})
    state.setdefault("decisions", []).append({"at": now().isoformat(), "user_said": args.get("user_said"), "undo_skip": True,
                                              **{k: v for k, v in done.items() if v}})
    save_state(state["phone"], state)
    log(f"…{state['phone'][-4:]} undid {len(done['approved']) + len(done['back_in_waiting'])} skip(s)")
    return done


def tool_remember(uid, state, args):
    note = str(args.get("note") or "").strip()[:300]
    if not note:
        return {"error": "Empty note"}
    notes = state.setdefault("notes", [])
    if note.lower() not in {n["text"].lower() for n in notes}:
        notes.append({"text": note, "by": "agent", "at": now().isoformat()})
        state["notes_version"] = state.get("notes_version", 0) + 1
        state["notes_seen"] = state["notes_version"]  # the agent knows what it just wrote
    save_state(state["phone"], state)
    return {"saved": note, "all_notes": [n["text"] for n in notes]}


CS_SLACK = os.getenv("SLACK_WEBHOOK_URL_CUSTOMER_SUCCESS", "")


def _last_said(state):
    """Their last message, for the team's alert."""
    for m in reversed(state.get("messages") or []):
        if m.get("role") != "user":
            continue
        content = m.get("content")
        parts = [content] if isinstance(content, str) else [b.get("text", "") for b in content or [] if isinstance(b, dict) and b.get("type") == "text"]
        text = " ".join(p for p in parts if p and not p.startswith("(")).strip()
        if text:
            return text
    return ""


def _alert_team(uid, state, reason):
    """#customer-success hears every hand-off, so a person replies in 2chat soon."""
    if not CS_SLACK:
        return
    phone = state["phone"]
    try:
        name = (json.loads((STATE_DIR / "users.json").read_text()).get(phone) or {}).get("name") or ""
    except (OSError, ValueError):
        name = ""
    said = _last_said(state)
    lines = [f":speech_balloon: *WhatsApp needs a person* - {name or 'a client'} (+{phone})",
             f"*Why:* {reason or 'they asked for the team'}"]
    if said:
        lines.append(f"*They said:* {said[:500]}")
    lines.append("The agent stopped replying. Answer them in 2chat.")

    def post():
        try:
            requests.post(CS_SLACK, json={"text": "\n".join(lines)}, timeout=10)
        except Exception as e:
            log(f"hand-off alert not sent for …{phone[-4:]}: {e}")
    threading.Thread(target=post, daemon=True).start()


def tool_hand_off(uid, state, args):
    already = state.get("paused")
    state["paused"] = True
    state["handoff"] = {"at": now().isoformat(), "reason": args.get("reason")}
    save_state(state["phone"], state)
    log(f"HAND-OFF …{state['phone'][-4:]}: {args.get('reason')}")
    if not already:
        _alert_team(uid, state, args.get("reason"))
    return {"ok": True, "tell_them": "Someone from the Jobbyo team will reply here soon."}


# ── their jobs ──────────────────────────────────────────────────────────────

AWAITING = {"", "pending", "waiting_approval", "in_queue"}
HIDDEN = {"pending_review"}  # the team still checks these: not theirs to see yet
APP_STATE = {"applied": "applied ✅", "in_progress": "applying now", "team": "the team is finishing it",
             "closed": "the company closed the posting"}


def _status(job, app):
    s = (job.get("status") or "")
    if s in AWAITING:
        return "waiting for their yes or no"
    if s == "rejected":
        return "skipped"
    if s in ("approved", "applied", "submitted"):
        return "applied ✅"
    if app and app.get("state") in APP_STATE:
        return APP_STATE[app["state"]]
    if s in ("review", "manual_review"):
        return "the team is finishing it"
    return "approved, application starting"


def _their_jobs(uid):
    jobs = [j for j in (get_automation(uid).get("selectedJobs") or [])
            if j.get("job_url") and not j.get("removedByOperator") and (j.get("status") or "") not in HIDDEN]
    return sorted(jobs, key=lambda j: str(j.get("addedAt") or ""), reverse=True)


def _applications(uid):
    try:
        r = requests.get(f"{BACKEND}/automations/users/{uid}/assisted/applications", timeout=30)
        r.raise_for_status()
        return {a.get("job_url"): a for a in (r.json().get("applications") or [])}
    except Exception:
        return {}


def tool_get_jobs(uid, state, args):
    which = args.get("which") or "waiting"
    limit = max(1, min(int(args.get("limit") or 10), 20))
    jobs = _their_jobs(uid)
    today = now().strftime("%Y-%m-%d")
    if which == "waiting":
        jobs = [j for j in jobs if (j.get("status") or "") in AWAITING]
    elif which == "today":
        jobs = [j for j in jobs if str(j.get("addedAt") or "").startswith(today)]
    elif which == "applications":
        jobs = [j for j in jobs if (j.get("status") or "") not in AWAITING | {"rejected"}]
    apps = _applications(uid) if which != "waiting" else {}
    sent = _sent_urls(state)
    if which == "waiting":  # the ones they haven't seen yet first (stable: newest first inside each group)
        jobs = sorted(jobs, key=lambda j: j["job_url"] in sent)
    total = len(jobs)
    out = []
    for j in jobs[:limit]:
        out.append({"title": j.get("title"), "company": j.get("company"), "place": j.get("location"),
                    "match_score": j.get("grade"), "why_it_matches": (j.get("reason") or "")[:140],
                    "added": str(j.get("addedAt") or "")[:10], "status": _status(j, apps.get(j["job_url"])),
                    "already_sent_to_them": j["job_url"] in sent, "job_url": j["job_url"]})
    new = sum(1 for j in jobs if j["job_url"] not in sent)
    return {"which": which, "total": total, "not_sent_to_them_yet": new if which == "waiting" else None,
            "showing": len(out), "jobs": out, "app": APP_URL,
            "how_to_list": "Their numbers are only the numbered list you send them now: number it 1, 2, 3 with each "
                           "job's link. Lead with jobs not sent to them yet. Jobs already_sent_to_them aren't new - don't "
                           "resend a list they already got; say 'N from before are still waiting' unless they ask for them."}


def tool_job_details(uid, state, args):
    url = args.get("job_url")
    j = next((j for j in _their_jobs(uid) if j.get("job_url") == url), None)
    if not j:
        return {"error": "Not one of their jobs"}
    text, source = _job_text(j)
    return {"title": j.get("title"), "company": j.get("company"), "place": j.get("location"),
            "match_score": j.get("grade"), "why_it_matches": j.get("reason"),
            "description": text[:6000] or "(no description: the job page didn't open - it may be closed)",
            "description_from": source, "status": _status(j, _applications(uid).get(url)), "job_url": url}


JOB_TEXTS = STATE_DIR / "job_texts"


def _job_text(job):
    """The job's description: what we stored, else the job page read through the
    backend's job-description reader (cached here, so it's read once)."""
    stored = (job.get("description") or "").strip()
    if len(stored) > 300:
        return stored[:6000], "stored"
    url = job.get("job_url") or ""
    cache = JOB_TEXTS / (hashlib.sha1(url.encode()).hexdigest()[:20] + ".txt")
    try:
        return cache.read_text()[:6000], "page"
    except OSError:
        pass
    try:
        r = requests.post(f"{BACKEND}/api/applications/job-description", json={"job_url": url}, timeout=90)
        text = (r.json().get("markdown") or "").strip() if r.status_code < 300 else ""
    except Exception as e:
        log(f"job page not read ({url[:80]}): {e}")
        text = ""
    if len(text) < 200:
        return stored, "page_unreadable"
    JOB_TEXTS.mkdir(parents=True, exist_ok=True)
    cache.write_text(text)
    return text[:6000], "page"


def _cv_brief(uid):
    """Their CV, trimmed to what a fit comparison needs."""
    r = requests.get(f"{BACKEND}/users/{uid}/cv", params={"format": "raw"}, timeout=30)
    r.raise_for_status()
    cv = r.json().get("cv_data") or {}
    def short(x, n):
        return str(x or "")[:n]
    exps = [{"title": e.get("title") or e.get("position"), "company": e.get("company"),
             "dates": " - ".join(filter(None, [short(e.get("start_date") or e.get("startDate"), 20),
                                               short(e.get("end_date") or e.get("endDate") or "", 20)])),
             "what": short(e.get("description") or e.get("summary"), 500)}
            for e in (cv.get("experiences") or [])[:8] if isinstance(e, dict)]
    edu = [{k: short(v, 120) for k, v in e.items() if k in ("degree", "field", "field_of_study", "school", "institution",
                                                               "end_date", "endDate", "graduation_date")}
           for e in (cv.get("education") or [])[:4] if isinstance(e, dict)]
    return {"title": cv.get("professional_title"), "summary": short(cv.get("summary"), 800), "city": cv.get("city"),
            "experience": exps, "education": edu, "skills": short(json.dumps(cv.get("skills"), ensure_ascii=False), 800),
            "languages": short(json.dumps(cv.get("languages"), ensure_ascii=False), 300)}


def tool_compare_job(uid, state, args):
    url = args.get("job_url")
    j = next((j for j in _their_jobs(uid) if j.get("job_url") == url), None)
    if not j:
        return {"error": "Not one of their jobs"}
    text, source = _job_text(j)
    try:
        cv = _cv_brief(uid)
    except Exception as e:
        return {"error": f"Couldn't load their CV ({e}). Compare from their settings and notes only, and say so."}
    prefs = current_prefs(get_automation(uid))
    return {"job": {"title": j.get("title"), "company": j.get("company"), "place": j.get("location"),
                    "match_score": j.get("grade"), "why_our_search_picked_it": j.get("reason"),
                    "description": text or "(no description - the page didn't open; it may be closed)"},
            "their_cv": cv, "their_notes": [n["text"] for n in state.get("notes") or []],
            "their_search": {"titles": prefs.get("jobTitles"), "experience_level": prefs.get("experienceLevel"),
                             "min_salary": prefs.get("minimumAcceptableSalary"), "currency": prefs.get("salaryCurrency")}}


def _numbers_check(state, args):
    """'no 1 2 3 4' must mean the last numbered list we sent them - not some other order."""
    shown = state.get("shown_jobs") or []
    said = str(args.get("user_said") or "")
    if not shown or "http" in said:
        return None
    nums = [int(n) for n in re.findall(r"(?<![\d$€£.,k])\b(\d{1,2})\b(?![\d.,]?\d|\s*(?:k|%|years?|yrs?|days?|h)\b)", said, re.I)]
    nums = [n for n in nums if 1 <= n <= len(shown)]
    if not nums:
        return None
    expected = {shown[n - 1] for n in nums}
    given = set(args.get("approve") or []) | set(args.get("skip") or [])
    if given <= expected:
        return None
    return {"error": "Nothing changed. Their numbers refer to the last numbered list you sent them: "
                     + "; ".join(f"{n} = {shown[n - 1]}" for n in sorted(set(nums)))
                     + ". Use exactly those jobs. If they meant another list, ask them which jobs (by company)."}


def tool_decide_jobs(uid, state, args):
    bad = _numbers_check(state, args)
    if bad:
        return bad
    mine = {j["job_url"]: j for j in _their_jobs(uid)}
    done = {"approved": [], "skipped": [], "not_changed": []}
    for key, status in (("approve", "needs_review"), ("skip", "rejected")):
        for url in args.get(key) or []:
            j = mine.get(url)
            if not j or (j.get("status") or "") not in AWAITING:
                done["not_changed"].append({"job_url": url, "why": "not waiting for their decision" if j else "not one of their jobs"})
                continue
            body = {"job_url": url, "status": status}  # what the app's Approve / Skip save
            if status == "rejected" and args.get("feedback"):
                body["feedback"] = str(args["feedback"])[:500]
            r = requests.patch(f"{BACKEND}/automations/users/{uid}/jobs/status-by-id", json=body, timeout=30)
            if r.status_code < 300:
                done["approved" if status == "needs_review" else "skipped"].append(_job_line(j))
            else:
                done["not_changed"].append({"job_url": url, "why": f"save failed ({r.status_code})"})
    state.setdefault("decisions", []).append({"at": now().isoformat(), "user_said": args.get("user_said"),
                                              **{k: v for k, v in done.items() if v}})
    save_state(state["phone"], state)
    log(f"…{state['phone'][-4:]} decided: {len(done['approved'])} approved, {len(done['skipped'])} skipped")
    return done


SLOW_HINT = re.compile(r"minute|min\b|on it|scanning|searching|testing|give me", re.I)
SLOW_TOOLS = {
    "scan_market": "On it 🔍 I'm scanning your job market now. Give me about 5 minutes.",
    "test_search": "On it 🧪 Running a test search now, nothing gets saved. It takes about 10 minutes.",
}

HANDLERS = {"get_status": tool_get_status, "scan_market": tool_scan_market, "test_search": tool_test_search,
            "save_changes": tool_save_changes, "add_jobs": tool_add_jobs, "hand_off": tool_hand_off,
            "remember": tool_remember, "get_jobs": tool_get_jobs, "job_details": tool_job_details,
            "decide_jobs": tool_decide_jobs, "compare_job": tool_compare_job, "add_job_link": tool_add_job_link, "undo_skip": tool_undo_skip}


# ── the conversation ────────────────────────────────────────────────────────

def _blocks(content):
    return [b.model_dump(exclude_none=True) if hasattr(b, "model_dump") else b for b in content]


def _repair(messages):
    """A turn cut off mid-tool (a restart, a crash) leaves a tool call without its result,
    and Claude then rejects every later request. Give each such call a result."""
    fixed = []
    for i, m in enumerate(messages):
        fixed.append(m)
        if m.get("role") != "assistant" or not isinstance(m.get("content"), list):
            continue
        ids = [b.get("id") for b in m["content"] if isinstance(b, dict) and b.get("type") == "tool_use"]
        if not ids:
            continue
        nxt = messages[i + 1] if i + 1 < len(messages) else None
        have = {b.get("tool_use_id") for b in (nxt or {}).get("content", []) if isinstance(b, dict) and b.get("type") == "tool_result"} \
            if nxt and nxt.get("role") == "user" and isinstance(nxt.get("content"), list) else set()
        missing = [{"type": "tool_result", "tool_use_id": t, "is_error": True, "content": "Interrupted - this didn't finish."}
                   for t in ids if t not in have]
        if not missing:
            continue
        if have:  # results there, some missing: add them to that message
            nxt["content"] = missing + nxt["content"]
        else:
            fixed.append({"role": "user", "content": missing})
    messages[:] = fixed
    return messages


def run_turn(phone, uid, state, text):
    messages = _repair(state.setdefault("messages", []))
    if len(messages) > 40:  # start a fresh conversation, carrying what matters
        state["archived"] = state.get("archived", 0) + 1
        carry = json.dumps({"saved_changes": state.get("saved_changes", [])[-5:]})[:3000]
        state["notes_seen"] = None  # show the notes again in the fresh conversation
        messages = state["messages"] = [{"role": "user", "content": f"(Earlier conversation: what was agreed: {carry})"},
                                        {"role": "assistant", "content": "Noted."}]
    content = [{"type": "text", "text": text}]
    if state.get("notes") and state.get("notes_seen") != state.get("notes_version"):
        content.append({"type": "text", "text": "(Context for you, not from them - what we know about this person: "
                        + "; ".join(n["text"] for n in state["notes"]) + ")"})
        state["notes_seen"] = state.get("notes_version")
    shown = state.get("shown_jobs") or []
    if shown and re.search(r"(?<![\d$€£.,])\b\d{1,2}\b", text or "") and "http" not in (text or ""):
        content.append({"type": "text", "text": "(Context for you, not from them - if their numbers mean jobs, they mean "
                        "the last numbered list you sent: " + "; ".join(f"{n} = {u}" for n, u in enumerate(shown, 1)) + ")"})
    messages.append({"role": "user", "content": content})
    pro = _PRO is not None and _PRO.is_pro(phone)  # the personal-agent layer (wa_pro.py), only for its numbers
    system, tools = (SYSTEM + _PRO.PRO_PROMPT, [t for t in TOOLS if t["name"] != "save_changes"] + _PRO.PRO_TOOLS) \
        if pro else (SYSTEM, TOOLS)  # pro: change_search (plan, their yes, then everywhere) replaces save_changes
    for _ in range(12):
        try:
            if budget()["claude"] >= DAILY_CLAUDE_USD:
                log(f"daily Claude budget reached (${DAILY_CLAUDE_USD})")
                send(phone, state, "Thanks! Someone from the Jobbyo team will get back to you here shortly 🙏")
                tool_hand_off(uid, state, {"reason": "agent's daily budget reached"})
                return
            resp = claude.beta.messages.create(
                model=MODEL, max_tokens=16000, system=system, tools=tools, messages=messages,
                output_config={"effort": "medium"}, cache_control={"type": "ephemeral"},
                betas=["server-side-fallback-2026-07-01"], fallbacks="default",
            )
            u = resp.usage
            budget({"calls": 1, "claude": ((u.input_tokens + (u.cache_creation_input_tokens or 0) * 1.25) * PRICE_IN
                               + (u.cache_read_input_tokens or 0) * PRICE_CACHE_READ + u.output_tokens * PRICE_OUT) / 1e6})
        except anthropic.APIStatusError as e:
            log(f"Claude error {e.status_code}: {e.message}")
            send(phone, state, "Sorry, I'm having a hiccup on my side. Give me a few minutes 🙏")
            messages.pop()
            return
        except anthropic.APIConnectionError:
            send(phone, state, "Sorry, I'm having a hiccup on my side. Give me a few minutes 🙏")
            messages.pop()
            return
        messages.append({"role": "assistant", "content": _blocks(resp.content)})
        save_state(phone, state)
        texts = [b.text for b in resp.content if b.type == "text" and b.text.strip() and b.text.strip().upper() != "SKIP"]
        if resp.stop_reason == "refusal":
            send(phone, state, "I can't help with that one, but someone from the team can. They'll reply here.")
            tool_hand_off(uid, state, {"reason": "model refusal"})
            return
        for t in texts:
            send(phone, state, t)
        if resp.stop_reason != "tool_use":
            return
        slow = [b.name for b in resp.content if b.type == "tool_use" and b.name in SLOW_TOOLS]
        if slow and not any(SLOW_HINT.search(t) for t in texts):  # never leave them waiting in silence
            send(phone, state, SLOW_TOOLS[slow[0]])
        results = []
        for b in resp.content:
            if b.type != "tool_use":
                continue
            log(f"…{phone[-4:]} tool {b.name} {json.dumps(b.input)[:200]}")
            state.setdefault("transcript", []).append({"at": now().isoformat(), "from": "tool", "tool": b.name,
                                                       "text": json.dumps(b.input or {}, ensure_ascii=False)[:400]})
            try:
                out = HANDLERS[b.name](uid, state, b.input or {})
                results.append({"type": "tool_result", "tool_use_id": b.id, "content": json.dumps(out, default=str)[:20000]})
            except Exception as e:
                log(f"tool {b.name} failed: {e}")
                results.append({"type": "tool_result", "tool_use_id": b.id, "is_error": True, "content": f"Failed: {e}"[:500]})
        messages.append({"role": "user", "content": results})
        save_state(phone, state)
        if state.get("paused"):
            return
    send(phone, state, "Let me look into this a bit more and get back to you.")


_PRO = None  # wa_pro, installed at start

INBOX = {}  # phone -> texts waiting for the next turn
LOCKS = {}


# ── permission: we only message people first after they said YES ────────────

ASK_TEXT = """Hi{first} 👋 This is the Jobbyo team.

We'd like your permission before we message you here on WhatsApp.

*Why WhatsApp?* When we find new matches for you, we'd let you know right away so you can approve them in seconds. The faster you approve, the faster we can apply, and you stay in control of every application.

If you say yes, we'd send:
📋 *New matches:* each with its link, as soon as we find them
✅ *Quick approval:* reply "yes 1 3" to approve the jobs you like
❓ *Only when needed:* a short question if an application asks for something only you know

You could also message us anytime to change your search or ask how your applications are going.

Reply *YES* if you'd like this.

If you don't reply, or you'd rather not, we won't message you here again. Your privacy matters to us, and you can reply *STOP* at any time to end all messages.

Thank you 🙏"""
YES_TEXT = """Thank you{first}! 🙌 You're all set.

Here's everything you can do here, anytime:

📋 *See your matches*: "show my jobs"
✅ *Approve or skip*: "yes 1 3", "yes all" or "skip 2"
🔍 *Job details*: "tell me more about job 2"
📊 *Check your applications*: "how are my applications going?"
🎯 *Change your search*: titles, cities, remote, salary… e.g. "add New York" or "only remote roles"
🌍 *Check your market*: "how many jobs are there for me?"
🔗 *Send us a job you found*: paste the link and we'll apply for you
💬 *Tell us anything*: your preferences, availability, or questions for our team

The sooner you approve, the sooner we apply (early applicants get more replies).

Reply *STOP* anytime to end messages."""
# Their yes came from the app: same guide as YES_TEXT, with a hello first
WELCOME_TEXT = "Hi{first} 👋 This is the Jobbyo team. Thanks for saying yes in the app, you're all set.\n" + YES_TEXT.split("\n", 1)[1]
NO_TEXT = "No problem at all, thank you for letting us know. We won't message you here again 🙏"
STOP_TEXT = "Done. We won't message you here again. If you ever change your mind, just reply *START* 🙂"
YES_WORDS = {"yes", "y", "yeah", "yep", "yes please", "sure", "ok", "okay", "sim", "si", "sí", "start", "subscribe"}
NO_WORDS = {"no", "n", "nope", "no thanks", "no thank you", "não", "nao"}
STOP_WORDS = {"stop", "unsubscribe", "stop messages", "stop please", "please stop", "parar", "pare", "cancelar", "remove me"}


def allowed(state):
    """May we message them first (new jobs)? Only after a YES. People who already wrote
    to us before we started asking count as yes; STOP or NO is final until START."""
    c = state.get("consent")
    if c:
        return c == "yes"
    if state.get("consent_asked"):
        return False
    return any(t.get("from") == "user" for t in state.get("transcript") or [])


def _consent_reply(phone, state, text):
    """YES / NO / STOP / START, answered here without the AI. True = this message is done."""
    w = re.sub(r"[^\w\s]", "", text.lower()).strip()
    w = re.sub(r"\s+", " ", w)
    asked = state.get("consent_asked") and not state.get("consent")
    first = _first_name(phone) or (state.get("name") or "").strip().split(" ")[0]
    first = f", {first.capitalize()}" if first else ""
    if w in STOP_WORDS or (asked and w in NO_WORDS):
        reply = STOP_TEXT if w in STOP_WORDS else NO_TEXT
        state.update({"consent": "no", "consent_at": now().isoformat()})
    elif w in YES_WORDS and (asked or state.get("consent") == "no"):
        reply = YES_TEXT.format(first=first)
        state.update({"consent": "yes", "consent_at": now().isoformat()})
        if phone not in USERS and state.get("uid"):
            set_user(phone, state["uid"], True, state.get("name") or "", "whatsapp-yes")
    else:
        return False
    log(f"…{phone[-4:]} WhatsApp permission: {state['consent']}")
    msgs = _repair(state.setdefault("messages", []))
    msgs.append({"role": "user", "content": text})
    msgs.append({"role": "assistant", "content": reply})
    send(phone, state, reply)  # saves the state
    return True


def take_message(phone, text, msg_id=""):
    """A message the backend's webhook passed on: answered in its own thread, one
    turn at a time per person - messages that arrive mid-turn go into the next one."""
    uid = USERS.get(phone)
    text = (text or "").strip()
    if not uid or not text:
        return False
    lock = LOCKS.setdefault(phone, threading.Lock())
    with lock:
        state = load_state(phone)
        seen = state.setdefault("seen_ids", [])
        if msg_id and msg_id in seen:
            return True  # 2chat sent the same message twice
        if msg_id:
            seen.append(msg_id)
            del seen[:-200]
        state["phone"], state["uid"] = phone, uid
        state.setdefault("transcript", []).append({"at": now().isoformat(), "from": "user", "text": text})
        save_state(phone, state)
        if _consent_reply(phone, state, text):
            return True
        INBOX.setdefault(phone, []).append(text)
    threading.Thread(target=_answer, args=(phone,), daemon=True).start()
    return True


def _answer(phone):
    turn = LOCKS.setdefault(phone + ":turn", threading.Lock())
    if not turn.acquire(blocking=False):
        return  # a turn is running: it picks these messages up when it ends
    try:
        while True:
            with LOCKS[phone]:
                texts = INBOX.pop(phone, [])
            if not texts:
                return
            state = load_state(phone)
            if state.get("paused"):
                continue  # a person has the chat: it's in the transcript for them
            log(f"…{phone[-4:]} says: {' | '.join(texts)[:200]}")
            try:
                run_turn(phone, USERS.get(phone) or state.get("uid"), state, "\n".join(texts))
            except Exception as e:
                log(f"…{phone[-4:]} turn failed: {e}")
    finally:
        turn.release()


# ── new jobs: the backend tells us when jobs are added (a search batch or by hand) ──
# No clock, no polling: one tiny event per add, then ONE WhatsApp per person once
# things are quiet (several adds in a row = one message). Plain text, no Claude.
NEW_JOBS_ON = os.getenv("WA_AGENT_NEW_JOBS", "1") == "1"
NEW_JOBS_WAIT = int(os.getenv("WA_AGENT_NEW_JOBS_WAIT_SECONDS", "600"))
NEW_JOBS_MAX_AGE_H = 48  # only jobs added in the last 2 days count as new
_PENDING = {}  # uid -> Timer
_PENDING_FILE = STATE_DIR / "new_jobs_pending.json"
_PENDING_LOCK = threading.Lock()


def _phone_for(uid):
    USERS.refresh()
    return next((p for p, u in USERS.items() if u == uid), None)


def _first_name(phone):
    try:
        name = (json.loads((STATE_DIR / "users.json").read_text()).get(phone) or {}).get("name") or ""
    except (OSError, ValueError):
        name = ""
    return name.split()[0] if name.strip() else ""


def _pending_save():
    try:
        _PENDING_FILE.write_text(json.dumps({u: t.due for u, t in _PENDING.items()}))
    except OSError:
        pass


def jobs_added(uid, delay=None, urls=None):
    """Their list got new jobs: message them once it's been quiet for NEW_JOBS_WAIT.
    urls: exactly these jobs (the admin picked them), else their new ones.
    With the morning message on, a search's new jobs wait for it (team picks still go now)."""
    if not NEW_JOBS_ON or not uid or not _phone_for(uid):
        return False
    if MORNING_ON and not urls:
        return True  # they get them in the morning message
    wait = NEW_JOBS_WAIT if delay is None else delay
    with _PENDING_LOCK:
        old = _PENDING.pop(uid, None)
        if old:
            old.cancel()
        t = threading.Timer(wait, _send_new_jobs, args=(uid, urls))
        t.daemon, t.due = True, time.time() + wait
        _PENDING[uid] = t
        t.start()
        _pending_save()
    return True


def _resume_pending():
    """After a restart: the messages that were still waiting to go out."""
    try:
        due = json.loads(_PENDING_FILE.read_text())
    except (OSError, ValueError):
        return
    for uid, at in due.items():
        jobs_added(uid, max(30, at - time.time()))


def _send_new_jobs(uid, urls=None, morning=False):
    if not morning:
        with _PENDING_LOCK:
            _PENDING.pop(uid, None)
            _pending_save()
    phone = _phone_for(uid)
    if not phone:
        return
    turn = LOCKS.setdefault(phone + ":turn", threading.Lock())
    if not turn.acquire(blocking=False):  # mid-conversation: right after it
        if morning:
            t = threading.Timer(120, _send_new_jobs, args=(uid, None, True))
            t.daemon = True
            t.start()
        else:
            jobs_added(uid, 120, urls)
        return
    try:
        state = load_state(phone)
        if state.get("paused") or state.get("paused_hard"):
            log(f"…{phone[-4:]} new jobs not sent: a person has the chat")
            return
        if morning and not urls and _PRO is not None and _PRO.is_pro(phone) and allowed(state):
            try:  # search paused (10+ waiting): the comeback steps instead of everything else (wa_pro)
                if _PRO.comeback_morning(phone, uid, state):
                    return
            except Exception as e:
                log(f"…{phone[-4:]} comeback failed: {e}")
            state = load_state(phone)
        if _PRO is not None and _PRO.is_pro(phone):  # quiet 3+ days: no daily lists (wa_pro: weekly / win-back)
            try:
                plan = _PRO.quiet_plan(state, _PRO.applied_7d(_their_jobs(uid)))
            except Exception:
                plan = None
            if plan:
                log(f"…{phone[-4:]} new jobs not sent: quiet {plan['quiet_days']} days (group {plan['group']})")
                return
        if not allowed(state):
            log(f"…{phone[-4:]} new jobs not sent: no WhatsApp permission")
            return
        told = set(state.get("told_jobs") or [])
        since = (now() - timedelta(hours=NEW_JOBS_MAX_AGE_H)).isoformat()[:19]
        waiting = [j for j in _their_jobs(uid) if (j.get("status") or "") in AWAITING]
        if urls:  # picked by the team: those, in their order
            by_url = {j["job_url"]: j for j in waiting}
            jobs = [by_url[u] for u in urls if u in by_url]
        elif morning:  # today's: added since yesterday's morning message, not told yet
            day = (now() - timedelta(hours=24)).isoformat()[:19]
            jobs = [j for j in waiting if j["job_url"] not in told and str(j.get("addedAt") or "")[:19] >= day]
        else:
            jobs = [j for j in waiting if j["job_url"] not in told and str(j.get("addedAt") or "")[:19] >= since]
        older = []
        if morning:  # still waiting from earlier days (the last 2 weeks): a reminder line, or the whole message
            fresh = {j["job_url"] for j in jobs}
            two_weeks = (now() - timedelta(days=REMIND_DAYS)).isoformat()[:19]
            older = [j for j in waiting if j["job_url"] not in fresh and str(j.get("addedAt") or "")[:19] >= two_weeks]
        held = _on_hold(waiting, uid) if morning and not jobs else []  # on hold: all of them, not just the last 2 weeks
        if not jobs and not older and not held:
            return
        if not jobs:
            _send_reminder(phone, uid, state, held or older, hold=bool(held))
            return
        pro = _PRO is not None and _PRO.is_pro(phone)
        if pro and not urls:
            jobs = sorted(jobs, key=_PRO.grade, reverse=True)  # strongest first
        shown = jobs[:10] if (urls or morning) else jobs[:5]
        first = _first_name(phone)
        name = " " + first.capitalize() if first else ""
        if morning:
            lines = [f"Good morning{name} ☀️ " + (f"{len(jobs)} new jobs today, waiting for your approval:" if len(jobs) > 1
                                                  else "A new job today, waiting for your approval:")]
        else:
            lines = [f"Hi{name} 👋 " + (f"{len(jobs)} new jobs for you:" if len(jobs) > 1 else "A new job for you:")]
        if pro:
            lines.append(_PRO.tier_summary(shown))
        for n, j in enumerate(shown, 1):
            lines.append(f"{n}. " + (_PRO.tier_label(j) + " " if pro else "") + f"*{j.get('title') or 'Job'}*"
                         + (f" - {j['company']}" if j.get("company") else "") + f"\n{j['job_url']}")
        if len(jobs) > len(shown):
            lines.append(f"+{len(jobs) - len(shown)} more in the app: {APP_URL}")
        if older:
            lines.append(f"⏳ {len(older)} more from earlier {'are' if len(older) > 1 else 'is'} still waiting for your yes. "
                         "Reply *show my jobs* to see them.")
        lines.append("Reply *yes 1 3* to apply or *skip 2*." + (" And which one is your favourite? I'll bring more like it."
                                                                 if pro else ""))
        text = "\n\n".join(lines)
        state["phone"], state["uid"] = phone, uid
        state["shown_jobs"] = [j["job_url"] for j in shown]
        msgs = _repair(state.setdefault("messages", []))
        msgs.append({"role": "user", "content": "(From Jobbyo, not from the client: "
                     + ("the morning list of today's new jobs waiting for their approval. " if morning else "new matches were just added. ")
                     + "You sent them this list; "
                     "these are their numbers 1-%d, job_urls in order: %s)" % (len(shown), json.dumps(state["shown_jobs"]))})
        msgs.append({"role": "assistant", "content": text})
        if send(phone, state, text):  # saves the state
            state["told_jobs"] = (list(told) + [j["job_url"] for j in shown])[-500:]
            save_state(phone, state)
            log(f"…{phone[-4:]} told about {len(shown)} {'waiting (morning)' if morning else 'new'} job(s)")
    except Exception as e:
        log(f"new jobs for {uid} failed: {e}")
    finally:
        turn.release()


REMIND_DAYS = int(os.getenv("WA_AGENT_REMIND_DAYS", "14"))

# On hold (job_search_automation/approval_hold.py has the same rule; this runs in its own
# container): 10+ jobs from earlier days waiting for their approval = the nightly search adds
# no new ones, and the morning reminder says so. Off unless JOBBYO_APPROVAL_HOLD=1 (HOLD_ON, set above SYSTEM).


def _on_hold(waiting, uid):
    """Their jobs waiting 48h+ (oldest first) if they're on hold, else []. Someone who
    approved or skipped anything in the last 48h is still going through them: not on hold."""
    if not HOLD_ON:
        return []
    t = datetime.now(timezone.utc)
    start, cutoff = (t - timedelta(days=HOLD_DAYS)).isoformat()[:19], (t - timedelta(hours=HOLD_HOURS)).isoformat()[:19]
    old = sorted((j for j in waiting if not j.get("jobClosed") and start <= str(j.get("addedAt") or "")[:19] < cutoff),
                 key=lambda j: str(j.get("addedAt") or ""))
    if len(old) < HOLD_AT:
        return []
    automation = get_automation(uid)
    if ((automation.get("approvalHold") or {}).get("mode") or "") in ("on", "off"):
        return []  # the team's choice in the admin: unpaused, or paused by hand (no hold message)
    if (automation.get("approvalHold") or {}).get("cancelledAt"):
        return []  # they cancelled: the Cancelled emails talk to them, not the paused-search messages
    for j in automation.get("selectedJobs") or []:
        if any(str(j.get(k) or "")[:19] >= cutoff for k in ("approvedAt", "rejectedAt")):
            return []
    return old


def _send_reminder(phone, uid, state, older, hold=False):
    """No new jobs today, but some still wait for their yes: a short reminder with the oldest few.
    hold: on hold (no new jobs until they go through them), so it says that."""
    oldest = sorted(older, key=lambda j: str(j.get("addedAt") or ""))
    days = 0
    try:
        days = (now() - datetime.fromisoformat(str(oldest[0].get("addedAt"))[:19]).replace(tzinfo=timezone.utc)).days
    except ValueError:
        pass
    first = _first_name(phone)
    name = " " + first.capitalize() if first else ""
    pro = _PRO is not None and _PRO.is_pro(phone)
    shown = sorted(oldest, key=_PRO.grade, reverse=True)[:5] if pro else oldest[:5]
    if hold:
        lines = [f"Good morning{name} ☀️ {len(older)} jobs are waiting for your approval, so we've paused your new matches "
                 "until you go through them. Approve the ones you like and skip the rest, and new matches start again the next day:"]
    else:
        lines = [f"Good morning{name} ☀️ {len(older)} job{'s are' if len(older) > 1 else ' is'} still waiting for your yes"
                 + (f" (the oldest from {days} days ago)" if days >= 2 else "") + ". Jobs close fast, so the sooner the better:"]
    for n, j in enumerate(shown, 1):
        lines.append(f"{n}. " + (_PRO.tier_label(j) + " " if pro else "") + f"*{j.get('title') or 'Job'}*"
                     + (f" - {j['company']}" if j.get("company") else "") + f"\n{j['job_url']}")
    if len(older) > len(shown):
        lines.append(f"+{len(older) - len(shown)} more in the app: {APP_URL}")
    lines.append("Reply *yes 1 3* to apply, *skip 2*, or ask me about any of them."
                 + (" Which one do you like most? I'll bring more like it." if pro else ""))
    text = "\n\n".join(lines)
    state["phone"], state["uid"] = phone, uid
    state["shown_jobs"] = [j["job_url"] for j in shown]
    msgs = _repair(state.setdefault("messages", []))
    msgs.append({"role": "user", "content": "(From Jobbyo, not from the client: the morning reminder of jobs still waiting for "
                 "their approval." + (" They're on hold: the daily search adds no new jobs until they approve or skip these." if hold else "")
                 + " You sent them this list; these are their numbers 1-%d, job_urls in order: %s)"
                 % (len(shown), json.dumps(state["shown_jobs"]))})
    msgs.append({"role": "assistant", "content": text})
    if send(phone, state, text):
        log(f"…{phone[-4:]} reminded of {len(older)} waiting job(s)")


# ── the morning message: everyone at the same time (08:30 Madrid time = CET/CEST) ──
# By then every search of the day is done. One message per person with the jobs
# waiting for their approval that they haven't been told about; none waiting = nothing.
MORNING_ON = os.getenv("WA_AGENT_MORNING", "1") == "1"
MORNING_AT = os.getenv("WA_AGENT_MORNING_AT", "08:30")
MORNING_TZ = os.getenv("WA_AGENT_MORNING_TZ", "Europe/Madrid")
_MORNING_FILE = STATE_DIR / "morning_last.json"


def _morning_due(tz, last):
    """Today's date in tz if it's their morning time (and not later than 3 hours -
    a restart at noon doesn't send it late) and it wasn't sent today, else None."""
    from zoneinfo import ZoneInfo
    hh, mm = (int(x) for x in MORNING_AT.split(":"))
    local = datetime.now(ZoneInfo(tz))
    today = local.date().isoformat()
    due = local.replace(hour=hh, minute=mm, second=0, microsecond=0)
    return today if last != today and due <= local < due + timedelta(hours=3) else None


def _morning_send(phone):
    try:  # one person's error never stops the others
        _send_new_jobs(USERS[phone], morning=True)
    except Exception as e:
        log(f"…{phone[-4:]} morning message failed: {e}")


def morning_loop():
    # Everyone at MORNING_AT Madrid time, except people with their own timezone
    # ("morning_tz" in their state, e.g. America/Chicago): MORNING_AT in theirs.
    while MORNING_ON:
        try:
            try:
                last = json.loads(_MORNING_FILE.read_text()).get("date")
            except (OSError, ValueError):
                last = None
            today = _morning_due(MORNING_TZ, last)
            phones = list(USERS.refresh())
            if today:
                _MORNING_FILE.write_text(json.dumps({"date": today}))  # once a day, even if it crashes midway
                madrid = [p for p in phones if not load_state(p).get("morning_tz")]
                log(f"morning message: {len(madrid)} number(s)")
                for phone in madrid:
                    _morning_send(phone)
                    time.sleep(2)
            for phone in phones:
                state = load_state(phone)
                tz = state.get("morning_tz")
                day = tz and _morning_due(tz, state.get("morning_last"))
                if day:
                    with LOCKS.setdefault(phone, threading.Lock()):
                        state = load_state(phone)
                        state["morning_last"] = day
                        save_state(phone, state)
                    log(f"…{phone[-4:]} morning message ({tz})")
                    _morning_send(phone)
        except Exception as e:
            log(f"morning message failed: {e}")
        time.sleep(60)


def ask_permission(phone, uid, name=""):
    """Sends the permission message, once - the agent needn't be on for them. A YES turns
    it on; until then (and after NO / STOP) we never message them first."""
    if len(phone) < 8 or not uid:
        return {"sent": False, "error": "Save their WhatsApp number first"}
    with LOCKS.setdefault(phone, threading.Lock()):
        s = load_state(phone)
        if s.get("consent") or s.get("consent_asked"):
            return {"sent": False, "consent": s.get("consent") or "waiting"}
        first = (_first_name(phone) or name or "").strip().split(" ")[0]
        text = ASK_TEXT.format(first=f" {first.capitalize()}" if first else "")
        s.update({"phone": phone, "uid": uid, "name": (name or "")[:80], "consent_asked": now().isoformat()})
        s.setdefault("last_in_at", now().strftime("%Y-%m-%dT%H:%M:%S"))
        msgs = _repair(s.setdefault("messages", []))
        msgs.append({"role": "user", "content": "(From the Jobbyo team, not from the client: we sent them the message below "
                     "asking permission to message them. YES/NO/STOP replies are handled automatically.)"})
        msgs.append({"role": "assistant", "content": text})
        ok = send(phone, s, text)
        if not ok:  # didn't go out: let the team try again
            s.pop("consent_asked", None)
            save_state(phone, s)
    log(f"…{phone[-4:]} asked for WhatsApp permission: {'sent' if ok else 'failed'}")
    return {"sent": ok}


def _ask_seen(phone):
    """2chat's ticks on the permission message: 'read', 'delivered' or 'sent'."""
    try:
        r = requests.get(f"{TWOCHAT}/{TWOCHAT_PREFIX}/messages/{FROM_NUMBER}/+{phone}", headers=_h(),
                         params={"page_number": 0}, timeout=2.5)
        for m in (r.json() or {}).get("messages") or []:
            if m.get("sent_by") == "api" and "like your permission" in str((m.get("message") or {}).get("text") or ""):
                return "read" if m.get("read") else "delivered" if m.get("received") else "sent"
    except Exception as e:
        log(f"ticks for …{phone[-4:]} failed: {e}")
    return "sent"


def permissions():
    """uid -> where the permission question stands, for everyone we asked."""
    from concurrent.futures import ThreadPoolExecutor
    asked = {}
    for f in STATE_DIR.glob("*.json"):
        if f.stem.isdigit():
            st = load_state(f.stem)
            if st.get("uid") and (st.get("consent_asked") or st.get("consent")):
                asked[f.stem] = st
    out, check = {}, []
    for phone, st in asked.items():
        row = {"phone": phone, "asked_at": st.get("consent_asked") or st.get("consent_at"), "answered_at": st.get("consent_at"),
               "by": st.get("consent_by") or "whatsapp"}
        if st.get("consent"):
            row["status"] = st["consent"]  # yes / no
        elif st.get("ask_read"):
            row["status"] = "read"
        else:
            check.append(phone)
        out[st["uid"]] = row
    if check:
        with ThreadPoolExecutor(max_workers=8) as pool:
            for phone, seen in zip(check, pool.map(_ask_seen, check)):
                out[asked[phone]["uid"]]["status"] = seen
                if seen == "read":  # read stays read: no need to ask 2chat again
                    with LOCKS.setdefault(phone, threading.Lock()):
                        st = load_state(phone)
                        st["ask_read"] = True
                        save_state(phone, st)
    return out


def opted_in(phone, uid, name=""):
    """They said yes in the app ("Yes, Jobbyo can message me on WhatsApp"): that's their
    YES - the agent turns on for them and says hello once."""
    if len(phone) < 8 or not uid:
        return {"ok": False, "error": "Need their number and user id"}
    with LOCKS.setdefault(phone, threading.Lock()):
        s = load_state(phone)
        new = s.get("consent") != "yes"
        s.update({"phone": phone, "uid": uid, "name": (name or s.get("name") or "")[:80],
                  "consent": "yes", "consent_at": now().isoformat(), "consent_by": "app"})
        s.setdefault("last_in_at", now().strftime("%Y-%m-%dT%H:%M:%S"))
        save_state(phone, s)
    set_user(phone, uid, True, name, "app-opt-in")
    log(f"…{phone[-4:]} said yes to WhatsApp in the app" + ("" if new else " (again)"))
    if new:
        threading.Thread(target=_welcome, args=(phone,), daemon=True).start()
    return {"ok": True, "welcome": new}


def _welcome(phone):
    with LOCKS.setdefault(phone, threading.Lock()):
        s = load_state(phone)
        first = (_first_name(phone) or s.get("name") or "").strip().split(" ")[0]
        text = WELCOME_TEXT.format(first=f" {first.capitalize()}" if first else "")
        msgs = _repair(s.setdefault("messages", []))
        msgs.append({"role": "user", "content": "(From Jobbyo, not from the client: they said yes to WhatsApp messages in the app. "
                     "You sent them this welcome.)"})
        msgs.append({"role": "assistant", "content": text})
        send(phone, s, text)


def set_user(phone, uid, on, name="", who="admin"):
    """Turns the agent on or off for one client (users.json)."""
    path = STATE_DIR / "users.json"
    try:
        saved = json.loads(path.read_text())
    except (OSError, ValueError):
        saved = {}
    saved = {p: u for p, u in saved.items() if u.get("uid") != uid or p == phone}  # one number per client
    saved[phone] = {"uid": uid, "on": bool(on), "name": str(name or "")[:80], "by": str(who or "admin")[:40], "at": now().isoformat()}
    path.write_text(json.dumps(saved, indent=1))
    USERS.refresh()
    if on:
        s = load_state(phone)
        if "last_in_at" not in s:  # start from now: never answer their old messages
            s.update({"phone": phone, "uid": uid, "last_in_at": now().strftime("%Y-%m-%dT%H:%M:%S")})
            save_state(phone, s)
    return saved[phone]

# ── a small admin API (inside the docker network only) ──────────────────────

def admin_app():
    from fastapi import FastAPI, Header, HTTPException

    app = FastAPI(title="Jobbyo WhatsApp agent")

    def check(key):
        if not ADMIN_KEY or key != ADMIN_KEY:
            raise HTTPException(status_code=401, detail="Bad key")

    @app.get("/health")
    def health():
        return {"ok": True, "numbers": len(USERS.refresh())}

    @app.post("/incoming")
    def incoming(body: dict, x_admin_key: str = Header(default="")):
        """The backend's WhatsApp webhook: is this one of ours? Then we answer it."""
        check(x_admin_key)
        if (body or {}).get("event") == "jobs_added":  # the backend: new jobs in their list
            # now: the search run is over (send in a moment); else wait for a quiet spell
            urls = [str(u) for u in (body.get("job_urls") or []) if u][:10] or None
            return {"handled": jobs_added(str(body.get("uid") or "").strip(), 5 if body.get("now") else None, urls)}
        if (body or {}).get("event") == "opted_in":  # the app's WhatsApp yes (backend /whatsapp/opt-in)
            return {"handled": True, **opted_in(re.sub(r"\D", "", str(body.get("phone") or "")),
                                                str(body.get("uid") or "").strip(), str(body.get("name") or ""))}
        if (body or {}).get("event") == "permissions":  # the admin's Clients & numbers
            return {"handled": True, "permissions": permissions()}
        if (body or {}).get("event") == "ask_permission":  # the admin's button
            USERS.refresh()
            uid = str(body.get("uid") or "").strip()
            phone = re.sub(r"\D", "", str(body.get("phone") or "")) or _phone_for(uid) or ""
            return {"handled": True, **ask_permission(phone, uid, str(body.get("name") or ""))}
        phone = re.sub(r"\D", "", str((body or {}).get("phone") or ""))
        USERS.refresh()
        if phone not in USERS and len(phone) >= 8:
            st = load_state(phone)
            if st.get("consent_asked") and st.get("uid") and not st.get("paused_hard"):
                with LOCKS.setdefault(phone, threading.Lock()):
                    st = load_state(phone)
                    text = str((body or {}).get("text") or "").strip()
                    mid = str((body or {}).get("id") or "")
                    seen = st.setdefault("seen_ids", [])
                    if mid and mid in seen:
                        return {"handled": True}  # 2chat sent the same message twice
                    if mid:
                        seen.append(mid)
                        del seen[:-200]
                    st.setdefault("transcript", []).append({"at": now().isoformat(), "from": "user", "text": text})
                    save_state(phone, st)
                    if text and _consent_reply(phone, st, text):
                        return {"handled": True}
        if phone not in USERS or load_state(phone).get("paused_hard"):
            return {"handled": False}
        take_message(phone, str((body or {}).get("text") or ""), str((body or {}).get("id") or ""))
        return {"handled": True}

    @app.post("/pro/{phone}/check")
    def pro_check(phone: str, force: str = "", dry: bool = True, x_admin_key: str = Header(default="")):
        """The personal agent's look at one person now. dry=true (default): what it would write, nothing sent."""
        check(x_admin_key)
        phone = re.sub(r"\D", "", phone)
        if _PRO is None or not _PRO.is_pro(phone):
            raise HTTPException(status_code=404, detail="Not a pro number")
        return _PRO.check(phone, force=force or None, dry=dry)

    @app.get("/spend")
    def spend(days: int = 30, x_admin_key: str = Header(default="")):
        """Claude spend per day (and today so far)."""
        check(x_admin_key)
        hist = budget_history(max(1, min(days, 400)))
        return {"today": budget(), "days": hist, "total_usd": round(sum(h.get("claude", 0) for h in hist), 2)}

    @app.get("/users")
    def users(x_admin_key: str = Header(default="")):
        check(x_admin_key)
        try:
            saved = json.loads((STATE_DIR / "users.json").read_text())
        except (OSError, ValueError):
            saved = {}
        for p, uid in ENV_USERS.items():
            saved.setdefault(p, {"uid": uid, "on": True, "fixed": True})
        winback = []  # quiet everywhere: the CRM turns these into tasks for the CS manager
        for phone, uid in USERS.refresh().items():
            st = load_state(phone)
            q = _quiet(st, uid)
            cb = st.get("comeback") or {}
            if cb.get("person_at"):  # search paused 7+ days: same task for the CS manager
                q = {"group": 2, "day": 7, "quiet_days": q["quiet_days"] if q else 0, "done": cb.get("done") or [],
                     "person_at": cb["person_at"], "paused_search": True}
            if q and q["group"] == 2:
                winback.append({"uid": uid, "phone": phone, "name": (saved.get(phone) or {}).get("name") or "",
                                **q, **{k: v for k, v in _job_counts(uid).items() if k in ("waiting", "applied_7d")}})
        return {"users": saved, "budget": budget(), "budget_history": budget_history(), "winback": winback,
                "caps": {"claude_usd": DAILY_CLAUDE_USD, "tests": DAILY_TESTS_ALL, "scans": DAILY_SCANS_ALL}}

    @app.put("/users")
    def set_user_ep(body: dict, x_admin_key: str = Header(default="")):
        """Turns the agent on or off for one client."""
        check(x_admin_key)
        phone = re.sub(r"\D", "", str((body or {}).get("phone") or ""))
        uid = str((body or {}).get("uid") or "").strip()
        if len(phone) < 8 or not uid:
            raise HTTPException(status_code=422, detail="Need their WhatsApp number and user id")
        return {"user": set_user(phone, uid, (body or {}).get("on"), (body or {}).get("name"), (body or {}).get("who") or "admin")}

    @app.post("/chats/{phone}/ask_permission")
    def ask_permission_ep(phone: str, x_admin_key: str = Header(default="")):
        check(x_admin_key)
        USERS.refresh()
        out = ask_permission(re.sub(r"\D", "", phone))
        if out.get("error"):
            raise HTTPException(status_code=422, detail=out["error"])
        return out

    @app.post("/chats/{phone}/start")
    def start_chat(phone: str, body: dict, x_admin_key: str = Header(default="")):
        """Sends an opening message as the agent; it then carries on the conversation."""
        check(x_admin_key)
        phone = re.sub(r"\D", "", phone)
        text = str((body or {}).get("text") or "").strip()
        context = str((body or {}).get("context") or "").strip()[:4000]
        USERS.refresh()
        if phone not in USERS or not text:
            raise HTTPException(status_code=422, detail="Turn the agent on for them first, and write the message")
        lock = LOCKS.setdefault(phone, threading.Lock())
        with lock:
            s = load_state(phone)
            s.update({"phone": phone, "uid": USERS[phone], "paused": False})
            s.setdefault("last_in_at", now().strftime("%Y-%m-%dT%H:%M:%S"))
            ok = send(phone, s, text)
            s = load_state(phone)
            msgs = s.setdefault("messages", [])
            intro = "(From the Jobbyo team, not from the client: we opened the conversation with the message below."
            msgs.append({"role": "user", "content": intro + (f" Context: {context}" if context else "") + ")"})
            msgs.append({"role": "assistant", "content": text})
            save_state(phone, s)
        return {"sent": ok}

    _JOBS_CACHE = {}  # uid -> (time, counts): the admin list refreshes every 10s, jobs every 10 min

    def _job_counts(uid):
        hit = _JOBS_CACHE.get(uid)
        if hit and time.time() - hit[0] < 600:
            return hit[1]
        if not (hit and hit[1].get("_loading")):
            _JOBS_CACHE[uid] = (hit[0] if hit else 0, {**(hit[1] if hit else {}), "_loading": True})

            def load():
                try:
                    jobs = get_automation(uid).get("selectedJobs") or []
                    week = (now() - timedelta(days=7)).isoformat()[:10]
                    waiting = [j for j in jobs if (j.get("status") or "") in AWAITING and not j.get("jobClosed")]
                    oldest = min((str(j.get("addedAt") or "")[:10] for j in waiting if j.get("addedAt")), default="")
                    counts = {"waiting": len(waiting), "oldest_waiting": oldest or None,
                              "applied_7d": sum(1 for j in jobs if str(j.get("appliedDate") or "")[:10] >= week)}
                except Exception:
                    counts = (hit[1] if hit else {}) | {"_loading": False}
                _JOBS_CACHE[uid] = (time.time(), counts)
            threading.Thread(target=load, daemon=True).start()
        return {k: v for k, v in ((hit[1] if hit else {}) or {}).items() if not k.startswith("_")}

    def _summary(s):
        """Where they stand, at a glance: who wrote last and when, what's unanswered."""
        tr = [t for t in s.get("transcript") or [] if t.get("from") in ("user", "agent", "team")]
        them = next((t for t in reversed(tr) if t["from"] == "user"), None)
        us = next((t for t in reversed(tr) if t["from"] != "user" and t.get("ok") is not False), None)
        after = tr[tr.index(them) + 1:] if them else tr
        return {"last_from_them_at": them and them.get("at"), "last_from_us_at": us and us.get("at"),
                "unanswered": sum(1 for t in after if t["from"] != "user" and t.get("ok") is not False),
                "last_failed": bool(tr and tr[-1].get("ok") is False)}

    def _quiet(s, uid):
        """Where a quiet customer is in the plan (wa_pro.quiet_plan), from the cached job counts."""
        counts = _job_counts(uid)
        if _PRO is None or "applied_7d" not in counts:
            return None
        plan = _PRO.quiet_plan(s, counts["applied_7d"])
        return plan and {k: plan[k] for k in ("group", "day", "quiet_days", "done", "person_at")}

    @app.get("/chats")
    def chats(x_admin_key: str = Header(default="")):
        check(x_admin_key)
        out = []
        for phone in USERS.refresh():
            s = load_state(phone)
            last = (s.get("transcript") or [{}])[-1]
            out.append({"phone": phone, "uid": USERS[phone], "paused": bool(s.get("paused")), "consent": s.get("consent") or ("waiting" if s.get("consent_asked") else ("yes" if allowed(s) else "")), "handoff": s.get("handoff"),
                        "usage": s.get("usage"), "saved_changes": s.get("saved_changes", [])[-10:],
                        "last_at": last.get("at"), "last_test_at": (s.get("last_test") or {}).get("at"),
                        "notes": s.get("notes", []), "busy": LOCKS.get(phone).locked() if LOCKS.get(phone) else False,
                        "last_test": {k: (v[:15] if isinstance(v, list) else v) for k, v in (s.get("last_test") or {}).items()},
                        "summary": {**_summary(s), **_job_counts(USERS[phone]), "quiet": _quiet(s, USERS[phone])},
                        "transcript": s.get("transcript", [])[-150:]})
        out.sort(key=lambda c: c.get("last_at") or "", reverse=True)
        return {"chats": out}

    ACTIONS = {
        "scan": "Run a fresh market scan for them and explain what you find, with numbers and your one main suggestion.",
        "test": "Run a test search with their settings as they are now, and share what it finds and some it turned down.",
        "checkin": "Check in with them: a short, friendly message about how their search is going and one question to move it forward.",
        "jobs": "Send them their jobs waiting for approval (get_jobs): a numbered list, each with *Title* - Company (place), a one-line summary of why it fits and the link. Then tell them they can reply here, e.g. *yes 1 3* to apply or *skip 2* with why, or approve in the app.",
    }

    @app.post("/chats/{phone}/act")
    def team_action(phone: str, body: dict, x_admin_key: str = Header(default="")):
        """The team asks the agent to do something now; it talks to them as usual."""
        check(x_admin_key)
        phone = re.sub(r"\D", "", phone)
        action = str((body or {}).get("action") or "")
        extra = str((body or {}).get("text") or "").strip()[:800]
        if phone not in USERS or (action not in ACTIONS and not (action == "custom" and extra)):
            raise HTTPException(status_code=422, detail="Unknown number or action")
        lock = LOCKS.setdefault(phone, threading.Lock())
        if not lock.acquire(blocking=False):
            raise HTTPException(status_code=409, detail="The agent is busy with them right now. Try again in a minute.")

        def go():
            try:
                s = load_state(phone)
                s["phone"], s["uid"] = phone, USERS[phone]
                s["paused"] = False
                s.pop("handoff", None)
                s.setdefault("transcript", []).append({"at": now().isoformat(), "from": "tool", "tool": "team_action",
                                                       "text": json.dumps({"action": action, "text": extra})})
                save_state(phone, s)
                ask = ACTIONS.get(action, "") + (f" Team's instruction: {extra}" if extra else "")
                run_turn(phone, USERS[phone], s, f"(From the Jobbyo team, not from the client. Do this now: {ask.strip()})")
            except Exception as e:
                log(f"team action failed: {e}")
            finally:
                lock.release()

        threading.Thread(target=go, daemon=True).start()
        return {"started": True}

    @app.get("/notes/{uid}")
    def notes_for(uid: str, x_admin_key: str = Header(default="")):
        """Their chat notes, for the job search's AI review (send_jobbyo._whatsapp_notes)."""
        check(x_admin_key)
        phone = _phone_for(uid)
        if not phone:  # asked for permission but the agent isn't on: look in the chats
            phone = next((f.stem for f in STATE_DIR.glob("*.json") if f.stem.isdigit() and load_state(f.stem).get("uid") == uid), None)
        return {"notes": [n["text"] for n in (load_state(phone).get("notes") or []) if n.get("text")] if phone else []}

    @app.put("/chats/{phone}/notes")
    def team_notes(phone: str, body: dict, x_admin_key: str = Header(default="")):
        """Replaces their profile notes (the team can edit or remove what the agent saved)."""
        check(x_admin_key)
        phone = re.sub(r"\D", "", phone)
        if phone not in USERS:
            raise HTTPException(status_code=404, detail="Not found")
        s = load_state(phone)
        old = {n["text"]: n for n in s.get("notes", [])}
        notes = []
        for t in (body or {}).get("notes") or []:
            t = str(t).strip()[:300]
            if t:
                notes.append(old.get(t) or {"text": t, "by": str((body or {}).get("who") or "team")[:40], "at": now().isoformat()})
        s["notes"] = notes
        s["notes_version"] = s.get("notes_version", 0) + 1
        save_state(phone, s)
        return {"notes": notes}

    @app.post("/chats/{phone}/send")
    def team_send(phone: str, body: dict, x_admin_key: str = Header(default="")):
        """A person from the team writes; the agent stays quiet until resumed."""
        check(x_admin_key)
        phone = re.sub(r"\D", "", phone)
        text = str((body or {}).get("text") or "").strip()
        if phone not in USERS or not text:
            raise HTTPException(status_code=422, detail="Unknown number or empty message")
        s = load_state(phone)
        s["paused"] = True
        s["phone"] = phone
        ok = send(phone, s, text)
        s = load_state(phone)
        if s.get("transcript") and s["transcript"][-1].get("text") == text:
            s["transcript"][-1]["from"] = "team"
            s["transcript"][-1]["by"] = str((body or {}).get("who") or "team")[:40]
        save_state(phone, s)
        return {"sent": ok, "paused": True}

    @app.post("/chats/{phone}/{action}")
    def toggle(phone: str, action: str, x_admin_key: str = Header(default="")):
        check(x_admin_key)
        phone = re.sub(r"\D", "", phone)
        if phone not in USERS or action not in ("pause", "resume"):
            raise HTTPException(status_code=404, detail="Not found")
        s = load_state(phone)
        s["paused"] = action == "pause"
        if action == "resume":
            s.pop("handoff", None)
        save_state(phone, s)
        return {"paused": s["paused"]}

    return app


if __name__ == "__main__":
    if not (TWOCHAT_KEY and FROM_NUMBER):
        raise SystemExit("Set TWOCHAT_API_KEY and TWOCHAT_FROM_NUMBER")
    log(f"Ready: {len(USERS.refresh())} number(s), model {MODEL}, search {SEARCH_API} - messages come from the backend's webhook")
    _resume_pending()
    threading.Thread(target=morning_loop, daemon=True).start()
    import sys
    import wa_pro
    wa_pro.install(sys.modules[__name__])
    _PRO = wa_pro
    threading.Thread(target=wa_pro.proactive_loop, daemon=True).start()
    log(f"personal agent on for {len(wa_pro.pro_phones())} number(s)")
    import uvicorn
    uvicorn.run(admin_app(), host="0.0.0.0", port=8000, log_level="warning")
