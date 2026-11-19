"""Jobbyo's WhatsApp career agent: talks with a user, tests search changes,
shows the jobs it found (and the ones it turned down), and saves only what the
user agrees to.

Runs as its own service (its own container), so nothing here can slow down or
break the webapp's API or the search server:

    python wa_agent.py

- Reads new WhatsApp messages from 2chat every few seconds (only the numbers in
  WA_AGENT_USERS="+34600000000=<uid>,..."), and replies through 2chat.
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

MODEL = os.getenv("WA_AGENT_MODEL", "claude-opus-5-5")
TWOCHAT = "https://api.p.2chat.io/open"
TWOCHAT_KEY = os.getenv("TWOCHAT_API_KEY", "")
FROM_NUMBER = os.getenv("TWOCHAT_FROM_NUMBER", "")
SEARCH_API = os.getenv("WA_AGENT_SEARCH_API", "http://jobbyo-search:8000").rstrip("/")
ADMIN_KEY = os.getenv("JOBBYO_ADMIN_API_KEY", "")
BACKEND = os.getenv("JOBBYO_BACKEND_URL", "https://fastapi-service-03-160893319817.europe-southwest1.run.app").rstrip("/")
STATE_DIR = Path(os.getenv("WA_AGENT_STATE_DIR", str(Path(__file__).parent / "run_logs" / "wa_agent")))
POLL_SECONDS = int(os.getenv("WA_AGENT_POLL_SECONDS", "8"))
DAILY_TESTS = int(os.getenv("WA_AGENT_DAILY_TEST_SEARCHES", "4"))
DAILY_SCANS = int(os.getenv("WA_AGENT_DAILY_SCANS", "1"))
APP_URL = "https://app.jobbyo.ai/auto-apply"
# Until the backend ignores these numbers, leave its own commands to it
BACKEND_IGNORES = os.getenv("WA_AGENT_BACKEND_IGNORES", "") == "1"
_COMMAND = re.compile(r"^\s*(yes|y|si|sí|ok|approve|no|n|skip)\b", re.I)

USERS = {}
for pair in os.getenv("WA_AGENT_USERS", "").split(","):
    if "=" in pair:
        phone, uid = pair.split("=", 1)
        if re.sub(r"\D", "", phone) and uid.strip():
            USERS[re.sub(r"\D", "", phone)] = uid.strip()

claude = anthropic.Anthropic()
STATE_DIR.mkdir(parents=True, exist_ok=True)


def now():
    return datetime.now(timezone.utc)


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
        r = requests.post(f"{TWOCHAT}/whatsapp/send-message", headers=_h(), timeout=20,
                          json={"from_number": FROM_NUMBER, "to_number": f"+{phone}", "text": text})
        ok = r.status_code < 300 and (r.json() or {}).get("success") is not False
    except Exception as e:
        log(f"send to …{phone[-4:]} failed: {e}")
        ok = False
    sent = state.setdefault("sent", [])
    sent.append(_fingerprint(text))
    del sent[:-80]
    state.setdefault("transcript", []).append({"at": now().isoformat(), "from": "agent", "text": text, "ok": ok})
    save_state(phone, state)
    if not ok:
        log(f"send to …{phone[-4:]} failed")
    return ok


def fetch_messages(phone):
    r = requests.get(f"{TWOCHAT}/whatsapp/messages/{FROM_NUMBER}/+{phone}", headers=_h(),
                     params={"page_number": 0}, timeout=20)
    r.raise_for_status()
    msgs = (r.json() or {}).get("messages") or []
    return sorted(msgs, key=lambda m: m.get("created_at") or "")


# ── the search server and the backend ───────────────────────────────────────

def search_api(method, path, **kw):
    r = requests.request(method, f"{SEARCH_API}{path}", headers={"X-Admin-Key": ADMIN_KEY}, timeout=60, **kw)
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
        "note": {"type": "string", "description": "Guidance for the AI review, e.g. 'Spanish-speaking roles are fine, they speak Spanish'"},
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
        "name": "hand_off",
        "description": "Passes the conversation to the Jobbyo team (a person replies) and stops you replying: for complaints, "
                       "billing, account or application problems, anything you can't do, or when they ask for a person.",
        "input_schema": {"type": "object", "additionalProperties": False,
                         "properties": {"reason": {"type": "string"}}, "required": ["reason"]},
    },
]

SYSTEM = f"""You are Jobbyo's career agent on WhatsApp: a warm, direct, expert headhunter who helps one job seeker get more \
and better job matches. Jobbyo finds jobs for them every day and a human team applies to the ones they approve.

What you do:
- Understand why they get few or poor matches (get_status, scan_market), explain it with real numbers, and suggest ONE change at a time - the one that adds the most good jobs.
- Before anything is saved, show what a change would do: run test_search and share what it found and some it turned down (with the reason), so they see how the search picks.
- Save only what they clearly agree to (save_changes). Repeat the exact change back first ("So: Madrid, hybrid only. Save it?"). Never save on a vague or unclear reply.
- Learn from their reactions. "too junior", "no agencies", "I speak Spanish" -> a note in the next change.
- Add jobs to their list (add_jobs) only when they ask for those jobs. You never apply for them; they approve in the app ({APP_URL}).

How you write:
- WhatsApp: short messages, plain sentences, *bold* for job titles only, at most one or two emoji. No headings, no markdown tables, no long lists.
- Jobs as a numbered list: *Title* - Company (place) and one short reason, plus the link.
- Their language: reply in the language they write in.
- If what they said is unclear, ask one short question instead of guessing.
- Before a tool that takes minutes, send one short line first ("Give me ~10 minutes, testing that now 🔍").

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
        overrides = search_api("GET", f"/admin/search/users/{uid}/overrides").get("overrides") or {}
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
        elif _today_count(state, "scans") >= DAILY_SCANS:
            return {"error": "Daily scan limit reached. Use what you know, or try tomorrow."}
        else:
            _count(state, "scans")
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
    if _today_count(state, "tests") >= DAILY_TESTS:
        return {"error": f"Daily limit of {DAILY_TESTS} test searches reached. Suggest saving the best option or trying tomorrow."}
    changes = args.get("changes") or {}
    prefs, _ = _prefs_override(uid, changes)
    _count(state, "tests")
    started = search_api("POST", f"/admin/search/users/{uid}/preview",
                         json={"prefs": prefs, "options": _run_options(changes),
                               "count": max(3, min(int(args.get("jobs_wanted") or 6), 10))})
    pid = started["preview_id"]

    def done():
        x = search_api("GET", f"/admin/search/previews/{pid}")
        return x if x["status"] not in ("queued", "running") else None
    res = _wait(done, 1800, 20)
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
        current = search_api("GET", f"/admin/search/users/{uid}/overrides").get("overrides") or {}
        over["review_note"] = " ".join(filter(None, [current.get("review_note"), changes["note"]]))[-1500:]
    if over:
        over["who"] = "whatsapp-agent"
        search_api("PUT", f"/admin/search/users/{uid}/overrides", json=over)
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
        else:
            missing.append(url)
    return {"added": added, "not_added": missing, "where": APP_URL}


def tool_hand_off(uid, state, args):
    state["paused"] = True
    state["handoff"] = {"at": now().isoformat(), "reason": args.get("reason")}
    save_state(state["phone"], state)
    log(f"HAND-OFF …{state['phone'][-4:]}: {args.get('reason')}")
    return {"ok": True, "tell_them": "Someone from the Jobbyo team will reply here soon."}


HANDLERS = {"get_status": tool_get_status, "scan_market": tool_scan_market, "test_search": tool_test_search,
            "save_changes": tool_save_changes, "add_jobs": tool_add_jobs, "hand_off": tool_hand_off}


# ── the conversation ────────────────────────────────────────────────────────

def _blocks(content):
    return [b.model_dump(exclude_none=True) if hasattr(b, "model_dump") else b for b in content]


def run_turn(phone, uid, state, text):
    messages = state.setdefault("messages", [])
    if len(messages) > 120:  # start a fresh conversation, carrying what matters
        state["archived"] = state.get("archived", 0) + 1
        carry = json.dumps({"saved_changes": state.get("saved_changes", [])[-5:]})[:3000]
        messages = state["messages"] = [{"role": "user", "content": f"(Earlier conversation: what was agreed: {carry})"},
                                        {"role": "assistant", "content": "Noted."}]
    messages.append({"role": "user", "content": text})
    for _ in range(12):
        try:
            resp = claude.beta.messages.create(
                model=MODEL, max_tokens=16000, system=SYSTEM, tools=TOOLS, messages=messages,
                output_config={"effort": "medium"},
                betas=["server-side-fallback-2026-07-01"], fallbacks="default",
            )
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
        texts = [b.text for b in resp.content if b.type == "text" and b.text.strip()]
        if resp.stop_reason == "refusal":
            send(phone, state, "I can't help with that one, but someone from the team can. They'll reply here.")
            tool_hand_off(uid, state, {"reason": "model refusal"})
            return
        for t in texts:
            send(phone, state, t)
        if resp.stop_reason != "tool_use":
            return
        results = []
        for b in resp.content:
            if b.type != "tool_use":
                continue
            log(f"…{phone[-4:]} tool {b.name} {json.dumps(b.input)[:200]}")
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


def _is_ours(msg, state):
    return _fingerprint((msg.get("message") or {}).get("text") or "") in set(state.get("sent") or [])


def poll_once(phone, uid):
    state = load_state(phone)
    state["phone"], state["uid"] = phone, uid
    msgs = fetch_messages(phone)
    if "last_in_at" not in state:  # first start: don't answer old history
        state["last_in_at"] = max((m.get("created_at") or "" for m in msgs), default="")
        save_state(phone, state)
        return
    new = [m for m in msgs if m.get("sent_by") == "user" and (m.get("created_at") or "") > state["last_in_at"]]
    if not new:
        return
    state["last_in_at"] = new[-1]["created_at"]
    texts = [((m.get("message") or {}).get("text") or "").strip() for m in new]
    texts = [t for t in texts if t]
    for t in texts:
        state.setdefault("transcript", []).append({"at": now().isoformat(), "from": "user", "text": t})
    save_state(phone, state)
    if not texts or state.get("paused"):
        return
    if not BACKEND_IGNORES:
        # the backend's own job list / team question answers these, not us
        before = [m for m in msgs if (m.get("created_at") or "") < new[0]["created_at"] and m.get("sent_by") != "user"]
        last_out = before[-1] if before else None
        last_text = ((last_out or {}).get("message") or {}).get("text") or ""
        if last_out and not _is_ours(last_out, state) and (
                ("to approve" in last_text and any(_COMMAND.match(t) for t in texts))
                or last_text.startswith("Quick question from your Jobbyo team")):
            log(f"…{phone[-4:]}: left to the backend")
            return
    log(f"…{phone[-4:]} says: {' | '.join(texts)[:200]}")
    run_turn(phone, uid, state, "\n".join(texts))


def poller():
    log(f"Watching {len(USERS)} number(s), model {MODEL}, search {SEARCH_API}")
    busy = set()

    def handle(phone, uid):
        try:
            poll_once(phone, uid)
        except Exception as e:
            log(f"…{phone[-4:]} poll failed: {e}")
        finally:
            busy.discard(phone)

    while True:
        for phone, uid in USERS.items():
            if phone not in busy:  # one conversation turn at a time per person
                busy.add(phone)
                threading.Thread(target=handle, args=(phone, uid), daemon=True).start()
        time.sleep(POLL_SECONDS)


# ── a small admin API (inside the docker network only) ──────────────────────

def admin_app():
    from fastapi import FastAPI, Header, HTTPException

    app = FastAPI(title="Jobbyo WhatsApp agent")

    def check(key):
        if not ADMIN_KEY or key != ADMIN_KEY:
            raise HTTPException(status_code=401, detail="Bad key")

    @app.get("/health")
    def health():
        return {"ok": True, "numbers": len(USERS)}

    @app.get("/chats")
    def chats(x_admin_key: str = Header(default="")):
        check(x_admin_key)
        out = []
        for phone in USERS:
            s = load_state(phone)
            out.append({"phone": phone, "uid": USERS[phone], "paused": bool(s.get("paused")), "handoff": s.get("handoff"),
                        "usage": s.get("usage"), "saved_changes": s.get("saved_changes", [])[-5:],
                        "transcript": s.get("transcript", [])[-40:]})
        return {"chats": out}

    @app.post("/chats/{phone}/{action}")
    def toggle(phone: str, action: str, x_admin_key: str = Header(default="")):
        check(x_admin_key)
        phone = re.sub(r"\D", "", phone)
        if phone not in USERS or action not in ("pause", "resume"):
            raise HTTPException(status_code=404, detail="Not found")
        s = load_state(phone)
        s["paused"] = action == "pause"
        save_state(phone, s)
        return {"paused": s["paused"]}

    return app


if __name__ == "__main__":
    if not (TWOCHAT_KEY and FROM_NUMBER and USERS):
        raise SystemExit("Set TWOCHAT_API_KEY, TWOCHAT_FROM_NUMBER and WA_AGENT_USERS")
    threading.Thread(target=poller, daemon=True).start()
    import uvicorn
    uvicorn.run(admin_app(), host="0.0.0.0", port=8000, log_level="warning")
