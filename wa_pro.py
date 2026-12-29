"""The personal-agent layer of the WhatsApp agent ("pro"): only for the numbers
listed in run_logs/wa_agent/pro.json ({"phones": ["34..."]}); everyone else
keeps the normal agent.

What it adds:
- Their numbers (get_overview): jobs found, approved, skipped, waiting (and for
  how long), closed before they approved, applications sent, and what
  companies wrote back (the candidate inbox on the auto-apply server).
- The job library (search_library): the crawler's jobs through job-matching-api.
- Their market over time (market_trends): every market scan is kept, plus the
  skills and companies the library shows for their titles right now.
- Promises (follow_up): "I'll check back Thursday" becomes a task that fires.
- Proactive moments (proactive_loop): a company replied (interview, test,
  offer), a promise is due, jobs waiting 48h+, jobs closed while waiting, many
  skips, fewer jobs, quiet for days, and the Friday summary. The agent writes
  one message - or nothing (SKIP) when nothing is worth saying. At most
  MAX_PER_DAY a day, only in their daytime, never while a person has the chat.

wa_agent.py calls install(module) once at start.
"""

import json
import os
import threading
import time
from collections import Counter
from datetime import datetime, timedelta, timezone

import requests

w = None  # the wa_agent module, set by install()

AUTOFILL = os.getenv("AUTOFILL_BASE_URL", "").rstrip("/")
AUTOFILL_KEY = os.getenv("AUTOFILL_API_KEY", "")
JFE = os.getenv("WA_AGENT_JFE_API", "http://job-matching-api:80").rstrip("/")
MAX_PER_DAY = int(os.getenv("WA_PRO_MAX_PER_DAY", "2"))
DAY_START, DAY_END = 10, 20  # their local hours for proactive messages
DAILY_CHECK_AT = 11  # the daily look at their signals (local hour)
FRIDAY_AT = 17  # the weekly summary (local hour, Fridays)
REPLY_KINDS = {"interview", "assessment", "offer", "rejection", "feedback"}
URGENT_KINDS = {"interview", "assessment", "offer"}


def _pro_file():
    return w.STATE_DIR / "pro.json"


def _pro_conf():
    try:
        return json.loads(_pro_file().read_text())
    except (OSError, ValueError):
        return {}


def pro_phones():
    """Everyone switched on when pro.json says {"all": true}, else the listed phones."""
    conf = _pro_conf()
    if conf.get("all"):
        return set(w.USERS.refresh()) - set(conf.get("except") or [])
    return set(conf.get("phones") or [])


def is_pro(phone):
    conf = _pro_conf()
    if conf.get("all"):
        return phone in w.USERS and phone not in (conf.get("except") or [])
    return phone in (conf.get("phones") or [])


# ── data ─────────────────────────────────────────────────────────────────────

def _ts(x):
    try:
        d = datetime.fromisoformat(str(x).replace("Z", "+00:00")[:32])
        return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


_INBOX_CACHE = {}  # uid -> (time, mails): the inbox is slow to read, 15 minutes is fresh enough


def inbox(uid):
    """What companies wrote to them (newest first), without codes and newsletters."""
    if not (AUTOFILL and AUTOFILL_KEY):
        return []
    hit = _INBOX_CACHE.get(uid)
    if hit and time.time() - hit[0] < 900:
        return hit[1]
    try:
        r = requests.get(f"{AUTOFILL}/customer/{uid}/inbox", headers={"X-Api-Key": AUTOFILL_KEY}, timeout=90)
        r.raise_for_status()
        mails = [m for m in r.json() if m.get("category") in REPLY_KINDS | {"acknowledgement"}]
    except Exception as e:
        w.log(f"pro: inbox for {uid[:6]} not read: {e}")
        return hit[1] if hit else []
    mails = sorted(mails, key=lambda m: str(m.get("received_at") or ""), reverse=True)
    _INBOX_CACHE[uid] = (time.time(), mails)
    return mails


def _who(m):
    return str(m.get("application_id") or m.get("company") or m.get("from_email") or "").lower()


def replies_by_company(mails):
    """One entry per company and kind (5 emails about one interview = 1 interview)."""
    out = {}
    for m in mails:  # newest first: keep the latest email per company + kind
        key = (m.get("category"), _who(m))
        if key not in out:
            out[key] = {"kind": m.get("category"), "company": m.get("company") or m.get("from_name"),
                        "job": m.get("job_title"), "last_email": str(m.get("received_at"))[:10], "emails": 0}
        out[key]["emails"] += 1
    return list(out.values())


def overview(uid, state):
    """Their numbers: this week against the week before."""
    now = w.now()
    wk, wk2 = now - timedelta(days=7), now - timedelta(days=14)
    jobs = w.get_automation(uid).get("selectedJobs") or []
    jobs = [j for j in jobs if j.get("job_url") and not j.get("removedByOperator")]

    def count(field, since, until=None):
        return sum(1 for j in jobs if (t := _ts(j.get(field))) and t >= since and (until is None or t < until))

    waiting = [j for j in jobs if (j.get("status") or "") in w.AWAITING]
    ages = [(now - t).days for j in waiting if (t := _ts(j.get("addedAt")))]
    closed_waiting = [j for j in waiting if j.get("jobClosed")]
    apps = list(w._applications(uid).values())
    applied = lambda since, until=None: sum(1 for a in apps if (t := _ts(a.get("applied_at"))) and t >= since
                                            and (until is None or t < until))
    mails = inbox(uid)
    recent = [m for m in mails if (t := _ts(m.get("received_at"))) and t >= now - timedelta(days=30)]
    last60 = [m for m in mails if (t := _ts(m.get("received_at"))) and t >= now - timedelta(days=60)]
    skipped_reasons = [j.get("feedback") for j in jobs if j.get("feedback") and (t := _ts(j.get("rejectedAt"))) and t >= wk]
    return {
        "jobs_found": {"this_week": count("addedAt", wk), "week_before": count("addedAt", wk2, wk)},
        "approved": {"this_week": count("approvedAt", wk), "week_before": count("approvedAt", wk2, wk)},
        "approval_rate": {"this_week": _rate(count("approvedAt", wk), count("rejectedAt", wk)),
                          "week_before": _rate(count("approvedAt", wk2, wk), count("rejectedAt", wk2, wk)),
                          "goal": "keep it high: they like the jobs and approve most of them"},
        "skipped": {"this_week": count("rejectedAt", wk), "week_before": count("rejectedAt", wk2, wk),
                    "their_reasons_this_week": skipped_reasons[:8]},
        "waiting_for_their_yes": {"count": len(waiting), "over_48h": sum(1 for a in ages if a >= 2),
                                  "oldest_days": max(ages) if ages else 0,
                                  "closed_before_they_approved": len(closed_waiting)},
        "applications": {"sent_this_week": applied(wk), "sent_week_before": applied(wk2, wk), "total_sent":
                         sum(1 for a in apps if a.get("state") == "applied"),
                         "with_the_team": sum(1 for a in apps if a.get("state") == "team"),
                         "closed_before_applying": sum(1 for a in apps if a.get("state") == "closed")},
        "companies_that_replied_last_30_days": dict(Counter(r["kind"] for r in replies_by_company(recent))),
        "note_on_replies": "counted per company: several emails about the same interview are one interview",
        "interviews_tests_offers_last_60_days": [r for r in replies_by_company(last60) if r["kind"] in URGENT_KINDS],
        "latest_company_replies": [r for r in replies_by_company(mails) if r["kind"] in REPLY_KINDS][:8],
        "open_promises": [p for p in state.get("promises") or [] if not p.get("done")],
        "market_history": (state.get("market_history") or [])[-6:],
    }


def _rate(approved, skipped):
    return f"{round(100 * approved / (approved + skipped))}%" if approved + skipped else None


def library_search(query, limit=10, exclude=()):
    r = requests.post(f"{JFE}/jobs/search", params={"query": query, "search_type": "semantic",
                                                     "max_results": min(40, limit * 3)}, timeout=40)
    r.raise_for_status()
    out = []
    for item in r.json().get("results") or []:
        m = item.get("metadata") or {}
        url = m.get("job_url")
        if not url or url in exclude:
            continue
        posted = ""
        try:
            posted = datetime.fromtimestamp(int(float(m.get("date_posted"))), timezone.utc).strftime("%Y-%m-%d")
        except (TypeError, ValueError):
            pass
        sal = ""
        if str(m.get("salary_max") or "0") not in ("0", "0.0", ""):
            sal = f"{m.get('salary_min')}-{m.get('salary_max')} {m.get('currency')} {m.get('salary_interval')}"
        out.append({"title": m.get("title"), "company": m.get("company"), "location": m.get("location"),
                    "workplace": m.get("workplace_type"), "posted": posted, "salary": sal,
                    "skills": str(m.get("skills") or "")[:200], "url": url, "similarity": round(item.get("score") or 0, 2)})
        if len(out) >= limit:
            break
    return out


def _their_query(uid):
    prefs = w.current_prefs(w.get_automation(uid))
    titles = (prefs.get("jobTitles") or [])[:3]
    places = ((prefs.get("location") or {}).get("places") or [])[:2]
    types = (prefs.get("location") or {}).get("type") or []
    where = (" in " + " or ".join(places)) if places else ""
    if "remote" in types:
        where += " remote"
    return ", ".join(titles) + where, titles


# ── tools ────────────────────────────────────────────────────────────────────

LIVE_SEARCH = os.getenv("WA_AGENT_LIVE_SEARCH_API", "http://jobbyo-search:8000").rstrip("/")
MAX_FRESH_SEARCHES = 3  # a day per person, started by a change they confirmed
RULE_KEYS = ("exclude_countries", "only_countries", "blocked_companies", "exclude_title_words", "exclude_work_types")


def live_api(method, path, **kw):
    r = requests.request(method, f"{LIVE_SEARCH}{path}", headers={"X-Admin-Key": w.ADMIN_KEY}, timeout=60, **kw)
    r.raise_for_status()
    return r.json()


def learned_rules(uid):
    """What the search learned from their skips (the live search's notes)."""
    try:
        return list(((live_api("GET", f"/admin/search/users/{uid}/docs").get("feedback") or {}).get("notes") or {})
                    .get("rules") or [])
    except Exception as e:
        w.log(f"pro: learned rules for {uid[:6]} not read: {e}")
        return []


def _rule_reason(job, rules):
    """Same check the live search makes (fit_ranker.user_rule_reason), on one waiting job."""
    import re as _re
    import sys
    if "/app" not in sys.path:
        sys.path.append("/app")  # the search code next to the agent (same image)
    import fit_ranker
    f = fit_ranker.job_facts(job)
    company = fit_ranker._company_key(job.get("company"))
    if company and company in {fit_ranker._company_key(c) for c in rules.get("blocked_companies") or []}:
        return "a company you ruled out"
    title = fit_ranker._norm(job.get("title"))
    for word in rules.get("exclude_title_words") or []:
        wd = fit_ranker._norm(word)
        if wd and _re.search(r"\b" + _re.escape(wd) + r"\b", title):
            return f"title has '{word}'"
    where = (f["remote_countries"] or f["countries"]) if f["type"] == "remote" else f["countries"]
    if where & {str(c).upper() for c in rules.get("exclude_countries") or []}:
        return f"in {', '.join(sorted(where))}"
    only = {str(c).upper() for c in rules.get("only_countries") or []}
    if only and where and not where & only:
        return f"in {', '.join(sorted(where))}"
    if f["type"] and f["type"].replace("on-site", "onsite") in {str(t).lower().replace("on-site", "onsite")
                                                                 for t in rules.get("exclude_work_types") or []}:
        return f"{f['type']}"
    return None


def _merged_rules(current, args):
    rules = {k: list(v) for k, v in (current or {}).items() if k in RULE_KEYS}
    for k in RULE_KEYS:
        new = [str(x).strip() for x in args.get(k) or [] if str(x).strip()]
        if not new:
            continue
        if k == "only_countries":
            rules[k] = [c.upper() for c in new]
        else:
            seen = {str(x).lower() for x in rules.get(k) or []}
            rules[k] = (rules.get(k) or []) + [x.upper() if "countries" in k else x for x in new if x.lower() not in seen]
    for k in args.get("remove_rules") or []:  # e.g. {"exclude_title_words": "staff"} as "exclude_title_words:staff"
        key, _, val = str(k).partition(":")
        if key in rules:
            rules[key] = [x for x in rules[key] if str(x).lower() != val.strip().lower()]
    return {k: v for k, v in rules.items() if v}


def _plan_key(args):
    import hashlib
    keep = {k: v for k, v in args.items() if k not in ("confirmed", "user_said")}
    return hashlib.sha1(json.dumps(keep, sort_keys=True).encode()).hexdigest()[:16]


def _user_msgs(state):
    return sum(1 for t in state.get("transcript") or [] if t.get("from") == "user")


def tool_change_search(uid, state, args):
    """Their feedback into the search: step 1 (confirmed=false) is the plan to show them;
    step 2 (confirmed=true, after their yes) saves it everywhere, removes waiting jobs that
    break it, and starts a fresh search."""
    settings = args.get("settings") or {}
    current = {}
    try:
        current = live_api("GET", f"/admin/search/users/{uid}/overrides").get("overrides") or {}
    except Exception as e:
        return {"error": f"The search isn't reachable right now ({e}). Tell them you'll do it shortly; hand off if it persists."}
    rules = _merged_rules(current.get("hard_rules"), args)
    learned = learned_rules(uid)
    drop = [r for r in args.get("drop_learned_rules") or [] if r in learned]
    waiting = [j for j in w._their_jobs(uid) if (j.get("status") or "") in w.AWAITING]
    to_remove = [(j, why) for j in waiting if (why := _rule_reason(j, rules))] if rules else []
    before_after = {}
    if settings:
        new_prefs, old_prefs = w._prefs_override(uid, settings)
        for k, v in new_prefs.items():
            if old_prefs.get(k) != v:
                before_after[k] = {"now": old_prefs.get(k), "after": v}
        for k in ("remote_ok_countries", "industries_rank_only", "note"):
            if settings.get(k) is not None:
                before_after[k] = {"now": current.get("review_note" if k == "note" else k), "after": settings[k]}
    rules_before = current.get("hard_rules") or {}
    plan = {
        "settings_before_after": before_after,
        "rules_before": rules_before,
        "hard_rules_after": rules,
        "learned_rules_to_remove": drop,
        "waiting_jobs_to_remove": [f"{w._job_line(j)} ({why})" for j, why in to_remove][:15],
        "waiting_jobs_to_remove_count": len(to_remove),
        "fresh_search": bool(settings or rules != (current.get("hard_rules") or {}) or drop),
    }
    key = _plan_key(args)
    if not args.get("confirmed"):
        state["pending_change"] = {"key": key, "at": w.now().isoformat(), "user_msgs": _user_msgs(state)}
        w.save_state(state["phone"], state)
        return {"plan": plan, "learned_rules_now": learned,
                "next": "Tell them EVERY item of the plan in plain words, short - each setting before -> after, each "
                        "rule, each learned rule removed, how many waiting jobs go, and that a fresh search starts - "
                        "nothing more, nothing less: 'I'll change: x, y, z. Can I go ahead?'. If a change isn't what "
                        "they asked for, call again without it first. After their clear yes, call again with EXACTLY "
                        "these arguments and confirmed=true."}
    pend = state.get("pending_change") or {}
    if pend.get("key") != key or (_ts(pend.get("at")) or w.now()) < w.now() - timedelta(hours=2):
        return {"error": "This isn't the plan they saw. Show them this plan (confirmed=false) and ask again."}
    if _user_msgs(state) <= pend.get("user_msgs", 0):
        return {"error": "They haven't answered the plan yet. Ask 'Can I go ahead?' and wait for their reply."}
    done = []
    if settings:  # their app settings + the test server's copy (what save_changes did)
        w.tool_save_changes(uid, state, {"changes": settings, "user_said": args.get("user_said") or ""})
        done.append("settings saved")
    live = {"who": "whatsapp-agent"}
    if rules != (current.get("hard_rules") or {}):
        live["hard_rules"] = rules
    if drop:
        live["drop_learned_rules"] = sorted(set(current.get("drop_learned_rules") or []) | set(drop))
    for k in ("remote_ok_countries", "industries_rank_only"):
        if settings.get(k) is not None:
            live[k] = settings[k]
    if settings.get("note"):
        live["review_note"] = str(settings["note"]).strip()[:1500]  # replaces the old note
    if len(live) > 1:
        live_api("PUT", f"/admin/search/users/{uid}/overrides", json=live)
        done.append("live search updated")
    removed = []
    for j, why in to_remove:
        r = requests.patch(f"{w.BACKEND}/automations/users/{uid}/jobs/status-by-id", timeout=30,
                           json={"job_url": j["job_url"], "status": "rejected", "feedback": f"Doesn't match their rules: {why}"})
        if r.status_code < 300:
            removed.append(w._job_line(j))
    started = bool(removed)  # removing jobs already starts the search's top-up run (backend), no second one
    if plan["fresh_search"] and not started:
        day = w.now().strftime("%Y-%m-%d")
        runs = state.setdefault("fresh_searches", {})
        if runs.get(day, 0) < MAX_FRESH_SEARCHES:
            try:
                live_api("POST", "/run/user", json={"uid": uid})
                runs[day] = runs.get(day, 0) + 1
                started = True
            except Exception as e:
                w.log(f"pro: fresh search for {uid[:6]} not started: {e}")
    state.pop("pending_change", None)
    state.setdefault("saved_changes", []).append({"at": w.now().isoformat(), "changes": {**settings, "hard_rules": rules,
                                                  "dropped_learned": drop}, "user_said": args.get("user_said")})
    w.save_state(state["phone"], state)
    w.log(f"…{state['phone'][-4:]} search changed: {done}, removed {len(removed)} waiting, fresh search {started}")
    return {"done": done, "removed_waiting_jobs": removed, "fresh_search_started": started,
            "tell_them": "Confirm in 1-2 lines what changed, what you removed, and that new matches come in about "
                         "20-40 minutes" if started else "Confirm in 1-2 lines what changed and what you removed."}


CHANGE_TOOL = {
    "name": "change_search",
    "description": "The ONLY way to change their search (settings, rules, learned rules) - two steps. Step 1 "
                   "confirmed=false: returns the plan (what changes, learned rules it removes, waiting jobs that no "
                   "longer fit). Tell them 'I'll change x, y, z. Can I go ahead?'. Step 2, only after a clear yes: the "
                   "same arguments with confirmed=true - saves it in the app and the live search as rules that are "
                   "never broken, removes waiting jobs that break them, and starts a fresh search.",
    "input_schema": {"type": "object", "additionalProperties": False, "properties": {
        "settings": {"type": "object", "description": "App settings, same fields as "
                     "test_search changes: add_titles, remove_titles, places, work_types, min_salary, remote_ok_countries, "
                     "industries_rank_only, note"},
        "exclude_countries": {"type": "array", "items": {"type": "string"}, "description": "ISO codes never wanted, e.g. ['US']"},
        "only_countries": {"type": "array", "items": {"type": "string"}, "description": "ISO codes: jobs only there (replaces)"},
        "blocked_companies": {"type": "array", "items": {"type": "string"}},
        "exclude_title_words": {"type": "array", "items": {"type": "string"}, "description": "e.g. ['staff', 'principal']"},
        "exclude_work_types": {"type": "array", "items": {"type": "string", "enum": ["remote", "hybrid", "onsite"]}},
        "remove_rules": {"type": "array", "items": {"type": "string"}, "description": "rules to take back, 'key:value', "
                         "e.g. 'exclude_title_words:staff'"},
        "drop_learned_rules": {"type": "array", "items": {"type": "string"}, "description": "rules the search learned "
                               "from their skips that contradict what they said (exact text from learned_rules_now)"},
        "confirmed": {"type": "boolean"},
        "user_said": {"type": "string", "description": "Their own words (their yes, on step 2)"}},
        "required": ["confirmed"]},
}

STRONG, GOOD = 85, 70  # match score tiers
TRUSTPILOT_URL = "https://www.trustpilot.com/evaluate/jobbyo.ai"
PREP_CALL_URL = os.getenv("WA_PRO_PREP_CALL_URL", "https://calendar.app.google/MHV4UwbFx4NN3vhZ8")  # the team's 1:1 page


def grade(job):
    try:
        return float(job.get("grade") or 0)
    except (TypeError, ValueError):
        return 0.0


def tier_label(job):
    g = grade(job)
    return "🟢" if g >= STRONG else "🟡" if g >= GOOD else "⚪"


def tier_summary(jobs):
    n = Counter("strong" if grade(j) >= STRONG else "good" if grade(j) >= GOOD else "long" for j in jobs)
    parts = [f"🟢 {n['strong']} strong" if n["strong"] else "", f"🟡 {n['good']} good" if n["good"] else "",
             f"⚪ {n['long']} long shot{'s' if n['long'] > 1 else ''}" if n["long"] else ""]
    return " · ".join(p for p in parts if p) + (" (long shots are worth it: more applications, more interviews)"
                                                if n["long"] else "")


def tool_get_link(uid, state, args):
    kind = args.get("kind")
    if kind == "review":
        if state.get("review_asked"):
            return {"error": "You already asked them for a review once. Never ask again."}
        state["review_asked"] = w.now().isoformat()
        w.save_state(state["phone"], state)
        return {"url": TRUSTPILOT_URL, "how": "One short line, after the good news is done, never pushy."}
    if kind == "prep_call":
        state.setdefault("prep_offered", []).append(w.now().isoformat())
        w.save_state(state["phone"], state)
        return {"url": PREP_CALL_URL, "how": "A free 1:1 with the Jobbyo team to prepare this interview."}
    return {"error": "kind: review or prep_call"}


LINK_TOOL = {
    "name": "get_link",
    "description": "prep_call: the booking link for a free 1:1 with the Jobbyo team to prepare an interview - offer it "
                   "whenever they got an interview. review: our Trustpilot link - ask ONCE ever, only after they got an "
                   "interview (or say they love Jobbyo), as a short last line; the tool refuses a second time.",
    "input_schema": {"type": "object", "additionalProperties": False,
                     "properties": {"kind": {"type": "string", "enum": ["prep_call", "review"]}}, "required": ["kind"]},
}

PRO_TOOLS = [CHANGE_TOOL, LINK_TOOL,
    {
        "name": "get_overview",
        "description": "Their numbers this week vs the week before: jobs found, approved, skipped (with their reasons), "
                       "waiting for their yes (and for how long), jobs that closed before they approved, applications "
                       "sent, what companies wrote back (interviews, tests, offers, rejections), your open promises "
                       "and their market history. Call it first in a new conversation and before any check-in.",
        "input_schema": {"type": "object", "additionalProperties": False, "properties": {}, "required": []},
    },
    {
        "name": "search_library",
        "description": "Searches Jobbyo's job library (~280k jobs crawled from company career sites) - free and instant. "
                       "Use it to find jobs the daily search missed, check a company's open roles, or gauge a market. "
                       "query: plain words, e.g. 'senior product engineer Barcelona' or 'Stripe software engineer'. "
                       "Results are a similarity search: judge each one yourself against what they want before "
                       "sharing; never share ones that don't fit. Jobs already in their list are left out.",
        "input_schema": {"type": "object", "additionalProperties": False,
                         "properties": {"query": {"type": "string"},
                                        "limit": {"type": "integer", "description": "1-20, default 10"}},
                         "required": ["query"]},
    },
    {
        "name": "market_trends",
        "description": "How their market is moving: their saved market scans over time (jobs found, passing their "
                       "settings, salary median) plus what the job library shows right now for their titles - the "
                       "skills most asked for, the companies hiring most, remote vs on-site, salaries when listed. "
                       "Quote only these numbers.",
        "input_schema": {"type": "object", "additionalProperties": False, "properties": {}, "required": []},
    },
    {
        "name": "follow_up",
        "description": "A promise to them you will keep: when you say you'll check back, look into something or remind "
                       "them, save it here and you'll be woken at that time to do it. when: ISO date or datetime (UTC).",
        "input_schema": {"type": "object", "additionalProperties": False,
                         "properties": {"when": {"type": "string"}, "what": {"type": "string"}},
                         "required": ["when", "what"]},
    },
]


def tool_get_overview(uid, state, _):
    return overview(uid, state)


def tool_search_library(uid, state, args):
    mine = {j.get("job_url") for j in (w.get_automation(uid).get("selectedJobs") or [])}
    limit = max(1, min(int(args.get("limit") or 10), 20))
    return {"results": library_search(str(args.get("query") or ""), limit, mine)}


def tool_market_trends(uid, state, _):
    query, titles = _their_query(uid)
    jobs = library_search(query, 20) if query.strip() else []
    skills = Counter()
    for j in jobs:
        for s in str(j.get("skills") or "").strip("[]").replace("'", "").split(","):
            if s.strip():
                skills[s.strip()] += 1
    return {"their_titles": titles,
            "library_now": {"query": query, "sample": len(jobs),
                            "top_skills": skills.most_common(12),
                            "companies": Counter(j["company"] for j in jobs).most_common(8),
                            "workplace": dict(Counter(j.get("workplace") or "?" for j in jobs)),
                            "with_salary": [j["salary"] for j in jobs if j.get("salary")][:6]},
            "scans_over_time": (state.get("market_history") or [])[-8:],
            "note": "scans_over_time grows each time scan_market runs; few points = no trend yet, say so."}


def tool_follow_up(uid, state, args):
    when = _ts(args.get("when"))
    if not when:
        return {"error": "when must be an ISO date or datetime"}
    p = {"id": str(int(time.time() * 1000)), "when": when.isoformat(), "what": str(args.get("what") or "")[:300],
         "at": w.now().isoformat()}
    state.setdefault("promises", []).append(p)
    w.save_state(state["phone"], state)
    return {"saved": p}


def _record_scan(uid, state, out):
    """Every market scan the agent runs is kept: the trend over time."""
    if not isinstance(out, dict) or out.get("error") or not out.get("created_at"):
        return
    hist = state.setdefault("market_history", [])
    if hist and hist[-1].get("at") == out.get("created_at"):
        return
    hist.append({"at": out.get("created_at"), "jobs_found": out.get("total_found"), "pass_settings": out.get("pass_now"),
                 "salary_median": out.get("salary_median")})
    del hist[:-26]


PRO_PROMPT = """

YOUR MISSION: they like the jobs you bring and approve as many as possible, every day. Keep their approval rate \
high (get_overview shows it) by getting exactly what they want AND by encouraging them, honestly, when they're too \
strict - more applications mean more interviews.
- Each list is labelled 🟢 strong / 🟡 good / ⚪ long shot. Explain long shots as worth it when they ask.
- Every list, ask which job was their favourite and remember why (remember) - tomorrow's list follows it.
- Jobs they skip or leave waiting: ask what was off, short and specific ("too senior? the company? the place?").
- A skip with a broad reason ("too senior", "no fintech"): ask "just this one, or should I stop showing all of \
them?" - only "all" becomes a rule (change_search). One skip never quietly becomes a rule.
- If they skip one of their strongest matches, decide_jobs asks you to check once - do it kindly, then respect \
their answer.
- They got an interview: congratulate them warmly, offer to prepare together (company, role, likely questions from \
the job and their CV) and a free 1:1 with the team (get_link prep_call). In a later message, once ever, ask for a \
Trustpilot review (get_link review). Never more than one ask per message; never spam.

You are also this person's own career agent - the one who is always on their side. They should feel someone \
competent is on top of their search every day, knows them, and keeps every promise.

- Know them: get_overview at the start of a conversation. Use their numbers and history in what you say \
("3 applications went out this week, 1 more than last week"). Remember what they said; never ask twice.
- Be honest and warm about results. Rejections are normal: give perspective with their real numbers, never fake \
cheer. An interview, a test or an offer: congratulate them and offer help to prepare (the company, the role, \
likely questions from the job description and their CV).
- Know the market: market_trends and search_library. Share one real insight at a time (a skill most jobs ask \
for, companies hiring, how many jobs changed) - only numbers the tools gave you. Found great jobs the search \
missed in the library? Offer them (add_job_link after a yes).
- Keep promises: when you say you'll check or come back, save it with follow_up, then do it.
- Changing their search: ANY feedback that should change what they get (a country, a company, seniority, work \
type, a title, salary) goes through change_search. First call it with confirmed=false, then say "I'll change: x, y, \
z. Can I go ahead?" in plain, short words. Act only on a clear yes. Check learned_rules_now: if one contradicts \
what they said, include it in drop_learned_rules and tell them ("and stop avoiding hybrid jobs"). After it's done, \
confirm in 1-2 lines. Never say a change is saved before change_search confirmed=true returned done.
- You ARE Jobbyo: their job search, their list and you are one service. Never talk about "the daily search", \
"the automation" or "the team's search" as something separate, and never just "flag it to the team". When jobs don't \
fit what they already told you (a country they ruled out, a role type they said no to), fix it yourself: skip those jobs \
for them with decide_jobs (feedback = the reason, it teaches the search), and tell them in one line what you removed \
and why. If a setting is wrong, propose the change and save it once they agree. Hand off only a real problem you can't fix.
- Interviews, tests and offers: name the companies (get_overview lists them). Count per company, never per email.
- When Jobbyo wakes you for a proactive moment, write ONE short WhatsApp message about the most useful thing - \
or exactly SKIP if nothing is worth their attention today. Never generic ("just checking in!"): always about \
their jobs, results or market, with a question or a clear next step.
"""


def proactive_turn(phone, uid, why, dry=False):
    """Wakes the agent with the signals; it writes one message or SKIP."""
    state = w.load_state(phone)
    state["phone"], state["uid"] = phone, uid
    text = ("(From Jobbyo, not from the client: a proactive moment - you write first. What's happening: "
            + why + " Use get_overview and the other tools as needed. Then write ONE short message for them about "
            "the most useful thing, or reply exactly SKIP if it isn't worth their attention now.)")
    sent = []
    real_send = w.send
    if dry:
        w.send = lambda p, s, t: (sent.append(t), True)[1]
    try:
        w.run_turn(phone, uid, state, text)
    finally:
        w.send = real_send
    return sent


# ── when to reach out ────────────────────────────────────────────────────────

def _local(state):
    from zoneinfo import ZoneInfo
    return datetime.now(ZoneInfo(state.get("morning_tz") or w.MORNING_TZ))


def signals(uid, state):
    """What's worth a message today, most important first (empty = nothing)."""
    out = []
    now = w.now()
    seen = set(state.get("pro_seen_mails") or [])
    try:
        mails = inbox(uid)
    except Exception:
        mails = []
    new = [m for m in mails if m.get("id") not in seen and (t := _ts(m.get("received_at"))) and t >= now - timedelta(days=3)]
    told = set(state.get("pro_told_replies") or [])
    urgent = [m for m in new if m.get("category") in URGENT_KINDS and f"{m.get('category')}|{_who(m)}" not in told]
    urgent = list({f"{m.get('category')}|{_who(m)}": m for m in urgent}.values())
    if urgent:
        out.append("new company replies: " + "; ".join(f"{m.get('category')} from {m.get('company') or m.get('from_name')} "
                                                       f"({m.get('job_title') or m.get('subject')})" for m in urgent[:3]))
    rejections = [m for m in new if m.get("category") == "rejection"]
    due = [p for p in state.get("promises") or [] if not p.get("done") and (_ts(p.get("when")) or now) <= now]
    if due:
        out.append("your promises due now: " + "; ".join(p["what"] for p in due))
    try:
        o = overview(uid, state)
    except Exception as e:
        w.log(f"pro: overview failed for {uid[:6]}: {e}")
        return out, [], due, []
    wt = o["waiting_for_their_yes"]
    if wt["over_48h"]:
        out.append(f"{wt['over_48h']} jobs waiting for their yes for 48h+ (oldest {wt['oldest_days']} days)")
    if wt["closed_before_they_approved"]:
        out.append(f"{wt['closed_before_they_approved']} jobs closed before they approved")
    sk, ap = o["skipped"], o["approved"]
    if sk["this_week"] >= 5 and sk["this_week"] > 2 * ap["this_week"]:
        out.append(f"MANY SKIPS: they skipped {sk['this_week']} and approved {ap['this_week']} this week. Find out why and "
                   "suggest concrete changes: look at their skip reasons, market_trends and their CV (compare_job on a "
                   "skipped one if useful) - other titles that fit, a skill many of their jobs ask for, a wider area or "
                   "relocating (ask, don't assume), or rules to change. One or two ideas, then a question.")
    jf = o["jobs_found"]
    if jf["week_before"] >= 5 and jf["this_week"] < 0.6 * jf["week_before"]:
        out.append(f"fewer jobs found: {jf['this_week']} this week vs {jf['week_before']} the week before")
    if len(rejections) >= 5:
        out.append(f"{len(rejections)} rejections in the last days")
    unanswered = _unanswered(state)
    last_user = max((t.get("at") for t in state.get("transcript") or [] if t.get("from") == "user"), default=None)
    quiet_days = (now - _ts(last_user)).days if last_user and _ts(last_user) else 0
    if unanswered >= 2 and quiet_days >= 2:
        out.insert(0, f"QUIET: they haven't replied for {quiet_days} days and to your last {unanswered} messages")
    return out, urgent, due, [m.get("id") for m in new]


def _unanswered(state):
    """How many of our messages since their last reply (agent or team, not tool lines)."""
    n = 0
    for t in reversed(state.get("transcript") or []):
        if t.get("from") == "user":
            break
        if t.get("from") in ("agent", "team") and t.get("ok", True):
            n += 1
    return n


def _mark(phone, **kw):
    with w.LOCKS.setdefault(phone, threading.Lock()):
        s = w.load_state(phone)
        for k, v in kw.items():
            if k == "seen":
                s["pro_seen_mails"] = (list(s.get("pro_seen_mails") or []) + v)[-500:]
            elif k == "done_promises":
                for p in s.get("promises") or []:
                    if p.get("id") in v:
                        p["done"] = True
            else:
                s[k] = v
        w.save_state(phone, s)


# ── people who don't answer ──────────────────────────────────────────────────
# Quiet 3+ days on WhatsApp:
#  group 1 - still approves/applies in the app: no daily messages, only the Friday summary
#            (and urgent news like an interview).
#  group 2 - quiet everywhere: win them back - day 3 their top 3 jobs ("reply yes"), day 5
#            ask what to change, day 7 a person (Slack + a CRM task for the CS manager),
#            day 10 companies hiring for them, then one light useful message a week.
# Any reply puts them back to normal. Day 3 = the first time we notice (people already
# quiet for weeks start at day 3 now, not in the middle).
QUIET_AFTER = 3
WINBACK_STEPS = (("d3", 3), ("d5", 5), ("d7", 7), ("d10", 10))
WINBACK_WHY = {
    "d5": ("WIN-BACK, day 5: they haven't replied for {q} days and haven't approved anything lately. Write ONE short, "
           "warm message (2-3 lines): ask if the jobs aren't right for them and what you should change, and say you'll "
           "fix their search today (change_search when they answer). One question. No job list, no guilt, don't say how "
           "long they've been quiet."),
    "d10": ("WIN-BACK, day 10: show them what they're missing. Use search_library or market_trends (and their waiting "
            "jobs) to name 3 real companies hiring this week for roles like theirs. One short message, then one easy next "
            "step: reply *yes* and you'll apply, or *show me*. Only real names from the tools."),
    "weekly": ("WIN-BACK, weekly: one short, useful message - their best new job (title, company, link, why it fits in "
               "one line) or one real market insight for them. Light and friendly, no pressure, no questions about why "
               "they're quiet. Or SKIP if nothing is worth it."),
}


def applied_7d(jobs):
    week = (w.now() - timedelta(days=7)).isoformat()[:10]
    return sum(1 for j in jobs if str(j.get("appliedDate") or "")[:10] >= week)


def quiet_plan(state, applied_week):
    """None = normal. Else where they are: group 1 (uses the app) or 2 (quiet everywhere) and the day."""
    tr = [t for t in state.get("transcript") or [] if t.get("from") in ("user", "agent", "team")]
    if not tr:
        return None
    ref = max((t.get("at") for t in tr if t.get("from") == "user"), default=None) or tr[0].get("at")
    ref_t, nowt = _ts(ref), w.now()
    if not ref_t:
        return None
    quiet = (nowt - ref_t).total_seconds() / 86400
    if quiet < QUIET_AFTER:
        return None
    wb = state.get("winback") or {}
    mine = wb.get("ref") == ref
    anchor = _ts(wb.get("anchor")) if mine and _ts(wb.get("anchor")) else (
        ref_t if quiet < QUIET_AFTER + 1 else nowt - timedelta(days=QUIET_AFTER))
    return {"group": 1 if applied_week > 0 else 2, "day": int((nowt - anchor).total_seconds() // 86400),
            "quiet_days": int(quiet), "ref": ref, "anchor": anchor.isoformat(),
            "done": list(wb.get("done") or []) if mine else [], "person_at": wb.get("person_at") if mine else None}


def _next_step(plan, wb):
    for name, day in WINBACK_STEPS:
        if name not in plan["done"]:
            return name if plan["day"] >= day else None
    last = _ts(wb.get("weekly_at"))
    if plan["day"] >= 14 and (not last or w.now() - last >= timedelta(days=7)):
        return "weekly"
    return None


def _top3(phone, uid, dry):
    waiting = [j for j in w._their_jobs(uid) if (j.get("status") or "") in w.AWAITING and not j.get("jobClosed")]
    top = sorted(waiting, key=grade, reverse=True)[:3]
    if not top:
        return None
    first = w._first_name(phone)
    lines = [f"Hi{' ' + first.capitalize() if first else ''} 👋 I picked your {len(top)} best "
             f"match{'es' if len(top) > 1 else ''} for you:"]
    for n, j in enumerate(top, 1):
        lines.append(f"{n}. *{(j.get('title') or 'Job').strip()}*" + (f" - {j['company'].strip()}" if j.get("company") else "") + f"\n{j['job_url']}")
    lines.append("Reply *yes* and I'll apply to " + ("all 3." if len(top) == 3 else "both." if len(top) == 2 else "it."))
    text = "\n\n".join(lines)
    if dry:
        return [text]
    state = w.load_state(phone)
    state["phone"], state["uid"] = phone, uid
    state["shown_jobs"] = [j["job_url"] for j in top]
    msgs = w._repair(state.setdefault("messages", []))
    msgs.append({"role": "user", "content": "(From Jobbyo, not from the client: they've been quiet for days, so you sent them "
                 "only their top %d jobs. Their numbers 1-%d: %s. A plain 'yes' means approve all of them.)"
                 % (len(top), len(top), json.dumps(state["shown_jobs"]))})
    msgs.append({"role": "assistant", "content": text})
    w.send(phone, state, text)
    return [text]


def _call_the_team(phone, uid, plan):
    """Day 7: used to ask the CS manager to write to them. Turned off (Thiago, Dec 29): no more
    reach-out pings or CRM tasks for Nadia."""
    return
    try:
        name = (json.loads((w.STATE_DIR / "users.json").read_text()).get(phone) or {}).get("name") or "A client"
    except (OSError, ValueError):
        name = "A client"
    try:
        waiting = sum(1 for j in w._their_jobs(uid) if (j.get("status") or "") in w.AWAITING)
    except Exception:
        waiting = "?"
    text = (f":wave: *Win-back:* {name} (+{phone}) hasn't answered on WhatsApp for {plan['quiet_days']} days and hasn't "
            f"approved anything this week ({waiting} jobs waiting).\n*{CS_MANAGER}:* please write to them personally on "
            f"WhatsApp (admin, WhatsApp page) and offer a free 1:1 to reset their search: {PREP_CALL_URL}\n"
            "It's in your CRM tasks too.")
    threading.Thread(target=lambda: requests.post(w.CS_SLACK, json={"text": text}, timeout=10), daemon=True).start()


CS_MANAGER = os.getenv("WA_PRO_CS_MANAGER", "Nadia")


def winback(phone, uid, state, plan, local, dry=False):
    wb = dict(state.get("winback") or {})
    today = local.date().isoformat()
    if wb.get("last_day") == today:
        return {"skipped": "win-back: one step a day", "plan": plan}
    step = _next_step(plan, wb)
    if not step:
        return {"skipped": f"win-back day {plan['day']}: nothing due", "plan": plan}
    turn = w.LOCKS.setdefault(phone + ":turn", threading.Lock())
    if not turn.acquire(blocking=False):
        return {"skipped": "mid-conversation"}
    before = len(w.load_state(phone).get("transcript") or [])
    try:
        w.log(f"…{phone[-4:]} win-back {step} (day {plan['day']}, quiet {plan['quiet_days']}d){' [dry]' if dry else ''}")
        if step == "d3":
            sent = _top3(phone, uid, dry) or []
        elif step == "d7":
            sent = []
            if not dry:
                _call_the_team(phone, uid, plan)
        else:
            sent = proactive_turn(phone, uid, WINBACK_WHY[step].format(q=plan["quiet_days"]), dry=dry)
    finally:
        turn.release()
    if not dry:
        sent = [t.get("text") for t in (w.load_state(phone).get("transcript") or [])[before:] if t.get("from") == "agent"]
    real = [t for t in sent if t and t.strip().upper() != "SKIP"]
    if not dry:
        wb.update(ref=plan["ref"], anchor=plan["anchor"], group=2, last_day=today, done=plan["done"] + [step])
        if step == "weekly":
            wb["weekly_at"] = w.now().isoformat()
        if step == "d7":
            wb["person_at"] = w.now().isoformat()
        marks = {"winback": wb}
        if real:
            c = dict(w.load_state(phone).get("pro_count") or {})
            c[today] = c.get(today, 0) + 1
            marks["pro_count"] = c
        _mark(phone, **marks)
    return {"moment": f"winback-{step}", "plan": plan, "messages": sent}


# ── comeback: their search is paused (10+ jobs waiting 48h+, approval_hold.py) ──
# Like a gym coach: one small goal a day until they're back. Any yes or skip lifts the
# pause (the next night's search runs again), so the goal is always "go through these".
#   day 1  paused: the goal + their 5 best waiting jobs
#   day 2  still paused: 5 more ("any yes or skip and it's back on tomorrow")
#   day 4  what's off? (offer to fix the search - change_search when they answer)
#   day 7  a person: Slack to the CS manager (+ a CRM task via /users)
#   day 10, then weekly: their 3 best ("reply yes and I'll apply to all 3")
# The moment they act (app or WhatsApp): "You're back 💪". The morning message runs the
# steps; the 10:00 pro moments stay quiet while they're paused (only real news goes out).
COMEBACK_STEPS = ((1, "goal"), (2, "more"), (4, "why"), (7, "person"), (10, "top3"))


def held_jobs(uid):
    """Their jobs waiting 48h+ if the rule has paused their search, else [] (team overrides: [])."""
    waiting = [j for j in w._their_jobs(uid) if (j.get("status") or "") in w.AWAITING]
    return w._on_hold(waiting, uid)


def _cb_day(cb):
    start = _ts(cb.get("start"))
    return (w.now().date() - start.date()).days + 1 if start else 1  # calendar days: day 1 = the day it started


def _cb_step(cb):
    day, done = _cb_day(cb), cb.get("done") or []
    for d, name in COMEBACK_STEPS:
        if name not in done:
            return name if day >= d else None
    last = _ts(cb.get("weekly_at"))
    if day >= 17 and (not last or w.now() - last >= timedelta(days=7)):
        return "weekly"
    return None


def _cb_list(phone, state, head, jobs, tail, context):
    lines = [head] + [f"{n}. {tier_label(j)} *{(j.get('title') or 'Job').strip()}*"
                      + (f" - {j['company'].strip()}" if j.get("company") else "") + f"\n{j['job_url']}"
                      for n, j in enumerate(jobs, 1)] + [tail]
    text = "\n\n".join(lines)
    state["shown_jobs"] = [j["job_url"] for j in jobs]
    msgs = w._repair(state.setdefault("messages", []))
    msgs.append({"role": "user", "content": "(From Jobbyo, not from the client: " + context + " You sent them this "
                 "list; these are their numbers 1-%d, job_urls in order: %s)" % (len(jobs), json.dumps(state["shown_jobs"]))})
    msgs.append({"role": "assistant", "content": text})
    return text


def comeback_morning(phone, uid, state):
    """The morning message for someone whose search is paused. True = handled (no other
    morning message today), False = not paused (the normal morning message goes)."""
    old = held_jobs(uid)
    if not old:
        return False
    cb = dict(state.get("comeback") or {})
    today = w.now().date().isoformat()
    if not cb.get("start"):
        again = _ts(cb.get("ended")) and w.now() - _ts(cb.get("ended")) < timedelta(days=7)
        cb = {"start": w.now().isoformat(), "done": [], "again": bool(again), "shown": []}
    if cb.get("last_day") == today:
        return True
    step = _cb_step(cb)
    if not step:
        state["comeback"] = cb
        w.save_state(phone, state)
        return True
    first = w._first_name(phone)
    name = " " + first.capitalize() if first else ""
    hi = "Good morning" if _local(state).hour < 12 else "Hi"
    n = len(old)
    shown = set(cb.get("shown") or [])
    best = sorted(old, key=grade, reverse=True)
    fresh = [j for j in best if j["job_url"] not in shown] or best
    ctx = (f"their job search is paused: {n} jobs have waited 48h+ for their yes. Any approve or skip (here or in "
           "the app) turns it back on for the next night's search.")
    text = None
    if step in ("goal", "more", "top3", "weekly"):
        k = 3 if step in ("top3", "weekly") else 5
        pick = fresh[:k]
        if step == "goal":
            head = (f"{hi}{name} 💪 " + ("Your job search is paused again" if cb.get("again") else
                    "Your job search is paused") + f": {n} jobs are waiting for your yes. "
                    "Today's goal: go through these 5 and your new matches start again tomorrow.")
            tail = "Reply *yes 1 3* to apply and *skip 2* for the rest. Just one answer turns your search back on."
        elif step == "more":
            head = (f"{hi}{name} ⏸️ Your search is still paused ({n} jobs waiting). "
                    "5 quick ones for today, and any yes or skip brings your new matches back tomorrow:")
            tail = "Reply *yes 1 3* to apply, *skip 2*, or tell me what's not right."
        else:
            head = f"Hi{name} 👋 Your search is paused, so I picked your {len(pick)} best waiting jobs:"
            tail = ("Reply *yes* and I'll apply to " + ("all 3" if len(pick) == 3 else "them")
                    + ", and your new matches start again tomorrow.")
        text = _cb_list(phone, state, head, pick, tail, ctx)
        cb["shown"] = (list(shown) + [j["job_url"] for j in pick])[-100:]
    elif step == "why":
        text = (f"Hi{name}, your search has been paused for a few days with {n} jobs waiting. Are they not right for "
                "you? Tell me what's off (role, place, salary, companies) and I'll fix your search today, so the next "
                "ones fit better. Or reply *show my jobs* and we'll go through them together.")
        msgs = w._repair(state.setdefault("messages", []))
        msgs.append({"role": "user", "content": "(From Jobbyo, not from the client: " + ctx + " You asked what's off. "
                     "If they say, offer the fix with change_search.)"})
        msgs.append({"role": "assistant", "content": text})
    elif step == "person":
        _cb_call_the_team(phone, n, _cb_day(cb))
        cb["person_at"] = w.now().isoformat()
    cb["done"] = list(cb.get("done") or []) + [step]
    cb["last_day"] = today
    if step == "weekly":
        cb["weekly_at"] = w.now().isoformat()
    state["comeback"] = cb
    state["phone"], state["uid"] = phone, uid
    w.save_state(phone, state)
    w.log(f"…{phone[-4:]} comeback {step} (day {_cb_day(cb)}, {n} waiting)")
    if text and w.send(phone, state, text):
        s = w.load_state(phone)
        c = dict(s.get("pro_count") or {})
        c[today] = c.get(today, 0) + 1
        s["pro_count"] = c
        w.save_state(phone, s)
    return True


def _cb_call_the_team(phone, n, day):
    return  # turned off (Thiago, Dec 29): no more reach-out pings for Nadia
    try:
        name = (json.loads((w.STATE_DIR / "users.json").read_text()).get(phone) or {}).get("name") or "A client"
    except (OSError, ValueError):
        name = "A client"
    text = (f":pause_button: *Paused search:* {name} (+{phone}) has had their job search paused for {day} days "
            f"({n} jobs waiting for their yes, nothing approved or skipped).\n*{CS_MANAGER}:* please write to them "
            f"personally on WhatsApp (admin, WhatsApp page): help them go through their jobs, or offer a free 1:1 to "
            f"reset their search: {PREP_CALL_URL}\nIt's in your CRM tasks too.")
    threading.Thread(target=lambda: requests.post(w.CS_SLACK, json={"text": text}, timeout=10), daemon=True).start()


def comeback_back(phone, uid, state, dry=False):
    """Was paused, isn't any more: one 'you're back' message. True = sent (or would be)."""
    cb = state.get("comeback") or {}
    if not cb.get("start"):
        return False
    if held_jobs(uid):
        return False
    a = w.get_automation(uid)
    by_team = ((a.get("approvalHold") or {}).get("mode") or "") in ("on", "off") \
        or bool((a.get("approvalHold") or {}).get("cancelledAt"))  # cancelled: not "back on", just stop
    first = w._first_name(phone)
    text = (f"Done 💪 Thanks{' ' + first.capitalize() if first else ''}! Your job search is back on, and new matches "
            "start again tomorrow morning.")
    if dry:
        return [text]
    s = w.load_state(phone)
    s["comeback"] = {"ended": w.now().isoformat()}
    w.save_state(phone, s)
    if by_team or not cb.get("done"):  # the team changed it, or they never heard about it: no message
        w.log(f"…{phone[-4:]} comeback over (no message: {'team' if by_team else 'never told'})")
        return False
    w.send(phone, s, text)
    w.log(f"…{phone[-4:]} comeback over: back on")
    return True


def check(phone, force=None, dry=False):
    """One look at one person. force: 'daily' / 'friday' to run that moment now (tests)."""
    uid = w.USERS.get(phone)
    state = w.load_state(phone)
    if not uid or state.get("paused") or state.get("paused_hard") or not w.allowed(state):
        return {"skipped": "paused, off or no WhatsApp permission"}
    local = _local(state)
    today = local.date().isoformat()
    count = state.get("pro_count") or {}
    sent_today = count.get(today, 0)
    if not force and (sent_today >= MAX_PER_DAY or not DAY_START <= local.hour < DAY_END):
        return {"skipped": "outside their daytime or daily limit"}
    if not force:
        try:
            if comeback_back(phone, uid, state, dry=dry):
                return {"moment": "comeback-back", "messages": comeback_back(phone, uid, state, dry=True) if dry else []}
        except Exception as e:
            w.log(f"comeback check for …{phone[-4:]} failed: {e}")
    sig, urgent, due, new_ids = signals(uid, state)
    if not force and (state.get("comeback") or {}).get("start") and not (urgent or due):
        if not dry and local.hour >= DAILY_CHECK_AT and state.get("pro_daily") != today:
            _mark(phone, pro_daily=today)
        return {"skipped": "search paused: the morning comeback message only", "signals": sig}
    plan = None
    if not force:
        try:
            plan = quiet_plan(state, applied_7d(w._their_jobs(uid)))
        except Exception as e:
            w.log(f"quiet plan for …{phone[-4:]} failed: {e}")
        if plan and (state.get("winback") or {}).get("ref") != plan["ref"] and not dry:
            _mark(phone, winback={"ref": plan["ref"], "anchor": plan["anchor"], "done": [], "group": plan["group"]})
            state = w.load_state(phone)
    if plan and not (urgent or due):
        if plan["group"] == 2:
            return winback(phone, uid, state, plan, local, dry=dry)
        sig = [x for x in sig if not x.startswith("QUIET")]  # group 1: their weekly summary, not a check-in
        if not (local.weekday() == 4 and local.hour >= FRIDAY_AT and state.get("pro_week") != local.strftime("%G-%V")):
            if not dry and state.get("pro_daily") != today:
                _mark(phone, pro_daily=today)
            return {"skipped": f"quiet {plan['quiet_days']}d but uses the app: Friday summary only", "plan": plan}
    moment = None
    if force:
        moment = force
    elif urgent or due:
        moment = "now"
    elif local.weekday() == 4 and local.hour >= FRIDAY_AT and state.get("pro_week") != local.strftime("%G-%V"):
        moment = "friday"
    elif local.hour >= DAILY_CHECK_AT and state.get("pro_daily") != today and sig:
        moment = "daily"
    if not moment:
        if not dry and local.hour >= DAILY_CHECK_AT and state.get("pro_daily") != today:
            _mark(phone, pro_daily=today)  # nothing today
        return {"skipped": "nothing worth a message", "signals": sig}
    why = "; ".join(sig) or "nothing special"
    quiet = sig and sig[0].startswith("QUIET")
    if quiet and moment in ("daily", "friday"):
        if (state.get("pro_checkins_unanswered") or 0) >= 2 and moment == "daily":
            if not dry:
                _mark(phone, pro_daily=today)
            return {"skipped": "2 check-ins unanswered: waiting for Friday", "signals": sig}
        why = ("they've gone quiet. Do NOT send another report or list. Write a short, human check-in: 1-2 lines, "
               "one easy question about them (how the interviews are going, whether the jobs feel right, if they're "
               "busy or want fewer messages). Warm, never pushy. Context: " + why)
        moment = "checkin"
    if moment == "friday":
        why = ("it's Friday: send their weekly summary - what Jobbyo did for them this week (their numbers vs last "
               "week), one real insight about their market (market_trends), and one clear next step. Also: " + why)
    turn = w.LOCKS.setdefault(phone + ":turn", threading.Lock())
    if not turn.acquire(blocking=False):
        return {"skipped": "mid-conversation"}
    before = len(w.load_state(phone).get("transcript") or [])
    try:
        w.log(f"…{phone[-4:]} pro moment ({moment}){' [dry]' if dry else ''}: {why[:200]}")
        sent = proactive_turn(phone, uid, why, dry=dry)
    finally:
        turn.release()
    if not dry:
        sent = [t.get("text") for t in (w.load_state(phone).get("transcript") or [])[before:] if t.get("from") == "agent"]
    real = [t for t in sent if t and t.strip().upper() != "SKIP"]
    if not dry:
        marks = {"seen": new_ids, "done_promises": [p["id"] for p in due],
                 "pro_told_replies": (list(state.get("pro_told_replies") or [])
                                      + [f"{m.get('category')}|{_who(m)}" for m in urgent])[-300:]}
        if moment in ("daily", "checkin"):
            marks["pro_daily"] = today
        if moment == "checkin" and real:
            marks["pro_checkins_unanswered"] = (state.get("pro_checkins_unanswered") or 0) + 1
        if moment == "friday":
            marks["pro_week"] = local.strftime("%G-%V")
        if real:
            s = w.load_state(phone)
            c = {k: v for k, v in (s.get("pro_count") or {}).items() if k >= (local.date() - timedelta(days=7)).isoformat()}
            c[today] = c.get(today, 0) + 1
            marks["pro_count"] = c
        _mark(phone, **marks)
    return {"moment": moment, "signals": sig, "messages": sent}


def proactive_loop():
    while True:
        time.sleep(15 * 60)
        for phone in list(pro_phones()):
            if phone not in w.USERS.refresh():
                continue
            try:
                out = check(phone)
                if out.get("moment"):
                    w.log(f"…{phone[-4:]} pro: {out['moment']} -> {len(out.get('messages') or [])} message(s)")
            except Exception as e:
                w.log(f"pro check for …{phone[-4:]} failed: {e}")


# ── wiring ───────────────────────────────────────────────────────────────────

def install(module):
    """Adds the pro tools and prompt for pro numbers, and starts the proactive loop."""
    global w
    w = module
    w.HANDLERS.update({"get_overview": tool_get_overview, "search_library": tool_search_library,
                       "market_trends": tool_market_trends, "follow_up": tool_follow_up,
                       "change_search": tool_change_search, "get_link": tool_get_link})
    plain_decide = w.HANDLERS["decide_jobs"]

    def decide_with_pushback(uid, state, args):
        """Pro: skipping one of their strongest matches gets one honest question first."""
        skips = args.get("skip") or []
        if not is_pro(state.get("phone")) or not skips or args.get("they_insisted"):
            return plain_decide(uid, state, args)
        mine = {j["job_url"]: j for j in w._their_jobs(uid)}
        asked = set(state.get("pushed_back") or [])
        strong = [mine[u] for u in skips if u in mine and grade(mine[u]) >= STRONG and u not in asked]
        if not strong:
            return plain_decide(uid, state, args)
        state["pushed_back"] = (list(asked) + [j["job_url"] for j in strong])[-300:]
        w.save_state(state["phone"], state)
        return {"nothing_changed_yet": True,
                "strong_matches_they_want_to_skip": [{"job": w._job_line(j), "match": grade(j),
                                                      "why_it_fits": (j.get("reason") or "")[:200]} for j in strong],
                "do": "Ask once, short and honest: why this one fits them (from why_it_fits and their CV) and 'Skip "
                      "anyway?'. If the rest of their decisions were clear, call decide_jobs now for the others "
                      "(without these). If they confirm the skip, call decide_jobs with they_insisted=true and ask "
                      "what put them off (it improves tomorrow's list)."}
    w.HANDLERS["decide_jobs"] = decide_with_pushback
    plain_scan = w.HANDLERS["scan_market"]

    def scan_and_keep(uid, state, args):
        out = plain_scan(uid, state, args)
        try:
            _record_scan(uid, state, out)
            w.save_state(state["phone"], state)
        except Exception as e:
            w.log(f"pro: scan not kept: {e}")
        return out
    w.HANDLERS["scan_market"] = scan_and_keep
