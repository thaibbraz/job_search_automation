"""Search doctor: map one user's job market and say what would get them more jobs.

    python market_scan.py --uid UID [--budget 0.6]

One broad Hiring Cafe scan (their titles, related titles, their country, remote
anywhere). Nothing is saved to the user: every job is only counted against their
rules, as they are and with each rule loosened, so the admin sees which change
grows their pool the most. Writes run_logs/market_scans/<uid>.json.
"""

import argparse
import json
import os
import re
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import requests

import fit_ranker
import feedback_learning
import send_jobbyo as sj

OUT_DIR = Path(__file__).parent / "run_logs" / "market_scans"
EUROPE = "ES,PT,FR,DE,NL,BE,IE,IT,AT,PL,SE,DK,FI,CZ,GB,CH,NO,LU,EE,LT,LV,RO,GR,HU,SK,SI,HR,BG".split(",")
NORTH_AMERICA = ["US", "CA"]
LANGUAGES = ["Spanish", "German", "French", "Italian", "Portuguese", "Dutch", "Polish", "Japanese", "Mandarin",
             "Chinese", "Arabic", "Swedish", "Danish", "Norwegian", "Finnish", "Catalan", "Czech", "Hungarian",
             "Romanian", "Greek", "Turkish", "Korean", "Russian", "Hebrew", "English"]
_LANG = "|".join(LANGUAGES)
_LANG_NEED = re.compile(
    rf"\b(?:fluen\w*|native|proficien\w*|business[- ]level|professional[- ]working|written and spoken|spoken and written|"
    rf"C1|C2|bilingual|excellent|strong)\b[^.\n]{{0,50}}?\b({_LANG})\b|\b({_LANG})\b[^.\n]{{0,30}}?\b(?:fluen\w*|native|"
    rf"proficien\w*|required|is a must|C1|C2|speaker)\b", re.I)


def log(msg):
    print(msg, flush=True)


SPENT = 0.0


def hc_fetch(keyword, country=None, remote=False, max_items=40):
    """Raw Hiring Cafe items for one title (paid per result)."""
    global SPENT
    if country:
        body = {"startUrls": [{"url": sj._hc_search_url(keyword, country)}], "maxItems": max_items}
    else:
        body = {"keyword": keyword, "workplaceType": "Remote" if remote else "Any", "maxItems": max_items}
    where = country[0] if country else ("remote, anywhere" if remote else "anywhere")
    for attempt in (1, 2):
        try:
            r = requests.post(f"https://api.apify.com/v2/acts/{sj.APIFY_HIRING_CAFE_ACTOR_ID}/run-sync-get-dataset-items",
                              params={"token": sj.APIFY_API_TOKEN}, json=body, timeout=300)
            if r.status_code >= 400:
                log(f"  Hiring Cafe error {r.status_code} for {keyword!r}")
                return []
            items = r.json() if isinstance(r.json(), list) else []
            SPENT += len(items) * sj.COST_PER_HC_RESULT
            log(f"  {keyword!r} in {where}: {len(items)} jobs")
            return items
        except Exception as e:
            log(f"  Hiring Cafe {'slow, retrying' if attempt == 1 else 'failed'} for {keyword!r}: {type(e).__name__}")
    return []


def fetch_all(calls, budget):
    """All the scan's calls at once (each takes 1-3 minutes), within budget."""
    from concurrent.futures import ThreadPoolExecutor
    planned, reserved = [], 0.0
    for c in calls:
        cost = c["max_items"] * sj.COST_PER_HC_RESULT
        if reserved + cost > budget:
            log(f"  budget: skipping {c['keyword']!r}")
            continue
        reserved += cost
        planned.append(c)
    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = [(c, pool.submit(hc_fetch, c["keyword"], c.get("country"), c.get("remote", False), c["max_items"])) for c in planned]
        return [(c, f.result()) for c, f in futures]


def related_titles(own, cv_text, n=6):
    """Adjacent titles with more openings that their CV fits (one cheap AI call)."""
    if not sj.client or not own:
        return []
    prompt = (
        "A job seeker searches for these titles: " + "; ".join(own[:8]) + ".\n"
        "Their CV, shortened:\n" + (cv_text or "")[:3000] + "\n\n"
        f"Suggest {n} other job titles they are qualified for today that companies post often "
        "(adjacent roles, common synonyms, one step broader). Not the same titles reworded, not more senior "
        "than their experience. Reply as JSON: {\"titles\": [\"...\"]}"
    )
    try:
        resp = sj.client.chat.completions.create(model="gpt-4.1-mini", response_format={"type": "json_object"},
                                                 messages=[{"role": "user", "content": prompt}], temperature=0.3)
        titles = json.loads(resp.choices[0].message.content).get("titles") or []
    except Exception as e:
        log(f"Related titles failed: {e}")
        return []
    have = {t.lower() for t in own}
    return [t.strip() for t in titles if isinstance(t, str) and t.strip() and t.strip().lower() not in have][:n]


def languages_asked(job):
    text = job.get("description") or ""
    found = set()
    for m in _LANG_NEED.finditer(text):
        lang = (m.group(1) or m.group(2) or "").title()
        if lang and lang != "English":
            found.add("Chinese" if lang == "Mandarin" else lang)
    return found


def rule_check(job, cand, *, industries_hard=True, remote_ok=()):
    old_ind, old_remote = fit_ranker.INDUSTRY_IS_HARD, fit_ranker.REMOTE_OK_COUNTRIES
    fit_ranker.INDUSTRY_IS_HARD = industries_hard and old_ind
    fit_ranker.REMOTE_OK_COUNTRIES = set(old_remote) | set(remote_ok)
    try:
        return fit_ranker.hard_reject_reason(job, cand)
    finally:
        fit_ranker.INDUSTRY_IS_HARD, fit_ranker.REMOTE_OK_COUNTRIES = old_ind, old_remote


def reason_group(reason):
    r = reason or ""
    if r.startswith("remote only"):
        return "Remote, but only hires elsewhere"
    if r.startswith("job in"):
        return "In another country"
    if r.startswith("job not in"):
        return "Another city in their country"
    if r.startswith("user wants remote"):
        return "Remote only"
    if r.startswith("company not in"):
        return "Industry"
    if r.startswith(("needs", )) or "role, user has" in r:
        return "Experience"
    if r.startswith("salary"):
        return "Salary"
    if "sponsorship" in r:
        return "Visa"
    if r.startswith(("company blocked", "already")):
        return "Company limits"
    return "Other"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--uid", required=True)
    ap.add_argument("--budget", type=float, default=0.6)
    args = ap.parse_args()
    uid, budget = args.uid, max(0.1, min(args.budget, 3.0))

    automation = sj.get_user_automation(uid) or {}
    user_profile = sj.get_user_profile(uid) or {}
    prefs = sj.extract_job_preferences(automation)
    cv_text = sj.cv_to_text(user_profile)
    home = sj.user_country(automation)
    cand = fit_ranker.candidate_profile(user_profile, prefs, home)
    learned = feedback_learning.load_notes(uid) if hasattr(feedback_learning, "load_notes") else {}
    cand.update({
        "blocked_companies": feedback_learning.blocked_companies(prefs, learned),
        "company_counts": {}, "company_cap": 99,
        "salary_floor": feedback_learning.min_salary_usd(prefs, learned),
    })
    loc = prefs.get("location") or {}
    places_given = loc.get("places") or []
    country = sj._hc_country(places_given, automation)
    in_europe = bool(country and country[1] in EUROPE)
    wider_remote = EUROPE if in_europe else NORTH_AMERICA

    own = sj.extract_automation_job_titles(automation, limit=8)[:4]
    log(f"Search doctor for {user_profile.get('email') or uid}")
    log(f"Their titles: {own}  ·  places: {places_given}  ·  types: {loc.get('type')}  ·  industries: {cand['industries']}")
    related = related_titles(own, cv_text)
    log(f"Related titles to test: {related}")

    jobs, seen = [], set()

    def add(items, query, kind):
        for raw in items:
            job = sj._parse_hiring_cafe_job(raw)
            if not job:
                continue
            key = sj.normalize_url(job["job_url"]) or job["job_url"]
            if key in seen:
                continue
            seen.add(key)
            job["_query"], job["_kind"] = query, kind
            jobs.append(job)

    log("\nScanning Hiring Cafe (all titles at once, 2-5 minutes)...")
    calls = ([{"keyword": t, "country": country, "max_items": 40, "kind": "own"} for t in own]
             + [{"keyword": t, "remote": True, "max_items": 30, "kind": "remote_wide"} for t in own[:3]]
             + [{"keyword": t, "country": country, "max_items": 30, "kind": "related"} for t in related])
    for c, items in fetch_all(calls, budget):
        add(items, c["keyword"], c["kind"])
    log(f"Scan done: {len(jobs)} different jobs, spent ${SPENT:.2f}")

    # Every job against their rules: as they are, and with each rule loosened.
    scen = {
        "now": dict(),
        "industries_rank_only": dict(industries_hard=False),
        "remote_wider": dict(remote_ok=wider_remote),
        "both": dict(industries_hard=False, remote_ok=wider_remote),
    }
    passed = {k: 0 for k in scen}
    passed_own = {k: 0 for k in scen}
    reasons = Counter()
    by_title = {}
    types, countries, companies, langs, seniority = Counter(), Counter(), Counter(), Counter(), Counter()
    salary = []
    samples = []
    for job in jobs:
        f = fit_ranker.job_facts(job)
        types[(f["type"] or "unknown").replace("on-site", "onsite")] += 1
        for c in f["countries"] or ["?"]:
            countries[c] += 1
        companies[job.get("company") or "?"] += 1
        if f["seniority"]:
            seniority[f["seniority"]] += 1
        if f["salary_max"]:
            salary.append(int(f["salary_max"]))
        for lang in languages_asked(job):
            langs[lang] += 1
        row = by_title.setdefault(job["_query"], {"title": job["_query"], "kind": job["_kind"] if job["_kind"] != "remote_wide" else "own", "found": 0, "pass": 0})
        row["found"] += 1
        ok_now = None
        for name, kw in scen.items():
            reason = rule_check(job, cand, **kw)
            if not reason:
                passed[name] += 1
                if job["_kind"] != "related":
                    passed_own[name] += 1
            if name == "now":
                ok_now = not reason
                if reason:
                    reasons[reason_group(reason)] += 1
        if ok_now:
            row["pass"] += 1
            if len(samples) < 12 and job["_kind"] != "remote_wide":
                samples.append({"title": job["title"], "company": job["company"], "location": job.get("location"),
                                "job_url": job["job_url"], "type": f["type"], "query": job["_query"]})

    total = len(jobs)
    related_pass = sum(r["pass"] for r in by_title.values() if r["kind"] == "related")
    suggestions = []
    if related_pass:
        top = sorted([r for r in by_title.values() if r["kind"] == "related" and r["pass"]], key=lambda r: -r["pass"])
        titles = [r["title"] for r in top[:4]]
        suggestions.append({"id": "titles", "gain": related_pass,
                            "text": f"Add {', '.join(titles)}: +{related_pass} jobs that pass their rules",
                            "options": {"broader_titles": titles, "hc_boost": True}})
    d = passed_own["industries_rank_only"] - passed_own["now"]
    if d > 0:
        suggestions.append({"id": "industries", "gain": d,
                            "text": f"Let industries only rank jobs: +{d} ({reasons.get('Industry', 0)} were cut by industry)",
                            "options": {"industries_rank_only": True}})
    d = passed_own["remote_wider"] - passed_own["now"]
    if d > 0:
        region = "Europe" if in_europe else "US/Canada"
        suggestions.append({"id": "remote", "gain": d,
                            "text": f"Allow remote jobs based anywhere in {region}: +{d}",
                            "options": {"remote_ok_countries": wider_remote}})
    if cand["types"] == {"remote"} and (types.get("hybrid", 0) + types.get("onsite", 0)):
        n = types.get("hybrid", 0)
        suggestions.append({"id": "hybrid", "gain": n, "text": f"They want remote only: {n} hybrid jobs near them are ruled out. Ask if hybrid is OK.",
                            "options": None})
    n = reasons.get("Another city in their country", 0)
    if n:
        suggestions.append({"id": "country", "gain": n,
                            "text": f"{n} jobs are in other cities of their country. Ask if they'd move, commute or take hybrid there.",
                            "options": None})
    for lang, n in langs.most_common(2):
        if total and n / total >= 0.1:
            suggestions.append({"id": f"lang_{lang}", "gain": n,
                                "text": f"{n} of {total} jobs ({round(100 * n / total)}%) ask for {lang}. If they speak it, add it to the review note; if not, learning it opens these.",
                                "options": {"review_note": f"{lang}-speaking roles are fine if the candidate speaks {lang}."}})
    if reasons.get("Salary"):
        suggestions.append({"id": "salary", "gain": reasons["Salary"],
                            "text": f"{reasons['Salary']} jobs pay under their minimum. Ask if they'd go lower.", "options": None})
    if reasons.get("Experience"):
        suggestions.append({"id": "experience", "gain": reasons["Experience"],
                            "text": f"{reasons['Experience']} jobs ask for more (or much less) experience than their CV shows.", "options": None})
    suggestions.sort(key=lambda s: -s["gain"])

    salary.sort()
    report = {
        "uid": uid, "email": user_profile.get("email"), "created_at": datetime.now(timezone.utc).isoformat(),
        "cost_usd": round(SPENT, 2),
        "settings": {"titles": own, "places": places_given, "types": loc.get("type") or [], "industries": cand["industries"],
                     "salary_floor": cand.get("salary_floor"), "country": country[0] if country else None},
        "total_found": total,
        "pass_now": passed_own["now"],
        "pass_with": {k: v for k, v in passed.items()},
        "blockers": [{"rule": k, "jobs": v} for k, v in reasons.most_common()],
        "titles": sorted(by_title.values(), key=lambda r: (-r["pass"], -r["found"])),
        "workplace": dict(types.most_common()),
        "countries": [{"country": fit_ranker._COUNTRY_NAMES.get(c, c), "jobs": n} for c, n in countries.most_common(8)],
        "companies": [{"company": c, "jobs": n} for c, n in companies.most_common(10) if n > 1],
        "languages": [{"language": l, "jobs": n} for l, n in langs.most_common(6)],
        "seniority": dict(seniority.most_common(6)),
        "salary_median": salary[len(salary) // 2] if salary else None,
        "suggestions": suggestions,
        "samples": samples,
    }
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUT_DIR / f"{uid}.json").write_text(json.dumps(report, indent=2, default=str))
    log(f"\nFound {total} jobs; {passed_own['now']} pass their rules today. Spent ${SPENT:.2f}.")
    for s in suggestions:
        log(f"  • {s['text']}")
    log("Search doctor done.")


if __name__ == "__main__":
    main()
