
from __future__ import annotations
import os
import re
from typing import Tuple, Dict, Any, List, Optional

import httpx
from tenacity import retry, wait_exponential, stop_after_attempt

BASE = "https://api.congress.gov/v3"
API_KEY = os.getenv("CONGRESS_API_KEY", "")
HEADERS = {"accept": "application/json"}

# -------------------------
# Bill ID parsing & helpers
# -------------------------

_BILL_PATTERNS = [
    (re.compile(r"^h\.?r\.?\.?([0-9]+)$", re.I), "hr"),
    (re.compile(r"^s\.?\.?([0-9]+)$", re.I), "s"),
    (re.compile(r"^h\.?res\.?\.?([0-9]+)$", re.I), "hres"),
    (re.compile(r"^s\.?res\.?\.?([0-9]+)$", re.I), "sres"),
    (re.compile(r"^h\.?con\.?res\.?\.?([0-9]+)$", re.I), "hconres"),
    (re.compile(r"^s\.?con\.?res\.?\.?([0-9]+)$", re.I), "sconres"),
    (re.compile(r"^h\.?j\.?res\.?\.?([0-9]+)$", re.I), "hjres"),
    (re.compile(r"^s\.?j\.?res\.?\.?([0-9]+)$", re.I), "sjres"),
]

def parse_bill_id(raw: str, default_congress: int = 118) -> Tuple[int, str, int]:
    s = raw.strip().lower().replace(" ", "")
    for pat, typ in _BILL_PATTERNS:
        m = pat.match(s)
        if m:
            return default_congress, typ, int(m.group(1))
    raise ValueError(f"Unsupported bill id format: {raw}")

# -------------------------
# Public web URL builders
# -------------------------

def bill_web_url(congress: int, bill_type: str, number: int) -> str:
    type_map = {
        "hr": "house-bill",
        "s": "senate-bill",
        "hres": "house-resolution",
        "sres": "senate-resolution",
        "hconres": "house-concurrent-resolution",
        "sconres": "senate-concurrent-resolution",
        "hjres": "house-joint-resolution",
        "sjres": "senate-joint-resolution",
    }
    seg = type_map.get(bill_type, bill_type)
    return f"https://www.congress.gov/bill/{congress}th-congress/{seg}/{number}"

def member_web_url(bioguide_id: str, slug: Optional[str] = None) -> str:
    if slug:
        return f"https://www.congress.gov/member/{slug}/{bioguide_id}"
    return f"https://www.congress.gov/member/{bioguide_id}"

def committee_web_url(committee_code: str) -> str:
    return f"https://www.congress.gov/committee/{committee_code.lower()}"

# -------------------------
# HTTP helper
# -------------------------

@retry(wait=wait_exponential(multiplier=1, min=1, max=8), stop=stop_after_attempt(5))
async def _get(client: httpx.AsyncClient, path: str, params: Dict[str, Any] | None = None):
    params = dict(params or {})
    if API_KEY:
        params["api_key"] = API_KEY
    url = f"{BASE}{path}"
    resp = await client.get(url, params=params, headers=HEADERS, timeout=30)
    resp.raise_for_status()
    return resp.json()

# -------------------------
# Bill-scoped fetchers
# -------------------------

async def fetch_bill_overview(client: httpx.AsyncClient, bill_id: str, congress: int = 118):
    c, t, n = parse_bill_id(bill_id, congress)
    return await _get(client, f"/bill/{c}/{t}/{n}")

async def fetch_actions(client: httpx.AsyncClient, bill_id: str, congress: int = 118):
    c, t, n = parse_bill_id(bill_id, congress)
    return await _get(client, f"/bill/{c}/{t}/{n}/actions")

async def fetch_committees(client: httpx.AsyncClient, bill_id: str, congress: int = 118):
    c, t, n = parse_bill_id(bill_id, congress)
    return await _get(client, f"/bill/{c}/{t}/{n}/committees")

async def fetch_cosponsors(client: httpx.AsyncClient, bill_id: str, congress: int = 118):
    c, t, n = parse_bill_id(bill_id, congress)
    return await _get(client, f"/bill/{c}/{t}/{n}/cosponsors")

async def fetch_summaries(client: httpx.AsyncClient, bill_id: str, congress: int = 118):
    c, t, n = parse_bill_id(bill_id, congress)
    return await _get(client, f"/bill/{c}/{t}/{n}/summaries")

async def fetch_votes(client: httpx.AsyncClient, bill_id: str, congress: int = 118):
    c, t, n = parse_bill_id(bill_id, congress)
    return await _get(client, f"/bill/{c}/{t}/{n}/votes")

async def fetch_bill_amendments(client: httpx.AsyncClient, bill_id: str, congress: int = 118):
    c, t, n = parse_bill_id(bill_id, congress)
    return await _get(client, f"/bill/{c}/{t}/{n}/amendments")

# -------------------------
# Amendment detail fetchers
# -------------------------

async def fetch_amendment_detail(client: httpx.AsyncClient, congress: int, amendment_type: str, amendment_number: int):
    return await _get(client, f"/amendment/{congress}/{amendment_type}/{amendment_number}")

async def fetch_amendment_actions(client: httpx.AsyncClient, congress: int, amendment_type: str, amendment_number: int):
    return await _get(client, f"/amendment/{congress}/{amendment_type}/{amendment_number}/actions")

async def fetch_amendment_cosponsors(client: httpx.AsyncClient, congress: int, amendment_type: str, amendment_number: int):
    return await _get(client, f"/amendment/{congress}/{amendment_type}/{amendment_number}/cosponsors")

async def fetch_amendment_texts(client: httpx.AsyncClient, congress: int, amendment_type: str, amendment_number: int):
    return await _get(client, f"/amendment/{congress}/{amendment_type}/{amendment_number}/text")

# -------------------------
# Minimal shaping helpers (safe defaults)
# -------------------------

def extract_bill_title(bill_json: Dict[str, Any]) -> Optional[str]:
    if not bill_json:
        return None
    t = bill_json.get("title") or bill_json.get("shortTitle") or bill_json.get("officialTitle")
    if t:
        return t
    bill = bill_json.get("bill")
    if bill and isinstance(bill, dict):
        return bill.get("title") or bill.get("shortTitle") or bill.get("officialTitle")
    return None

def extract_sponsor(bill_json: Dict[str, Any]) -> Dict[str, Optional[str]]:
    sponsor = {}
    for key in ("sponsor", "sponsors"):
        node = bill_json.get(key)
        if isinstance(node, dict):
            sponsor = node
            break
        if isinstance(node, list) and node:
            sponsor = node[0]
            break
    out = {
        "bioguideId": None,
        "fullName": None,
        "party": None,
        "state": None,
        "url": None,
    }
    if isinstance(sponsor, dict):
        out["bioguideId"] = sponsor.get("bioguideId") or sponsor.get("bioguide_id")
        out["fullName"] = sponsor.get("fullName") or sponsor.get("name")
        out["party"] = sponsor.get("party")
        out["state"] = sponsor.get("state")
        out["url"] = sponsor.get("url")
    return out

def partyline_label(vote_json: Dict[str, Any]) -> str:
    try:
        parties = vote_json.get("partyTotals") or vote_json.get("partyTotalsByVote")
        if not parties:
            return "Unknown"
        yea_by_party = [p.get("yea", 0) for p in parties if isinstance(p, dict)]
        yea_parties = sum(1 for v in yea_by_party if (v or 0) > 0)
        return "Bipartisan" if yea_parties >= 2 else "Party-line"
    except Exception:
        return "Unknown"
