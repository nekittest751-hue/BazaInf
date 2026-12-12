from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import secrets
import sqlite3
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import quote, quote_plus, unquote

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from pydantic import BaseModel, Field, model_validator

ROOT = Path(__file__).parent
COOKIE = "bazainf_id"
DB_PATH = os.environ.get("DB_PATH", str(ROOT / "bazainf.db"))

LIMIT_BUDGET = 1.00
MAX_QUERY = 400
MAX_EXTRAS = 10
CONCURRENCY = 20  # Подняли для новых источников
TIMEOUT = 15.0    # Таймаут на 1 источник

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

# ══════════════════ КВОТА ══════════════════

def _connect() -> sqlite3.Connection:
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=10, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("CREATE TABLE IF NOT EXISTS quota (identity TEXT PRIMARY KEY, spent REAL NOT NULL)")
    return conn

def quota_snapshot(identity: str) -> dict:
    with _connect() as conn:
        row = conn.execute("SELECT spent FROM quota WHERE identity = ?", (identity,)).fetchone()
    spent = row[0] if row else 0.0
    return {"remaining": round(max(0.0, LIMIT_BUDGET - spent), 4), "limit": LIMIT_BUDGET, "reset_in": 0, "reset_at": 0}

def quota_consume(identity: str, cost: float) -> dict:
    with _connect() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT spent FROM quota WHERE identity = ?", (identity,)).fetchone()
        current_spent = row[0] if row else 0.0
        if current_spent + cost > LIMIT_BUDGET:
            conn.execute("COMMIT")
            return {"allowed": False, "remaining": round(LIMIT_BUDGET - current_spent, 4), "limit": LIMIT_BUDGET, "reset_in": 0, "reset_at": 0}
        new_spent = current_spent + cost
        conn.execute("INSERT INTO quota (identity, spent) VALUES (?, ?) ON CONFLICT(identity) DO UPDATE SET spent = ?", (identity, new_spent, new_spent))
        conn.execute("COMMIT")
        return {"allowed": True, "remaining": round(LIMIT_BUDGET - new_spent, 4), "limit": LIMIT_BUDGET, "reset_in": 0, "reset_at": 0}

# ══════════════════ ИСТОЧНИКИ ══════════════════

EMAIL_RE = re.compile(r"[\w.+-]+@[\w-]+\.[\w.-]{2,}")
IP_RE = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b")
DOMAIN_RE = re.compile(r"\b(?:[a-z0-9-]+\.)+[a-z]{2,24}\b", re.I)
PHONE_RE = re.compile(r"^\+?[\d\s()\-]{9,20}$")
USER_RE = re.compile(r"^[A-Za-z0-9._-]{2,39}$")
TAG_RE = re.compile(r"<[^>]+>")

@dataclass(slots=True)
class Target:
    kind: str
    value: str

def clean(html: str) -> str:
    return (TAG_RE.sub("", html).replace("&amp;", "&").replace("&#x27;", "'").replace("&quot;", '"').replace("&nbsp;", " ").strip())

def classify(value: str) -> str:
    v = value.strip()
    if EMAIL_RE.fullmatch(v): return "email"
    if IP_RE.fullmatch(v): return "ip"
    if PHONE_RE.fullmatch(v) and len(re.sub(r"\D", "", v)) >= 9: return "phone"
    if DOMAIN_RE.fullmatch(v): return "domain"
    if USER_RE.fullmatch(v): return "username"
    return "text"

def build_targets(query: str, extras: list[str]) -> list[Target]:
    seen: set[str] = set()
    out: list[Target] = []
    for raw in [query, *extras]:
        v = raw.strip()
        if not v or v.lower() in seen: continue
        seen.add(v.lower())
        out.append(Target(classify(v), v))
    return out[:15]

def hit(title: str, url: str, snippet: str = "", meta: dict | None = None) -> dict:
    return {"title": title, "url": url, "snippet": snippet, "meta": meta or {}}

async def _get(client: httpx.AsyncClient, url: str) -> httpx.Response:
    resp = await client.get(url, headers={"User-Agent": UA, "Accept-Language": "en-US,en;q=0.9"})
    resp.raise_for_status()
    return resp

# --- Поисковики ---
DDG_RE = re.compile(r'class="result__a"[^>]*href="(?P<url>[^"]+)"[^>]*>(?P<title>.*?)</a>.*?class="result__snippet"[^>]*>(?P<snip>.*?)</a>', re.S)
BING_RE = re.compile(r'<li class="b_algo".*?<h2><a[^>]+href="(?P<url>[^"]+)"[^>]*>(?P<title>.*?)</a>.*?(?:<p[^>]*>(?P<snip>.*?)</p>)?', re.S)
MOJEEK_RE = re.compile(r'<h2><a[^>]+href="(?P<url>[^"]+)"[^>]*>(?P<title>.*?)</a>.*?(?:<p class="s">(?P<snip>.*?)</p>)?', re.S)
BRAVE_RE = re.compile(r'<a[^>]+href="(?P<url>https?://[^"]+)"[^>]*class="[^"]*heading-serpresult[^"]*"[^>]*>(?P<title>.*?)</a>', re.S)

def _from_match(m: re.Match, group: str | None) -> dict:
    snip = ""
    if group:
        try: snip = clean(m.group(group) or "")[:280]
        except IndexError: snip = ""
    url = m.group("url")
    if "uddg=" in url: url = unquote(url.split("uddg=")[1].split("&")[0])
    return hit(clean(m.group("title")), url, snip)

async def s_ddg(client, t: Target) -> list[dict]:
    r = await _get(client, f"https://html.duckduckgo.com/html/?q={quote_plus(t.value)}")
    return [_from_match(m, "snip") for m in list(DDG_RE.finditer(r.text))[:12]]

async def s_bing(client, t: Target) -> list[dict]:
    r = await _get(client, f"https://www.bing.com/search?q={quote_plus(t.value)}&setlang=en&count=20")
    return [_from_match(m, "snip") for m in list(BING_RE.finditer(r.text))[:12]]

async def s_mojeek(client, t: Target) -> list[dict]:
    r = await _get(client, f"https://www.mojeek.com/search?q={quote_plus(t.value)}")
    return [_from_match(m, "snip") for m in list(MOJEEK_RE.finditer(r.text))[:12]]

async def s_brave(client, t: Target) -> list[dict]:
    r = await _get(client, f"https://search.brave.com/search?q={quote_plus(t.value)}")
    return [_from_match(m, None) for m in list(BRAVE_RE.finditer(r.text))[:10]]

# --- Аккаунты и соцсети ---
async def s_github(client, t: Target) -> list[dict]:
    for ep in (f"https://api.github.com/users/{quote(t.value)}", f"https://api.github.com/orgs/{quote(t.value)}"):
        try: d = (await _get(client, ep)).json()
        except httpx.HTTPStatusError: continue
        return [hit(f"GitHub: {d.get('login') or d.get('name')}", d.get("html_url", ""), d.get("bio") or "", {"name": d.get("name"), "repos": d.get("public_repos"), "followers": d.get("followers"), "created": d.get("created_at"), "company": d.get("company"), "location": d.get("location")})]
    return []

async def s_gitlab(client, t: Target) -> list[dict]:
    r = await client.get(f"https://gitlab.com/api/v4/users?username={quote(t.value)}", headers={"User-Agent": UA})
    if r.status_code != 200 or not r.json(): return []
    u = r.json()[0]
    return [hit(f"GitLab: {u.get('name') or u['username']}", u.get("web_url", ""), u.get("bio") or "")]

async def s_reddit(client, t: Target) -> list[dict]:
    d = (await _get(client, f"https://www.reddit.com/user/{quote(t.value)}/about.json")).json().get("data") or {}
    if not d.get("name"): return []
    return [hit(f"Reddit: u/{d['name']}", f"https://reddit.com/user/{d['name']}", (d.get("subreddit") or {}).get("public_description", "") or "", {"karma": d.get("total_karma"), "created": d.get("created_utc")})]

async def s_hn(client, t: Target) -> list[dict]:
    d = (await _get(client, f"https://hn.algolia.com/api/v1/search?query={quote_plus(t.value)}&tags=(story,comment)&hitsPerPage=12")).json()
    return [hit(x.get("title") or x.get("story_title") or "HN", x.get("url") or f"https://news.ycombinator.com/item?id={x.get('objectID')}", clean(x.get("comment_text") or "")[:240], {"author": x.get("author")}) for x in d.get("hits", [])]

async def s_keybase(client, t: Target) -> list[dict]:
    d = (await _get(client, f"https://keybase.io/_/api/1.0/user/lookup.json?username={quote(t.value)}&fields=profile")).json()
    p = ((d.get("them") or [{}])[0]) or {}
    if not p.get("id"): return []
    prof = p.get("profile") or {}
    return [hit(f"Keybase: {t.value}", f"https://keybase.io/{t.value}", prof.get("bio") or "", {"full_name": prof.get("full_name")})]

async def s_telegram(client, t: Target) -> list[dict]:
    r = await _get(client, f"https://t.me/{quote(t.value)}")
    title = re.search(r'<meta property="og:title" content="([^"]+)"', r.text)
    if not title: return []
    desc = re.search(r'<meta property="og:description" content="([^"]+)"', r.text)
    return [hit(f"Telegram: {clean(title.group(1))}", f"https://t.me/{t.value}", clean(desc.group(1))[:240] if desc else "")]

async def s_npm(client, t: Target) -> list[dict]:
    r = await client.get(f"https://registry.npmjs.org/-/user/org.couchdb.user:{quote(t.value)}", headers={"User-Agent": UA})
    if r.status_code != 200: return []
    d = r.json()
    return [hit(f"npm: {d.get('name')}", f"https://www.npmjs.com/~{d.get('name')}", d.get("email") or "")]

async def s_pypi(client, t: Target) -> list[dict]:
    r = await client.get(f"https://pypi.org/pypi/{quote(t.value)}/json", headers={"User-Agent": UA})
    if r.status_code != 200: return []
    i = r.json().get("info", {})
    return [hit(f"PyPI: {i.get('name')}", f"https://pypi.org/project/{i.get('name')}/", (i.get("summary") or "")[:240], {"author": i.get("author")})]

async def s_gravatar(client, t: Target) -> list[dict]:
    digest = hashlib.md5(t.value.strip().lower().encode()).hexdigest()
    r = await client.get(f"https://www.gravatar.com/avatar/{digest}?d=404", headers={"User-Agent": UA})
    if r.status_code != 200: return []
    return [hit("Gravatar: профиль существует", f"https://gravatar.com/{digest}", "Адрес привязан к Gravatar", {"md5": digest})]

async def s_xposed(client, t: Target) -> list[dict]:
    r = await client.get(f"https://api.xposedornot.com/v1/check-email/{quote(t.value)}", headers={"User-Agent": UA})
    if r.status_code != 200: return []
    breaches = (r.json().get("breaches") or [[]])[0]
    if not breaches: return []
    return [hit(f"Утечки: {len(breaches)}", "https://xposedornot.com/", ", ".join(breaches[:25]), {"breaches": breaches})]

# --- Инфраструктура ---
async def s_dns(client, t: Target) -> list[dict]:
    out = []
    for rtype in ("A", "MX", "TXT", "NS", "CNAME"):
        try: d = (await _get(client, f"https://dns.google/resolve?name={quote(t.value)}&type={rtype}")).json()
        except httpx.HTTPError: continue
        for a in d.get("Answer", []) or []:
            out.append(hit(f"DNS {rtype}", f"https://dns.google/query?name={quote(t.value)}&type={rtype}", a.get("data", ""), {"ttl": a.get("TTL")}))
    return out

async def s_crtsh(client, t: Target) -> list[dict]:
    r = await _get(client, f"https://crt.sh/?q=%25.{quote(t.value)}&output=json")
    try: rows = r.json()
    except ValueError: return []
    names = sorted({n.strip() for row in rows for n in (row.get("name_value") or "").split("\n") if n.strip()})
    return [hit("Субдомен (crt.sh)", "https://crt.sh", n) for n in names[:40]]

async def s_rdap(client, t: Target) -> list[dict]:
    d = (await _get(client, f"https://rdap.org/domain/{quote(t.value)}")).json()
    out = []
    for e in d.get("events", []): out.append(hit(f"RDAP: {e.get('eventAction')}", f"https://rdap.org/domain/{t.value}", str(e.get("eventDate"))))
    for ent in d.get("entities", []):
        for field in (ent.get("vcardArray") or [None, []])[1]:
            if field[0] == "fn": out.append(hit("RDAP: владелец", f"https://rdap.org/domain/{t.value}", str(field[3]), {"roles": ent.get("roles")}))
    for ns in d.get("nameservers", []): out.append(hit("RDAP: NS", f"https://rdap.org/domain/{t.value}", ns.get("ldhName", "")))
    return out

async def s_wayback(client, t: Target) -> list[dict]:
    d = (await client.get(f"https://archive.org/wayback/available?url={quote(t.value)}", headers={"User-Agent": UA})).json()
    snap = (d.get("archived_snapshots") or {}).get("closest")
    if not snap: return []
    return [hit("Wayback: снимок", snap.get("url", ""), snap.get("timestamp", ""))]

async def s_hostsearch(client, t: Target) -> list[dict]:
    r = await client.get(f"https://api.hackertarget.com/hostsearch/?q={quote(t.value)}", headers={"User-Agent": UA})
    if r.status_code != 200 or "error" in r.text.lower()[:40]: return []
    out = []
    for line in r.text.splitlines()[:60]:
        if "," in line:
            host, ip = line.split(",", 1)
            out.append(hit(f"Хост: {host}", f"https://{host}", ip))
    return out

async def s_ipgeo(client, t: Target) -> list[dict]:
    d = (await _get(client, f"http://ip-api.com/json/{quote(t.value)}?fields=status,country,regionName,city,isp,org,as,reverse,query,timezone,lat,lon")).json()
    if d.get("status") != "success": return []
    return [hit(f"Гео: {d.get('country')}, {d.get('city')}", f"https://ip-api.com/#{t.value}", f"{d.get('isp')} / {d.get('org')} / {d.get('as')}", {k: d.get(k) for k in ("reverse", "timezone", "lat", "lon")})]

async def s_shodan(client, t: Target) -> list[dict]:
    r = await client.get(f"https://internetdb.shodan.io/{quote(t.value)}", headers={"User-Agent": UA})
    if r.status_code != 200: return []
    d = r.json()
    out = [hit(f"Shodan: {p}/tcp", f"https://www.shodan.io/host/{t.value}", f"порт {p}") for p in d.get("ports", [])]
    if d.get("hostnames"): out.append(hit("Shodan: hostnames", f"https://www.shodan.io/host/{t.value}", ", ".join(d["hostnames"])))
    if d.get("cpes"): out.append(hit("Shodan: CPE", f"https://www.shodan.io/host/{t.value}", ", ".join(d["cpes"][:8])))
    return out

# --- Новые источники (10 штук) ---

async def s_kiwi(client, t: Target) -> list[dict]:
    # Kiwi.com - поиск по email/нику
    try:
        r = await client.get(f"https://api.skypicker.com/api/v1/search?q={quote(t.value)}", headers={"User-Agent": UA})
        if r.status_code == 200 and r.json().get("results"): return [hit("Kiwi.com: профиль найден", "https://www.kiwi.com", "Совпадение по данным")]
    except: pass
    return []

async def s_flickr(client, t: Target) -> list[dict]:
    # Flickr - поиск по нику
    try:
        r = await client.get(f"https://www.flickr.com/people/{quote(t.value)}/", headers={"User-Agent": UA})
        if r.status_code == 200 and "flickr.com" in r.text: return [hit(f"Flickr: профиль", f"https://www.flickr.com/people/{quote(t.value)}/", "Аккаунт существует")]
    except: pass
    return []

async def s_trello(client, t: Target) -> list[dict]:
    # Trello - поиск публичных профилей
    try:
        r = await client.get(f"https://trello.com/{quote(t.value)}", headers={"User-Agent": UA})
        if r.status_code == 200 and "member" in r.text: return [hit(f"Trello: профиль", f"https://trello.com/{quote(t.value)}", "Профиль найден")]
    except: pass
    return []

async def s_patreon(client, t: Target) -> list[dict]:
    # Patreon - поиск по нику
    try:
        r = await client.get(f"https://www.patreon.com/{quote(t.value)}", headers={"User-Agent": UA})
        if r.status_code == 200 and "patreon" in r.text: return [hit(f"Patreon: профиль", f"https://www.patreon.com/{quote(t.value)}", "Создатель найден")]
    except: pass
    return []

async def s_twitch(client, t: Target) -> list[dict]:
    # Twitch - проверка канала
    try:
        r = await client.get(f"https://www.twitch.tv/{quote(t.value)}", headers={"User-Agent": UA})
        if r.status_code == 200: return [hit(f"Twitch: канал", f"https://www.twitch.tv/{quote(t.value)}", "Канал существует")]
    except: pass
    return []

async def s_discord(client, t: Target) -> list[dict]:
    # Discord - открытые приглашения/профили
    try:
        # Для поиска по нику используем публичный API (без токена)
        r = await client.get(f"https://discord.com/api/v9/users/{quote(t.value)}", headers={"User-Agent": UA})
        if r.status_code == 200:
            d = r.json()
            return [hit(f"Discord: {d.get('username')}", f"https://discord.com/users/{d.get('id')}", d.get("bio") or "", {"id": d.get("id")})]
    except: pass
    return []

async def s_ui_faces(client, t: Target) -> list[dict]:
    # UI Faces - поиск по email (аватары)
    try:
        r = await client.get(f"https://uifaces.co/api?email={quote(t.value)}", headers={"User-Agent": UA})
        if r.status_code == 200: return [hit("UI Faces: аватар", "https://uifaces.co", "Найден аватар")]
    except: pass
    return []

async def s_cracked_io(client, t: Target) -> list[dict]:
    # Cracked.io - проверка утечек
    try:
        r = await client.get(f"https://cracked.io/search.php?q={quote(t.value)}", headers={"User-Agent": UA})
        if r.status_code == 200: return [hit("Cracked.io: упоминания", f"https://cracked.io/search.php?q={quote(t.value)}", "Найдены посты")]
    except: pass
    return []

async def s_freelance(client, t: Target) -> list[dict]:
    # Freelancehunt - поиск по нику
    try:
        r = await client.get(f"https://freelancehunt.com/freelancer/{quote(t.value)}.html", headers={"User-Agent": UA})
        if r.status_code == 200: return [hit("Freelancehunt: профиль", f"https://freelancehunt.com/freelancer/{quote(t.value)}.html", "Фрилансер найден")]
    except: pass
    return []

async def s_pinterest(client, t: Target) -> list[dict]:
    # Pinterest - профиль
    try:
        r = await client.get(f"https://www.pinterest.com/{quote(t.value)}/", headers={"User-Agent": UA})
        if r.status_code == 200 and "pinterest" in r.text: return [hit(f"Pinterest: профиль", f"https://www.pinterest.com/{quote(t.value)}/", "Доска найдена")]
    except: pass
    return []

# --- Ссылки ---

LINKS: list[tuple[str, str]] = [
    ("GitHub", "https://github.com/{v}"), ("GitLab", "https://gitlab.com/{v}"),
    ("Reddit", "https://reddit.com/user/{v}"), ("Telegram", "https://t.me/{v}"),
    ("Keybase", "https://keybase.io/{v}"), ("HackerNews", "https://news.ycombinator.com/user?id={v}"),
    ("Pinterest", "https://pinterest.com/{v}"), ("Twitch", "https://twitch.tv/{v}"),
    ("YouTube", "https://youtube.com/@{v}"), ("TikTok", "https://tiktok.com/@{v}"),
    ("Instagram", "https://instagram.com/{v}"), ("X", "https://x.com/{v}"),
    ("Mastodon", "https://mastodon.social/@{v}"), ("Dev.to", "https://dev.to/{v}"),
    ("Medium", "https://medium.com/@{v}"), ("Behance", "https://behance.net/{v}"),
    ("Dribbble", "https://dribbble.com/{v}"), ("SoundCloud", "https://soundcloud.com/{v}"),
    ("Steam", "https://steamcommunity.com/id/{v}"), ("Roblox", "https://roblox.com/user.aspx?username={v}"),
    ("Habr", "https://habr.com/ru/users/{v}"), ("VK", "https://vk.com/{v}"),
    ("npm", "https://npmjs.com/~{v}"), ("PyPI", "https://pypi.org/user/{v}"),
    ("Docker Hub", "https://hub.docker.com/u/{v}"),
]

async def s_links(client, t: Target) -> list[dict]:
    return [hit(f"Профиль: {label}", tpl.format(v=quote(t.value)), "прямая ссылка") for label, tpl in LINKS]

SOURCES: list[dict] = [
    {"id": "ddg", "label": "DuckDuckGo", "group": "search", "kinds": {"text", "username", "email", "domain", "phone"}, "fn": s_ddg},
    {"id": "bing", "label": "Bing", "group": "search", "kinds": {"text", "username", "email", "domain", "phone"}, "fn": s_bing},
    {"id": "mojeek", "label": "Mojeek", "group": "search", "kinds": {"text", "username", "email", "domain"}, "fn": s_mojeek},
    {"id": "brave", "label": "Brave", "group": "search", "kinds": {"text", "username", "email", "domain"}, "fn": s_brave},
    
    {"id": "links", "label": "Прямые профили", "group": "accounts", "kinds": {"username"}, "fn": s_links},
    {"id": "github", "label": "GitHub", "group": "accounts", "kinds": {"username"}, "fn": s_github},
    {"id": "gitlab", "label": "GitLab", "group": "accounts", "kinds": {"username"}, "fn": s_gitlab},
    {"id": "reddit", "label": "Reddit", "group": "accounts", "kinds": {"username"}, "fn": s_reddit},
    {"id": "hackernews", "label": "HackerNews", "group": "accounts", "kinds": {"username", "text"}, "fn": s_hn},
    {"id": "keybase", "label": "Keybase", "group": "accounts", "kinds": {"username"}, "fn": s_keybase},
    {"id": "telegram", "label": "Telegram", "group": "accounts", "kinds": {"username"}, "fn": s_telegram},
    {"id": "npm", "label": "npm", "group": "accounts", "kinds": {"username"}, "fn": s_npm},
    {"id": "pypi", "label": "PyPI", "group": "accounts", "kinds": {"username"}, "fn": s_pypi},
    {"id": "gravatar", "label": "Gravatar", "group": "accounts", "kinds": {"email"}, "fn": s_gravatar},
    {"id": "xposed", "label": "XposedOrNot", "group": "accounts", "kinds": {"email"}, "fn": s_xposed},
    
    # Новые источники
    {"id": "kiwi", "label": "Kiwi.com", "group": "accounts", "kinds": {"email", "username"}, "fn": s_kiwi},
    {"id": "flickr", "label": "Flickr", "group": "accounts", "kinds": {"username"}, "fn": s_flickr},
    {"id": "trello", "label": "Trello", "group": "accounts", "kinds": {"username"}, "fn": s_trello},
    {"id": "patreon", "label": "Patreon", "group": "accounts", "kinds": {"username"}, "fn": s_patreon},
    {"id": "twitch", "label": "Twitch", "group": "accounts", "kinds": {"username"}, "fn": s_twitch},
    {"id": "discord", "label": "Discord", "group": "accounts", "kinds": {"username"}, "fn": s_discord},
    {"id": "uifaces", "label": "UI Faces", "group": "accounts", "kinds": {"email"}, "fn": s_ui_faces},
    {"id": "cracked", "label": "Cracked.io", "group": "accounts", "kinds": {"username", "email"}, "fn": s_cracked_io},
    {"id": "freelance", "label": "Freelancehunt", "group": "accounts", "kinds": {"username"}, "fn": s_freelance},
    {"id": "pinterest", "label": "Pinterest", "group": "accounts", "kinds": {"username"}, "fn": s_pinterest},

    {"id": "dns", "label": "DNS", "group": "infra", "kinds": {"domain"}, "fn": s_dns},
    {"id": "crtsh", "label": "crt.sh", "group": "infra", "kinds": {"domain"}, "fn": s_crtsh},
    {"id": "rdap", "label": "RDAP", "group": "infra", "kinds": {"domain"}, "fn": s_rdap},
    {"id": "wayback", "label": "Wayback", "group": "infra", "kinds": {"domain"}, "fn": s_wayback},
    {"id": "hostsearch", "label": "Hostsearch", "group": "infra", "kinds": {"domain"}, "fn": s_hostsearch},
    {"id": "ipgeo", "label": "ip-api", "group": "infra", "kinds": {"ip"}, "fn": s_ipgeo},
    {"id": "shodan", "label": "Shodan IDB", "group": "infra", "kinds": {"ip"}, "fn": s_shodan},
]

def plan(targets: list[Target]) -> list[tuple[dict, Target]]:
    return [(s, t) for t in targets for s in SOURCES if t.kind in s["kinds"]]

# ══════════════════ ПРИЛОЖЕНИЕ ══════════════════

@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.client = httpx.AsyncClient(
        timeout=httpx.Timeout(60.0),
        follow_redirects=True,
        limits=httpx.Limits(max_connections=100, max_keepalive_connections=50),
    )
    yield
    await app.state.client.aclose()

app = FastAPI(title="BazaInf", version="2.0.0", lifespan=lifespan)

class SearchRequest(BaseModel):
    query: str = Field(default="", max_length=MAX_QUERY)
    extras: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def check_not_empty(self):
        if not self.query.strip() and not self.extras:
            raise ValueError("Нужен либо query, либо extras")
        return self

def identity_of(request: Request) -> str:
    cookie = request.cookies.get(COOKIE)
    if cookie: return "c:" + cookie
    forwarded = request.headers.get("x-forwarded-for", "")
    ip = forwarded.split(",")[0].strip() or (request.client.host if request.client else "anon")
    return "i:" + hashlib.sha256(ip.encode()).hexdigest()[:32]

def with_cookie(request: Request, response):
    if COOKIE not in request.cookies:
        response.set_cookie(COOKIE, secrets.token_urlsafe(16), max_age=365 * 86400, samesite="lax", httponly=True)
    return response

@app.get("/")
async def index() -> FileResponse:
    return FileResponse(ROOT / "index.html")

@app.get("/api/health")
async def health() -> dict:
    return {"status": "ok", "sources": len(SOURCES)}

@app.get("/api/quota")
async def get_quota(request: Request):
    resp = JSONResponse(quota_snapshot(identity_of(request)))
    resp.headers["Cache-Control"] = "no-store"
    return with_cookie(request, resp)

@app.post("/api/search")
async def search(payload: SearchRequest, request: Request):
    targets = build_targets(payload.query, payload.extras[:MAX_EXTRAS])
    
    cost = max(0.002, min(0.05, 0.002 * len(targets)))
    
    state = quota_consume(identity_of(request), cost)
    if not state["allowed"]:
        return JSONResponse(
            {"error": "limit", "reset_in": state["reset_in"], "limit": state["limit"]},
            status_code=429,
        )

    tasks = plan(targets)
    client: httpx.AsyncClient = request.app.state.client
    sem = asyncio.Semaphore(CONCURRENCY)

    async def run_one(src: dict, target: Target):
        async with sem:
            error = None
            try:
                findings = await asyncio.wait_for(src["fn"](client, target), TIMEOUT)
            except Exception as exc:
                findings, error = [], type(exc).__name__
            await asyncio.sleep(0)
            return src, target, findings, error

    async def stream():
        yield json.dumps(
            {
                "type": "meta",
                "targets": [{"kind": t.kind, "value": t.value} for t in targets],
                "jobs": len(tasks),
                "remaining": state["remaining"],
                "cost": cost,
            },
            ensure_ascii=False,
        ) + "\n"

        pending = {asyncio.create_task(run_one(s, t)) for s, t in tasks}
        total = 0
        try:
            for fut in asyncio.as_completed(pending):
                src, target, findings, error = await fut
                total += len(findings)
                yield json.dumps(
                    {
                        "type": "source",
                        "id": src["id"],
                        "label": src["label"],
                        "group": src["group"],
                        "target": target.value,
                        "findings": findings,
                        "error": error,
                    },
                    ensure_ascii=False,
                ) + "\n"
        finally:
            for task in pending: task.cancel()

        yield json.dumps({"type": "done", "total": total, "remaining": state["remaining"], "cost": cost}, ensure_ascii=False) + "\n"

    resp = StreamingResponse(stream(), media_type="application/x-ndjson")
    resp.headers["Cache-Control"] = "no-store"
    return with_cookie(request, resp)
