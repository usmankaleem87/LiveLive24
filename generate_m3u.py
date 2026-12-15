import base64
import html
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from urllib.parse import parse_qs, quote, unquote, urlencode, urlparse, urlunparse
from zoneinfo import ZoneInfo

import requests

# ==================== CONFIGURATION ====================
FEED_URL         = os.getenv("FEED_URL", "https://livelive24.com/test/ntv/ntv.json")
OUTPUT_M3U       = os.getenv("OUTPUT_M3U", "playlist.m3u")
CACHE_JSON       = os.getenv("CACHE_JSON", "ntv_cache.json")
TIMEZONE         = os.getenv("TIMEZONE", "Asia/Karachi")
FEED_TIMEZONE    = os.getenv("FEED_TIMEZONE", "UTC")
TIME_FORMAT      = "%I:%M %p"
LIVE_GRACE_MIN   = 15
LIVE_MAX_HOURS   = 6
INCLUDE_ENDED    = False
MAX_WORKERS      = 10

UA               = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
LIVELIVE_BASE    = "https://livelive24.st"
LIVELIVE_PLAYER  = "https://player.787200.com"
SPORTSFRAME_BASE = "https://sportsframe.me"

CATEGORY_LOGOS = {
    "soccer": "https://a.espncdn.com/i/leaguelogos/soccer/500/2.png",
    "football": "https://a.espncdn.com/i/leaguelogos/soccer/500/2.png",
    "cricket": "https://a.espncdn.com/i/teamlogos/cricket/500/icc.png",
    "mlb": "https://a.espncdn.com/i/teamlogos/leagues/500/mlb.png",
    "baseball": "https://a.espncdn.com/i/teamlogos/leagues/500/mlb.png",
    "nba": "https://a.espncdn.com/i/teamlogos/leagues/500/nba.png",
    "basketball": "https://a.espncdn.com/i/teamlogos/leagues/500/nba.png",
    "nfl": "https://a.espncdn.com/i/teamlogos/leagues/500/nfl.png",
    "nhl": "https://a.espncdn.com/i/teamlogos/leagues/500/nhl.png",
    "hockey": "https://a.espncdn.com/i/teamlogos/leagues/500/nhl.png",
    "ufc": "https://a.espncdn.com/i/teamlogos/leagues/500/ufc.png",
    "mma": "https://a.espncdn.com/i/teamlogos/leagues/500/ufc.png",
    "fighting": "https://a.espncdn.com/i/teamlogos/leagues/500/ufc.png",
    "boxing": "https://a.espncdn.com/i/teamlogos/leagues/500/ufc.png",
    "f1": "https://a.espncdn.com/i/teamlogos/leagues/500/f1.png",
    "motorsports": "https://a.espncdn.com/i/teamlogos/leagues/500/f1.png",
    "default": "https://livelive24.com/favicon.ico",
}


# ==================== HELPERS ====================

def clean_m3u_text(val) -> str:
    text = html.unescape(str(val or "")).strip()
    text = text.replace("\r", " ").replace("\n", " ").replace('"', "'")
    return re.sub(r"\s+", " ", text)


def atomic_write(filepath: str, content: str):
    tmp_file = f"{filepath}.tmp.{os.getpid()}"
    with open(tmp_file, "w", encoding="utf-8", newline="\n") as f:
        f.write(content)
    os.replace(tmp_file, filepath)


def decode_maybe_base64(val) -> str:
    if not isinstance(val, str):
        return ""
    s = val.strip()
    if not s:
        return ""
    if re.match(r"^(?:https?://|/|\.{1,2}/)", s, re.I):
        return s
    try:
        dec = base64.b64decode(s, validate=True).decode("utf-8")
        if re.match(r"^[\x20-\x7E]+$", dec):
            return dec
    except Exception:
        pass
    return s


def is_playlist_url(url: str) -> bool:
    path = (urlparse(url).path or "").lower()
    return ".m3u8" in url or bool(re.search(r"\.(m3u8|mpd|ts)$", path, re.I))


def url_origin(url: str) -> str:
    p = urlparse(url)
    scheme = p.scheme or "https"
    host = p.netloc or ""
    return f"{scheme}://{host}" if host else SPORTSFRAME_BASE


def unwrap_nested_url_param(url: str, max_depth: int = 4) -> str:
    current = str(url or "").strip()
    for _ in range(max_depth):
        q_str = urlparse(current).query
        if not q_str:
            break
        q = parse_qs(q_str)
        next_url = ""
        if q.get("url"):
            next_url = q["url"][0]
        elif q.get("liveUrl"):
            next_url = q["liveUrl"][0]
        if not next_url or next_url == current:
            break
        if re.match(r"^https?://", next_url, re.I):
            current = next_url
        else:
            break
    return current


# ==================== EXTRACTION ====================

def extract_livelive_test_player(raw_input: str):
    raw = str(raw_input or "").replace("\\/", "/").strip()
    candidate = raw
    if re.search(r"livelive24\.st/watch\.html", candidate, re.I):
        q = parse_qs(urlparse(candidate).query)
        if q.get("url"):
            candidate = q["url"][0]

    p = urlparse(candidate)
    host = (p.hostname or "").lower()
    path = (p.path or "").lower()

    is_test_html = host in ("livelive24.com", "www.livelive24.com") and "/test.html" in path
    is_787200 = host == "player.787200.com"

    if not is_test_html and not is_787200:
        return None

    q = parse_qs(p.query)
    stream_url = ""
    if is_test_html and q.get("url"):
        stream_url = q["url"][0].strip()
    elif is_787200 and q.get("liveUrl"):
        stream_url = q["liveUrl"][0].strip()

    if not stream_url:
        return None

    stream_url = unwrap_nested_url_param(stream_url)
    return {
        "destination_url": stream_url,
        "request_headers": {
            "User-Agent": UA,
            "Origin": LIVELIVE_PLAYER,
            "Referer": LIVELIVE_PLAYER + "/",
        },
    }


def extract_livelive_slug(raw_input: str) -> str:
    raw = str(raw_input or "").strip()
    if not raw:
        return ""
    m = re.search(r"[?&]url=([^&]+)", raw, re.I)
    if m:
        raw = unquote(m.group(1))
    if re.match(r"^https?://", raw, re.I):
        parts = [x for x in (urlparse(raw).path or "").split("/") if x]
        return parts[-1] if parts else ""
    raw = raw.split("?")[0].split("#")[0]
    parts = [x for x in raw.split("/") if x]
    return parts[-1] if parts else ""


def parse_embed_attrs_and_config(page_html: str):
    m_script = re.search(r'<script\b[^>]*\bdata-pldm=["\']([^"\']+)["\'][^>]*>', page_html, re.I)
    if not m_script:
        return None
    tag = m_script.group(0)

    def attr(name: str, default=None):
        m = re.search(r'\bdata-' + re.escape(name) + r'=["\']([^"\']*)["\']', tag, re.I)
        return m.group(1).strip() if m else default

    pldm = attr("pldm", "")
    if not pldm or re.search(r"[\s/\\?#@]", pldm):
        return None

    gc = attr("gc", "sports") or "sports"
    pid = attr("pid")
    play = attr("play")
    player = attr("player", "jw") or "jw"

    if not re.match(r"^[a-zA-Z0-9_-]+$", gc) or not pid or not play:
        return None

    m_cfg = re.search(r"const\s+siteConfig\s*=\s*(\{.*?\});", page_html, re.S)
    if not m_cfg:
        return None
    try:
        cfg = json.loads(m_cfg.group(1))
    except Exception:
        return None

    for key in ("csrf", "csrf_ip", "sec_expires", "sec_hash"):
        if not cfg.get(key):
            return None

    return {
        "pldm": pldm,
        "gc": gc,
        "pid": str(pid),
        "play": str(play),
        "player": str(player),
        "csrf": str(cfg["csrf"]),
        "csrf_ip": str(cfg["csrf_ip"]),
        "expires": str(cfg["sec_expires"]),
        "sec_hash": str(cfg["sec_hash"]),
    }


def build_embed_sd0_url(page_html: str):
    info = parse_embed_attrs_and_config(page_html)
    if not info:
        return None
    query = urlencode({
        "pid": info["pid"],
        "v": info["play"],
        "player": info["player"],
        "csrf": info["csrf"],
        "csrf_ip": info["csrf_ip"],
        "expires": info["expires"],
        "sec_hash": info["sec_hash"],
    })
    return f"https://{info['pldm']}/sd0embed/{quote(info['gc'], safe='')}?{query}"


def build_embed_v4_post(page_html: str):
    info = parse_embed_attrs_and_config(page_html)
    if not info:
        return None
    payload_obj = {
        "pid": info["pid"],
        "vimg": info["play"],
        "player": info["player"],
        "csrf": info["csrf"],
        "csrf_ip": info["csrf_ip"],
        "expires": info["expires"],
        "sec_hash": info["sec_hash"],
    }
    payload_b64 = base64.b64encode(json.dumps(payload_obj, separators=(",", ":")).encode("utf-8")).decode("ascii")
    return {
        "url": f"https://{info['pldm']}/vimpl/{quote(info['gc'], safe='')}",
        "data": {"payload": payload_b64},
    }


def extract_seckey_player_config(page_html: str):
    m = re.search(r'window\.SecKeyPlayerConfig\s*\[\s*["\']([^"\']+)["\']\s*\]\s*=\s*(\{.*?\});', page_html, re.S)
    if not m:
        return None
    try:
        cfg = json.loads(m.group(2))
        return cfg if isinstance(cfg, dict) else None
    except Exception:
        return None


def update_manifest_url_from_auth(stream_url: str, auth_data: dict, fallback_host_id: str = "") -> str:
    p = urlparse(stream_url)
    if not p.scheme or not p.netloc or not p.path:
        return stream_url

    host = p.netloc
    host_id = str(auth_data.get("host_id") or fallback_host_id or "").strip()
    if host_id:
        hm = re.match(r"^s-[a-z0-9-]+(\..+)$", host, re.I)
        if hm:
            host = host_id.lower() + hm.group(1)

    query = parse_qs(p.query, keep_blank_values=True)
    if auth_data.get("device_id"):
        query["u_id"] = [str(auth_data["device_id"])]
    if auth_data.get("session_id"):
        query["session_id"] = [str(auth_data["session_id"])]
    if auth_data.get("scode"):
        query["scode"] = [str(auth_data["scode"])]

    rebuilt_query = urlencode(query, doseq=True)
    return urlunparse((p.scheme, host, p.path, p.params, rebuilt_query, ""))


def authorize_seckey_stream(sess: requests.Session, player_cfg: dict, embed_url: str):
    sec_url_raw = decode_maybe_base64(player_cfg.get("secTokenUrl", ""))
    if not sec_url_raw or not player_cfg.get("sCode"):
        return None

    sec_p = urlparse(sec_url_raw)
    sec_base = f"{sec_p.scheme or 'https'}://{sec_p.netloc or 'seckyes.cc'}{sec_p.path or '/'}"
    query_params = {
        "scode": str(player_cfg.get("sCode", "")),
        "stream": str(player_cfg.get("strUnqId", "")),
        "expires": str(player_cfg.get("expireTs", "")),
        "u_id": str(player_cfg.get("device_id", "")),
        "session_id": str(player_cfg.get("session_id", "")),
        "host_id": str(player_cfg.get("edgeHostId", "")),
    }
    sep = "&" if "?" in sec_base else "?"
    auth_url = f"{sec_base}{sep}{urlencode(query_params)}"

    embed_origin = url_origin(embed_url)
    token_header = player_cfg.get("tokenName") or "X-CSRF-Auth"
    token_header_2 = player_cfg.get("tokenName_2") or "Accept"
    token_value_2 = player_cfg.get("tokenValue_2") or "application/json"
    decoded_csrf = decode_maybe_base64(player_cfg.get("csrf_token", ""))

    headers = {
        "User-Agent": UA,
        token_header_2: token_value_2,
        "Accept-Language": "en-US,en;q=0.9",
        "Cache-Control": "no-cache",
        "Pragma": "no-cache",
        "Origin": embed_origin,
        "Referer": embed_origin + "/",
        "Sec-Fetch-Dest": "empty",
        "Sec-Fetch-Mode": "cors",
        "Sec-Fetch-Site": "cross-site",
    }
    if decoded_csrf:
        headers[token_header] = decoded_csrf

    try:
        r = sess.get(auth_url, headers=headers, timeout=15)
        if r.status_code == 200 and r.text:
            auth_data = r.json()
            if isinstance(auth_data, dict) and auth_data.get("success"):
                return auth_data
    except Exception:
        pass
    return None


def resolve_embed_body_playable(sess: requests.Session, body: str, embed_url: str):
    if not body:
        return None
    embed_origin = url_origin(embed_url)

    player_cfg = extract_seckey_player_config(body)
    if player_cfg and isinstance(player_cfg.get("urlSource"), str) and player_cfg["urlSource"]:
        auth_data = authorize_seckey_stream(sess, player_cfg, embed_url)
        stream_url = html.unescape(decode_maybe_base64(player_cfg["urlSource"])).replace("\\/", "/")
        if isinstance(auth_data, dict):
            stream_url = update_manifest_url_from_auth(stream_url, auth_data, player_cfg.get("edgeHostId", ""))
        return {
            "destination_url": stream_url,
            "request_headers": {
                "User-Agent": UA,
                "Referer": embed_origin + "/",
                "Origin": embed_origin,
            },
        }

    m = re.search(r'https?://[^\s"\'<>]+\.(?:m3u8|ts)[^\s"\'<>]*', body, re.I)
    if m:
        m3u8 = html.unescape(m.group(0)).replace("\\/", "/")
        return {
            "destination_url": m3u8,
            "request_headers": {
                "User-Agent": UA,
                "Referer": embed_origin + "/",
                "Origin": embed_origin,
            },
        }
    return None


def extract_livelive_playable(raw_input: str):
    slug = extract_livelive_slug(raw_input)
    if not slug:
        return None

    sess = requests.Session()
    livelive_url = f"{LIVELIVE_BASE}/live24.html?url={quote(slug, safe='')}"
    sportsframe_url = f"{SPORTSFRAME_BASE}/a/{quote(slug, safe='')}"

    try:
        sess.get(livelive_url, headers={
            "User-Agent": UA,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-GB,en-US;q=0.9,en;q=0.8",
            "Upgrade-Insecure-Requests": "1",
        }, timeout=15)

        res = sess.get(sportsframe_url, headers={
            "User-Agent": UA,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-GB,en-US;q=0.9,en;q=0.8",
            "Referer": livelive_url,
            "Sec-Fetch-Dest": "iframe",
            "Sec-Fetch-Mode": "navigate",
            "Sec-Fetch-Site": "cross-site",
            "Upgrade-Insecure-Requests": "1",
        }, timeout=15)
    except Exception:
        return None

    if res.status_code != 200 or not res.text:
        return None

    page_html = res.text

    m_direct = re.search(r'https?://[^\s"\'<>]+\.m3u8[^\s"\'<>]*', page_html, re.I)
    if m_direct:
        m3u8 = html.unescape(m_direct.group(0)).replace("\\/", "/")
        origin = url_origin(sportsframe_url)
        return {
            "destination_url": m3u8,
            "request_headers": {
                "User-Agent": UA,
                "Referer": origin + "/",
                "Origin": origin,
            },
        }

    embed_url = build_embed_sd0_url(page_html)
    if embed_url:
        embed_url = embed_url.replace("\\/", "/")
        try:
            sd0_res = sess.get(embed_url, headers={
                "User-Agent": UA,
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Accept-Language": "en-US,en;q=0.9",
                "Referer": SPORTSFRAME_BASE + "/",
                "Sec-Fetch-Dest": "iframe",
                "Sec-Fetch-Mode": "navigate",
                "Sec-Fetch-Site": "cross-site",
                "Upgrade-Insecure-Requests": "1",
            }, timeout=15)
            resolved = resolve_embed_body_playable(sess, sd0_res.text, embed_url)
            if resolved:
                return resolved
        except Exception:
            pass

        v4_post = build_embed_v4_post(page_html)
        if v4_post:
            try:
                v4_res = sess.post(v4_post["url"], data=v4_post["data"], headers={
                    "User-Agent": UA,
                    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                    "Accept-Language": "en-US,en;q=0.9",
                    "Content-Type": "application/x-www-form-urlencoded",
                    "Origin": SPORTSFRAME_BASE,
                    "Referer": SPORTSFRAME_BASE + "/",
                    "Sec-Fetch-Dest": "iframe",
                    "Sec-Fetch-Mode": "navigate",
                    "Sec-Fetch-Site": "cross-site",
                    "Upgrade-Insecure-Requests": "1",
                }, timeout=15)
                v4_resolved = resolve_embed_body_playable(sess, v4_res.text, v4_post["url"])
                if v4_resolved:
                    return v4_resolved
            except Exception:
                pass

    return None


def extract_stream_info(url: str):
    raw = str(url or "").replace("\\/", "/").strip()
    if not raw:
        return None

    test_player = extract_livelive_test_player(raw)
    if test_player is not None:
        return test_player

    decoded = unquote(raw).replace("\\/", "/")

    test_player_dec = extract_livelive_test_player(decoded)
    if test_player_dec is not None:
        return test_player_dec

    if is_playlist_url(decoded):
        origin = url_origin(decoded)
        return {
            "destination_url": decoded,
            "request_headers": {
                "User-Agent": UA,
                "Referer": origin + "/",
                "Origin": origin,
            },
        }

    if re.search(r"(?:livelive24\.st|sportsframe\.me|embedsports\.me)", decoded, re.I) or "://" not in decoded:
        return extract_livelive_playable(decoded)

    return None


# ==================== FEED & PLAYLIST GENERATOR ====================

def fetch_feed(url: str):
    headers = {
        "User-Agent": UA,
        "Accept": "application/json, text/plain, */*",
        "Cache-Control": "no-cache, no-store, must-revalidate",
        "Pragma": "no-cache",
        "Referer": "https://livelive24.com/",
    }
    try:
        resp = requests.get(url, headers=headers, timeout=25)
        if resp.status_code == 200 and resp.text.strip():
            decoded = resp.json()
            if isinstance(decoded, dict) and isinstance(decoded.get("events"), list):
                events = decoded["events"]
            elif isinstance(decoded, list):
                events = decoded
            else:
                events = None
            if isinstance(events, list):
                atomic_write(CACHE_JSON, json.dumps(events, ensure_ascii=False))
                return events
    except Exception as exc:
        print(f"[WARN] Feed fetch failed: {exc}")

    if os.path.exists(CACHE_JSON):
        try:
            with open(CACHE_JSON, "r", encoding="utf-8") as f:
                cached = json.load(f)
            if isinstance(cached, list):
                return cached
        except Exception:
            pass
    return None


def parse_event_timestamp(raw_date):
    if raw_date is None or raw_date == "":
        return None
    if isinstance(raw_date, (int, float)) or (isinstance(raw_date, str) and raw_date.strip().isdigit()):
        ts = int(float(raw_date))
        if ts > 9_999_999_999:
            ts //= 1000
        return ts if ts > 0 else None

    s = str(raw_date).strip()
    iso_str = s[:-1] + "+00:00" if s.endswith("Z") else s
    try:
        dt = datetime.fromisoformat(iso_str)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=ZoneInfo(FEED_TIMEZONE))
        return int(dt.timestamp())
    except ValueError:
        pass

    for fmt in (
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y/%m/%d %H:%M:%S",
        "%Y/%m/%d %H:%M",
        "%B %d, %Y %I:%M %p",
        "%b %d, %Y %I:%M %p",
    ):
        try:
            dt = datetime.strptime(s, fmt).replace(tzinfo=ZoneInfo(FEED_TIMEZONE))
            return int(dt.timestamp())
        except ValueError:
            continue
    return None


def resolve_event_state(event: dict, event_ts) -> str:
    status = str(event.get("status") or "").strip().lower()
    is_live_flag = bool(event.get("live"))
    now = int(time.time())

    if status in {"ended", "finished", "completed", "cancelled"}:
        return "ended"
    if event_ts is not None:
        if now > (event_ts + LIVE_MAX_HOURS * 3600):
            return "ended"
        if now < (event_ts - LIVE_GRACE_MIN * 60):
            return "upcoming"
        return "live"
    if status == "live" or is_live_flag:
        return "live"
    return "upcoming"


def resolve_event_logo(event: dict, src: dict) -> str:
    candidates = [
        src.get("logo"),
        src.get("icon"),
        event.get("logo"),
        event.get("image"),
        event.get("thumb"),
        event.get("thumbnail"),
        event.get("poster"),
        event.get("banner"),
        event.get("homeLogo"),
        event.get("team1Logo"),
        event.get("awayLogo"),
        event.get("team2Logo"),
    ]
    for url in candidates:
        u = str(url or "").strip()
        if re.match(r"^https?://", u, re.IGNORECASE):
            return clean_m3u_text(u)

    cat = str(event.get("category") or event.get("sport") or "").strip().lower()
    for key, logo_url in CATEGORY_LOGOS.items():
        if key != "default" and cat and key in cat:
            return logo_url
    return CATEGORY_LOGOS["default"]


def generate_playlist():
    events = fetch_feed(FEED_URL)
    if not isinstance(events, list):
        raise RuntimeError("Failed to fetch JSON feed and no cache available.")

    rank = {"live": 1, "upcoming": 2, "ended": 3}

    def sort_key(ev):
        if not isinstance(ev, dict):
            return (9, 0)
        ts = parse_event_timestamp(ev.get("date") or ev.get("startTime") or ev.get("time"))
        state = resolve_event_state(ev, ts)
        return (rank.get(state, 9), ts or 0)

    events.sort(key=sort_key)

    raw_urls = set()
    for event in events:
        if not isinstance(event, dict) or not isinstance(event.get("sources"), list):
            continue
        ts = parse_event_timestamp(event.get("date") or event.get("startTime") or event.get("time"))
        state = resolve_event_state(event, ts)
        if state == "ended" and not INCLUDE_ENDED:
            continue
        for src in event["sources"]:
            if isinstance(src, dict):
                raw_url = str(src.get("url") or src.get("streamUrl") or "").strip()
                if raw_url:
                    raw_urls.add(raw_url)

    resolved_map = {}
    if raw_urls:
        print(f"[INFO] Extracting direct streams for {len(raw_urls)} source(s)...")
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            futures = {pool.submit(extract_stream_info, u): u for u in raw_urls}
            for fut in as_completed(futures):
                u = futures[fut]
                try:
                    resolved_map[u] = fut.result()
                except Exception:
                    resolved_map[u] = None

    tz = ZoneInfo(TIMEZONE)
    lines = ["#EXTM3U"]
    live_count = 0
    up_count = 0
    ch_count = 0
    failed_count = 0
    seen_entries = set()

    for event in events:
        if not isinstance(event, dict) or not isinstance(event.get("sources"), list) or not event["sources"]:
            continue

        raw_date = event.get("date") or event.get("startTime") or event.get("time")
        event_ts = parse_event_timestamp(raw_date)
        state = resolve_event_state(event, event_ts)

        if state == "ended" and not INCLUDE_ENDED:
            continue

        if state == "live":
            status_badge = "[LIVE]"
            is_live_attr = "true"
        elif state == "upcoming":
            status_badge = "[UPCOMING]"
            is_live_attr = "false"
        else:
            status_badge = "[ENDED]"
            is_live_attr = "false"

        time_str = (
            datetime.fromtimestamp(event_ts, tz=timezone.utc).astimezone(tz).strftime(TIME_FORMAT)
            if event_ts is not None
            else "TBA"
        )
        title = clean_m3u_text(event.get("title") or "Untitled Event")
        category = clean_m3u_text(event.get("category") or event.get("sport") or "Sports")
        tournament = clean_m3u_text(event.get("tournament") or event.get("league") or "")
        group_title = f"{category} - {tournament}" if tournament else category

        emitted = 0
        for idx, src in enumerate(event["sources"]):
            if not isinstance(src, dict):
                continue
            raw_url = str(src.get("url") or src.get("streamUrl") or "").strip()
            if not raw_url:
                continue

            dedup_key = f"{title.lower()}|{raw_url}"
            if dedup_key in seen_entries:
                continue
            seen_entries.add(dedup_key)

            info = resolved_map.get(raw_url)
            if not info or not info.get("destination_url") or not is_playlist_url(info["destination_url"]):
                failed_count += 1
                continue

            dest_url = info["destination_url"]
            req_headers = info.get("request_headers") or {}
            ch_name = clean_m3u_text(src.get("channelName") or src.get("name") or f"Stream {idx + 1}")
            logo_url = resolve_event_logo(event, src)
            display_title = f"{status_badge} {time_str} - {title} ({ch_name})"

            ua = req_headers.get("User-Agent", UA)
            ref = req_headers.get("Referer", "")
            orig = req_headers.get("Origin", "")

            pipe_parts = []
            if ref:
                pipe_parts.append(f"Referer={quote(ref, safe=':/')}")
            if orig:
                pipe_parts.append(f"Origin={quote(orig, safe=':/')}")
            if ua:
                pipe_parts.append(f"User-Agent={quote(ua, safe='')}")
            pipe_suffix = ("|" + "&".join(pipe_parts)) if pipe_parts else ""

            lines.append(
                f'#EXTINF:-1 tvg-id="" tvg-name="{display_title}" '
                f'group-title="{group_title}" tvg-logo="{logo_url}" '
                f'http-referrer="{ref}" http-user-agent="{ua}" '
                f'live="{is_live_attr}",{display_title}'
            )
            if ua:
                lines.append(f"#EXTVLCOPT:http-user-agent={ua}")
            if ref:
                lines.append(f"#EXTVLCOPT:http-referrer={ref}")
            if orig:
                lines.append(f"#EXTVLCOPT:http-origin={orig}")
            lines.append(f"{dest_url}{pipe_suffix}")
            ch_count += 1
            emitted += 1

        if emitted > 0:
            if state == "live":
                live_count += 1
            elif state == "upcoming":
                up_count += 1

    atomic_write(OUTPUT_M3U, "\n".join(lines) + "\n")
    now_local = datetime.now(tz).strftime("%Y-%m-%d %H:%M:%S")
    print(
        f"[OK] Generated {OUTPUT_M3U} | Live: {live_count} | "
        f"Upcoming: {up_count} | Streams: {ch_count} | "
        f"Skipped/Failed: {failed_count} ({now_local} {TIMEZONE})"
    )


if __name__ == "__main__":
    generate_playlist()
