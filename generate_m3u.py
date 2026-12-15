import base64
import html
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from urllib.parse import parse_qs, urlencode, urlparse, urlunparse
from zoneinfo import ZoneInfo

import requests

# ==================== CONFIGURATION ====================
FEED_URL       = os.getenv("FEED_URL", "https://livelive24.com/test/ntv/ntv.json")
OUTPUT_M3U     = os.getenv("OUTPUT_M3U", "playlist.m3u")
CACHE_JSON     = os.getenv("CACHE_JSON", "ntv_cache.json")
TIMEZONE       = os.getenv("TIMEZONE", "Asia/Karachi")
FEED_TIMEZONE  = os.getenv("FEED_TIMEZONE", "UTC")
TIME_FORMAT    = "%I:%M %p"
LIVE_GRACE_MIN = 30
LIVE_MAX_HOURS = 12
INCLUDE_ENDED  = False
MAX_WORKERS    = 8

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
)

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


def clean_m3u_text(val) -> str:
    text = html.unescape(str(val or "")).strip()
    text = text.replace("\r", " ").replace("\n", " ").replace('"', "'")
    return re.sub(r"\s+", " ", text)


def atomic_write(filepath: str, content: str):
    tmp_file = f"{filepath}.tmp.{os.getpid()}"
    with open(tmp_file, "w", encoding="utf-8", newline="\n") as f:
        f.write(content)
    os.replace(tmp_file, filepath)


def decode_maybe_b64(val) -> str:
    if isinstance(val, list) and all(isinstance(x, int) and 0 <= x <= 127 for x in val):
        try:
            return base64.b64decode("".join(chr(x) for x in val)).decode("utf-8", errors="ignore").strip()
        except Exception:
            return ""
    s = str(val or "").strip()
    if not s or re.match(r"^(?:https?://|/|\.{1,2}/)", s, re.I):
        return s
    try:
        dec = base64.b64decode(s).decode("utf-8", errors="ignore").strip()
        if dec and all(32 <= ord(ch) <= 126 for ch in dec):
            return dec
    except Exception:
        pass
    return s


def extract_slug(raw_val: str) -> str:
    s = str(raw_val or "").strip()
    if not s:
        return ""
    if re.match(r"^https?://", s, re.I):
        p = urlparse(s)
        qs = parse_qs(p.query)
        if qs.get("url"):
            return extract_slug(qs["url"][0])
        parts = [x for x in p.path.split("/") if x]
        return parts[-1] if parts else ""
    s = s.split("?")[0].split("#")[0]
    parts = [x for x in s.split("/") if x]
    return parts[-1] if parts else ""


def extract_events_list(decoded):
    if isinstance(decoded, list):
        return decoded
    if isinstance(decoded, dict):
        for key in ("events", "data", "matches", "schedule", "items", "streams", "channels"):
            if isinstance(decoded.get(key), list):
                return decoded[key]
        vals = [v for v in decoded.values() if isinstance(v, dict)]
        if vals:
            return vals
    return None


def extract_event_sources(event: dict) -> list[dict]:
    for key in ("sources", "streams", "channels", "links", "urls", "servers"):
        val = event.get(key)
        if isinstance(val, list) and val:
            out = []
            for item in val:
                if isinstance(item, dict):
                    out.append(item)
                elif isinstance(item, str) and item.strip():
                    out.append({"url": item.strip()})
            if out:
                return out

    for u_key in ("url", "streamUrl", "stream_url", "slug", "link", "href"):
        val = str(event.get(u_key) or "").strip()
        if val:
            return [event]
    return []


def resolve_seckey_stream(slug_or_url: str) -> dict | None:
    """
    Resolves slug -> sportsframe.me/a/<slug> -> posamari.me/sd0embed/<gc> -> seckyes.cc handshake -> verified #EXTM3U URL
    """
    raw = str(slug_or_url or "").strip()
    if not raw:
        return None

    if re.match(r"^https?://", raw, re.I) and (".m3u8" in raw or ".mpd" in raw):
        p = urlparse(raw)
        orig = f"{p.scheme}://{p.netloc}"
        return {"url": raw, "referer": f"{orig}/", "origin": orig}

    slug = extract_slug(raw)
    if not slug:
        return None

    sess = requests.Session()
    sess.headers.update({
        "User-Agent": UA,
        "Accept-Language": "en-US,en;q=0.9",
    })

    # Step 1: Fetch wrapper iframe page on sportsframe.me / embedsports.me
    frame_html = ""
    frame_url = ""
    livelive_ref = f"https://livelive24.st/live24.html?url={slug}"

    for host in ("https://sportsframe.me", "https://embedsports.me"):
        cand_url = f"{host}/a/{slug}"
        try:
            r = sess.get(
                cand_url,
                headers={
                    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                    "Referer": livelive_ref,
                    "Sec-Fetch-Dest": "iframe",
                    "Sec-Fetch-Mode": "navigate",
                    "Sec-Fetch-Site": "cross-site",
                },
                timeout=12,
            )
            if r.status_code == 200 and "siteConfig" in r.text:
                frame_html = r.text
                frame_url = r.url
                break
        except Exception:
            continue

    if not frame_html:
        return None

    m_tag = re.search(r"<script[^>]+data-pldm[^>]*>", frame_html, re.I)
    if not m_tag:
        return None
    tag = m_tag.group(0)

    def attr(name: str, default: str = "") -> str:
        m = re.search(rf'{name}\s*=\s*["\']([^"\']+)["\']', tag, re.I)
        return m.group(1).strip() if m else default

    pldm = attr("data-pldm")
    pid = attr("data-pid")
    play = attr("data-play")
    gc = attr("data-gc", "sports")
    player = attr("data-player", "jw")

    m_cfg = re.search(r"const\s+siteConfig\s*=\s*(\{.*?\});", frame_html, re.S)
    if not (pldm and pid and play and m_cfg):
        return None

    try:
        site_cfg = json.loads(m_cfg.group(1))
    except Exception:
        return None

    # Step 2: Fetch player embed HTML (e.g. https://posamari.me/sd0embed/football?...)
    embed_base = f"https://{pldm}"
    embed_params = {
        "pid": pid,
        "v": play,
        "player": player,
        "csrf": site_cfg.get("csrf", ""),
        "csrf_ip": site_cfg.get("csrf_ip", ""),
        "expires": site_cfg.get("sec_expires", ""),
        "sec_hash": site_cfg.get("sec_hash", ""),
    }
    embed_url = f"{embed_base}/sd0embed/{gc}?{urlencode(embed_params)}"
    frame_origin = f"{urlparse(frame_url).scheme}://{urlparse(frame_url).netloc}/"

    try:
        r2 = sess.get(
            embed_url,
            headers={
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Referer": frame_origin,
                "Sec-Fetch-Dest": "iframe",
                "Sec-Fetch-Mode": "navigate",
                "Sec-Fetch-Site": "cross-site",
            },
            timeout=12,
        )
        if r2.status_code != 200:
            return None
        embed_html = r2.text
    except Exception:
        return None

    m_sec = re.search(
        r'window\.SecKeyPlayerConfig\[["\'][^"\']+["\']\]\s*=\s*(\{.*?\});',
        embed_html,
        re.S,
    )
    if not m_sec:
        return None

    try:
        sec_cfg = json.loads(m_sec.group(1))
    except Exception:
        return None

    url_source = decode_maybe_b64(sec_cfg.get("urlSource", ""))
    sec_token_url = decode_maybe_b64(sec_cfg.get("secTokenUrl", ""))
    csrf_tok = decode_maybe_b64(sec_cfg.get("csrf_token", ""))

    if not url_source:
        return None

    # Step 3: Authorize session on secTokenUrl (e.g. https://seckyes.cc)
    device_id = str(sec_cfg.get("device_id") or "")
    if sec_token_url and csrf_tok:
        token_params = {
            "scode": sec_cfg.get("sCode", ""),
            "stream": sec_cfg.get("strUnqId", ""),
            "expires": sec_cfg.get("expireTs", ""),
            "u_id": device_id,
            "session_id": sec_cfg.get("session_id", ""),
            "host_id": sec_cfg.get("edgeHostId", ""),
        }
        token_req_url = f"{sec_token_url.rstrip('/')}/?{urlencode(token_params)}"
        tok_headers = {
            sec_cfg.get("tokenName_2") or "Accept": sec_cfg.get("tokenValue_2") or "application/json",
            sec_cfg.get("tokenName") or "X-CSRF-Auth": csrf_tok,
            "Origin": embed_base,
            "Referer": f"{embed_base}/",
            "Cache-Control": "no-cache",
            "Pragma": "no-cache",
            "Sec-Fetch-Dest": "empty",
            "Sec-Fetch-Mode": "cors",
            "Sec-Fetch-Site": "cross-site",
        }
        try:
            r3 = sess.get(token_req_url, headers=tok_headers, timeout=10)
            if r3.status_code == 200:
                tok_data = r3.json()
                if tok_data.get("success") and tok_data.get("device_id"):
                    device_id = str(tok_data["device_id"])
        except Exception:
            pass

    # Step 4: Set u_id on urlSource
    parsed_src = urlparse(url_source)
    q_dict = parse_qs(parsed_src.query, keep_blank_values=True)
    if device_id:
        q_dict["u_id"] = [device_id]
    final_stream_url = urlunparse((
        parsed_src.scheme,
        parsed_src.netloc,
        parsed_src.path,
        parsed_src.params,
        urlencode(q_dict, doseq=True),
        parsed_src.fragment,
    ))

    # Step 5: Verify the resolved manifest returns #EXTM3U (not 403 JSON/HTML)
    stream_headers = {
        "User-Agent": UA,
        "Referer": f"{embed_base}/",
        "Origin": embed_base,
    }
    try:
        chk = sess.get(final_stream_url, headers=stream_headers, timeout=10, stream=True)
        first_bytes = next(chk.iter_content(chunk_size=512), b"")
        chk.close()
        body_head = first_bytes.decode("utf-8", errors="ignore").lstrip()
        if chk.status_code not in (200, 206) or not body_head.startswith("#EXTM3U"):
            print(f"[WARN] Manifest check failed ({chk.status_code}) for {slug}: {body_head[:120]}")
            return None
    except Exception as exc:
        print(f"[WARN] Manifest request error for {slug}: {exc}")
        return None

    return {
        "url": final_stream_url,
        "referer": f"{embed_base}/",
        "origin": embed_base,
    }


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
        print(f"[INFO] Feed HTTP {resp.status_code} ({len(resp.content)} bytes)")
        if resp.status_code == 200 and resp.text.strip():
            decoded = resp.json()
            events = extract_events_list(decoded)
            if isinstance(events, list):
                atomic_write(CACHE_JSON, json.dumps(decoded, indent=2, ensure_ascii=False))
                return events
    except Exception as exc:
        print(f"[WARN] Upstream fetch failed: {exc}")

    if os.path.exists(CACHE_JSON):
        try:
            with open(CACHE_JSON, "r", encoding="utf-8") as f:
                cached = json.load(f)
            events = extract_events_list(cached)
            if isinstance(events, list):
                print("[INFO] Using cached JSON fallback.")
                return events
        except Exception as exc:
            print(f"[WARN] Cache read failed: {exc}")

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
    status = str(event.get("status") or event.get("state") or "").strip().lower()
    is_live_flag = bool(event.get("live") or event.get("is_live") or event.get("isLive"))
    now = int(time.time())

    if status in {"ended", "finished", "completed", "cancelled", "past"}:
        return "ended"
    if status == "live" or is_live_flag:
        return "live"
    if event_ts is not None:
        if now > (event_ts + LIVE_MAX_HOURS * 3600):
            return "ended"
        if now < (event_ts - LIVE_GRACE_MIN * 60):
            return "upcoming"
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

    cat = str(event.get("category") or event.get("sport") or event.get("group") or "").strip().lower()
    for key, logo_url in CATEGORY_LOGOS.items():
        if key != "default" and cat and key in cat:
            return logo_url
    return CATEGORY_LOGOS["default"]


def generate_playlist():
    events = fetch_feed(FEED_URL)
    if not isinstance(events, list):
        raise RuntimeError("Failed to fetch JSON feed and no cache available.")

    print(f"[INFO] Raw items in feed: {len(events)}")
    if events and isinstance(events[0], dict):
        print(f"[INFO] Sample item keys: {list(events[0].keys())}")

    rank = {"live": 1, "upcoming": 2, "ended": 3}

    def sort_key(ev):
        if not isinstance(ev, dict):
            return (9, 0)
        raw_d = ev.get("date") or ev.get("startTime") or ev.get("start_time") or ev.get("start") or ev.get("time")
        ts = parse_event_timestamp(raw_d)
        state = resolve_event_state(ev, ts)
        return (rank.get(state, 9), ts or 0)

    events.sort(key=sort_key)

    raw_targets = set()
    for event in events:
        if not isinstance(event, dict):
            continue
        raw_date = event.get("date") or event.get("startTime") or event.get("start_time") or event.get("start") or event.get("time")
        state = resolve_event_state(event, parse_event_timestamp(raw_date))
        if state == "ended" and not INCLUDE_ENDED:
            continue
        for src in extract_event_sources(event):
            raw_val = str(
                src.get("url")
                or src.get("streamUrl")
                or src.get("stream_url")
                or src.get("slug")
                or src.get("link")
                or src.get("href")
                or ""
            ).strip()
            if raw_val:
                raw_targets.add(raw_val)

    resolved_cache = {}
    if raw_targets:
        print(f"[INFO] Resolving {len(raw_targets)} stream slug(s)...")
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            futures = {pool.submit(resolve_seckey_stream, t): t for t in raw_targets}
            for fut in as_completed(futures):
                t = futures[fut]
                try:
                    resolved_cache[t] = fut.result()
                except Exception:
                    resolved_cache[t] = None

    tz = ZoneInfo(TIMEZONE)
    lines = ["#EXTM3U"]
    live_count = 0
    up_count = 0
    ch_count = 0
    unresolved_count = 0
    seen_entries = set()

    for event in events:
        if not isinstance(event, dict):
            continue
        sources = extract_event_sources(event)
        if not sources:
            continue

        raw_date = event.get("date") or event.get("startTime") or event.get("start_time") or event.get("start") or event.get("time")
        event_ts = parse_event_timestamp(raw_date)
        state = resolve_event_state(event, event_ts)

        if state == "ended" and not INCLUDE_ENDED:
            continue

        status_badge = "[LIVE]" if state == "live" else ("[UPCOMING]" if state == "upcoming" else "[ENDED]")
        is_live_attr = "true" if state == "live" else "false"
        time_str = (
            datetime.fromtimestamp(event_ts, tz=timezone.utc).astimezone(tz).strftime(TIME_FORMAT)
            if event_ts is not None
            else "TBA"
        )

        title = clean_m3u_text(event.get("title") or event.get("name") or event.get("match") or "Untitled Event")
        category = clean_m3u_text(event.get("category") or event.get("sport") or event.get("group") or "Sports")
        tournament = clean_m3u_text(event.get("tournament") or event.get("league") or "")
        group_title = f"{category} - {tournament}" if tournament else category

        emitted_for_event = 0
        for idx, src in enumerate(sources):
            raw_val = str(
                src.get("url")
                or src.get("streamUrl")
                or src.get("stream_url")
                or src.get("slug")
                or src.get("link")
                or src.get("href")
                or ""
            ).strip()
            if not raw_val:
                continue

            resolved = resolved_cache.get(raw_val)
            if not resolved or not resolved.get("url"):
                unresolved_count += 1
                continue

            stream_url = resolved["url"]
            dedup_key = f"{title.lower()}|{stream_url}"
            if dedup_key in seen_entries:
                continue
            seen_entries.add(dedup_key)

            ch_name = clean_m3u_text(src.get("channelName") or src.get("name") or src.get("label") or f"Stream {idx + 1}")
            logo_url = resolve_event_logo(event, src)

            display_title = f"{status_badge} {time_str} - {title} ({ch_name})"
            lines.append(
                f'#EXTINF:-1 tvg-id="" tvg-name="{display_title}" '
                f'group-title="{group_title}" tvg-logo="{logo_url}" '
                f'live="{is_live_attr}",{display_title}'
            )
            lines.append(f"#EXTVLCOPT:http-user-agent={UA}")
            lines.append(f"#EXTVLCOPT:http-referer={resolved['referer']}")
            lines.append(f"#EXTVLCOPT:http-origin={resolved['origin']}")
            lines.append("#KODIPROP:inputstream.adaptive.manifest_type=hls")
            lines.append(stream_url)
            ch_count += 1
            emitted_for_event += 1

        if emitted_for_event > 0:
            if state == "live":
                live_count += 1
            elif state == "upcoming":
                up_count += 1

    atomic_write(OUTPUT_M3U, "\n".join(lines) + "\n")
    now_local = datetime.now(tz).strftime("%Y-%m-%d %H:%M:%S")
    print(
        f"[OK] Generated {OUTPUT_M3U} | Live: {live_count} | "
        f"Upcoming: {up_count} | Streams: {ch_count} | "
        f"Unresolved: {unresolved_count} ({now_local} {TIMEZONE})"
    )


if __name__ == "__main__":
    generate_playlist()
