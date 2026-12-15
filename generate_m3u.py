import html
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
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
MAX_WORKERS    = 12

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
)

STREAM_HEADERS = {
    "User-Agent": UA,
    "Referer": "https://livelive24.com/",
    "Origin": "https://livelive24.com",
}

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


def extract_events_list(decoded):
    if isinstance(decoded, list):
        return decoded
    if isinstance(decoded, dict):
        for key in ("events", "data", "matches", "schedule", "items", "streams", "channels"):
            if isinstance(decoded.get(key), list):
                return decoded[key]
        # Handle dict keyed by category or event ID
        vals = [v for v in decoded.values() if isinstance(v, dict)]
        if vals:
            return vals
    return None


def extract_event_sources(event: dict) -> list[dict]:
    for key in ("sources", "streams", "channels", "links", "urls", "servers"):
        val = event.get(key)
        if isinstance(val, list) and val:
            normalized = []
            for item in val:
                if isinstance(item, dict):
                    normalized.append(item)
                elif isinstance(item, str) and item.strip().startswith(("http://", "https://")):
                    normalized.append({"url": item.strip()})
            if normalized:
                return normalized

    # Fallback: single direct stream URL stored on the event object itself
    for u_key in ("url", "streamUrl", "stream_url", "m3u8", "mpd", "file", "src", "link"):
        u = str(event.get(u_key) or "").strip()
        if u.startswith(("http://", "https://")):
            return [event]

    return []


def extract_source_url(src: dict) -> str:
    for key in ("url", "streamUrl", "stream_url", "m3u8", "mpd", "file", "src", "link", "hls", "dash"):
        val = str(src.get(key) or "").strip()
        if val.startswith(("http://", "https://")):
            return val
    return ""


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
            print(f"[WARN] Unexpected JSON root type: {type(decoded).__name__} | keys={list(decoded.keys()) if isinstance(decoded, dict) else 'N/A'}")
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


def is_live_stream_available(raw_url: str, headers: dict) -> bool:
    if not raw_url:
        return False
    try:
        resp = requests.get(
            raw_url,
            headers=headers,
            timeout=8,
            allow_redirects=True,
            stream=True,
        )
        code = resp.status_code
        if code in (404, 410):
            resp.close()
            return False
        if code not in (200, 206):
            resp.close()
            return True

        chunk = next(resp.iter_content(chunk_size=2048), b"")
        resp.close()
        text = chunk.decode("utf-8", errors="ignore").lstrip()
        if not text:
            return False

        low = text.lower()
        if low.startswith("<!doctype") or low.startswith("<html") or "404 not found" in low:
            return False
        if text.startswith("#EXTM3U") or "<MPD" in text or "<?xml" in text:
            return True
    except Exception:
        return True

    return True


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
        "%d-%m-%Y %H:%M:%S",
        "%d-%m-%Y %H:%M",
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


def build_source_headers(src: dict) -> dict:
    hdrs = dict(STREAM_HEADERS)
    if isinstance(src.get("headers"), dict):
        for k, v in src["headers"].items():
            if v:
                hdrs[str(k)] = str(v)
    if src.get("referer"):
        hdrs["Referer"] = str(src["referer"])
    if src.get("origin"):
        hdrs["Origin"] = str(src["origin"])
    if src.get("userAgent") or src.get("user-agent"):
        hdrs["User-Agent"] = str(src.get("userAgent") or src.get("user-agent"))
    return hdrs


def generate_playlist():
    events = fetch_feed(FEED_URL)
    if not isinstance(events, list):
        raise RuntimeError("Failed to fetch JSON feed and no cache available.")

    print(f"[INFO] Total raw items in feed: {len(events)}")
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

    live_check_targets = {}
    for event in events:
        if not isinstance(event, dict):
            continue
        sources = extract_event_sources(event)
        if not sources:
            continue
        raw_date = event.get("date") or event.get("startTime") or event.get("start_time") or event.get("start") or event.get("time")
        event_ts = parse_event_timestamp(raw_date)
        if resolve_event_state(event, event_ts) != "live":
            continue
        for src in sources:
            raw_url = extract_source_url(src)
            if raw_url and raw_url not in live_check_targets:
                live_check_targets[raw_url] = build_source_headers(src)

    live_status_cache = {}
    if live_check_targets:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            futures = {
                pool.submit(is_live_stream_available, raw_url, hdrs): raw_url
                for raw_url, hdrs in live_check_targets.items()
            }
            for fut in as_completed(futures):
                raw_url = futures[fut]
                try:
                    live_status_cache[raw_url] = fut.result()
                except Exception:
                    live_status_cache[raw_url] = True

    tz = ZoneInfo(TIMEZONE)
    lines = ["#EXTM3U"]
    live_count = 0
    up_count = 0
    ch_count = 0
    skipped_ended = 0
    skipped_no_sources = 0
    skipped_live_404 = 0
    seen_entries = set()

    for event in events:
        if not isinstance(event, dict):
            continue
        sources = extract_event_sources(event)
        if not sources:
            skipped_no_sources += 1
            continue

        raw_date = event.get("date") or event.get("startTime") or event.get("start_time") or event.get("start") or event.get("time")
        event_ts = parse_event_timestamp(raw_date)
        state = resolve_event_state(event, event_ts)

        if state == "ended" and not INCLUDE_ENDED:
            skipped_ended += 1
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

        if event_ts is not None:
            time_str = datetime.fromtimestamp(event_ts, tz=timezone.utc).astimezone(tz).strftime(TIME_FORMAT)
        else:
            time_str = "TBA"

        title = clean_m3u_text(event.get("title") or event.get("name") or event.get("match") or "Untitled Event")
        category = clean_m3u_text(event.get("category") or event.get("sport") or event.get("group") or "Sports")
        tournament = clean_m3u_text(event.get("tournament") or event.get("league") or "")
        group_title = f"{category} - {tournament}" if tournament else category

        emitted_for_event = 0
        for idx, src in enumerate(sources):
            raw_url = extract_source_url(src)
            if not raw_url:
                continue

            if state == "live" and not live_status_cache.get(raw_url, True):
                skipped_live_404 += 1
                print(f"[SKIP 404 LIVE] {title} -> {raw_url}")
                continue

            dedup_key = f"{title.lower()}|{raw_url}"
            if dedup_key in seen_entries:
                continue
            seen_entries.add(dedup_key)

            ch_name = clean_m3u_text(src.get("channelName") or src.get("name") or src.get("label") or f"Stream {idx + 1}")
            logo_url = resolve_event_logo(event, src)
            src_headers = build_source_headers(src)

            display_title = f"{status_badge} {time_str} - {title} ({ch_name})"
            lines.append(
                f'#EXTINF:-1 tvg-id="" tvg-name="{display_title}" '
                f'group-title="{group_title}" tvg-logo="{logo_url}" '
                f'live="{is_live_attr}",{display_title}'
            )
            for hk, hv in src_headers.items():
                if hk.lower() in {"user-agent", "referer", "origin"}:
                    lines.append(f"#EXTVLCOPT:http-{hk.lower()}={hv}")
            lines.append(raw_url)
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
        f"Skipped ended: {skipped_ended} | Skipped no_sources: {skipped_no_sources} | "
        f"Skipped 404 live: {skipped_live_404} ({now_local} {TIMEZONE})"
    )


if __name__ == "__main__":
    generate_playlist()
