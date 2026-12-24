"""
Chromecast notifier — rule evaluation, image generation, and Cast dispatch.

Preferences and rules are read from the DB at each trigger call so UI changes
take effect immediately without a restart.

Flow:
  main.py broadcast loop → cast.check(aircraft_snapshot)
    → rule match + time gate + cooldown check
    → if cast idle: dispatch immediately; if busy: store as pending (last-in wins)
    → _cast_worker() loop: generate token, send Cast command, wait, then check pending
    → Chromecast fetches /api/cast/display/<token>
    → /api/cast/display/<token> renders JPEG via Pillow (photo + data overlay + route)
"""

import io
import json
import logging
import ssl
import threading
import time
import urllib.request
import uuid
from datetime import datetime

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Token store — maps token → (aircraft_snapshot, expiry_ts)
# Tokens expire after 90 s (plenty for Chromecast to fetch) or on first use.
# ---------------------------------------------------------------------------
_TOKEN_TTL = 90
_tokens: dict[str, tuple[dict, float]] = {}
_token_lock = threading.Lock()


def _expire_tokens_locked(now: float | None = None) -> None:
    if now is None:
        now = time.monotonic()
    expired = [t for t, (_, exp) in _tokens.items() if now > exp]
    for t in expired:
        _tokens.pop(t, None)


def _store_token(aircraft: dict) -> str:
    token = uuid.uuid4().hex
    now = time.monotonic()
    with _token_lock:
        _tokens[token] = (aircraft, now + _TOKEN_TTL)
        _expire_tokens_locked(now)
    return token


def consume_token(token: str) -> dict | None:
    """Return aircraft snapshot and remove token. Returns None if expired/unknown."""
    now = time.monotonic()
    with _token_lock:
        _expire_tokens_locked(now)
        entry = _tokens.pop(token, None)
        if entry is None:
            return None
        snapshot, expiry = entry
        if now > expiry:
            return None
        return snapshot


def _expire_tokens() -> None:
    with _token_lock:
        _expire_tokens_locked()


# ---------------------------------------------------------------------------
# Live snapshot — updated every broadcast cycle so the display worker can
# check whether a triggered aircraft is still visible.
# Assignment is GIL-atomic; we copy the list to avoid mid-iteration replacement.
# ---------------------------------------------------------------------------
_current_snapshot: list[dict] = []


# ---------------------------------------------------------------------------
# Cooldown — prevent re-notifying the same ICAO within the configured window
# ---------------------------------------------------------------------------
_cooldown: dict[str, float] = {}  # icao → last_cast_ts


def _on_cooldown(icao: str, cooldown_minutes: int) -> bool:
    last = _cooldown.get(icao)
    if last is None:
        return False
    if (time.time() - last) >= (cooldown_minutes * 60):
        del _cooldown[icao]   # prune expired entry so dict stays bounded
        return False
    return True


def _mark_cast(icao: str) -> None:
    _cooldown[icao] = time.time()


# ---------------------------------------------------------------------------
# Serialized cast queue — one active session + one pending slot (last-in wins)
# A threading.Event signals the worker thread to pick up the pending aircraft.
# ---------------------------------------------------------------------------
_cast_lock      = threading.Lock()
_cast_busy      = False          # True while a _cast() session is running
_cast_pending:  dict | None = None   # aircraft snapshot waiting to be cast
_cast_event     = threading.Event()  # set when a pending item is ready


def _enqueue(aircraft: dict, lan_url: str, device_name: str,
             display_seconds: int) -> None:
    """Schedule aircraft for casting. If idle, start worker; if busy, replace pending."""
    global _cast_busy, _cast_pending

    with _cast_lock:
        _cast_pending = aircraft
        if _cast_busy:
            # Worker is already running; it will pick up _cast_pending when done.
            _cast_event.set()
            return
        _cast_busy = True

    # Start worker thread — it drains the pending slot until empty.
    t = threading.Thread(
        target=_cast_worker,
        args=(lan_url, device_name, display_seconds),
        daemon=True,
        name="cast-worker",
    )
    t.start()


def _cast_worker(lan_url: str, device_name: str, display_seconds: int) -> None:
    """Worker: cast pending aircraft, then loop until no more are queued."""
    global _cast_busy, _cast_pending

    while True:
        with _cast_lock:
            aircraft = _cast_pending
            _cast_pending = None
            _cast_event.clear()

        if aircraft is None:
            with _cast_lock:
                _cast_busy = False
            return

        token = _store_token(aircraft)
        icao  = aircraft.get("icao", "").upper()
        try:
            _cast(lan_url, device_name, display_seconds, token, icao)
        except Exception:
            log.exception("cast: unhandled error in _cast()")

        # After displaying, check if another aircraft queued up during the session.
        with _cast_lock:
            if _cast_pending is None:
                _cast_busy = False
                return
            # There's a pending aircraft — loop to cast it.


# ---------------------------------------------------------------------------
# Config helpers — read from DB each call (TTL-cached)
# ---------------------------------------------------------------------------

_config_cache: dict = {}
_config_cache_ts: float = 0.0
_CONFIG_TTL = 10.0  # re-read DB at most every 10 s
_watchlist_cache: set[str] = set()
_watchlist_cache_ts: float = 0.0
_rules_cache: list[dict] = []
_rules_cache_ts: float = 0.0
_photo_cache: dict[str, tuple[bytes | None, float]] = {}
_photo_cache_lock = threading.Lock()
_PHOTO_TTL_S = 3600.0
_PHOTO_MISS_TTL_S = 300.0
_PHOTO_CACHE_MAX = 200  # hard cap: at most 200 photos (~10 MB worst case)
_cooldown_sweep_ts: float = 0.0
_COOLDOWN_SWEEP_INTERVAL_S = 3600.0  # sweep stale cooldown entries at most once per hour
_ssl_context: ssl.SSLContext | None = None
_cc_cache: dict[str, object] = {"device_name": None, "cc": None, "browser": None, "ts": 0.0}
_CC_TTL_S = 300.0


def _get_config() -> dict:
    global _config_cache, _config_cache_ts
    now = time.time()
    if now - _config_cache_ts < _CONFIG_TTL:
        return _config_cache
    from db import stats_db
    _config_cache = stats_db.get_cast_config()
    _config_cache_ts = now
    return _config_cache


def _clear_cached_chromecast() -> None:
    """Disconnect any cached Chromecast client before stopping its discovery browser."""
    global _cc_cache

    cc = _cc_cache.get("cc")
    browser = _cc_cache.get("browser")

    if cc is not None:
        disconnect = getattr(cc, "disconnect", None)
        if callable(disconnect):
            try:
                disconnect()
            except Exception:
                log.debug("cast: cached Chromecast disconnect failed", exc_info=True)

    if browser is not None:
        try:
            import pychromecast
            pychromecast.discovery.stop_discovery(browser)
        except Exception:
            log.debug("cast: cached Chromecast discovery stop failed", exc_info=True)

    _cc_cache = {"device_name": None, "cc": None, "browser": None, "ts": 0.0}


def reset_config_cache() -> None:
    """Force next _get_config() call to re-read from DB. Call after a config save."""
    global _config_cache_ts, _cc_cache
    _config_cache_ts = 0.0
    _clear_cached_chromecast()


def reset_rules_cache() -> None:
    """Force next _get_rules() call to re-read from DB."""
    global _rules_cache_ts
    _rules_cache_ts = 0.0


def _get_watchlist() -> set[str]:
    global _watchlist_cache, _watchlist_cache_ts
    now = time.time()
    if now - _watchlist_cache_ts < _CONFIG_TTL:
        return _watchlist_cache
    from db import stats_db
    _watchlist_cache = {
        (row.get("icao") or "").upper()
        for row in stats_db.get_notify_watchlist()
        if row.get("icao")
    }
    _watchlist_cache_ts = now
    return _watchlist_cache


def _get_rules() -> list[dict]:
    global _rules_cache, _rules_cache_ts
    now = time.time()
    if now - _rules_cache_ts < _CONFIG_TTL:
        return _rules_cache
    from db import stats_db
    _rules_cache = stats_db.get_cast_rules()
    _rules_cache_ts = now
    return _rules_cache


def _get_ssl_context() -> ssl.SSLContext:
    global _ssl_context
    if _ssl_context is None:
        _ssl_context = ssl.create_default_context()
    return _ssl_context


# ---------------------------------------------------------------------------
# Time gate
# ---------------------------------------------------------------------------

def _in_active_hours(cfg: dict) -> bool:
    """Return True if current local time is within the configured active window."""
    start_str = cfg.get("active_hours_start", "")
    end_str   = cfg.get("active_hours_end", "")
    if not start_str or not end_str:
        return True
    try:
        now_t = datetime.now().time()
        start = datetime.strptime(start_str, "%H:%M").time()
        end   = datetime.strptime(end_str,   "%H:%M").time()
        if start <= end:
            return start <= now_t <= end
        # overnight window e.g. 22:00–06:00
        return now_t >= start or now_t <= end
    except ValueError:
        log.warning("cast: invalid active_hours config: %r %r", start_str, end_str)
        return True


# ---------------------------------------------------------------------------
# Rule evaluation
# ---------------------------------------------------------------------------

_VALID_MATCH_TYPES = {"icao", "military", "watchlist", "interesting", "emergency", "any"}


def _rule_matches(rule: dict, ac: dict) -> bool:
    """Return True if the aircraft matches this rule's criteria."""
    if not rule.get("enabled", 1):
        return False

    match_type  = rule.get("match_type", "")
    match_value = (rule.get("match_value") or "").strip().upper()

    if match_type == "icao":
        if ac.get("icao", "").upper() != match_value:
            return False
    elif match_type == "military":
        if not ac.get("military"):
            return False
    elif match_type == "watchlist":
        if ac.get("icao", "").upper() not in _get_watchlist():
            return False
    elif match_type == "interesting":
        if not ac.get("interesting"):
            return False
    elif match_type == "emergency":
        if ac.get("squawk") not in ("7500", "7600", "7700"):
            return False
    elif match_type == "any":
        pass
    else:
        log.warning("cast: unknown match_type %r, skipping rule", match_type)
        return False

    max_nm = rule.get("max_range_nm")
    if max_nm is not None:
        ac_range = ac.get("range_nm")
        if ac_range is None or ac_range > max_nm:
            return False

    max_alt = rule.get("max_altitude_ft")
    if max_alt is not None:
        ac_alt = ac.get("altitude")
        if ac_alt is None or ac_alt > max_alt:
            return False

    return True


# ---------------------------------------------------------------------------
# Airport name lookup (reuses the same airports.json as fleet.py/coverage.py)
# ---------------------------------------------------------------------------

_airport_map: dict[str, str] | None = None


def _airport_name(icao: str) -> str | None:
    global _airport_map
    if _airport_map is None:
        try:
            from coverage import _load_airports
            _airport_map = {
                ap["icao"]: ap["name"]
                for ap in _load_airports()
                if ap.get("icao") and ap.get("name")
            }
        except Exception:
            _airport_map = {}
    return _airport_map.get((icao or "").upper())


def _get_route(icao: str) -> tuple[str | None, str | None, str | None, str | None]:
    """Return (origin_icao, origin_name, dest_icao, dest_name) from the most recent visit."""
    try:
        from db import stats_db
        with stats_db._connect() as conn:
            row = conn.execute(
                "SELECT origin_icao, dest_icao FROM visits "
                "WHERE icao=? AND origin_icao IS NOT NULL AND origin_icao != '' "
                "ORDER BY start_ts DESC LIMIT 1",
                (icao.upper(),),
            ).fetchone()
        if not row:
            return None, None, None, None
        o, d = row["origin_icao"], row["dest_icao"]
        return o, _airport_name(o), d, _airport_name(d)
    except Exception as exc:
        log.debug("cast: route lookup failed for %s: %s", icao, exc)
        return None, None, None, None


# ---------------------------------------------------------------------------
# Image generation
# ---------------------------------------------------------------------------

def _sweep_photo_cache_locked(now: float) -> None:
    """Expire stale entries and enforce size cap. Must be called under _photo_cache_lock."""
    expired = [k for k, (_, exp) in _photo_cache.items() if now >= exp]
    for k in expired:
        del _photo_cache[k]
    # Hard size cap: evict oldest entries (dict preserves insertion order, Python 3.7+)
    while len(_photo_cache) > _PHOTO_CACHE_MAX:
        _photo_cache.pop(next(iter(_photo_cache)))


def _sweep_cooldown_if_due() -> None:
    """Globally purge expired cooldown entries, at most once per hour.

    Uses the actual configured cooldown_minutes so entries are removed as soon
    as they would no longer block a new cast — not on an arbitrary fixed cutoff.
    """
    global _cooldown_sweep_ts
    now = time.time()
    if now - _cooldown_sweep_ts < _COOLDOWN_SWEEP_INTERVAL_S:
        return
    _cooldown_sweep_ts = now
    try:
        cooldown_minutes = int(_get_config().get("cooldown_minutes", "30"))
    except (ValueError, TypeError):
        cooldown_minutes = 30
    cutoff = now - (cooldown_minutes * 60)
    stale = [k for k, ts in _cooldown.items() if ts < cutoff]
    for k in stale:
        del _cooldown[k]


def get_cache_stats() -> dict:
    """Return current sizes of in-process caches for observability."""
    with _photo_cache_lock:
        photo_size = len(_photo_cache)
    with _token_lock:
        token_size = len(_tokens)
    return {
        "photo_cache": photo_size,
        "cooldown":    len(_cooldown),
        "token_store": token_size,
    }


def _fetch_photo(icao: str) -> bytes | None:
    """Fetch thumbnail image bytes from planespotters.net, or None on failure."""
    icao = icao.upper()
    now = time.monotonic()
    with _photo_cache_lock:
        _sweep_photo_cache_locked(now)
        cached = _photo_cache.get(icao)
        if cached is not None and now < cached[1]:
            return cached[0]
    try:
        api_url = f"https://api.planespotters.net/pub/photos/hex/{icao}"
        req = urllib.request.Request(api_url, headers={"User-Agent": "adsb-dashboard/1.0"})
        with urllib.request.urlopen(req, timeout=8, context=_get_ssl_context()) as resp:
            data = json.loads(resp.read())
        photos = data.get("photos", [])
        if not photos:
            with _photo_cache_lock:
                _photo_cache[icao] = (None, now + _PHOTO_MISS_TTL_S)
                _sweep_photo_cache_locked(now)
            return None
        src = (photos[0].get("thumbnail_large") or {}).get("src") or \
              (photos[0].get("thumbnail") or {}).get("src")
        if not src:
            with _photo_cache_lock:
                _photo_cache[icao] = (None, now + _PHOTO_MISS_TTL_S)
                _sweep_photo_cache_locked(now)
            return None
        with urllib.request.urlopen(
            urllib.request.Request(src, headers={"User-Agent": "adsb-dashboard/1.0"}),
            timeout=10,
            context=_get_ssl_context(),
        ) as img_resp:
            photo = img_resp.read()
        with _photo_cache_lock:
            _photo_cache[icao] = (photo, now + _PHOTO_TTL_S)
            _sweep_photo_cache_locked(now)
        return photo
    except Exception as exc:
        log.debug("cast: photo fetch failed for %s: %s", icao, exc)
        with _photo_cache_lock:
            _photo_cache[icao] = (None, now + _PHOTO_MISS_TTL_S)
            _sweep_photo_cache_locked(now)
        return None


def _get_chromecast(device_name: str):
    now = time.monotonic()
    cached_name = _cc_cache.get("device_name")
    cached_cc = _cc_cache.get("cc")
    cached_ts = _cc_cache.get("ts", 0.0)
    if cached_cc is not None and cached_name == device_name and (now - cached_ts) < _CC_TTL_S:
        return cached_cc

    import pychromecast

    # Stop any previous browser before starting a new discovery session.
    if _cc_cache.get("browser") is not None or _cc_cache.get("cc") is not None:
        _clear_cached_chromecast()

    log.info("cast: discovering %r on LAN", device_name)
    chromecasts, browser = pychromecast.get_listed_chromecasts(
        friendly_names=[device_name], timeout=10
    )
    if not chromecasts:
        pychromecast.discovery.stop_discovery(browser)
        log.warning("cast: device %r not found on LAN", device_name)
        return None

    cc = chromecasts[0]
    cc.wait()
    # Keep browser alive — the Chromecast socket client needs the zeroconf
    # instance running to perform mDNS-based reconnection if the connection drops.
    _cc_cache["device_name"] = device_name
    _cc_cache["cc"] = cc
    _cc_cache["browser"] = browser
    _cc_cache["ts"] = now
    return cc


def _load_font_bold(size: int):
    """Load a bold TTF font; falls back to PIL default if none is installed."""
    from PIL import ImageFont
    for path in (
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
    ):
        try:
            return ImageFont.truetype(path, size)
        except Exception:
            pass
    return ImageFont.load_default()


def _load_font_regular(size: int):
    """Load a regular TTF font; falls back to PIL default if none is installed."""
    from PIL import ImageFont
    for path in (
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
    ):
        try:
            return ImageFont.truetype(path, size)
        except Exception:
            pass
    return ImageFont.load_default()


def _compose_display_background(icao: str, W: int, H: int, BG: tuple):
    """Return a 1280×720 RGBA Image with full-bleed photo and dark gradient bands.

    Photo is fetched, scaled to fill the frame, and composited over a solid BG.
    Gradient bands at the top and bottom fade to BG so text is always readable.
    """
    from PIL import Image, ImageDraw

    img = Image.new("RGBA", (W, H), (*BG, 255))

    photo_bytes = _fetch_photo(icao)
    if photo_bytes:
        try:
            photo = Image.open(io.BytesIO(photo_bytes)).convert("RGBA")
            scale = max(W / photo.width, H / photo.height)
            new_w = int(photo.width  * scale)
            new_h = int(photo.height * scale)
            photo = photo.resize((new_w, new_h), Image.LANCZOS)
            cx = (new_w - W) // 2
            cy = (new_h - H) // 2
            photo = photo.crop((cx, cy, cx + W, cy + H))
            img.paste(photo, (0, 0))
        except Exception as exc:
            log.debug("cast: photo render failed: %s", exc)

    BAND = 210
    overlay = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    draw_ov = ImageDraw.Draw(overlay)
    for i in range(BAND):
        top_alpha = int(230 * (1 - i / BAND))
        draw_ov.line([(0, i), (W - 1, i)], fill=(*BG, top_alpha))
        bot_alpha = int(230 * i / BAND)
        draw_ov.line([(0, H - BAND + i), (W - 1, H - BAND + i)], fill=(*BG, bot_alpha))
    return Image.alpha_composite(img, overlay)


def render_display_image(aircraft: dict) -> bytes:
    """
    Generate a 1280×720 JPEG for display on the Chromecast.
    Full-bleed photo with dark gradient bands at top and bottom.
    Top band: registration, aircraft type, operator.
    Bottom band: callsign, route (if known).
    Returns raw JPEG bytes.
    """
    from PIL import Image, ImageDraw

    W, H = 1280, 720
    PAD  = 32

    BG        = (11, 12, 16)
    TEXT      = (201, 209, 217)
    SUBTEXT   = (110, 118, 129)
    WHITE     = (255, 255, 255)
    MILITARY  = (188, 140, 255)
    EMERGENCY = (218, 54, 51)

    f_reg       = _load_font_bold(48)
    f_type_sm   = _load_font_regular(40)
    f_op        = _load_font_regular(32)
    f_call      = _load_font_bold(52)
    f_route     = _load_font_bold(28)
    f_rname     = _load_font_bold(44)
    f_badge     = _load_font_bold(13)
    f_ts        = _load_font_regular(13)
    f_sightings = _load_font_bold(18)

    icao = aircraft.get("icao", "").upper()
    img  = _compose_display_background(icao, W, H, BG)
    draw = ImageDraw.Draw(img)

    def trunc(text: str, font, max_w: int) -> str:
        while text and draw.textlength(text, font=font) > max_w:
            text = text[:-1]
        return text

    max_w = W - 2 * PAD

    # --- top block ---
    reg       = aircraft.get("registration") or ""
    type_name = (aircraft.get("type_full_name") or aircraft.get("type_desc")
                 or aircraft.get("type_code") or "")
    operator  = aircraft.get("operator") or ""

    y = PAD

    # Line 1: registration + type name on the same line
    if reg:
        draw.text((PAD, y), reg, font=f_reg, fill=WHITE)
        reg_w = int(draw.textlength(reg, font=f_reg))
        if type_name:
            type_text = trunc(type_name, f_type_sm, max_w - reg_w - 20)
            # vertically center the slightly smaller type text alongside reg
            draw.text((PAD + reg_w + 16, y + 4), type_text, font=f_type_sm, fill=TEXT)
        y += 56
    elif type_name:
        draw.text((PAD, y), trunc(type_name, f_type_sm, max_w), font=f_type_sm, fill=TEXT)
        y += 32

    # Line 2: operator — leave a little extra breathing room below reg/type
    # so descenders and long names do not visually touch on the cast card.
    if operator:
        op_text = trunc(operator, f_op, max_w)
        draw.text((PAD, y + 6), op_text, font=f_op, fill=TEXT)
        y += 40

    # Sightings count — top right corner
    sighting_count = aircraft.get("sighting_count")
    if sighting_count:
        sc_label = f"{sighting_count} sighting{'s' if sighting_count != 1 else ''}"
        sc_w = int(draw.textlength(sc_label, font=f_sightings))
        draw.text((W - PAD - sc_w, PAD + 4), sc_label, font=f_sightings, fill=SUBTEXT)

    # --- bottom block (built upward from the bottom edge) ---
    callsign = aircraft.get("callsign") or icao
    military = aircraft.get("military", False)
    squawk   = aircraft.get("squawk") or ""
    origin_icao, origin_name, dest_icao, dest_name = _get_route(icao)

    y = H - PAD

    # Timestamp — bottom right (absolute position)
    ts   = datetime.now().strftime("%H:%M:%S")
    ts_w = int(draw.textlength(ts, font=f_ts))
    draw.text((W - PAD - ts_w, H - PAD - 14), ts, font=f_ts, fill=SUBTEXT)

    # Right-side data lines stacked upward: range/bearing (bottom), altitude (above)
    range_nm  = aircraft.get("range_nm")
    bearing   = aircraft.get("bearing_deg")
    altitude  = aircraft.get("altitude")
    right_items = []
    if range_nm is not None and bearing is not None:
        right_items.append(f"{range_nm:.1f} nm  {bearing:.0f}°")
    if altitude is not None:
        right_items.append(f"{altitude:,} ft")  # altitude sits above range/bearing
    for i, line in enumerate(right_items):
        lw = int(draw.textlength(line, font=f_route))
        draw.text((W - PAD - lw, H - PAD - 48 - i * 36), line, font=f_route, fill=TEXT)

    # Route: airport names only
    if origin_icao or dest_icao:
        if origin_name and dest_name:
            name_line = f"{origin_name}  →  {dest_name}"
        else:
            name_line = origin_name or dest_name or ""
        if name_line:
            draw.text((PAD, y - 50), trunc(name_line, f_rname, max_w), font=f_rname, fill=TEXT)
            y -= 58

    y -= 10  # gap above callsign

    # Callsign
    draw.text((PAD, y - 58), callsign, font=f_call, fill=WHITE)
    y -= 66

    # Badges (above callsign)
    badge_x = PAD
    if military:
        bw = 90
        draw.rectangle([badge_x, y - 22, badge_x + bw, y], fill=MILITARY)
        draw.text((badge_x + 5, y - 18), "MILITARY", font=f_badge, fill=BG)
        badge_x += bw + 6
    if squawk in ("7500", "7600", "7700"):
        labels = {"7500": "HIJACK", "7600": "RADIO FAIL", "7700": "EMERGENCY"}
        label  = labels[squawk]
        bw     = 8 + len(label) * 7
        draw.rectangle([badge_x, y - 22, badge_x + bw, y], fill=EMERGENCY)
        draw.text((badge_x + 5, y - 18), label, font=f_badge, fill=WHITE)

    buf = io.BytesIO()
    img.convert("RGB").save(buf, format="JPEG", quality=88)
    return buf.getvalue()


# ---------------------------------------------------------------------------
# Cast dispatch
# ---------------------------------------------------------------------------

_DISPLAY_POLL_S = 5    # check interval while displaying
_DISPLAY_MAX_S  = 900  # hard cap (15 min) so a forgotten cast doesn't run forever


def _cast(lan_url: str, device_name: str, display_seconds: int,
          token: str, icao: str) -> None:
    """Send Cast command to the named Chromecast device (blocking, runs in worker thread)."""
    try:
        import pychromecast
    except ImportError:
        log.error("cast: pychromecast not installed — cannot cast")
        return

    display_url = f"{lan_url.rstrip('/')}/api/cast/display/{token}"
    cc = _get_chromecast(device_name)
    if cc is None:
        return

    mc = cc.media_controller
    log.info("cast: sending to %r — %s", device_name, display_url)
    mc.play_media(display_url, "image/jpeg", stream_type="NONE")
    mc.block_until_active(timeout=15)
    log.info("cast: displaying %s on %r (min %ds, cap %ds)",
             icao, device_name, display_seconds, _DISPLAY_MAX_S)

    # Stay on screen while the aircraft is still visible.
    # Yield early only when another aircraft is pending AND the minimum
    # display time has elapsed — so multiple triggers cycle fairly.
    elapsed = 0
    while elapsed < _DISPLAY_MAX_S:
        time.sleep(_DISPLAY_POLL_S)
        elapsed += _DISPLAY_POLL_S

        with _cast_lock:
            has_pending = _cast_pending is not None
        if has_pending and elapsed >= display_seconds:
            log.info("cast: %s — pending aircraft waiting, yielding after %ds", icao, elapsed)
            break

        snapshot = _current_snapshot  # atomic read of current reference
        if not any(ac.get("icao", "").upper() == icao for ac in snapshot):
            log.info("cast: %s left snapshot after %ds — ending display", icao, elapsed)
            break

    try:
        cc.quit_app()
    except Exception:
        # If the cached cast handle is stale, force rediscovery next time.
        _clear_cached_chromecast()
        raise
    log.info("cast: display ended for %s after %ds", icao, elapsed)


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------

def check(aircraft_list: list[dict]) -> None:
    """
    Evaluate cast rules against the current aircraft snapshot list.
    Called from the broadcast loop — returns immediately; all blocking work
    is handled by the worker thread via _enqueue().
    """
    global _current_snapshot
    _current_snapshot = list(aircraft_list)  # copy so worker sees a stable list

    _sweep_cooldown_if_due()
    cfg = _get_config()

    device_name = cfg.get("device_name", "").strip()
    lan_url     = cfg.get("lan_url", "").strip()
    if not device_name or not lan_url:
        log.debug("cast: skipping — device_name or lan_url not configured")
        return

    if not _in_active_hours(cfg):
        log.debug("cast: skipping — outside active hours")
        return

    try:
        cooldown_minutes = int(cfg.get("cooldown_minutes", "30"))
        display_seconds  = int(cfg.get("display_seconds",  "30"))
    except ValueError:
        cooldown_minutes, display_seconds = 30, 30

    rules = _get_rules()
    if not rules:
        log.debug("cast: skipping — no rules in DB")
        return

    log.debug("cast: checking %d aircraft against %d rules", len(aircraft_list), len(rules))
    for ac in aircraft_list:
        _try_cast_aircraft(ac, rules, cooldown_minutes, lan_url, device_name, display_seconds)


def _try_cast_aircraft(
    ac: dict,
    rules: list,
    cooldown_minutes: int,
    lan_url: str,
    device_name: str,
    display_seconds: int,
) -> None:
    """Check one aircraft against all rules; enqueue if a rule matches and not on cooldown."""
    icao = ac.get("icao", "")
    if not icao:
        return
    if _on_cooldown(icao, cooldown_minutes):
        return
    for rule in rules:
        if _rule_matches(rule, ac):
            _mark_cast(icao)
            log.info(
                "cast: triggered for %s (%s) by rule %s:%s",
                icao, ac.get("callsign") or "-",
                rule["match_type"], rule.get("match_value") or "*",
            )
            _enqueue(ac, lan_url, device_name, display_seconds)
            return  # one trigger per aircraft per cycle


# ---------------------------------------------------------------------------
# Test picture (for the Settings page)
# ---------------------------------------------------------------------------

class CastError(Exception):
    """Why a test picture was not shown, in words for the Settings page."""


_TEST_FETCH_S = 15   # how long the Chromecast has to collect the picture


def send_test() -> str:
    """Show a test picture on the saved device now, whatever the rules, hours and waits say.

    Returns the device's name once it has collected the picture, and raises CastError if it does not.
    The picture stays for the usual time.
    """
    global _cast_busy
    cfg = _get_config()
    device_name = cfg.get("device_name", "").strip()
    lan_url = cfg.get("lan_url", "").strip()
    if not device_name or not lan_url:
        raise CastError("Save a device and the dashboard address first")
    try:
        display_seconds = int(cfg.get("display_seconds", "30"))
    except ValueError:
        display_seconds = 30

    with _cast_lock:
        if _cast_busy:
            raise CastError(f"{device_name} is already showing an aircraft")
        _cast_busy = True

    cc = None
    token = None
    shown = False
    try:
        try:
            cc = _get_chromecast(device_name)
        except ImportError:
            raise CastError("Chromecast support is not installed on the server") from None
        except Exception as exc:
            log.warning("cast: test could not connect to %r: %s", device_name, exc)
        if cc is None:
            raise CastError(f"Could not find {device_name} on the network")
        # A live aircraft makes the test look like the real thing.
        aircraft = next(iter(_current_snapshot), None) or {
            "icao": "", "callsign": "TEST", "registration": "Test picture"}
        token = _store_token(aircraft)
        try:
            cc.media_controller.play_media(
                f"{lan_url.rstrip('/')}/api/cast/display/{token}", "image/jpeg", stream_type="NONE")
        except Exception as exc:
            log.warning("cast: test could not send to %r: %s", device_name, exc)
            _clear_cached_chromecast()
            cc = None
            raise CastError(f"{device_name} did not answer") from exc
        deadline = time.monotonic() + _TEST_FETCH_S
        while _token_waiting(token):
            if time.monotonic() > deadline:
                raise CastError(f"{device_name} could not reach the dashboard at {lan_url}")
            time.sleep(0.25)
        shown = True
        return device_name
    finally:
        if token:
            consume_token(token)
        threading.Thread(target=_end_test, args=(cc, lan_url, device_name, display_seconds, shown),
                         daemon=True, name="cast-test").start()


def _token_waiting(token: str) -> bool:
    with _token_lock:
        return token in _tokens


def _end_test(cc, lan_url: str, device_name: str, display_seconds: int, shown: bool) -> None:
    """Take the test picture down, then show any aircraft that matched meanwhile."""
    try:
        if shown:
            time.sleep(display_seconds)
        if cc is not None:
            cc.quit_app()
    except Exception as exc:
        log.warning("cast: could not end the test: %s", exc)
        _clear_cached_chromecast()
    # Shows what is waiting, if anything, and marks casting as idle.
    _cast_worker(lan_url, device_name, display_seconds)


# ---------------------------------------------------------------------------
# Chromecast discovery (for UI device scan)
# ---------------------------------------------------------------------------

def discover_devices(timeout: int = 8) -> list[str]:
    """Return friendly names of Chromecast devices found on the LAN."""
    try:
        import pychromecast
        chromecasts, browser = pychromecast.get_chromecasts(timeout=timeout)
        pychromecast.discovery.stop_discovery(browser)
        return sorted({cc.cast_info.friendly_name for cc in chromecasts})
    except ImportError:
        log.error("cast: pychromecast not installed")
        return []
    except Exception as exc:
        log.warning("cast: discovery error: %s", exc)
        return []
