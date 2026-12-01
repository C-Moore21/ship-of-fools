from flask import Flask, render_template, jsonify, request, session
from pymongo import MongoClient
from werkzeug.security import generate_password_hash, check_password_hash
import requests
import os
import functools
import time
import random
import threading
import hashlib
from collections import OrderedDict

class _LRUCache:
    def __init__(self, maxsize=500):
        self._d = OrderedDict()
        self._maxsize = maxsize
        self._lock = threading.Lock()
    def get(self, key, default=None):
        with self._lock:
            if key not in self._d: return default
            self._d.move_to_end(key)
            return self._d[key]
    def __contains__(self, key):
        with self._lock:
            return key in self._d
    def __getitem__(self, key):
        with self._lock:
            self._d.move_to_end(key)
            return self._d[key]
    def __setitem__(self, key, val):
        with self._lock:
            if key in self._d: self._d.move_to_end(key)
            self._d[key] = val
            if len(self._d) > self._maxsize:
                self._d.popitem(last=False)

# ── Simple in-memory cache ────────────────────────────────────────────────────
_cache = _LRUCache(maxsize=500)
_CACHE_TTL = 300  # 5 minutes

def _cache_get(key):
    entry = _cache.get(key)
    if entry and time.time() - entry["ts"] < _CACHE_TTL:
        return entry["val"]
    return None

def _cache_set(key, val):
    _cache[key] = {"val": val, "ts": time.time()}

def _parse_length(val):
    """Return track length in seconds. Handles both '245.3' and 'MM:SS' formats."""
    try:
        return float(val or 0)
    except (ValueError, TypeError):
        try:
            parts = str(val).split(':')
            if len(parts) == 2:
                return int(parts[0]) * 60 + float(parts[1])
            if len(parts) == 3:
                return int(parts[0]) * 3600 + int(parts[1]) * 60 + float(parts[2])
        except Exception:
            pass
    return 0

def _norm_song(title):
    import re as _re
    _ALIASES = {
        "gdtrfb": "going down the road feeling bad",
        "going down the road feelin bad": "going down the road feeling bad",
        "goin down the road feeling bad": "going down the road feeling bad",
        "goin down the road feelin bad":  "going down the road feeling bad",
        "nfa": "not fade away", "pitb": "playing in the band",
        "tleo": "the other one", "st stephen": "saint stephen",
        "lovelight": "turn on your lovelight",
        "turn on your love light": "turn on your lovelight",
        "sugar mag": "sugar magnolia", "truckin": "truckin",
        "me  my uncle": "me and my uncle", "iko": "iko iko",
        "china cat": "china cat sunflower", "cc rider": "cc rider",
    }
    t = (title or "").lower().strip()
    t = _re.sub(r'^[\d\s\.\-]+', '', t)
    t = _re.sub(r'\s*[-=>]+\s*.*$', '', t)
    t = _re.sub(r"[''`&]", '', t)
    t = _re.sub(r'[^\w\s]', '', t)
    t = _re.sub(r'\s+', ' ', t).strip()
    return _ALIASES.get(t, t)

_TOTAL_SHOWS = 2318  # approximate GD lifetime show count (1965–1995)

# Track titles that are structural/non-musical — we don't want debut badges,
# drought breaker badges, or "first ever" timelines for these. They survive
# in setlist_cache (useful for set position tracking) but get filtered out
# of any user-facing "song"-themed display.
_NON_SONGS = {
    "drums", "space", "drum solo", "space jam", "drumz",
    "encore", "encore break", "set break", "intermission",
    "tuning", "tune up", "tune-up", "tunes",
    "intro", "outro", "introduction", "opening", "closing",
    "jam", "instrumental", "audience", "crowd", "applause",
    "banter", "talk", "chat", "soundcheck", "sound check",
    "silence", "gap", "stage announcement", "announcement",
    "tape flip", "reel change", "stage banter", "feedback",
    "noise", "experimental", "unknown", "unknown song",
    "untitled", "untitled jam", "rap",  # "rap" = Pigpen's spoken raps
    "",
}

import re as _re_non_song
# Regex patterns matching non-song titles in any variant. Catches things
# like "Equipment Repairs", "More Repairs", "Tune Up #2", "Tuning A" etc.
# that aren't on the explicit blocklist but clearly aren't songs.
_NON_SONG_PATTERNS = _re_non_song.compile(
    r'^(?:'
    r'.*\brepairs?\b.*|'                      # equipment repairs, more repairs, repairs
    r'.*\btun(?:e|ing)\s*up.*|'                # tune up, tuning up, tune-up #2
    r'.*\btun(?:e|ing)\b.*|'                   # tuning, tune
    r'.*\bsoundcheck\b.*|'                     # any soundcheck variant
    r'.*\brehearsal\b.*|'                      # any rehearsal variant
    r'.*\b(intro|outro|opening|closing)\b.*|'  # intros/outros
    r'.*\b(crowd|audience|applause|banter|chat|talk)\b.*|'
    r'.*\b(announcement|stage)\b.*|'
    r'.*\bgap\b.*|.*\bsilence\b.*|.*\bnoise\b.*|'
    r'.*\b(unknown|untitled|unidentified)\b.*|'
    r'.*\b(tape\s*flip|reel\s*change|feedback)\b.*'
    r')$',
    _re_non_song.IGNORECASE
)

def _is_non_song(name):
    if not name: return True
    n = name.strip().lower()
    if n in _NON_SONGS: return True
    if len(n) <= 2: return True
    if _NON_SONG_PATTERNS.match(n): return True
    return False
_SONG_PLAYS = {
    "me and my uncle": 614, "not fade away": 530, "jack straw": 475,
    "playing in the band": 465, "deal": 444, "china cat sunflower": 441,
    "truckin": 430, "looks like rain": 408, "tennessee jed": 396,
    "row jimmy": 388, "brown eyed women": 371, "sugar magnolia": 373,
    "friend of the devil": 363, "bertha": 335, "eyes of the world": 339,
    "casey jones": 318, "uncle johns band": 312, "good lovin": 311,
    "sugaree": 300, "the other one": 302, "althea": 304,
    "let it grow": 289, "ramble on rose": 289, "franklin tower": 288,
    "loser": 277, "going down the road feeling bad": 268,
    "estimated prophet": 259, "mississippi half step": 253,
    "wharf rat": 247, "samson and delilah": 230, "black peter": 226,
    "fire on the mountain": 220, "feel like a stranger": 220,
    "candyman": 217, "stella blue": 218, "hell in a bucket": 222,
    "throwing stones": 214, "shakedown street": 212, "dark star": 196,
    "ripple": 196, "scarlet begonias": 198, "touch of grey": 198,
    "dire wolf": 200, "china doll": 195, "ship of fools": 188,
    "saint stephen": 183, "lazy lightning": 155, "supplication": 155,
    "crazy fingers": 147, "new speedway boogie": 131, "terrapin station": 110,
    "high time": 99, "standing on the moon": 97, "we can run": 88,
    "comes a time": 86, "picasso moon": 84, "victim or the crime": 83,
    "built to last": 73, "attics of my life": 73, "the eleven": 67,
    "just a little light": 50, "weather report suite": 55,
    "blues for allah": 47, "if i had the world to give": 39,
    "cosmic charlie": 37, "pride of cucamonga": 15, "unbroken chain": 10,
    "drums": 2300, "space": 2000, "he's gone": 276,
}

# Each tour run uses date ranges; progress queries use $gte/$lte — no hardcoded show lists needed.
TOUR_ERAS = [
    {"id": "proto",    "name": "1965–1969 · Proto-Touring Era"},
    {"id": "classic",  "name": "1970–1974 · Classic Era"},
    {"id": "hiatus",   "name": "1975 · Hiatus Year"},
    {"id": "comeback", "name": "1976–1979 · Post-Hiatus"},
    {"id": "regular",  "name": "1980–1985 · Regular Cycle"},
    {"id": "brent",    "name": "1986–1990 · Brent Era"},
    {"id": "final",    "name": "1991–1995 · Final Era"},
]
TOUR_RUNS = [
    # 1965
    {"id":"1965-spring",    "era":"proto",    "name":"Spring '65",         "start":"1965-05-05","end":"1965-06-30"},
    {"id":"1965-summer",    "era":"proto",    "name":"Summer '65",         "start":"1965-07-01","end":"1965-08-31"},
    {"id":"1965-fall",      "era":"proto",    "name":"Fall/Winter '65",    "start":"1965-11-30","end":"1965-12-31"},
    # 1966
    {"id":"1966-winter",    "era":"proto",    "name":"Winter '66",         "start":"1966-01-04","end":"1966-02-28"},
    {"id":"1966-spring",    "era":"proto",    "name":"Spring '66",         "start":"1966-03-03","end":"1966-05-28"},
    {"id":"1966-summer",    "era":"proto",    "name":"Summer '66",         "start":"1966-06-01","end":"1966-08-31"},
    {"id":"1966-fall",      "era":"proto",    "name":"Fall '66",           "start":"1966-09-01","end":"1966-12-31"},
    # 1967
    {"id":"1967-winter",    "era":"proto",    "name":"Winter '67",         "start":"1967-01-01","end":"1967-02-28"},
    {"id":"1967-spring",    "era":"proto",    "name":"Spring '67",         "start":"1967-03-18","end":"1967-04-30"},
    {"id":"1967-summer",    "era":"proto",    "name":"Summer '67",         "start":"1967-06-01","end":"1967-08-31"},
    {"id":"1967-fall",      "era":"proto",    "name":"Fall '67",           "start":"1967-09-01","end":"1967-12-31"},
    # 1968
    {"id":"1968-winter",    "era":"proto",    "name":"Winter '68",         "start":"1968-01-01","end":"1968-02-29"},
    {"id":"1968-spring",    "era":"proto",    "name":"Spring '68",         "start":"1968-03-01","end":"1968-05-31"},
    {"id":"1968-summer",    "era":"proto",    "name":"Summer '68",         "start":"1968-06-01","end":"1968-08-31"},
    {"id":"1968-fall",      "era":"proto",    "name":"Fall '68",           "start":"1968-09-01","end":"1968-12-31"},
    # 1969
    {"id":"1969-winter",    "era":"proto",    "name":"Winter '69",         "start":"1969-01-01","end":"1969-03-02"},
    {"id":"1969-spring",    "era":"proto",    "name":"Spring '69",         "start":"1969-04-01","end":"1969-06-30"},
    {"id":"1969-summer",    "era":"proto",    "name":"Summer '69",         "start":"1969-07-01","end":"1969-08-31"},
    {"id":"1969-fall",      "era":"proto",    "name":"Fall/Winter '69",    "start":"1969-09-01","end":"1969-12-31"},
    # 1970
    {"id":"1970-winter",    "era":"classic",  "name":"Winter '70",         "start":"1970-01-02","end":"1970-02-14"},
    {"id":"1970-spring",    "era":"classic",  "name":"Spring '70",         "start":"1970-03-20","end":"1970-05-24"},
    {"id":"1970-summer",    "era":"classic",  "name":"Summer '70",         "start":"1970-06-04","end":"1970-08-30"},
    {"id":"1970-fall",      "era":"classic",  "name":"Fall '70",           "start":"1970-09-17","end":"1970-12-31"},
    # 1971
    {"id":"1971-winter",    "era":"classic",  "name":"Winter '71",         "start":"1971-01-21","end":"1971-02-24"},
    {"id":"1971-spring",    "era":"classic",  "name":"Spring '71",         "start":"1971-04-04","end":"1971-04-29"},
    {"id":"1971-summer",    "era":"classic",  "name":"Summer '71",         "start":"1971-07-02","end":"1971-08-24"},
    {"id":"1971-fall",      "era":"classic",  "name":"Fall '71",           "start":"1971-10-19","end":"1971-12-31"},
    # 1972
    {"id":"1972-europe",    "era":"classic",  "name":"Europe '72",         "start":"1972-04-07","end":"1972-05-26"},
    {"id":"1972-summer",    "era":"classic",  "name":"Summer '72",         "start":"1972-07-18","end":"1972-08-27"},
    {"id":"1972-fall",      "era":"classic",  "name":"Fall '72",           "start":"1972-09-17","end":"1972-11-26"},
    # 1973
    {"id":"1973-winter",    "era":"classic",  "name":"Winter/Spring '73",  "start":"1973-02-09","end":"1973-04-02"},
    {"id":"1973-summer",    "era":"classic",  "name":"Summer '73",         "start":"1973-06-10","end":"1973-07-31"},
    {"id":"1973-fall",      "era":"classic",  "name":"Fall '73",           "start":"1973-10-19","end":"1973-12-19"},
    # 1974
    {"id":"1974-spring",    "era":"classic",  "name":"Spring '74",         "start":"1974-02-23","end":"1974-02-24"},
    {"id":"1974-summer",    "era":"classic",  "name":"Summer '74",         "start":"1974-06-08","end":"1974-08-06"},
    {"id":"1974-fall",      "era":"classic",  "name":"Fall '74 (pre-hiatus)","start":"1974-10-16","end":"1974-10-20"},
    # 1975
    {"id":"1975-only",      "era":"hiatus",   "name":"'75 (Hiatus Year)",  "start":"1975-06-17","end":"1975-09-28"},
    # 1976
    {"id":"1976-summer",    "era":"comeback", "name":"Summer Comeback '76","start":"1976-06-03","end":"1976-06-29"},
    {"id":"1976-fall",      "era":"comeback", "name":"Fall '76",           "start":"1976-09-23","end":"1976-10-15"},
    # 1977
    {"id":"1977-winter",    "era":"comeback", "name":"Winter '77",         "start":"1977-02-26","end":"1977-03-20"},
    {"id":"1977-spring",    "era":"comeback", "name":"Spring '77",         "start":"1977-04-22","end":"1977-05-22"},
    {"id":"1977-fall",      "era":"comeback", "name":"Fall '77",           "start":"1977-09-03","end":"1977-10-30"},
    # 1978
    {"id":"1978-winter",    "era":"comeback", "name":"Winter '78",         "start":"1978-01-06","end":"1978-02-05"},
    {"id":"1978-spring",    "era":"comeback", "name":"Spring '78",         "start":"1978-04-06","end":"1978-04-15"},
    {"id":"1978-summer",    "era":"comeback", "name":"Summer '78",         "start":"1978-07-01","end":"1978-09-16"},
    {"id":"1978-fall",      "era":"comeback", "name":"Fall/Winter '78",    "start":"1978-10-17","end":"1978-12-31"},
    # 1979
    {"id":"1979-winter",    "era":"comeback", "name":"Winter '79",         "start":"1979-01-10","end":"1979-01-20"},
    {"id":"1979-spring",    "era":"comeback", "name":"Spring '79",         "start":"1979-04-15","end":"1979-04-22"},
    {"id":"1979-summer",    "era":"comeback", "name":"Summer '79",         "start":"1979-08-04","end":"1979-09-01"},
    {"id":"1979-fall",      "era":"comeback", "name":"Fall '79",           "start":"1979-10-24","end":"1979-12-28"},
    # 1980
    {"id":"1980-spring",    "era":"regular",  "name":"Spring '80",         "start":"1980-03-29","end":"1980-05-16"},
    {"id":"1980-summer",    "era":"regular",  "name":"Summer '80",         "start":"1980-08-30","end":"1980-09-06"},
    {"id":"1980-fall",      "era":"regular",  "name":"Fall '80",           "start":"1980-09-25","end":"1980-10-31"},
    # 1981
    {"id":"1981-spring",    "era":"regular",  "name":"Spring '81",         "start":"1981-02-26","end":"1981-03-14"},
    {"id":"1981-summer",    "era":"regular",  "name":"Summer '81",         "start":"1981-07-04","end":"1981-07-13"},
    {"id":"1981-fall",      "era":"regular",  "name":"Fall '81",           "start":"1981-08-28","end":"1981-10-19"},
    # 1982
    {"id":"1982-spring",    "era":"regular",  "name":"Spring '82",         "start":"1982-04-06","end":"1982-04-19"},
    {"id":"1982-summer",    "era":"regular",  "name":"Summer '82",         "start":"1982-07-17","end":"1982-08-10"},
    {"id":"1982-fall",      "era":"regular",  "name":"Fall '82",           "start":"1982-09-15","end":"1982-10-17"},
    # 1983
    {"id":"1983-spring",    "era":"regular",  "name":"Spring '83",         "start":"1983-04-09","end":"1983-04-17"},
    {"id":"1983-summer",    "era":"regular",  "name":"Summer '83",         "start":"1983-06-18","end":"1983-07-31"},
    {"id":"1983-fall",      "era":"regular",  "name":"Fall '83",           "start":"1983-09-02","end":"1983-10-17"},
    # 1984
    {"id":"1984-spring",    "era":"regular",  "name":"Spring '84",         "start":"1984-04-19","end":"1984-05-07"},
    {"id":"1984-summer",    "era":"regular",  "name":"Summer '84",         "start":"1984-06-21","end":"1984-07-22"},
    {"id":"1984-fall",      "era":"regular",  "name":"Fall '84",           "start":"1984-10-05","end":"1984-10-20"},
    # 1985
    {"id":"1985-spring",    "era":"regular",  "name":"Spring '85",         "start":"1985-03-27","end":"1985-04-14"},
    {"id":"1985-summer",    "era":"regular",  "name":"Summer '85",         "start":"1985-06-14","end":"1985-07-13"},
    {"id":"1985-fall",      "era":"regular",  "name":"Fall '85",           "start":"1985-10-25","end":"1985-11-10"},
    # 1986
    {"id":"1986-spring",    "era":"brent",    "name":"Spring '86",         "start":"1986-03-19","end":"1986-04-13"},
    {"id":"1986-summer",    "era":"brent",    "name":"Summer '86",         "start":"1986-06-20","end":"1986-07-04"},
    {"id":"1986-fall",      "era":"brent",    "name":"Fall '86",           "start":"1986-12-15","end":"1986-12-31"},
    # 1987
    {"id":"1987-spring",    "era":"brent",    "name":"Spring '87",         "start":"1987-03-22","end":"1987-04-19"},
    {"id":"1987-summer",    "era":"brent",    "name":"Summer '87 (Dylan)", "start":"1987-07-04","end":"1987-07-26"},
    {"id":"1987-fall",      "era":"brent",    "name":"Fall '87",           "start":"1987-09-18","end":"1987-10-04"},
    # 1988
    {"id":"1988-spring",    "era":"brent",    "name":"Spring '88",         "start":"1988-03-27","end":"1988-04-11"},
    {"id":"1988-summer",    "era":"brent",    "name":"Summer '88",         "start":"1988-06-30","end":"1988-07-17"},
    {"id":"1988-fall",      "era":"brent",    "name":"Fall '88",           "start":"1988-09-02","end":"1988-09-24"},
    # 1989
    {"id":"1989-spring",    "era":"brent",    "name":"Spring '89",         "start":"1989-03-27","end":"1989-04-15"},
    {"id":"1989-summer",    "era":"brent",    "name":"Summer '89",         "start":"1989-07-02","end":"1989-07-19"},
    {"id":"1989-fall",      "era":"brent",    "name":"Fall '89",           "start":"1989-10-08","end":"1989-10-26"},
    # 1990
    {"id":"1990-spring",    "era":"brent",    "name":"Spring '90",         "start":"1990-03-14","end":"1990-04-03"},
    {"id":"1990-summer",    "era":"brent",    "name":"Summer '90",         "start":"1990-07-08","end":"1990-07-19"},
    {"id":"1990-fall",      "era":"brent",    "name":"Fall '90",           "start":"1990-09-07","end":"1990-09-20"},
    # 1991
    {"id":"1991-spring",    "era":"final",    "name":"Spring '91",         "start":"1991-03-17","end":"1991-04-01"},
    {"id":"1991-summer",    "era":"final",    "name":"Summer '91",         "start":"1991-06-01","end":"1991-06-17"},
    {"id":"1991-fall",      "era":"final",    "name":"Fall '91",           "start":"1991-09-06","end":"1991-09-16"},
    # 1992
    {"id":"1992-spring",    "era":"final",    "name":"Spring '92",         "start":"1992-03-09","end":"1992-03-24"},
    {"id":"1992-summer",    "era":"final",    "name":"Summer '92",         "start":"1992-06-06","end":"1992-06-25"},
    {"id":"1992-fall",      "era":"final",    "name":"Fall '92",           "start":"1992-12-06","end":"1992-12-16"},
    # 1993
    {"id":"1993-spring",    "era":"final",    "name":"Spring '93",         "start":"1993-02-21","end":"1993-03-17"},
    {"id":"1993-summer",    "era":"final",    "name":"Summer '93",         "start":"1993-06-11","end":"1993-06-26"},
    {"id":"1993-fall",      "era":"final",    "name":"Fall '93",           "start":"1993-09-22","end":"1993-10-05"},
    # 1994
    {"id":"1994-spring",    "era":"final",    "name":"Spring '94",         "start":"1994-03-21","end":"1994-04-04"},
    {"id":"1994-summer",    "era":"final",    "name":"Summer '94",         "start":"1994-06-13","end":"1994-07-19"},
    {"id":"1994-fall",      "era":"final",    "name":"Fall '94",           "start":"1994-10-01","end":"1994-10-14"},
    # 1995
    {"id":"1995-spring",    "era":"final",    "name":"Spring '95",         "start":"1995-02-19","end":"1995-03-26"},
    {"id":"1995-summer",    "era":"final",    "name":"Summer '95 (Final)", "start":"1995-06-02","end":"1995-07-09"},
]

app = Flask(__name__)
app.secret_key = os.environ.get("SECRET_KEY", "dev-secret-change-in-prod")
if not app.debug and not os.environ.get("SECRET_KEY"):
    raise RuntimeError("SECRET_KEY environment variable must be set in production")
app.config["PERMANENT_SESSION_LIFETIME"] = __import__("datetime").timedelta(days=30)

# ── Response gzip ─────────────────────────────────────────────────────────────
# Flask/Werkzeug doesn't gzip by default and Render's edge doesn't compress
# arbitrary /api/* JSON either. JSON compresses ~5-8x, which is the single
# biggest wire-time win for endpoints like /api/years/<year>/shows,
# /api/releases/all, /api/listens/history, and /api/shows/map. Skip small
# payloads (no point) and anything already encoded or streaming.
import gzip as _gzip
from io import BytesIO as _BytesIO
_GZIP_MIN_BYTES = 1024
_GZIP_MIME_PREFIXES = ("application/json", "text/", "application/javascript")

@app.after_request
def _gzip_response(response):
    try:
        accept = request.headers.get("Accept-Encoding", "")
        if "gzip" not in accept.lower():
            return response
        # Never touch already-encoded, streamed, partial, or error responses.
        if response.status_code < 200 or response.status_code >= 300:
            return response
        if response.direct_passthrough:
            return response
        if response.headers.get("Content-Encoding"):
            return response
        ctype = (response.mimetype or "").lower()
        if not any(ctype.startswith(p) for p in _GZIP_MIME_PREFIXES):
            return response
        data = response.get_data()
        if len(data) < _GZIP_MIN_BYTES:
            return response
        buf = _BytesIO()
        with _gzip.GzipFile(fileobj=buf, mode="wb", compresslevel=6, mtime=0) as gz:
            gz.write(data)
        gz_data = buf.getvalue()
        response.set_data(gz_data)
        response.headers["Content-Encoding"] = "gzip"
        response.headers["Content-Length"] = str(len(gz_data))
        vary = response.headers.get("Vary")
        if vary:
            if "accept-encoding" not in vary.lower():
                response.headers["Vary"] = vary + ", Accept-Encoding"
        else:
            response.headers["Vary"] = "Accept-Encoding"
    except Exception:
        # Gzip is best-effort — never break a response over compression trouble.
        pass
    return response

# ── Database ──────────────────────────────────────────────────────────────────
MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017/ship_of_fools")
_mongo = MongoClient(MONGO_URI, maxPoolSize=10)
_db = _mongo.get_default_database() if "?" in MONGO_URI or MONGO_URI.count("/") >= 3 else _mongo["ship_of_fools"]
users_table      = _db["users"]
ratings_table    = _db["ratings"]
show_ratings_table = _db["show_ratings"]
listens_table    = _db["listens"]
notes_table      = _db["notes"]

# Indexes (no-op if they already exist)
users_table.create_index("username", unique=True)
ratings_table.create_index([("username", 1), ("track_id", 1)], unique=True)
show_ratings_table.create_index([("username", 1), ("show_id", 1)], unique=True)
# Community rating lookups ($match on show_id in community_show_rating and
# _community_stats_for_year's ^year- prefix regex) previously scanned the
# whole collection — the (username, show_id) index can't serve a show_id-only
# match. Well under the M0 3-index cap here (this collection has only 2).
show_ratings_table.create_index([("show_id", 1)])
listens_table.create_index([("username", 1), ("show_date", 1)])
# Index on ts so community_now_spinning()'s $match {"ts": {"$gte": ...}} is a
# range scan instead of a full collection scan.  The (username, session_id)
# index it replaces failed to enforce uniqueness (pre-existing duplicates mean
# the unique constraint was silently dropped), so it provided no data-integrity
# value.  record_listen's session lookup falls back to the (username, show_date)
# prefix scan, which is acceptable.  Atlas M0 allows max 3 indexes per
# collection (including _id), so we cannot keep both.
listens_table.create_index([("ts", 1)])
notes_table.create_index([("username", 1), ("show_id", 1)], unique=True)
observatory_table = _db["observatory_cache"]
observatory_table.create_index("song_id", unique=True)
setlist_cache = _db["setlist_cache"]
# Non-unique compound index — songs can repeat within a show (Drums in both
# sets, reprises, etc.) and we now store position so the same song can have
# multiple rows per (song, date).
try:
    setlist_cache.drop_index("song_1_date_1")
except Exception:
    pass
setlist_cache.create_index([("song", 1), ("date", 1)])
_shows_year_cache  = _db["shows_year_cache"]   # _id = year str
_shows_src_cache   = _db["shows_src_cache"]    # _id = show_date str
_today_cache       = _db["today_cache"]         # _id = "MM-DD"
_tracks_cache_col  = _db["tracks_cache"]        # _id = archive identifier
_venue_cache_col   = _db["venue_cache"]         # _id = normalised venue str
_pool_cache_col    = _db["show_pool_cache"]     # _id = "all" | year str
_weather_cache_col = _db["weather_cache"]       # _id = show_date, permanent (weather never changes)
_segue_col         = _db["segue_cache"]         # _id = "from||to", count of occurrences
_releases_cache_col = _db["releases_cache"]     # _id = show_date, official Dead releases
_canonical_songs_col = _db["canonical_songs"]   # _id = norm_song name from deaddisc.com
_chat_msgs_col       = _db["chat_messages"]     # one doc per chat message
_chat_meta_col       = _db["chat_meta"]         # allowlist + room config
_chat_read_col       = _db["chat_read"]         # last-read timestamp per user/room

# Chat indexes — ts for sort/range, room for filter (well under 3-index cap)
_chat_msgs_col.create_index([("room", 1), ("ts", -1)])

# Seed the lounge allowlist if not present (idempotent). Edit via mongosh
# to change members:
#   db.chat_meta.updateOne(
#     {_id:"lounge_allowlist"},
#     {$set:{members:["camden","jmac","caleb","zack"]}})
_chat_meta_col.update_one(
    {"_id": "lounge_allowlist"},
    {"$setOnInsert": {"members": ["camden", "jmac", "caleb", "zack"]}},
    upsert=True,
)

# Load canonical song set into memory at startup. Authoritative gate for
# DEBUT / DROUGHT BREAKER badges and the Song Archive timeline. Things like
# "encore break", "tuning", "soundcheck only" entries don't appear because
# seed_songs.py filters them at the source.
_CANONICAL_SONGS = set()
_CANONICAL_LOADED_AT = 0.0
_CANONICAL_RELOAD_S = 300  # auto-refresh every 5 minutes

def _load_canonical_songs():
    global _CANONICAL_SONGS, _CANONICAL_LOADED_AT
    try:
        _CANONICAL_SONGS = {d["_id"] for d in _canonical_songs_col.find({}, {"_id": 1})}
        _CANONICAL_LOADED_AT = time.time()
    except Exception:
        # On error keep whatever we had previously
        pass
_load_canonical_songs()

def _is_canonical_song(name):
    """True if name is a real performed Dead song per the GDFD canonical list.
    Auto-reloads the in-memory set every 5 minutes so newly-seeded data
    becomes visible without a Render redeploy. If the canonical list isn't
    available, falls back to the _is_non_song heuristic."""
    if not name: return False
    # Lazy reload — picks up fresh seed_songs.py runs without app restart
    if time.time() - _CANONICAL_LOADED_AT > _CANONICAL_RELOAD_S:
        _load_canonical_songs()
    # Always reject patterns that match non-song regex even if the list
    # somehow contains them
    if _is_non_song(name): return False
    if not _CANONICAL_SONGS:
        return True  # list not seeded — pass anything that survived _is_non_song
    return name in _CANONICAL_SONGS
# TTL: auto-expire track metadata after 30 days (tracks rarely change)
_tracks_cache_col.create_index("ts", expireAfterSeconds=30 * 86400)

# ── Archive.org API ───────────────────────────────────────────────────────────
ARCHIVE_SEARCH   = "https://archive.org/advancedsearch.php"
ARCHIVE_METADATA = "https://archive.org/metadata"
ARCHIVE_DOWNLOAD = "https://archive.org/download"
COLLECTION       = "GratefulDead"

def _mcache_get(col, key, max_age_s=None):
    """Read from a MongoDB cache collection. Returns data or None."""
    doc = col.find_one({"_id": key}, {"data": 1, "ts": 1})
    if not doc:
        return None
    if max_age_s is not None:
        from datetime import datetime, timezone
        ts = doc.get("ts")
        if ts:
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            if (datetime.now(timezone.utc) - ts).total_seconds() > max_age_s:
                return None
    return doc.get("data")

def _mcache_set(col, key, data):
    from datetime import datetime, timezone
    col.update_one({"_id": key}, {"$set": {"data": data, "ts": datetime.now(timezone.utc)}}, upsert=True)

def archive_search(params):
    r = requests.get(ARCHIVE_SEARCH, params=params, timeout=15)
    r.raise_for_status()
    return r.json()

# ── Weather helpers ───────────────────────────────────────────────────────────
_WMO_CODES = {
    0: "Clear sky", 1: "Mainly clear", 2: "Partly cloudy", 3: "Overcast",
    45: "Foggy", 48: "Icy fog", 51: "Light drizzle", 53: "Drizzle", 55: "Heavy drizzle",
    61: "Light rain", 63: "Rain", 65: "Heavy rain",
    71: "Light snow", 73: "Snow", 75: "Heavy snow",
    80: "Rain showers", 81: "Heavy showers", 82: "Violent showers",
    95: "Thunderstorm", 96: "Hail storm",
}

def _wmo_to_text(code):
    c = int(code or 0)
    for k in sorted(_WMO_CODES.keys(), reverse=True):
        if c >= k:
            return _WMO_CODES[k]
    return "Unknown"

_coords_cache_val  = None
_coords_cache_lock = threading.Lock()

def _coords_index():
    global _coords_cache_val
    if _coords_cache_val is not None:
        return _coords_cache_val
    with _coords_cache_lock:
        if _coords_cache_val is not None:
            return _coords_cache_val
        lru = _cache_get("coords:index")
        if lru is not None:
            _coords_cache_val = lru
            return lru
        tbl = _get_map_cache_table()
        row = tbl.find_one({"_id": "shows_map"}, {"shows": 1})
        if not row or not row.get("shows"):
            return {}
        idx = {s["date"]: [s["lat"], s["lng"]] for s in row["shows"]
               if s.get("lat") and s.get("lng")}
        _cache_set("coords:index", idx)
        _coords_cache_val = idx
        return idx

def archive_metadata(identifier):
    r = requests.get(f"{ARCHIVE_METADATA}/{identifier}", timeout=15)
    r.raise_for_status()
    return r.json()

# ── Auth helpers ──────────────────────────────────────────────────────────────
def login_required(f):
    @functools.wraps(f)
    def decorated(*args, **kwargs):
        if "username" not in session:
            return jsonify({"error": "Not logged in"}), 401
        return f(*args, **kwargs)
    return decorated

def current_user():
    return session.get("username")

# ── Auth routes ───────────────────────────────────────────────────────────────
@app.route("/api/auth/register", methods=["POST"])
def register():
    data = request.get_json(silent=True) or {}
    username = (data.get("username") or "").strip().lower()
    password = data.get("password") or ""
    if not username or not password:
        return jsonify({"error": "Username and password required"}), 400
    if len(username) < 3:
        return jsonify({"error": "Username must be at least 3 characters"}), 400
    if len(password) < 6:
        return jsonify({"error": "Password must be at least 6 characters"}), 400
    import re
    if not re.match(r'^[a-z0-9_-]+$', username):
        return jsonify({"error": "Username may only contain letters, numbers, _ and -"}), 400
    if users_table.find_one({"username": username}):
        return jsonify({"error": "Username already taken"}), 409
    users_table.insert_one({"username": username, "password_hash": generate_password_hash(password)})
    session.permanent = True
    session["username"] = username
    return jsonify({"ok": True, "username": username})

@app.route("/api/auth/login", methods=["POST"])
def login():
    data = request.get_json(silent=True) or {}
    username = (data.get("username") or "").strip().lower()
    password = data.get("password") or ""
    user = users_table.find_one({"username": username})
    if not user or not check_password_hash(user["password_hash"], password):
        return jsonify({"error": "Invalid username or password"}), 401
    session.permanent = True
    session["username"] = username
    return jsonify({"ok": True, "username": username})

@app.route("/api/auth/logout", methods=["POST"])
def logout():
    session.clear()
    return jsonify({"ok": True})

@app.route("/api/auth/me")
def me():
    if "username" in session:
        return jsonify({"username": session["username"]})
    return jsonify({"username": None})

@app.route("/api/admin/rename-user", methods=["POST"])
@login_required
def rename_user():
    """Rename a user across all collections. Only the logged-in user can rename themselves,
    or any user can rename another if they know the old username (admin-style for small deployments)."""
    data = request.get_json(silent=True) or {}
    old_name = (data.get("old_username") or "").strip().lower()
    new_name = (data.get("new_username") or "").strip().lower()
    if not old_name or not new_name:
        return jsonify({"error": "old_username and new_username required"}), 400
    import re
    if not re.match(r'^[a-z0-9_-]+$', new_name):
        return jsonify({"error": "new_username may only contain letters, numbers, _ and -"}), 400
    if users_table.find_one({"username": new_name}):
        return jsonify({"error": "Username already taken"}), 409
    if not users_table.find_one({"username": old_name}):
        return jsonify({"error": "User not found"}), 404
    if old_name != current_user():
        return jsonify({"error": "Forbidden"}), 403
    users_table.update_one({"username": old_name}, {"$set": {"username": new_name}})
    for col in [listens_table, ratings_table, show_ratings_table, notes_table]:
        col.update_many({"username": old_name}, {"$set": {"username": new_name}})
    if session.get("username") == old_name:
        session["username"] = new_name
    return jsonify({"ok": True, "old_username": old_name, "new_username": new_name})

# ── Ratings routes ────────────────────────────────────────────────────────────
@app.route("/api/ratings", methods=["POST"])
@login_required
def upsert_rating():
    data = request.get_json(silent=True) or {}
    track_id    = data.get("track_id")
    track_title = data.get("track_title", "")
    show_date   = data.get("show_date", "")
    source_id   = str(data.get("source_id", ""))
    try:
        stars = float(data.get("stars", 0))
        stars = round(stars * 2) / 2  # round to nearest 0.5
    except (ValueError, TypeError):
        return jsonify({"error": "stars must be a number"}), 400
    if not track_id or not (0.5 <= stars <= 5):
        return jsonify({"error": "track_id and stars (1-5) required"}), 400
    username = current_user()
    record = {"username": username, "track_id": track_id, "track_title": track_title,
              "show_date": show_date, "source_id": source_id, "stars": stars}
    ratings_table.update_one({"username": username, "track_id": track_id}, {"$set": record}, upsert=True)
    return jsonify({"ok": True, "stars": stars})

@app.route("/api/ratings", methods=["DELETE"])
@login_required
def delete_rating():
    data = request.get_json(silent=True) or {}
    track_id = data.get("track_id")
    if not track_id:
        return jsonify({"error": "track_id required"}), 400
    username = current_user()
    ratings_table.delete_one({"username": username, "track_id": track_id})
    return jsonify({"ok": True})

@app.route("/api/ratings/mine")
@login_required
def my_ratings():
    username = current_user()
    rows = list(ratings_table.find({"username": username}, {"_id": 0}).sort([("show_date", 1), ("track_title", 1)]))
    return jsonify(rows)

@app.route("/api/ratings/show")
@login_required
def show_ratings():
    source_id = request.args.get("source_id", "")
    username = current_user()
    rows = ratings_table.find({"username": username, "source_id": source_id}, {"_id": 0})
    return jsonify({r["track_id"]: r["stars"] for r in rows})

# ── Show ratings routes ───────────────────────────────────────────────────────
@app.route("/api/show-ratings", methods=["POST"])
@login_required
def upsert_show_rating():
    data = request.get_json(silent=True) or {}
    show_id   = data.get("show_id", "")
    venue     = data.get("venue", "")
    try:
        stars = float(data.get("stars", 0))
        stars = round(stars * 2) / 2
    except (ValueError, TypeError):
        return jsonify({"error": "stars must be a number"}), 400
    if not show_id or not (0.5 <= stars <= 5):
        return jsonify({"error": "show_id and stars (1-5) required"}), 400
    username = current_user()
    record = {"username": username, "show_id": show_id, "venue": venue, "stars": stars}
    show_ratings_table.update_one({"username": username, "show_id": show_id}, {"$set": record}, upsert=True)
    return jsonify({"ok": True, "stars": stars})

@app.route("/api/show-ratings", methods=["DELETE"])
@login_required
def delete_show_rating():
    data = request.get_json(silent=True) or {}
    show_id = data.get("show_id", "")
    if not show_id:
        return jsonify({"error": "show_id required"}), 400
    username = current_user()
    show_ratings_table.delete_one({"username": username, "show_id": show_id})
    return jsonify({"ok": True})

@app.route("/api/show-ratings/mine")
@login_required
def my_show_ratings():
    username = current_user()
    rows = list(show_ratings_table.find({"username": username}, {"_id": 0}).sort("show_id", 1))
    return jsonify(rows)

@app.route("/api/show-ratings/user/<username>")
def user_show_ratings(username):
    rows = list(show_ratings_table.find({"username": username}, {"_id": 0, "username": 0}).sort("show_id", 1))
    return jsonify(rows)

@app.route("/api/show-ratings/lookup")
@login_required
def lookup_show_rating():
    show_id = request.args.get("show_id", "")
    username = current_user()
    row = show_ratings_table.find_one({"username": username, "show_id": show_id}, {"_id": 0})
    return jsonify({"stars": row["stars"] if row else 0})

@app.route("/api/show-ratings/community")
def community_show_rating():
    """Community-wide average rating for a single show.
    Returns {show_id, avg, count}. avg is a float rounded to 2dp; both are 0
    when nobody has rated the show yet (endpoint still 200s, not 404, so the
    beta client can render a neutral state)."""
    show_id = request.args.get("show_id", "").strip()
    if not show_id:
        return jsonify({"error": "show_id required"}), 400
    cache_key = f"show-rating-community:{show_id}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return jsonify(cached)
    agg = list(show_ratings_table.aggregate([
        {"$match": {"show_id": show_id}},
        {"$group": {"_id": None, "avg": {"$avg": "$stars"}, "count": {"$sum": 1}}},
    ]))
    if agg:
        avg = round(float(agg[0]["avg"] or 0), 2)
        count = int(agg[0]["count"] or 0)
    else:
        avg, count = 0.0, 0
    result = {"show_id": show_id, "avg": avg, "count": count}
    _cache_set(cache_key, result)
    return jsonify(result)

# ── Archive.org proxy routes ──────────────────────────────────────────────────
@app.route("/")
def index():
    return render_template("index.html")

@app.route("/beta")
def beta():
    # Vite builds into static/beta/ with a manifest.json describing the entry
    # bundle. We read it at request time so a redeploy picks up new hashes
    # without a restart. If the bundle hasn't been built, fall back to a
    # helpful note instead of a 500.
    import json, os
    manifest_path = os.path.join(app.static_folder, "beta", ".vite", "manifest.json")
    entry_js = None
    entry_css = None
    try:
        with open(manifest_path, "r", encoding="utf-8") as f:
            manifest = json.load(f)
        entry = manifest.get("src/index.tsx") or next(
            (v for v in manifest.values() if v.get("isEntry")), None
        )
        if entry:
            entry_js = "/static/beta/" + entry["file"]
            css_files = entry.get("css") or []
            if css_files:
                entry_css = "/static/beta/" + css_files[0]
    except Exception:
        pass
    return render_template("beta.html", entry_js=entry_js, entry_css=entry_css)

@app.route("/api/today")
def today_in_history():
    from datetime import date
    today = date.today()
    mm = f"{today.month:02d}"
    dd = f"{today.day:02d}"
    cache_key = f"today:{mm}-{dd}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return jsonify(cached)
    mongo_cached = _mcache_get(_today_cache, f"{mm}-{dd}", max_age_s=86400)
    if mongo_cached is not None:
        _cache_set(cache_key, mongo_cached)
        return jsonify(mongo_cached)
    date_terms = " OR ".join(f"{y}-{mm}-{dd}" for y in range(1965, 1996))
    try:
        data = archive_search({
            "q": f"collection:{COLLECTION} AND date:({date_terms})",
            "fl[]": "identifier,title,date,coverage,avg_rating,num_reviews",
            "output": "json",
            "rows": 500,
            "sort[]": "date asc",
        })
    except (requests.exceptions.Timeout, requests.exceptions.RequestException):
        stale = _mcache_get(_today_cache, f"{mm}-{dd}")
        if stale is not None:
            _cache_set(cache_key, stale)
            return jsonify(stale)
        return jsonify({"error": "Archive.org unavailable"}), 502
    except Exception as e:
        return jsonify({"error": "Unexpected error"}), 500
    docs = data.get("response", {}).get("docs", [])
    result = []
    for doc in docs:
        date_str = doc.get("date") or ""
        if isinstance(date_str, list):
            date_str = date_str[0] if date_str else ""
        date_str = date_str[:10]
        if not date_str:
            continue
        title = doc.get("title", "")
        venue_name = ""
        if " at " in title and " on " in title:
            venue_name = title.split(" at ", 1)[1].split(" on ")[0].strip()
        identifier = doc["identifier"]
        source_type = _parse_source_type(identifier)
        avg_rating = doc.get("avg_rating")
        num_reviews = doc.get("num_reviews", 0) or 0
        score = _composite_score(avg_rating, num_reviews, source_type)
        result.append({
            "id": date_str,
            "identifier": identifier,
            "display_date": date_str,
            "venue": {
                "name": venue_name or title[:60],
                "location": doc.get("coverage", ""),
            },
            "source_type": source_type,
            "avg_rating": avg_rating,
            "num_reviews": num_reviews,
            "score": score,
        })
    result.sort(key=lambda x: x["score"], reverse=True)
    # Add community listen counts per show
    show_dates = [r["id"] for r in result]
    listen_counts = {}
    if show_dates:
        for bucket in listens_table.aggregate([
            {"$match": {"show_date": {"$in": show_dates}}},
            {"$group": {"_id": "$show_date", "count": {"$sum": 1}}},
        ]):
            listen_counts[bucket["_id"]] = bucket["count"]
    for r in result:
        r["community_listens"] = listen_counts.get(r["id"], 0)
    _cache_set(cache_key, result)
    _mcache_set(_today_cache, f"{mm}-{dd}", result)
    return jsonify(result)

@app.route("/api/years")
def years():
    # Grateful Dead active years
    return jsonify([{"year": str(y), "show_count": None} for y in range(1995, 1964, -1)])

def _community_stats_for_year(year):
    """Per-show community stats for a whole year in two aggregates.
    Returns {show_date: {listens, avg, count}}. Cached ~5min (default TTL)
    since listens/ratings tick during play but don't need to be live-live."""
    cache_key = f"community-year:{year}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached
    prefix = f"^{year}-"
    out = {}
    # Listens: count docs per show_date
    try:
        for row in listens_table.aggregate([
            {"$match": {"show_date": {"$regex": prefix}}},
            {"$group": {"_id": "$show_date", "count": {"$sum": 1}}},
        ]):
            out.setdefault(row["_id"], {"listens": 0, "avg": 0.0, "count": 0})["listens"] = int(row["count"])
    except Exception:
        pass
    # Show ratings: avg + count per show_id (show_id is the yyyy-mm-dd date)
    try:
        for row in show_ratings_table.aggregate([
            {"$match": {"show_id": {"$regex": prefix}}},
            {"$group": {"_id": "$show_id", "avg": {"$avg": "$stars"}, "count": {"$sum": 1}}},
        ]):
            d = out.setdefault(row["_id"], {"listens": 0, "avg": 0.0, "count": 0})
            d["avg"] = round(float(row["avg"] or 0), 2)
            d["count"] = int(row["count"] or 0)
    except Exception:
        pass
    _cache_set(cache_key, out)
    return out

def _enrich_shows_with_community(year, shows_list):
    """Merge per-year community stats into a shows list (in-place-safe copy)."""
    if not shows_list:
        return shows_list or []
    stats = _community_stats_for_year(year)
    out = []
    for s in shows_list:
        s2 = dict(s) if isinstance(s, dict) else s
        stat = stats.get(s2.get("id") or "") or {}
        s2["community_listens"] = stat.get("listens", 0)
        s2["community_avg"]     = stat.get("avg", 0.0)
        s2["community_count"]   = stat.get("count", 0)
        out.append(s2)
    return out

@app.route("/api/years/<year>/shows")
def shows(year):
    # Cache key includes a version — bump when the schema shape changes so
    # old cache entries don't leak stale fields (e.g. missing avg_rating).
    _shows_key = f"shows-v2:{year}"
    cache_key = _shows_key
    cached = _cache_get(cache_key)
    if cached is not None:
        return jsonify(_enrich_shows_with_community(year, cached))
    mongo_cached = _mcache_get(_shows_year_cache, _shows_key)
    if mongo_cached is not None:
        _cache_set(cache_key, mongo_cached)
        return jsonify(_enrich_shows_with_community(year, mongo_cached))
    try:
        data = archive_search({
            "q": f"collection:{COLLECTION} AND year:{year}",
            # Include Archive.org's per-recording avg_rating + num_reviews so
            # we can surface a rating for every show, not just the ones our
            # 4 users have rated locally. Same request, no extra cost.
            "fl[]": "identifier,title,date,coverage,avg_rating,num_reviews",
            "output": "json",
            "rows": 1000,
            "sort[]": "date asc",
        })
    except (requests.exceptions.Timeout, requests.exceptions.RequestException):
        stale = _mcache_get(_shows_year_cache, _shows_key) or _mcache_get(_shows_year_cache, year)
        if stale is not None:
            _cache_set(cache_key, stale)
            return jsonify(_enrich_shows_with_community(year, stale))
        return jsonify({"error": "Archive.org unavailable"}), 502
    except Exception as e:
        return jsonify({"error": "Unexpected error"}), 500
    docs = data.get("response", {}).get("docs", [])

    # Multiple recordings per date — pick the highest-rated as this show's
    # representative rating so the browse list has something meaningful.
    per_date = {}
    for doc in docs:
        date = doc.get("date") or ""
        if isinstance(date, list):
            date = date[0] if date else ""
        date = date[:10]
        if not date:
            continue
        try:
            rating = float(doc.get("avg_rating") or 0)
        except (ValueError, TypeError):
            rating = 0.0
        try:
            reviews = int(doc.get("num_reviews") or 0)
        except (ValueError, TypeError):
            reviews = 0
        existing = per_date.get(date)
        # Score = rating weighted by log(reviews+1) so a 5.0 with 1 review
        # doesn't outrank a 4.7 with 40 reviews.
        import math as _m
        score = rating * _m.log(reviews + 2)
        if existing and existing["_score"] >= score:
            continue
        title = doc.get("title", "")
        venue_name = ""
        if " at " in title and " on " in title:
            venue_name = title.split(" at ", 1)[1].split(" on ")[0].strip()
        per_date[date] = {
            "id": date,
            "display_date": date,
            "venue": {
                "name": venue_name or title[:60],
                "location": doc.get("coverage", ""),
            },
            "avg_rating": rating if rating > 0 else None,
            "num_reviews": reviews,
            "_score": score,
        }

    result = sorted(per_date.values(), key=lambda r: r["display_date"])
    for r in result:
        r.pop("_score", None)
    _cache_set(cache_key, result)
    _mcache_set(_shows_year_cache, _shows_key, result)
    return jsonify(_enrich_shows_with_community(year, result))

_SOURCE_TYPE_ORDER = {"SBD": 0, "MTX": 1, "FOB": 2, "AUD": 3, "UNK": 4}

_SOURCE_MULTIPLIER = {"SBD": 1.00, "MTX": 0.90, "FOB": 0.80, "AUD": 0.70, "UNK": 0.65}
_BAYES_C = 10      # reviews needed to earn 50% weight over prior
_GLOBAL_MEAN = 3.8 # prior: reasonable default for archive.org GD ratings

def _composite_score(avg_rating, num_reviews, source_type):
    m = _GLOBAL_MEAN
    C = _BAYES_C
    R = avg_rating if avg_rating is not None else m
    n = num_reviews or 0
    bayesian = (C * m + n * R) / (C + n)
    multiplier = _SOURCE_MULTIPLIER.get(source_type, 0.80)
    return round(bayesian * multiplier * 2, 2)  # 0–10 display scale

def _parse_source_type(identifier):
    parts = set(identifier.lower().replace("-", ".").split("."))
    if "sbd" in parts or "soundboard" in parts:
        return "SBD"
    if "mtx" in parts or "matrix" in parts:
        return "MTX"
    if "fob" in parts:
        return "FOB"
    if "aud" in parts or "audience" in parts:
        return "AUD"
    return "UNK"

def _parse_duration(raw):
    try:
        s = str(raw or "0")
        if ":" in s:
            parts = s.split(":")
            if len(parts) == 3:
                return int(parts[0]) * 3600 + int(parts[1]) * 60 + float(parts[2])
            return int(parts[0]) * 60 + float(parts[1])
        return float(s)
    except (ValueError, TypeError):
        return 0

def _enrich_and_sort_sources(sources):
    """Compute composite score per source, sort by it, mark top as recommended.
    Works on both freshly-fetched and cached source lists. Defensive — any
    scoring failure falls back to the original list unchanged."""
    if not sources or not isinstance(sources, list):
        return sources or []
    # Work on a shallow copy so we don't mutate the cached LRU/Mongo reference
    out = []
    for s in sources:
        if not isinstance(s, dict):
            continue
        s2 = dict(s)
        try:
            r = s2.get("archive_rating")
            if isinstance(r, str):
                try: r = float(r)
                except (ValueError, TypeError): r = None
            n = s2.get("archive_reviews", 0)
            if isinstance(n, str):
                try: n = int(n)
                except (ValueError, TypeError): n = 0
            n = n or 0
            s2["score"] = _composite_score(r, n, s2.get("source_type"))
        except Exception:
            s2["score"] = 0.0
        s2["recommended"] = False
        out.append(s2)
    try:
        out.sort(key=lambda s: s.get("score", 0), reverse=True)
        if out:
            out[0]["recommended"] = True
    except Exception:
        pass
    return out

@app.route("/api/shows/<path:show_id>/sources")
def show_sources(show_id):
    import re
    if not re.match(r'^\d{4}-\d{2}-\d{2}', show_id):
        return jsonify({"error": "invalid show_id"}), 400
    cache_key = f"sources:{show_id}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return jsonify(_enrich_and_sort_sources(cached))
    mongo_cached = _mcache_get(_shows_src_cache, show_id)
    if mongo_cached is not None:
        _cache_set(cache_key, mongo_cached)
        return jsonify(_enrich_and_sort_sources(mongo_cached))
    try:
        data = archive_search({
            "q": f"collection:{COLLECTION} AND date:{show_id}*",
            "fl[]": "identifier,title,avg_rating,num_reviews",
            "output": "json",
            "rows": 100,
        })
    except (requests.exceptions.Timeout, requests.exceptions.RequestException):
        stale = _mcache_get(_shows_src_cache, show_id)
        if stale is not None:
            _cache_set(cache_key, stale)
            return jsonify(stale)
        return jsonify({"error": "Archive.org unavailable"}), 502
    except Exception as e:
        return jsonify({"error": "Unexpected error"}), 500
    docs = data.get("response", {}).get("docs", [])

    sources = []
    for doc in docs:
        identifier = doc["identifier"]
        source_type = _parse_source_type(identifier)
        sources.append({
            "id": identifier,
            "title": doc.get("title", identifier),
            "source_type": source_type,
            "archive_rating": doc.get("avg_rating"),
            "archive_reviews": doc.get("num_reviews", 0),
            "sets": None,
        })

    _cache_set(cache_key, sources)
    _mcache_set(_shows_src_cache, show_id, sources)
    return jsonify(_enrich_and_sort_sources(sources))

def _norm_album_name(name):
    """Fuzzy-normalize an Archive.org album tag so trivial typos coalesce.
    Strips all non-alphanumeric characters and lowercases. Example:
      '1966-05-19 - Avalon Ballroom' → '19660519avalonballroom'
      '1966-05-19- Avalon Ballroom'  → '19660519avalonballroom'
    Both collapse to the same key so all tracks land in one set."""
    import re as _r
    return _r.sub(r'[^a-z0-9]+', '', (name or '').lower())

def _track_sort_key(t, ord_idx=0):
    """Sort key: numbered tracks first (in number order), then un-numbered
    tracks in their original file order. Fixes sources where the taper
    numbered only one set — un-numbered files were sorting to position 0
    and displacing the numbered ones."""
    tn = t.get("track") or 0
    return (1 if tn == 0 else 0, tn, ord_idx)

def _fix_cached_sets(tracks_doc):
    """Re-coalesce sets in a cached tracks_doc using fuzzy album matching,
    AND re-sort tracks within each set so un-numbered files land at the end.
    Idempotent — re-running on an already-clean doc is a no-op. Handles
    existing MongoDB cache entries built before the sort fix."""
    if not tracks_doc or not isinstance(tracks_doc, dict):
        return tracks_doc
    sets = tracks_doc.get("sets")
    if not sets or not isinstance(sets, list):
        return tracks_doc
    by_norm = {}
    display = {}
    for s in sets:
        norm = _norm_album_name(s.get("name", ""))
        if norm not in by_norm:
            by_norm[norm] = []
            display[norm] = s.get("name", "")
        by_norm[norm].extend(s.get("tracks", []))
    # Re-sort tracks within each merged set using the new key that pushes
    # un-numbered tracks to the end. Preserve original relative order for
    # ties via enumerate.
    for tracks in by_norm.values():
        indexed = list(enumerate(tracks))
        indexed.sort(key=lambda pair: _track_sort_key(pair[1], pair[0]))
        tracks[:] = [t for _, t in indexed]
    # Sort sets by their FIRST-appearing track number ignoring un-numbered
    # (since a set can be all-un-numbered — Set 2 of the Willy source is)
    def _set_sort_val(s):
        for t in s["tracks"]:
            tn = t.get("track") or 0
            if tn > 0:
                return tn
        return 999
    new_sets = sorted(
        [{"name": display[k], "tracks": v} for k, v in by_norm.items()],
        key=_set_sort_val
    )
    # If nothing changed structurally AND track order matches, return original
    if len(new_sets) == len(sets):
        # Compare track orders per set to see if a re-sort occurred
        same = True
        for old, new in zip(sets, new_sets):
            old_ids = [t.get("id") for t in old.get("tracks", [])]
            new_ids = [t.get("id") for t in new.get("tracks", [])]
            if old_ids != new_ids:
                same = False
                break
        if same:
            return tracks_doc
    out = dict(tracks_doc)
    out["sets"] = new_sets
    return out

@app.route("/api/sources/<path:identifier>/tracks")
def source_tracks(identifier):
    cache_key = f"tracks:{identifier}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return jsonify(_fix_cached_sets(cached))
    mongo_cached = _mcache_get(_tracks_cache_col, identifier)
    if mongo_cached is not None:
        fixed = _fix_cached_sets(mongo_cached)
        _cache_set(cache_key, fixed)
        return jsonify(fixed)
    try:
        meta = archive_metadata(identifier)
    except (requests.exceptions.Timeout, requests.exceptions.RequestException):
        stale = _mcache_get(_tracks_cache_col, identifier)
        if stale is not None:
            _cache_set(cache_key, stale)
            return jsonify(stale)
        return jsonify({"error": "Archive.org unavailable"}), 502
    except Exception as e:
        return jsonify({"error": "Unexpected error"}), 500

    item_meta = meta.get("metadata", {})
    files = meta.get("files", [])
    mp3s = [f for f in files if f.get("format") in ("VBR MP3", "MP3", "128Kbps MP3", "64Kbps MP3")]

    # Group tracks by FUZZY-normalized album name so Archive.org typos
    # (e.g. "1966-05-19 - Avalon" vs "1966-05-19- Avalon" — missing space)
    # don't split tracks into multiple phantom sets.
    discs = {}            # norm_key -> list of track dicts
    disc_display = {}     # norm_key -> first-seen display name
    for ord_idx, f in enumerate(mp3s):
        album = f.get("album") or "Set 1"
        norm = _norm_album_name(album)
        if norm not in discs:
            discs[norm] = []
            disc_display[norm] = album
        try:
            track_num = int(f.get("track") or 0)
        except (ValueError, TypeError):
            track_num = 0
        discs[norm].append({
            "id": f["name"],
            "title": f.get("title") or f["name"],
            "duration": _parse_duration(f.get("length")),
            "mp3_url": f"{ARCHIVE_DOWNLOAD}/{identifier}/{requests.utils.quote(f['name'])}",
            "track": track_num,
            "_ord": ord_idx,
        })

    # Sort each disc by track number. Files with no track number (track==0)
    # get pushed to the END and preserve their original file-list order —
    # some tapers only number one set (e.g. Set 1 gets 1..11, Set 2 all left
    # blank). Un-numbered files sorting to position 0 would otherwise put
    # Set 2 before Set 1. Stable sort keeps within-group order.
    for disc in discs.values():
        disc.sort(key=lambda t: (1 if t["track"] == 0 else 0, t["track"], t.get("_ord", 0)))
        for t in disc:
            t.pop("_ord", None)

    # Sort sets by the minimum track number within each — preserves the
    # show's actual play order even if album names sort alphabetically wrong.
    sets = sorted(
        [{"name": disc_display[k], "tracks": v} for k, v in discs.items()],
        key=lambda s: min((t["track"] for t in s["tracks"]), default=999)
    )
    result = {
        "sets": sets,
        "lineage": item_meta.get("source") or item_meta.get("lineage") or "",
        "taper": item_meta.get("taper") or "",
        "transferer": item_meta.get("transferer") or "",
    }
    _cache_set(cache_key, result)
    _mcache_set(_tracks_cache_col, identifier, result)
    # Populate setlist_cache in background for gap/rarity features
    import re as _re
    date_str = (item_meta.get("date") or "")[:10]
    if date_str and _re.match(r'^\d{4}-\d{2}-\d{2}$', date_str):
        _titles = [t["title"] for s in sets for t in s.get("tracks", [])]
        def _bg_index(d=date_str, ts=_titles, src_id=identifier):
            norms = []
            for pos, title in enumerate(ts):
                clean = title.rstrip('>').strip()
                n = _norm_song(clean)
                if n and len(n) > 2:
                    try:
                        setlist_cache.update_one(
                            {"song": n, "date": d, "position": pos, "source_id": src_id},
                            {"$setOnInsert": {"song": n, "date": d, "position": pos, "source_id": src_id}},
                            upsert=True
                        )
                    except Exception:
                        pass
                norms.append((title.strip(), n))
            # Detect segues: track title ending with ">" segues into the next
            for i, (raw, norm_a) in enumerate(norms):
                if raw.endswith('>') and i + 1 < len(norms):
                    norm_b = norms[i + 1][1]
                    if norm_a and norm_b and len(norm_a) > 2 and len(norm_b) > 2:
                        pair_id = f"{norm_a}||{norm_b}"
                        try:
                            _segue_col.update_one(
                                {"_id": pair_id},
                                {"$inc": {"count": 1},
                                 "$setOnInsert": {"from": norm_a, "to": norm_b}},
                                upsert=True
                            )
                        except Exception:
                            pass
        threading.Thread(target=_bg_index, daemon=True).start()
    return jsonify(result)

# ── Listen tracking ───────────────────────────────────────────────────────────
@app.route("/api/listens", methods=["POST"])
@login_required
def record_listen():
    from datetime import datetime, timezone
    data = request.get_json(silent=True) or {}
    try:
        seconds = int(data.get("seconds", 0))
    except (ValueError, TypeError):
        return jsonify({"error": "seconds must be a number"}), 400
    if seconds < 5:
        return jsonify({"ok": True})  # ignore tiny accidental plays
    session_id = data.get("session_id", "")
    username = current_user()
    now = datetime.now(timezone.utc).isoformat()
    if session_id:
        # Upsert: update seconds on existing session, insert if new
        listens_table.update_one(
            {"username": username, "session_id": session_id},
            {"$set": {
                "username":    username,
                "session_id":  session_id,
                "track_id":    data.get("track_id", ""),
                "track_title": data.get("track_title", ""),
                "show_id":     data.get("show_id", ""),
                "show_date":   data.get("show_date", ""),
                "source_id":   data.get("source_id", ""),
                "seconds":     seconds,
                "ts":          now,
            }},
            upsert=True
        )
    else:
        listens_table.insert_one({
            "username":    username,
            "track_id":    data.get("track_id", ""),
            "track_title": data.get("track_title", ""),
            "show_id":     data.get("show_id", ""),
            "show_date":   data.get("show_date", ""),
            "source_id":   data.get("source_id", ""),
            "seconds":     seconds,
            "ts":          now,
        })
    return jsonify({"ok": True})

@app.route("/api/community/now-spinning")
def community_now_spinning():
    """Genuinely-active listeners (not a 7-day rollup). A user counts as
    'currently listening' if they pinged the listens endpoint in the last
    5 minutes — listens are auto-recorded ~every 15s while audio plays,
    so the window catches anyone actively streaming."""
    from datetime import datetime, timezone, timedelta
    # Custom short TTL (~20s) — the global 5-min LRU is too stale for live status
    _cache_entry = _cache.get("community:now-spinning")
    if _cache_entry and time.time() - _cache_entry["ts"] < 20:
        return jsonify(_cache_entry["val"])
    since = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
    # Total distinct users active right now
    try:
        active_users = listens_table.distinct(
            "username",
            {"ts": {"$gte": since}}
        )
        active_count = len(active_users)
    except Exception:
        active_count = 0
    # Top shows being spun, by distinct-user count
    rows = list(listens_table.aggregate([
        {"$match": {"ts": {"$gte": since}, "show_date": {"$exists": True, "$ne": ""}}},
        # Collapse per (user, show) — one row per pair
        {"$group": {"_id": {"u": "$username", "s": "$show_date"}}},
        # Now count distinct users per show
        {"$group": {"_id": "$_id.s", "count": {"$sum": 1}}},
        {"$sort": {"count": -1}},
        {"$limit": 5},
        {"$project": {"show_date": "$_id", "count": 1, "_id": 0}},
    ]))
    result = {"active": active_count, "rows": rows}
    # Short LRU cache — refresh in-flight requests but don't stay stale long
    _cache_set("community:now-spinning", result)
    return jsonify(result)

@app.route("/api/shows/<path:show_date>/setlist-stats", methods=["POST"])
def show_setlist_stats(show_date):
    import re as _re
    from datetime import date as _dc
    if not _re.match(r'^\d{4}-\d{2}-\d{2}$', show_date):
        return jsonify({"error": "invalid date"}), 400
    data = request.get_json(force=True) or {}
    raw_songs = data.get("songs", [])
    if not isinstance(raw_songs, list):
        return jsonify({"error": "songs must be a list"}), 400

    norm_to_raw = {}
    for title in raw_songs:
        n = _norm_song(title)
        if _is_canonical_song(n) and n not in norm_to_raw:
            norm_to_raw[n] = title
    norm_titles = list(norm_to_raw.keys())

    # Same show + same tracklist always computes the same answer, and show
    # detail re-requests it on every open.
    _stats_key = "setlist-stats:%s:%s" % (
        show_date,
        hashlib.sha1("|".join(sorted(norm_titles)).encode("utf-8")).hexdigest()[:16],
    )
    _stats_cached = _cache_get(_stats_key)
    if _stats_cached is not None:
        return jsonify(_stats_cached)

    # Save this show's setlist in background
    def _save():
        for n in norm_titles:
            try:
                setlist_cache.update_one(
                    {"song": n, "date": show_date},
                    {"$setOnInsert": {"song": n, "date": show_date}},
                    upsert=True
                )
            except Exception:
                pass
    threading.Thread(target=_save, daemon=True).start()

    # Every song's play dates in ONE round trip. This used to be a query per
    # song — a 20-song setlist meant 20 sequential Atlas round trips and the
    # endpoint measured ~2.9s in production, the single slowest thing in either
    # UI. Grouping server-side makes it one.
    dates_by_song = {}
    if norm_titles:
        try:
            for row in setlist_cache.aggregate([
                {"$match": {"song": {"$in": norm_titles}}},
                {"$group": {"_id": "$song", "dates": {"$addToSet": "$date"}}},
            ]):
                dates_by_song[row["_id"]] = row.get("dates") or []
        except Exception:
            # Fall back to per-song reads rather than returning nothing.
            for n in norm_titles:
                try:
                    dates_by_song[n] = [
                        d["date"] for d in setlist_cache.find({"song": n}, {"date": 1, "_id": 0})
                    ]
                except Exception:
                    dates_by_song[n] = []

    # Gap data per song
    song_data = {}
    for n in norm_titles:
        all_dates = sorted(set(dates_by_song.get(n) or []))
        prev_date  = next((d for d in reversed(all_dates) if d < show_date), None)
        next_date  = next((d for d in all_dates if d > show_date), None)
        perf_num   = sum(1 for d in all_dates if d <= show_date)
        total      = len(all_dates)
        gap_before = None
        if prev_date:
            try:
                gap_before = (_dc.fromisoformat(show_date) - _dc.fromisoformat(prev_date)).days
            except Exception:
                pass

        # Drought breaker rank: where does this gap sit among ALL gaps for this song?
        drought_rank = None
        if gap_before is not None and len(all_dates) >= 2:
            try:
                all_gaps = []
                for i in range(1, len(all_dates)):
                    g = (_dc.fromisoformat(all_dates[i]) - _dc.fromisoformat(all_dates[i-1])).days
                    all_gaps.append(g)
                # Rank = how many gaps are larger than this one (1 = longest ever)
                drought_rank = sum(1 for g in all_gaps if g > gap_before) + 1
            except Exception:
                pass

        song_data[n] = {
            "raw": norm_to_raw[n], "prev_date": prev_date, "next_date": next_date,
            "gap_before": gap_before, "perf_num": perf_num, "total": total,
            "is_debut": perf_num == 1 and total >= 1,
            "drought_rank": drought_rank,  # 1 = longest gap ever for this song
        }

    # Rarity score. `total` already is this song's play count from the
    # aggregation above, so the old count_documents-per-song fallback (another
    # N queries whenever _SONG_PLAYS missed) is no longer needed.
    def _rarity(n):
        plays = _SONG_PLAYS.get(n)
        if plays is None:
            plays = max(len(dates_by_song.get(n) or []), 5)
        return max(0, min(100, round((1 - plays / _TOTAL_SHOWS) * 100)))

    rarities = [_rarity(n) for n in norm_titles]
    score = round(sum(rarities) / len(rarities)) if rarities else 50
    label = ("Legendary" if score >= 90 else "Special Night" if score >= 75
             else "Rare Night" if score >= 60 else "Solid Night" if score >= 40
             else "Common Night")
    _payload = {"rarity_score": score, "rarity_label": label, "songs": song_data}
    _cache_set(_stats_key, _payload)
    return jsonify(_payload)

@app.route("/api/listens/stats")
@login_required
def listen_stats():
    import re as _re
    from collections import defaultdict
    username = current_user()
    year     = request.args.get("year", "")  # optional e.g. "2024"
    if year and not _re.match(r'^\d{4}$', year):
        year = ""

    query = {"username": username}
    if year:
        query["show_date"] = {"$regex": f"^{year}-"}

    rows = list(listens_table.find(query, {"seconds": 1, "show_date": 1, "show_id": 1, "track_id": 1, "track_title": 1, "ts": 1, "_id": 0}))

    total_seconds = sum(r["seconds"] for r in rows)

    all_years_set = set()
    by_show = defaultdict(lambda: {"seconds": 0, "show_date": ""})
    by_track = defaultdict(lambda: {"seconds": 0, "track_title": "", "show_date": ""})

    for r in rows:
        show_date = r.get("show_date") or r.get("show_id") or ""
        yr = show_date[:4]
        if yr.isdigit():
            all_years_set.add(yr)

        # by_show
        by_show[show_date]["seconds"] += r["seconds"]
        by_show[show_date]["show_date"] = show_date

        # by_track
        k = r.get("track_id", r.get("track_title", ""))
        by_track[k]["seconds"] += r["seconds"]
        by_track[k]["track_title"] = r.get("track_title", k)
        by_track[k]["show_date"] = show_date

    all_years = sorted(all_years_set, reverse=True)

    # Top songs: group by normalized title across all shows
    # Keys and values are both in normalized (no-punctuation) form so the lookup
    # works after stripping apostrophes/punctuation from the raw title.
    _ALIASES = {
        "gdtrfb":                         "going down the road feeling bad",
        "going down the road feelin bad": "going down the road feeling bad",
        "goin down the road feeling bad": "going down the road feeling bad",
        "goin down the road feelin bad":  "going down the road feeling bad",
        "nfa":                            "not fade away",
        "pitb":                           "playing in the band",
        "tleo":                           "the other one",
        "st stephen":                     "saint stephen",
        "lovelight":                      "turn on your lovelight",
        "turn on your love light":        "turn on your lovelight",
        "sugar mag":                      "sugar magnolia",
        "truckin":                        "truckin",
        "me  my uncle":                   "me and my uncle",   # "me & my uncle" after stripping &
        "iko":                            "iko iko",
        "china cat":                      "china cat sunflower",
        "its all over now":               "its all over now",
        "death dont have no mercy":       "death dont have no mercy",
        "deaths dont have no mercy":      "death dont have no mercy",
        "death don t have no mercy":      "death dont have no mercy",
    }

    def _norm(title):
        t = (title or "").lower().strip()
        t = _re.sub(r'^[\d\s\.\-]+', '', t)       # strip leading track numbers
        t = _re.sub(r'\s*[-=>]+\s*.*$', '', t)    # strip transitions e.g. "-> Eyes", "> China"
        t = _re.sub(r"[''`&]", '', t)              # remove apostrophes/ampersands
        t = _re.sub(r'[^\w\s]', '', t)             # strip remaining punctuation
        t = _re.sub(r'\s+', ' ', t).strip()
        return _ALIASES.get(t, t)

    by_song = defaultdict(lambda: {"seconds": 0, "shows": set(), "title": ""})
    for r in rows:
        raw = r.get("track_title", "")
        norm = _norm(raw)
        if not norm:
            continue
        show = r.get("show_date") or r.get("show_id") or ""
        by_song[norm]["seconds"] += r["seconds"]
        by_song[norm]["shows"].add(show)
        by_song[norm]["title"] = by_song[norm]["title"] or raw  # keep first seen display title

    top_songs = sorted(
        [{"title": v["title"], "norm": k, "seconds": v["seconds"], "show_count": len(v["shows"])}
         for k, v in by_song.items()],
        key=lambda x: x["show_count"],
        reverse=True,
    )[:20]

    top_shows  = sorted(by_show.values(),  key=lambda x: x["seconds"], reverse=True)[:10]
    top_tracks = sorted(by_track.values(), key=lambda x: x["seconds"], reverse=True)[:10]

    # Available years — when filtered by year, use distinct() to get all years;
    # otherwise all_years_set was already built from rows above.
    if year:
        all_years = sorted({
            d[:4] for d in listens_table.distinct("show_date", {"username": username})
            if d and len(d) >= 4 and d[:4].isdigit()
        }, reverse=True)
    # else: all_years is already set from all_years_set on line 917

    # Era bucketing
    ERAS = [
        ("Primal Dead",   1965, 1969),
        ("Anthem Era",    1970, 1972),
        ("Wall of Sound", 1973, 1974),
        ("Comeback",      1976, 1979),
        ("Brent Years",   1980, 1990),
        ("Final Years",   1991, 1995),
    ]
    era_seconds = {name: 0 for name, _, _ in ERAS}
    for r in rows:
        show_date = r.get("show_date") or r.get("show_id") or ""
        yr_str = show_date[:4]
        if not yr_str.isdigit():
            continue
        yr = int(yr_str)
        for name, start, end in ERAS:
            if start <= yr <= end:
                era_seconds[name] += r["seconds"]
                break
    by_era = [{"era": name, "seconds": era_seconds[name]} for name, _, _ in ERAS if era_seconds[name] > 0]

    # Streak: consecutive calendar days with any listen ending today.
    # Use rows (already fetched) when unfiltered; otherwise cap at 400 days
    # since no streak can exceed that without breaking.
    from datetime import date as _date_cls, timedelta as _td
    _today = _date_cls.today()
    if year:
        from datetime import datetime as _dt2, timezone as _tz2
        _streak_since = (_dt2.now(_tz2.utc) - _td(days=400)).isoformat()
        _ts_src = listens_table.find(
            {"username": username, "ts": {"$gte": _streak_since}},
            {"ts": 1, "_id": 0}
        )
    else:
        _ts_src = rows
    _all_ts = sorted(set(
        r["ts"][:10] for r in _ts_src
        if r.get("ts") and len(r.get("ts", "")) >= 10
    ), reverse=True)
    streak = 0
    _check = _today
    for _ds in _all_ts:
        try:
            _d = _date_cls.fromisoformat(_ds)
        except Exception:
            continue
        if _d == _check:
            streak += 1
            _check -= _td(days=1)
        elif _d < _check:
            break

    # Listening heatmap: distinct shows per day for the last 365 days
    from datetime import datetime as _dt, timezone as _tz, timedelta as _td
    _since = (_dt.now(_tz.utc) - _td(days=364)).isoformat()
    _day_shows = {}
    for doc in listens_table.find(
        {"username": username, "ts": {"$gte": _since}},
        {"ts": 1, "show_date": 1, "_id": 0}
    ):
        day  = (doc.get("ts") or "")[:10]
        show = doc.get("show_date") or ""
        if day and show:
            _day_shows.setdefault(day, set()).add(show)
    cal_data = [{"date": k, "count": len(v)} for k, v in sorted(_day_shows.items())]

    # Favorite year: most seconds by year (from listens rows already fetched)
    _yr_seconds = defaultdict(int)
    for r in rows:
        _yr = (r.get("show_date") or r.get("show_id") or "")[:4]
        if _yr.isdigit():
            _yr_seconds[_yr] += int(r.get("seconds") or 0)
    favorite_year = max(_yr_seconds.items(), key=lambda kv: kv[1])[0] if _yr_seconds else ""

    # Favorite venue: join top show_ids against show_ratings_table (only source
    # of venue strings we already store). Best-effort; empty when no match.
    favorite_venue = ""
    if top_shows:
        try:
            top_ids = [s["show_date"] for s in top_shows if s.get("show_date")]
            venue_map = {}
            for r in show_ratings_table.find(
                {"show_id": {"$in": top_ids}, "venue": {"$exists": True, "$ne": ""}},
                {"show_id": 1, "venue": 1, "_id": 0},
            ):
                venue_map.setdefault(r["show_id"], r.get("venue") or "")
            for s in top_shows:
                v = venue_map.get(s.get("show_date"))
                if v:
                    favorite_venue = v
                    break
        except Exception:
            favorite_venue = ""

    return jsonify({
        "total_seconds":  total_seconds,
        "total_listens":  len(rows),
        "top_shows":      top_shows,
        "top_tracks":     top_tracks,
        "top_songs":      top_songs,
        "years":          all_years,
        "year":           year,
        "by_era":         by_era,
        "eras":           by_era,   # alias — task-spec name
        "streak":         streak,
        "streak_days":    streak,   # alias — task-spec name
        "cal_data":       cal_data,
        "favorite_year":  favorite_year,
        "favorite_venue": favorite_venue,
    })

# ── Leaderboard ───────────────────────────────────────────────────────────────
@app.route("/api/leaderboard")
@login_required
def leaderboard():
    from collections import defaultdict
    from datetime import datetime, timezone, timedelta
    period = request.args.get("period", "week")
    query = {}
    if period == "week":
        since = (datetime.now(timezone.utc) - timedelta(days=7)).isoformat()
        query["ts"] = {"$gte": since}
    elif period == "month":
        since = (datetime.now(timezone.utc) - timedelta(days=30)).isoformat()
        query["ts"] = {"$gte": since}
    # Aggregate server-side — avoids loading every listen record into Python memory
    agg_query = dict(query)
    by_user = {}
    for r in listens_table.aggregate([
        {"$match": agg_query},
        {"$group": {
            "_id": "$username",
            "seconds": {"$sum": "$seconds"},
            "shows": {"$addToSet": {"$ifNull": ["$show_id", "$show_date"]}},
        }},
    ]):
        u = r["_id"] or ""
        by_user[u] = {"seconds": r["seconds"], "shows": set(r["shows"])}
    usernames = list(by_user.keys())
    user_docs = {d["username"]: d for d in users_table.find(
        {"username": {"$in": usernames}}, {"username": 1, "display_name": 1, "_id": 0}
    )}
    # Compute streak for all leaderboard users efficiently
    from datetime import date as _date, timedelta as _td
    _today = _date.today()
    streak_map = {}
    try:
        _streak_cutoff = (datetime.now(timezone.utc) - timedelta(days=400)).isoformat()
        for row in listens_table.aggregate([
            {"$match": {"username": {"$in": usernames}, "ts": {"$gte": _streak_cutoff}}},
            {"$project": {"username": 1, "day": {"$substr": ["$ts", 0, 10]}}},
            {"$group": {"_id": {"u": "$username", "d": "$day"}}},
            {"$group": {"_id": "$_id.u", "days": {"$push": "$_id.d"}}},
        ]):
            days = sorted(row["days"], reverse=True)
            s, chk = 0, _today
            for ds in days:
                try:
                    d = _date.fromisoformat(ds)
                except Exception:
                    continue
                if d == chk:
                    s += 1; chk -= _td(days=1)
                elif d < chk:
                    break
            streak_map[row["_id"]] = s
    except Exception:
        pass
    result = sorted([
        {
            "username": u,
            "display_name": user_docs.get(u, {}).get("display_name") or u,
            "seconds": v["seconds"],
            "shows": len(v["shows"]),
            "streak": streak_map.get(u, 0),
        }
        for u, v in by_user.items()
    ], key=lambda x: (-x["seconds"], x["username"]))
    return jsonify(result)

# ── The Controversials ───────────────────────────────────────────────────────
@app.route("/api/leaderboard/controversial")
def controversial_shows():
    """Shows with the highest rating variance (most divided community opinion)."""
    pipeline = [
        {"$group": {
            "_id": "$show_id",
            "avg":    {"$avg": "$stars"},
            "count":  {"$sum": 1},
            "stddev": {"$stdDevSamp": "$stars"},
            "venue":  {"$first": "$venue"},
        }},
        {"$match": {"count": {"$gte": 2}, "stddev": {"$gt": 0}}},
        {"$sort": {"stddev": -1}},
        {"$limit": 10},
        {"$project": {"show_id": "$_id", "avg": 1, "count": 1, "stddev": 1, "venue": 1, "_id": 0}},
    ]
    results = list(show_ratings_table.aggregate(pipeline))
    return jsonify(results)

# ── Notes ────────────────────────────────────────────────────────────────────
@app.route("/api/notes/<path:show_id>", methods=["GET"])
@login_required
def get_note(show_id):
    row = notes_table.find_one({"username": current_user(), "show_id": show_id}, {"_id": 0})
    return jsonify({"note": row["note"] if row else ""})

@app.route("/api/notes", methods=["POST"])
@login_required
def save_note():
    data = request.get_json(silent=True) or {}
    show_id = data.get("show_id", "")
    note = data.get("note", "").strip()
    if not show_id:
        return jsonify({"error": "show_id required"}), 400
    if note:
        notes_table.update_one(
            {"username": current_user(), "show_id": show_id},
            {"$set": {"username": current_user(), "show_id": show_id, "note": note}},
            upsert=True
        )
    else:
        notes_table.delete_one({"username": current_user(), "show_id": show_id})
    return jsonify({"ok": True})

# ── Listening history ─────────────────────────────────────────────────────────
@app.route("/api/listens/history")
@login_required
def listen_history():
    rows = list(listens_table.find(
        {"username": current_user()}, {"_id": 0}
    ).sort("ts", -1).limit(500))
    return jsonify(rows)

# ── On This Tour ──────────────────────────────────────────────────────────────
@app.route("/api/shows/<path:show_id>/tour")
def on_this_tour(show_id):
    import re
    if not re.match(r'^\d{4}-\d{2}-\d{2}$', show_id):
        return jsonify({"error": "invalid show_id"}), 400
    from datetime import date, timedelta
    try:
        d = date.fromisoformat(show_id)
    except ValueError:
        return jsonify({"error": "invalid show_id"}), 400
    cache_key = f"tour:{show_id}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return jsonify(cached)
    start = (d - timedelta(days=30)).isoformat()
    end   = (d + timedelta(days=30)).isoformat()
    year  = show_id[:4]
    # Build from year cache — no Archive.org call needed
    year_shows = _mcache_get(_shows_year_cache, year)
    if year_shows:
        result = [
            {**s, "is_current": s["id"] == show_id}
            for s in year_shows if start <= s["id"] <= end
        ]
        _cache_set(cache_key, result)
        return jsonify(result)
    # Fallback: live Archive.org fetch for uncached years
    try:
        data = archive_search({
            "q": f"collection:{COLLECTION} AND year:{year} AND date:[{start} TO {end}]",
            "fl[]": "identifier,title,date,coverage",
            "output": "json", "rows": 60, "sort[]": "date asc",
        })
    except (requests.exceptions.Timeout, requests.exceptions.RequestException):
        return jsonify({"error": "Archive.org unavailable"}), 502
    except Exception:
        return jsonify({"error": "Unexpected error"}), 500
    docs = data.get("response", {}).get("docs", [])
    seen, result = {}, []
    for doc in docs:
        date_str = doc.get("date") or ""
        if isinstance(date_str, list): date_str = date_str[0] if date_str else ""
        date_str = date_str[:10]
        if not date_str or date_str in seen: continue
        seen[date_str] = True
        title = doc.get("title", "")
        venue_name = (title.split(" at ", 1)[1].split(" on ")[0].strip()
                      if " at " in title and " on " in title else "")
        result.append({"id": date_str, "display_date": date_str,
                       "is_current": date_str == show_id,
                       "venue": {"name": venue_name or title[:50],
                                 "location": doc.get("coverage", "")}})
    _cache_set(cache_key, result)
    return jsonify(result)

# ── Venue history ─────────────────────────────────────────────────────────────
@app.route("/api/venue")
def venue_history():
    venue = request.args.get("venue", "").strip()
    if not venue or len(venue) < 3:
        return jsonify({"error": "venue required"}), 400
    vkey = venue.lower()[:120]
    cache_key = f"venue:{vkey}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return jsonify(cached)
    mongo_cached = _mcache_get(_venue_cache_col, vkey)
    if mongo_cached is not None:
        _cache_set(cache_key, mongo_cached)
        return jsonify(mongo_cached)
    try:
        data = archive_search({
            "q": f'collection:{COLLECTION} AND coverage:"{venue}"',
            "fl[]": "identifier,title,date,coverage",
            "output": "json", "rows": 200, "sort[]": "date asc",
        })
    except (requests.exceptions.Timeout, requests.exceptions.RequestException):
        stale = _mcache_get(_venue_cache_col, vkey)
        if stale is not None:
            return jsonify(stale)
        return jsonify({"error": "Archive.org unavailable"}), 502
    except Exception:
        return jsonify({"error": "Unexpected error"}), 500
    docs = data.get("response", {}).get("docs", [])
    seen, shows = {}, []
    for doc in docs:
        date_str = doc.get("date") or ""
        if isinstance(date_str, list): date_str = date_str[0] if date_str else ""
        date_str = date_str[:10]
        if not date_str or date_str in seen: continue
        seen[date_str] = True
        shows.append({"id": date_str, "display_date": date_str})
    result = {"venue": venue, "shows": shows}
    _cache_set(cache_key, result)
    _mcache_set(_venue_cache_col, vkey, result)
    return jsonify(result)

# ── The Parking Lot ──────────────────────────────────────────────────────────
# Hardcoded lore for landmark shows
_SHOW_LORE = {
    "1977-05-08": "The night Cornell became a legend. Widely regarded as the greatest single GD performance on tape.",
    "1972-08-27": "Veneta, OR — the 'Sunshine Daydream' film shoot. A brutally hot Oregon afternoon that produced one of the most beloved recordings in the archive.",
    "1972-04-26": "Wembley Empire Pool, London. The Europe '72 tour at full power on British soil.",
    "1972-05-04": "Olympia Theatre, Paris. Dark Stars and improvisation that still sounds untethered fifty years later.",
    "1973-02-09": "Roscoe Maples Pavilion. 'Dark Star' into 'El Paso' — the setlist that launched a thousand arguments.",
    "1973-11-11": "Winterland. The Wall of Sound in peak form; often cited as one of the best-recorded shows of the era.",
    "1973-12-19": "Curtis Hixon Hall. 'Eyes of the World' debut perfection.",
    "1974-02-23": "Winterland. Pre-hiatus energy, second set a 90-minute continuous improvisation.",
    "1974-08-06": "Roosevelt Stadium. Last truly monster show before the hiatus — 'Playing' jam goes somewhere unreachable.",
    "1969-02-27": "Fillmore West. Early psychedelic peak; 'Dark Star' debut on tape.",
    "1970-02-13": "Fillmore East. 'Dark Star' > 'St. Stephen' > 'The Eleven' run that defined the acoustic/electric era.",
    "1971-04-26": "Fillmore East closing run. Acoustic set, then one of the strongest second sets of the year.",
    "1976-06-03": "Boston Music Hall. Post-hiatus comeback; the band sounds reborn and slightly dangerous.",
    "1978-05-11": "Providence Civic Center. 'Terrapin' still sounding new; Egypt tour energy at home.",
    "1989-10-09": "Hampton, VA. Considered one of the great late-era shows — 'Dark Star' returns after six years.",
    "1995-07-09": "Soldier Field. The last show. 'Box of Rain' closes the set; five days later Garcia was gone.",
}

_SHOW_NOTES = {}  # cache: show_id -> {hot_songs, lore}

@app.route("/api/shows/<path:show_id>/parking-lot")
def parking_lot(show_id):
    import re
    if not re.match(r'^\d{4}-\d{2}-\d{2}$', show_id):
        return jsonify({"error": "invalid show_id"}), 400

    cached = _cache_get(f"pl:{show_id}")
    if cached:
        return jsonify(cached)

    from datetime import date, timedelta
    try:
        d = date.fromisoformat(show_id)
    except ValueError:
        return jsonify({"error": "invalid show_id"}), 400

    # Hot songs this week: community listens for shows ±7 days, same year
    week_start = (d - timedelta(days=7)).isoformat()
    week_end   = (d + timedelta(days=7)).isoformat()
    pipeline = [
        {"$match": {"$and": [{"show_date": {"$gte": week_start, "$lte": week_end}}, {"show_date": {"$ne": show_id}}]}},
        {"$group": {"_id": "$track_title", "plays": {"$sum": 1}}},
        {"$sort": {"plays": -1}},
        {"$limit": 8},
    ]
    hot_raw = list(listens_table.aggregate(pipeline))
    hot_songs = [r["_id"] for r in hot_raw if r["_id"]]

    lore = _SHOW_LORE.get(show_id, "")

    result = {"show_id": show_id, "lore": lore, "hot_songs": hot_songs}
    _cache_set(f"pl:{show_id}", result)
    return jsonify(result)

# ── Dark Star Observatory ─────────────────────────────────────────────────────
_OBS_SONGS = [
    # Psychedelic era (1965–1969)
    {"id":"dark star",               "label":"Dark Star"},
    {"id":"the other one",           "label":"The Other One"},
    {"id":"st. stephen",             "label":"St. Stephen"},
    {"id":"china cat sunflower",     "label":"China Cat Sunflower"},
    {"id":"morning dew",             "label":"Morning Dew"},
    {"id":"death dont have no mercy","label":"Death Don't Have No Mercy"},
    {"id":"cryptical envelopment",   "label":"Cryptical Envelopment"},
    {"id":"turn on your love light", "label":"Turn On Your Love Light"},
    # Classic era (1970–1974)
    {"id":"truckin",                 "label":"Truckin'"},
    {"id":"casey jones",             "label":"Casey Jones"},
    {"id":"friend of the devil",     "label":"Friend of the Devil"},
    {"id":"ripple",                  "label":"Ripple"},
    {"id":"sugar magnolia",          "label":"Sugar Magnolia"},
    {"id":"playing in the band",     "label":"Playing in the Band"},
    {"id":"bertha",                  "label":"Bertha"},
    {"id":"deal",                    "label":"Deal"},
    {"id":"jack straw",              "label":"Jack Straw"},
    {"id":"tennessee jed",           "label":"Tennessee Jed"},
    {"id":"brown eyed women",        "label":"Brown Eyed Women"},
    {"id":"ramble on rose",          "label":"Ramble On Rose"},
    {"id":"mississippi half step",   "label":"Mississippi Half-Step"},
    {"id":"eyes of the world",       "label":"Eyes of the World"},
    {"id":"wharf rat",               "label":"Wharf Rat"},
    {"id":"here comes sunshine",     "label":"Here Comes Sunshine"},
    {"id":"the wheel",               "label":"The Wheel"},
    {"id":"franklins tower",         "label":"Franklin's Tower"},
    {"id":"weather report suite",    "label":"Weather Report Suite"},
    {"id":"i know you rider",        "label":"I Know You Rider"},
    # Post-hiatus (1976–1979)
    {"id":"estimated prophet",       "label":"Estimated Prophet"},
    {"id":"terrapin station",        "label":"Terrapin Station"},
    {"id":"scarlet begonias",        "label":"Scarlet Begonias"},
    {"id":"fire on the mountain",    "label":"Fire on the Mountain"},
    {"id":"shakedown street",        "label":"Shakedown Street"},
    {"id":"stagger lee",             "label":"Stagger Lee"},
    {"id":"samson and delilah",      "label":"Samson and Delilah"},
    # 1980s
    {"id":"touch of grey",           "label":"Touch of Grey"},
    {"id":"hell in a bucket",        "label":"Hell in a Bucket"},
    {"id":"throwing stones",         "label":"Throwing Stones"},
    {"id":"althea",                  "label":"Althea"},
    {"id":"alabama getaway",         "label":"Alabama Getaway"},
    {"id":"dire wolf",               "label":"Dire Wolf"},
    {"id":"ship of fools",           "label":"Ship of Fools"},
    {"id":"lazy lightning",          "label":"Lazy Lightning"},
    {"id":"lost sailor",             "label":"Lost Sailor"},
    # Final era (1990–1995)
    {"id":"so many roads",           "label":"So Many Roads"},
    {"id":"drums",                   "label":"Drums"},
    {"id":"space",                   "label":"Space"},
    # Perennial covers
    {"id":"not fade away",           "label":"Not Fade Away"},
    {"id":"going down the road",     "label":"Going Down the Road Feeling Bad"},
    {"id":"me and my uncle",         "label":"Me and My Uncle"},
]

_OBS_REFRESH_DAYS    = 14   # re-scrape scatter data every 2 weeks
_OBS_HM_REFRESH_DAYS = 7    # re-scrape heatmap data every week (faster query)
_OBS_QUERY_VERSION   = 2    # bump this to force a full re-scrape on next startup

def _fetch_observatory_song(song_meta):
    """Fetch performances for one song from Archive.org. Returns the result dict or None on failure."""
    import re as _re
    from concurrent.futures import ThreadPoolExecutor, as_completed

    for _attempt in range(2):
        try:
            data = archive_search({
                "q": f'collection:{COLLECTION} AND (files.title:"{song_meta["label"]}" OR title:"{song_meta["label"]}" OR description:"{song_meta["label"]}")',
                "fl[]": "identifier,date,avg_rating,num_reviews,source",
                "output": "json",
                "rows": 2000,
                "sort[]": "date asc",
            })
            break
        except Exception:
            if _attempt == 0:
                time.sleep(2)
            else:
                return None

    docs = data.get("response", {}).get("docs", [])

    # One candidate per date; cap at 200 (background thread handles the load fine)
    seen_dates = {}
    candidates = []
    for doc in docs:
        date_str = doc.get("date") or ""
        if isinstance(date_str, list):
            date_str = date_str[0] if date_str else ""
        date_str = date_str[:10]
        if not date_str:
            continue
        if date_str not in seen_dates:
            seen_dates[date_str] = doc
            candidates.append(doc)
    candidates = candidates[:200]

    pattern = _re.compile(_re.escape(song_meta["label"]), _re.IGNORECASE)

    def fetch_perf(doc):
        identifier = doc.get("identifier") or ""
        date_str = doc.get("date") or ""
        if isinstance(date_str, list):
            date_str = date_str[0] if date_str else ""
        date_str = date_str[:10]
        if not date_str or not identifier:
            return None
        track_key = f"tracks:{identifier}"
        track_data = _cache_get(track_key)
        if track_data is None:
            try:
                meta = requests.get(f"{ARCHIVE_METADATA}/{identifier}", timeout=6)
                meta.raise_for_status()
                files = meta.json().get("files", [])
                track_data = []
                for f in files:
                    fname = f.get("name", "")
                    if not fname.lower().endswith((".mp3", ".flac", ".ogg")):
                        continue
                    title = f.get("title", "") or fname
                    dur = _parse_length(f.get("length"))
                    if dur > 0:
                        track_data.append({"title": title, "duration": dur})
                _cache_set(track_key, track_data)
            except Exception:
                return None
        matched_dur = None
        for t in (track_data or []):
            if pattern.search(t.get("title", "")):
                dur = t.get("duration", 0)
                if dur and dur > 60:
                    matched_dur = dur
                    break
        if matched_dur is None:
            return None
        ident_lower = identifier.lower()
        if "sbd" in ident_lower or "soundboard" in ident_lower:
            src = "SBD"
        elif "mtx" in ident_lower or "matrix" in ident_lower:
            src = "MTX"
        elif "fob" in ident_lower:
            src = "FOB"
        elif "aud" in ident_lower or "audience" in ident_lower:
            src = "AUD"
        else:
            src = doc.get("source", "UNK") or "UNK"
        try:
            reviews = int(doc.get("num_reviews") or 0)
            rating  = float(doc.get("avg_rating") or 0)
        except (ValueError, TypeError):
            reviews, rating = 0, 0.0
        return {
            "date": date_str, "duration": round(matched_dur),
            "source": src, "reviews": reviews,
            "rating": round(rating, 1), "id": identifier,
        }

    performances = []
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = {pool.submit(fetch_perf, doc): doc for doc in candidates}
        for future in as_completed(futures):
            r = future.result()
            if r:
                performances.append(r)

    performances.sort(key=lambda x: x["date"])
    return {
        "song":         song_meta["label"],
        "song_id":      song_meta["id"],
        "songs":        _OBS_SONGS,
        "performances": performances,
    }


@app.route("/api/observatory")
def observatory():
    song_id = request.args.get("song", "dark star").lower().strip()
    song_meta = next((s for s in _OBS_SONGS if s["id"] == song_id), _OBS_SONGS[0])

    # 1. In-memory LRU cache (fast path for repeated requests within 5 min)
    lru_key = f"obs2:{song_id}"
    cached = _cache_get(lru_key)
    if cached and cached.get("performances"):
        return jsonify(cached)

    # 2. MongoDB persistent cache
    row = observatory_table.find_one({"song_id": song_id}, {"_id": 0})
    if row and row.get("performances") and row.get("query_version") == _OBS_QUERY_VERSION:
        age_days = (time.time() - row.get("fetched_at", 0)) / 86400
        if age_days < _OBS_REFRESH_DAYS:
            _cache_set(lru_key, row)
            return jsonify(row)

    # 3. Live fetch from Archive.org
    out = _fetch_observatory_song(song_meta)
    if out is None:
        # Fall back to stale cache rather than returning an error
        if row and row.get("performances"):
            _cache_set(lru_key, row)
            return jsonify(row)
        return jsonify({"error": "Archive.org unavailable"}), 502

    # Persist to MongoDB and LRU
    out["fetched_at"] = time.time()
    out["query_version"] = _OBS_QUERY_VERSION
    observatory_table.update_one(
        {"song_id": song_id},
        {"$set": out},
        upsert=True,
    )
    _cache_set(lru_key, out)
    return jsonify(out)


def _fetch_heatmap_song(song_meta):
    """Search-only fetch: returns year-bucket rating data for one song. Fast — no metadata calls."""
    label = song_meta["label"]
    try:
        data = archive_search({
            "q": f'collection:{COLLECTION} AND (files.title:"{label}" OR description:"{label}")',
            "fl[]": "date,avg_rating,num_reviews",
            "output": "json",
            "rows": 2000,
        })
    except Exception:
        return None
    docs = data.get("response", {}).get("docs", [])
    year_acc = {}
    for doc in docs:
        date_str = doc.get("date") or ""
        if isinstance(date_str, list):
            date_str = date_str[0] if date_str else ""
        year = date_str[:4]
        if not year or not year.isdigit() or not (1965 <= int(year) <= 1995):
            continue
        try:
            rating  = float(doc.get("avg_rating") or 0)
            reviews = int(doc.get("num_reviews") or 0)
        except (ValueError, TypeError):
            continue
        if rating <= 0 or reviews <= 0:
            continue
        if year not in year_acc:
            year_acc[year] = {"wsum": 0.0, "reviews": 0, "count": 0}
        year_acc[year]["wsum"]    += rating * reviews
        year_acc[year]["reviews"] += reviews
        year_acc[year]["count"]   += 1
    years = [
        {"year": y, "avg_rating": round(d["wsum"] / d["reviews"], 2),
         "reviews": d["reviews"], "count": d["count"]}
        for y, d in sorted(year_acc.items()) if d["reviews"] > 0
    ]
    return years


@app.route("/api/observatory/heatmap")
def observatory_heatmap():
    """Return year-bucket rating data for ALL songs — powers the heatmap grid."""
    cache_key = "obs:heatmap"
    cached = _cache_get(cache_key)
    if cached:
        return jsonify(cached)
    docs = list(observatory_table.find(
        {"years": {"$exists": True, "$ne": []}},
        {"song_id": 1, "song": 1, "years": 1, "heatmap_fetched_at": 1, "_id": 0}
    ))
    result = [
        {"song_id": d["song_id"], "label": d.get("song", d["song_id"]), "years": d["years"]}
        for d in docs
    ]
    # Return in _OBS_SONGS order
    order = {s["id"]: i for i, s in enumerate(_OBS_SONGS)}
    result.sort(key=lambda x: order.get(x["song_id"], 999))
    _cache_set(cache_key, result)
    return jsonify({"songs": result, "all_songs": _OBS_SONGS})


# Box sets that cherry-pick tracks across many dates (e.g. "June 1976",
# "30 Trips Around the Sun") get filtered out of badges — when coverage
# exceeds this threshold, the release likely isn't a full show for any
# single date. Standalone releases and short-run box sets (Dick's Picks
# weekend runs, Get Shown The Light's 5-night May '77 stretch) still pass.
_RELEASE_MAX_COVERAGE = 3

def _filter_full_show_releases(rels):
    return [r for r in (rels or []) if (r.get("coverage") or 1) <= _RELEASE_MAX_COVERAGE]

@app.route("/api/shows/<path:show_date>/releases")
def show_releases(show_date):
    import re as _re
    if not _re.match(r'^\d{4}-\d{2}-\d{2}$', show_date):
        return jsonify({"error": "Invalid date"}), 400
    cache_key = f"releases:{show_date}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return jsonify(cached)
    doc = _releases_cache_col.find_one({"_id": show_date}, {"_id": 0, "ts": 0})
    result = _filter_full_show_releases(doc.get("releases", []) if doc else [])
    _cache_set(cache_key, result)
    return jsonify(result)


@app.route("/api/releases/all")
def releases_all():
    """Lightweight map of every released date → primary release {name, year}.
    Used by the frontend to decorate show rows / search results with a badge
    without N+1 fetches. ~600-800 dates → small payload."""
    cache_key = "releases:all"
    cached = _cache_get(cache_key)
    if cached is not None:
        return jsonify(cached)
    out = {}
    for doc in _releases_cache_col.find({}, {"_id": 1, "releases": 1}):
        rels = _filter_full_show_releases(doc.get("releases") or [])
        if not rels:
            continue
        r0 = rels[0]
        out[doc["_id"]] = {"name": r0.get("name"), "year": r0.get("year")}
    _cache_set(cache_key, out)
    return jsonify(out)


@app.route("/api/songs/timeline")
def songs_timeline():
    """Aggregate setlist_cache: every song's debut, last, and total play count."""
    cache_key = "songs:timeline"
    cached = _cache_get(cache_key)
    if cached is not None:
        return jsonify(cached)
    pipeline = [
        # Dedupe so a song repeated within a show (Drums in both sets) only
        # counts as one performance for play_count purposes.
        {"$group": {"_id": {"song": "$song", "date": "$date"}}},
        {"$group": {
            "_id":         "$_id.song",
            "debut_date":  {"$min": "$_id.date"},
            "final_date":  {"$max": "$_id.date"},
            "play_count":  {"$sum": 1},
        }},
        {"$sort": {"play_count": -1}},
    ]
    rows = list(setlist_cache.aggregate(pipeline, allowDiskUse=False))
    result = [{
        "song":       r["_id"],
        "debut_date": r["debut_date"],
        "final_date": r["final_date"],
        "play_count": r["play_count"],
        "years_active": int(r["final_date"][:4]) - int(r["debut_date"][:4]) + 1
                        if r.get("debut_date") and r.get("final_date") else 0,
    } for r in rows if _is_canonical_song(r.get("_id"))]
    _cache_set(cache_key, result)
    return jsonify(result)


@app.route("/api/songs/<path:song>/positions")
def song_positions(song):
    """Position distribution for a song across shows, bucketed by era + slot.
    Returns counts of where in the setlist this song typically appeared."""
    song = song.strip().lower()
    cache_key = f"song_pos:{song}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return jsonify(cached)

    # Pull all rows for this song with their show's max position (for relative bucketing)
    rows = list(setlist_cache.find(
        {"song": song},
        {"date": 1, "position": 1, "_id": 0}
    ))
    if not rows:
        return jsonify({"song": song, "total": 0, "buckets": {}, "by_era": {}})

    # Fetch max position per show date (the show's track count - 1) so we can
    # compute relative positions
    dates = list({r["date"] for r in rows if r.get("date")})
    show_max = {}
    if dates:
        max_pipeline = [
            {"$match": {"date": {"$in": dates}}},
            {"$group": {"_id": "$date", "max_pos": {"$max": "$position"}}},
        ]
        for d in setlist_cache.aggregate(max_pipeline):
            show_max[d["_id"]] = d.get("max_pos") or 0

    def era_for(date_str):
        y = int(date_str[:4])
        if y <= 1972: return "Pigpen"
        if y <= 1979: return "Keith & Donna"
        if y <= 1990: return "Brent"
        return "Vince"

    def slot_for(pos, max_pos):
        if max_pos <= 0: return "opener"
        if pos == 0: return "opener"
        if pos == max_pos: return "encore"
        rel = pos / max_pos
        if rel < 0.30: return "set1_early"
        if rel < 0.50: return "set1_late"
        if rel < 0.75: return "set2_early"
        return "set2_late"

    buckets = {"opener": 0, "set1_early": 0, "set1_late": 0,
               "set2_early": 0, "set2_late": 0, "encore": 0}
    by_era = {}
    for r in rows:
        if r.get("position") is None or not r.get("date"):
            continue
        max_pos = show_max.get(r["date"], 0)
        slot = slot_for(r["position"], max_pos)
        buckets[slot] += 1
        era = era_for(r["date"])
        by_era.setdefault(era, dict(buckets.fromkeys(buckets, 0)))
        by_era[era][slot] += 1

    result = {"song": song, "total": sum(buckets.values()),
              "buckets": buckets, "by_era": by_era}
    _cache_set(cache_key, result)
    return jsonify(result)


@app.route("/api/songs/<path:song>/cooccurrences")
def song_cooccurrences(song):
    """Songs most often played in the same show as <song>.
    Different from segue map (transitions) — this is companionship within a show."""
    song = song.strip().lower()
    cache_key = f"song_co:{song}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return jsonify(cached)

    dates = setlist_cache.distinct("date", {"song": song})
    if not dates:
        return jsonify({"song": song, "total_shows": 0, "cooccurrences": []})

    pipeline = [
        {"$match": {"date": {"$in": dates}, "song": {"$ne": song}}},
        # Dedupe — count once per (other_song, date)
        {"$group": {"_id": {"song": "$song", "date": "$date"}}},
        {"$group": {"_id": "$_id.song", "count": {"$sum": 1}}},
        {"$sort": {"count": -1}},
        {"$limit": 30},
    ]
    rows = list(setlist_cache.aggregate(pipeline))
    total = len(dates)
    result = {
        "song": song,
        "total_shows": total,
        "cooccurrences": [
            {"song": r["_id"], "count": r["count"],
             "pct": round(r["count"] / total * 100)}
            for r in rows if _is_canonical_song(r.get("_id"))
        ],
    }
    _cache_set(cache_key, result)
    return jsonify(result)


@app.route("/api/segues")
def segues():
    song = request.args.get("song", "").strip().lower()
    cache_key = f"segues:{song or 'top'}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return jsonify(cached)
    query = {"from": song} if song else {}
    docs = list(_segue_col.find(query, {"_id": 0}).sort("count", -1).limit(50))
    _cache_set(cache_key, docs)
    return jsonify(docs)


# ── City → lat/lng lookup for Crow's Nest map ────────────────────────────────
from city_coords import CITY_COORDS as _CITY_COORDS, is_junk_coverage as _is_junk_coverage, coords_for_coverage as _coords_for_coverage

_map_cache_table = None  # lazy-init below after _db is set

def _get_map_cache_table():
    global _map_cache_table
    if _map_cache_table is None:
        _map_cache_table = _db["shows_map_cache"]
    return _map_cache_table

_MAP_REFRESH_DAYS = 30   # re-fetch map data monthly
_MAP_CACHE_VERSION = 3   # bump to force cache rebuild (e.g. after geocoding improvements)
import threading as _threading
_map_refresh_lock = _threading.Lock()  # ensures only one background map refresh runs at a time

def _geocode_nominatim(query):
    """Geocode a string via Nominatim (OpenStreetMap). Returns (lat, lng) or None."""
    try:
        r = requests.get(
            "https://nominatim.openstreetmap.org/search",
            params={"q": query, "format": "json", "limit": 1},
            headers={"User-Agent": "ship-of-fools-gd-map/1.0 (grateful dead concert browser)"},
            timeout=8,
        )
        r.raise_for_status()
        results = r.json()
        if results:
            return (float(results[0]["lat"]), float(results[0]["lon"]))
    except Exception as e:
        app.logger.debug(f"Nominatim failed for '{query}': {e}")
    return None


def _build_map_shows():
    """Fetch all GD shows with coords from Archive.org. Returns list or None on failure."""
    # Archive.org 9999-row requests can be slow — use a longer timeout and retry once
    docs = None
    for attempt, tout in enumerate([30, 60]):
        try:
            r = requests.get(
                ARCHIVE_SEARCH,
                params={
                    "q": f"collection:{COLLECTION}",
                    "fl[]": ["date", "coverage", "avg_rating", "num_reviews"],
                    "output": "json",
                    "rows": 9999,
                    "sort[]": "date asc",
                },
                timeout=tout,
            )
            r.raise_for_status()
            docs = r.json().get("response", {}).get("docs", [])
            break
        except Exception as e:
            app.logger.warning(f"Map fetch failed (attempt {attempt+1}): {e}")
            if attempt == 0:
                time.sleep(5)
    if docs is None:
        return None

    # Load persisted Nominatim geocode cache from MongoDB
    tbl = _get_map_cache_table()
    geo_row = tbl.find_one({"_id": "geocode_cache"})
    geocode_cache = dict(geo_row.get("entries", {})) if geo_row else {}
    geocode_new = {}

    # Pass 1: resolve coords from static table + MongoDB geocode cache (fast)
    seen = set()
    all_shows = []
    needs_geocode = []  # (date, cov, rating, reviews) for Nominatim pass

    for doc in docs:
        date_str = doc.get("date") or ""
        if isinstance(date_str, list):
            date_str = date_str[0] if date_str else ""
        date = date_str[:10]
        if not date or date in seen:
            continue
        seen.add(date)
        cov = doc.get("coverage") or ""
        if isinstance(cov, list):
            cov = cov[0] if cov else ""
        try:
            rating  = float(doc.get("avg_rating") or 0)
            reviews = int(doc.get("num_reviews") or 0)
        except (ValueError, TypeError):
            rating, reviews = 0, 0

        coords = _coords_for_coverage(cov)
        if not coords:
            cov_key = cov.lower().strip()
            if _is_junk_coverage(cov_key):
                pass  # skip silently
            elif cov_key in geocode_cache:
                cached = geocode_cache[cov_key]
                coords = tuple(cached) if cached else None
            else:
                needs_geocode.append((date, cov, rating, reviews))
                continue
        if not coords:
            continue
        cov_parts = [p.strip() for p in cov.split(',')]
        city_key  = cov_parts[0].lower()
        venue = cov_parts[0] if city_key not in _CITY_COORDS and len(cov_parts) > 1 else ""
        all_shows.append({
            "date": date, "location": cov, "venue": venue,
            "lat": coords[0], "lng": coords[1],
            "rating": round(rating, 2), "reviews": reviews,
        })

    def _save_geocode_cache():
        """Persist geocode_cache + geocode_new to MongoDB incrementally."""
        if not geocode_new:
            return
        geocode_cache.update(geocode_new)
        tbl.update_one(
            {"_id": "geocode_cache"},
            {"$set": {"entries": geocode_cache}},
            upsert=True,
        )

    # Pass 2: Nominatim geocoding for unknowns (1 req/s — runs after Archive.org fetch)
    # Save incrementally every 10 results so a restart doesn't lose everything.
    if needs_geocode:
        app.logger.info(f"Map: Nominatim geocoding {len(needs_geocode)} unknown coverage strings…")
    for i, (date, cov, rating, reviews) in enumerate(needs_geocode):
        time.sleep(1.1)  # Nominatim rate limit
        coords = _geocode_nominatim(cov)
        cov_key = cov.lower().strip()
        geocode_new[cov_key] = list(coords) if coords else None
        if coords:
            app.logger.info(f"Map: Nominatim '{cov}' → {coords}")
            cov_parts = [p.strip() for p in cov.split(',')]
            city_key  = cov_parts[0].lower()
            venue = cov_parts[0] if city_key not in _CITY_COORDS and len(cov_parts) > 1 else ""
            all_shows.append({
                "date": date, "location": cov, "venue": venue,
                "lat": coords[0], "lng": coords[1],
                "rating": round(rating, 2), "reviews": reviews,
            })
        else:
            app.logger.warning(f"Map: no coords for '{cov}'")
        # Save every 10 geocodes so progress survives a restart
        if (i + 1) % 10 == 0:
            _save_geocode_cache()

    all_shows.sort(key=lambda x: x["date"])

    # Final save of any remaining new geocodes
    if geocode_new:
        _save_geocode_cache()
        app.logger.info(f"Map: saved {len(geocode_new)} Nominatim geocodes to MongoDB")

    return all_shows


@app.route("/api/shows/map")
def shows_map():
    """Return all GD shows with lat/lng. Served from MongoDB cache; never blocks on Archive.org."""
    cache_key = "shows:map"
    cached = _cache_get(cache_key)
    if cached:
        return jsonify(cached)

    # Try MongoDB persistent cache
    tbl = _get_map_cache_table()
    row = tbl.find_one({"_id": "shows_map"})
    if row and row.get("shows") and row.get("cache_version") == _MAP_CACHE_VERSION:
        age_days = (time.time() - row.get("fetched_at", 0)) / 86400
        result = row["shows"]
        _cache_set(cache_key, result)
        if age_days >= _MAP_REFRESH_DAYS:
            # Stale — refresh in background but return stale data immediately
            if _map_refresh_lock.acquire(blocking=False):
                def _run_stale():
                    try:
                        _refresh_map_cache()
                    finally:
                        _map_refresh_lock.release()
                _threading.Thread(target=_run_stale, daemon=True).start()
        return jsonify(result)

    # Not cached yet — kick off exactly one background fetch (guard with a non-blocking trylock)
    if _map_refresh_lock.acquire(blocking=False):
        def _run_and_release():
            try:
                _refresh_map_cache()
            finally:
                _map_refresh_lock.release()
        _threading.Thread(target=_run_and_release, daemon=True).start()
    return jsonify({"pending": True, "shows": []})


def _refresh_map_cache():
    """Background: fetch map data and store in MongoDB."""
    app.logger.info("Map cache: fetching show locations from Archive.org…")
    shows = _build_map_shows()
    if shows is None:
        return
    tbl = _get_map_cache_table()
    tbl.update_one(
        {"_id": "shows_map"},
        {"$set": {"shows": shows, "fetched_at": time.time(), "cache_version": _MAP_CACHE_VERSION}},
        upsert=True,
    )
    _cache_set("shows:map", shows)
    app.logger.info(f"Map cache: stored {len(shows)} mapped shows")


import json as _json
from flask import Response as _Response

def _geojson_mongo_proxy(mongo_id, url, label, filter_fn=None):
    """Fetch GeoJSON, cache as raw JSON string in MongoDB (not per-worker LRU).
    Storing in MongoDB means one copy on disk shared across all workers/restarts,
    instead of a large parsed dict in each Gunicorn worker's heap."""
    tbl = _get_map_cache_table()
    row = tbl.find_one({"_id": f"geojson:{mongo_id}"}, {"json_str": 1, "fetched_at": 1})
    if row and row.get("json_str"):
        age_days = (time.time() - row.get("fetched_at", 0)) / 86400
        if age_days < 7:
            resp = _Response(row["json_str"], mimetype="application/json")
            resp.headers["Cache-Control"] = "public, max-age=86400"
            return resp
    try:
        r = requests.get(url, timeout=15)
        r.raise_for_status()
        data = r.json()
        if filter_fn:
            data = filter_fn(data)
        json_str = _json.dumps(data, separators=(',', ':'))
        tbl.update_one(
            {"_id": f"geojson:{mongo_id}"},
            {"$set": {"json_str": json_str, "fetched_at": time.time()}},
            upsert=True,
        )
        resp = _Response(json_str, mimetype="application/json")
        resp.headers["Cache-Control"] = "public, max-age=86400"
        return resp
    except Exception as e:
        app.logger.warning(f"{label} GeoJSON fetch failed: {e}")
        resp = _Response('{"type":"FeatureCollection","features":[]}', mimetype="application/json")
        return resp


@app.route("/api/map/us-states")
def map_us_states():
    return _geojson_mongo_proxy(
        "us-states",
        "https://raw.githubusercontent.com/PublicaMundi/MappingAPI/master/data/geojson/us-states.json",
        "US states",
    )


@app.route("/api/map/europe")
def map_europe():
    return _geojson_mongo_proxy(
        "europe",
        "https://raw.githubusercontent.com/leakyMirror/map-of-europe/master/GeoJSON/europe.geojson",
        "Europe",
    )


@app.route("/api/map/extra-countries")
def map_extra_countries():
    """Canada + Egypt outlines from Natural Earth 110m (small, ~300KB total download)."""
    WANT_ISO = {"CAN", "EGY", "JAM"}
    def _filter(data):
        return {"type": "FeatureCollection", "features": [
            f for f in data.get("features", [])
            if f.get("properties", {}).get("ISO_A3") in WANT_ISO
        ]}
    return _geojson_mongo_proxy(
        "extra-countries",
        "https://raw.githubusercontent.com/nvkelso/natural-earth-vector/master/geojson/ne_110m_admin_0_countries.geojson",
        "Extra countries",
        filter_fn=_filter,
    )


@app.route("/api/shows/<path:show_date>/weather")
def show_weather(show_date):
    import re as _re
    if not _re.match(r'^\d{4}-\d{2}-\d{2}$', show_date):
        return jsonify({"error": "Invalid date"}), 400

    # Permanent cache — weather for a past date never changes
    cached = _mcache_get(_weather_cache_col, show_date)
    if cached is not None:
        return jsonify(cached)

    coords = _coords_index().get(show_date)
    if not coords:
        return jsonify({"error": "No location data for this show"}), 404

    lat, lng = coords
    try:
        r = requests.get(
            "https://archive-api.open-meteo.com/v1/archive",
            params={
                "latitude": lat, "longitude": lng,
                "start_date": show_date, "end_date": show_date,
                "daily": "weather_code,temperature_2m_max,temperature_2m_min,precipitation_sum",
                "temperature_unit": "fahrenheit",
                "precipitation_unit": "inch",
                "timezone": "auto",
            },
            timeout=10,
        )
        r.raise_for_status()
        data = r.json()
    except Exception:
        return jsonify({"error": "Weather unavailable"}), 502

    daily  = data.get("daily", {})
    codes  = daily.get("weather_code", [])
    tmax   = daily.get("temperature_2m_max", [])
    tmin   = daily.get("temperature_2m_min", [])
    precip = daily.get("precipitation_sum", [])

    result = {
        "date":       show_date,
        "condition":  _wmo_to_text(codes[0]) if codes else "Unknown",
        "temp_max_f": round(tmax[0]) if tmax and tmax[0] is not None else None,
        "temp_min_f": round(tmin[0]) if tmin and tmin[0] is not None else None,
        "precip_in":  round(float(precip[0]), 2) if precip and precip[0] else None,
    }
    _mcache_set(_weather_cache_col, show_date, result)
    return jsonify(result)


def _with_tracks(payload):
    """Fold the top source's cached tracklist into a show-detail payload when
    ?include=tracks was asked for, so opening a show is one round trip instead
    of two serial ones (sources, then tracks — the second can't start until the
    first names a source).

    Applied on BOTH the cache-hit and cache-miss paths. It lives here rather
    than inline because the cached branch returns early: folding tracks in only
    on the miss path meant the optimisation silently vanished for any show
    already in the 5-minute LRU, which is the common case for popular shows.

    Cache-only on purpose. Falling through to Archive.org would put a slow
    third-party call on the critical path of the most-clicked endpoint, and
    Archive.org blocks Render's IP anyway. On a miss the keys are simply absent
    and the client falls back to /api/sources/<id>/tracks.
    """
    if request.args.get("include") != "tracks":
        return payload
    sources = payload.get("sources") or []
    if not sources:
        return payload

    # Take the highest-ranked source whose tracklist is ALREADY cached, not
    # strictly the top-ranked one.
    #
    # tracks_cache is keyed by archive identifier and shared by both UIs, so
    # everything the classic UI has ever played is sitting here warm. Demanding
    # sources[0] specifically threw all of it away: sampling 32 shows across
    # eight years, the top-ranked source was cached for 22% of them while
    # *some* source was cached for 100%. Preferring a warm neighbour turns a
    # second round trip (often an Archive.org fetch that Render cannot even
    # make) into a cache hit, and the client plays whatever `best_source_id`
    # names, so the two stay in agreement.
    ids = [s.get("id") for s in sources if s.get("id")]
    if not ids:
        return payload

    warm = {}
    for sid in ids:
        doc = _cache_get(f"tracks:{sid}")
        if doc is not None:
            warm[sid] = doc
    missing = [sid for sid in ids if sid not in warm]
    if missing:
        # One query for every remaining candidate rather than one per source.
        try:
            for row in _tracks_cache_col.find({"_id": {"$in": missing}}):
                if row.get("data") is not None:
                    warm[row["_id"]] = row["data"]
        except Exception:
            pass

    for src in sources:  # already sorted by composite score, best first
        sid = src.get("id")
        if sid and sid in warm:
            payload["best_source_id"] = sid
            payload["tracks"] = _fix_cached_sets(warm[sid])
            break
    return payload


@app.route("/api/shows/<show_date>")
def show_detail(show_date):
    """One-shot show detail: identity + venue + weather + community aggregates
    + sources list. Every field is best-effort — a subsystem error yields null
    for that field rather than a whole-endpoint failure. Cached ~5min so beta's
    ShowDetail doesn't fan out to 4 endpoints on every open."""
    import re as _re
    if not _re.match(r'^\d{4}-\d{2}-\d{2}$', show_date):
        return jsonify({"error": "invalid show_date"}), 400
    cache_key = f"show-detail:{show_date}"
    cached = _cache_get(cache_key)
    if cached is not None:
        # Sources still get scored/sorted on read so a re-score is applied
        merged = dict(cached)
        merged["sources"] = _enrich_and_sort_sources(cached.get("sources") or [])
        return jsonify(_with_tracks(merged))

    # Sources — reuse the same cache the /sources endpoint uses so we don't
    # double-fetch Archive.org.
    sources = _cache_get(f"sources:{show_date}") or _mcache_get(_shows_src_cache, show_date)
    if sources is None:
        try:
            data = archive_search({
                "q": f"collection:{COLLECTION} AND date:{show_date}*",
                "fl[]": "identifier,title,avg_rating,num_reviews",
                "output": "json",
                "rows": 100,
            })
            docs = data.get("response", {}).get("docs", [])
            sources = []
            for doc in docs:
                identifier = doc["identifier"]
                stype = _parse_source_type(identifier)
                sources.append({
                    "id": identifier,
                    "title": doc.get("title", identifier),
                    "source_type": stype,
                    "archive_rating": doc.get("avg_rating"),
                    "archive_reviews": doc.get("num_reviews", 0),
                    "sets": None,
                })
            _cache_set(f"sources:{show_date}", sources)
            _mcache_set(_shows_src_cache, show_date, sources)
        except Exception:
            sources = []

    # Venue: cheapest source is the first source title ("… at VENUE on DATE").
    venue_name, venue_location = "", ""
    for s in sources or []:
        title = s.get("title") or ""
        if " at " in title and " on " in title:
            venue_name = title.split(" at ", 1)[1].split(" on ")[0].strip()
            break
    # Fall back to show_ratings_table.venue if we already stored one.
    try:
        for r in show_ratings_table.find(
            {"show_id": show_date, "venue": {"$exists": True, "$ne": ""}},
            {"venue": 1, "_id": 0},
        ).limit(1):
            if not venue_name:
                venue_name = r.get("venue") or ""
    except Exception:
        pass

    # Weather (best-effort, cached in _weather_cache_col)
    weather = None
    tempF = None
    try:
        w_cached = _mcache_get(_weather_cache_col, show_date)
        if w_cached is not None:
            weather = w_cached
            tempF = w_cached.get("temp_max_f")
    except Exception:
        weather = None

    # Community aggregates
    community_listens = 0
    community_avg = 0.0
    community_count = 0
    try:
        for row in listens_table.aggregate([
            {"$match": {"show_date": show_date}},
            {"$group": {"_id": None, "count": {"$sum": 1}}},
        ]):
            community_listens = int(row.get("count") or 0)
    except Exception:
        pass
    try:
        for row in show_ratings_table.aggregate([
            {"$match": {"show_id": show_date}},
            {"$group": {"_id": None, "avg": {"$avg": "$stars"}, "count": {"$sum": 1}}},
        ]):
            community_avg = round(float(row.get("avg") or 0), 2)
            community_count = int(row.get("count") or 0)
    except Exception:
        pass

    result = {
        "id":                show_date,
        "display_date":      show_date,
        "venue":             {"name": venue_name, "location": venue_location},
        "weather":           weather,
        "tempF":             tempF,
        "community_avg":     community_avg,
        "community_count":   community_count,
        "community_listens": community_listens,
        "sources":           sources or [],
    }
    _cache_set(cache_key, result)
    # Re-apply source ordering on the returned copy
    out = dict(result)
    out["sources"] = _enrich_and_sort_sources(result["sources"])

    return jsonify(_with_tracks(out))


# Note: Observatory background refresh removed — Archive.org permanently blocks
# Render's outbound IP. All observatory_cache data is seeded from a local machine
# via seed_observatory.py. Re-run that script monthly to pick up new uploads.

# Warm map cache at startup if not already populated
import threading as _startup_t
def _startup_map_warm():
    time.sleep(15)  # let server stabilise first
    tbl = _get_map_cache_table()
    row = tbl.find_one({"_id": "shows_map"})
    if not row or not row.get("shows"):
        app.logger.info("Map cache: not found, fetching at startup…")
        _refresh_map_cache()
_startup_t.Thread(target=_startup_map_warm, daemon=True).start()

# Note: setlist_cache backfill from listen history removed. Use seed_setlists.py
# for the authoritative setlist data — it scrapes Archive.org track listings
# directly and includes position + source_id per row.

# ── Search ────────────────────────────────────────────────────────────────────
# Dedicated cache for the categorized search payload (shows+songs+venues).
# Kept separate from the legacy `search:` bucket so a shape switch never
# serves the wrong payload. TTL is ~2min: venues rarely change, songs are
# append-only via seed_setlists.py, and Archive.org show hits are stable.
_SEARCH_ALL_TTL = 120

def _search_shows_via_archive(q):
    """Return the classic show-hits list for the query, or [] on any error.
    Extracted from the old handler so both the legacy and categorized shapes
    can reuse it verbatim."""
    import re as _r
    exact_date = None
    venue_substr = None
    if _r.match(r'^\d{4}-\d{2}-\d{2}$', q):
        archive_q = f'collection:{COLLECTION} AND date:"{q}"'
        exact_date = q
    elif _r.match(r'^\d{4}-\d{2}$', q):
        archive_q = f'collection:{COLLECTION} AND date:{q}*'
    elif _r.match(r'^\d{4}$', q):
        archive_q = f'collection:{COLLECTION} AND year:{q}'
    else:
        q_clean = q.replace('"', '').strip()
        phrase = f'"{q_clean}"' if ' ' in q_clean else q_clean
        archive_q = (f'collection:{COLLECTION} AND '
                     f'(title:{phrase} OR coverage:{phrase} OR venue:{phrase})')
        venue_substr = q_clean.lower()
    try:
        data = archive_search({
            "q": archive_q,
            "fl[]": "identifier,title,date,coverage",
            "output": "json",
            "rows": 50,
            "sort[]": "date asc",
        })
    except Exception:
        return None  # sentinel: caller decides how to surface
    docs = data.get("response", {}).get("docs", [])
    seen = {}
    result = []
    for doc in docs:
        date_str = doc.get("date") or ""
        if isinstance(date_str, list):
            date_str = date_str[0] if date_str else ""
        date_str = date_str[:10]
        if not date_str or date_str in seen:
            continue
        if exact_date and date_str != exact_date:
            continue
        title = doc.get("title", "") or ""
        coverage = doc.get("coverage", "") or ""
        if isinstance(coverage, list):
            coverage = coverage[0] if coverage else ""
        if venue_substr:
            haystack = f"{title} {coverage}".lower()
            if venue_substr not in haystack:
                continue
        seen[date_str] = True
        venue_name = ""
        if " at " in title and " on " in title:
            venue_name = title.split(" at ", 1)[1].split(" on ")[0].strip()
        result.append({
            "id": date_str,
            "display_date": date_str,
            "venue": {"name": venue_name or title[:60], "location": coverage},
        })
    return result

def _search_songs_from_setlists(q, limit=20):
    """Aggregate setlist_cache for songs whose normalized title contains the
    query (case-insensitive). Uses the (song,date) compound index for the
    initial $match, then groups by song. Non-songs (drums, tuning, …) are
    filtered post-group so the pipeline stays index-friendly."""
    import re as _r
    try:
        needle = _r.escape(q.strip().lower())
        if not needle:
            return []
        pipeline = [
            {"$match": {"song": {"$regex": needle, "$options": "i"}}},
            {"$group": {
                "_id": "$song",
                "occurrences": {"$sum": 1},
                "latest_date": {"$max": "$date"},
                "dates": {"$addToSet": "$date"},
            }},
            {"$sort": {"occurrences": -1}},
            {"$limit": limit * 3},  # over-fetch so post-filtering still fills
        ]
        rows = list(setlist_cache.aggregate(pipeline, allowDiskUse=False))
    except Exception:
        return []
    out = []
    for r in rows:
        song = r.get("_id") or ""
        if _is_non_song(song):
            continue
        dates = sorted([d for d in (r.get("dates") or []) if d], reverse=True)
        out.append({
            # Extra fields per the deliverable spec…
            "song": song,
            "occurrences": int(r.get("occurrences") or 0),
            "latest_date": r.get("latest_date") or "",
            "sample_dates": dates[:3],
            # …and the id/label pair the beta frontend normalizer consumes.
            "id": song,
            "label": song,
        })
        if len(out) >= limit:
            break
    return out

def _search_venues_from_cache(q, limit=20):
    """Iterate every cached year of shows and bucket by venue name. The year
    caches are already in RAM/Mongo, so this is cheap and avoids adding a
    new index on the raw shows collection."""
    needle = q.strip().lower()
    if not needle:
        return []
    buckets = {}  # name.lower() -> {name, location, count, first, last}
    try:
        for y in range(1965, 1996):
            year_shows = _mcache_get(_shows_year_cache, str(y)) or []
            for s in year_shows:
                v = (s.get("venue") or {})
                name = (v.get("name") or "").strip()
                if not name:
                    continue
                if needle not in name.lower():
                    continue
                loc = (v.get("location") or "").strip()
                date = (s.get("id") or "")[:10]
                key = name.lower()
                b = buckets.get(key)
                if b is None:
                    buckets[key] = {
                        "name": name,
                        "location": loc,
                        "show_count": 1,
                        "first_date": date,
                        "last_date": date,
                    }
                else:
                    b["show_count"] += 1
                    if date and (not b["first_date"] or date < b["first_date"]):
                        b["first_date"] = date
                    if date and (not b["last_date"] or date > b["last_date"]):
                        b["last_date"] = date
                    if not b["location"] and loc:
                        b["location"] = loc
    except Exception:
        return []
    ranked = sorted(buckets.values(), key=lambda b: b["show_count"], reverse=True)[:limit]
    for b in ranked:
        # id/name/location for the beta frontend normalizer.
        b["id"] = b["name"]
    return ranked

@app.route("/api/search")
def search_shows():
    q = request.args.get("q", "").strip()
    legacy = request.args.get("legacy", "").strip() in ("1", "true", "yes")
    if not q or len(q) < 2:
        return jsonify([] if legacy else {"shows": [], "songs": [], "venues": []})

    if legacy:
        # Preserve the historic bare-array response for older clients.
        cache_key = f"search:{q[:200]}"
        cached = _cache_get(cache_key)
        if cached is not None:
            return jsonify(cached)
        shows = _search_shows_via_archive(q)
        if shows is None:
            return jsonify({"error": "Archive.org unavailable"}), 502
        _cache_set(cache_key, shows)
        return jsonify(shows)

    cache_key = f"search-all:{q[:200]}"
    cached = _cache.get(cache_key)
    if cached and time.time() - cached["ts"] < _SEARCH_ALL_TTL:
        return jsonify(cached["val"])

    shows = _search_shows_via_archive(q)
    # Archive.org failure is non-fatal for the categorized shape — we still
    # return whatever songs/venues we can pull from local Mongo caches.
    if shows is None:
        shows = []
    songs = _search_songs_from_setlists(q)
    venues = _search_venues_from_cache(q)
    payload = {"shows": shows, "songs": songs, "venues": venues}
    _cache[cache_key] = {"val": payload, "ts": time.time()}
    return jsonify(payload)

# ── Random Show (The Gambler) ─────────────────────────────────────────────────
@app.route("/api/random-show")
def random_show():
    year = request.args.get("year", "").strip()
    pool_key = year or "all"
    cache_key = f"gambler:{pool_key}"
    cached = _cache_get(cache_key)
    if cached is not None:
        pool = cached
    else:
        # Try MongoDB pool cache first
        pool = _mcache_get(_pool_cache_col, f"gambler:{pool_key}")
        if pool:
            _cache_set(cache_key, pool)
        else:
            # Try building from shows_year_cache to avoid Archive.org
            if year:
                year_shows = _mcache_get(_shows_year_cache, year)
                if year_shows:
                    pool = [{"show_id": s["id"], "show_date": s["id"],
                             "venue": s["venue"]["name"],
                             "location": s["venue"]["location"],
                             "avg_rating": s.get("avg_rating"),
                             "num_reviews": 0} for s in year_shows]
            else:
                combined = []
                for y in range(1965, 1996):
                    yr_shows = _mcache_get(_shows_year_cache, str(y))
                    if yr_shows:
                        for s in yr_shows:
                            combined.append({"show_id": s["id"], "show_date": s["id"],
                                             "venue": s["venue"]["name"],
                                             "location": s["venue"]["location"],
                                             "avg_rating": s.get("avg_rating"),
                                             "num_reviews": 0})
                if combined:
                    pool = combined
            if pool:
                _cache_set(cache_key, pool)
                _mcache_set(_pool_cache_col, f"gambler:{pool_key}", pool)
            else:
                # Last resort: live Archive.org fetch
                q = (f"collection:{COLLECTION} AND year:{year}" if year
                     else f"collection:{COLLECTION} AND year:[1965 TO 1995]")
                try:
                    data = archive_search({
                        "q": q, "fl[]": "identifier,title,date,coverage,avg_rating,num_reviews",
                        "output": "json", "rows": 1000, "sort[]": "date asc",
                    })
                except (requests.exceptions.Timeout, requests.exceptions.RequestException):
                    return jsonify({"error": "Archive.org unavailable"}), 502
                except Exception:
                    return jsonify({"error": "Unexpected error"}), 500
                docs = data.get("response", {}).get("docs", [])
                seen, pool = {}, []
                for doc in docs:
                    date_str = doc.get("date") or ""
                    if isinstance(date_str, list): date_str = date_str[0] if date_str else ""
                    date_str = date_str[:10]
                    if not date_str or date_str in seen: continue
                    seen[date_str] = True
                    title = doc.get("title", "")
                    venue_name = (title.split(" at ", 1)[1].split(" on ")[0].strip()
                                  if " at " in title and " on " in title else "")
                    pool.append({"show_id": date_str, "show_date": date_str,
                                 "venue": venue_name or title[:60],
                                 "location": doc.get("coverage", ""),
                                 "avg_rating": doc.get("avg_rating"),
                                 "num_reviews": doc.get("num_reviews", 0) or 0})
                if not pool:
                    return jsonify({"error": "No shows found"}), 404
                _cache_set(cache_key, pool)
                _mcache_set(_pool_cache_col, f"gambler:{pool_key}", pool)

    weights = [float(s.get("avg_rating") or 3.5) for s in pool]
    chosen = random.choices(pool, weights=weights, k=1)[0]
    return jsonify({"show_id": chosen["show_id"], "show_date": chosen["show_date"],
                    "venue": chosen["venue"], "location": chosen["location"]})

# ── Tour Runs ────────────────────────────────────────────────────────────────
@app.route("/api/tours")
def list_tours():
    # Compute momentum: average show rating per tour run from community data
    # One aggregation across all runs at once
    pipeline = [
        {"$group": {"_id": "$show_id", "avg": {"$avg": "$stars"}}},
    ]
    all_ratings = {r["_id"]: r["avg"] for r in show_ratings_table.aggregate(pipeline)}

    def run_momentum(t):
        # Average rating for shows whose date falls in this run's range
        scores = [v for k, v in all_ratings.items() if t["start"] <= k <= t["end"]]
        if not scores:
            return None
        return round(sum(scores) / len(scores), 2)

    runs_by_era = {}
    for t in TOUR_RUNS:
        runs_by_era.setdefault(t["era"], []).append({
            "id": t["id"],
            "name": t["name"],
            "start": t["start"],
            "end": t["end"],
            "momentum": run_momentum(t),
        })
    eras = [
        {"id": e["id"], "name": e["name"], "runs": runs_by_era.get(e["id"], [])}
        for e in TOUR_ERAS
        if e["id"] in runs_by_era
    ]
    return jsonify({"eras": eras})

def _haversine_miles(lat1, lng1, lat2, lng2):
    import math as _m
    R = 3958.8  # earth radius in miles
    lat1_r, lat2_r = _m.radians(lat1), _m.radians(lat2)
    dlat = _m.radians(lat2 - lat1)
    dlng = _m.radians(lng2 - lng1)
    a = _m.sin(dlat/2)**2 + _m.cos(lat1_r) * _m.cos(lat2_r) * _m.sin(dlng/2)**2
    return R * 2 * _m.asin(_m.sqrt(a))

@app.route("/api/tours/<tour_id>/route")
def tour_route(tour_id):
    tour = next((t for t in TOUR_RUNS if t["id"] == tour_id), None)
    if not tour:
        return jsonify({"error": "Tour not found"}), 404
    cache_key = f"tour_route:{tour_id}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return jsonify(cached)

    coords = _coords_index()  # {date: [lat, lng]}

    # Build venue lookup from year caches covering this tour
    start_year = int(tour["start"][:4])
    end_year   = int(tour["end"][:4])
    venue_lookup = {}
    for y in range(start_year, end_year + 1):
        ys = _mcache_get(_shows_year_cache, str(y)) or []
        for s in ys:
            d = s.get("display_date") or s.get("id")
            if d:
                venue_lookup[d] = s.get("venue", {}) or {}

    shows = []
    for date, latlng in coords.items():
        if not (tour["start"] <= date <= tour["end"]):
            continue
        v = venue_lookup.get(date, {})
        shows.append({
            "date": date,
            "lat":  latlng[0],
            "lng":  latlng[1],
            "venue":    v.get("name") or "",
            "location": v.get("location") or "",
        })
    shows.sort(key=lambda s: s["date"])

    total_miles = 0.0
    for i in range(1, len(shows)):
        a, b = shows[i-1], shows[i]
        total_miles += _haversine_miles(a["lat"], a["lng"], b["lat"], b["lng"])

    result = {
        "tour": {"id": tour["id"], "name": tour["name"],
                 "start": tour["start"], "end": tour["end"]},
        "shows": shows,
        "total_miles": round(total_miles),
    }
    _cache_set(cache_key, result)
    return jsonify(result)

@app.route("/api/tours/<tour_id>/progress")
@login_required
def tour_progress(tour_id):
    tour = next((t for t in TOUR_RUNS if t["id"] == tour_id), None)
    if not tour:
        return jsonify({"error": "Tour not found"}), 404
    username = current_user()
    date_filter = {"$gte": tour["start"], "$lte": tour["end"]}

    # My progress: distinct show_dates this user has listened to within this tour
    my_heard = listens_table.distinct("show_date", {"username": username, "show_date": date_filter})
    my_heard_set = set(my_heard)

    # Cohort: all users who have at least 1 listen in this tour
    pipeline = [
        {"$match": {"show_date": date_filter}},
        {"$group": {
            "_id": "$username",
            "completed_count": {"$addToSet": "$show_date"},
            "last_show": {"$max": "$show_date"},
        }},
        {"$project": {
            "_id": 1,
            "completed_count": {"$size": "$completed_count"},
            "last_show": 1,
        }},
        {"$sort": {"completed_count": -1}},
        {"$limit": 20},
    ]
    cohort_raw = list(listens_table.aggregate(pipeline))
    usernames_in_cohort = [r["_id"] for r in cohort_raw]
    user_docs = {d["username"]: d for d in users_table.find(
        {"username": {"$in": usernames_in_cohort}},
        {"username": 1, "display_name": 1, "_id": 0}
    )}
    cohort = [
        {
            "display_name": user_docs.get(r["_id"], {}).get("display_name") or r["_id"],
            "completed_count": r["completed_count"],
            "last_show": r["last_show"],
        }
        for r in cohort_raw
    ]

    # Fetch shows in the date range from Archive.org (via per-year cache)
    start_year = int(tour["start"][:4])
    end_year   = int(tour["end"][:4])
    tour_shows = []
    for yr in range(start_year, end_year + 1):
        cache_key = f"shows:{yr}"
        yr_shows = _cache_get(cache_key)
        if yr_shows is None:
            try:
                data = archive_search({
                    "q": f"collection:{COLLECTION} AND year:{yr}",
                    "fl[]": "identifier,title,date,coverage",
                    "output": "json",
                    "rows": 1000,
                    "sort[]": "date asc",
                })
                docs = data.get("response", {}).get("docs", [])
                seen = {}
                yr_shows = []
                for doc in docs:
                    date = doc.get("date") or ""
                    if isinstance(date, list):
                        date = date[0] if date else ""
                    date = date[:10]
                    if not date or date in seen:
                        continue
                    seen[date] = True
                    title = doc.get("title", "")
                    venue_name = ""
                    if " at " in title and " on " in title:
                        venue_name = title.split(" at ", 1)[1].split(" on ")[0].strip()
                    yr_shows.append({
                        "id": date,
                        "display_date": date,
                        "venue": {
                            "name": venue_name or title[:60],
                            "location": doc.get("coverage", ""),
                        },
                        "avg_rating": None,
                    })
                _cache_set(cache_key, yr_shows)
            except Exception:
                yr_shows = []
        # yr_shows may be the full shows-endpoint format (dicts with "venue" key as dict)
        # or the compact format above; normalise to date + label
        for s in (yr_shows or []):
            date = s.get("id") or s.get("display_date") or ""
            if date < tour["start"] or date > tour["end"]:
                continue
            if isinstance(s.get("venue"), dict):
                venue = s["venue"].get("name", "")
                location = s["venue"].get("location", "")
            else:
                venue = s.get("venue", "")
                location = s.get("location", "")
            tour_shows.append({"date": date, "venue": venue, "location": location})
    tour_shows.sort(key=lambda x: x["date"])

    return jsonify({
        "tour": {"id": tour["id"], "name": tour["name"], "start": tour["start"], "end": tour["end"]},
        "shows": tour_shows,
        "my_progress": list(my_heard_set),
        "cohort": cohort,
    })

@app.route("/api/tours/<tour_id>/join", methods=["POST"])
@login_required
def join_tour(tour_id):
    tour = next((t for t in TOUR_RUNS if t["id"] == tour_id), None)
    if not tour:
        return jsonify({"error": "Tour not found"}), 404
    return jsonify({"ok": True})

# ── Blind Taste Test ─────────────────────────────────────────────────────────
@app.route("/api/blindtest")
def blindtest():
    import random as _rand
    pool = _cache_get("blindtest:pool")
    if not pool:
        pool = _mcache_get(_pool_cache_col, "blindtest")
        if pool:
            _cache_set("blindtest:pool", pool)
    if not pool:
        try:
            data = archive_search({
                "q": f"collection:{COLLECTION} AND year:[1965 TO 1995]",
                "fl[]": "identifier,title,date,coverage",
                "output": "json", "rows": 1000, "sort[]": "date asc",
            })
        except Exception:
            return jsonify({"error": "Archive.org unavailable"}), 502
        docs = data.get("response", {}).get("docs", [])
        seen, pool = {}, []
        for doc in docs:
            date_str = doc.get("date") or ""
            if isinstance(date_str, list): date_str = date_str[0] if date_str else ""
            date_str = date_str[:10]
            if not date_str or date_str in seen: continue
            seen[date_str] = True
            title = doc.get("title", "")
            venue_name = (title.split(" at ", 1)[1].split(" on ")[0].strip()
                          if " at " in title and " on " in title else "")
            pool.append({"identifier": doc["identifier"], "show_date": date_str,
                         "venue": venue_name or doc.get("coverage", "")})
        if not pool:
            return jsonify({"error": "No shows available"}), 404
        _cache_set("blindtest:pool", pool)
        _mcache_set(_pool_cache_col, "blindtest", pool)

    show = _rand.choice(pool)
    _meta_cache_key = f"blindtest:meta:{show['identifier']}"
    files = _cache_get(_meta_cache_key)
    if files is None:
        try:
            meta = requests.get(f"{ARCHIVE_METADATA}/{show['identifier']}", timeout=10)
            meta.raise_for_status()
            files = meta.json().get("files", [])
        except Exception:
            return jsonify({"error": "Could not load tracks, try again"}), 502
        _cache_set(_meta_cache_key, files)

    mp3_files = [
        f for f in files
        if f.get("name", "").lower().endswith(".mp3")
        and _parse_length(f.get("length")) > 60
        and not f.get("name", "").lower().endswith("_vbr.mp3")
    ]
    if not mp3_files:
        return jsonify({"error": "No playable tracks, try again"}), 404

    track = _rand.choice(mp3_files)
    mp3_url = f"{ARCHIVE_DOWNLOAD}/{show['identifier']}/{requests.utils.quote(track['name'])}"
    session["blindtest"] = {
        "show_date": show["show_date"],
        "year":      show["show_date"][:4] if show["show_date"] else "",
        "venue":     show["venue"],
        "track_title": track.get("title", track["name"]),
        "identifier":  show["identifier"],
    }
    return jsonify({"track_url": mp3_url})

@app.route("/api/blindtest/reveal")
def blindtest_reveal():
    bt = session.get("blindtest")
    if not bt:
        return jsonify({"error": "No active blind test — start one first"}), 404
    return jsonify(bt)

# ── Daily Blind Test ──────────────────────────────────────────────────────────
_daily_blind_col     = _db["daily_blind"]
_daily_results_col   = _db["daily_blind_results"]
try:
    _daily_results_col.create_index([("username", 1), ("date", 1)], unique=True)
    _daily_results_col.create_index([("date", 1)])
except Exception:
    pass

def _mt_today():
    """Current date string in Mountain Standard Time (UTC-7)."""
    from datetime import datetime, timezone, timedelta
    return (datetime.now(timezone.utc) - timedelta(hours=7)).strftime("%Y-%m-%d")

def _pick_daily_track():
    """Select a random track and upsert today's daily_blind doc (idempotent)."""
    import random as _rand
    from datetime import datetime, timezone
    today = _mt_today()
    pool = _cache_get("blindtest:pool")
    if not pool:
        pool = _mcache_get(_pool_cache_col, "blindtest")
        if pool:
            _cache_set("blindtest:pool", pool)
    if not pool:
        data = archive_search({
            "q": f"collection:{COLLECTION} AND year:[1965 TO 1995]",
            "fl[]": "identifier,title,date,coverage",
            "output": "json", "rows": 1000, "sort[]": "date asc",
        })
        docs = data.get("response", {}).get("docs", [])
        seen, pool = {}, []
        for doc in docs:
            d = doc.get("date") or ""
            if isinstance(d, list): d = d[0] if d else ""
            d = d[:10]
            if not d or d in seen: continue
            seen[d] = True
            title = doc.get("title", "")
            venue = (title.split(" at ", 1)[1].split(" on ")[0].strip()
                     if " at " in title and " on " in title
                     else doc.get("coverage", ""))
            pool.append({"identifier": doc["identifier"], "show_date": d, "venue": venue})
        if pool:
            _cache_set("blindtest:pool", pool)
            _mcache_set(_pool_cache_col, "blindtest", pool)
    if not pool:
        raise ValueError("Empty show pool")
    for _ in range(10):
        show = _rand.choice(pool)
        try:
            meta = requests.get(f"{ARCHIVE_METADATA}/{show['identifier']}", timeout=15)
            meta.raise_for_status()
            files = meta.json().get("files", [])
        except Exception:
            continue
        mp3s = [f for f in files
                if f.get("name", "").lower().endswith(".mp3")
                and _parse_length(f.get("length")) > 60
                and not f.get("name", "").lower().endswith("_vbr.mp3")]
        if not mp3s: continue
        track = _rand.choice(mp3s)
        url = f"{ARCHIVE_DOWNLOAD}/{show['identifier']}/{requests.utils.quote(track['name'])}"
        _daily_blind_col.update_one(
            {"_id": today},
            {"$setOnInsert": {
                "_id": today,
                "show_date":   show["show_date"],
                "show_id":     show["identifier"],
                "track_url":   url,
                "track_title": track.get("title", track["name"]),
                "venue":       show["venue"],
                "stats": {"plays": 0, "year_correct": 0, "month_correct": 0, "day_correct": 0},
                "created_at":  datetime.now(timezone.utc).isoformat(),
            }},
            upsert=True,
        )
        return
    raise ValueError("No usable tracks found in 10 attempts")

def _ensure_daily_blind():
    today = _mt_today()
    if not _daily_blind_col.find_one({"_id": today}, {"_id": 1}):
        _pick_daily_track()

def _daily_blind_worker():
    import time as _t
    _t.sleep(10)  # short startup delay then seed immediately
    while True:
        try: _ensure_daily_blind()
        except Exception as e: app.logger.warning(f"daily blind pick: {e}")
        _t.sleep(3600)

threading.Thread(target=_daily_blind_worker, daemon=True).start()

# Note: shows_year_cache warmup removed. Use seed_cache.py from a local machine
# to populate all 31 years' show lists — Archive.org permanently blocks Render.

_ADMIN_TOKEN = os.environ.get("ADMIN_TOKEN", "")

@app.route("/api/blind/daily/refresh", methods=["POST"])
def blind_daily_refresh():
    tok = request.headers.get("X-Admin-Token", "")
    if not _ADMIN_TOKEN or tok != _ADMIN_TOKEN:
        return jsonify({"error": "unauthorized"}), 403
    today = _mt_today()
    _daily_blind_col.delete_one({"_id": today})
    try:
        _pick_daily_track()
    except Exception as e:
        return jsonify({"error": str(e)}), 502
    doc = _daily_blind_col.find_one({"_id": today}, {"show_date": 1, "venue": 1, "track_title": 1})
    return jsonify({"ok": True, "date": today, "show_date": doc.get("show_date"), "venue": doc.get("venue"), "track": doc.get("track_title")})

@app.route("/api/blind/daily")
def blind_daily():
    today = _mt_today()
    doc = _daily_blind_col.find_one({"_id": today})
    if not doc:
        return jsonify({"error": "Today's track isn't ready yet — try again in a moment"}), 503
    username = current_user()
    user_result = None
    if username:
        user_result = _daily_results_col.find_one(
            {"username": username, "date": today}, {"_id": 0}
        )
    resp = {
        "date":          today,
        "track_url":     doc["track_url"],
        "stats":         doc.get("stats", {}),
        "already_played": user_result is not None,
    }
    if user_result:
        resp["user_result"] = {
            k: user_result.get(k)
            for k in ("year_correct", "month_correct", "day_correct")
        }
        resp["reveal"] = {
            "show_date":   doc["show_date"],
            "venue":       doc["venue"],
            "track_title": doc["track_title"],
            "show_id":     doc["show_id"],
        }
    return jsonify(resp)

@app.route("/api/blind/daily/guess", methods=["POST"])
def blind_daily_guess():
    from datetime import datetime, timezone
    today = _mt_today()
    doc = _daily_blind_col.find_one({"_id": today})
    if not doc:
        return jsonify({"error": "No daily track available"}), 503
    data = request.get_json(silent=True) or {}
    g_year  = str(data.get("year",  "") or "")
    g_month = str(data.get("month", "") or "")
    g_day   = str(data.get("day",   "") or "")
    parts   = (doc["show_date"] or "--").split("-")
    a_year  = parts[0] if len(parts) > 0 else ""
    a_month = parts[1] if len(parts) > 1 else ""
    a_day   = parts[2] if len(parts) > 2 else ""
    year_ok  = bool(g_year)  and g_year  == a_year
    month_ok = year_ok       and bool(g_month) and g_month == a_month
    day_ok   = month_ok      and bool(g_day)   and g_day   == a_day
    username = current_user()
    if username:
        _daily_results_col.update_one(
            {"username": username, "date": today},
            {"$setOnInsert": {
                "username": username, "date": today,
                "year_guess": g_year, "month_guess": g_month, "day_guess": g_day,
                "year_correct": year_ok, "month_correct": month_ok, "day_correct": day_ok,
                "ts": datetime.now(timezone.utc).isoformat(),
            }},
            upsert=True,
        )
    inc = {"stats.plays": 1}
    if year_ok:  inc["stats.year_correct"]  = 1
    if month_ok: inc["stats.month_correct"] = 1
    if day_ok:   inc["stats.day_correct"]   = 1
    _daily_blind_col.update_one({"_id": today}, {"$inc": inc})
    updated = _daily_blind_col.find_one({"_id": today}, {"stats": 1})
    return jsonify({
        "year_correct":  year_ok,
        "month_correct": month_ok,
        "day_correct":   day_ok,
        "stats":  (updated or {}).get("stats", {}),
        "reveal": {
            "show_date":   doc["show_date"],
            "venue":       doc["venue"],
            "track_title": doc["track_title"],
            "show_id":     doc["show_id"],
        },
    })

# ── Lounge chat (allowlisted users only) ─────────────────────────────────────
_CHAT_RATE_WINDOW_S = 60
_CHAT_RATE_MAX      = 20
_CHAT_MAX_TEXT      = 1000
_CHAT_REACTIONS     = {"\U0001F44D", "❤️", "\U0001F44E", "\U0001F62D"}  # 👍 ❤️ 👎 😭

def _lounge_members():
    doc = _chat_meta_col.find_one({"_id": "lounge_allowlist"}, {"members": 1, "_id": 0})
    return set((doc or {}).get("members") or [])

def _is_lounge_member(username):
    if not username: return False
    return username in _lounge_members()

@app.route("/api/chat/lounge/access")
@login_required
def chat_access():
    return jsonify({"member": _is_lounge_member(current_user())})

@app.route("/api/chat/lounge/messages")
@login_required
def chat_messages():
    u = current_user()
    if not _is_lounge_member(u):
        return jsonify({"error": "not in lounge"}), 403
    from datetime import datetime, timezone
    since = request.args.get("since")
    try:
        limit = max(1, min(200, int(request.args.get("limit", 100))))
    except (ValueError, TypeError):
        limit = 100
    q = {"room": "lounge"}
    if since:
        try:
            since_dt = datetime.fromisoformat(since.replace("Z", "+00:00"))
            # Poll on bumped_at so reactions (which update bumped_at but not
            # ts) get picked up. Legacy messages without bumped_at fall back
            # to ts.
            q["$or"] = [
                {"bumped_at": {"$gt": since_dt}},
                {"$and": [{"bumped_at": {"$exists": False}}, {"ts": {"$gt": since_dt}}]},
            ]
        except Exception:
            pass
    cur = _chat_msgs_col.find(q).sort("ts", -1).limit(limit)
    rows = list(cur)
    rows.reverse()  # oldest-first for display
    # PyMongo returns naive datetimes for UTC timestamps — re-attach tzinfo so
    # the ISO string has +00:00 and JS Date interprets it as UTC (then
    # toLocaleTimeString converts to the user's local zone).
    def _iso(dt):
        if not dt: return None
        return dt.replace(tzinfo=timezone.utc).isoformat()
    return jsonify([{
        "id":        str(r.get("_id")),
        "user":      r.get("user", ""),
        "text":      r.get("text", ""),
        "ts":        _iso(r.get("ts")),
        "bumped_at": _iso(r.get("bumped_at") or r.get("ts")),
        "ref":       r.get("ref"),
        "reactions": r.get("reactions") or {},
        "reply_to":      r.get("reply_to"),
        "reply_preview": r.get("reply_preview"),
    } for r in rows])

@app.route("/api/chat/lounge/send", methods=["POST"])
@login_required
def chat_send():
    from datetime import datetime, timezone, timedelta
    u = current_user()
    if not _is_lounge_member(u):
        return jsonify({"error": "not in lounge"}), 403
    data = request.get_json(silent=True) or {}
    text = (data.get("text") or "").strip()[:_CHAT_MAX_TEXT]
    ref  = data.get("ref")
    reply_to = (data.get("reply_to") or "").strip() or None
    if not text and not ref:
        return jsonify({"error": "empty"}), 400
    # Rate limit — count user's sends in the last minute
    cutoff = datetime.now(timezone.utc) - timedelta(seconds=_CHAT_RATE_WINDOW_S)
    recent = _chat_msgs_col.count_documents(
        {"room": "lounge", "user": u, "ts": {"$gt": cutoff}}
    )
    if recent >= _CHAT_RATE_MAX:
        return jsonify({"error": "rate limited"}), 429
    # Validate ref shape if present (only allow specific fields)
    safe_ref = None
    if isinstance(ref, dict):
        safe_ref = {}
        for k in ("show_date", "venue", "location", "source_id"):
            v = ref.get(k)
            if isinstance(v, str) and len(v) < 200:
                safe_ref[k] = v
        if not safe_ref.get("show_date"): safe_ref = None
    # Validate reply target and snapshot preview (so it survives even if
    # parent is later out of the loaded window). Must be same room.
    reply_preview = None
    if reply_to:
        try:
            from bson import ObjectId as _OID
            parent = _chat_msgs_col.find_one(
                {"_id": _OID(reply_to), "room": "lounge"},
                {"user": 1, "text": 1, "ref": 1},
            )
        except Exception:
            parent = None
        if not parent:
            reply_to = None
        else:
            preview_text = (parent.get("text") or "").strip()
            if not preview_text and parent.get("ref"):
                preview_text = "▶ " + (parent["ref"].get("show_date") or "shared show")
            reply_preview = {
                "user": parent.get("user", ""),
                "text": preview_text[:140],
            }
    now = datetime.now(timezone.utc)
    doc = {"room": "lounge", "user": u, "text": text, "ts": now, "bumped_at": now}
    if safe_ref: doc["ref"] = safe_ref
    if reply_to:
        doc["reply_to"] = reply_to
        doc["reply_preview"] = reply_preview
    res = _chat_msgs_col.insert_one(doc)
    return jsonify({
        "id":        str(res.inserted_id),
        "user":      u, "text": text,
        "ts":        now.isoformat(),
        "bumped_at": now.isoformat(),
        "ref":       safe_ref,
        "reactions": {},
        "reply_to":      reply_to,
        "reply_preview": reply_preview,
    })

@app.route("/api/chat/lounge/react", methods=["POST"])
@login_required
def chat_react():
    from datetime import datetime, timezone
    from bson import ObjectId
    u = current_user()
    if not _is_lounge_member(u):
        return jsonify({"error": "not in lounge"}), 403
    data = request.get_json(silent=True) or {}
    mid = data.get("message_id") or ""
    emoji = data.get("emoji") or ""
    if emoji not in _CHAT_REACTIONS:
        return jsonify({"error": "invalid emoji"}), 400
    try:
        oid = ObjectId(mid)
    except Exception:
        return jsonify({"error": "invalid message_id"}), 400
    msg = _chat_msgs_col.find_one({"_id": oid, "room": "lounge"}, {"reactions": 1})
    if not msg:
        return jsonify({"error": "not found"}), 404
    existing = ((msg.get("reactions") or {}).get(emoji)) or []
    now = datetime.now(timezone.utc)
    if u in existing:
        # Toggle off — pull the user; if the array is now empty, drop the key
        _chat_msgs_col.update_one(
            {"_id": oid},
            {"$pull": {f"reactions.{emoji}": u}, "$set": {"bumped_at": now}},
        )
        # Clean up empty reaction array
        updated = _chat_msgs_col.find_one({"_id": oid}, {"reactions": 1})
        if updated and not ((updated.get("reactions") or {}).get(emoji)):
            _chat_msgs_col.update_one({"_id": oid}, {"$unset": {f"reactions.{emoji}": ""}})
    else:
        _chat_msgs_col.update_one(
            {"_id": oid},
            {"$addToSet": {f"reactions.{emoji}": u}, "$set": {"bumped_at": now}},
        )
    fresh = _chat_msgs_col.find_one({"_id": oid}, {"reactions": 1})
    return jsonify({
        "id":        mid,
        "reactions": (fresh.get("reactions") if fresh else {}) or {},
        "bumped_at": now.isoformat(),
    })

@app.route("/api/chat/lounge/read", methods=["POST"])
@login_required
def chat_mark_read():
    from datetime import datetime, timezone
    u = current_user()
    if not _is_lounge_member(u):
        return jsonify({"error": "not in lounge"}), 403
    _chat_read_col.update_one(
        {"_id": f"{u}:lounge"},
        {"$set": {"last_read_ts": datetime.now(timezone.utc)}},
        upsert=True,
    )
    return jsonify({"ok": True})

@app.route("/api/chat/lounge/unread")
@login_required
def chat_unread():
    u = current_user()
    if not _is_lounge_member(u):
        return jsonify({"member": False, "unread": 0})
    rd = _chat_read_col.find_one({"_id": f"{u}:lounge"}, {"last_read_ts": 1})
    if not rd or not rd.get("last_read_ts"):
        count = _chat_msgs_col.count_documents(
            {"room": "lounge", "user": {"$ne": u}}
        )
    else:
        count = _chat_msgs_col.count_documents({
            "room": "lounge",
            "user": {"$ne": u},
            "ts":   {"$gt": rd["last_read_ts"]},
        })
    return jsonify({"member": True, "unread": count})

# ── Keep-alive (Render free tier) ────────────────────────────────────────────
_RENDER_URL = os.environ.get("RENDER_EXTERNAL_URL")
if _RENDER_URL:
    import threading, time as _time
    def _keep_alive():
        _time.sleep(60)  # wait for app to finish starting
        while True:
            try:
                requests.get(_RENDER_URL, timeout=10)
            except Exception:
                pass
            _time.sleep(14 * 60)  # ping every 14 minutes
    threading.Thread(target=_keep_alive, daemon=True).start()

if __name__ == "__main__":
    app.run(debug=True, port=5000)
