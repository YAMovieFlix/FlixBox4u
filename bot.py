import os, sys, re, asyncio, threading, random, string, time, requests, json, base64, socket, io, traceback, gzip, hashlib, secrets, html, difflib, queue
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote, unquote
from datetime import datetime, timedelta
from requests.adapters import HTTPAdapter
try:
    from PIL import Image, ImageDraw, ImageFont
    HAS_PIL = True
except ImportError:
    HAS_PIL = False

sys.stdout.reconfigure(line_buffering=True)
loop = asyncio.new_event_loop()
asyncio.set_event_loop(loop)

from pyrogram import Client, filters, idle, enums
from pyrogram.types import InlineKeyboardMarkup, InlineKeyboardButton, WebAppInfo, MenuButtonWebApp, BotCommand
from pyrogram.errors import UserNotParticipant, FloodWait
from flask import Flask, render_template_string, jsonify, request, Response, redirect, send_file
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo import MongoClient
from bson.objectid import ObjectId

processed_msgs, processed_cbs = set(), set()

def is_unique_func(_, __, m):
    if not hasattr(m, "id") or not hasattr(m, "chat"): return True
    k = (m.chat.id, m.id)
    if k in processed_msgs: return False
    processed_msgs.add(k)
    if len(processed_msgs) > 10000: processed_msgs.clear()
    return True
unique_msg = filters.create(is_unique_func)

def is_unique_cb(_, __, q):
    if not hasattr(q, "id"): return True
    if q.id in processed_cbs: return False
    processed_cbs.add(q.id)
    if len(processed_cbs) > 10000: processed_cbs.clear()
    return True
unique_cb = filters.create(is_unique_cb)

# ==========================================
# 1. CONFIGURATION & AUTO WEB_URL
# ==========================================
API_ID = int(os.environ.get("API_ID", 29904834))
API_HASH = os.environ.get("API_HASH", "8b4fd9ef578af114502feeafa2d31938")
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
MONGO_URI = os.environ.get("MONGO_URI", "mongodb+srv://drama:drama@cluster0.sa4kvgu.mongodb.net/?appName=Cluster0")
ADMIN_ID = int(os.environ.get("ADMIN_ID", 7120801813))

def detect_web_url():
    for k in ["WEB_URL", "RENDER_EXTERNAL_URL"]:
        if os.environ.get(k, "").strip(): return os.environ[k].strip().rstrip("/")
    if os.environ.get("KOYEB_PUBLIC_DOMAIN"): return f"https://{os.environ['KOYEB_PUBLIC_DOMAIN'].strip()}".rstrip("/")
    if os.environ.get("VERCEL_URL"): return f"https://{os.environ['VERCEL_URL'].strip()}".rstrip("/")
    return "https://resident-chris-akashvaikh-0a1f684c.apps.mistral.run"

WEB_URL = detect_web_url()
DEFAULT_ADMIN_USERNAME = os.environ.get("ADMIN_USERNAME", "Sudo_king")
BOT_USERNAME = os.environ.get("BOT_USERNAME", "FlixBox4uBot")
DEFAULT_ZONE_ID = os.environ.get("MONETAG_ZONE_ID", "").strip()
EXTRA_UPTIME_URLS = [u.strip().rstrip("/") for u in os.environ.get("UPTIME_URLS", "").split(",") if u.strip()]

# ==========================================
# 2. DATABASE & MULTI-MONGO (NewBot Preserved)
# ==========================================
app = Client("shilacall_bot", api_id=API_ID, api_hash=API_HASH, bot_token=BOT_TOKEN or "0:dummy", in_memory=True)
web = Flask(__name__)
admin_steps = {}

db_client, db = None, None
users_col, files_col, cats_col, langs_col, tasks_col, titles_col = None, None, None, None, None, None
pkgs_col, links_col, config_col, channels_col, coupons_col, mongos_col = None, None, None, None, None, None
auto_channels_col, promotions_col, zone_ids_col, upcoming_col = None, None, None, None
posters_col, short_links_col, tutorials_col, requests_col = None, None, None, None
pop_ads_col, stream_links_col = None, None
sync_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=8000, connectTimeoutMS=6000, socketTimeoutMS=10000, maxPoolSize=50)
sync_db = sync_client["NewBot"]

POSTER_CACHE = {}
BRANDED_POSTER_CACHE = {}
BRANDED_COVER_ID_CACHE = {}
STREAM_LINK_CACHE = {}
STREAM_GEN_LOCKS = {}
POP_TOKENS = {}
POP_TOKENS_LOCK = threading.Lock()
EXTRA_URI_CACHE = {"uris": None, "ts": 0}
ASYNC_URI_CACHE = {"uris": None, "ts": 0}
CONFIG_CACHE = {"data": None, "ts": 0}
MUST_JOIN_CACHE = {"data": None, "ts": 0}
SYNC_AD_META_CACHE = {"data": None, "ts": 0}
FILE_DOC_CACHE = {}
JOINED_USER_CACHE = {}
MENU_SET_CACHE = {}
TARGET_DB_CACHE = {"idx": 0, "ts": 0}
GROUP_SEARCH_CACHE = {"items": None, "ts": 0, "ver": -1.0}
HOME_DATA_CACHE = {"data": None, "ts": 0, "ver": 0}
SHELL_DATA_CACHE = {"data": None, "ts": 0, "ver": 0}
USER_AVATAR_CACHE = {}
AD_TOKENS = {}
AD_TOKENS_LOCK = threading.Lock()
WEB_POOL = ThreadPoolExecutor(max_workers=24)
TUTORIAL_DL_LOCK = threading.Lock()
HOME_CACHE_LOCK = threading.Lock()
_TG_HTTP_LOCAL = threading.local()
NON_VIDEO_FILE_IDS = set()
FILE_DB_IDX_CACHE = {}
INDEXES_CREATED = False
bg_task_ref = None
LAST_SAVED_WEB_URL = {"url": ""}
SERVER_START_TS = time.time()
UPTIME_STATS = {"pings": 0, "ok": 0, "fail": 0, "last_ts": 0, "last_status": "Starting", "last_ms": 0}

def get_tg_http():
    sess = getattr(_TG_HTTP_LOCAL, "session", None)
    if sess is None:
        sess = requests.Session()
        adapter = HTTPAdapter(pool_connections=32, pool_maxsize=32)
        sess.mount("https://", adapter)
        sess.mount("http://", adapter)
        _TG_HTTP_LOCAL.session = sess
    return sess

def get_db_cache_ver():
    try:
        c = sync_db["config"].find_one({"_id": "settings"}, {"cache_ver": 1}) or {}
        return float(c.get("cache_ver", 0) or 0)
    except:
        return 0.0

def invalidate_home_cache():
    now = time.time()
    HOME_DATA_CACHE["data"] = None
    HOME_DATA_CACHE["ts"] = 0
    HOME_DATA_CACHE["ver"] = 0
    SHELL_DATA_CACHE["data"] = None
    SHELL_DATA_CACHE["ts"] = 0
    SHELL_DATA_CACHE["ver"] = 0
    CONFIG_CACHE["data"] = None
    CONFIG_CACHE["ts"] = 0
    SYNC_AD_META_CACHE["data"] = None
    SYNC_AD_META_CACHE["ts"] = 0
    GROUP_SEARCH_CACHE["items"] = None
    GROUP_SEARCH_CACHE["ts"] = 0
    GROUP_SEARCH_CACHE["ver"] = -1.0
    FILE_DOC_CACHE.clear()
    try:
        sync_db["config"].update_one({"_id": "settings"}, {"$set": {"cache_ver": now}}, upsert=True)
    except:
        pass

def invalidate_channel_cache():
    MUST_JOIN_CACHE["data"] = None
    MUST_JOIN_CACHE["ts"] = 0
    JOINED_USER_CACHE.clear()

def poster_cache_put(pid, raw_bytes, mime="image/jpeg", ver=""):
    if not pid or not raw_bytes: return
    if len(POSTER_CACHE) >= 500:
        try: POSTER_CACHE.pop(next(iter(POSTER_CACHE)))
        except: POSTER_CACHE.clear()
    POSTER_CACHE[pid] = (raw_bytes, mime, str(ver or ""))

def poster_cache_del(pid):
    POSTER_CACHE.pop(pid, None)

def get_live_web_url(conf=None):
    for k in ["WEB_URL", "RENDER_EXTERNAL_URL"]:
        if os.environ.get(k, "").strip(): return os.environ[k].strip().rstrip("/")
    if conf and conf.get("auto_web_url"): return conf["auto_web_url"].rstrip("/")
    return WEB_URL

def get_relock_seconds(conf):
    if not conf:
        return 60
    if "vid_relock_sec" in conf and conf["vid_relock_sec"] is not None:
        return int(conf["vid_relock_sec"])
    if conf.get("vid_relock_min", 0) > 0:
        return int(conf["vid_relock_min"]) * 60
    return 0

def get_doc_categories(doc):
    if not doc: return ["All"]
    cats = doc.get("categories")
    if isinstance(cats, list) and cats:
        cleaned = [str(c).strip() for c in cats if str(c).strip()]
        if cleaned: return cleaned
    c = str(doc.get("category") or "All").strip()
    if not c or c == "All": return ["All"]
    return [x.strip() for x in c.split(",") if x.strip()] or ["All"]

def format_cats_str(cats):
    cleaned = [str(c).strip() for c in (cats or []) if str(c).strip() and str(c).strip() != "All"]
    return ", ".join(cleaned) if cleaned else "All"

def is_doc_adult(doc):
    return any("18" in c for c in get_doc_categories(doc))

def get_doc_all_languages(doc):
    if not doc: return []
    langs = []
    def _add(val):
        s = str(val or "").strip()
        if s and s not in langs:
            langs.append(s)
    _add(doc.get("language"))
    for q in doc.get("qualities", []):
        _add(q.get("lang"))
    for s in doc.get("seasons", []):
        for e in s.get("episodes", []):
            for q in e.get("qualities", []):
                _add(q.get("lang"))
    return langs

def extract_year_int(doc):
    y = str(doc.get("year") or "").strip()
    m = re.search(r"(\d{4})", y)
    if m:
        return int(m.group(1))
    t = str(doc.get("title") or "")
    m2 = re.search(r"\((\d{4})\)\s*$", t) or re.search(r"\b(19\d{2}|20\d{2})\b", t)
    if m2:
        return int(m2.group(1))
    return 0

def sort_files_year_title(files_list):
    return sorted(
        files_list,
        key=lambda d: (
            -extract_year_int(d),
            str(d.get("name") or d.get("title") or "").strip().lower(),
            str(d.get("title") or "").strip().lower()
        )
    )

@web.before_request
def capture_live_host():
    try:
        if request.path.startswith("/poster/") or request.path.startswith("/stream/") or request.path in ("/tutorial_video", "/site_logo", "/api/welcome_audio", "/ping", "/health", "/uptime"):
            return
        host = request.headers.get("X-Forwarded-Host") or request.host
        if host and "127.0.0.1" not in host and "localhost" not in host:
            proto = request.headers.get("X-Forwarded-Proto", "https")
            if proto != "https": proto = "https"
            live = f"{proto}://{host}".rstrip("/")
            global WEB_URL
            if live != WEB_URL:
                WEB_URL = live
            if LAST_SAVED_WEB_URL["url"] != live:
                LAST_SAVED_WEB_URL["url"] = live
                WEB_POOL.submit(lambda l: sync_db["config"].update_one({"_id": "settings"}, {"$set": {"auto_web_url": l}}, upsert=True), live)
    except: pass

@web.after_request
def compress_response(response):
    try:
        if (
            response.status_code == 200
            and not response.direct_passthrough
            and response.mimetype in ("text/html", "application/json", "image/svg+xml")
            and "gzip" in request.headers.get("Accept-Encoding", "").lower()
            and "Content-Encoding" not in response.headers
        ):
            data = response.get_data()
            if len(data) > 512:
                gz = gzip.compress(data, compresslevel=5)
                response.set_data(gz)
                response.headers["Content-Encoding"] = "gzip"
                response.headers["Content-Length"] = str(len(gz))
                response.headers["Vary"] = "Accept-Encoding"
    except: pass
    return response

async def ensure_db_indexes():
    global INDEXES_CREATED
    if INDEXES_CREATED: return
    INDEXES_CREATED = True
    try:
        await users_col.create_index("premium_until")
        await db["pending_deletes"].create_index("delete_at")
        await auto_channels_col.create_index("chat_id")
        await files_col.create_index([("type", 1), ("_id", -1)])
        await files_col.create_index([("year", -1), ("name", 1)])
        await upcoming_col.create_index([("scheduled", 1), ("published", 1), ("publish_at", 1)])
        await requests_col.create_index([("created_at", -1)])
        await stream_links_col.create_index("file_id", unique=True)
        await pop_ads_col.create_index([("_id", -1)])
    except: pass

async def get_db():
    global db_client, db, users_col, files_col, cats_col, langs_col, pkgs_col, links_col, config_col
    global channels_col, coupons_col, mongos_col, tasks_col, titles_col, auto_channels_col, promotions_col, zone_ids_col, upcoming_col
    global posters_col, short_links_col, tutorials_col, requests_col, pop_ads_col, stream_links_col
    if db_client is None:
        db_client = AsyncIOMotorClient(MONGO_URI, serverSelectionTimeoutMS=8000, connectTimeoutMS=6000, maxPoolSize=50); db = db_client["NewBot"]
        users_col, files_col, cats_col, langs_col = db["users"], db["files"], db["categories"], db["languages"]
        pkgs_col, links_col, config_col = db["packages"], db["ad_links"], db["config"]
        channels_col, coupons_col, mongos_col = db["channels"], db["coupons"], db["mongos"]
        tasks_col, titles_col = db["custom_tasks"], db["auto_titles"]
        auto_channels_col, promotions_col, zone_ids_col, upcoming_col = db["auto_channels"], db["promotions"], db["zone_ids"], db["upcoming"]
        posters_col, short_links_col, tutorials_col = db["posters"], db["short_links"], db["tutorials"]
        requests_col = db["movie_requests"]
        pop_ads_col, stream_links_col = db["pop_ads"], db["stream_links"]
        asyncio.create_task(ensure_db_indexes())
    return db

async def get_config(use_cache=True):
    now = time.time()
    if use_cache and CONFIG_CACHE["data"] is not None and (now - CONFIG_CACHE["ts"]) < 15:
        return CONFIG_CACHE["data"]
    await get_db()
    conf = await config_col.find_one({"_id": "settings"})
    if not conf:
        conf = {
            "_id": "settings", "ref_coin": 10, "ref_on": True, "auto_del_time": 0,
            "autodel_text": "⏳ ফাইলটি নির্দিষ্ট সময় পর অটো ডিলিট হয়ে যাবে।",
            "frotect": False, "frotect_media": False, "frotect_adult": False,
            "ads_on": True, "ad_browser": "inapp", "direk_wait": [5], "prem_vid_wait": 10, "task_wait_sec": 10, "monetag_wait": 4,
            "strict_ad": True, "blur_sec": 20, "brand_name": "",
            "file_load_sec": 10, "file_load_wait": False,
            "prstep": 1, "regstep": 1, "task_step": 1,
            "start_logo": None, "start_text": "", "payment_admin": DEFAULT_ADMIN_USERNAME,
            "autovid_msg_id": None, "autovid_chat_id": None, "autovid_time_min": 0,
            "autopost_time_hr": 0, "autopost_idx": 0, "site_name": "Moviee Link",
            "premium_vid_coin": 50, "vid_relock_sec": 60, "vid_relock_min": 0, "spin_coin_min": 10, "spin_coin_max": 50,
            "task_coin": 20, "spin_limit": 5, "task_limit": 5, "autopost_channel": None,
            "autopost_minute": 0, "autopost_channel_idx": 0, "tutorial_vid": None,
            "rec_group_link": "", "log_channel": None,
            "pop_time_min": 2, "pop_coin": 50, "pop_stop_sec": 30,
            "cache_ver": time.time(),
            "marquee_text": "VLC Player অথবা MX Player দিয়ে চালিয়ে দেখুন। ✅ সাউন্ড/অডিও সমস্যা হলে ভিডিওটি ডাউনলোড করে দেখুন।"
        }
        await config_col.insert_one(conf)
    CONFIG_CACHE["data"] = conf
    CONFIG_CACHE["ts"] = now
    return conf

async def get_must_join_channels():
    now = time.time()
    if MUST_JOIN_CACHE["data"] is not None and (now - MUST_JOIN_CACHE["ts"]) < 45:
        return MUST_JOIN_CACHE["data"]
    await get_db()
    chs = await channels_col.find({"type": "must_join"}).to_list(100)
    MUST_JOIN_CACHE["data"] = chs
    MUST_JOIN_CACHE["ts"] = now
    return chs

def get_sync_ad_meta():
    now = time.time()
    if SYNC_AD_META_CACHE["data"] is not None and (now - SYNC_AD_META_CACHE["ts"]) < 15:
        return SYNC_AD_META_CACHE["data"]
    conf = sync_db["config"].find_one({"_id": "settings"}) or {}
    zones = [z["zone_id"] for z in sync_db["zone_ids"].find()] or ([DEFAULT_ZONE_ID] if DEFAULT_ZONE_ID else [])
    links = [l["link"] for l in sync_db["ad_links"].find() if l.get("link")]
    meta = {"conf": conf, "zones": zones, "links": links}
    SYNC_AD_META_CACHE["data"] = meta
    SYNC_AD_META_CACHE["ts"] = now
    return meta

async def delete_msg_later(client, chat_id, msg_id, delay):
    await asyncio.sleep(delay)
    try: await client.delete_messages(chat_id, msg_id)
    except: pass

def get_expiry_str(expiry_date):
    if not expiry_date or expiry_date <= datetime.now(): return None
    sec = int((expiry_date - datetime.now()).total_seconds())
    y, sec = divmod(sec, 31536000); mo, sec = divmod(sec, 2592000); w, sec = divmod(sec, 604800)
    d, sec = divmod(sec, 86400); h, sec = divmod(sec, 3600); m, sec = divmod(sec, 60)
    res = []
    if y: res.append(f"{y} বছর/y")
    if mo: res.append(f"{mo} মাস/mo")
    if w: res.append(f"{w} সপ্তাহ/w")
    if d: res.append(f"{d} দিন/d")
    if h: res.append(f"{h} ঘণ্টা/h")
    if m: res.append(f"{m} মিনিট/m")
    if sec or not res: res.append(f"{sec} সেকেন্ড/s")
    return " ".join(res)

def send_tg_api_fallback(chat_id, text, reply_markup=None, parse_html=False):
    if BOT_TOKEN:
        try:
            payload = {"chat_id": int(chat_id), "text": text}
            if parse_html:
                payload["parse_mode"] = "HTML"
            if reply_markup:
                payload["reply_markup"] = reply_markup
            r = get_tg_http().post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage", json=payload, timeout=8).json()
            if r.get("ok"):
                return True
            if parse_html:
                payload.pop("parse_mode", None)
                r2 = get_tg_http().post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage", json=payload, timeout=8).json()
                if r2.get("ok"):
                    return True
        except Exception as e:
            print("HTTP fallback send error:", e, flush=True)
    try:
        if getattr(app, "is_connected", False):
            asyncio.run_coroutine_threadsafe(app.send_message(int(chat_id), text), loop)
            return True
    except Exception as e:
        print("Pyrogram fallback send error:", e, flush=True)
    return False

def send_tg_tutorial_sync(chat_id, vid, title="Tutorial Video"):
    if not vid:
        return False
    cap = f"🎬 **{title}**\n\n✅ কিভাবে ভিডিও দেখবেন ও ডাউনলোড করবেন তা এখানে দেখানো হয়েছে।"
    try:
        if getattr(app, "is_connected", False):
            if str(vid).startswith("http"):
                asyncio.run_coroutine_threadsafe(app.send_message(chat_id, f"{cap}\n🔗 {vid}"), loop)
            else:
                asyncio.run_coroutine_threadsafe(app.send_video(chat_id, video=vid, caption=cap), loop)
            return True
    except: pass
    if BOT_TOKEN:
        try:
            sess = get_tg_http()
            if str(vid).startswith("http"):
                r = sess.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage", json={"chat_id": chat_id, "text": f"{cap}\n{vid}"}, timeout=8).json()
            else:
                r = sess.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendVideo", json={"chat_id": chat_id, "video": vid, "caption": cap}, timeout=10).json()
            return bool(r.get("ok"))
        except: pass
    return False

def fetch_tg_user_avatar_bytes_sync(uid):
    now = time.time()
    cached = USER_AVATAR_CACHE.get(uid)
    if cached and (now - cached[2]) < 3600:
        return cached[0], cached[1]
    try:
        u = sync_db["users"].find_one({"_id": uid}, {"photo_url": 1}) or {}
        purl = u.get("photo_url") or ""
        if purl.startswith("http"):
            r = get_tg_http().get(purl, timeout=5)
            ct = r.headers.get("Content-Type", "image/jpeg").split(";")[0].strip()
            if r.status_code == 200 and r.content and ct.startswith("image/"):
                if len(USER_AVATAR_CACHE) > 2000: USER_AVATAR_CACHE.clear()
                USER_AVATAR_CACHE[uid] = (r.content, ct, now)
                return r.content, ct
    except: pass
    if BOT_TOKEN:
        try:
            sess = get_tg_http()
            ph = sess.get(f"https://api.telegram.org/bot{BOT_TOKEN}/getUserProfilePhotos", params={"user_id": uid, "limit": 1}, timeout=5).json()
            photos = ph.get("result", {}).get("photos") or []
            if photos and photos[0]:
                fid = photos[0][0]["file_id"]
                raw = _bot_api_download_sync(fid)
                if raw:
                    if len(USER_AVATAR_CACHE) > 2000: USER_AVATAR_CACHE.clear()
                    USER_AVATAR_CACHE[uid] = (raw, "image/jpeg", now)
                    return raw, "image/jpeg"
        except: pass
    return None, None

def keep_alive():
    time.sleep(5)
    port = int(os.environ.get("PORT", 8080))
    sess = requests.Session()
    while True:
        t0 = time.time()
        ok_flag = False
        try:
            r_loc = sess.get(f"http://127.0.0.1:{port}/ping", timeout=8)
            ok_flag = (r_loc.status_code == 200)
        except:
            ok_flag = False
        try:
            ext = get_live_web_url()
            if ext and ext.startswith("http") and "127.0.0.1" not in ext and "localhost" not in ext:
                r_ext = sess.get(f"{ext}/ping", timeout=10)
                if r_ext.status_code == 200:
                    ok_flag = True
        except: pass
        for eu in EXTRA_UPTIME_URLS:
            try: sess.get(f"{eu}/ping", timeout=8)
            except: pass
        UPTIME_STATS["pings"] += 1
        if ok_flag:
            UPTIME_STATS["ok"] += 1
            UPTIME_STATS["last_status"] = "Online ✅"
        else:
            UPTIME_STATS["fail"] += 1
            UPTIME_STATS["last_status"] = "Retry ⚠️"
        UPTIME_STATS["last_ts"] = time.time()
        UPTIME_STATS["last_ms"] = int((time.time() - t0) * 1000)
        time.sleep(30)

async_mongo_clients, sync_mongo_clients = {}, {}

async def get_extra_dbs_async():
    await get_db()
    dbs = [db]
    now = time.time()
    if ASYNC_URI_CACHE["uris"] is None or (now - ASYNC_URI_CACHE["ts"]) > 60:
        ASYNC_URI_CACHE["uris"] = [m["uri"] for m in await mongos_col.find().to_list(None)]
        ASYNC_URI_CACHE["ts"] = now
    for uri in ASYNC_URI_CACHE["uris"]:
        if uri not in async_mongo_clients:
            try: async_mongo_clients[uri] = AsyncIOMotorClient(uri, serverSelectionTimeoutMS=2500, maxPoolSize=30)["NewBot"]
            except: continue
        dbs.append(async_mongo_clients[uri])
    return dbs

def get_extra_dbs_sync():
    dbs = [sync_db]
    try:
        now = time.time()
        if EXTRA_URI_CACHE["uris"] is None or (now - EXTRA_URI_CACHE["ts"]) > 30:
            EXTRA_URI_CACHE["uris"] = [m["uri"] for m in sync_db["mongos"].find()]
            EXTRA_URI_CACHE["ts"] = now
        for uri in EXTRA_URI_CACHE["uris"]:
            if uri not in sync_mongo_clients:
                try: sync_mongo_clients[uri] = MongoClient(uri, serverSelectionTimeoutMS=2500, maxPoolSize=30)["NewBot"]
                except: continue
            dbs.append(sync_mongo_clients[uri])
    except: pass
    return dbs

async def pick_least_used_db_async():
    dbs = await get_extra_dbs_async()
    if len(dbs) == 1:
        return dbs[0]
    now = time.time()
    if (now - TARGET_DB_CACHE["ts"]) < 60 and 0 <= TARGET_DB_CACHE["idx"] < len(dbs):
        return dbs[TARGET_DB_CACHE["idx"]]

    async def _stat(i, d):
        try:
            s = await d.command("dbstats")
            return i, s.get("dataSize", float('inf'))
        except:
            return i, float('inf')

    res = await asyncio.gather(*[_stat(i, d) for i, d in enumerate(dbs)])
    best_idx = min(res, key=lambda x: x[1])[0]
    TARGET_DB_CACHE["idx"] = best_idx
    TARGET_DB_CACHE["ts"] = now
    return dbs[best_idx]

async def find_file_in_all_dbs(f_id, use_cache=True):
    dbs = await get_extra_dbs_async()
    key = str(f_id)

    if use_cache and key in FILE_DOC_CACHE:
        doc, idx = FILE_DOC_CACHE[key]
        if 0 <= idx < len(dbs):
            return doc, dbs[idx]

    async def _find_in(d):
        try:
            doc = await d["files"].find_one({"_id": f_id})
            if doc is not None:
                return doc, d
            if isinstance(f_id, str) and ObjectId.is_valid(f_id):
                doc = await d["files"].find_one({"_id": ObjectId(f_id)})
                if doc is not None:
                    return doc, d
        except:
            pass
        return None, None

    cached_idx = FILE_DB_IDX_CACHE.get(key)
    if cached_idx is not None and 0 <= cached_idx < len(dbs):
        doc, d = await _find_in(dbs[cached_idx])
        if doc is not None:
            if len(FILE_DOC_CACHE) >= 3000:
                FILE_DOC_CACHE.clear()
            FILE_DOC_CACHE[key] = (doc, cached_idx)
            return doc, d

    results = await asyncio.gather(*[_find_in(d) for d in dbs])
    for idx, (doc, d) in enumerate(results):
        if doc is not None:
            if len(FILE_DB_IDX_CACHE) >= 3000:
                FILE_DB_IDX_CACHE.clear()
            if len(FILE_DOC_CACHE) >= 3000:
                FILE_DOC_CACHE.clear()
            FILE_DB_IDX_CACHE[key] = idx
            FILE_DOC_CACHE[key] = (doc, idx)
            return doc, d
    return None, None

async def get_all_files_across_dbs(query_filter=None, projection=None):
    q = query_filter or {}
    dbs = await get_extra_dbs_async()
    async def _fetch(d):
        try:
            return await d["files"].find(q, projection).sort("_id", -1).to_list(None)
        except:
            return []
    chunks = await asyncio.gather(*[_fetch(d) for d in dbs])
    all_files = []
    for ch in chunks:
        all_files.extend(ch)
    return all_files

async def find_duplicate_files(name, year, is_series):
    norm_name = re.sub(r"\s+", " ", (name or "").strip().lower())
    if not norm_name: return []
    norm_year = (year or "").strip().lower()
    full_t = f"{norm_name} ({norm_year})" if norm_year else norm_name
    qflt = {"type": "series"} if is_series else {"type": {"$ne": "series"}}
    docs = await get_all_files_across_dbs(qflt, {"_id": 1, "title": 1, "name": 1, "year": 1, "category": 1, "categories": 1})
    dups = []
    for d in docs:
        dn = re.sub(r"\s+", " ", str(d.get("name") or "").strip().lower())
        dt = re.sub(r"\s+", " ", str(d.get("title") or "").strip().lower())
        dy = str(d.get("year") or "").strip().lower()
        if dt == full_t or (dn and dn == norm_name and (not norm_year or not dy or dy == norm_year)) or (not dn and dt == norm_name):
            dups.append(d)
    return dups

def _bot_api_download_sync(file_id):
    sess = get_tg_http()
    gf = sess.get(f"https://api.telegram.org/bot{BOT_TOKEN}/getFile", params={"file_id": file_id}, timeout=10).json()
    if not gf.get("ok") or not gf.get("result", {}).get("file_path"):
        return None
    fpath = gf["result"]["file_path"]
    r = sess.get(f"https://api.telegram.org/file/bot{BOT_TOKEN}/{fpath}", timeout=15)
    if r.status_code == 200 and r.content:
        return r.content
    return None

def ensure_tutorial_cached_sync(vid):
    if not vid or str(vid).startswith("http"):
        return None
    vid_hash = hashlib.md5(str(vid).encode()).hexdigest()[:14]
    cache_path = f"/tmp/tutorial_{vid_hash}.mp4"
    if os.path.exists(cache_path) and os.path.getsize(cache_path) > 0:
        return cache_path
    with TUTORIAL_DL_LOCK:
        if os.path.exists(cache_path) and os.path.getsize(cache_path) > 0:
            return cache_path
        tmp_mp4 = f"/tmp/tut_tmp_{vid_hash}.mp4"
        if BOT_TOKEN:
            try:
                gf = requests.get(f"https://api.telegram.org/bot{BOT_TOKEN}/getFile", params={"file_id": vid}, timeout=15).json()
                if gf.get("ok") and gf["result"].get("file_path"):
                    fpath = gf["result"]["file_path"]
                    vr = requests.get(f"https://api.telegram.org/file/bot{BOT_TOKEN}/{fpath}", stream=True, timeout=120)
                    if vr.status_code == 200:
                        with open(tmp_mp4, "wb") as f:
                            for ch in vr.iter_content(chunk_size=65536):
                                if ch: f.write(ch)
                        if os.path.exists(tmp_mp4) and os.path.getsize(tmp_mp4) > 0:
                            os.replace(tmp_mp4, cache_path)
                            return cache_path
            except Exception as e:
                print("Bot API tutorial download fallback:", e, flush=True)
        if getattr(app, "is_connected", False):
            try:
                fut = asyncio.run_coroutine_threadsafe(app.download_media(vid, file_name=tmp_mp4), loop)
                res_p = fut.result(timeout=180)
                if res_p and os.path.exists(res_p) and os.path.getsize(res_p) > 0:
                    os.replace(res_p, cache_path)
                    return cache_path
            except Exception as e:
                print("Pyrogram tutorial download error:", e, flush=True)
    return cache_path if (os.path.exists(cache_path) and os.path.getsize(cache_path) > 0) else None

async def record_daily_unique_view(tdb, f_id, uid):
    try:
        today = datetime.now().strftime("%Y-%m-%d")
        u = await users_col.find_one({"_id": uid}, {"daily_viewed": 1}) or {}
        dv = u.get("daily_viewed", {})
        today_list = dv.get(today, [])
        if f_id in today_list:
            return False
        new_dv = {today: today_list + [f_id]}
        await users_col.update_one({"_id": uid}, {"$set": {"daily_viewed": new_dv}}, upsert=True)
        await tdb["files"].update_one({"_id": f_id}, {"$inc": {"views": 1}})
        if HOME_DATA_CACHE["data"] and HOME_DATA_CACHE["data"].get("files"):
            for it in HOME_DATA_CACHE["data"]["files"]:
                if it.get("_id") == f_id:
                    it["views"] = (it.get("views", 0) or 0) + 1
                    break
        return True
    except Exception as e:
        print("record_daily_unique_view error:", e, flush=True)
        return False

async def extract_image_from_message(client, msg):
    try:
        media = msg.photo or msg.document
        if not media:
            return None, "image/jpeg", None, "❌ ছবি পাওয়া যায়নি!"
        if msg.document and msg.document.mime_type and not msg.document.mime_type.startswith("image/"):
            return None, "image/jpeg", None, "❌ দয়া করে একটি ছবি (Photo/Image) পাঠান!"
        raw = None
        if BOT_TOKEN:
            try:
                raw = await asyncio.to_thread(_bot_api_download_sync, media.file_id)
            except Exception as e0:
                print("Bot API photo download fallback:", e0, flush=True)
        if not raw:
            try:
                bio = await asyncio.wait_for(client.download_media(media.file_id, in_memory=True), timeout=20)
                if bio is not None:
                    raw = bio.getvalue() if hasattr(bio, "getvalue") else (bytes(bio) if isinstance(bio, (bytes, bytearray)) else None)
            except Exception as e1:
                print("Pyrogram in_memory download fallback:", e1, flush=True)
        if not raw:
            try:
                path = await asyncio.wait_for(msg.download(), timeout=20)
                if path and os.path.exists(path):
                    with open(path, "rb") as f: raw = f.read()
                    try: os.remove(path)
                    except: pass
            except Exception as e2:
                print("Pyrogram disk download fallback:", e2, flush=True)
        if not raw:
            return None, "image/jpeg", None, "❌ ছবি ডাউনলোড করা যায়নি, আবার চেষ্টা করুন!"
        if len(raw) > 10 * 1024 * 1024:
            return None, "image/jpeg", None, "❌ ছবির সাইজ 10MB এর বেশি হতে পারবে না!"
        mime = "image/jpeg"
        if msg.document and msg.document.mime_type:
            mime = "image/jpeg" if msg.document.mime_type == "image/jpg" else msg.document.mime_type
        raw, mime = await asyncio.to_thread(_compress_cover_bytes_sync, raw, mime)
        tg_file_id = msg.photo.file_id if msg.photo else None
        return base64.b64encode(raw).decode("utf-8"), mime, tg_file_id, None
    except Exception as e:
        print("extract_image_from_message error:", e, flush=True)
        traceback.print_exc()
        return None, "image/jpeg", None, f"❌ ইমেজ প্রসেসিং এরর: {e}"

async def save_poster_to_mongo(target_db, poster_id, b64_data, mime="image/jpeg", live_url=None):
    if mime == "image/jpg": mime = "image/jpeg"
    ver = int(time.time())
    payload = {"data": b64_data, "mime": mime, "ver": ver, "created_at": datetime.utcnow().isoformat() + "Z"}
    dbs = await get_extra_dbs_async()
    async def _del_other(d):
        if d is not target_db:
            try: await d["posters"].delete_one({"_id": poster_id})
            except: pass
    if len(dbs) > 1:
        await asyncio.gather(*[_del_other(d) for d in dbs])
    try:
        await target_db["posters"].update_one({"_id": poster_id}, {"$set": payload}, upsert=True)
    except Exception as e:
        print("save_poster_to_mongo target_db error, falling back to main db:", e, flush=True)
        await get_db()
        await db["posters"].update_one({"_id": poster_id}, {"$set": payload}, upsert=True)
    poster_cache_del(poster_id)
    try:
        raw, _ = decode_b64_to_bytes(b64_data)
        if raw: poster_cache_put(poster_id, raw, mime, ver=str(ver))
    except: pass
    invalidate_home_cache()
    base = (live_url or get_live_web_url()).rstrip("/")
    return f"{base}/poster/{poster_id}?v={ver}"

def decode_b64_to_bytes(val):
    if not val: return None, "image/jpeg"
    mime = "image/jpeg"
    if isinstance(val, (bytes, bytearray)):
        return bytes(val), mime
    if isinstance(val, str) and val.startswith("data:image"):
        try:
            head, b64 = val.split(",", 1)
            m = re.search(r"data:(image/[^;]+);", head)
            if m: mime = "image/jpeg" if m.group(1) == "image/jpg" else m.group(1)
            return base64.b64decode(b64), mime
        except: return None, mime
    try: return base64.b64decode(val), mime
    except: return None, mime

def make_clean_placeholder_svg():
    svg = """<svg xmlns="http://www.w3.org/2000/svg" width="640" height="360" viewBox="0 0 640 360">
  <defs><linearGradient id="g" x1="0%" y1="0%" x2="100%" y2="100%"><stop offset="0%" stop-color="#141624"/><stop offset="100%" stop-color="#271b3d"/></linearGradient></defs>
  <rect width="640" height="360" fill="url(#g)"/>
</svg>"""
    return svg.encode("utf-8")

def _load_brand_font(size):
    for fp in (
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
        "/usr/share/fonts/truetype/freefont/FreeSansBold.ttf",
        "/usr/share/fonts/truetype/noto/NotoSans-Bold.ttf",
    ):
        if os.path.exists(fp):
            try: return ImageFont.truetype(fp, size)
            except: pass
    try: return ImageFont.load_default(size=size)
    except: return ImageFont.load_default()

def _compress_cover_bytes_sync(raw_bytes, mime="image/jpeg"):
    if not raw_bytes or not HAS_PIL:
        return raw_bytes, mime
    try:
        img = Image.open(io.BytesIO(raw_bytes)).convert("RGB")
        w, h = img.size
        if w > 1280:
            nh = max(1, int(h * (1280.0 / w)))
            img = img.resize((1280, nh), getattr(Image, "Resampling", Image).LANCZOS)
        elif len(raw_bytes) <= 180 * 1024 and mime == "image/jpeg":
            return raw_bytes, mime
        buf = io.BytesIO()
        img.save(buf, format="JPEG", quality=82, optimize=True)
        return buf.getvalue(), "image/jpeg"
    except:
        return raw_bytes, mime

def apply_brand_watermark_sync(raw_bytes, mime, brand_name):
    text = (brand_name or "").strip()
    if not raw_bytes or not text or not HAS_PIL:
        return _compress_cover_bytes_sync(raw_bytes, mime)
    try:
        img = Image.open(io.BytesIO(raw_bytes)).convert("RGBA")
        w, h = img.size
        if w < 60 or h < 40:
            return raw_bytes, mime
        if w > 1280:
            nh = max(1, int(h * (1280.0 / w)))
            img = img.resize((1280, nh), getattr(Image, "Resampling", Image).LANCZOS)
            w, h = img.size

        overlay = Image.new("RGBA", img.size, (0, 0, 0, 0))
        od = ImageDraw.Draw(overlay)
        margin_x = max(8, int(w * 0.022))
        margin_y = max(8, int(h * 0.032))
        font_size = max(14, int(h * 0.045))

        while font_size > 10:
            font = _load_brand_font(font_size)
            bbox = od.textbbox((0, 0), text, font=font)
            tw, th = bbox[2] - bbox[0], bbox[3] - bbox[1]
            pad_x = max(8, int(font_size * 0.65))
            dot_r = max(3, int(font_size * 0.22))
            gap = max(5, int(font_size * 0.42))
            box_w = pad_x + (dot_r * 2) + gap + tw + pad_x
            if box_w <= w - (margin_x * 2):
                break
            font_size -= 2

        pad_y = max(5, int(font_size * 0.42))
        box_h = pad_y + th + pad_y
        x1 = margin_x
        y2 = h - margin_y
        y1 = max(2, y2 - box_h)
        x2 = min(w - 2, x1 + box_w)
        rad = max(8, int(box_h * 0.45))

        od.rounded_rectangle([x1 - 2, y1 - 2, x2 + 2, y2 + 2], radius=rad + 2, fill=(124, 58, 237, 70))
        od.rounded_rectangle(
            [x1, y1, x2, y2],
            radius=rad,
            fill=(10, 12, 24, 212),
            outline=(255, 215, 0, 200),
            width=max(1, int(font_size * 0.08))
        )

        dot_cx = x1 + pad_x + dot_r
        dot_cy = (y1 + y2) // 2
        od.ellipse([dot_cx - dot_r - 2, dot_cy - dot_r - 2, dot_cx + dot_r + 2, dot_cy + dot_r + 2], fill=(255, 183, 3, 95))
        od.ellipse([dot_cx - dot_r, dot_cy - dot_r, dot_cx + dot_r, dot_cy + dot_r], fill=(255, 95, 45, 255))

        tx = dot_cx + dot_r + gap - bbox[0]
        ty = ((y1 + y2 - th) // 2) - bbox[1]
        od.text((tx, ty), text, font=font, fill=(255, 255, 255, 255))

        out = Image.alpha_composite(img, overlay).convert("RGB")
        buf = io.BytesIO()
        out.save(buf, format="JPEG", quality=82, optimize=True)
        return buf.getvalue(), "image/jpeg"
    except:
        return raw_bytes, mime

def get_poster_bytes_sync(file_doc):
    if not file_doc:
        return None, "image/jpeg"
    fid = str(file_doc.get("_id") or "")
    thumb = file_doc.get("thumb_url") or ""
    pid = thumb.split("/poster/", 1)[1].split("?")[0] if "/poster/" in thumb else fid
    if pid and pid != "default":
        req_v = thumb.split("?v=", 1)[1].split("&")[0] if "?v=" in thumb else ""
        if pid in POSTER_CACHE:
            c_item = POSTER_CACHE[pid]
            if not req_v or (len(c_item) > 2 and c_item[2] == req_v):
                return c_item[0], c_item[1]
        for d in get_extra_dbs_sync():
            try:
                pdoc = d["posters"].find_one({"_id": pid})
                if pdoc and pdoc.get("data"):
                    raw, mime = decode_b64_to_bytes(pdoc["data"])
                    if raw:
                        final_mime = pdoc.get("mime", mime)
                        poster_cache_put(pid, raw, final_mime, ver=str(pdoc.get("ver", "")))
                        return raw, final_mime
            except: pass
    if thumb.startswith("data:image"):
        raw, mime = decode_b64_to_bytes(thumb)
        if raw:
            return raw, mime
    if thumb.startswith("http") and "/poster/" not in thumb:
        try:
            r = get_tg_http().get(thumb, timeout=6)
            ct = r.headers.get("Content-Type", "image/jpeg").split(";")[0].strip()
            if r.status_code == 200 and r.content and ct.startswith("image/"):
                return r.content, ("image/jpeg" if ct == "image/jpg" else ct)
        except: pass
    if file_doc.get("tg_thumb_id") and BOT_TOKEN:
        try:
            raw = _bot_api_download_sync(file_doc["tg_thumb_id"])
            if raw:
                return raw, "image/jpeg"
        except: pass
    return None, "image/jpeg"

def _persist_branded_cover_sync(fid, brand_hash, cov_id):
    try:
        for d in get_extra_dbs_sync():
            res = d["files"].update_one({"_id": fid}, {"$set": {f"branded_covers.{brand_hash}": cov_id}})
            if res.matched_count > 0:
                break
        if str(fid) in FILE_DOC_CACHE:
            FILE_DOC_CACHE[str(fid)][0].setdefault("branded_covers", {})[brand_hash] = cov_id
    except:
        pass

def _persist_non_video_sync(fid, f_id_send):
    try:
        for d in get_extra_dbs_sync():
            res = d["files"].update_one({"_id": fid}, {"$addToSet": {"non_video_fids": f_id_send}})
            if res.matched_count > 0:
                break
        if str(fid) in FILE_DOC_CACHE:
            nv = FILE_DOC_CACHE[str(fid)][0].setdefault("non_video_fids", [])
            if f_id_send not in nv:
                nv.append(f_id_send)
    except:
        pass

def send_video_with_cover_sync(uid, f_id_send, cap_html, protect, file_doc, brand_name="", reply_markup_dict=None):
    if not BOT_TOKEN or not file_doc or f_id_send in NON_VIDEO_FILE_IDS:
        return None
    if f_id_send in (file_doc.get("non_video_fids") or []):
        NON_VIDEO_FILE_IDS.add(f_id_send)
        return None

    brand = (brand_name or "").strip()
    fid = str(file_doc.get("_id") or "")
    thumb_ver = str(file_doc.get("thumb_url") or file_doc.get("tg_thumb_id") or "")
    cache_key = (fid, brand, thumb_ver)
    brand_hash = hashlib.md5(f"{brand}|{thumb_ver}".encode()).hexdigest()[:12]
    sess = get_tg_http()

    def _post_json_cover(cover_id):
        payload = {
            "chat_id": uid,
            "video": f_id_send,
            "cover": cover_id,
            "caption": cap_html,
            "parse_mode": "HTML",
            "supports_streaming": True,
            "protect_content": bool(protect)
        }
        if reply_markup_dict:
            payload["reply_markup"] = reply_markup_dict
        r = sess.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendVideo", json=payload, timeout=10).json()
        if r.get("ok") and r.get("result", {}).get("message_id"):
            return r["result"]["message_id"], False
        desc = str(r.get("description", "")).lower()
        if r.get("error_code") == 400 and any(k in desc for k in ("document", "audio", "wrong", "type", "video")):
            if "cover" not in desc:
                NON_VIDEO_FILE_IDS.add(f_id_send)
                WEB_POOL.submit(_persist_non_video_sync, file_doc.get("_id"), f_id_send)
                return None, True
        return None, False

    def _post_multipart_cover(raw_b, mime_t):
        ext = "png" if mime_t == "image/png" else "jpg"
        data = {
            "chat_id": str(uid),
            "video": f_id_send,
            "cover": "attach://cover",
            "caption": cap_html,
            "parse_mode": "HTML",
            "supports_streaming": "true",
            "protect_content": "true" if protect else "false"
        }
        if reply_markup_dict:
            data["reply_markup"] = json.dumps(reply_markup_dict)
        files = {"cover": (f"cover.{ext}", raw_b, mime_t)}
        r = sess.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendVideo", data=data, files=files, timeout=12).json()
        if r.get("ok") and r.get("result", {}).get("message_id"):
            covers = r.get("result", {}).get("video", {}).get("cover")
            if isinstance(covers, list) and covers and covers[-1].get("file_id"):
                cov_id = covers[-1]["file_id"]
                if len(BRANDED_COVER_ID_CACHE) >= 500:
                    try: BRANDED_COVER_ID_CACHE.pop(next(iter(BRANDED_COVER_ID_CACHE)))
                    except: BRANDED_COVER_ID_CACHE.clear()
                BRANDED_COVER_ID_CACHE[cache_key] = cov_id
                WEB_POOL.submit(_persist_branded_cover_sync, file_doc.get("_id"), brand_hash, cov_id)
            return r["result"]["message_id"]
        desc = str(r.get("description", "")).lower()
        if r.get("error_code") == 400 and any(k in desc for k in ("document", "audio", "wrong", "type", "video")):
            if "cover" not in desc:
                NON_VIDEO_FILE_IDS.add(f_id_send)
                WEB_POOL.submit(_persist_non_video_sync, file_doc.get("_id"), f_id_send)
        return None

    cached_cov = BRANDED_COVER_ID_CACHE.get(cache_key) or (file_doc.get("branded_covers") or {}).get(brand_hash)
    if cached_cov:
        try:
            mid, is_non_vid = _post_json_cover(cached_cov)
            if mid or is_non_vid:
                if mid:
                    BRANDED_COVER_ID_CACHE[cache_key] = cached_cov
                return mid
            BRANDED_COVER_ID_CACHE.pop(cache_key, None)
        except:
            pass

    if brand and HAS_PIL:
        b_item = BRANDED_POSTER_CACHE.get(cache_key)
        if not b_item:
            raw_bytes, mime = get_poster_bytes_sync(file_doc)
            if raw_bytes:
                b_raw, b_mime = apply_brand_watermark_sync(raw_bytes, mime, brand)
                if len(BRANDED_POSTER_CACHE) >= 200:
                    try: BRANDED_POSTER_CACHE.pop(next(iter(BRANDED_POSTER_CACHE)))
                    except: BRANDED_POSTER_CACHE.clear()
                b_item = (b_raw, b_mime)
                BRANDED_POSTER_CACHE[cache_key] = b_item
        if b_item:
            try:
                return _post_multipart_cover(b_item[0], b_item[1])
            except:
                pass
        return None

    tg_cover = file_doc.get("tg_thumb_id")
    if tg_cover:
        try:
            mid, is_non_vid = _post_json_cover(tg_cover)
            if mid or is_non_vid:
                return mid
        except:
            pass

    raw_bytes, mime = get_poster_bytes_sync(file_doc)
    if raw_bytes:
        c_raw, c_mime = _compress_cover_bytes_sync(raw_bytes, mime)
        try:
            return _post_multipart_cover(c_raw, c_mime)
        except:
            pass
    return None

def send_document_fast_sync(uid, f_id_send, cap_html, protect, reply_markup_dict=None):
    if not BOT_TOKEN:
        return None
    try:
        payload = {
            "chat_id": uid,
            "document": f_id_send,
            "caption": cap_html,
            "parse_mode": "HTML",
            "protect_content": bool(protect)
        }
        if reply_markup_dict:
            payload["reply_markup"] = reply_markup_dict
        r = get_tg_http().post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendDocument",
            json=payload,
            timeout=10
        ).json()
        if r.get("ok") and r.get("result", {}).get("message_id"):
            return r["result"]["message_id"]
    except:
        pass
    return None

def get_tg_photo(thumb, tg_thumb_id=None, brand_name=""):
    brand = (brand_name or "").strip()
    if brand and HAS_PIL:
        raw_bytes, mime = None, "image/jpeg"
        if thumb and "/poster/" in thumb and not thumb.endswith("/poster/default"):
            pid = thumb.split("/poster/", 1)[1].split("?")[0]
            ck = (pid, brand, thumb)
            if ck in BRANDED_POSTER_CACHE:
                img = io.BytesIO(BRANDED_POSTER_CACHE[ck][0]); img.name = "thumb.jpg"; return img
            if pid in POSTER_CACHE:
                raw_bytes, mime = POSTER_CACHE[pid][0], POSTER_CACHE[pid][1]
            else:
                for d in get_extra_dbs_sync():
                    try:
                        pdoc = d["posters"].find_one({"_id": pid})
                        if pdoc and pdoc.get("data"):
                            r_b, m_b = decode_b64_to_bytes(pdoc["data"])
                            if r_b:
                                raw_bytes, mime = r_b, pdoc.get("mime", m_b)
                                poster_cache_put(pid, raw_bytes, mime, ver=str(pdoc.get("ver", "")))
                                break
                    except: pass
        elif thumb and thumb.startswith("data:image"):
            raw_bytes, mime = decode_b64_to_bytes(thumb)
        if not raw_bytes and tg_thumb_id and BOT_TOKEN:
            try: raw_bytes = _bot_api_download_sync(tg_thumb_id)
            except: pass
        if raw_bytes:
            b_raw, b_mime = apply_brand_watermark_sync(raw_bytes, mime, brand)
            img = io.BytesIO(b_raw); img.name = "thumb.jpg"; return img

    if tg_thumb_id:
        return tg_thumb_id
    if not thumb or thumb.endswith("/poster/default"):
        return None
    if "/poster/" in thumb:
        pid = thumb.split("/poster/", 1)[1].split("?")[0]
        if pid in POSTER_CACHE:
            img = io.BytesIO(POSTER_CACHE[pid][0]); img.name = "thumb.jpg"; return img
        for d in get_extra_dbs_sync():
            try:
                pdoc = d["posters"].find_one({"_id": pid})
                if pdoc and pdoc.get("data"):
                    raw, mime = decode_b64_to_bytes(pdoc["data"])
                    if raw:
                        poster_cache_put(pid, raw, pdoc.get("mime", mime), ver=str(pdoc.get("ver", "")))
                        img = io.BytesIO(raw); img.name = "thumb.jpg"; return img
            except: pass
        for d in get_extra_dbs_sync():
            try:
                fdoc = d["files"].find_one({"_id": pid})
                if fdoc and fdoc.get("thumb_url", "").startswith("data:image"):
                    raw, _ = decode_b64_to_bytes(fdoc["thumb_url"])
                    if raw: img = io.BytesIO(raw); img.name = "thumb.jpg"; return img
            except: pass
        return thumb if thumb.startswith("http") else f"{get_live_web_url()}{thumb}"
    if thumb.startswith("data:image"):
        raw, _ = decode_b64_to_bytes(thumb)
        if raw: img = io.BytesIO(raw); img.name = "thumb.jpg"; return img
        return None
    return thumb

def parse_chat_target(cid):
    s = str(cid or "").strip()
    if re.match(r"^-?\d+$", s):
        return int(s)
    return s

def parse_minutes_val(val):
    s = re.sub(r"(?:minutes?|mins?|m)$", "", str(val or "").strip(), flags=re.IGNORECASE).strip()
    v = float(s)
    return int(v) if v.is_integer() else v

async def schedule_channel_delete(chat_id, msg_id, delete_min):
    try:
        dmin = float(delete_min or 0)
    except:
        dmin = 0
    if dmin <= 0 or not msg_id:
        return
    await get_db()
    await db["pending_deletes"].insert_one({
        "chat_id": str(chat_id),
        "msg_id": int(msg_id),
        "delete_at": time.time() + (dmin * 60.0)
    })

async def send_post_to_chat(client, chat_id, file_doc, reply_markup, brand_name=""):
    cap = f"🔥 **New Trending Upload!**\n\n🎬 **{file_doc['title']}**"
    photo = await asyncio.to_thread(get_tg_photo, file_doc.get("thumb_url"), file_doc.get("tg_thumb_id"), brand_name)
    if photo:
        try:
            return await client.send_photo(chat_id, photo=photo, caption=cap, reply_markup=reply_markup)
        except Exception as e:
            print("send_photo fallback to send_message:", e, flush=True)
    return await client.send_message(chat_id, cap, reply_markup=reply_markup)

async def notify_new_post(client, file_doc, config):
    ch_id = config.get("autopost_channel")
    markup = InlineKeyboardMarkup([[InlineKeyboardButton("🍿 WATCH NOW", url=f"https://t.me/{BOT_USERNAME}?start=home")]])
    bname = config.get("brand_name", "")
    if ch_id:
        try:
            await send_post_to_chat(client, parse_chat_target(ch_id), file_doc, markup, brand_name=bname)
        except Exception as e:
            print(f"notify_new_post main channel error: {e}", flush=True)
    await get_db()
    async for ch in auto_channels_col.find():
        try:
            target = parse_chat_target(ch["chat_id"])
            msg = await send_post_to_chat(client, target, file_doc, markup, brand_name=bname)
            if msg and getattr(msg, "id", None) and float(ch.get("delete_min", 0) or 0) > 0:
                await schedule_channel_delete(target, msg.id, ch["delete_min"])
        except Exception as e:
            print(f"notify_new_post auto_channel ({ch.get('chat_id')}) error: {e}", flush=True)

# ==========================================
# 3. BACKGROUND TASKS (INCLUDING SCHEDULED UPCOMING AUTO-PUBLISH)
# ==========================================
async def background_tasks():
    last_av, last_ap, last_cp = time.time(), time.time(), time.time()
    while True:
        await asyncio.sleep(5)
        if not getattr(app, "is_connected", False):
            continue
        now = time.time()
        try:
            config = await get_config()
            live_url = get_live_web_url(config)
            bname = config.get("brand_name", "")

            async for upc in upcoming_col.find({"scheduled": True, "published": {"$ne": True}, "publish_at": {"$lte": now}}):
                try:
                    tdb = await pick_least_used_db_async()
                    new_id = upc.get("target_id") or ''.join(random.choices(string.ascii_letters + string.digits, k=8))
                    thumb_url = upc.get("thumb_url") or ""
                    if upc.get("poster_b64"):
                        thumb_url = await save_poster_to_mongo(tdb, new_id, upc["poster_b64"], upc.get("poster_mime", "image/jpeg"), live_url)
                    cats_list = [x for x in upc.get("categories", []) if x and x != "All"]
                    cat_str = ", ".join(cats_list) if cats_list else upc.get("category", "All")
                    f_doc = {
                        "_id": new_id,
                        "type": upc.get("content_type", "movie"),
                        "title": upc.get("title", ""),
                        "name": upc.get("name", upc.get("title", "")),
                        "year": upc.get("year", ""),
                        "category": cat_str,
                        "categories": cats_list or ([cat_str] if cat_str != "All" else ["All"]),
                        "language": upc.get("language", ""),
                        "is_premium": bool(upc.get("is_premium", False)),
                        "thumb_url": thumb_url,
                        "tg_thumb_id": upc.get("tg_thumb_id"),
                        "pinned": False,
                        "ratings": [],
                        "created_at": datetime.utcnow().isoformat() + "Z",
                        "views": 0,
                        "likes": [],
                        "comments": []
                    }
                    if f_doc["type"] == "series":
                        f_doc["file_id"] = None
                        f_doc["seasons"] = upc.get("seasons", [])
                    else:
                        qs = upc.get("qualities", [])
                        f_doc["qualities"] = qs
                        f_doc["file_id"] = qs[0]["file_id"] if qs else upc.get("file_id")
                    await tdb["files"].insert_one(f_doc)
                    await upcoming_col.delete_one({"_id": upc["_id"]})
                    invalidate_home_cache()
                    asyncio.create_task(notify_new_post(app, f_doc, config))
                    try:
                        await app.send_message(ADMIN_ID, f"🚀 **Scheduled Auto-Post Published!**\n🎬 **{f_doc['title']}** [`{new_id}`]\n🕒 সময়মতো সাইট ও চ্যানেলে অটো আপলোড হয়েছে!")
                    except: pass
                except Exception as ue:
                    print("Scheduled Upcoming Auto-Publish Error:", ue, flush=True)

            async for pd in db["pending_deletes"].find({"delete_at": {"$lte": now}}):
                try:
                    await app.delete_messages(parse_chat_target(pd["chat_id"]), int(pd["msg_id"]))
                    await db["pending_deletes"].delete_one({"_id": pd["_id"]})
                except FloodWait as fw:
                    await asyncio.sleep(fw.value)
                    break
                except Exception as de:
                    print(f"Auto Delete Error ({pd.get('chat_id')}): {de}", flush=True)
                    await db["pending_deletes"].delete_one({"_id": pd["_id"]})

            if config.get("autovid_time_min", 0) > 0 and config.get("autovid_msg_id") and (now - last_av) >= (config["autovid_time_min"] * 60):
                last_av = time.time()
                fc = config.get("autovid_chat_id", ADMIN_ID)
                async for u in users_col.find({}, {"_id": 1, "last_autovid_msg": 1}):
                    if u.get("last_autovid_msg"):
                        try: await app.delete_messages(u["_id"], u["last_autovid_msg"])
                        except: pass
                    try:
                        msg = await app.copy_message(u["_id"], fc, config["autovid_msg_id"])
                        await users_col.update_one({"_id": u["_id"]}, {"$set": {"last_autovid_msg": msg.id}})
                        await asyncio.sleep(0.05)
                    except: pass

            if config.get("autopost_time_hr", 0) > 0 and (now - last_ap) >= (config["autopost_time_hr"] * 3600):
                last_ap = time.time()
                af = await get_all_files_across_dbs(projection={"_id": 1, "title": 1, "thumb_url": 1, "tg_thumb_id": 1})
                if af:
                    idx = config.get("autopost_idx", 0) % len(af)
                    f = af[idx]
                    photo = await asyncio.to_thread(get_tg_photo, f.get("thumb_url"), f.get("tg_thumb_id"), bname)
                    async for u in users_col.find({}, {"_id": 1}):
                        try:
                            btn = InlineKeyboardMarkup([[InlineKeyboardButton("🍿 WATCH NOW", web_app=WebAppInfo(url=f"{live_url}/?uid={u['_id']}"))]])
                            if photo:
                                if hasattr(photo, "seek"): photo.seek(0)
                                await app.send_photo(u["_id"], photo=photo, caption=f"🔥 **New Video!**\n\nTitle: {f['title']}", reply_markup=btn)
                            else:
                                await app.send_message(u["_id"], f"🔥 **New Video!**\n\nTitle: {f['title']}", reply_markup=btn)
                            await asyncio.sleep(0.05)
                        except: pass
                    await config_col.update_one({"_id": "settings"}, {"$set": {"autopost_idx": idx + 1}})

            if config.get("autopost_channel") and config.get("autopost_minute", 0) > 0 and (now - last_cp) >= (config["autopost_minute"] * 60):
                af = await get_all_files_across_dbs(projection={"_id": 1, "title": 1, "thumb_url": 1, "tg_thumb_id": 1})
                if af:
                    ci = config.get("autopost_channel_idx", 0) % len(af)
                    f = af[ci]
                    try:
                        await send_post_to_chat(app, parse_chat_target(config["autopost_channel"]), f, InlineKeyboardMarkup([[InlineKeyboardButton("🍿 WATCH NOW", url=f"https://t.me/{BOT_USERNAME}?start=home")]]), brand_name=bname)
                        last_cp = now
                        await config_col.update_one({"_id": "settings"}, {"$set": {"autopost_channel_idx": ci + 1}})
                    except Exception as e:
                        print(f"Main autopost error: {e}", flush=True)

            cached_af = None
            async for ch in auto_channels_col.find():
                c_id = ch.get("chat_id")
                try:
                    c_int = float(ch.get("interval", 0) or 0)
                except:
                    c_int = 0
                if not c_id or c_int <= 0:
                    continue

                next_post = ch.get("next_post_time")
                if next_post is None:
                    last_pt = float(ch.get("last_post_time", 0) or 0)
                    next_post = (last_pt + (c_int * 60.0)) if last_pt > 0 else 0

                if now < next_post:
                    continue

                if cached_af is None:
                    cached_af = await get_all_files_across_dbs(projection={"_id": 1, "title": 1, "thumb_url": 1, "tg_thumb_id": 1})
                if not cached_af:
                    continue

                ci = int(ch.get("post_idx", 0) or 0) % len(cached_af)
                f = cached_af[ci]
                target = parse_chat_target(c_id)
                try:
                    msg = await send_post_to_chat(
                        app, target, f,
                        InlineKeyboardMarkup([[InlineKeyboardButton("🍿 WATCH NOW", url=f"https://t.me/{BOT_USERNAME}?start=home")]]),
                        brand_name=bname
                    )
                    next_t = now + (c_int * 60.0)
                    await auto_channels_col.update_one(
                        {"_id": ch["_id"]},
                        {"$set": {"last_post_time": now, "next_post_time": next_t, "post_idx": ci + 1}}
                    )
                    d_min = float(ch.get("delete_min", 0) or 0)
                    if d_min > 0 and msg and getattr(msg, "id", None):
                        await schedule_channel_delete(target, msg.id, d_min)
                except FloodWait as fw:
                    await asyncio.sleep(fw.value)
                except Exception as e:
                    print(f"AutoChannel Post Error ({c_id}): {e}", flush=True)
        except Exception as e:
            print("BG Task Error:", e, flush=True)

# ==========================================
# 4. HELPER BUILDERS & STREAM LINK GENERATOR (LOG CHANNEL + 10 PLAYERS)
# ==========================================
QUALITIES = ["360p", "480p", "720p", "1080p", "4K", "HDRip"]

def clean_season_no(val):
    s = str(val or "1").strip()
    s = re.sub(r"^(?:season|s)\s*[-_:]?\s*", "", s, flags=re.IGNORECASE).strip()
    return s or "1"

def clean_ep_no(val):
    s = str(val or "1").strip()
    s = re.sub(r"^(?:episode|ep|e)\s*[-_:]?\s*", "", s, flags=re.IGNORECASE).strip()
    return s or "1"

def natural_sort_key(val):
    s = str(val or "").strip()
    m = re.search(r"\d+", s)
    if m:
        return (0, int(m.group(0)), s.lower())
    return (1, 0, s.lower())

async def get_categories_list():
    await get_db(); return [c["name"] for c in await cats_col.find().to_list(100)]

async def get_languages_list():
    await get_db(); return [l["name"] for l in await langs_col.find().to_list(100)]

def parse_name_year(raw_text, cmd_prefix):
    txt = raw_text.strip()
    if cmd_prefix:
        mc = re.match(rf"^{re.escape(cmd_prefix)}(?:@\w+)?(?:\s+(.*))?$", txt, re.IGNORECASE | re.DOTALL)
        if mc: txt = (mc.group(1) or "").strip()
    if txt.upper().startswith("NAME YEAR "): txt = txt[10:].strip()
    elif txt.upper().startswith("NAME "): txt = txt[5:].strip()
    if not txt: return "", ""
    m = re.match(r"^(.*?)\s+(\d{4})$", txt)
    return (m.group(1).strip(), m.group(2).strip()) if m else (txt, "")

async def get_multi_cat_markup(tog_prefix, all_cb, clr_cb, done_cb, selected_cats, back_cb=None, done_label="✅ Done / Next ➡️"):
    cats = await get_categories_list()
    sel_set = set(selected_cats or [])
    btns, row = [], []
    for i, cn in enumerate(cats):
        mark = "✅" if cn in sel_set else "📂"
        row.append(InlineKeyboardButton(f"{mark} {cn}", callback_data=f"{tog_prefix}_{i}"))
        if len(row) == 2: btns.append(row); row = []
    if row: btns.append(row)
    if cats:
        btns.append([
            InlineKeyboardButton("☑️ Select All", callback_data=all_cb),
            InlineKeyboardButton("🗑 Clear All", callback_data=clr_cb)
        ])
    btns.append([InlineKeyboardButton(done_label, callback_data=done_cb)])
    if back_cb:
        btns.append([InlineKeyboardButton("⬅️ Back", callback_data=back_cb)])
    return InlineKeyboardMarkup(btns), cats

async def get_lang_markup(prefix, skip_cb, back_cb=None):
    langs = await get_languages_list(); btns, row = [], []
    for i, ln in enumerate(langs):
        row.append(InlineKeyboardButton(f"🌐 {ln}", callback_data=f"{prefix}_{i}"))
        if len(row) == 2: btns.append(row); row = []
    if row: btns.append(row)
    btns.append([InlineKeyboardButton("⏭ Skip Language", callback_data=skip_cb)])
    if back_cb: btns.append([InlineKeyboardButton("⬅️ Back", callback_data=back_cb)])
    return InlineKeyboardMarkup(btns), langs

def get_quality_markup(prefix, skip_cb, finish_label="⏭ Skip / Finish", back_cb=None):
    btns, row = [], []
    for q in QUALITIES:
        row.append(InlineKeyboardButton(f"🎬 {q}", callback_data=f"{prefix}_{q}"))
        if len(row) == 3: btns.append(row); row = []
    if row: btns.append(row)
    btns.append([InlineKeyboardButton("➕ Custom Quality", callback_data=f"{prefix}_custom")])
    if skip_cb and finish_label:
        btns.append([InlineKeyboardButton(finish_label, callback_data=skip_cb)])
    if back_cb: btns.append([InlineKeyboardButton("⬅️ Back", callback_data=back_cb)])
    return InlineKeyboardMarkup(btns)

def get_quality_lang_markup(prefix, skip_cb, finish_label="⏭ Skip / Finish", back_cb=None, langs=None, cur_lang="", lang_prefix=None, extra_rows=None):
    btns = []
    if langs and lang_prefix:
        row = []
        for i, ln in enumerate(langs):
            chk = "✅ " if cur_lang == ln else ""
            row.append(InlineKeyboardButton(f"🌐 {chk}{ln}", callback_data=f"{lang_prefix}_{i}"))
            if len(row) == 2: btns.append(row); row = []
        if row: btns.append(row)
        dchk = "✅ " if not cur_lang else ""
        btns.append([InlineKeyboardButton(f"🌐 {dchk}Default / No Tag", callback_data=f"{lang_prefix}_none")])
    row = []
    for q in QUALITIES:
        row.append(InlineKeyboardButton(f"🎬 {q}", callback_data=f"{prefix}_{q}"))
        if len(row) == 3: btns.append(row); row = []
    if row: btns.append(row)
    btns.append([InlineKeyboardButton("➕ Custom Quality", callback_data=f"{prefix}_custom")])
    if extra_rows:
        btns.extend(extra_rows)
    if skip_cb and finish_label:
        btns.append([InlineKeyboardButton(finish_label, callback_data=skip_cb)])
    if back_cb:
        btns.append([InlineKeyboardButton("⬅️ Back", callback_data=back_cb)])
    return InlineKeyboardMarkup(btns)

def is_in_step(step_name):
    return filters.create(lambda _, __, m: admin_steps.get(m.from_user.id, {}).get("step") == step_name)

async def send_initial_loading_msg(client, uid, total_sec=10):
    if total_sec <= 0:
        return None
    try:
        try:
            await client.send_chat_action(uid, enums.ChatAction.UPLOAD_VIDEO)
        except:
            pass
        return await client.send_message(
            uid,
            f"⏳ **লাইভ লোডিং হচ্ছে... `{total_sec}s`**\n"
            "`[▓░░░░░░░░░] 10%`\n"
            "🚀 অনুগ্রহ করে অপেক্ষা করুন, ফাইল পাঠানো হচ্ছে..."
        )
    except:
        return None

async def _live_loading_countdown(client, uid, load_msg, done_event, total_sec=10):
    if not load_msg or total_sec <= 0:
        return
    spins = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"]
    try:
        for sec in range(total_sec - 1, 0, -1):
            try:
                await asyncio.wait_for(done_event.wait(), timeout=1.0)
                return
            except asyncio.TimeoutError:
                pass
            if done_event.is_set():
                return
            elapsed = total_sec - sec
            pct = max(10, min(99, int((elapsed / total_sec) * 100)))
            filled = max(1, min(10, round((elapsed / total_sec) * 10)))
            bar = ("▓" * filled) + ("░" * (10 - filled))
            sp = spins[elapsed % len(spins)]
            if sec % 3 == 0:
                try: await client.send_chat_action(uid, enums.ChatAction.UPLOAD_VIDEO)
                except: pass
            try:
                await load_msg.edit_text(
                    f"{sp} **লাইভ লোডিং হচ্ছে... `{sec}s`**\n"
                    f"`[{bar}] {pct}%`\n"
                    f"🚀 অনুগ্রহ করে অপেক্ষা করুন, ফাইল পাঠানো হচ্ছে..."
                )
            except FloodWait as fw:
                await asyncio.sleep(fw.value)
            except Exception:
                pass
        if not done_event.is_set():
            try:
                await asyncio.wait_for(done_event.wait(), timeout=1.0)
            except asyncio.TimeoutError:
                pass
    except asyncio.CancelledError:
        return

async def _finish_loading_msg(client, uid, load_msg, countdown_task, done_event, ok=True, err_txt="❌ ফাইল পাওয়া যায়নি!"):
    done_event.set()
    if countdown_task and not countdown_task.done():
        countdown_task.cancel()
        try: await countdown_task
        except asyncio.CancelledError: pass
        except: pass
    if not load_msg:
        return
    try:
        if ok:
            await load_msg.edit_text("✅ **ফাইল পাঠানো হয়েছে!** `[▓▓▓▓▓▓▓▓▓▓] 100%`")
            asyncio.create_task(delete_msg_later(client, uid, load_msg.id, 2))
        else:
            await load_msg.edit_text(err_txt)
    except:
        pass

def get_file_protect_flag(config, file_doc=None):
    is_adult = is_doc_adult(file_doc) if file_doc else False
    if is_adult:
        if "frotect_adult" in config:
            return bool(config["frotect_adult"])
        return bool(config.get("frotect", False))
    if "frotect_media" in config:
        return bool(config["frotect_media"])
    return bool(config.get("frotect", False))

async def ensure_stream_link_for_file(client, f_id_send, title, config):
    log_ch = config.get("log_channel")
    if not log_ch or not f_id_send:
        return None
    await get_db()
    target_chat = str(parse_chat_target(log_ch))
    cached = STREAM_LINK_CACHE.get(f_id_send)
    if cached and str(cached.get("log_chat_id")) == target_chat and cached.get("log_msg_id"):
        return cached["_id"]

    lock = STREAM_GEN_LOCKS.setdefault(f_id_send, asyncio.Lock())
    async with lock:
        cached = STREAM_LINK_CACHE.get(f_id_send)
        if cached and str(cached.get("log_chat_id")) == target_chat and cached.get("log_msg_id"):
            return cached["_id"]

        existing = await stream_links_col.find_one({"file_id": f_id_send})
        if existing and str(existing.get("log_chat_id")) == target_chat and existing.get("log_msg_id"):
            STREAM_LINK_CACHE[f_id_send] = existing
            return existing["_id"]

        try:
            log_msg = await client.send_cached_media(
                chat_id=parse_chat_target(log_ch),
                file_id=f_id_send,
                caption=f"🎬 **{title}**\n🆔 `{f_id_send[:24]}`"
            )
            media = log_msg.video or log_msg.document or log_msg.audio or log_msg.animation
            f_size = int(getattr(media, "file_size", 0) or 0)
            m_type = getattr(media, "mime_type", None) or "video/mp4"
            f_name = getattr(media, "file_name", None) or f"{re.sub(r'[^A-Za-z0-9._-]+', '_', str(title or 'video'))[:40]}.mp4"
            f_uniq = getattr(media, "file_unique_id", "") or ""
            code = existing["_id"] if existing else ''.join(random.choices(string.ascii_letters + string.digits, k=10))
            doc = {
                "_id": code,
                "file_id": f_id_send,
                "file_unique_id": f_uniq,
                "log_chat_id": target_chat,
                "log_msg_id": int(log_msg.id),
                "title": str(title or "Video"),
                "file_name": f_name,
                "file_size": f_size,
                "mime_type": m_type,
                "created_at": datetime.utcnow().isoformat() + "Z"
            }
            await stream_links_col.update_one({"file_id": f_id_send}, {"$set": doc}, upsert=True)
            if len(STREAM_LINK_CACHE) >= 3000:
                STREAM_LINK_CACHE.clear()
            STREAM_LINK_CACHE[f_id_send] = doc
            return code
        except Exception as e:
            print(f"Log Channel Stream Link Error ({log_ch}): {e}", flush=True)
            return existing["_id"] if existing else None

def build_stream_players_markup(stream_code, live_url):
    if not stream_code:
        return None, None
    base = (live_url or get_live_web_url()).rstrip("/")
    rows = [
        [("🎬 VLC Player", f"{base}/play/vlc/{stream_code}"), ("📱 MX Player", f"{base}/play/mx/{stream_code}")],
        [("▶️ PlayIt", f"{base}/play/playit/{stream_code}"), ("🖼️ Google Photos", f"{base}/play/gphotos/{stream_code}")],
        [("🎥 KMPlayer", f"{base}/play/kmplayer/{stream_code}"), ("🌟 Nova Player", f"{base}/play/nova/{stream_code}")],
        [("⚡ SPlayer", f"{base}/play/splayer/{stream_code}"), ("🎞️ XPlayer", f"{base}/play/xplayer/{stream_code}")],
        [("🎧 nPlayer", f"{base}/play/nplayer/{stream_code}"), ("📺 Kodi / Web HD", f"{base}/watch/{stream_code}")]
    ]
    pyro_kb = InlineKeyboardMarkup([[InlineKeyboardButton(lbl, url=u) for lbl, u in r] for r in rows])
    api_dict = {"inline_keyboard": [[{"text": lbl, "url": u} for lbl, u in r] for r in rows]}
    return pyro_kb, api_dict

async def deliver_cached_file(client, uid, f_id_send, title, config, file_doc=None):
    try:
        dt = config.get("auto_del_time", 0)
        cap = f"🎬 **{title}**"
        cap_html = f"🎬 <b>{html.escape(str(title))}</b>"
        if dt > 0:
            mn, sc = divmod(dt, 60)
            del_str = f"{mn} মিনিট {sc} সেকেন্ড" if mn > 0 else f"{sc} সেকেন্ড"
            warn_txt = config.get("autodel_text") or ""
            cap += f"\n\n⏳ **ভিডিওটি {del_str} পর অটো ডিলিট হয়ে যাবে!**"
            cap_html += f"\n\n⏳ <b>ভিডিওটি {del_str} পর অটো ডিলিট হয়ে যাবে!</b>"
            if warn_txt:
                cap += f"\n⚠️ {warn_txt}"
                cap_html += f"\n⚠️ {html.escape(str(warn_txt))}"

        live_url = get_live_web_url(config)
        stream_code = await ensure_stream_link_for_file(client, f_id_send, title, config)
        pyro_markup, api_markup = build_stream_players_markup(stream_code, live_url)
        if stream_code:
            cap += "\n\n📡 **নিচের যেকোনো হাই-কোয়ালিটি প্লেয়ারে সরাসরি স্ট্রিম করুন:**"
            cap_html += "\n\n📡 <b>নিচের যেকোনো হাই-কোয়ালিটি প্লেয়ারে সরাসরি স্ট্রিম করুন:</b>"

        protect = get_file_protect_flag(config, file_doc)
        sent_msg_id = None
        is_non_vid = (f_id_send in NON_VIDEO_FILE_IDS) or (file_doc and f_id_send in (file_doc.get("non_video_fids") or []))

        if file_doc and BOT_TOKEN and not is_non_vid:
            sent_msg_id = await asyncio.to_thread(
                send_video_with_cover_sync, uid, f_id_send, cap_html, protect, file_doc, config.get("brand_name", ""), api_markup
            )
            is_non_vid = (f_id_send in NON_VIDEO_FILE_IDS)

        if not sent_msg_id and is_non_vid and BOT_TOKEN:
            sent_msg_id = await asyncio.to_thread(
                send_document_fast_sync, uid, f_id_send, cap_html, protect, api_markup
            )

        if not sent_msg_id:
            sm = await client.send_cached_media(
                chat_id=uid,
                file_id=f_id_send,
                caption=cap,
                protect_content=protect,
                reply_markup=pyro_markup
            )
            sent_msg_id = sm.id

        if dt > 0 and sent_msg_id:
            asyncio.create_task(delete_msg_later(client, uid, sent_msg_id, dt))
        return True
    except Exception as e:
        await client.send_message(uid, f"❌ ফাইল পাঠাতে সমস্যা হয়েছে! {e}")
        return False
        # ==========================================
# 5. BOT COMMANDS (START + STATS + UPTIME + LOG + POPANDER + TUTORIALS)
# ==========================================
@app.on_message(filters.command("cancel", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_cancel(c, m): admin_steps.pop(m.from_user.id, None); await m.reply("✅ প্রসেস বাতিল করা হয়েছে!")

@app.on_message(filters.command("myid", case_sensitive=False) & unique_msg)
async def cmd_myid(c, m): await m.reply(f"✅ বট কাজ করছে!\n🆔 আইডি: `{m.from_user.id}`")

@app.on_message(filters.command("uptime", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_uptime(c, m):
    up_sec = int(time.time() - SERVER_START_TS)
    d, r = divmod(up_sec, 86400); h, r = divmod(r, 3600); mn, sc = divmod(r, 60)
    last_ago = int(time.time() - UPTIME_STATS["last_ts"]) if UPTIME_STATS["last_ts"] else 0
    await m.reply(
        f"🤖 **30s Auto Uptime Robot Status:**\n\n"
        f"🟢 Status: **{UPTIME_STATS['last_status']}**\n"
        f"⏱ Server Uptime: `{d}d {h}h {mn}m {sc}s`\n"
        f"📡 Total 30s Pings: `{UPTIME_STATS['pings']}` (✅ `{UPTIME_STATS['ok']}` | ⚠️ `{UPTIME_STATS['fail']}`)\n"
        f"⚡ Last Ping: `{last_ago}s ago` (`{UPTIME_STATS['last_ms']} ms`)\n"
        f"🌐 Monitor URL: `{get_live_web_url()}/ping`"
    )

@app.on_message(filters.command("cmd", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_list(c, m):
    part1 = """🛠 **সকল কমান্ড ও ব্যবহারের উদাহরণ (পর্ব ১/২):**
💡 _কমান্ডে ক্লিক করলে সরাসরি বটে রান হবে, আর কোড বক্সে ক্লিক করলে কপি হবে!_

🎬 **Movies, Series, Stream Log Channel, Scheduled Upcoming & Brand:**
• /log — স্ট্রিমিংয়ের জন্য লগ চ্যানেল সেট (VLC/MX/PlayIt/Web HD)
  কপি: `/log -100123456789` | রিমুভ: `/dellog`
• /movies — নতুন মুভি এড (আনলিমিটেড ক্যাটাগরি + ডুপ্লিকেট চেক)
  কপি: `/movies NAME RRR 2024`
• /editemovies — মুভি এডিট (কপি: `/editemovies RRR`)
• /deletedmovies — মুভি ডিলিট লিস্ট
• /addseries — নতুন ওয়েব সিরিজ এড (আনলিমিটেড ক্যাটাগরি + ডুপ্লিকেট চেক)
  কপি: `/addseries Bachelor Point 2026`
• /editeseries — সিরিজ এডিট (কপি: `/editeseries Bachelor Point`)
• /deleteseries — সিরিজ ডিলিট লিস্ট
• /addupcoming — আপকামিং শিডিউল বা **ডেট অনুযায়ী অটো-পোস্ট মুভি/সিরিজ** এড
  কপি: `/addupcoming` অথবা `/addupcoming Pushpa 3 | আজ রাত ৮টা`
• /delupcoming — আপকামিং ডিলিট
• /frotect — মুভি ও সিরিজ ফরোয়ার্ড প্রোটেক্ট (`on`/`off`)
  কপি: `/frotect on` (অথবা `/frotectmedia on`)
• /frotectadult — ১৮+ অ্যাডাল্ট ফরোয়ার্ড প্রোটেক্ট (`on`/`off`)
  কপি: `/frotectadult on`
• /setcategory — নতুন ক্যাটাগরি এড (কপি: `/setcategory 18+` অথবা `/setcategory Bangla`)
• /deletecategory — ক্যাটাগরি ডিলিট
• /loadtime — ফাইল দেওয়ার আগে লাইভ লোডিং সময় সেট
  কপি: `/loadtime 15` (অথবা `/loadtime 15 wait`)
• /blar — ১৮+ পোস্টার ট্যাপ করে দেখার পর কত সেকেন্ডে অটো ব্লার হবে
  কপি: `/blar 20s` (বন্ধ করতে `/blar 0`)
• /brand — সব পোস্টারের নিচে বাম কোনায় ব্র্যান্ড নাম সেট
  কপি: `/brand Flixbix4u` | রিমুভ: `/delbrand`
• /setlanguage — ভাষা এড (কপি: `/setlanguage Bangla`) | /deletelanguage
• /setrecgroup — Recommendation গ্রুপ (কপি: `/setrecgroup https://t.me/my_group`) | /delrecgroup
• /search — মুভি/সিরিজ সার্চ (কপি: `/search Pushpa`)
• /uptime — ৩০ সেকেন্ডের অটো আপটাইম রোবট স্ট্যাটাস
• /cancel — চলমান প্রসেস বাতিল"""

    part2 = """🛠 **সকল কমান্ড ও ব্যবহারের উদাহরণ (পর্ব ২/২):**

⏰ **Profile Timer Coin (Popunder + Multi Banner Ads):**
• /popander — আনলিমিটেড Popunder / Banner Ad কোড বা লিংক এড
  কপি: `/popander` (তারপর `<script>...</script>` বা লিংক দিন) | ডিলিট: `/delpopander`
• /poptime — কত মিনিট পর কয়েন পাবে সেট (কপি: `/poptime 2`)
• /popcoine — টাইমার শেষ হলে কত কয়েন পাবে সেট (কপি: `/popcoine 50`)
• /setstop — কত সেকেন্ড পরপর টাইমার দাঁড়িয়ে যাবে (কপি: `/setstop 30`)

💰 **Ad Browser, Strict Ad, Wait Time, Monetag, Steps, Redeem & Telegram Tasks:**
• /brouser — ডাইরেক্ট লিংক অ্যাড কোথায় চালু হবে সিলেক্ট (Chrome Tab / Default Browser / Personal Browser)
• /strictad — অ্যাড শেষ না করে ব্যাক দিলে কিছু পাবে না (`on` / `off`)
  কপি: `/strictad on`
• /regwait — রেগুলার ডাইরেক্ট অ্যাডের সময় (কপি: `/regwait 10` বা `/regwait 5-15`)
• /prparadd — প্রিমিয়াম ডাইরেক্ট অ্যাডের সময় (কপি: `/prparadd 10`)
• /taskwait — স্পিন ও টাস্ক ডাইরেক্ট অ্যাডের সময় (কপি: `/taskwait 10`)
• /monetagwait — Monetag অ্যাডের ন্যূনতম দেখার সময় (কপি: `/monetagwait 4`)
• /addzoonid — Monetag Zone ID এড (কপি: `/addzoonid 12242829`) | /deletezoonid
• /addlink — Adsterra / Direct Link এড (কপি: `/addlink https://example.com`) | /delink
• /prstep (কপি: `/prstep 2`) | /regstep (কপি: `/regstep 2`) | /taskstep (কপি: `/taskstep 2`)
• /tgtask — টেলিগ্রাম চ্যানেল/গ্রুপ জয়েন টাস্ক (কপি: `/tgtask -100123456789 50`) | /deltgtask
• /addtask — কাস্টম টাস্ক (কপি: `/addtask Join | https://t.me/ch | 50`)
• /addzonetask (কপি: `/addzonetask Monetag | 12242829 | 30`) | /addlinktask | /deltask
• /addredeem (কপি: `/addredeem 1day 10 VIP10`) | /allred (কপি: `/allred 100 10-50`)
• /Premiumuserlist | /deletepremium | /addrdiem

⚙️ **Tutorials (Unlimited + Multi-Language), Site & Channels:**
• /addtutorial — ভাষা অনুযায়ী আনলিমিটেড টিউটোরিয়াল এড (ভিডিওতে রিপ্লাই)
  কপি: `/addtutorial Bangla | ডাউনলোডের নিয়ম`
• /deltutorial — টিউটোরিয়াল ডিলিট | /tutorial — টেলিগ্রামে টিউটোরিয়াল দেখা
• /settutorial — ডিফল্ট টিউটোরিয়াল ভিডিও সেট (ভিডিওতে রিপ্লাই)
• /stats | /name (কপি: `/name Moviee Link`) | /setnotice | /logo | /addtex | /deltex
• /setpremcoin (কপি: `/setpremcoin 50`) | /relocktime (কপি: `/relocktime 30`) | /delrelocktime | /lockall
• /spincoin (কপি: `/spincoin 10-50`) | /spinlimit 5 | /taskcoin 20 | /tasklimit 5
• /refbonous 20 | /refbonousoff | /usd 100 5 | /bdt 100 50 | /addcred 500 = 7 d | /delcred
• /addcnl | /delcnl | /vercnl | /delvrcnl | /autochannel | /delautochannel
• /brodcast | /cnlbdcst | /autodel | /addadmin | /mongo | /delmongo | /mongostats | /addfile | /delfile | /delall | /vidtitel | /deltitel | /auto | /auto2 | /promot | /delpromot"""

    kb1 = InlineKeyboardMarkup([
        [InlineKeyboardButton("📡 /log", callback_data="cmdrun_log"), InlineKeyboardButton("⏰ /popander", callback_data="cmdrun_popander")],
        [InlineKeyboardButton("🎬 /movies", callback_data="cmdrun_movies"), InlineKeyboardButton("📺 /addseries", callback_data="cmdrun_addseries")],
        [InlineKeyboardButton("✏️ /editemovies", callback_data="cmdrun_editemovies"), InlineKeyboardButton("✏️ /editeseries", callback_data="cmdrun_editeseries")],
        [InlineKeyboardButton("📂 /setcategory", callback_data="cmdrun_setcategory"), InlineKeyboardButton("📅 /addupcoming", callback_data="cmdrun_addupcoming")]
    ])
    kb2 = InlineKeyboardMarkup([
        [InlineKeyboardButton("📊 /stats", callback_data="cmdrun_stats"), InlineKeyboardButton("🤖 /uptime", callback_data="cmdrun_uptime")],
        [InlineKeyboardButton("🌐 /brouser", callback_data="cmdrun_brouser"), InlineKeyboardButton("🆔 /addzoonid", callback_data="cmdrun_addzoonid")],
        [InlineKeyboardButton("💎 /Premiumuserlist", callback_data="cmdrun_premiumuserlist"), InlineKeyboardButton("❌ /cancel", callback_data="cmdrun_cancel")]
    ])
    await m.reply(part1, reply_markup=kb1)
    await m.reply(part2, reply_markup=kb2)

@app.on_callback_query(filters.regex(r"^cmdrun_") & filters.user(ADMIN_ID) & unique_cb)
async def cmdrun_cb(c, q):
    act = q.data.split("_", 1)[1]
    await q.answer()
    class FakeCmdMsg:
        def __init__(self, u, txt):
            self.from_user = u; self.text = txt; self.chat = q.message.chat; self.reply_to_message = None
        async def reply(self, *a, **k): return await c.send_message(q.from_user.id, *a, **k)
    fm = FakeCmdMsg(q.from_user, f"/{act}")
    dispatch = {
        "log": cmd_log, "popander": cmd_popander,
        "movies": cmd_movies, "addseries": cmd_addseries, "editemovies": cmd_edit_movies,
        "editeseries": cmd_edit_series, "setcategory": cmd_setcategory, "setlanguage": cmd_setlanguage,
        "addupcoming": cmd_addupcoming, "brouser": cmd_brouser, "addzoonid": cmd_addzoonid, "stats": cmd_stats,
        "uptime": cmd_uptime, "premiumuserlist": cmd_premiumuserlist, "mongostats": cmd_legacy_router, "cancel": cmd_cancel
    }
    fn = dispatch.get(act)
    if fn: await fn(c, fm)

def _ad_browser_label(mode):
    return {
        "chrome": "🌐 Chrome Tab (Google Chrome)",
        "default": "📱 Default Browser (Telegram/System)",
        "inapp": "🔒 Personal Browser (WebApp Frame)"
    }.get(mode, "🔒 Personal Browser (WebApp Frame)")

async def show_ad_browser_menu(mq, mode, edit=False):
    btns = [
        [InlineKeyboardButton(f"{'✅ ' if mode == 'chrome' else ''}🌐 Chrome Tab (Play Store + All Ads)", callback_data="setadbr_chrome")],
        [InlineKeyboardButton(f"{'✅ ' if mode == 'default' else ''}📱 Default Browser (Telegram / System)", callback_data="setadbr_default")],
        [InlineKeyboardButton(f"{'✅ ' if mode == 'inapp' else ''}🔒 Personal Browser (WebApp Frame)", callback_data="setadbr_inapp")]
    ]
    txt = (
        f"🌐 **Ad Browser Selection (অ্যাড কোথায় চালু হবে):**\n\n"
        f"📌 বর্তমান মোড: **{_ad_browser_label(mode)}**\n\n"
        f"• **Chrome Tab:** সরাসরি Google Chrome ট্যাবে অ্যাড খুলবে (Play Store সহ সব অ্যাড দেখাবে)\n"
        f"• **Default Browser:** টেলিগ্রাম / ফোনের ডিফল্ট ব্রাউজারে অ্যাড খুলবে\n"
        f"• **Personal Browser:** মিনি অ্যাপের ভেতরে পার্সোনাল ফ্রেমে অ্যাড খুলবে (লিংকসহ)\n\n"
        f"👇 যেকোনো একটি সিলেক্ট করুন:"
    )
    if edit:
        await mq.edit_text(txt, reply_markup=InlineKeyboardMarkup(btns))
    else:
        await mq.reply(txt, reply_markup=InlineKeyboardMarkup(btns))

@app.on_message(filters.command(["brouser", "browser", "adbrowser"], case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_brouser(c, m):
    await get_db()
    parts = m.text.split(None, 1)
    if len(parts) > 1:
        arg = parts[1].strip().lower()
        mode_map = {"chrome": "chrome", "default": "default", "inapp": "inapp", "personal": "inapp", "on": "inapp", "off": "chrome"}
        if arg in mode_map:
            mode = mode_map[arg]
            await config_col.update_one({"_id": "settings"}, {"$set": {"ad_browser": mode}}, upsert=True)
            invalidate_home_cache()
            return await show_ad_browser_menu(m, mode, edit=False)
    conf = await get_config()
    await show_ad_browser_menu(m, conf.get("ad_browser", "inapp"), edit=False)

@app.on_callback_query(filters.regex(r"^setadbr_") & filters.user(ADMIN_ID) & unique_cb)
async def setadbr_cb(c, q):
    mode = q.data.split("_", 1)[1]
    await get_db()
    await config_col.update_one({"_id": "settings"}, {"$set": {"ad_browser": mode}}, upsert=True)
    invalidate_home_cache()
    await q.answer(f"✅ {_ad_browser_label(mode)} সেট হয়েছে!", show_alert=True)
    await show_ad_browser_menu(q.message, mode, edit=True)

@app.on_message(filters.command("stats", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_stats(c, m):
    try:
        await get_db(); conf = await get_config(); live_url = get_live_web_url(conf)
        tu = await users_col.count_documents({})
        pu = await users_col.count_documents({"premium_until": {"$gt": datetime.now()}})
        pop_cnt = await pop_ads_col.count_documents({})
        strm_cnt = await stream_links_col.count_documents({})
        dbs = await get_extra_dbs_async(); tf = 0
        for d in dbs:
            try: tf += await d["files"].count_documents({})
            except: pass
        pm = conf.get("frotect_media", conf.get("frotect", False))
        pa = conf.get("frotect_adult", conf.get("frotect", False))
        await m.reply(
            f"📊 **Bot Statistics:**\n\n"
            f"👥 Total Users: `{tu}`\n🎬 Total Movies/Series: `{tf}`\n"
            f"💎 Premium Users: `{pu}`\n👤 Regular Users: `{max(0, tu - pu)}`\n"
            f"🗄 MongoDBs: `{len(dbs)}` | 📡 Stream Links: `{strm_cnt}`\n"
            f"📢 Log Channel: `{conf.get('log_channel') or 'Not Set'}`\n"
            f"⏰ Timer Coin: `{conf.get('pop_time_min', 2)}m` | 🪙 `{conf.get('pop_coin', 50)}C` | ⏸ Stop: `{conf.get('pop_stop_sec', 30)}s` | Codes: `{pop_cnt}`\n"
            f"🔒 Protect Movie/Series: `{'ON' if pm else 'OFF'}` | 🔞 Protect 18+: `{'ON' if pa else 'OFF'}`\n"
            f"🌐 Ad Browser: `{_ad_browser_label(conf.get('ad_browser', 'inapp'))}`\n"
            f"⏳ File Loading: `{conf.get('file_load_sec', 10)}s` (`{'Wait' if conf.get('file_load_wait') else 'Live'}`)\n"
            f"🛡 Strict Ad: `{'ON' if conf.get('strict_ad', True) else 'OFF'}` | 🔞 Blur: `{conf.get('blur_sec', 20)}s`\n"
            f"🤖 Uptime Robot (30s): `{UPTIME_STATS['last_status']}` (`{UPTIME_STATS['pings']}` pings)\n"
            f"🏷 Brand: `{conf.get('brand_name') or 'None'}`\n"
            f"🌐 Mini App URL: `{live_url}`"
        )
    except Exception as e:
        await m.reply(f"❌ Stats Error: `{e}`")

SIMPLE_CONF = {
    "name": ("site_name", "str", "/name Moviee Link"),
    "setnotice": ("marquee_text", "str", "/setnotice নতুন মুভি পেতে চ্যানেলে জয়েন করুন"),
    "setpremcoin": ("premium_vid_coin", "int", "/setpremcoin 50"),
    "relocktime": ("vid_relock_sec", "int", "/relocktime 30"),
    "taskcoin": ("task_coin", "int", "/taskcoin 20"),
    "spinlimit": ("spin_limit", "int", "/spinlimit 5"),
    "tasklimit": ("task_limit", "int", "/tasklimit 5"),
    "prstep": ("prstep", "int", "/prstep 2"),
    "regstep": ("regstep", "int", "/regstep 2"),
    "taskstep": ("task_step", "int", "/taskstep 2"),
    "addadmin": ("payment_admin", "admin", "/addadmin Sudo_king"),
    "addtex": ("start_text", "str", "/addtex স্বাগতম আমাদের বটে!"),
    "autvidti": ("autovid_time_min", "int", "/autvidti 30"),
    "autpost": ("autopost_time_hr", "int", "/autpost 2"),
    "autodel": ("auto_del_time", "int", "/autodel 600"),
    "autex": ("autodel_text", "str", "/autex ভিডিওটি ১০ মিনিট পর ডিলিট হবে।"),
    "prparadd": ("prem_vid_wait", "int", "/prparadd 10"),
    "taskwait": ("task_wait_sec", "int", "/taskwait 10"),
    "monetagwait": ("monetag_wait", "int", "/monetagwait 4"),
    "popcoine": ("pop_coin", "int", "/popcoine 50"),
    "popcoin": ("pop_coin", "int", "/popcoin 50"),
    "setstop": ("pop_stop_sec", "int", "/setstop 30")
}

@app.on_message(filters.command(["loadtime", "loadingtime", "fileload"], case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_loadtime(c, m):
    await get_db()
    parts = m.text.split()[1:]
    if not parts:
        conf = await get_config()
        return await m.reply(
            f"⏳ **বর্তমান ফাইল লোডিং সময়:** `{conf.get('file_load_sec', 10)}s` (`{'Strict Wait' if conf.get('file_load_wait') else 'Live Parallel'}`)\n\n"
            f"**পরিবর্তন করার নিয়ম ও উদাহরণ:**\n"
            f"• `/loadtime 15` — লাইভ লোডিং ১৫ সেকেন্ড দেখাবে\n"
            f"• `/loadtime 15 wait` — পুরো ১৫ সেকেন্ড লোডিং শেষ হওয়ার পর ফাইল পাঠাবে\n"
            f"• `/loadtime 0` — লোডিং মেসেজ বন্ধ (ইনস্ট্যান্ট ফাইল)"
        )
    num_s = re.sub(r"[^0-9]", "", parts[0])
    if not num_s:
        return await m.reply("❌ সঠিক সংখ্যা দিন! উদাহরণ: `/loadtime 15` অথবা `/loadtime 15 wait`")
    sec = max(0, min(120, int(num_s)))
    strict_w = len(parts) > 1 and parts[1].lower() in ("wait", "strict", "on")
    await config_col.update_one({"_id": "settings"}, {"$set": {"file_load_sec": sec, "file_load_wait": strict_w}}, upsert=True)
    invalidate_home_cache()
    if sec == 0:
        return await m.reply("✅ ফাইল লোডিং এনিমেশন `0s` (বন্ধ) করা হয়েছে — ফাইল সরাসরি পাঠানো হবে!")
    mode_txt = "পুরো সময় লোডিং শেষে ফাইল পাঠাবে (Strict Wait)" if strict_w else "ফাইল পাঠানোর সাথে সাথে লাইভ কাউন্টডাউন দেখাবে"
    await m.reply(f"✅ **ফাইল লোডিং সময় সেট হয়েছে:** `{sec}s`\n⚙️ মোড: _{mode_txt}_")

@app.on_message(filters.command("poptime", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_poptime(c, m):
    await get_db()
    parts = m.text.split(None, 1)
    if len(parts) < 2:
        conf = await get_config()
        return await m.reply(
            f"⏰ **বর্তমান Timer Coin সময়:** `{conf.get('pop_time_min', 2)}` মিনিট (`{int(float(conf.get('pop_time_min', 2)) * 60)}s`)\n\n"
            f"**সেট করার নিয়ম ও উদাহরণ:**\n"
            f"• `/poptime 2` — ২ মিনিট পর কয়েন পাবে\n"
            f"• `/poptime 1.5` — ১.৫ মিনিট (৯০ সেকেন্ড) পর কয়েন পাবে\n"
            f"• `/poptime 45s` — সরাসরি ৪৫ সেকেন্ড সেট করতে"
        )
    raw = parts[1].strip().lower()
    try:
        if raw.endswith("s"):
            sec_val = max(5, int(re.sub(r"[^0-9]", "", raw)))
            mins = round(sec_val / 60.0, 2)
        else:
            mins = float(re.sub(r"[^0-9.]", "", raw))
            if mins <= 0:
                return await m.reply("❌ মিনিট অবশ্যই `0` এর বেশি হতে হবে! উদাহরণ: `/poptime 2`")
            if mins.is_integer():
                mins = int(mins)
        await config_col.update_one({"_id": "settings"}, {"$set": {"pop_time_min": mins}}, upsert=True)
        invalidate_home_cache()
        total_sec = max(5, int(round(float(mins) * 60)))
        await m.reply(f"✅ **Timer Coin সময় সেট হয়েছে:** `{mins}` মিনিট (`{total_sec}` সেকেন্ড)")
    except:
        await m.reply("❌ সঠিক সংখ্যা দিন! উদাহরণ: `/poptime 2` অথবা `/poptime 1.5`")

@app.on_message(filters.command(list(SIMPLE_CONF.keys()) + ["delrelocktime", "deltex", "refbonous", "refbonousoff", "frotect", "frotectmedia", "frotectmovie", "frotectadult", "frotect18", "strictad", "regwait", "blar", "blur", "brand", "delbrand"], case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_simple_config(c, m):
    await get_db(); parts = m.text.split(None, 1); cmd = parts[0].lstrip("/").lower().split("@")[0]; arg = parts[1].strip() if len(parts) > 1 else ""
    if cmd == "delrelocktime": await config_col.update_one({"_id": "settings"}, {"$set": {"vid_relock_sec": -1, "vid_relock_min": 0}}); invalidate_home_cache(); return await m.reply("✅ Relock Time Disabled (একবার আনলক করলে আর লক হবে না)!")
    if cmd == "deltex": await config_col.update_one({"_id": "settings"}, {"$set": {"start_text": ""}}); invalidate_home_cache(); return await m.reply("✅ Start Text Deleted!")
    if cmd == "refbonousoff": await config_col.update_one({"_id": "settings"}, {"$set": {"ref_on": False}}); invalidate_home_cache(); return await m.reply("✅ Refer Bonus OFF!")
    if cmd == "refbonous":
        if not arg or not arg.isdigit(): return await m.reply("❌ **সঠিক নিয়ম ও উদাহরণ:**\n`/refbonous 20`")
        await config_col.update_one({"_id": "settings"}, {"$set": {"ref_coin": int(arg), "ref_on": True}}); invalidate_home_cache(); return await m.reply(f"✅ Refer Bonus Set: `{arg}` Coins")
    if cmd in ("frotect", "frotectmedia", "frotectmovie"):
        if arg.lower() not in ["on", "off"]:
            return await m.reply("❌ **সঠিক নিয়ম ও উদাহরণ (মুভি ও সিরিজের জন্য):**\n`/frotect on` অথবা `/frotect off`")
        val_b = (arg.lower() == "on")
        await config_col.update_one({"_id": "settings"}, {"$set": {"frotect_media": val_b, "frotect": val_b}}, upsert=True); invalidate_home_cache()
        return await m.reply(f"✅ **Movie & Series Protect Content (Forward Off):** `{arg.upper()}`")
    if cmd in ("frotectadult", "frotect18"):
        if arg.lower() not in ["on", "off"]:
            return await m.reply("❌ **সঠিক নিয়ম ও উদাহরণ (১৮+ অ্যাডাল্টের জন্য):**\n`/frotectadult on` অথবা `/frotectadult off`")
        val_b = (arg.lower() == "on")
        await config_col.update_one({"_id": "settings"}, {"$set": {"frotect_adult": val_b}}, upsert=True); invalidate_home_cache()
        return await m.reply(f"✅ **18+ Adult Protect Content (Forward Off):** `{arg.upper()}`")
    if cmd == "strictad":
        if arg.lower() not in ["on", "off"]: return await m.reply("❌ **সঠিক নিয়ম ও উদাহরণ:**\n`/strictad on` (আগে ব্যাক করলে কিছু পাবে না)\n`/strictad off` (বন্ধ করতে)")
        is_on = (arg.lower() == "on")
        await config_col.update_one({"_id": "settings"}, {"$set": {"strict_ad": is_on}}, upsert=True); invalidate_home_cache()
        return await m.reply(f"✅ **Strict Ad Verification:** `{'ON 🔒' if is_on else 'OFF 🔓'}`\n_(এখন অ্যাডের সময় শেষ হওয়ার আগে ব্যাক করলে ভিডিও, শর্ট লিংক, টাস্ক বা স্পিন কয়েন পাবে না!)_" if is_on else "✅ Strict Ad OFF করা হয়েছে।")
    if cmd == "regwait":
        if not arg: return await m.reply("❌ **সঠিক নিয়ম ও উদাহরণ:**\n`/regwait 10` অথবা রেঞ্জ `/regwait 5-15`")
        if "-" in arg:
            try:
                a, b = [max(1, int(x.strip())) for x in arg.split("-", 1)]
                lo, hi = min(a, b), max(a, b)
                vals = [lo, (lo + hi) // 2, hi] if hi - lo >= 2 else [lo, hi]
                await config_col.update_one({"_id": "settings"}, {"$set": {"direk_wait": vals}}, upsert=True); invalidate_home_cache()
                return await m.reply(f"✅ Regular Ad Wait Time Set: `{lo}-{hi}` সেকেন্ড")
            except: return await m.reply("❌ উদাহরণ: `/regwait 10` অথবা `/regwait 5-15`")
        try:
            sec = max(1, int(re.sub(r"[^0-9]", "", arg)))
            await config_col.update_one({"_id": "settings"}, {"$set": {"direk_wait": [sec]}}, upsert=True); invalidate_home_cache()
            return await m.reply(f"✅ Regular Ad Wait Time Set: `{sec}` সেকেন্ড")
        except: return await m.reply("❌ উদাহরণ: `/regwait 10`")
    if cmd in ("blar", "blur"):
        if not arg: return await m.reply("❌ **সঠিক নিয়ম ও উদাহরণ:**\n`/blar 20s` (২০ সেকেন্ড পর আবার অটো ব্লার হবে)\n`/blar 0` (অটো রিব্লার বন্ধ)")
        nums = re.sub(r"[^0-9]", "", arg)
        if not nums: return await m.reply("❌ উদাহরণ: `/blar 20s`")
        sec = int(nums)
        await config_col.update_one({"_id": "settings"}, {"$set": {"blur_sec": sec}}, upsert=True); invalidate_home_cache()
        return await m.reply(f"✅ 18+ পোস্টার অটো-ব্লার সময় সেট হয়েছে: `{sec}s`" if sec > 0 else "✅ 18+ অটো রিব্লার `0s` সেট করা হয়েছে!")
    if cmd == "brand":
        if not arg:
            admin_steps[m.from_user.id] = {"step": "set_brand_wait"}
            return await m.reply("🏷 পোস্টারে প্রদর্শনের জন্য আপনার **Brand Name** লিখুন:\nউদাহরণ: `Flixbix4u`")
        await config_col.update_one({"_id": "settings"}, {"$set": {"brand_name": arg}}, upsert=True); invalidate_home_cache()
        return await m.reply(f"✅ Brand Watermark সেট হয়েছে: **{arg}**\n_(সব মুভি, সিরিজ ও ডিটেইল পোস্টারের নিচে বাম কোনায় দেখাবে!)_")
    if cmd == "delbrand":
        await config_col.update_one({"_id": "settings"}, {"$set": {"brand_name": ""}}, upsert=True); invalidate_home_cache()
        return await m.reply("✅ Brand Watermark রিমুভ করা হয়েছে!")
    k, tp, ex = SIMPLE_CONF[cmd]
    if not arg: return await m.reply(f"❌ **সঠিক নিয়ম ও উদাহরণ:**\n`{ex}`")
    try:
        val = int(re.sub(r"[^0-9-]", "", arg)) if tp == "int" else (arg.replace("@", "") if tp == "admin" else arg)
        if tp == "int" and cmd in ("prstep", "regstep", "taskstep") and val < 1: val = 1
        if tp == "int" and cmd in ("prparadd", "taskwait") and val < 1: val = 1
        if tp == "int" and cmd == "monetagwait" and val < 0: val = 0
        if tp == "int" and cmd == "setstop" and val < 0: val = 0
        if tp == "int" and cmd in ("popcoine", "popcoin") and val < 1: val = 1
        await config_col.update_one({"_id": "settings"}, {"$set": {k: val}}, upsert=True); invalidate_home_cache()
        if cmd == "relocktime":
            extra = " (প্রতি বাটন ক্লিকে অ্যাড আসবে)" if val == 0 else f" ({val} সেকেন্ড পর আবার লক হবে)"
            return await m.reply(f"✅ Relock Time সেট হয়েছে: `{val}` সেকেন্ড{extra}")
        if cmd == "setstop":
            stxt = " (টাইমার আর দাঁড়াবে না — বিরতিহীন চলবে)" if val == 0 else f" (প্রতি `{val}` সেকেন্ড পরপর টাইমার দাঁড়িয়ে যাবে ও ক্লিকে পুনরায় চালু হবে)"
            return await m.reply(f"✅ **Popunder Timer Pause সেট হয়েছে:** `{val}` সেকেন্ড{stxt}")
        await m.reply(f"✅ সেট হয়েছে: **{k}** = `{val}`")
    except: await m.reply(f"❌ ভুল ইনপুট! উদাহরণ:\n`{ex}`")

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("set_brand_wait") & ~filters.regex(r"^/") & unique_msg)
async def handle_set_brand_text(c, m):
    bn = m.text.strip()
    await get_db()
    await config_col.update_one({"_id": "settings"}, {"$set": {"brand_name": bn}}, upsert=True)
    admin_steps.pop(m.from_user.id, None)
    invalidate_home_cache()
    await m.reply(f"✅ Brand Watermark সেট হয়েছে: **{bn}**")

@app.on_message(filters.command("setrecgroup", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_setrecgroup(c, m):
    parts = m.text.split(None, 1)
    if len(parts) < 2:
        admin_steps[m.from_user.id] = {"step": "set_rec_group_wait"}
        return await m.reply("👥 আপনার **Movie Recommendation গ্রুপের লিংক** দিন:\nউদাহরণ: `https://t.me/my_movie_group`")
    link = parts[1].strip()
    if not link.startswith("http"):
        link = "https://t.me/" + link.lstrip("@")
    await get_db()
    await config_col.update_one({"_id": "settings"}, {"$set": {"rec_group_link": link}}, upsert=True)
    invalidate_home_cache()
    await m.reply(f"✅ Movie Recommendation গ্রুপ লিংক সেট হয়েছে:\n🔗 `{link}`")

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("set_rec_group_wait") & ~filters.regex(r"^/") & unique_msg)
async def handle_set_rec_group_text(c, m):
    link = m.text.strip()
    if not link.startswith("http"):
        link = "https://t.me/" + link.lstrip("@")
    await get_db()
    await config_col.update_one({"_id": "settings"}, {"$set": {"rec_group_link": link}}, upsert=True)
    admin_steps.pop(m.from_user.id, None)
    invalidate_home_cache()
    await m.reply(f"✅ Movie Recommendation গ্রুপ লিংক সেট হয়েছে:\n🔗 `{link}`")

@app.on_message(filters.command("delrecgroup", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_delrecgroup(c, m):
    await get_db()
    await config_col.update_one({"_id": "settings"}, {"$set": {"rec_group_link": ""}}, upsert=True)
    invalidate_home_cache()
    await m.reply("✅ Movie Recommendation গ্রুপ লিংক রিমুভ করা হয়েছে!")

@app.on_message(filters.command("settutorial", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_settutorial(c, m):
    await get_db()
    parts = m.text.split(None, 1)
    if m.reply_to_message and (m.reply_to_message.video or m.reply_to_message.animation or m.reply_to_message.document):
        media = m.reply_to_message.video or m.reply_to_message.animation or m.reply_to_message.document
        vid_id = media.file_id
        await config_col.update_one({"_id": "settings"}, {"$set": {"tutorial_vid": vid_id}}, upsert=True)
        invalidate_home_cache()
        status_msg = await m.reply("⏳ টিউটোরিয়াল ভিডিও সার্ভারে ক্যাশ করা হচ্ছে, অপেক্ষা করুন...")
        try:
            vid_hash = hashlib.md5(str(vid_id).encode()).hexdigest()[:14]
            cache_path = f"/tmp/tutorial_{vid_hash}.mp4"
            dl_path = await c.download_media(m.reply_to_message, file_name=cache_path + ".part")
            if dl_path and os.path.exists(dl_path) and os.path.getsize(dl_path) > 0:
                os.replace(dl_path, cache_path)
            await status_msg.edit_text("✅ ডিফল্ট টিউটোরিয়াল ভিডিও সেট ও ক্যাশ হয়েছে! _(ভাষা অনুযায়ী আনলিমিটেড টিউটোরিয়াল এড করতে `/addtutorial` ব্যবহার করুন)_")
        except Exception:
            await status_msg.edit_text("✅ ডিফল্ট টিউটোরিয়াল ভিডিও সেট হয়েছে! (স্ট্রিমিং ব্যাকআপ সক্রিয়)")
    elif len(parts) > 1 and parts[1].strip().startswith("http"):
        await config_col.update_one({"_id": "settings"}, {"$set": {"tutorial_vid": parts[1].strip()}}, upsert=True)
        invalidate_home_cache()
        await m.reply("✅ ডিফল্ট টিউটোরিয়াল ভিডিও লিংক সেট হয়েছে!")
    else:
        await m.reply("❌ **সঠিক নিয়ম:** কোনো ভিডিওতে রিপ্লাই (Reply) করে `/settutorial` লিখুন অথবা `/settutorial https://...mp4` দিন।\n💡 ভাষা অনুযায়ী আনলিমিটেড টিউটোরিয়াল এড করতে `/addtutorial` ব্যবহার করুন!")

@app.on_message(filters.command("addtutorial", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_addtutorial(c, m):
    await get_db()
    clean = re.sub(r"^/addtutorial(?:@\w+)?\s*", "", m.text, count=1, flags=re.IGNORECASE).strip()
    if m.reply_to_message and (m.reply_to_message.video or m.reply_to_message.animation or m.reply_to_message.document):
        media = m.reply_to_message.video or m.reply_to_message.animation or m.reply_to_message.document
        vid_id = media.file_id
        if "|" in clean:
            lang, title = [x.strip() for x in clean.split("|", 1)]
        elif clean:
            lang, title = clean, f"{clean} Tutorial"
        else:
            admin_steps[m.from_user.id] = {"step": "tut_lang_only", "video_id": vid_id, "is_url": False}
            return await m.reply("🌐 এই টিউটোরিয়াল ভিডিওর **ভাষা ও টাইটেল** লিখুন:\nউদাহরণ: `Bangla | কিভাবে ডাউনলোড করবেন`")
        doc = {"lang": lang, "title": title, "video_id": vid_id, "is_url": False, "created_at": datetime.utcnow().isoformat() + "Z"}
        await tutorials_col.insert_one(doc)
        invalidate_home_cache()
        st_m = await m.reply(f"⏳ **{lang}** টিউটোরিয়াল ক্যাশ হচ্ছে...")
        try:
            vid_hash = hashlib.md5(str(vid_id).encode()).hexdigest()[:14]
            cp = f"/tmp/tutorial_{vid_hash}.mp4"
            dp = await c.download_media(m.reply_to_message, file_name=cp + ".part")
            if dp and os.path.exists(dp) and os.path.getsize(dp) > 0: os.replace(dp, cp)
        except: pass
        return await st_m.edit_text(f"✅ টিউটোরিয়াল এড হয়েছে!\n🌐 ভাষা: **{lang}**\n🎬 টাইটেল: **{title}**")

    if "|" in clean:
        segs = [x.strip() for x in clean.split("|")]
        if len(segs) >= 3 and segs[2].startswith("http"):
            await tutorials_col.insert_one({"lang": segs[0], "title": segs[1], "video_id": segs[2], "is_url": True, "created_at": datetime.utcnow().isoformat() + "Z"})
            invalidate_home_cache()
            return await m.reply(f"✅ টিউটোরিয়াল লিংক এড হয়েছে!\n🌐 ভাষা: **{segs[0]}** | 🎬 **{segs[1]}**")
        admin_steps[m.from_user.id] = {"step": "tut_video_wait", "lang": segs[0], "title": segs[1]}
        return await m.reply(f"🌐 ভাষা: **{segs[0]}** | 🎬 **{segs[1]}**\n\n📤 এবার **টিউটোরিয়াল ভিডিও ফাইল** অথবা ভিডিও লিংক (`https://...mp4`) পাঠান:")

    admin_steps[m.from_user.id] = {"step": "tut_lang_title"}
    await m.reply("🌐 টিউটোরিয়ালের **ভাষা ও টাইটেল** লিখুন:\nউদাহরণ: `Bangla | মুভি ডাউনলোড করার নিয়ম`\nঅথবা `Hindi | Download Guide`")

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("tut_lang_only") & ~filters.regex(r"^/") & unique_msg)
async def handle_tut_lang_only(c, m):
    st = admin_steps.pop(m.from_user.id)
    if "|" in m.text: lang, title = [x.strip() for x in m.text.split("|", 1)]
    else: lang, title = m.text.strip(), f"{m.text.strip()} Tutorial"
    await get_db()
    await tutorials_col.insert_one({"lang": lang, "title": title, "video_id": st["video_id"], "is_url": st["is_url"], "created_at": datetime.utcnow().isoformat() + "Z"})
    invalidate_home_cache()
    threading.Thread(target=ensure_tutorial_cached_sync, args=(st["video_id"],), daemon=True).start()
    await m.reply(f"✅ টিউটোরিয়াল এড হয়েছে!\n🌐 ভাষা: **{lang}** | 🎬 **{title}**")

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("tut_lang_title") & ~filters.regex(r"^/") & unique_msg)
async def handle_tut_lang_title(c, m):
    if "|" in m.text: lang, title = [x.strip() for x in m.text.split("|", 1)]
    else: lang, title = m.text.strip(), f"{m.text.strip()} Tutorial"
    admin_steps[m.from_user.id] = {"step": "tut_video_wait", "lang": lang, "title": title}
    await m.reply(f"🌐 ভাষা: **{lang}** | 🎬 **{title}**\n\n📤 এবার **টিউটোরিয়াল ভিডিও** অথবা লিংক পাঠান:")

@app.on_message((filters.video | filters.animation | filters.document | filters.text) & filters.user(ADMIN_ID) & filters.private & is_in_step("tut_video_wait") & ~filters.regex(r"^/") & unique_msg)
async def handle_tut_video_wait(c, m):
    st = admin_steps.get(m.from_user.id)
    if not st: return
    if m.text:
        v = m.text.strip()
        if not v.startswith("http"):
            return await m.reply("❌ দয়া করে ভিডিও ফাইল অথবা `https://...` লিংক পাঠান।")
        vid_id, is_url = v, True
    else:
        media = m.video or m.animation or m.document
        vid_id, is_url = media.file_id, False
    admin_steps.pop(m.from_user.id, None)
    await get_db()
    await tutorials_col.insert_one({"lang": st["lang"], "title": st["title"], "video_id": vid_id, "is_url": is_url, "created_at": datetime.utcnow().isoformat() + "Z"})
    invalidate_home_cache()
    if not is_url:
        st_m = await m.reply("⏳ টিউটোরিয়াল ভিডিও ক্যাশ হচ্ছে...")
        try:
            vid_hash = hashlib.md5(str(vid_id).encode()).hexdigest()[:14]
            cp = f"/tmp/tutorial_{vid_hash}.mp4"
            dp = await c.download_media(m, file_name=cp + ".part")
            if dp and os.path.exists(dp) and os.path.getsize(dp) > 0: os.replace(dp, cp)
        except: pass
        return await st_m.edit_text(f"✅ টিউটোরিয়াল এড হয়েছে!\n🌐 ভাষা: **{st['lang']}** | 🎬 **{st['title']}**")
    await m.reply(f"✅ টিউটোরিয়াল লিংক এড হয়েছে!\n🌐 ভাষা: **{st['lang']}** | 🎬 **{st['title']}**")

@app.on_message(filters.command("deltutorial", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_deltutorial(c, m):
    await get_db(); conf = await get_config(); ts = await tutorials_col.find().to_list(100)
    btns = []
    if conf.get("tutorial_vid"):
        btns.append([InlineKeyboardButton("❌ [Main / Default] Tutorial Video", callback_data="deltut_main")])
    for t in ts:
        btns.append([InlineKeyboardButton(f"❌ [{t['lang']}] {t['title'][:24]}", callback_data=f"deltut_{t['_id']}")])
    if not btns:
        return await m.reply("❌ কোনো টিউটোরিয়াল সেট করা নেই!")
    await m.reply("🗑 ডিলিট করতে টিউটোরিয়ালে ক্লিক করুন:", reply_markup=InlineKeyboardMarkup(btns))

@app.on_callback_query(filters.regex(r"^deltut_") & filters.user(ADMIN_ID) & unique_cb)
async def deltut_cb(c, q):
    await get_db()
    val = q.data.split("_", 1)[1]
    if val == "main":
        await config_col.update_one({"_id": "settings"}, {"$set": {"tutorial_vid": None}})
    else:
        await tutorials_col.delete_one({"_id": ObjectId(val)})
    invalidate_home_cache()
    await q.message.edit_text("✅ টিউটোরিয়াল ডিলিট হয়েছে!")

@app.on_message(filters.command("tutorial", case_sensitive=False) & filters.private & unique_msg)
async def cmd_user_tutorial(c, m):
    await get_db(); conf = await get_config(); ts = await tutorials_col.find().to_list(100)
    if ts:
        btns = [[InlineKeyboardButton(f"🎬 {t['lang']} — {t['title'][:26]}", callback_data=f"getut_{t['_id']}")] for t in ts]
        return await m.reply("🌐 **আপনার পছন্দের ভাষায় টিউটোরিয়াল ভিডিও দেখুন:**", reply_markup=InlineKeyboardMarkup(btns))
    if conf.get("tutorial_vid"):
        vid = conf["tutorial_vid"]
        if str(vid).startswith("http"):
            return await m.reply(f"🎬 **Tutorial Video:**\n🔗 {vid}")
        return await c.send_video(m.from_user.id, video=vid, caption="🎬 **কিভাবে মুভি/সিরিজ দেখবেন ও ডাউনলোড করবেন**")
    await m.reply("⚠️ এখনো কোনো টিউটোরিয়াল ভিডিও সেট করা হয়নি।")

@app.on_callback_query(filters.regex(r"^getut_") & unique_cb)
async def getut_cb(c, q):
    await get_db()
    tid = q.data.split("_", 1)[1]
    t = await tutorials_col.find_one({"_id": ObjectId(tid)})
    if not t: return await q.answer("❌ টিউটোরিয়াল পাওয়া যায়নি!", show_alert=True)
    await q.answer("⏳ টিউটোরিয়াল পাঠানো হচ্ছে...")
    cap = f"🎬 **{t['title']}**\n🌐 Language: **{t['lang']}**"
    if t.get("is_url") or str(t["video_id"]).startswith("http"):
        await c.send_message(q.from_user.id, f"{cap}\n🔗 {t['video_id']}")
    else:
        await c.send_video(q.from_user.id, video=t["video_id"], caption=cap)

async def _register_new_user_bg(client, uid, full_name, ref_by, config):
    try:
        new_u = {
            "_id": uid, "name": full_name, "photo_url": "", "balance": 0, "pending_file": None,
            "premium_until": None, "history": [], "favorites": [], "search_history": [], "unlocked_files": {},
            "spin_count": 0, "task_count": 0, "last_activity_date": None,
            "custom_tasks_done": [], "daily_viewed": {}
        }
        res = await users_col.update_one({"_id": uid}, {"$setOnInsert": new_u}, upsert=True)
        if res.upserted_id is not None and ref_by and ref_by != uid and config.get("ref_on", True):
            await users_col.update_one({"_id": ref_by}, {"$inc": {"balance": config.get("ref_coin", 10)}})
            try: await client.send_message(ref_by, f"🎉 রেফার বোনাস! +{config.get('ref_coin', 10)} Coins")
            except: pass
    except:
        pass

async def _set_menu_btn_bg(client, uid, live_url):
    try:
        now = time.time()
        last_u = MENU_SET_CACHE.get(uid)
        if last_u and last_u[0] == live_url and (now - last_u[1]) < 3600:
            return
        if len(MENU_SET_CACHE) > 5000:
            MENU_SET_CACHE.clear()
        MENU_SET_CACHE[uid] = (live_url, now)
        await client.set_chat_menu_button(chat_id=uid, menu_button=MenuButtonWebApp(text="Watch Now 🎬", web_app=WebAppInfo(url=f"{live_url}/?uid={uid}")))
    except:
        pass

async def _bg_user_set(uid, fields):
    try:
        await users_col.update_one({"_id": uid}, {"$set": fields})
    except:
        pass

@app.on_message(filters.command("start", case_sensitive=False) & filters.private & unique_msg)
async def start_cmd(client, message):
    try:
        await get_db()
        uid = message.from_user.id
        full = f"{message.from_user.first_name} {message.from_user.last_name or ''}".strip()
        args = message.text.split()
        ref_by, pf = None, None
        if len(args) > 1:
            v = args[1]
            if v.startswith("tut_"):
                config = await get_config()
                tid = v[4:]
                if tid == "default":
                    vid = config.get("tutorial_vid")
                    if vid:
                        if str(vid).startswith("http"): return await message.reply(f"🎬 **Tutorial Video:**\n🔗 {vid}")
                        return await client.send_video(uid, video=vid, caption="🎬 **Tutorial Video**")
                    return await message.reply("❌ টিউটোরিয়াল পাওয়া যায়নি!")
                try:
                    t = await tutorials_col.find_one({"_id": ObjectId(tid)})
                    if t:
                        cap = f"🎬 **{t['title']}**\n🌐 Language: **{t['lang']}**"
                        if t.get("is_url") or str(t["video_id"]).startswith("http"):
                            return await message.reply(f"{cap}\n🔗 {t['video_id']}")
                        return await client.send_video(uid, video=t["video_id"], caption=cap)
                except: pass
                return await message.reply("❌ টিউটোরিয়াল পাওয়া যায়নি!")
            if v.isdigit(): ref_by = int(v)
            elif v.startswith(("file_", "mfile_", "sfile_")): pf = v
            elif v.startswith("ref") and "file" in v:
                try: p = v.replace("ref", "").split("file"); ref_by, pf = int(p[0]), "file_" + p[1]
                except: pass

        pre_fd, pre_tdb = None, None
        load_msg = None

        if pf:
            base_fid = extract_base_file_id(pf)
            config, user, must_join_chs, file_res = await asyncio.gather(
                get_config(),
                users_col.find_one({"_id": uid}, {"pending_file": 1}),
                get_must_join_channels(),
                find_file_in_all_dbs(base_fid)
            )
            pre_fd, pre_tdb = file_res
            load_sec = max(0, int(config.get("file_load_sec", 10) or 0))
            if load_sec > 0:
                load_msg = await send_initial_loading_msg(client, uid, total_sec=load_sec)
        else:
            config, user, must_join_chs = await asyncio.gather(
                get_config(),
                users_col.find_one({"_id": uid}, {"pending_file": 1}),
                get_must_join_channels()
            )
            load_sec = max(0, int(config.get("file_load_sec", 10) or 0))

        live_url = get_live_web_url(config)

        if not user:
            user = {"_id": uid, "pending_file": None}
            asyncio.create_task(_register_new_user_bg(client, uid, full, ref_by, config))
        else:
            asyncio.create_task(_bg_user_set(uid, {"name": full}))

        async def _chk_ch(ch):
            now_t = time.time()
            ck = (uid, ch["chat_id"])
            if (now_t - JOINED_USER_CACHE.get(ck, 0)) < 60:
                return None
            try:
                await client.get_chat_member(ch["chat_id"], uid)
                if len(JOINED_USER_CACHE) > 5000:
                    JOINED_USER_CACHE.clear()
                JOINED_USER_CACHE[ck] = now_t
                return None
            except UserNotParticipant:
                return ch["link"]
            except:
                return None

        not_joined = []
        if must_join_chs:
            res_ch = await asyncio.gather(*[_chk_ch(ch) for ch in must_join_chs])
            not_joined = [lnk for lnk in res_ch if lnk]

        if not_joined:
            if pf:
                await users_col.update_one({"_id": uid}, {"$set": {"pending_file": pf}}, upsert=True)
            btns = [[InlineKeyboardButton("📢 Join Channel", url=l)] for l in not_joined] + [[InlineKeyboardButton("✅ Joined", callback_data="check_join")]]
            if load_msg:
                try:
                    return await load_msg.edit_text("❌ আগে আমাদের চ্যানেলগুলোতে জয়েন করুন:", reply_markup=InlineKeyboardMarkup(btns))
                except: pass
            return await message.reply("❌ আগে আমাদের চ্যানেলগুলোতে জয়েন করুন:", reply_markup=InlineKeyboardMarkup(btns))

        pf_val = pf or user.get("pending_file")
        if pf_val:
            if user.get("pending_file"):
                asyncio.create_task(_bg_user_set(uid, {"pending_file": None}))
            if not load_msg and load_sec > 0:
                load_msg = await send_initial_loading_msg(client, uid, total_sec=load_sec)
            done_event = asyncio.Event()
            countdown_task = asyncio.create_task(_live_loading_countdown(client, uid, load_msg, done_event, total_sec=load_sec)) if (load_msg and load_sec > 0) else None
            delivered = False
            err_msg = "❌ ফাইল পাওয়া যায়নি!"
            try:
                if bool(config.get("file_load_wait", False)) and countdown_task:
                    try: await countdown_task
                    except: pass
                if pf_val.startswith("mfile_"):
                    _, f_id, q_idx = pf_val.split("_")
                    fd, tdb = (pre_fd, pre_tdb) if (pf == pf_val and pre_fd is not None) else await find_file_in_all_dbs(f_id)
                    if fd is not None and tdb is not None:
                        asyncio.create_task(record_daily_unique_view(tdb, f_id, uid))
                        qs = fd.get("qualities", []); qi = int(q_idx)
                        if 0 <= qi < len(qs):
                            ql = f" • {qs[qi]['lang']}" if qs[qi].get("lang") else ""
                            delivered = await deliver_cached_file(client, uid, qs[qi]["file_id"], f"{fd['title']} [{qs[qi]['name']}{ql}]", config, file_doc=fd)
                        elif fd.get("file_id"):
                            delivered = await deliver_cached_file(client, uid, fd["file_id"], fd["title"], config, file_doc=fd)
                elif pf_val.startswith("sfile_"):
                    _, f_id, si, ei, qi = pf_val.split("_")
                    fd, tdb = (pre_fd, pre_tdb) if (pf == pf_val and pre_fd is not None) else await find_file_in_all_dbs(f_id)
                    if fd is not None and tdb is not None:
                        asyncio.create_task(record_daily_unique_view(tdb, f_id, uid))
                        try:
                            ssn = fd["seasons"][int(si)]; ep = ssn["episodes"][int(ei)]; qo = ep["qualities"][int(qi)]
                            ql = f" • {qo['lang']}" if qo.get("lang") else ""
                            delivered = await deliver_cached_file(client, uid, qo["file_id"], f"{fd['title']} - S{clean_season_no(ssn['season_no'])} E{clean_ep_no(ep['ep_no'])} [{qo['name']}{ql}]", config, file_doc=fd)
                        except:
                            err_msg = "❌ এপিসোড ফাইল পাওয়া যায়নি!"
                    else:
                        err_msg = "❌ এপিসোড ফাইল পাওয়া যায়নি!"
                else:
                    f_id = pf_val.replace("file_", "")
                    fd, tdb = (pre_fd, pre_tdb) if (pf == pf_val and pre_fd is not None) else await find_file_in_all_dbs(f_id)
                    if fd is not None and tdb is not None:
                        asyncio.create_task(record_daily_unique_view(tdb, f_id, uid))
                        fs = fd.get("file_id") or (fd["qualities"][0]["file_id"] if fd.get("qualities") else None)
                        if fs:
                            delivered = await deliver_cached_file(client, uid, fs, fd["title"], config, file_doc=fd)
            finally:
                await _finish_loading_msg(client, uid, load_msg, countdown_task, done_event, ok=delivered, err_txt=err_msg)
            return

        asyncio.create_task(_set_menu_btn_bg(client, uid, live_url))

        sn = config.get("site_name", "Moviee Link")
        txt = f"👋 **হ্যালো {full}!**\n\n🎬 উপরের টিউটোরিয়াল ভিডিওটি অন্তত একবার দেখে নিন (অথবা /tutorial লিখুন)\n\n🍿 এখানে পাবেন **নিত্য নতুন মুভি ও সিরিজ** কালেকশন — নিচের Watch Now বাটনে ক্লিক করো!"
        if config.get("start_text"): txt += f"\n\n📝 {config.get('start_text')}"
        ichs = await channels_col.find({"type": "inline"}).to_list(100)
        jurl = ichs[0]["link"] if ichs else f"https://t.me/{BOT_USERNAME}"
        surl = f"https://t.me/share/url?url={quote(f'https://t.me/{BOT_USERNAME}?start={uid}')}&text={quote(f'Join {sn}!')}"
        btns = [[InlineKeyboardButton("🍿 WATCH NOW", web_app=WebAppInfo(url=f"{live_url}/?uid={uid}"))], [InlineKeyboardButton("🎁 Share Friend", url=surl), InlineKeyboardButton("📡 Join All Channel", url=jurl)]]
        for ch in ichs[1:]:
            if ch.get("name") and ch.get("link"): btns.append([InlineKeyboardButton(ch["name"], url=ch["link"])])
        if config.get("tutorial_vid") and not str(config["tutorial_vid"]).startswith("http"):
            try: return await client.send_video(uid, video=config["tutorial_vid"], caption=txt, reply_markup=InlineKeyboardMarkup(btns))
            except: pass
        if config.get("start_logo"):
            try: return await client.send_photo(uid, photo=config["start_logo"], caption=txt, reply_markup=InlineKeyboardMarkup(btns))
            except: pass
        await message.reply(txt, reply_markup=InlineKeyboardMarkup(btns))
    except Exception as e:
        print("Start Error:", e, flush=True); traceback.print_exc()
        try: await message.reply(f"⚠️ Start Error: `{e}`")
        except: pass

@app.on_callback_query(filters.regex("check_join") & unique_cb)
async def check_join_cb(c, q):
    await get_db()
    for ch in await get_must_join_channels():
        try:
            await c.get_chat_member(ch["chat_id"], q.from_user.id)
            JOINED_USER_CACHE[(q.from_user.id, ch["chat_id"])] = time.time()
        except: return await q.answer("❌ সব চ্যানেলে জয়েন করুন!", show_alert=True)
    await q.message.delete()
    class FakeMsg:
        def __init__(self, u): self.from_user = u; self.text = "/start"
        async def reply(self, *a, **k): return await c.send_message(q.from_user.id, *a, **k)
    await start_cmd(c, FakeMsg(q.from_user))

@app.on_callback_query(filters.regex(r"^reqdone_") & filters.user(ADMIN_ID) & unique_cb)
async def reqdone_cb(c, q):
    try:
        req_id = q.data.split("_", 1)[1]
        await get_db()
        rdoc = await requests_col.find_one({"_id": ObjectId(req_id)})
        if rdoc:
            await requests_col.update_one({"_id": rdoc["_id"]}, {"$set": {"status": "done"}})
            try:
                await c.send_message(int(rdoc["uid"]), f"✅ **সুখবর!** আপনার রিকোয়েস্টকৃত **{rdoc['movie_name']}** সাইটে আপলোড করা হয়েছে! বটে সার্চ করে দেখে নিন 🍿")
            except: pass
        await q.answer("✅ ইউজারকে নোটিফিকেশন পাঠানো হয়েছে!", show_alert=True)
        await q.message.edit_text((q.message.text or "") + "\n\n✅ **Completed & User Notified!**")
    except Exception as e:
        await q.answer(f"Error: {e}", show_alert=True)

# ==========================================
# 6. CATEGORY, LANGUAGE, LOG CHANNEL, POPANDER, UPCOMING, ZONE ID, REDEEM, PREMIUM, TG TASK
# ==========================================
async def verify_and_save_log_channel(c, m, raw_target):
    target = parse_chat_target(raw_target)
    try:
        chat = await c.get_chat(target)
        me_mem = await c.get_chat_member(chat.id, "me")
        if me_mem.status not in (enums.ChatMemberStatus.ADMINISTRATOR, enums.ChatMemberStatus.OWNER):
            return await m.reply(f"❌ বট **{getattr(chat, 'title', chat.id)}** (`{chat.id}`) চ্যানেলে Admin নয়! আগে বটকে Admin বানিয়ে তারপর `/log` দিন।")
        real_id = str(chat.id)
        ch_title = getattr(chat, "title", None) or real_id
        await get_db()
        await config_col.update_one({"_id": "settings"}, {"$set": {"log_channel": real_id}}, upsert=True)
        invalidate_home_cache()
        await m.reply(
            f"✅ **Stream Log Channel সেট হয়েছে!**\n\n"
            f"📢 চ্যানেল: **{ch_title}**\n"
            f"🆔 Channel ID: `{real_id}`\n\n"
            f"🎬 এখন থেকে ইউজারকে পাঠানো প্রতিটি ফাইলের নিচে **১০টি হাই-কোয়ালিটি স্ট্রিম প্লেয়ার (VLC, MX Player, PlayIt, Google Photos, KMPlayer, Nova, SPlayer, XPlayer, nPlayer, Kodi/Web HD)** এর লিংক থাকবে!\n"
            f"♻️ এবং একই ফাইল একবার লগ চ্যানেলে গেলে আর দ্বিতীয়বার ডুপ্লিকেট যাবে না।"
        )
    except Exception as e:
        await m.reply(f"❌ লগ চ্যানেল ভেরিফাই করা যায়নি (`{raw_target}`)!\nবটকে ওই চ্যানেলে Admin দিন অথবা সঠিক Channel ID দিন।\nError: `{e}`")

@app.on_message(filters.command(["log", "setlog"], case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_log(c, m):
    clean = re.sub(r"^/(?:log|setlog)(?:@\w+)?\s*", "", m.text, count=1, flags=re.IGNORECASE).strip()
    if not clean:
        await get_db(); conf = await get_config()
        admin_steps[m.from_user.id] = {"step": "log_channel_wait"}
        return await m.reply(
            f"📡 **বর্তমান Log Channel:** `{conf.get('log_channel') or 'Not Set'}`\n\n"
            f"নতুন **Log Channel ID** (বা `@username`) পাঠান:\n"
            f"উদাহরণ: `-1001234567890`\n"
            f"_(অবশ্যই বটকে ওই চ্যানেলে Admin রাখতে হবে! রিমুভ করতে `/dellog`)_"
        )
    await verify_and_save_log_channel(c, m, clean)

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("log_channel_wait") & ~filters.regex(r"^/") & unique_msg)
async def handle_log_channel_wait(c, m):
    admin_steps.pop(m.from_user.id, None)
    await verify_and_save_log_channel(c, m, m.text.strip())

@app.on_message(filters.command("dellog", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_dellog(c, m):
    await get_db()
    await config_col.update_one({"_id": "settings"}, {"$set": {"log_channel": None}}, upsert=True)
    invalidate_home_cache()
    await m.reply("✅ Stream Log Channel রিমুভ করা হয়েছে!")

async def _save_pop_ad_code(m, raw_code):
    code = (raw_code or "").strip()
    if not code:
        return await m.reply("❌ খালি কোড সেভ করা যাবে না! কোনো `<script>...</script>`, ব্যানার HTML, অথবা `http://` / `https://` লিংক পাঠান।")
    await get_db()
    is_url = bool(re.match(r"^https?://\S+$", code, re.IGNORECASE))
    low = code.lower()
    is_script = ("<script" in low)
    is_inline_banner = ("atoptions" in low or "document.write" in low or any(x in low for x in ("<iframe", "<img", "<ins", "<a ", "<div")))
    kind = "url" if is_url else ("popscript" if is_script and not is_inline_banner else "html")
    await pop_ads_col.insert_one({
        "code": code,
        "kind": kind,
        "created_at": datetime.utcnow().isoformat() + "Z"
    })
    cnt = await pop_ads_col.count_documents({})
    invalidate_home_cache()
    await m.reply(
        f"✅ **Popunder / Banner Ad কোড সেভ হয়েছে!** (মোট: `{cnt}` টি)\n"
        f"🔰 ধরন: `{kind.upper()}`\n\n"
        f"➕ আরও কোড পাঠাতে পারেন অথবা শেষ হলে `/cancel` দিন | 🗑 ডিলিট: `/delpopander`"
    )

@app.on_message(filters.command(["popander", "popunder"], case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_popander(c, m):
    clean = re.sub(r"^/(?:popander|popunder)(?:@\w+)?\s*", "", m.text, count=1, flags=re.IGNORECASE).strip()
    if not clean and m.reply_to_message and m.reply_to_message.text:
        clean = m.reply_to_message.text.strip()
    if clean:
        return await _save_pop_ad_code(m, clean)
    admin_steps[m.from_user.id] = {"step": "pop_code_wait"}
    await get_db(); cnt = await pop_ads_col.count_documents({})
    await m.reply(
        f"⏰ **Popunder / Banner Ad Code এড করুন** (বর্তমানে সেভ আছে: `{cnt}` টি):\n\n"
        f"এখন আপনার **Popunder বা Banner Ad কোড** (`<script>...</script>`, `<iframe ...>`, HTML কোড, অথবা `http://` / `https://` লিংক) মেসেজ করে পাঠান:\n"
        f"_(আনলিমিটেড কোড একের পর এক অ্যাড করতে পারবেন! শেষ হলে `/cancel` দিন)_",
        parse_mode=enums.ParseMode.MARKDOWN
    )

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("pop_code_wait") & ~filters.regex(r"^/") & unique_msg)
async def handle_pop_code_wait(c, m):
    await _save_pop_ad_code(m, m.text)

@app.on_message(filters.command(["delpopander", "delpopunder"], case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_delpopander(c, m):
    await get_db()
    items = await pop_ads_col.find().sort("_id", -1).to_list(100)
    if not items:
        return await m.reply("❌ কোনো Popunder / Banner Ad কোড সেভ করা নেই! এড করতে `/popander` দিন।")
    btns = []
    for i, it in enumerate(items, 1):
        prev = re.sub(r"\s+", " ", str(it.get("code", ""))).strip()[:26]
        btns.append([InlineKeyboardButton(f"❌ #{i} [{it.get('kind','html').upper()}] {prev}", callback_data=f"delpop_{it['_id']}")])
    btns.append([InlineKeyboardButton("🗑 Delete All Pop/Banner Ads", callback_data="delpop_ALL")])
    await m.reply(f"🗑 ডিলিট করতে কোডে ক্লিক করুন (মোট {len(items)} টি):", reply_markup=InlineKeyboardMarkup(btns))

@app.on_callback_query(filters.regex(r"^delpop_") & filters.user(ADMIN_ID) & unique_cb)
async def delpop_cb(c, q):
    await get_db()
    val = q.data.split("_", 1)[1]
    if val == "ALL":
        await pop_ads_col.delete_many({})
        invalidate_home_cache()
        return await q.message.edit_text("✅ সব Popunder ও Banner Ad কোড ডিলিট হয়েছে!")
    await pop_ads_col.delete_one({"_id": ObjectId(val)})
    invalidate_home_cache()
    await q.message.edit_text("✅ Popunder / Banner Ad কোড ডিলিট হয়েছে!")

@app.on_message(filters.command("setcategory", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_setcategory(c, m):
    parts = m.text.split(None, 1)
    if len(parts) < 2: admin_steps[m.from_user.id] = {"step": "add_cat_wait"}; return await m.reply("📂 নতুন ক্যাটাগরির নাম লিখুন:\nউদাহরণ: `18+` অথবা `Action` অথবা `Bachelor Point`")
    cat = parts[1].strip(); await get_db(); await cats_col.update_one({"name": cat}, {"$set": {"name": cat}}, upsert=True); invalidate_home_cache(); await m.reply(f"✅ ক্যাটাগরি অ্যাড হয়েছে: **{cat}**")

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("add_cat_wait") & ~filters.regex(r"^/") & unique_msg)
async def handle_add_cat_text(c, m):
    cat = m.text.strip(); await get_db(); await cats_col.update_one({"name": cat}, {"$set": {"name": cat}}, upsert=True); admin_steps.pop(m.from_user.id, None); invalidate_home_cache(); await m.reply(f"✅ ক্যাটাগরি অ্যাড হয়েছে: **{cat}**")

@app.on_message(filters.command("deletecategory", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_deletecategory(c, m):
    await get_db(); cats = await cats_col.find().to_list(100)
    if not cats: return await m.reply("❌ কোনো ক্যাটাগরি নেই! উদাহরণ: `/setcategory Action`")
    await m.reply("🗑 ডিলিট করতে ক্লিক করুন:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(f"❌ {cat['name']}", callback_data=f"delcat_{cat['_id']}")] for cat in cats]))

@app.on_callback_query(filters.regex(r"^delcat_") & filters.user(ADMIN_ID) & unique_cb)
async def delcat_cb(c, q): await get_db(); await cats_col.delete_one({"_id": ObjectId(q.data.split("_")[1])}); invalidate_home_cache(); await q.message.edit_text("✅ ক্যাটাগরি ডিলিট হয়েছে!")

@app.on_message(filters.command("setlanguage", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_setlanguage(c, m):
    parts = m.text.split(None, 1)
    if len(parts) < 2: admin_steps[m.from_user.id] = {"step": "add_lang_wait"}; return await m.reply("🌐 নতুন ভাষার নাম লিখুন:\nউদাহরণ: `Bangla` অথবা `Hindi Dubbed`")
    lang = parts[1].strip(); await get_db(); await langs_col.update_one({"name": lang}, {"$set": {"name": lang}}, upsert=True); invalidate_home_cache(); await m.reply(f"✅ ভাষা অ্যাড হয়েছে: **{lang}**")

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("add_lang_wait") & ~filters.regex(r"^/") & unique_msg)
async def handle_add_lang_text(c, m):
    lang = m.text.strip(); await get_db(); await langs_col.update_one({"name": lang}, {"$set": {"name": lang}}, upsert=True); admin_steps.pop(m.from_user.id, None); invalidate_home_cache(); await m.reply(f"✅ ভাষা অ্যাড হয়েছে: **{lang}**")

@app.on_message(filters.command("deletelanguage", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_deletelanguage(c, m):
    await get_db(); ls = await langs_col.find().to_list(100)
    if not ls: return await m.reply("❌ কোনো ভাষা সেভ করা নেই! উদাহরণ: `/setlanguage Bangla`")
    await m.reply("🗑 ডিলিট করতে ক্লিক করুন:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(f"❌ {l['name']}", callback_data=f"dellang_{l['_id']}")] for l in ls]))

@app.on_callback_query(filters.regex(r"^dellang_") & filters.user(ADMIN_ID) & unique_cb)
async def dellang_cb(c, q): await get_db(); await langs_col.delete_one({"_id": ObjectId(q.data.split("_")[1])}); invalidate_home_cache(); await q.message.edit_text("✅ ভাষা ডিলিট হয়েছে!")

def parse_schedule_datetime_bd(txt):
    s = re.sub(r"\s+", " ", str(txt or "").strip())
    fmts = [
        "%Y-%m-%d %H:%M", "%Y-%m-%d %I:%M %p", "%Y-%m-%d %H:%M:%S",
        "%d-%m-%Y %H:%M", "%d-%m-%Y %I:%M %p",
        "%d/%m/%Y %H:%M", "%d/%m/%Y %I:%M %p",
        "%Y/%m/%d %H:%M", "%Y-%m-%d"
    ]
    for fmt in fmts:
        try:
            dt_bd = datetime.strptime(s, fmt)
            dt_utc = dt_bd - timedelta(hours=6)
            ts = (dt_utc - datetime(1970, 1, 1)).total_seconds()
            disp = dt_bd.strftime("%d %b %Y, %I:%M %p (BD)")
            return ts, disp
        except:
            continue
    return None, None

@app.on_message(filters.command("addupcoming", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_addupcoming(c, m):
    txt = re.sub(r"^/addupcoming(?:@\w+)?\s*", "", m.text, count=1, flags=re.IGNORECASE).strip()
    if "|" in txt:
        title, rtime = [x.strip() for x in txt.split("|", 1)]
        await get_db(); conf = await get_config(); live_url = get_live_web_url(conf)
        pid = "upc_" + ''.join(random.choices(string.ascii_letters + string.digits, k=8))
        thumb = ""
        if m.reply_to_message and (m.reply_to_message.photo or m.reply_to_message.document):
            enc, mime, _, err = await extract_image_from_message(c, m.reply_to_message)
            if enc: thumb = await save_poster_to_mongo(db, pid, enc, mime, live_url)
        await upcoming_col.insert_one({"title": title, "release_time": rtime, "thumb_url": thumb, "scheduled": False, "created_at": datetime.utcnow().isoformat() + "Z"})
        invalidate_home_cache()
        return await m.reply(f"✅ আপকামিং নোটিশ অ্যাড হয়েছে!\n🎬 **{title}** | 🕒 {rtime}")

    admin_steps[m.from_user.id] = {"step": "upc_mode_pick"}
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("🚀 Auto-Post Movie (তারিখ অনুযায়ী অটো আপলোড)", callback_data="upcmode_movie")],
        [InlineKeyboardButton("📺 Auto-Post Series (তারিখ অনুযায়ী অটো আপলোড)", callback_data="upcmode_series")],
        [InlineKeyboardButton("📅 Simple Notice (শুধু টাইটেল + পোস্টার)", callback_data="upcmode_notice")],
        [InlineKeyboardButton("❌ বাতিল", callback_data="cmdrun_cancel")]
    ])
    await m.reply(
        "📅 **আপকামিং অপশন বেছে নিন:**\n\n"
        "• **Auto-Post Movie / Series:** আগে থেকেই ফাইল, পোস্টার ও নির্দিষ্ট **তারিখ-সময়** সেট করে রাখুন; সময় হলেই সাইট ও চ্যানেলে অটো আপলোড হয়ে যাবে!\n"
        "• **Simple Notice:** শুধু আপকামিং শিডিউল ঘোষণা।",
        reply_markup=kb
    )

@app.on_callback_query(filters.regex(r"^upcmode_") & filters.user(ADMIN_ID) & unique_cb)
async def upcmode_cb(c, q):
    mode = q.data.split("_", 1)[1]
    if mode == "notice":
        admin_steps[q.from_user.id] = {"step": "upc_title_time"}
        return await q.message.edit_text("📅 আপকামিং মুভি/সিরিজের নাম ও সময় লিখুন:\nউদাহরণ: `Bachelor Point Ep 140 | আজ সন্ধ্যা ৭টা`")
    is_sr = (mode == "series")
    admin_steps[q.from_user.id] = {
        "step": "upcsched_name", "content_type": "series" if is_sr else "movie",
        "categories": [], "category": "All", "language": "", "current_lang": "",
        "is_premium": False, "qualities": [], "seasons": [], "poster_b64": None,
        "poster_mime": "image/jpeg", "tg_thumb_id": None, "thumb_url": ""
    }
    lbl = "সিরিজের" if is_sr else "মুভির"
    await q.message.edit_text(f"🚀 **Scheduled Auto-Post ({'Series' if is_sr else 'Movie'})**\n\n১. **{lbl} নাম ও সাল দিন:**\nউদাহরণ: `Pushpa 3 2026`")

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("upcsched_name") & ~filters.regex(r"^/") & unique_msg)
async def handle_upcsched_name(c, m):
    st = admin_steps[m.from_user.id]
    n, y = parse_name_year(m.text, "")
    st["name"] = n; st["year"] = y; st["title"] = f"{n} ({y})" if y else n
    st["step"] = "upcsched_cat"
    mk, _ = await get_multi_cat_markup("upccat_tog", "upccat_all", "upccat_clr", "upccat_done", st["categories"])
    await m.reply(f"🎬 **{st['title']}**\n\n২. **Category সিলেক্ট করুন (একাধিক সিলেক্ট করা যাবে):**\n📌 নির্বাচিত: `{format_cats_str(st['categories'])}`", reply_markup=mk)

@app.on_callback_query(filters.regex(r"^upccat_") & filters.user(ADMIN_ID) & unique_cb)
async def upccat_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    cats = await get_categories_list(); sel = list(st.get("categories", []))
    if q.data.startswith("upccat_tog_"):
        idx = int(q.data.rsplit("_", 1)[1])
        if 0 <= idx < len(cats):
            cn = cats[idx]
            if cn in sel: sel.remove(cn)
            else: sel.append(cn)
        st["categories"] = sel; st["category"] = format_cats_str(sel)
        mk, _ = await get_multi_cat_markup("upccat_tog", "upccat_all", "upccat_clr", "upccat_done", sel)
        return await q.message.edit_text(f"🎬 **{st['title']}**\n\n২. **Category সিলেক্ট করুন:**\n📌 নির্বাচিত: `{st['category']}`", reply_markup=mk)
    elif q.data == "upccat_all":
        st["categories"] = list(cats); st["category"] = format_cats_str(cats)
        mk, _ = await get_multi_cat_markup("upccat_tog", "upccat_all", "upccat_clr", "upccat_done", st["categories"])
        return await q.message.edit_text(f"🎬 **{st['title']}**\n\n২. **Category সিলেক্ট করুন:**\n📌 নির্বাচিত: `{st['category']}`", reply_markup=mk)
    elif q.data == "upccat_clr":
        st["categories"] = []; st["category"] = "All"
        mk, _ = await get_multi_cat_markup("upccat_tog", "upccat_all", "upccat_clr", "upccat_done", [])
        return await q.message.edit_text(f"🎬 **{st['title']}**\n\n২. **Category সিলেক্ট করুন:**\n📌 নির্বাচিত: `All`", reply_markup=mk)
    elif q.data == "upccat_done":
        st["step"] = "upcsched_lang"; lm, _ = await get_lang_markup("upclang", "upclang_skip")
        return await q.message.edit_text(f"✅ Categories: **{st['category']}**\n\n৩. **Language** সিলেক্ট করুন:", reply_markup=lm)

@app.on_callback_query(filters.regex(r"^upclang_") & filters.user(ADMIN_ID) & unique_cb)
async def upclang_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    val = q.data.split("_")[1]
    if val == "skip": st["language"] = ""
    else:
        langs = await get_languages_list()
        st["language"] = langs[int(val)] if int(val) < len(langs) else ""
    st["current_lang"] = st["language"]
    st["step"] = "upcsched_poster"
    ps = "💎 Premium" if st.get("is_premium") else "👤 Regular"
    await q.message.edit_text(
        f"✅ Language: **{st['language'] or 'None'}**\n\n৪. 🖼 **ল্যান্ডস্কোপ (16:9) পোস্টার ছবি অথবা ছবির লিংক পাঠান:**\n🔰 টাইপ: **{ps}**",
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("💎 Toggle Premium/Regular", callback_data="upcprem_toggle")]])
    )

@app.on_callback_query(filters.regex(r"^upcprem_toggle$") & filters.user(ADMIN_ID) & unique_cb)
async def upcprem_toggle_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if st:
        st["is_premium"] = not st.get("is_premium", False)
        ps = "💎 Premium" if st["is_premium"] else "👤 Regular"
        await q.message.edit_text(
            f"✅ Language: **{st.get('language') or 'None'}**\n\n৪. 🖼 **ল্যান্ডস্কোপ (16:9) পোস্টার ছবি অথবা ছবির লিংক পাঠান:**\n🔰 টাইপ: **{ps}**",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("💎 Toggle Premium/Regular", callback_data="upcprem_toggle")]])
        )

async def show_upcsched_upload_prompt(mo, st, edit=True):
    langs = await get_languages_list()
    cur_l = st.get("current_lang", "")
    if st["content_type"] == "movie":
        st["step"] = "upcsched_qual"
        qs = ", ".join([f"{q['name']}({q.get('lang') or 'Def'})" for q in st.get("qualities", [])]) or "None"
        extra = [[InlineKeyboardButton(f"📅 Next: Set Publish Date ({len(st.get('qualities', []))})", callback_data="upcsched_setdate")]] if st.get("qualities") else None
        mk = get_quality_lang_markup("upcqual", "upcsched_setdate" if st.get("qualities") else None, "📅 Set Publish Date" if st.get("qualities") else "", None, langs=langs, cur_lang=cur_l, lang_prefix="upcqlang", extra_rows=extra)
        txt = f"৫. **Quality ও ভিডিও ফাইল দিন:**\n🌐 ভাষা: **{cur_l or 'Default'}**\n🎞 Added: `{qs}`"
    else:
        st["step"] = "upcsched_ssn"
        ns = len(st["seasons"]) + 1
        btns = [[InlineKeyboardButton(f"📺 Season {ns}", callback_data=f"upcssn_{ns}")]]
        for s in st["seasons"]:
            btns.append([InlineKeyboardButton(f"📂 Season {s['season_no']} ({len(s.get('episodes', []))} Eps)", callback_data=f"upcssn_{s['season_no']}")])
        if any(e.get("qualities") for s in st["seasons"] for e in s.get("episodes", [])):
            btns.append([InlineKeyboardButton("📅 Next: Set Publish Date ➡️", callback_data="upcsched_setdate")])
        mk = InlineKeyboardMarkup(btns)
        txt = f"৫. **Season নম্বর দিন** (যেমন: `1`):"
    if edit: await mo.edit_text(txt, reply_markup=mk)
    else: await mo.reply(txt, reply_markup=mk)

@app.on_message((filters.photo | filters.document) & filters.user(ADMIN_ID) & filters.private & is_in_step("upcsched_poster") & unique_msg)
async def handle_upcsched_poster(c, m):
    msg = await m.reply("⏳ পোস্টার প্রসেস হচ্ছে...")
    enc, mime, tg_fid, err = await extract_image_from_message(c, m)
    if err or not enc: return await msg.edit_text(err or "❌ ছবি ডাউনলোড করা যায়নি!")
    st = admin_steps.get(m.from_user.id)
    if not st: return
    st["poster_b64"] = enc; st["poster_mime"] = mime; st["tg_thumb_id"] = tg_fid
    await show_upcsched_upload_prompt(msg, st, edit=True)

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("upcsched_poster") & ~filters.regex(r"^/") & unique_msg)
async def handle_upcsched_poster_url(c, m):
    url = m.text.strip()
    if not url.startswith("http"): return await m.reply("❌ দয়া করে ছবি অথবা ইমেজ লিংক (`https://...`) পাঠান।")
    st = admin_steps.get(m.from_user.id)
    if not st: return
    st["thumb_url"] = url
    await show_upcsched_upload_prompt(m, st, edit=False)

@app.on_callback_query(filters.regex(r"^upcqlang_") & filters.user(ADMIN_ID) & unique_cb)
async def upcqlang_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    val = q.data.split("_", 1)[1]
    if val == "none": st["current_lang"] = ""
    else:
        langs = await get_languages_list(); idx = int(val)
        st["current_lang"] = langs[idx] if idx < len(langs) else ""
    if st["content_type"] == "movie":
        await show_upcsched_upload_prompt(q.message, st, edit=True)
    else:
        await show_upcsched_ep_quals(q.message, st, edit=True)

@app.on_callback_query(filters.regex(r"^upcqual_") & filters.user(ADMIN_ID) & unique_cb)
async def upcqual_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    val = q.data.split("_", 1)[1]
    if val == "custom":
        st["step"] = "upcsched_cq"; return await q.message.edit_text("✏️ কাস্টম কোয়ালিটির নাম লিখুন:")
    st["current_quality"] = val; st["step"] = "upcsched_mfile"
    await q.message.edit_text(f"📤 এবার **{val}** ভিডিও ফাইল পাঠান:")

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("upcsched_cq") & ~filters.regex(r"^/") & unique_msg)
async def handle_upcsched_cq(c, m):
    st = admin_steps[m.from_user.id]; st["current_quality"] = m.text.strip(); st["step"] = "upcsched_mfile"
    await m.reply(f"📤 এবার **{st['current_quality']}** ভিডিও ফাইল পাঠান:")

@app.on_message((filters.video | filters.document | filters.audio) & filters.user(ADMIN_ID) & filters.private & is_in_step("upcsched_mfile") & unique_msg)
async def handle_upcsched_mfile(c, m):
    st = admin_steps[m.from_user.id]; fid = m.video.file_id if m.video else (m.document.file_id if m.document else m.audio.file_id)
    st["qualities"].append({"name": st.get("current_quality", "HD"), "lang": st.get("current_lang", ""), "file_id": fid})
    await show_upcsched_upload_prompt(m, st, edit=False)

async def show_upcsched_ep_quals(mo, st, edit=True):
    st["step"] = "upcsched_epq"
    ssn = st["seasons"][st["cur_s_idx"]]; ep = ssn["episodes"][st["cur_e_idx"]]
    langs = await get_languages_list(); cur_l = st.get("current_lang", "")
    added = ", ".join([f"{q['name']}({q.get('lang') or 'Def'})" for q in ep.get("qualities", [])]) or "None"
    extra = [
        [InlineKeyboardButton("⏭ Next Episode", callback_data="upcep_next")],
        [InlineKeyboardButton("📅 Next: Set Publish Date ➡️", callback_data="upcsched_setdate")]
    ]
    mk = get_quality_lang_markup("upcsqual", None, "", None, langs=langs, cur_lang=cur_l, lang_prefix="upcqlang", extra_rows=extra)
    txt = f"📺 S{ssn['season_no']} | 🎬 E{ep['ep_no']}\n🌐 ভাষা: **{cur_l or 'Default'}**\n🎞 Added: `{added}`"
    if edit: await mo.edit_text(txt, reply_markup=mk)
    else: await mo.reply(txt, reply_markup=mk)

@app.on_callback_query(filters.regex(r"^upcssn_") & filters.user(ADMIN_ID) & unique_cb)
async def upcssn_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    sno = clean_season_no(q.data.split("_", 1)[1])
    si = next((i for i, s in enumerate(st["seasons"]) if s["season_no"] == sno), None)
    if si is None: st["seasons"].append({"season_no": sno, "episodes": []}); si = len(st["seasons"]) - 1
    st["cur_s_idx"] = si; st["step"] = "upcsched_epno"
    ne = len(st["seasons"][si]["episodes"]) + 1
    await q.message.edit_text(f"📺 Season {sno} — **Episode নম্বর দিন:**", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(f"🎬 Episode {ne}", callback_data=f"upcep_{ne}")]]))

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("upcsched_ssn") & ~filters.regex(r"^/") & unique_msg)
async def handle_upcsched_ssn_txt(c, m):
    st = admin_steps[m.from_user.id]; sno = clean_season_no(m.text.strip())
    si = next((i for i, s in enumerate(st["seasons"]) if s["season_no"] == sno), None)
    if si is None: st["seasons"].append({"season_no": sno, "episodes": []}); si = len(st["seasons"]) - 1
    st["cur_s_idx"] = si; st["step"] = "upcsched_epno"
    ne = len(st["seasons"][si]["episodes"]) + 1
    await m.reply(f"📺 Season {sno} — **Episode নম্বর দিন:**", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(f"🎬 Episode {ne}", callback_data=f"upcep_{ne}")]]))

@app.on_callback_query(filters.regex(r"^upcep_") & filters.user(ADMIN_ID) & unique_cb)
async def upcep_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    v = q.data.split("_", 1)[1]
    if v == "next":
        st["step"] = "upcsched_epno"; ne = len(st["seasons"][st["cur_s_idx"]]["episodes"]) + 1
        return await q.message.edit_text("🎬 পরবর্তী **Episode নম্বর দিন:**", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(f"🎬 Episode {ne}", callback_data=f"upcep_{ne}")]]))
    eno = clean_ep_no(v); eps = st["seasons"][st["cur_s_idx"]]["episodes"]
    ei = next((i for i, e in enumerate(eps) if e["ep_no"] == eno), None)
    if ei is None: eps.append({"ep_no": eno, "qualities": []}); ei = len(eps) - 1
    st["cur_e_idx"] = ei
    await show_upcsched_ep_quals(q.message, st, edit=True)

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("upcsched_epno") & ~filters.regex(r"^/") & unique_msg)
async def handle_upcsched_epno_txt(c, m):
    st = admin_steps[m.from_user.id]; eno = clean_ep_no(m.text.strip()); eps = st["seasons"][st["cur_s_idx"]]["episodes"]
    ei = next((i for i, e in enumerate(eps) if e["ep_no"] == eno), None)
    if ei is None: eps.append({"ep_no": eno, "qualities": []}); ei = len(eps) - 1
    st["cur_e_idx"] = ei
    await show_upcsched_ep_quals(m, st, edit=False)

@app.on_callback_query(filters.regex(r"^upcsqual_") & filters.user(ADMIN_ID) & unique_cb)
async def upcsqual_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    v = q.data.split("_", 1)[1]
    if v == "custom": st["step"] = "upcsched_scq"; return await q.message.edit_text("✏️ কাস্টম কোয়ালিটির নাম লিখুন:")
    st["current_quality"] = v; st["step"] = "upcsched_sfile"
    await q.message.edit_text(f"📤 এবার **{v}** এপিসোড ফাইল পাঠান:")

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("upcsched_scq") & ~filters.regex(r"^/") & unique_msg)
async def handle_upcsched_scq(c, m):
    st = admin_steps[m.from_user.id]; st["current_quality"] = m.text.strip(); st["step"] = "upcsched_sfile"
    await m.reply(f"📤 এবার **{st['current_quality']}** এপিসোড ফাইল পাঠান:")

@app.on_message((filters.video | filters.document | filters.audio) & filters.user(ADMIN_ID) & filters.private & is_in_step("upcsched_sfile") & unique_msg)
async def handle_upcsched_sfile(c, m):
    st = admin_steps[m.from_user.id]; fid = m.video.file_id if m.video else (m.document.file_id if m.document else m.audio.file_id)
    ep = st["seasons"][st["cur_s_idx"]]["episodes"][st["cur_e_idx"]]
    ep["qualities"].append({"name": st.get("current_quality", "HD"), "lang": st.get("current_lang", ""), "file_id": fid})
    await show_upcsched_ep_quals(m, st, edit=False)

@app.on_callback_query(filters.regex(r"^upcsched_setdate$") & filters.user(ADMIN_ID) & unique_cb)
async def upcsched_setdate_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    st["step"] = "upcsched_datetime"
    now_bd = (datetime.utcnow() + timedelta(hours=6) + timedelta(hours=2)).strftime("%Y-%m-%d %H:%M")
    await q.message.edit_text(
        f"🕒 **কবে ও কয়টায় অটো পোস্ট হবে তা লিখুন (বাংলাদেশ সময় অনুযায়ী):**\n\n"
        f"উদাহরণ:\n• `{now_bd}`\n• `2026-12-10 08:30 PM`\n• `10-12-2026 20:30`"
    )

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("upcsched_datetime") & ~filters.regex(r"^/") & unique_msg)
async def handle_upcsched_datetime(c, m):
    ts, disp = parse_schedule_datetime_bd(m.text)
    if not ts:
        return await m.reply("❌ তারিখ ও সময়ের ফরম্যাট বুঝতে পারিনি! এভাবে লিখুন:\n`2026-12-10 20:00` অথবা `10-12-2026 08:00 PM`")
    st = admin_steps.pop(m.from_user.id)
    await get_db(); conf = await get_config(); live_url = get_live_web_url(conf)
    target_id = ''.join(random.choices(string.ascii_letters + string.digits, k=8))
    thumb_url = st.get("thumb_url") or ""
    if st.get("poster_b64"):
        thumb_url = await save_poster_to_mongo(db, target_id, st["poster_b64"], st.get("poster_mime", "image/jpeg"), live_url)
    doc = {
        "scheduled": True, "published": False, "publish_at": ts, "target_id": target_id,
        "content_type": st["content_type"], "title": st["title"], "name": st["name"], "year": st.get("year", ""),
        "category": st.get("category", "All"), "categories": st.get("categories") or ["All"],
        "language": st.get("language", ""), "is_premium": st.get("is_premium", False),
        "qualities": st.get("qualities", []), "seasons": st.get("seasons", []),
        "thumb_url": thumb_url, "tg_thumb_id": st.get("tg_thumb_id"),
        "release_time": disp, "created_at": datetime.utcnow().isoformat() + "Z"
    }
    await upcoming_col.insert_one(doc)
    invalidate_home_cache()
    await m.reply(
        f"✅ **Scheduled Auto-Post সেভ হয়েছে!**\n\n"
        f"🎬 **{st['title']}** ({'Series' if st['content_type']=='series' else 'Movie'})\n"
        f"🕒 অটো পাবলিশ হবে: **{disp}**\n"
        f"_(সময় হওয়া পর্যন্ত এটি Upcoming সেকশনে দেখাবে, এবং সময় হলেই অটো সাইট ও চ্যানেলে পোস্ট হয়ে যাবে!)_"
    )

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("upc_title_time") & ~filters.regex(r"^/") & unique_msg)
async def handle_upc_text(c, m):
    title, rtime = [x.strip() for x in m.text.split("|", 1)] if "|" in m.text else (m.text.strip(), "Coming Soon")
    admin_steps[m.from_user.id] = {"step": "upc_photo", "title": title, "release_time": rtime}
    await m.reply("🖼 ল্যান্ডস্কোপ পোস্টার ছবি পাঠান:")

@app.on_message((filters.photo | filters.document) & filters.user(ADMIN_ID) & filters.private & is_in_step("upc_photo") & unique_msg)
async def handle_upc_photo(c, m):
    msg = await m.reply("⏳ আপকামিং পোস্টার অপ্টিমাইজ ও সেভ হচ্ছে...")
    try:
        enc, mime, _, err = await extract_image_from_message(c, m)
        if err or not enc:
            return await msg.edit_text(err or "❌ ছবি ডাউনলোড করা যায়নি, আবার ছবি পাঠান।")
        st = admin_steps.pop(m.from_user.id); await get_db(); conf = await get_config(); live_url = get_live_web_url(conf)
        pid = "upc_" + ''.join(random.choices(string.ascii_letters + string.digits, k=8))
        thumb = await save_poster_to_mongo(db, pid, enc, mime, live_url)
        await upcoming_col.insert_one({"title": st["title"], "release_time": st["release_time"], "thumb_url": thumb, "scheduled": False, "created_at": datetime.utcnow().isoformat() + "Z"})
        invalidate_home_cache()
        await msg.edit_text(f"✅ আপকামিং ও পোস্টার MongoDB-তে সেভ হয়েছে: **{st['title']}**")
    except Exception as e:
        await msg.edit_text(f"❌ এরর: `{e}`")

@app.on_message(filters.command("delupcoming", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_delupcoming(c, m):
    await get_db(); items = await upcoming_col.find().to_list(100)
    if not items: return await m.reply("❌ কোনো আপকামিং নেই! উদাহরণ: `/addupcoming KGF 3 | কাল রাত ৮টা`")
    await m.reply("🗑 ডিলিট করতে ক্লিক করুন:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(f"❌ {'🚀 ' if i.get('scheduled') else ''}{i['title'][:24]}", callback_data=f"delupc_{i['_id']}")] for i in items]))

@app.on_callback_query(filters.regex(r"^delupc_") & filters.user(ADMIN_ID) & unique_cb)
async def delupc_cb(c, q): await get_db(); await upcoming_col.delete_one({"_id": ObjectId(q.data.split("_")[1])}); invalidate_home_cache(); await q.message.edit_text("✅ ডিলিট হয়েছে!")

@app.on_message(filters.command("addzoonid", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_addzoonid(c, m):
    parts = m.text.split(None, 1)
    if len(parts) < 2: admin_steps[m.from_user.id] = {"step": "add_zone_wait"}; return await m.reply("🆔 আপনার Monetag Zone ID দিন:\nউদাহরণ: `12242829`")
    zid = parts[1].strip(); await get_db(); await zone_ids_col.update_one({"zone_id": zid}, {"$set": {"zone_id": zid}}, upsert=True); invalidate_home_cache(); await m.reply(f"✅ Zone ID অ্যাড হয়েছে: `{zid}`")

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("add_zone_wait") & ~filters.regex(r"^/") & unique_msg)
async def handle_add_zone_text(c, m):
    zid = m.text.strip(); await get_db(); await zone_ids_col.update_one({"zone_id": zid}, {"$set": {"zone_id": zid}}, upsert=True); admin_steps.pop(m.from_user.id, None); invalidate_home_cache(); await m.reply(f"✅ Zone ID অ্যাড হয়েছে: `{zid}`")

@app.on_message(filters.command("deletezoonid", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_deletezoonid(c, m):
    await get_db(); zids = await zone_ids_col.find().to_list(100)
    if not zids: return await m.reply("❌ কোনো Zone ID নেই! উদাহরণ: `/addzoonid 12242829`")
    await m.reply("🗑 ডিলিট করতে ক্লিক করুন:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(f"❌ {z['zone_id']}", callback_data=f"delzone_{z['_id']}")] for z in zids]))

@app.on_callback_query(filters.regex(r"^delzone_") & filters.user(ADMIN_ID) & unique_cb)
async def delzone_cb(c, q): await get_db(); await zone_ids_col.delete_one({"_id": ObjectId(q.data.split("_")[1])}); invalidate_home_cache(); await q.message.edit_text("✅ ডিলিট হয়েছে!")

async def save_telegram_join_task(c, m, target_raw, coin, custom_title=None, custom_link=None):
    await get_db()
    target = int(target_raw) if re.match(r"^-?\d+$", str(target_raw).strip()) else str(target_raw).strip()
    try:
        chat = await c.get_chat(target)
    except Exception as e:
        return await m.reply(f"❌ চ্যানেল/গ্রুপ পাওয়া যায়নি (`{target_raw}`)!\nবটকে আগে ওই চ্যানেল/গ্রুপে **Admin** বানিয়ে তারপর চেষ্টা করুন।\nError: `{e}`")
    is_admin = False
    try:
        me_mem = await c.get_chat_member(chat.id, "me")
        is_admin = me_mem.status in (enums.ChatMemberStatus.ADMINISTRATOR, enums.ChatMemberStatus.OWNER)
    except: pass
    invite_link = custom_link or ""
    if not invite_link:
        if getattr(chat, "username", None):
            invite_link = f"https://t.me/{chat.username}"
        elif getattr(chat, "invite_link", None):
            invite_link = chat.invite_link
        else:
            try: invite_link = await c.export_chat_invite_link(chat.id)
            except: pass
    if not invite_link:
        return await m.reply(f"❌ চ্যানেলের Invite Link পাওয়া যায়নি! বটকে Admin দিন অথবা এভাবে লিংক সহ দিন:\n`/tgtask {chat.id} | {chat.title or 'Join Channel'} | https://t.me/+invite | {coin}`")
    title = custom_title or getattr(chat, "title", None) or getattr(chat, "username", None) or "Join Telegram"
    await tasks_col.insert_one({
        "title": title,
        "task_type": "tg_join",
        "chat_id": str(chat.id),
        "zone_id": "",
        "link": invite_link,
        "coin": int(coin),
        "steps": 0
    })
    warn = "" if is_admin else "\n⚠️ **সতর্কতা:** বট এখনো ওই চ্যানেল/গ্রুপে Admin না হলে Verify কাজ করবে না—বটকে অবশ্যই Admin রাখবেন!"
    await m.reply(f"✅ **Telegram Join Task Added!**\n📢 **{title}** (`{chat.id}`)\n🔗 {invite_link}\n🪙 Reward: `{coin}` Coins{warn}")

@app.on_message(filters.command("tgtask", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_tgtask(c, m):
    clean = re.sub(r"^/tgtask(?:@\w+)?\s*", "", m.text, count=1, flags=re.IGNORECASE).strip()
    if not clean:
        admin_steps[m.from_user.id] = {"step": "tgtask_wait"}
        return await m.reply("📢 টেলিগ্রাম চ্যানেল/গ্রুপের **ID (বা @username) ও কয়েন** দিন:\nউদাহরণ: `-100123456789 50`\nঅথবা: `-100123456789 | My Channel | https://t.me/+abc | 50`\n\n⚠️ _বটকে ওই চ্যানেল/গ্রুপে অবশ্যই Admin থাকতে হবে!_")
    if "|" in clean:
        segs = [x.strip() for x in clean.split("|")]
        if len(segs) == 4 and segs[3].isdigit():
            return await save_telegram_join_task(c, m, segs[0], int(segs[3]), segs[1], segs[2])
        if len(segs) == 3 and segs[2].isdigit():
            return await save_telegram_join_task(c, m, segs[0], int(segs[2]), segs[1])
        if len(segs) == 2 and segs[1].isdigit():
            return await save_telegram_join_task(c, m, segs[0], int(segs[1]))
        return await m.reply("❌ উদাহরণ: `/tgtask -100123456789 50`")
    ps = clean.split()
    if len(ps) < 2 or not ps[-1].isdigit():
        return await m.reply("❌ **সঠিক নিয়ম ও উদাহরণ:**\n`/tgtask -100123456789 50`\nঅথবা `/tgtask @mychannel 50`")
    return await save_telegram_join_task(c, m, ps[0], int(ps[-1]))

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("tgtask_wait") & ~filters.regex(r"^/") & unique_msg)
async def handle_tgtask_wait(c, m):
    txt = m.text.strip(); admin_steps.pop(m.from_user.id, None)
    if "|" in txt:
        segs = [x.strip() for x in txt.split("|")]
        if len(segs) >= 4 and segs[3].isdigit(): return await save_telegram_join_task(c, m, segs[0], int(segs[3]), segs[1], segs[2])
        if len(segs) >= 2 and segs[-1].isdigit(): return await save_telegram_join_task(c, m, segs[0], int(segs[-1]), segs[1] if len(segs) > 2 else None)
    ps = txt.split()
    if len(ps) >= 2 and ps[-1].isdigit():
        return await save_telegram_join_task(c, m, ps[0], int(ps[-1]))
    await m.reply("❌ ভুল ফরম্যাট! উদাহরণ: `-100123456789 50`")

@app.on_message(filters.command("deltgtask", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_deltgtask(c, m):
    await get_db(); ts = await tasks_col.find({"task_type": "tg_join"}).to_list(100)
    if not ts: return await m.reply("❌ কোনো Telegram Join Task নেই! উদাহরণ: `/tgtask -100123456789 50`")
    btns = [[InlineKeyboardButton(f"❌ {t['title'][:24]} (+{t.get('coin',0)})", callback_data=f"deltask_{t['_id']}")] for t in ts]
    await m.reply("🗑 ডিলিট করতে ক্লিক করুন:", reply_markup=InlineKeyboardMarkup(btns))

def parse_duration_seconds(dur_str):
    m = re.match(r"^(\d+)\s*([a-zA-Z]+)$", dur_str.strip().lower())
    if not m: return None
    val, u = int(m.group(1)), m.group(2)
    if u.startswith("s"): return val
    if u.startswith("mi") or u == "m": return val * 60
    if u.startswith("h"): return val * 3600
    if u.startswith("d"): return val * 86400
    if u.startswith("w"): return val * 604800
    if u.startswith("mo"): return val * 2592000
    if u.startswith("y"): return val * 31536000
    return None

@app.on_message(filters.command("addredeem", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_addredeem(c, m):
    args = m.text.split()
    if len(args) < 4: return await m.reply("❌ **সঠিক নিয়ম ও উদাহরণ:**\n• প্রিমিয়াম কোড: `/addredeem 1day 10 VIP10`\n• কয়েন কোড: `/addredeem 50 10 COIN50`")
    dur, lim_str, code = args[1], args[2], args[3]
    try: lim = int(lim_str)
    except: return await m.reply("❌ Limit অবশ্যই সংখ্যা হতে হবে! উদাহরণ: `/addredeem 1day 10 VIP10`")
    await get_db(); secs = parse_duration_seconds(dur)
    if secs:
        await coupons_col.insert_one({"code": code, "limit": lim, "used_by": [], "is_premium_code": True, "duration_seconds": secs, "duration_label": dur})
        await m.reply(f"✅ **Premium Code Created!**\n🎟 Code: `{code}` | ⏳ `{dur}` | 👥 Limit: `{lim}`")
    elif dur.isdigit():
        await coupons_col.insert_one({"code": code, "limit": lim, "used_by": [], "is_random": False, "coins": int(dur)})
        await m.reply(f"✅ **Coin Code Created!**\n🎟 Code: `{code}` | 🪙 `{dur}` | 👥 Limit: `{lim}`")
    else: await m.reply("❌ Duration সঠিক নয়! উদাহরণ: `1day`, `7days`, `1month`, `12h` অথবা কয়েন `50`")

@app.on_message(filters.command("premiumuserlist", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_premiumuserlist(c, m):
    await get_db(); pu = await users_col.find({"premium_until": {"$gt": datetime.now()}}).to_list(None)
    if not pu: return await m.reply("👤 বর্তমানে কোনো Premium User নেই।")
    txt = f"💎 **Premium Users ({len(pu)}):**\n\n"; btns = []
    for u in pu[:30]:
        txt += f"• **{u.get('name','User')}** (`{u['_id']}`) — ⏳ {get_expiry_str(u.get('premium_until')) or 'Active'}\n"
        btns.append([InlineKeyboardButton(f"🗑 Remove {u.get('name','User')} ({u['_id']})", callback_data=f"delpremu_{u['_id']}")])
    await m.reply(txt, reply_markup=InlineKeyboardMarkup(btns))

@app.on_callback_query(filters.regex(r"^delpremu_") & filters.user(ADMIN_ID) & unique_cb)
async def delpremu_cb(c, q):
    uid = int(q.data.split("_")[1]); await get_db(); await users_col.update_one({"_id": uid}, {"$set": {"premium_until": None}})
    await q.answer("✅ Removed!", show_alert=True); await q.message.edit_text(f"✅ User `{uid}` রিমুভ হয়েছে!")

@app.on_message(filters.command(["deletepremium", "delpremium"], case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_deletepremium(c, m):
    args = m.text.split()
    if len(args) < 2 or not args[1].isdigit(): return await m.reply("❌ **সঠিক নিয়ম ও উদাহরণ:**\n`/deletepremium 12345678`")
    await get_db(); await users_col.update_one({"_id": int(args[1])}, {"$set": {"premium_until": None}}); await m.reply(f"✅ User `{args[1]}` এর প্রিমিয়াম রিমুভ হয়েছে!")
# ==========================================
# 7. MOVIES WORKFLOW (UNLIMITED MULTI-CATEGORY + DUPLICATE CHECK + MULTI-LANGUAGE + REVIEW & CONFIRM)
# ==========================================
async def show_mv_cat_prompt(mo, st, edit=True):
    st["step"] = "mv_cat"
    mk, _ = await get_multi_cat_markup("mvcat_tog", "mvcat_all", "mvcat_clr", "mvcat_done", st.get("categories", []))
    sel_txt = format_cats_str(st.get("categories", []))
    txt = f"🎬 **{st['name']} {st.get('year','')}**\n\n১. **Category সিলেক্ট করুন (একাধিক / আনলিমিটেড সিলেক্ট করতে পারবেন):**\n📌 নির্বাচিত: `{sel_txt}`"
    if edit: await mo.edit_text(txt, reply_markup=mk)
    else: await mo.reply(txt, reply_markup=mk)

async def show_mv_poster_prompt(mo, st, edit=True):
    st["step"] = "mv_poster"; ps = "💎 Premium" if st.get("is_premium") else "👤 Regular"
    txt = f"✅ Language: **{st.get('language') or 'None'}**\n\n৩. 🖼 **ল্যান্ডস্কোপ (16:9) পোস্টার ছবি অথবা ছবির লিংক পাঠান**\n_(আপনার MongoDB ও সাইট URL-এ দ্রুত কম্প্রেস হয়ে হোস্ট হবে)_\n🔰 টাইপ: **{ps}**"
    kb = InlineKeyboardMarkup([[InlineKeyboardButton("💎 Toggle Premium/Regular", callback_data="mvprem_toggle")], [InlineKeyboardButton("⬅️ Back to Language", callback_data="mvback_lang")]])
    if edit: await mo.edit_text(txt, reply_markup=kb)
    else: await mo.reply(txt, reply_markup=kb)

async def show_mv_qual_prompt(mo, st, edit=True, prefix_msg="৪. এবার ভাষা ও **Quality** সিলেক্ট করে ভিডিও ফাইল দিন:"):
    st["step"] = "mv_qual_wait"
    langs = await get_languages_list()
    cur_l = st.get("current_lang", "")
    qs = ", ".join([f"{q['name']}({q.get('lang') or 'Def'})" for q in st.get("qualities", [])]) or "None"
    extra = [[InlineKeyboardButton(f"👁 Review & Confirm ({len(st.get('qualities', []))})", callback_data="mvrev")]] if st.get("qualities") else None
    mk = get_quality_lang_markup("mvqual", "mvrev", "👁 Review & Confirm", "mvback_poster", langs=langs, cur_lang=cur_l, lang_prefix="mvqlang", extra_rows=extra)
    txt = f"{prefix_msg}\n\n🌐 নির্বাচিত ভাষা: **{cur_l or 'Default'}**\n🎞 স্টেইজ করা কোয়ালিটি ({len(st.get('qualities', []))}): `{qs}`\n_(Confirm না করা পর্যন্ত সাইটে এড হবে না)_"
    if edit: await mo.edit_text(txt, reply_markup=mk)
    else: await mo.reply(txt, reply_markup=mk)

async def start_movie_flow_with_dup_check(m, uid, name, year):
    dups = await find_duplicate_files(name, year, is_series=False)
    st = {
        "step": "mv_cat", "name": name, "year": year,
        "categories": [], "category": "All", "qualities": [],
        "is_premium": False, "thumb_url": None, "poster_b64": None,
        "poster_mime": "image/jpeg", "tg_thumb_id": None, "current_lang": "",
        "is_series": False
    }
    if dups:
        st["step"] = "dup_confirm"
        admin_steps[uid] = st
        lines = "\n".join([f"• **{d.get('title')}** [`{d['_id']}`]" for d in dups[:5]])
        btns = [[InlineKeyboardButton(f"✏️ Edit Existing: {d.get('title','')[:22]}", callback_data=f"edmvpick_{d['_id']}")] for d in dups[:3]]
        btns.append([InlineKeyboardButton("➕ তবুও নতুন হিসেবে এড করুন", callback_data="dup_proceed_mv")])
        btns.append([InlineKeyboardButton("❌ বাতিল করুন", callback_data="cmdrun_cancel")])
        return await m.reply(
            f"⚠️ **সতর্কতা: এই নামের মুভি আগে থেকেই সাইটে রয়েছে!**\n\n{lines}\n\n"
            f"আপনি কি আগের মুভিটি এডিট করতে চান, নাকি নতুন হিসেবে এড করবেন?",
            reply_markup=InlineKeyboardMarkup(btns)
        )
    admin_steps[uid] = st
    await show_mv_cat_prompt(m, st, edit=False)

@app.on_callback_query(filters.regex(r"^dup_proceed_(mv|sr)$") & filters.user(ADMIN_ID) & unique_cb)
async def dup_proceed_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    kind = q.data.rsplit("_", 1)[1]
    if kind == "mv":
        await show_mv_cat_prompt(q.message, st, edit=True)
    else:
        await show_sr_cat_prompt(q.message, st, edit=True)

@app.on_message(filters.command("movies", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_movies(c, m):
    name, year = parse_name_year(m.text, "/movies")
    if not name: admin_steps[m.from_user.id] = {"step": "mv_name_year"}; return await m.reply("🎬 **মুভির নাম ও সাল দিন:**\nউদাহরণ: `RRR 2024`")
    await start_movie_flow_with_dup_check(m, m.from_user.id, name, year)

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("mv_name_year") & ~filters.regex(r"^/") & unique_msg)
async def handle_mv_name_year(c, m):
    name, year = parse_name_year(m.text, "")
    await start_movie_flow_with_dup_check(m, m.from_user.id, name, year)

@app.on_callback_query(filters.regex(r"^mvback_") & filters.user(ADMIN_ID) & unique_cb)
async def mvback_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    target = q.data.split("_", 1)[1]
    if target == "cat":
        return await show_mv_cat_prompt(q.message, st, edit=True)
    elif target == "lang":
        st["step"] = "mv_lang"; lm, _ = await get_lang_markup("mvlang", "mvlang_skip", "mvback_cat")
        return await q.message.edit_text(f"✅ Categories: **{format_cats_str(st.get('categories', []))}**\n\n২. **Language** সিলেক্ট করুন:", reply_markup=lm)
    elif target == "poster":
        return await show_mv_poster_prompt(q.message, st, edit=True)
    elif target == "qual":
        return await show_mv_qual_prompt(q.message, st, edit=True)

@app.on_callback_query(filters.regex(r"^mvcat_") & filters.user(ADMIN_ID) & unique_cb)
async def mvcat_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    cats = await get_categories_list()
    sel = list(st.get("categories", []))
    if q.data.startswith("mvcat_tog_"):
        idx = int(q.data.rsplit("_", 1)[1])
        if 0 <= idx < len(cats):
            cn = cats[idx]
            if cn in sel: sel.remove(cn)
            else: sel.append(cn)
        st["categories"] = sel
        st["category"] = format_cats_str(sel)
        await q.answer(f"নির্বাচিত: {len(sel)}টি")
        return await show_mv_cat_prompt(q.message, st, edit=True)
    elif q.data == "mvcat_all":
        st["categories"] = list(cats)
        st["category"] = format_cats_str(cats)
        await q.answer(f"✅ সব ({len(cats)}টি) সিলেক্ট হয়েছে!")
        return await show_mv_cat_prompt(q.message, st, edit=True)
    elif q.data == "mvcat_clr":
        st["categories"] = []
        st["category"] = "All"
        await q.answer("🗑 ক্লিয়ার করা হয়েছে!")
        return await show_mv_cat_prompt(q.message, st, edit=True)
    elif q.data in ("mvcat_done", "mvcat_skip"):
        st["category"] = format_cats_str(sel)
        st["step"] = "mv_lang"; lm, _ = await get_lang_markup("mvlang", "mvlang_skip", "mvback_cat")
        return await q.message.edit_text(f"✅ Categories: **{st['category']}**\n\n২. **Language** সিলেক্ট করুন:", reply_markup=lm)

@app.on_callback_query(filters.regex(r"^mvlang_") & filters.user(ADMIN_ID) & unique_cb)
async def mvlang_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    val = q.data.split("_")[1]
    if val == "skip": st["language"] = ""
    else: langs = await get_languages_list(); st["language"] = langs[int(val)] if int(val) < len(langs) else ""
    st["current_lang"] = st["language"]
    await show_mv_poster_prompt(q.message, st, edit=True)

@app.on_callback_query(filters.regex(r"^mvqlang_") & filters.user(ADMIN_ID) & unique_cb)
async def mvqlang_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    val = q.data.split("_", 1)[1]
    if val == "none": st["current_lang"] = ""
    else:
        langs = await get_languages_list(); idx = int(val)
        st["current_lang"] = langs[idx] if idx < len(langs) else ""
    await q.answer(f"🌐 ভাষা: {st['current_lang'] or 'Default'}")
    await show_mv_qual_prompt(q.message, st, edit=True)

@app.on_callback_query(filters.regex(r"^mvprem_toggle$") & filters.user(ADMIN_ID) & unique_cb)
async def mvprem_toggle_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if st:
        st["is_premium"] = not st.get("is_premium", False)
        await show_mv_poster_prompt(q.message, st, edit=True)

@app.on_message((filters.photo | filters.document) & filters.user(ADMIN_ID) & filters.private & is_in_step("mv_poster") & unique_msg)
async def handle_mv_poster(c, m):
    msg = await m.reply("⏳ ল্যান্ডস্কোপ পোস্টার অপ্টিমাইজ করা হচ্ছে...")
    try:
        enc, mime, tg_fid, err = await extract_image_from_message(c, m)
        if err or not enc:
            return await msg.edit_text(f"{err or '❌ পোস্টার রিসিভ করা যায়নি!'} দয়া করে আবার ছবি পাঠান।")
        st = admin_steps.get(m.from_user.id)
        if not st: return await msg.edit_text("❌ সেশন এক্সপায়ার হয়েছে! আবার `/movies` দিন।")
        st["poster_b64"] = enc; st["poster_mime"] = mime; st["tg_thumb_id"] = tg_fid
        await show_mv_qual_prompt(msg, st, edit=True, prefix_msg="✅ **পোস্টার রেডি!**\n\n৪. এবার ভাষা ও **Quality** সিলেক্ট করে ভিডিও ফাইল দিন:")
    except Exception as e:
        await msg.edit_text(f"❌ পোস্টার এরর: `{e}`")

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("mv_poster") & ~filters.regex(r"^/") & unique_msg)
async def handle_mv_poster_url(c, m):
    url = m.text.strip()
    if not url.startswith("http"):
        return await m.reply("❌ দয়া করে একটি ল্যান্ডস্কোপ ছবি (Photo) অথবা সঠিক ইমেজ লিংক (`https://...`) পাঠান।")
    msg = await m.reply("⏳ ইমেজ লিংক প্রসেস হচ্ছে...")
    try:
        st = admin_steps.get(m.from_user.id)
        if not st: return await msg.edit_text("❌ সেশন এক্সপায়ার হয়েছে! আবার `/movies` দিন।")
        try:
            r = await asyncio.to_thread(requests.get, url, timeout=10)
            ct = r.headers.get("Content-Type", "image/jpeg").split(";")[0].strip()
            if r.status_code == 200 and r.content and len(r.content) <= 10 * 1024 * 1024 and ct.startswith("image/"):
                raw_c, mime_c = await asyncio.to_thread(_compress_cover_bytes_sync, r.content, "image/jpeg" if ct == "image/jpg" else ct)
                st["poster_b64"] = base64.b64encode(raw_c).decode("utf-8")
                st["poster_mime"] = mime_c
            else:
                st["thumb_url"] = url
        except:
            st["thumb_url"] = url
        await show_mv_qual_prompt(msg, st, edit=True, prefix_msg="✅ **পোস্টার লিংক রেডি!**\n\n৪. এবার ভাষা ও **Quality** সিলেক্ট করে ভিডিও ফাইল দিন:")
    except Exception as e:
        await msg.edit_text(f"❌ এরর: `{e}`")

@app.on_callback_query(filters.regex(r"^mvqual_") & filters.user(ADMIN_ID) & unique_cb)
async def mvqual_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    val = q.data.split("_", 1)[1]
    if val == "custom":
        st["step"] = "mv_custom_qname"
        return await q.message.edit_text("✏️ কাস্টম কোয়ালিটির নাম লিখুন:\nউদাহরণ: `1080p HEVC`", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Quality", callback_data="mvback_qual")]]))
    st["current_quality"] = val; st["step"] = "mv_qual_file"
    await q.message.edit_text(f"📤 এবার **{val}** [🌐 {st.get('current_lang') or 'Default'}] ফাইল পাঠান:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Quality", callback_data="mvback_qual")]]))

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("mv_custom_qname") & ~filters.regex(r"^/") & unique_msg)
async def handle_mv_custom_qname(c, m):
    st = admin_steps[m.from_user.id]; st["current_quality"] = m.text.strip(); st["step"] = "mv_qual_file"
    await m.reply(f"📤 এবার **{st['current_quality']}** [🌐 {st.get('current_lang') or 'Default'}] ফাইল পাঠান:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Quality", callback_data="mvback_qual")]]))

@app.on_message((filters.video | filters.document | filters.audio) & filters.user(ADMIN_ID) & filters.private & is_in_step("mv_qual_file") & unique_msg)
async def handle_mv_qual_file(c, m):
    st = admin_steps[m.from_user.id]; f_id = m.video.file_id if m.video else (m.document.file_id if m.document else m.audio.file_id)
    q_name = st.get("current_quality", "HD"); q_lang = st.get("current_lang", "")
    st["qualities"].append({"name": q_name, "lang": q_lang, "file_id": f_id})
    await show_mv_qual_prompt(m, st, edit=False, prefix_msg=f"✅ **{q_name}** [🌐 {q_lang or 'Default'}] অস্থায়ীভাবে যুক্ত হয়েছে!")

async def render_mv_review(mo, st, edit=True):
    ft = f"{st['name']} ({st['year']})" if st.get("year") else st["name"]
    qs = st.get("qualities", [])
    q_lines = "\n".join([f"  `{i+1}.` 🎬 **{x['name']}** — 🌐 `{x.get('lang') or 'Default'}`" for i, x in enumerate(qs)]) or "  ⚠️ কোনো ফাইল নেই!"
    cats_disp = format_cats_str(st.get("categories", []))
    txt = (
        f"👁 **Review & Confirm Movie (সাইটে এখনো সেভ হয়নি):**\n\n"
        f"🎬 Title: **{ft}**\n"
        f"📂 Categories: `{cats_disp}` | 🌐 Default Lang: `{st.get('language') or 'None'}`\n"
        f"🔰 Type: `{'💎 VIP' if st.get('is_premium') else '👤 Regular'}` | 🖼 Poster: `{'Ready' if (st.get('poster_b64') or st.get('thumb_url')) else 'None'}`\n\n"
        f"🎞 **Staged Qualities ({len(qs)}):**\n{q_lines}\n\n"
        f"👇 ভুল থাকলে নিচে ক্লিক করে ডিলিট করুন অথবা **Confirm** চাপুন:"
    )
    btns = [[InlineKeyboardButton(f"🗑 Remove #{i+1}: {x['name']} ({x.get('lang') or 'Def'})", callback_data=f"mvrmq_{i}")] for i, x in enumerate(qs)]
    btns.append([InlineKeyboardButton("➕ Add / Edit Quality", callback_data="mvback_qual")])
    btns.append([InlineKeyboardButton("✅ Confirm & Save to Site", callback_data="mvsave_final")])
    btns.append([InlineKeyboardButton("❌ Cancel All", callback_data="cmdrun_cancel")])
    if edit: await mo.edit_text(txt, reply_markup=InlineKeyboardMarkup(btns))
    else: await mo.reply(txt, reply_markup=InlineKeyboardMarkup(btns))

@app.on_callback_query(filters.regex(r"^mvrev$") & filters.user(ADMIN_ID) & unique_cb)
async def mvrev_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    await render_mv_review(q.message, st, edit=True)

@app.on_callback_query(filters.regex(r"^mvrmq_") & filters.user(ADMIN_ID) & unique_cb)
async def mvrmq_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    idx = int(q.data.split("_")[1])
    if 0 <= idx < len(st.get("qualities", [])):
        rem = st["qualities"].pop(idx)
        await q.answer(f"🗑 {rem['name']} রিমুভ হয়েছে!")
    await render_mv_review(q.message, st, edit=True)

async def finalize_save_movie(c, uid, msg_obj):
    st = admin_steps.pop(uid, None)
    if not st: return
    try:
        await msg_obj.edit_text("⏳ MongoDB-তে মুভি ও পোস্টার সেভ হচ্ছে...")
        short_id = ''.join(random.choices(string.ascii_letters + string.digits, k=8))
        target_db = await pick_least_used_db_async()
        conf = await get_config(); live_url = get_live_web_url(conf)
        thumb_url = ""
        if st.get("poster_b64"):
            thumb_url = await save_poster_to_mongo(target_db, short_id, st["poster_b64"], st.get("poster_mime", "image/jpeg"), live_url)
        elif st.get("thumb_url"):
            thumb_url = st["thumb_url"]
        ft = f"{st['name']} ({st['year']})" if st.get("year") else st["name"]
        cats_list = [x for x in st.get("categories", []) if x and x != "All"]
        cat_str = ", ".join(cats_list) if cats_list else st.get("category", "All")
        nm = {
            "_id": short_id, "type": "movie", "title": ft, "name": st["name"], "year": st.get("year", ""),
            "category": cat_str, "categories": cats_list or ([cat_str] if cat_str != "All" else ["All"]),
            "language": st.get("language", ""), "is_premium": st.get("is_premium", False),
            "file_id": st["qualities"][0]["file_id"] if st.get("qualities") else None,
            "qualities": st.get("qualities", []), "thumb_url": thumb_url, "tg_thumb_id": st.get("tg_thumb_id"),
            "pinned": False, "ratings": [], "created_at": datetime.utcnow().isoformat() + "Z",
            "views": 0, "likes": [], "comments": []
        }
        await target_db["files"].insert_one(nm); invalidate_home_cache()
        asyncio.create_task(notify_new_post(c, nm, conf))
        await msg_obj.edit_text(f"✅ **মুভি ও পোস্টার MongoDB-তে সেভ হয়েছে!**\n🎬 **{ft}** | 🆔 `{short_id}`\n📂 Categories: `{cat_str}`\n🖼 Poster URL: `{thumb_url or 'None'}`")
    except Exception as e:
        traceback.print_exc()
        await msg_obj.edit_text(f"❌ সেভ করতে সমস্যা হয়েছে: `{e}`")

@app.on_callback_query(filters.regex(r"^mvsave_final$") & filters.user(ADMIN_ID) & unique_cb)
async def mvsave_final_cb(c, q): await finalize_save_movie(c, q.from_user.id, q.message)

async def search_files_list(is_series, raw_query):
    qflt = {"type": "series"} if is_series else {"type": {"$ne": "series"}}
    all_docs = await get_all_files_across_dbs(qflt, {"branded_covers": 0, "non_video_fids": 0})
    raw = (raw_query or "").strip()
    if not raw:
        return all_docs
    name, year = parse_name_year(raw, "")
    nq = (name or raw).lower().strip()
    nq_lat = bn_to_latin(nq)
    res = []
    for d in all_docs:
        title = str(d.get("title", "")).lower()
        dname = str(d.get("name", "")).lower()
        dyear = str(d.get("year", "")).lower()
        dcat = ", ".join(get_doc_categories(d)).lower()
        did = str(d.get("_id", "")).lower()
        t_lat = bn_to_latin(title)
        match_txt = (nq in title or nq in dname or nq == did or nq in dcat or (len(nq_lat) >= 3 and nq_lat in t_lat))
        if match_txt and (not year or year.lower() in title or year.lower() == dyear):
            res.append(d)
    return res

async def send_edit_search_page(mq, uid, is_series, query, page=0, edit=True):
    docs = await search_files_list(is_series, query)
    kind = "সিরিজ" if is_series else "মুভি"
    pick_pfx = "edsrpick" if is_series else "edmvpick"
    page_pfx = "edsrpage" if is_series else "edmvpage"
    again_cb = "edsragain" if is_series else "edmvagain"
    admin_steps[uid] = {
        "step": "edsr_search_wait" if is_series else "edmv_search_wait",
        "search_query": query
    }
    if not docs:
        txt = f"❌ `{query}` নামে কোনো {kind} পাওয়া যায়নি!\n\n🔍 অন্য কোনো নাম লিখে পাঠান অথবা নিচের বাটনে চাপ দিন:"
        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton(f"📋 সব {kind} দেখুন", callback_data=f"{page_pfx}_all_0")],
            [InlineKeyboardButton("❌ বাতিল", callback_data="edsearch_cancel")]
        ])
        return await (mq.message.edit_text(txt, reply_markup=kb) if edit else mq.reply(txt, reply_markup=kb))

    if len(docs) == 1 and query:
        admin_steps.pop(uid, None)
        if is_series:
            return await show_edit_series_panel(mq, str(docs[0]["_id"]), edit=edit)
        return await show_edit_movie_panel(mq, str(docs[0]["_id"]), edit=edit)

    pp = 10
    total_pages = max(1, (len(docs) + pp - 1) // pp)
    page = max(0, min(page, total_pages - 1))
    st = page * pp
    ch = docs[st:st + pp]
    btns = [[InlineKeyboardButton(f"✏️ {d['title'][:32]} [{d['_id']}]", callback_data=f"{pick_pfx}_{d['_id']}")] for d in ch]
    nav = []
    mode_tag = "q" if query else "all"
    if page > 0:
        nav.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"{page_pfx}_{mode_tag}_{page-1}"))
    if st + pp < len(docs):
        nav.append(InlineKeyboardButton("Next ➡️", callback_data=f"{page_pfx}_{mode_tag}_{page+1}"))
    if nav:
        btns.append(nav)
    btns.append([
        InlineKeyboardButton("🔍 নতুন সার্চ", callback_data=again_cb),
        InlineKeyboardButton("❌ বাতিল", callback_data="edsearch_cancel")
    ])
    header = f"🔍 **'{query}' এর {kind} ফলাফল**" if query else f"📋 **সকল {kind} তালিকা**"
    txt = f"{header} (মোট: {len(docs)} টি | পেজ {page+1}/{total_pages}):\n\n👇 এডিট করতে {kind}-তে ক্লিক করুন (অথবা সরাসরি নতুন নাম লিখুন):"
    if edit:
        await mq.message.edit_text(txt, reply_markup=InlineKeyboardMarkup(btns))
    else:
        await mq.reply(txt, reply_markup=InlineKeyboardMarkup(btns))

@app.on_callback_query(filters.regex(r"^edsearch_cancel$") & filters.user(ADMIN_ID) & unique_cb)
async def edsearch_cancel_cb(c, q):
    admin_steps.pop(q.from_user.id, None)
    await q.message.edit_text("✅ সার্চ বাতিল করা হয়েছে!")

@app.on_message(filters.command("deletedmovies", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_deleted_movies(c, m):
    raw_arg = re.sub(r"^/\w+(?:@\w+)?\s*", "", (m.text or "").strip(), count=1)
    if raw_arg:
        admin_steps[m.from_user.id] = {"step": "delmv_search_wait", "del_query": raw_arg}
        return await send_del_page(m, {"type": {"$ne": "series"}}, "delmv", 0, edit=False, query=raw_arg)
    admin_steps.pop(m.from_user.id, None)
    await send_del_page(m, {"type": {"$ne": "series"}}, "delmv", 0, edit=False)

async def send_del_page(mq, qflt, pfx, page=0, edit=True, query=""):
    is_series = (pfx == "delsr")
    docs = await search_files_list(is_series, query) if query else await get_all_files_across_dbs(qflt, {"_id": 1, "title": 1})
    srch_cb = "delsrsrch" if is_series else "delmvsrch"
    if not docs:
        txt = f"❌ `{query}` নামে কোনো আইটেম পাওয়া যায়নি!" if query else "❌ কোনো আইটেম নেই!"
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("🔍 আবার সার্চ করুন", callback_data=srch_cb)], [InlineKeyboardButton("❌ বাতিল", callback_data="edsearch_cancel")]]) if query else None
        return await (mq.message.edit_text(txt, reply_markup=kb) if edit else mq.reply(txt, reply_markup=kb))
    pp = 10
    total_pages = max(1, (len(docs) + pp - 1) // pp)
    page = max(0, min(page, total_pages - 1))
    st = page * pp
    ch = docs[st:st + pp]
    btns = [[InlineKeyboardButton("🔍 নাম দিয়ে সার্চ করুন", callback_data=srch_cb)]]
    btns += [[InlineKeyboardButton(f"🗑 {d['title'][:32]} [{d['_id']}]", callback_data=f"{pfx}_{d['_id']}_{page}")] for d in ch]
    nav = []
    if page > 0: nav.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"{pfx}pg_{page-1}"))
    if st + pp < len(docs): nav.append(InlineKeyboardButton("Next ➡️", callback_data=f"{pfx}pg_{page+1}"))
    if nav: btns.append(nav)
    txt = f"🗑 **ডিলিট লিস্ট {'(সার্চ: ' + query + ') ' if query else ''}(Total: {len(docs)} | পেজ {page+1}/{total_pages}):**"
    if edit: await mq.message.edit_text(txt, reply_markup=InlineKeyboardMarkup(btns))
    else: await mq.reply(txt, reply_markup=InlineKeyboardMarkup(btns))

@app.on_callback_query(filters.regex(r"^delmvsrch$") & filters.user(ADMIN_ID) & unique_cb)
async def delmvsrch_cb(c, q):
    admin_steps[q.from_user.id] = {"step": "delmv_search_wait"}
    await q.message.edit_text("🔍 **যে মুভি ডিলিট করতে চান, তার নাম লিখুন:**\nউদাহরণ: `RRR` অথবা `2024`", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data="edsearch_cancel")]]))

@app.on_message(filters.text & filters.user(ADMIN_ID) & is_in_step("delmv_search_wait") & ~filters.regex(r"^/") & unique_msg)
async def handle_delmv_search(c, m):
    q_txt = m.text.strip()
    admin_steps[m.from_user.id] = {"step": "delmv_search_wait", "del_query": q_txt}
    await send_del_page(m, {"type": {"$ne": "series"}}, "delmv", 0, edit=False, query=q_txt)

@app.on_callback_query(filters.regex(r"^delmvpg_") & filters.user(ADMIN_ID) & unique_cb)
async def delmvpg_cb(c, q):
    cur_q = admin_steps.get(q.from_user.id, {}).get("del_query", "")
    await send_del_page(q, {"type": {"$ne": "series"}}, "delmv", int(q.data.split("_")[1]), edit=True, query=cur_q)

@app.on_callback_query(filters.regex(r"^delmv_") & filters.user(ADMIN_ID) & unique_cb)
async def delmv_cb(c, q):
    _, rest = q.data.split("_", 1)
    f_id, pg = rest.rsplit("_", 1)
    doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
    if doc is not None and tdb is not None:
        await tdb["files"].delete_one({"_id": doc["_id"]})
        for dx in await get_extra_dbs_async():
            try: await dx["posters"].delete_one({"_id": f_id})
            except: pass
        poster_cache_del(f_id)
        invalidate_home_cache()
        await q.answer(f"✅ {doc['title']} ডিলিট হয়েছে!", show_alert=True)
    cur_q = admin_steps.get(q.from_user.id, {}).get("del_query", "")
    await send_del_page(q, {"type": {"$ne": "series"}}, "delmv", int(pg), edit=True, query=cur_q)

@app.on_message(filters.command(["editemovies", "editmovies"], case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_edit_movies(c, m):
    raw_arg = re.sub(r"^/\w+(?:@\w+)?\s*", "", (m.text or "").strip(), count=1)
    if not raw_arg:
        admin_steps[m.from_user.id] = {"step": "edmv_search_wait"}
        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("📋 সব মুভি দেখুন (Page by Page)", callback_data="edmvpage_all_0")],
            [InlineKeyboardButton("❌ বাতিল", callback_data="edsearch_cancel")]
        ])
        return await m.reply("🔍 **যে মুভি এডিট করতে চান, তার নাম, সাল বা আইডি লিখুন:**\nউদাহরণ: `RRR` অথবা `RRR 2022`", reply_markup=kb)
    await send_edit_search_page(m, m.from_user.id, False, raw_arg, 0, edit=False)

@app.on_message(filters.text & filters.user(ADMIN_ID) & is_in_step("edmv_search_wait") & ~filters.regex(r"^/") & unique_msg)
async def handle_edmv_search(c, m):
    await send_edit_search_page(m, m.from_user.id, False, m.text.strip(), 0, edit=False)

@app.on_callback_query(filters.regex(r"^edmvagain$") & filters.user(ADMIN_ID) & unique_cb)
async def edmvagain_cb(c, q):
    admin_steps[q.from_user.id] = {"step": "edmv_search_wait"}
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("📋 সব মুভি দেখুন", callback_data="edmvpage_all_0")],
        [InlineKeyboardButton("❌ বাতিল", callback_data="edsearch_cancel")]
    ])
    await q.message.edit_text("🔍 **নতুন করে মুভির নাম, সাল বা আইডি লিখুন:**\nউদাহরণ: `RRR` অথবা `2024`", reply_markup=kb)

@app.on_callback_query(filters.regex(r"^edmvpage_") & filters.user(ADMIN_ID) & unique_cb)
async def edmvpage_cb(c, q):
    _, mode_tag, pg_str = q.data.split("_", 2)
    cur_q = admin_steps.get(q.from_user.id, {}).get("search_query", "") if mode_tag == "q" else ""
    await send_edit_search_page(q, q.from_user.id, False, cur_q, int(pg_str), edit=True)

@app.on_callback_query(filters.regex(r"^edmvpick_") & filters.user(ADMIN_ID) & unique_cb)
async def edmvpick_cb(c, q):
    admin_steps.pop(q.from_user.id, None)
    await show_edit_movie_panel(q, q.data.split("_", 1)[1], edit=True)

async def show_edit_movie_panel(mq, f_id, edit=True):
    doc, _ = await find_file_in_all_dbs(f_id, use_cache=False)
    if doc is None: txt = "❌ পাওয়া যায়নি!"; return await (mq.message.edit_text(txt) if edit else mq.reply(txt))
    qs = doc.get("qualities", []); q_str = ", ".join([f"{x['name']}({x.get('lang') or 'Def'})" for x in qs]) if qs else ("Single File" if doc.get("file_id") else "None")
    cats_disp = ", ".join(get_doc_categories(doc))
    txt = f"✏️ **Edit Movie:** `{doc['title']}`\n🆔 `{f_id}` | 📂 `{cats_disp}` | 🌐 `{doc.get('language','None')}`\n📌 Pin: `{'Yes' if doc.get('pinned') else 'No'}` | 💎 VIP: `{'Yes' if doc.get('is_premium') else 'No'}`\n🎞 Qualities: `{q_str}`"
    btns = [[InlineKeyboardButton("✏️ Name/Year", callback_data=f"edmv_name_{f_id}"), InlineKeyboardButton("🖼 Poster", callback_data=f"edmv_poster_{f_id}")],
            [InlineKeyboardButton("📂 Categories", callback_data=f"edmv_cat_{f_id}"), InlineKeyboardButton("🌐 Language", callback_data=f"edmv_lang_{f_id}")],
            [InlineKeyboardButton("➕ Add Quality", callback_data=f"edmv_addq_{f_id}"), InlineKeyboardButton("🗑 Delete Quality", callback_data=f"edmv_delq_{f_id}")],
            [InlineKeyboardButton("📌 Pin", callback_data=f"edmv_pin_{f_id}"), InlineKeyboardButton("💎 Premium", callback_data=f"edmv_prem_{f_id}")],
            [InlineKeyboardButton("🗑 Delete Movie", callback_data=f"edmv_del_{f_id}")]]
    if edit: await mq.message.edit_text(txt, reply_markup=InlineKeyboardMarkup(btns))
    else: await mq.reply(txt, reply_markup=InlineKeyboardMarkup(btns))

async def show_edmv_cat_screen(mo, uid, f_id):
    st = admin_steps.get(uid)
    if not st: return
    sel = st.get("categories", [])
    mk, _ = await get_multi_cat_markup(f"edmvcat_tog_{f_id}", f"edmvcat_all_{f_id}", f"edmvcat_clr_{f_id}", f"edmvcat_save_{f_id}", sel, back_cb=f"edmvpick_{f_id}", done_label="💾 Save Categories")
    await mo.edit_text(f"📂 **Categories সিলেক্ট করুন (একাধিক / আনলিমিটেড):**\n📌 নির্বাচিত: `{format_cats_str(sel)}`", reply_markup=mk)

async def show_edmv_addq_screen(mq, uid, f_id, edit=True, prefix="➕ ভাষা ও Quality সিলেক্ট করুন:"):
    st = admin_steps.get(uid)
    if not st: return
    st["step"] = "edmv_addq_pick"
    langs = await get_languages_list()
    cur_l = st.get("current_lang", "")
    pend = st.get("pending_qualities", [])
    extra = [[InlineKeyboardButton(f"👁 Review & Confirm ({len(pend)})", callback_data=f"edmvrev_{f_id}")]] if pend else None
    mk = get_quality_lang_markup("edmvqadd", f"edmvpick_{f_id}", "⬅️ Back (Discard Pending)" if pend else "⬅️ Back", None, langs=langs, cur_lang=cur_l, lang_prefix=f"edmvqlang_{f_id}", extra_rows=extra)
    p_str = ", ".join([f"{x['name']}({x.get('lang') or 'Def'})" for x in pend]) or "None"
    txt = f"{prefix}\n\n🌐 নির্বাচিত ভাষা: **{cur_l or 'Default'}**\n📦 Pending (সাইটে এড হয়নি): `{p_str}`"
    if edit: await mq.edit_text(txt, reply_markup=mk)
    else: await mq.reply(txt, reply_markup=mk)

@app.on_callback_query(filters.regex(r"^edmv_") & filters.user(ADMIN_ID) & unique_cb)
async def edmv_cb(c, q):
    _, act, f_id = q.data.split("_", 2); doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
    if doc is None or tdb is None: return await q.answer("❌ পাওয়া যায়নি!", show_alert=True)
    db_id = doc["_id"]
    if act == "pin": await tdb["files"].update_one({"_id": db_id}, {"$set": {"pinned": not doc.get("pinned", False)}}); invalidate_home_cache(); return await show_edit_movie_panel(q, f_id, edit=True)
    elif act == "prem": await tdb["files"].update_one({"_id": db_id}, {"$set": {"is_premium": not doc.get("is_premium", False)}}); invalidate_home_cache(); return await show_edit_movie_panel(q, f_id, edit=True)
    elif act == "del":
        await tdb["files"].delete_one({"_id": db_id})
        for dx in await get_extra_dbs_async():
            try: await dx["posters"].delete_one({"_id": f_id})
            except: pass
        poster_cache_del(f_id); invalidate_home_cache(); return await q.message.edit_text(f"✅ **{doc['title']}** ডিলিট হয়েছে!")
    elif act == "name": admin_steps[q.from_user.id] = {"step": "edmv_name_wait", "f_id": f_id}; return await q.message.edit_text("✏️ নতুন নাম ও সাল দিন (যেমন: `RRR 2024`):", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data=f"edmvpick_{f_id}")]]))
    elif act == "poster": admin_steps[q.from_user.id] = {"step": "edmv_poster_wait", "f_id": f_id}; return await q.message.edit_text("🖼 নতুন ল্যান্ডস্কোপ পোস্টার ছবি অথবা ছবির লিংক পাঠান:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data=f"edmvpick_{f_id}")]]))
    elif act == "cat":
        cats = await get_categories_list()
        if not cats: return await q.answer("❌ আগে /setcategory দিয়ে ক্যাটাগরি অ্যাড করুন!", show_alert=True)
        cur_cats = [x for x in get_doc_categories(doc) if x != "All"]
        admin_steps[q.from_user.id] = {"step": "edmv_cat_pick", "f_id": f_id, "categories": cur_cats}
        return await show_edmv_cat_screen(q.message, q.from_user.id, f_id)
    elif act == "lang":
        ls = await get_languages_list()
        if not ls: return await q.answer("❌ আগে /setlanguage দিয়ে ভাষা অ্যাড করুন!", show_alert=True)
        btns = [[InlineKeyboardButton(f"🌐 {ln}", callback_data=f"edmvlang_{f_id}_{i}")] for i, ln in enumerate(ls)] + [[InlineKeyboardButton("⬅️ Back", callback_data=f"edmvpick_{f_id}")]]
        return await q.message.edit_text("🌐 Language সিলেক্ট করুন:", reply_markup=InlineKeyboardMarkup(btns))
    elif act == "addq":
        admin_steps[q.from_user.id] = {"step": "edmv_addq_pick", "f_id": f_id, "current_lang": doc.get("language", ""), "pending_qualities": []}
        return await show_edmv_addq_screen(q.message, q.from_user.id, f_id, edit=True)
    elif act == "delq":
        qs = doc.get("qualities", [])
        if not qs: return await q.answer("❌ কোনো কোয়ালিটি নেই!", show_alert=True)
        btns = [[InlineKeyboardButton(f"❌ {ql['name']} ({ql.get('lang') or 'Def'})", callback_data=f"edmvqdel_{f_id}_{i}")] for i, ql in enumerate(qs)] + [[InlineKeyboardButton("⬅️ Back", callback_data=f"edmvpick_{f_id}")]]
        return await q.message.edit_text("🗑 ডিলিট করতে ক্লিক করুন:", reply_markup=InlineKeyboardMarkup(btns))

@app.on_callback_query(filters.regex(r"^edmvqlang_") & filters.user(ADMIN_ID) & unique_cb)
async def edmvqlang_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st or "f_id" not in st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    _, rest = q.data.split("_", 1); f_id, val = rest.rsplit("_", 1)
    if val == "none": st["current_lang"] = ""
    else:
        langs = await get_languages_list(); idx = int(val)
        st["current_lang"] = langs[idx] if idx < len(langs) else ""
    await q.answer(f"🌐 ভাষা: {st['current_lang'] or 'Default'}")
    await show_edmv_addq_screen(q.message, q.from_user.id, f_id, edit=True)

@app.on_callback_query(filters.regex(r"^edmvcat_") & filters.user(ADMIN_ID) & unique_cb)
async def edmvcat_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st or "f_id" not in st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    f_id = st["f_id"]
    cats = await get_categories_list()
    sel = list(st.get("categories", []))
    if q.data.startswith("edmvcat_tog_"):
        idx = int(q.data.rsplit("_", 1)[1])
        if 0 <= idx < len(cats):
            cn = cats[idx]
            if cn in sel: sel.remove(cn)
            else: sel.append(cn)
        st["categories"] = sel
        await q.answer(f"নির্বাচিত: {len(sel)}টি")
        return await show_edmv_cat_screen(q.message, q.from_user.id, f_id)
    elif q.data.startswith("edmvcat_all_"):
        st["categories"] = list(cats)
        await q.answer(f"✅ সব ({len(cats)}টি) সিলেক্ট হয়েছে!")
        return await show_edmv_cat_screen(q.message, q.from_user.id, f_id)
    elif q.data.startswith("edmvcat_clr_"):
        st["categories"] = []
        await q.answer("🗑 ক্লিয়ার করা হয়েছে!")
        return await show_edmv_cat_screen(q.message, q.from_user.id, f_id)
    elif q.data.startswith("edmvcat_save_"):
        admin_steps.pop(q.from_user.id, None)
        doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
        if doc is not None and tdb is not None:
            cats_list = [x for x in sel if x and x != "All"]
            cat_str = ", ".join(cats_list) if cats_list else "All"
            await tdb["files"].update_one({"_id": doc["_id"]}, {"$set": {"category": cat_str, "categories": cats_list or ["All"]}})
            invalidate_home_cache()
            await q.answer("✅ Categories সেভ হয়েছে!")
        return await show_edit_movie_panel(q, f_id, edit=True)

@app.on_callback_query(filters.regex(r"^edmvlang_") & filters.user(ADMIN_ID) & unique_cb)
async def edmvlang_cb(c, q):
    _, rest = q.data.split("_", 1); f_id, idx = rest.rsplit("_", 1)
    ls = await get_languages_list(); doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
    if doc is not None and tdb is not None: await tdb["files"].update_one({"_id": doc["_id"]}, {"$set": {"language": ls[int(idx)]}}); invalidate_home_cache()
    await show_edit_movie_panel(q, f_id, edit=True)

@app.on_callback_query(filters.regex(r"^edmvqdel_") & filters.user(ADMIN_ID) & unique_cb)
async def edmvqdel_cb(c, q):
    _, rest = q.data.split("_", 1); f_id, idx = rest.rsplit("_", 1); idx = int(idx)
    doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
    if doc is not None and tdb is not None:
        qs = doc.get("qualities", [])
        if 0 <= idx < len(qs): qs.pop(idx)
        new_fid = qs[0]["file_id"] if qs else None
        await tdb["files"].update_one({"_id": doc["_id"]}, {"$set": {"qualities": qs, "file_id": new_fid}}); invalidate_home_cache()
    await show_edit_movie_panel(q, f_id, edit=True)

@app.on_callback_query(filters.regex(r"^edmvqadd_") & filters.user(ADMIN_ID) & unique_cb)
async def edmvqadd_cb(c, q):
    val = q.data.split("_", 1)[1]; st = admin_steps.get(q.from_user.id)
    if not st or "f_id" not in st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    f_id = st["f_id"]
    if val == "custom":
        st["step"] = "edmv_custom_qname"
        return await q.message.edit_text("✏️ কাস্টম কোয়ালিটির নাম লিখুন:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Quality", callback_data=f"edmvaddmore_{f_id}")]]))
    st["current_quality"] = val; st["step"] = "edmv_addq_file"
    await q.message.edit_text(f"📤 এবার **{val}** [🌐 {st.get('current_lang') or 'Default'}] ফাইল পাঠান:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Quality", callback_data=f"edmvaddmore_{f_id}")]]))

@app.on_callback_query(filters.regex(r"^edmvaddmore_") & filters.user(ADMIN_ID) & unique_cb)
async def edmvaddmore_cb(c, q):
    f_id = q.data.split("_", 1)[1]
    if q.from_user.id not in admin_steps:
        return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    await show_edmv_addq_screen(q.message, q.from_user.id, f_id, edit=True)

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("edmv_custom_qname") & ~filters.regex(r"^/") & unique_msg)
async def handle_edmv_cq(c, m):
    st = admin_steps.get(m.from_user.id)
    if not st or "f_id" not in st: return
    st["current_quality"] = m.text.strip(); st["step"] = "edmv_addq_file"
    await m.reply(f"📤 এবার **{m.text.strip()}** [🌐 {st.get('current_lang') or 'Default'}] ফাইল পাঠান:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Quality", callback_data=f"edmvaddmore_{st['f_id']}")]]))

@app.on_message((filters.video | filters.document | filters.audio) & filters.user(ADMIN_ID) & filters.private & is_in_step("edmv_addq_file") & unique_msg)
async def handle_edmv_qf(c, m):
    st = admin_steps.get(m.from_user.id)
    if not st or "f_id" not in st: return
    f_id, qn, ql = st["f_id"], st["current_quality"], st.get("current_lang", "")
    fid = m.video.file_id if m.video else (m.document.file_id if m.document else m.audio.file_id)
    st.setdefault("pending_qualities", []).append({"name": qn, "lang": ql, "file_id": fid})
    await show_edmv_addq_screen(m, m.from_user.id, f_id, edit=False, prefix=f"✅ **{qn}** [🌐 {ql or 'Default'}] অস্থায়ীভাবে যুক্ত হয়েছে!")

async def render_edmv_review(mo, st, edit=True):
    f_id = st["f_id"]
    pend = st.get("pending_qualities", [])
    lines = "\n".join([f"  `{i+1}.` 🎬 **{x['name']}** — 🌐 `{x.get('lang') or 'Default'}`" for i, x in enumerate(pend)]) or "  ⚠️ কোনো পেন্ডিং ফাইল নেই!"
    txt = f"👁 **Review & Confirm (সাইটে এখনো এড হয়নি):**\n\n📦 নতুন যোগ হতে যাওয়া ফাইল ({len(pend)}):\n{lines}\n\n👇 ভুল থাকলে রিমুভ করুন অথবা **Confirm** করুন:"
    btns = [[InlineKeyboardButton(f"🗑 Remove #{i+1}: {x['name']} ({x.get('lang') or 'Def'})", callback_data=f"edmvrmq_{f_id}_{i}")] for i, x in enumerate(pend)]
    btns.append([InlineKeyboardButton("➕ Add More Quality", callback_data=f"edmvaddmore_{f_id}")])
    if pend:
        btns.append([InlineKeyboardButton("✅ Confirm & Save to Site", callback_data=f"edmvconf_{f_id}")])
    btns.append([InlineKeyboardButton("❌ Discard & Back", callback_data=f"edmvpick_{f_id}")])
    if edit: await mo.edit_text(txt, reply_markup=InlineKeyboardMarkup(btns))
    else: await mo.reply(txt, reply_markup=InlineKeyboardMarkup(btns))

@app.on_callback_query(filters.regex(r"^edmvrev_") & filters.user(ADMIN_ID) & unique_cb)
async def edmvrev_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st or "f_id" not in st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    await render_edmv_review(q.message, st, edit=True)

@app.on_callback_query(filters.regex(r"^edmvrmq_") & filters.user(ADMIN_ID) & unique_cb)
async def edmvrmq_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st or "f_id" not in st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    _, rest = q.data.split("_", 1); _, idx_s = rest.rsplit("_", 1); idx = int(idx_s)
    pend = st.get("pending_qualities", [])
    if 0 <= idx < len(pend):
        rem = pend.pop(idx)
        await q.answer(f"🗑 {rem['name']} রিমুভ হয়েছে!")
    await render_edmv_review(q.message, st, edit=True)

@app.on_callback_query(filters.regex(r"^edmvconf_") & filters.user(ADMIN_ID) & unique_cb)
async def edmvconf_cb(c, q):
    st = admin_steps.pop(q.from_user.id, None)
    if not st or "f_id" not in st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    f_id = st["f_id"]; pend = st.get("pending_qualities", [])
    if not pend: return await show_edit_movie_panel(q, f_id, edit=True)
    doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
    if doc is not None and tdb is not None:
        for item in pend:
            await tdb["files"].update_one({"_id": doc["_id"]}, {"$push": {"qualities": item}})
        if not doc.get("file_id"):
            await tdb["files"].update_one({"_id": doc["_id"]}, {"$set": {"file_id": pend[0]["file_id"]}})
        invalidate_home_cache()
        await q.answer(f"✅ {len(pend)}টি ফাইল সাইটে সেভ হয়েছে!", show_alert=True)
    await show_edit_movie_panel(q, f_id, edit=True)

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("edmv_name_wait") & ~filters.regex(r"^/") & unique_msg)
async def handle_edmv_name(c, m):
    st = admin_steps.pop(m.from_user.id, None)
    if not st or "f_id" not in st: return
    f_id = st["f_id"]; n, y = parse_name_year(m.text, ""); ft = f"{n} ({y})" if y else n; doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
    if doc is not None and tdb is not None: await tdb["files"].update_one({"_id": doc["_id"]}, {"$set": {"name": n, "year": y, "title": ft}}); invalidate_home_cache()
    await show_edit_movie_panel(m, f_id, edit=False)

@app.on_message((filters.photo | filters.document) & filters.user(ADMIN_ID) & filters.private & is_in_step("edmv_poster_wait") & unique_msg)
async def handle_edmv_poster(c, m):
    st = admin_steps.get(m.from_user.id)
    if not st or "f_id" not in st: return
    f_id = st["f_id"]; msg = await m.reply("⏳ পোস্টার অপ্টিমাইজ ও MongoDB-তে আপডেট হচ্ছে...")
    try:
        enc, mime, tg_fid, err = await extract_image_from_message(c, m)
        if err or not enc:
            return await msg.edit_text(err or "❌ পোস্টার আপডেট ব্যর্থ! আবার ছবি পাঠান বা `/cancel` দিন।")
        doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
        if doc is None or tdb is None:
            admin_steps.pop(m.from_user.id, None)
            return await msg.edit_text("❌ মুভিটি ডাটাবেজে পাওয়া যায়নি!")
        conf = await get_config(); live_url = get_live_web_url(conf)
        purl = await save_poster_to_mongo(tdb, f_id, enc, mime, live_url)
        await tdb["files"].update_one({"_id": doc["_id"]}, {"$set": {"thumb_url": purl, "tg_thumb_id": tg_fid, "branded_covers": {}}})
        invalidate_home_cache()
        admin_steps.pop(m.from_user.id, None)
        await msg.delete(); await show_edit_movie_panel(m, f_id, edit=False)
    except Exception as e:
        traceback.print_exc()
        await msg.edit_text(f"❌ পোস্টার আপডেট এরর: `{e}`")

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("edmv_poster_wait") & ~filters.regex(r"^/") & unique_msg)
async def handle_edmv_poster_url(c, m):
    url = m.text.strip()
    if not url.startswith("http"):
        return await m.reply("❌ দয়া করে ছবি অথবা সঠিক ইমেজ লিংক (`https://...`) পাঠান।")
    st = admin_steps.pop(m.from_user.id, None)
    if not st or "f_id" not in st: return
    f_id = st["f_id"]; msg = await m.reply("⏳ MongoDB-তে পোস্টার আপডেট হচ্ছে...")
    try:
        doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
        if doc is None or tdb is None: return await msg.edit_text("❌ মুভিটি ডাটাবেজে পাওয়া যায়নি!")
        conf = await get_config(); live_url = get_live_web_url(conf)
        purl = url
        try:
            r = await asyncio.to_thread(requests.get, url, timeout=10)
            ct = r.headers.get("Content-Type", "image/jpeg").split(";")[0].strip()
            if r.status_code == 200 and r.content and len(r.content) <= 10 * 1024 * 1024 and ct.startswith("image/"):
                raw_c, mime_c = await asyncio.to_thread(_compress_cover_bytes_sync, r.content, "image/jpeg" if ct == "image/jpg" else ct)
                purl = await save_poster_to_mongo(tdb, f_id, base64.b64encode(raw_c).decode("utf-8"), mime_c, live_url)
        except: pass
        await tdb["files"].update_one({"_id": doc["_id"]}, {"$set": {"thumb_url": purl, "tg_thumb_id": None, "branded_covers": {}}})
        invalidate_home_cache()
        await msg.delete(); await show_edit_movie_panel(m, f_id, edit=False)
    except Exception as e:
        await msg.edit_text(f"❌ এরর: `{e}`")

# ==========================================
# 8. SERIES WORKFLOW (UNLIMITED MULTI-CATEGORY + DUPLICATE CHECK + NEXT EPISODE + MULTI-LANGUAGE + REVIEW & CONFIRM)
# ==========================================
async def show_sr_cat_prompt(mo, st, edit=True):
    st["step"] = "sr_cat"
    mk, _ = await get_multi_cat_markup("srcat_tog", "srcat_all", "srcat_clr", "srcat_done", st.get("categories", []))
    sel_txt = format_cats_str(st.get("categories", []))
    txt = f"📺 **{st['name']} {st.get('year','')}**\n\n১. **Category সিলেক্ট করুন (একাধিক / আনলিমিটেড সিলেক্ট করতে পারবেন):**\n📌 নির্বাচিত: `{sel_txt}`"
    if edit: await mo.edit_text(txt, reply_markup=mk)
    else: await mo.reply(txt, reply_markup=mk)

async def show_sr_poster_prompt(mo, st, edit=True):
    st["step"] = "sr_poster"; ps = "💎 Premium" if st.get("is_premium") else "👤 Regular"
    txt = f"✅ Language: **{st.get('language') or 'None'}**\n\n৩. 🖼 **ল্যান্ডস্কোপ (16:9) পোস্টার ছবি অথবা ছবির লিংক পাঠান**\n_(আপনার MongoDB ও সাইট URL-এ দ্রুত কম্প্রেস হয়ে হোস্ট হবে)_\n🔰 টাইপ: **{ps}**"
    kb = InlineKeyboardMarkup([[InlineKeyboardButton("💎 Toggle Premium/Regular", callback_data="srprem_toggle")], [InlineKeyboardButton("⬅️ Back to Language", callback_data="srback_lang")]])
    if edit: await mo.edit_text(txt, reply_markup=kb)
    else: await mo.reply(txt, reply_markup=kb)

async def start_series_flow_with_dup_check(m, uid, name, year):
    dups = await find_duplicate_files(name, year, is_series=True)
    st = {
        "step": "sr_cat", "name": name, "year": year,
        "categories": [], "category": "All", "seasons": [],
        "is_premium": False, "thumb_url": None, "poster_b64": None,
        "poster_mime": "image/jpeg", "tg_thumb_id": None, "current_lang": "",
        "is_series": True
    }
    if dups:
        st["step"] = "dup_confirm"
        admin_steps[uid] = st
        lines = "\n".join([f"• **{d.get('title')}** [`{d['_id']}`]" for d in dups[:5]])
        btns = [[InlineKeyboardButton(f"✏️ Edit Existing: {d.get('title','')[:22]}", callback_data=f"edsrpick_{d['_id']}")] for d in dups[:3]]
        btns.append([InlineKeyboardButton("➕ তবুও নতুন হিসেবে এড করুন", callback_data="dup_proceed_sr")])
        btns.append([InlineKeyboardButton("❌ বাতিল করুন", callback_data="cmdrun_cancel")])
        return await m.reply(
            f"⚠️ **সতর্কতা: এই নামের ওয়েব সিরিজ আগে থেকেই সাইটে রয়েছে!**\n\n{lines}\n\n"
            f"আপনি কি আগের সিরিজটি এডিট (নতুন এপিসোড/সিজন এড) করতে চান, নাকি নতুন হিসেবে এড করবেন?",
            reply_markup=InlineKeyboardMarkup(btns)
        )
    admin_steps[uid] = st
    await show_sr_cat_prompt(m, st, edit=False)

@app.on_message(filters.command("addseries", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_addseries(c, m):
    name, year = parse_name_year(m.text, "/addseries")
    if not name: admin_steps[m.from_user.id] = {"step": "sr_name_year"}; return await m.reply("📺 **সিরিজের নাম ও সাল দিন:**\nউদাহরণ: `Bachelor Point 2026`")
    await start_series_flow_with_dup_check(m, m.from_user.id, name, year)

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("sr_name_year") & ~filters.regex(r"^/") & unique_msg)
async def handle_sr_name_year(c, m):
    name, year = parse_name_year(m.text, "")
    await start_series_flow_with_dup_check(m, m.from_user.id, name, year)

@app.on_callback_query(filters.regex(r"^srcat_") & filters.user(ADMIN_ID) & unique_cb)
async def srcat_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    cats = await get_categories_list()
    sel = list(st.get("categories", []))
    if q.data.startswith("srcat_tog_"):
        idx = int(q.data.rsplit("_", 1)[1])
        if 0 <= idx < len(cats):
            cn = cats[idx]
            if cn in sel: sel.remove(cn)
            else: sel.append(cn)
        st["categories"] = sel
        st["category"] = format_cats_str(sel)
        await q.answer(f"নির্বাচিত: {len(sel)}টি")
        return await show_sr_cat_prompt(q.message, st, edit=True)
    elif q.data == "srcat_all":
        st["categories"] = list(cats)
        st["category"] = format_cats_str(cats)
        await q.answer(f"✅ সব ({len(cats)}টি) সিলেক্ট হয়েছে!")
        return await show_sr_cat_prompt(q.message, st, edit=True)
    elif q.data == "srcat_clr":
        st["categories"] = []
        st["category"] = "All"
        await q.answer("🗑 ক্লিয়ার করা হয়েছে!")
        return await show_sr_cat_prompt(q.message, st, edit=True)
    elif q.data in ("srcat_done", "srcat_skip"):
        st["category"] = format_cats_str(sel)
        st["step"] = "sr_lang"; lm, _ = await get_lang_markup("srlang", "srlang_skip", "srback_cat")
        return await q.message.edit_text(f"✅ Categories: **{st['category']}**\n\n২. **Language** সিলেক্ট করুন:", reply_markup=lm)

@app.on_callback_query(filters.regex(r"^srlang_") & filters.user(ADMIN_ID) & unique_cb)
async def srlang_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    val = q.data.split("_")[1]
    if val == "skip": st["language"] = ""
    else: langs = await get_languages_list(); st["language"] = langs[int(val)] if int(val) < len(langs) else ""
    st["current_lang"] = st["language"]
    await show_sr_poster_prompt(q.message, st, edit=True)

@app.on_callback_query(filters.regex(r"^srprem_toggle$") & filters.user(ADMIN_ID) & unique_cb)
async def srprem_toggle_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if st:
        st["is_premium"] = not st.get("is_premium", False)
        await show_sr_poster_prompt(q.message, st, edit=True)

@app.on_message((filters.photo | filters.document) & filters.user(ADMIN_ID) & filters.private & is_in_step("sr_poster") & unique_msg)
async def handle_sr_poster(c, m):
    msg = await m.reply("⏳ ল্যান্ডস্কোপ পোস্টার অপ্টিমাইজ করা হচ্ছে...")
    try:
        enc, mime, tg_fid, err = await extract_image_from_message(c, m)
        if err or not enc:
            return await msg.edit_text(f"{err or '❌ পোস্টার রিসিভ করা যায়নি!'} দয়া করে আবার ছবি পাঠান।")
        st = admin_steps.get(m.from_user.id)
        if not st: return await msg.edit_text("❌ সেশন এক্সপায়ার হয়েছে! আবার `/addseries` দিন।")
        st["poster_b64"] = enc; st["poster_mime"] = mime; st["tg_thumb_id"] = tg_fid
        await prompt_series_season(msg, st, edit=True)
    except Exception as e:
        await msg.edit_text(f"❌ পোস্টার এরর: `{e}`")

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("sr_poster") & ~filters.regex(r"^/") & unique_msg)
async def handle_sr_poster_url(c, m):
    url = m.text.strip()
    if not url.startswith("http"):
        return await m.reply("❌ দয়া করে একটি ল্যান্ডস্কোপ ছবি (Photo) অথবা সঠিক ইমেজ লিংক (`https://...`) পাঠান।")
    msg = await m.reply("⏳ ইমেজ লিংক প্রসেস হচ্ছে...")
    try:
        st = admin_steps.get(m.from_user.id)
        if not st: return await msg.edit_text("❌ সেশন এক্সপায়ার হয়েছে! আবার `/addseries` দিন।")
        try:
            r = await asyncio.to_thread(requests.get, url, timeout=10)
            ct = r.headers.get("Content-Type", "image/jpeg").split(";")[0].strip()
            if r.status_code == 200 and r.content and len(r.content) <= 10 * 1024 * 1024 and ct.startswith("image/"):
                raw_c, mime_c = await asyncio.to_thread(_compress_cover_bytes_sync, r.content, "image/jpeg" if ct == "image/jpg" else ct)
                st["poster_b64"] = base64.b64encode(raw_c).decode("utf-8")
                st["poster_mime"] = mime_c
            else:
                st["thumb_url"] = url
        except:
            st["thumb_url"] = url
        await prompt_series_season(msg, st, edit=True)
    except Exception as e:
        await msg.edit_text(f"❌ এরর: `{e}`")

async def prompt_series_season(mo, st, edit=True):
    st["step"] = "sr_season_no"; ns = len(st["seasons"]) + 1
    btns = [[InlineKeyboardButton(f"📺 Season {ns}", callback_data=f"srssn_{ns}")]]
    for idx, s in enumerate(st["seasons"]):
        btns.append([InlineKeyboardButton(f"📂 Edit Season {s['season_no']} ({len(s.get('episodes', []))} Eps)", callback_data=f"srssn_{s['season_no']}")])
    btns.append([InlineKeyboardButton("👁 Review & Confirm Series", callback_data="srrev")])
    btns.append([InlineKeyboardButton("⬅️ Back to Poster", callback_data="srback_poster")])
    txt = f"✅ পোস্টার রেডি!\n\n৪. **Season নম্বর দিন** (যেমন: `1` বা `5`):"
    if edit: await mo.edit_text(txt, reply_markup=InlineKeyboardMarkup(btns))
    else: await mo.reply(txt, reply_markup=InlineKeyboardMarkup(btns))

def get_or_create_season(st, sno):
    sno = clean_season_no(sno)
    for i, s in enumerate(st["seasons"]):
        if clean_season_no(s["season_no"]).lower() == sno.lower(): return i
    st["seasons"].append({"season_no": sno, "episodes": []}); return len(st["seasons"]) - 1

def get_or_create_episode(st, si, eno):
    eno = clean_ep_no(eno)
    eps = st["seasons"][si]["episodes"]
    for i, e in enumerate(eps):
        if clean_ep_no(e["ep_no"]).lower() == eno.lower(): return i
    eps.append({"ep_no": eno, "qualities": []}); return len(eps) - 1

async def prompt_series_episode(mo, st, edit=True):
    st["step"] = "sr_ep_no"; ssn = st["seasons"][st["cur_s_idx"]]; ne = len(ssn["episodes"]) + 1
    btns = [[InlineKeyboardButton(f"🎬 Episode {ne}", callback_data=f"srep_{ne}")]]
    btns.append([InlineKeyboardButton("➕ Add Another Season", callback_data="srssn_new"), InlineKeyboardButton("⬅️ Back to Season", callback_data="srback_season")])
    btns.append([InlineKeyboardButton("👁 Review & Confirm Series", callback_data="srrev")])
    txt = f"📺 **Season {ssn['season_no']}**\nএবার **Episode নম্বর দিন** (যেমন: `1` বা `134`):"
    if edit: await mo.edit_text(txt, reply_markup=InlineKeyboardMarkup(btns))
    else: await mo.reply(txt, reply_markup=InlineKeyboardMarkup(btns))

async def show_sr_quality_prompt(mo, st, edit=True, prefix_msg=""):
    st["step"] = "sr_qual_wait"
    ssn = st["seasons"][st["cur_s_idx"]]; ep = ssn["episodes"][st["cur_e_idx"]]
    langs = await get_languages_list()
    cur_l = st.get("current_lang", "")
    added = ", ".join([f"{q['name']}({q.get('lang') or 'Def'})" for q in ep.get("qualities", [])]) or "None"
    total_q = sum(len(e.get("qualities", [])) for s in st.get("seasons", []) for e in s.get("episodes", []))
    extra = [
        [InlineKeyboardButton("⏭ Next Episode", callback_data="srep_next")],
        [InlineKeyboardButton(f"👁 Review & Confirm ({total_q})", callback_data="srrev")]
    ]
    mk = get_quality_lang_markup("srqual", None, "", "srback_ep", langs=langs, cur_lang=cur_l, lang_prefix="srqlang", extra_rows=extra)
    head = f"{prefix_msg}\n\n" if prefix_msg else ""
    txt = f"{head}📺 S{ssn['season_no']} | 🎬 E{ep['ep_no']}\n🌐 ভাষা: **{cur_l or 'Default'}**\n🎞 Added: `{added}`\n_(Confirm না করা পর্যন্ত সাইটে এড হবে না)_"
    if edit: await mo.edit_text(txt, reply_markup=mk)
    else: await mo.reply(txt, reply_markup=mk)

@app.on_callback_query(filters.regex(r"^srqlang_") & filters.user(ADMIN_ID) & unique_cb)
async def srqlang_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    val = q.data.split("_", 1)[1]
    if val == "none": st["current_lang"] = ""
    else:
        langs = await get_languages_list(); idx = int(val)
        st["current_lang"] = langs[idx] if idx < len(langs) else ""
    await q.answer(f"🌐 ভাষা: {st['current_lang'] or 'Default'}")
    await show_sr_quality_prompt(q.message, st, edit=True)

@app.on_callback_query(filters.regex(r"^srback_") & filters.user(ADMIN_ID) & unique_cb)
async def srback_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    target = q.data.split("_", 1)[1]
    if target == "cat":
        return await show_sr_cat_prompt(q.message, st, edit=True)
    elif target == "lang":
        st["step"] = "sr_lang"; lm, _ = await get_lang_markup("srlang", "srlang_skip", "srback_cat")
        return await q.message.edit_text(f"✅ Categories: **{format_cats_str(st.get('categories', []))}**\n\n২. **Language** সিলেক্ট করুন:", reply_markup=lm)
    elif target == "poster":
        return await show_sr_poster_prompt(q.message, st, edit=True)
    elif target == "season":
        return await prompt_series_season(q.message, st, edit=True)
    elif target == "ep":
        return await prompt_series_episode(q.message, st, edit=True)
    elif target == "qual":
        return await show_sr_quality_prompt(q.message, st, edit=True)

@app.on_callback_query(filters.regex(r"^srssn_") & filters.user(ADMIN_ID) & unique_cb)
async def srssn_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    v = q.data.split("_", 1)[1]
    if v == "new": return await prompt_series_season(q.message, st, edit=True)
    st["cur_s_idx"] = get_or_create_season(st, v); await prompt_series_episode(q.message, st, edit=True)

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("sr_season_no") & ~filters.regex(r"^/") & unique_msg)
async def handle_sr_sno(c, m): st = admin_steps[m.from_user.id]; st["cur_s_idx"] = get_or_create_season(st, m.text.strip()); await prompt_series_episode(m, st, edit=False)

@app.on_callback_query(filters.regex(r"^srep_") & filters.user(ADMIN_ID) & unique_cb)
async def srep_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    v = q.data.split("_", 1)[1]
    if v == "next": return await prompt_series_episode(q.message, st, edit=True)
    st["cur_e_idx"] = get_or_create_episode(st, st["cur_s_idx"], v)
    await show_sr_quality_prompt(q.message, st, edit=True)

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("sr_ep_no") & ~filters.regex(r"^/") & unique_msg)
async def handle_sr_eno(c, m):
    st = admin_steps[m.from_user.id]; st["cur_e_idx"] = get_or_create_episode(st, st["cur_s_idx"], m.text.strip())
    await show_sr_quality_prompt(m, st, edit=False)

@app.on_callback_query(filters.regex(r"^srqual_") & filters.user(ADMIN_ID) & unique_cb)
async def srqual_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    v = q.data.split("_", 1)[1]
    back_kb = InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Quality", callback_data="srback_qual")], [InlineKeyboardButton("⏭ Next Episode", callback_data="srep_next"), InlineKeyboardButton("👁 Review & Confirm", callback_data="srrev")]])
    if v == "custom":
        st["step"] = "sr_custom_qname"
        return await q.message.edit_text("✏️ কাস্টম কোয়ালিটির নাম লিখুন:", reply_markup=back_kb)
    st["current_quality"] = v; st["step"] = "sr_qual_file"
    await q.message.edit_text(f"📤 এবার **{v}** [🌐 {st.get('current_lang') or 'Default'}] এপিসোড ফাইল পাঠান:", reply_markup=back_kb)

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("sr_custom_qname") & ~filters.regex(r"^/") & unique_msg)
async def handle_sr_cq(c, m):
    st = admin_steps[m.from_user.id]; st["current_quality"] = m.text.strip(); st["step"] = "sr_qual_file"
    back_kb = InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Quality", callback_data="srback_qual")], [InlineKeyboardButton("⏭ Next Episode", callback_data="srep_next"), InlineKeyboardButton("👁 Review & Confirm", callback_data="srrev")]])
    await m.reply(f"📤 এবার **{st['current_quality']}** [🌐 {st.get('current_lang') or 'Default'}] ফাইল পাঠান:", reply_markup=back_kb)

@app.on_message((filters.video | filters.document | filters.audio) & filters.user(ADMIN_ID) & filters.private & is_in_step("sr_qual_file") & unique_msg)
async def handle_sr_qf(c, m):
    st = admin_steps[m.from_user.id]; fid = m.video.file_id if m.video else (m.document.file_id if m.document else m.audio.file_id)
    qn = st.get("current_quality", "HD"); ql = st.get("current_lang", "")
    ssn = st["seasons"][st["cur_s_idx"]]; ep = ssn["episodes"][st["cur_e_idx"]]
    ep["qualities"].append({"name": qn, "lang": ql, "file_id": fid})
    await show_sr_quality_prompt(m, st, edit=False, prefix_msg=f"✅ S{ssn['season_no']} E{ep['ep_no']} — **{qn}** [🌐 {ql or 'Default'}] অস্থায়ীভাবে যুক্ত হয়েছে!")

async def render_sr_review(mo, st, edit=True):
    ft = f"{st['name']} ({st['year']})" if st.get("year") else st["name"]
    lines = []
    btns = []
    for si, s in enumerate(st.get("seasons", [])):
        for ei, e in enumerate(s.get("episodes", [])):
            for qi, x in enumerate(e.get("qualities", [])):
                lines.append(f"• S{s['season_no']} E{e['ep_no']} — 🎬 **{x['name']}** [🌐 `{x.get('lang') or 'Default'}`]")
                btns.append([InlineKeyboardButton(f"🗑 Remove S{s['season_no']}E{e['ep_no']} {x['name']} ({x.get('lang') or 'Def'})", callback_data=f"srrmq_{si}_{ei}_{qi}")])
    body = "\n".join(lines[:35]) if lines else "⚠️ কোনো ফাইল যুক্ত করা হয়নি!"
    if len(lines) > 35:
        body += f"\n... এবং আরও {len(lines)-35}টি ফাইল"
    cats_disp = format_cats_str(st.get("categories", []))
    txt = (
        f"👁 **Review & Confirm Series (সাইটে এখনো সেভ হয়নি):**\n\n"
        f"📺 Title: **{ft}**\n"
        f"📂 Categories: `{cats_disp}` | 🌐 Default Lang: `{st.get('language') or 'None'}`\n"
        f"🔰 Type: `{'💎 VIP' if st.get('is_premium') else '👤 Regular'}` | 🖼 Poster: `{'Ready' if (st.get('poster_b64') or st.get('thumb_url')) else 'None'}`\n\n"
        f"🎞 **Staged Files ({len(lines)}):**\n{body}\n\n"
        f"👇 ভুল থাকলে ডিলিট করুন অথবা **Confirm** চাপুন:"
    )
    btns.append([InlineKeyboardButton("➕ Add / Edit Seasons", callback_data="srback_season")])
    btns.append([InlineKeyboardButton("✅ Confirm & Save to Site", callback_data="srsave_final")])
    btns.append([InlineKeyboardButton("❌ Cancel All", callback_data="cmdrun_cancel")])
    if edit: await mo.edit_text(txt, reply_markup=InlineKeyboardMarkup(btns))
    else: await mo.reply(txt, reply_markup=InlineKeyboardMarkup(btns))

@app.on_callback_query(filters.regex(r"^srrev$") & filters.user(ADMIN_ID) & unique_cb)
async def srrev_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    await render_sr_review(q.message, st, edit=True)

@app.on_callback_query(filters.regex(r"^srrmq_") & filters.user(ADMIN_ID) & unique_cb)
async def srrmq_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    _, si_s, ei_s, qi_s = q.data.split("_", 3)
    si, ei, qi = int(si_s), int(ei_s), int(qi_s)
    try:
        rem = st["seasons"][si]["episodes"][ei]["qualities"].pop(qi)
        await q.answer(f"🗑 {rem['name']} রিমুভ হয়েছে!")
    except: pass
    await render_sr_review(q.message, st, edit=True)

async def finalize_save_series(c, uid, mo):
    st = admin_steps.pop(uid, None)
    if not st: return
    try:
        await mo.edit_text("⏳ MongoDB-তে সিরিজ ও পোস্টার সেভ হচ্ছে...")
        sid = ''.join(random.choices(string.ascii_letters + string.digits, k=8))
        tdb = await pick_least_used_db_async()
        conf = await get_config(); live_url = get_live_web_url(conf)
        thumb_url = ""
        if st.get("poster_b64"):
            thumb_url = await save_poster_to_mongo(tdb, sid, st["poster_b64"], st.get("poster_mime", "image/jpeg"), live_url)
        elif st.get("thumb_url"):
            thumb_url = st["thumb_url"]
        ft = f"{st['name']} ({st['year']})" if st.get("year") else st["name"]
        cats_list = [x for x in st.get("categories", []) if x and x != "All"]
        cat_str = ", ".join(cats_list) if cats_list else st.get("category", "All")
        ns = {
            "_id": sid, "type": "series", "title": ft, "name": st["name"], "year": st.get("year", ""),
            "category": cat_str, "categories": cats_list or ([cat_str] if cat_str != "All" else ["All"]),
            "language": st.get("language", ""), "is_premium": st.get("is_premium", False),
            "file_id": None, "seasons": st.get("seasons", []), "thumb_url": thumb_url, "tg_thumb_id": st.get("tg_thumb_id"),
            "pinned": False, "ratings": [], "created_at": datetime.utcnow().isoformat() + "Z",
            "views": 0, "likes": [], "comments": []
        }
        await tdb["files"].insert_one(ns); invalidate_home_cache()
        asyncio.create_task(notify_new_post(c, ns, conf))
        await mo.edit_text(f"✅ **সিরিজ ও পোস্টার MongoDB-তে সেভ হয়েছে!**\n📺 **{ft}** | 🆔 `{sid}`\n📂 Categories: `{cat_str}`\n🖼 Poster URL: `{thumb_url or 'None'}`")
    except Exception as e:
        traceback.print_exc()
        await mo.edit_text(f"❌ সেভ করতে সমস্যা হয়েছে: `{e}`")

@app.on_callback_query(filters.regex(r"^srsave_final$") & filters.user(ADMIN_ID) & unique_cb)
async def srsave_final_cb(c, q): await finalize_save_series(c, q.from_user.id, q.message)

@app.on_message(filters.command("deleteseries", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_delete_series(c, m):
    raw_arg = re.sub(r"^/\w+(?:@\w+)?\s*", "", (m.text or "").strip(), count=1)
    if raw_arg:
        admin_steps[m.from_user.id] = {"step": "delsr_search_wait", "del_query": raw_arg}
        return await send_del_page(m, {"type": "series"}, "delsr", 0, edit=False, query=raw_arg)
    admin_steps.pop(m.from_user.id, None)
    await send_del_page(m, {"type": "series"}, "delsr", 0, edit=False)

@app.on_callback_query(filters.regex(r"^delsrsrch$") & filters.user(ADMIN_ID) & unique_cb)
async def delsrsrch_cb(c, q):
    admin_steps[q.from_user.id] = {"step": "delsr_search_wait"}
    await q.message.edit_text("🔍 **যে সিরিজ ডিলিট করতে চান, তার নাম লিখুন:**\nউদাহরণ: `Bachelor Point`", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("❌ বাতিল", callback_data="edsearch_cancel")]]))

@app.on_message(filters.text & filters.user(ADMIN_ID) & is_in_step("delsr_search_wait") & ~filters.regex(r"^/") & unique_msg)
async def handle_delsr_search(c, m):
    q_txt = m.text.strip()
    admin_steps[m.from_user.id] = {"step": "delsr_search_wait", "del_query": q_txt}
    await send_del_page(m, {"type": "series"}, "delsr", 0, edit=False, query=q_txt)

@app.on_callback_query(filters.regex(r"^delsrpg_") & filters.user(ADMIN_ID) & unique_cb)
async def delsrpg_cb(c, q):
    cur_q = admin_steps.get(q.from_user.id, {}).get("del_query", "")
    await send_del_page(q, {"type": "series"}, "delsr", int(q.data.split("_")[1]), edit=True, query=cur_q)

@app.on_callback_query(filters.regex(r"^delsr_") & filters.user(ADMIN_ID) & unique_cb)
async def delsr_cb(c, q):
    _, rest = q.data.split("_", 1)
    f_id, pg = rest.rsplit("_", 1)
    doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
    if doc is not None and tdb is not None:
        await tdb["files"].delete_one({"_id": doc["_id"]})
        for dx in await get_extra_dbs_async():
            try: await dx["posters"].delete_one({"_id": f_id})
            except: pass
        poster_cache_del(f_id)
        invalidate_home_cache()
        await q.answer(f"✅ {doc['title']} ডিলিট হয়েছে!", show_alert=True)
    cur_q = admin_steps.get(q.from_user.id, {}).get("del_query", "")
    await send_del_page(q, {"type": "series"}, "delsr", int(pg), edit=True, query=cur_q)

@app.on_message(filters.command(["editeseries", "editseries"], case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_edit_series(c, m):
    raw_arg = re.sub(r"^/\w+(?:@\w+)?\s*", "", (m.text or "").strip(), count=1)
    if not raw_arg:
        admin_steps[m.from_user.id] = {"step": "edsr_search_wait"}
        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("📋 সব সিরিজ দেখুন (Page by Page)", callback_data="edsrpage_all_0")],
            [InlineKeyboardButton("❌ বাতিল", callback_data="edsearch_cancel")]
        ])
        return await m.reply("🔍 **যে ওয়েব সিরিজ এডিট করতে চান, তার নাম, সাল বা আইডি লিখুন:**\nউদাহরণ: `Bachelor Point`", reply_markup=kb)
    await send_edit_search_page(m, m.from_user.id, True, raw_arg, 0, edit=False)

@app.on_message(filters.text & filters.user(ADMIN_ID) & is_in_step("edsr_search_wait") & ~filters.regex(r"^/") & unique_msg)
async def handle_edsr_search(c, m):
    await send_edit_search_page(m, m.from_user.id, True, m.text.strip(), 0, edit=False)

@app.on_callback_query(filters.regex(r"^edsragain$") & filters.user(ADMIN_ID) & unique_cb)
async def edsragain_cb(c, q):
    admin_steps[q.from_user.id] = {"step": "edsr_search_wait"}
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("📋 সব সিরিজ দেখুন", callback_data="edsrpage_all_0")],
        [InlineKeyboardButton("❌ বাতিল", callback_data="edsearch_cancel")]
    ])
    await q.message.edit_text("🔍 **নতুন করে সিরিজের নাম, সাল বা আইডি লিখুন:**\nউদাহরণ: `Bachelor Point`", reply_markup=kb)

@app.on_callback_query(filters.regex(r"^edsrpage_") & filters.user(ADMIN_ID) & unique_cb)
async def edsrpage_cb(c, q):
    _, mode_tag, pg_str = q.data.split("_", 2)
    cur_q = admin_steps.get(q.from_user.id, {}).get("search_query", "") if mode_tag == "q" else ""
    await send_edit_search_page(q, q.from_user.id, True, cur_q, int(pg_str), edit=True)

@app.on_callback_query(filters.regex(r"^edsrpick_") & filters.user(ADMIN_ID) & unique_cb)
async def edsrpick_cb(c, q):
    admin_steps.pop(q.from_user.id, None)
    await show_edit_series_panel(q, q.data.split("_", 1)[1], edit=True)

async def show_edit_series_panel(mq, f_id, edit=True):
    doc, _ = await find_file_in_all_dbs(f_id, use_cache=False)
    if doc is None: txt = "❌ পাওয়া যায়নি!"; return await (mq.message.edit_text(txt) if edit else mq.reply(txt))
    ssns = doc.get("seasons", []); te = sum(len(s.get("episodes", [])) for s in ssns)
    cats_disp = ", ".join(get_doc_categories(doc))
    txt = f"📺 **Edit Series:** `{doc['title']}`\n🆔 `{f_id}` | 📂 `{cats_disp}` | 🌐 `{doc.get('language','None')}`\n📌 Pin: `{'Yes' if doc.get('pinned') else 'No'}` | 💎 VIP: `{'Yes' if doc.get('is_premium') else 'No'}`\n📚 Seasons: `{len(ssns)}` | Eps: `{te}`"
    btns = [[InlineKeyboardButton("✏️ Name/Year", callback_data=f"edsr_name_{f_id}"), InlineKeyboardButton("🖼 Poster", callback_data=f"edsr_poster_{f_id}")],
            [InlineKeyboardButton("📂 Categories", callback_data=f"edsr_cat_{f_id}"), InlineKeyboardButton("🌐 Language", callback_data=f"edsr_lang_{f_id}")],
            [InlineKeyboardButton("➕ Add Season", callback_data=f"edsr_addssn_{f_id}"), InlineKeyboardButton("📚 Manage Seasons", callback_data=f"edsr_mng_{f_id}")],
            [InlineKeyboardButton("📌 Pin", callback_data=f"edsr_pin_{f_id}"), InlineKeyboardButton("💎 Premium", callback_data=f"edsr_prem_{f_id}")],
            [InlineKeyboardButton("🗑 Delete Series", callback_data=f"edsr_del_{f_id}")]]
    if edit: await mq.message.edit_text(txt, reply_markup=InlineKeyboardMarkup(btns))
    else: await mq.reply(txt, reply_markup=InlineKeyboardMarkup(btns))

async def show_edsr_cat_screen(mo, uid, f_id):
    st = admin_steps.get(uid)
    if not st: return
    sel = st.get("categories", [])
    mk, _ = await get_multi_cat_markup(f"edsrcat_tog_{f_id}", f"edsrcat_all_{f_id}", f"edsrcat_clr_{f_id}", f"edsrcat_save_{f_id}", sel, back_cb=f"edsrpick_{f_id}", done_label="💾 Save Categories")
    await mo.edit_text(f"📂 **Categories সিলেক্ট করুন (একাধিক / আনলিমিটেড):**\n📌 নির্বাচিত: `{format_cats_str(sel)}`", reply_markup=mk)

@app.on_callback_query(filters.regex(r"^edsr_") & filters.user(ADMIN_ID) & unique_cb)
async def edsr_cb(c, q):
    _, act, f_id = q.data.split("_", 2); doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
    if doc is None or tdb is None: return await q.answer("❌ পাওয়া যায়নি!", show_alert=True)
    db_id = doc["_id"]
    if act == "pin": await tdb["files"].update_one({"_id": db_id}, {"$set": {"pinned": not doc.get("pinned", False)}}); invalidate_home_cache(); return await show_edit_series_panel(q, f_id, edit=True)
    elif act == "prem": await tdb["files"].update_one({"_id": db_id}, {"$set": {"is_premium": not doc.get("is_premium", False)}}); invalidate_home_cache(); return await show_edit_series_panel(q, f_id, edit=True)
    elif act == "del":
        await tdb["files"].delete_one({"_id": db_id})
        for dx in await get_extra_dbs_async():
            try: await dx["posters"].delete_one({"_id": f_id})
            except: pass
        poster_cache_del(f_id); invalidate_home_cache(); return await q.message.edit_text(f"✅ **{doc['title']}** ডিলিট হয়েছে!")
    elif act == "name": admin_steps[q.from_user.id] = {"step": "edsr_name_wait", "f_id": f_id}; return await q.message.edit_text("✏️ নতুন নাম ও সাল দিন:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data=f"edsrpick_{f_id}")]]))
    elif act == "poster": admin_steps[q.from_user.id] = {"step": "edsr_poster_wait", "f_id": f_id}; return await q.message.edit_text("🖼 নতুন ল্যান্ডস্কোপ পোস্টার ছবি অথবা ছবির লিংক দিন:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data=f"edsrpick_{f_id}")]]))
    elif act == "cat":
        cats = await get_categories_list()
        if not cats: return await q.answer("❌ আগে /setcategory দিয়ে ক্যাটাগরি অ্যাড করুন!", show_alert=True)
        cur_cats = [x for x in get_doc_categories(doc) if x != "All"]
        admin_steps[q.from_user.id] = {"step": "edsr_cat_pick", "f_id": f_id, "categories": cur_cats}
        return await show_edsr_cat_screen(q.message, q.from_user.id, f_id)
    elif act == "lang":
        ls = await get_languages_list()
        if not ls: return await q.answer("❌ আগে /setlanguage দিয়ে ভাষা অ্যাড করুন!", show_alert=True)
        btns = [[InlineKeyboardButton(f"🌐 {ln}", callback_data=f"edsrlang_{f_id}_{i}")] for i, ln in enumerate(ls)] + [[InlineKeyboardButton("⬅️ Back", callback_data=f"edsrpick_{f_id}")]]
        return await q.message.edit_text("🌐 Language সিলেক্ট করুন:", reply_markup=InlineKeyboardMarkup(btns))
    elif act == "addssn": admin_steps[q.from_user.id] = {"step": "edsr_addssn_no", "f_id": f_id}; return await q.message.edit_text("📺 নতুন Season নম্বর লিখুন:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data=f"edsrpick_{f_id}")]]))
    elif act == "mng":
        ssns = doc.get("seasons", [])
        if not ssns: return await q.answer("❌ কোনো সিজন নেই!", show_alert=True)
        btns = [[InlineKeyboardButton(f"📺 Season {clean_season_no(s['season_no'])} ({len(s.get('episodes', []))} Eps)", callback_data=f"edsrs_{f_id}_{i}")] for i, s in enumerate(ssns)] + [[InlineKeyboardButton("⬅️ Back", callback_data=f"edsrpick_{f_id}")]]
        return await q.message.edit_text("📚 সিজন সিলেক্ট করুন:", reply_markup=InlineKeyboardMarkup(btns))

@app.on_callback_query(filters.regex(r"^edsrcat_") & filters.user(ADMIN_ID) & unique_cb)
async def edsrcat_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st or "f_id" not in st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    f_id = st["f_id"]
    cats = await get_categories_list()
    sel = list(st.get("categories", []))
    if q.data.startswith("edsrcat_tog_"):
        idx = int(q.data.rsplit("_", 1)[1])
        if 0 <= idx < len(cats):
            cn = cats[idx]
            if cn in sel: sel.remove(cn)
            else: sel.append(cn)
        st["categories"] = sel
        await q.answer(f"নির্বাচিত: {len(sel)}টি")
        return await show_edsr_cat_screen(q.message, q.from_user.id, f_id)
    elif q.data.startswith("edsrcat_all_"):
        st["categories"] = list(cats)
        await q.answer(f"✅ সব ({len(cats)}টি) সিলেক্ট হয়েছে!")
        return await show_edsr_cat_screen(q.message, q.from_user.id, f_id)
    elif q.data.startswith("edsrcat_clr_"):
        st["categories"] = []
        await q.answer("🗑 ক্লিয়ার করা হয়েছে!")
        return await show_edsr_cat_screen(q.message, q.from_user.id, f_id)
    elif q.data.startswith("edsrcat_save_"):
        admin_steps.pop(q.from_user.id, None)
        doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
        if doc is not None and tdb is not None:
            cats_list = [x for x in sel if x and x != "All"]
            cat_str = ", ".join(cats_list) if cats_list else "All"
            await tdb["files"].update_one({"_id": doc["_id"]}, {"$set": {"category": cat_str, "categories": cats_list or ["All"]}})
            invalidate_home_cache()
            await q.answer("✅ Categories সেভ হয়েছে!")
        return await show_edit_series_panel(q, f_id, edit=True)

@app.on_callback_query(filters.regex(r"^edsrlang_") & filters.user(ADMIN_ID) & unique_cb)
async def edsrlang_cb(c, q):
    _, rest = q.data.split("_", 1); f_id, idx = rest.rsplit("_", 1)
    ls = await get_languages_list(); doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
    if doc is not None and tdb is not None: await tdb["files"].update_one({"_id": doc["_id"]}, {"$set": {"language": ls[int(idx)]}}); invalidate_home_cache()
    await show_edit_series_panel(q, f_id, edit=True)

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("edsr_name_wait") & ~filters.regex(r"^/") & unique_msg)
async def handle_edsr_name(c, m):
    st = admin_steps.pop(m.from_user.id, None)
    if not st or "f_id" not in st: return
    f_id = st["f_id"]; n, y = parse_name_year(m.text, ""); ft = f"{n} ({y})" if y else n; doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
    if doc is not None and tdb is not None: await tdb["files"].update_one({"_id": doc["_id"]}, {"$set": {"name": n, "year": y, "title": ft}}); invalidate_home_cache()
    await show_edit_series_panel(m, f_id, edit=False)

@app.on_message((filters.photo | filters.document) & filters.user(ADMIN_ID) & filters.private & is_in_step("edsr_poster_wait") & unique_msg)
async def handle_edsr_poster(c, m):
    st = admin_steps.get(m.from_user.id)
    if not st or "f_id" not in st: return
    f_id = st["f_id"]; msg = await m.reply("⏳ পোস্টার অপ্টিমাইজ ও MongoDB-তে আপডেট হচ্ছে...")
    try:
        enc, mime, tg_fid, err = await extract_image_from_message(c, m)
        if err or not enc:
            return await msg.edit_text(err or "❌ পোস্টার আপডেট ব্যর্থ! আবার ছবি পাঠান বা `/cancel` দিন।")
        doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
        if doc is None or tdb is None:
            admin_steps.pop(m.from_user.id, None)
            return await msg.edit_text("❌ সিরিজটি ডাটাবেজে পাওয়া যায়নি!")
        conf = await get_config(); live_url = get_live_web_url(conf)
        purl = await save_poster_to_mongo(tdb, f_id, enc, mime, live_url)
        await tdb["files"].update_one({"_id": doc["_id"]}, {"$set": {"thumb_url": purl, "tg_thumb_id": tg_fid, "branded_covers": {}}})
        invalidate_home_cache()
        admin_steps.pop(m.from_user.id, None)
        await msg.delete(); await show_edit_series_panel(m, f_id, edit=False)
    except Exception as e:
        traceback.print_exc()
        await msg.edit_text(f"❌ পোস্টার আপডেট এরর: `{e}`")

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("edsr_poster_wait") & ~filters.regex(r"^/") & unique_msg)
async def handle_edsr_poster_url(c, m):
    url = m.text.strip()
    if not url.startswith("http"):
        return await m.reply("❌ দয়া করে ছবি অথবা সঠিক ইমেজ লিংক (`https://...`) পাঠান।")
    st = admin_steps.pop(m.from_user.id, None)
    if not st or "f_id" not in st: return
    f_id = st["f_id"]; msg = await m.reply("⏳ MongoDB-তে পোস্টার আপডেট হচ্ছে...")
    try:
        doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
        if doc is None or tdb is None: return await msg.edit_text("❌ সিরিজটি ডাটাবেজে পাওয়া যায়নি!")
        conf = await get_config(); live_url = get_live_web_url(conf)
        purl = url
        try:
            r = await asyncio.to_thread(requests.get, url, timeout=10)
            ct = r.headers.get("Content-Type", "image/jpeg").split(";")[0].strip()
            if r.status_code == 200 and r.content and len(r.content) <= 10 * 1024 * 1024 and ct.startswith("image/"):
                raw_c, mime_c = await asyncio.to_thread(_compress_cover_bytes_sync, r.content, "image/jpeg" if ct == "image/jpg" else ct)
                purl = await save_poster_to_mongo(tdb, f_id, base64.b64encode(raw_c).decode("utf-8"), mime_c, live_url)
        except: pass
        await tdb["files"].update_one({"_id": doc["_id"]}, {"$set": {"thumb_url": purl, "tg_thumb_id": None, "branded_covers": {}}})
        invalidate_home_cache()
        await msg.delete(); await show_edit_series_panel(m, f_id, edit=False)
    except Exception as e:
        await msg.edit_text(f"❌ এরর: `{e}`")

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("edsr_addssn_no") & ~filters.regex(r"^/") & unique_msg)
async def handle_edsr_addssn(c, m):
    st = admin_steps.pop(m.from_user.id, None)
    if not st or "f_id" not in st: return
    f_id = st["f_id"]; sno = clean_season_no(m.text.strip()); doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
    if doc is not None and tdb is not None:
        ssns = doc.get("seasons", []); si = next((i for i, s in enumerate(ssns) if clean_season_no(s["season_no"]).lower() == sno.lower()), None)
        if si is None: ssns.append({"season_no": sno, "episodes": []}); si = len(ssns) - 1; await tdb["files"].update_one({"_id": doc["_id"]}, {"$set": {"seasons": ssns}}); invalidate_home_cache()
        await show_edit_season_panel(m, f_id, si, edit=False)

async def show_edit_season_panel(mq, f_id, si, edit=True):
    doc, _ = await find_file_in_all_dbs(f_id, use_cache=False)
    if doc is None or si >= len(doc.get("seasons", [])): return
    ssn = doc["seasons"][si]
    btns = [[InlineKeyboardButton(f"🎬 Ep {clean_ep_no(e['ep_no'])} ({len(e.get('qualities', []))} Q)", callback_data=f"edsrep_view_{f_id}_{si}_{ei}")] for ei, e in enumerate(ssn.get("episodes", []))]
    btns += [[InlineKeyboardButton("➕ Add Episode", callback_data=f"edsrep_add_{f_id}_{si}")], [InlineKeyboardButton("🗑 Delete Season", callback_data=f"edsrep_delssn_{f_id}_{si}")], [InlineKeyboardButton("⬅️ Back", callback_data=f"edsr_mng_{f_id}")]]
    txt = f"📺 **{doc['title']} — Season {clean_season_no(ssn['season_no'])}**"
    if edit: await mq.message.edit_text(txt, reply_markup=InlineKeyboardMarkup(btns))
    else: await mq.reply(txt, reply_markup=InlineKeyboardMarkup(btns))

@app.on_callback_query(filters.regex(r"^edsrs_") & filters.user(ADMIN_ID) & unique_cb)
async def edsrs_cb(c, q):
    admin_steps.pop(q.from_user.id, None)
    _, rest = q.data.split("_", 1); f_id, si = rest.rsplit("_", 1)
    await show_edit_season_panel(q, f_id, int(si), edit=True)

def _calc_next_ep_no(doc, si, cur_ep_no=None):
    if cur_ep_no and str(cur_ep_no).isdigit():
        return str(int(cur_ep_no) + 1)
    try:
        eps = doc["seasons"][si].get("episodes", [])
        nums = [int(clean_ep_no(e.get("ep_no", "0"))) for e in eps if clean_ep_no(e.get("ep_no", "")).isdigit()]
        if nums: return str(max(nums) + 1)
        return str(len(eps) + 1)
    except:
        return "1"

async def show_edsr_addq_screen(mq, uid, f_id, edit=True, prefix="➕ ভাষা ও Quality সিলেক্ট করুন:"):
    st = admin_steps.get(uid)
    if not st: return
    st["step"] = "edsr_addq_pick"
    si = st["s_idx"]; eno = st["cur_ep_no"]; cur_l = st.get("current_lang", "")
    langs = await get_languages_list()
    pend = st.get("pending_ops", [])
    extra = [[InlineKeyboardButton("⏭ Next Episode", callback_data=f"edsrnext_{f_id}_{si}")]]
    if pend:
        extra.append([InlineKeyboardButton(f"👁 Review & Confirm ({len(pend)})", callback_data=f"edsrrev_{f_id}")])
    back_cb = f"edsrep_view_{f_id}_{si}_{st['orig_ei']}" if st.get("orig_ei") is not None else f"edsrs_{f_id}_{si}"
    back_lbl = "⬅️ Back (Discard Pending)" if pend else "⬅️ Back"
    mk = get_quality_lang_markup("edsrqadd", back_cb, back_lbl, None, langs=langs, cur_lang=cur_l, lang_prefix=f"edsrqlang_{f_id}", extra_rows=extra)
    cur_ep_pend = [f"{x['name']}({x.get('lang') or 'Def'})" for x in pend if x["ep_no"] == eno and x["s_idx"] == si]
    txt = f"{prefix}\n\n📺 SeasonIdx `{si+1}` | 🎬 **Episode {eno}**\n🌐 নির্বাচিত ভাষা: **{cur_l or 'Default'}**\n📦 এই এপিসোডে Pending: `{', '.join(cur_ep_pend) or 'None'}`\n📊 মোট Pending (সব এপিসোড): `{len(pend)}` _(Confirm না করা পর্যন্ত সাইটে এড হবে না)_"
    if edit: await mq.edit_text(txt, reply_markup=mk)
    else: await mq.reply(txt, reply_markup=mk)

@app.on_callback_query(filters.regex(r"^edsrep_") & filters.user(ADMIN_ID) & unique_cb)
async def edsrep_cb(c, q):
    _, act, rest = q.data.split("_", 2)
    if act == "view":
        admin_steps.pop(q.from_user.id, None)
        f_id, si, ei = rest.rsplit("_", 2)
        return await show_edit_ep_panel(q, f_id, int(si), int(ei), edit=True)
    elif act == "add":
        f_id, si_s = rest.rsplit("_", 1); si = int(si_s)
        doc, _ = await find_file_in_all_dbs(f_id, use_cache=False)
        if doc is None: return await q.answer("❌ পাওয়া যায়নি!", show_alert=True)
        nxt = _calc_next_ep_no(doc, si)
        admin_steps[q.from_user.id] = {"step": "edsr_addep_no", "f_id": f_id, "s_idx": si, "current_lang": doc.get("language", ""), "pending_ops": []}
        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton(f"🎬 Episode {nxt}", callback_data=f"edsrgoep_{f_id}_{si}_{nxt}")],
            [InlineKeyboardButton("⬅️ Back", callback_data=f"edsrs_{f_id}_{si}")]
        ])
        return await q.message.edit_text("🎬 নতুন **Episode নম্বর** লিখুন অথবা নিচের বাটনে চাপ দিন:", reply_markup=kb)
    elif act == "delssn":
        f_id, si_s = rest.rsplit("_", 1); si = int(si_s); doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
        if doc is not None and tdb is not None:
            ssns = doc.get("seasons", [])
            if 0 <= si < len(ssns): ssns.pop(si)
            await tdb["files"].update_one({"_id": doc["_id"]}, {"$set": {"seasons": ssns}}); invalidate_home_cache()
        return await show_edit_series_panel(q, f_id, edit=True)
    elif act == "delep":
        f_id, si_s, ei_s = rest.rsplit("_", 2); si, ei = int(si_s), int(ei_s); doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
        if doc is not None and tdb is not None:
            ssns = doc.get("seasons", [])
            if 0 <= si < len(ssns) and 0 <= ei < len(ssns[si]["episodes"]): ssns[si]["episodes"].pop(ei)
            await tdb["files"].update_one({"_id": doc["_id"]}, {"$set": {"seasons": ssns}}); invalidate_home_cache()
        return await show_edit_season_panel(q, f_id, si, edit=True)
    elif act == "addq":
        f_id, si_s, ei_s = rest.rsplit("_", 2); si, ei = int(si_s), int(ei_s)
        doc, _ = await find_file_in_all_dbs(f_id, use_cache=False)
        if doc is None: return await q.answer("❌ পাওয়া যায়নি!", show_alert=True)
        ep = doc["seasons"][si]["episodes"][ei]
        admin_steps[q.from_user.id] = {
            "step": "edsr_addq_pick", "f_id": f_id, "s_idx": si, "orig_ei": ei,
            "cur_ep_no": clean_ep_no(ep["ep_no"]), "current_lang": doc.get("language", ""), "pending_ops": []
        }
        return await show_edsr_addq_screen(q.message, q.from_user.id, f_id, edit=True)
    elif act == "delqmenu":
        f_id, si_s, ei_s = rest.rsplit("_", 2); si, ei = int(si_s), int(ei_s); doc, _ = await find_file_in_all_dbs(f_id, use_cache=False); qs = doc["seasons"][si]["episodes"][ei].get("qualities", [])
        if not qs: return await q.answer("❌ কোনো কোয়ালিটি নেই!", show_alert=True)
        btns = [[InlineKeyboardButton(f"❌ {ql['name']} ({ql.get('lang') or 'Def'})", callback_data=f"edsrqdel_{f_id}_{si}_{ei}_{qi}")] for qi, ql in enumerate(qs)] + [[InlineKeyboardButton("⬅️ Back", callback_data=f"edsrep_view_{f_id}_{si}_{ei}")]]
        return await q.message.edit_text("🗑 ডিলিট করতে ক্লিক করুন:", reply_markup=InlineKeyboardMarkup(btns))

async def show_edit_ep_panel(mq, f_id, si, ei, edit=True):
    doc, _ = await find_file_in_all_dbs(f_id, use_cache=False); ssn = doc["seasons"][si]; ep = ssn["episodes"][ei]
    q_str = ", ".join([f"{x['name']}({x.get('lang') or 'Def'})" for x in ep.get("qualities", [])]) or "None"
    txt = f"🎬 **{doc['title']}** | S{clean_season_no(ssn['season_no'])} E{clean_ep_no(ep['ep_no'])}\n🎞 Qualities: `{q_str}`"
    btns = [[InlineKeyboardButton("➕ Add Quality", callback_data=f"edsrep_addq_{f_id}_{si}_{ei}"), InlineKeyboardButton("🗑 Delete Quality", callback_data=f"edsrep_delqmenu_{f_id}_{si}_{ei}")],
            [InlineKeyboardButton("🗑 Delete Episode", callback_data=f"edsrep_delep_{f_id}_{si}_{ei}")], [InlineKeyboardButton("⬅️ Back", callback_data=f"edsrs_{f_id}_{si}")]]
    if edit: await mq.message.edit_text(txt, reply_markup=InlineKeyboardMarkup(btns))
    else: await mq.reply(txt, reply_markup=InlineKeyboardMarkup(btns))

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("edsr_addep_no") & ~filters.regex(r"^/") & unique_msg)
async def handle_edsr_addep(c, m):
    st = admin_steps.get(m.from_user.id)
    if not st or "f_id" not in st: return
    st["cur_ep_no"] = clean_ep_no(m.text.strip())
    st["orig_ei"] = None
    await show_edsr_addq_screen(m, m.from_user.id, st["f_id"], edit=False)

@app.on_callback_query(filters.regex(r"^edsrqlang_") & filters.user(ADMIN_ID) & unique_cb)
async def edsrqlang_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st or "f_id" not in st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    _, rest = q.data.split("_", 1); f_id, val = rest.rsplit("_", 1)
    if val == "none": st["current_lang"] = ""
    else:
        langs = await get_languages_list(); idx = int(val)
        st["current_lang"] = langs[idx] if idx < len(langs) else ""
    await q.answer(f"🌐 ভাষা: {st['current_lang'] or 'Default'}")
    await show_edsr_addq_screen(q.message, q.from_user.id, f_id, edit=True)

@app.on_callback_query(filters.regex(r"^edsrnext_") & filters.user(ADMIN_ID) & unique_cb)
async def edsrnext_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st or "f_id" not in st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    _, rest = q.data.split("_", 1); f_id, si_s = rest.rsplit("_", 1); si = int(si_s)
    doc, _ = await find_file_in_all_dbs(f_id, use_cache=False)
    nxt = _calc_next_ep_no(doc, si, st.get("cur_ep_no"))
    st["step"] = "edsr_nextep_wait"; st["s_idx"] = si
    btns = [[InlineKeyboardButton(f"🎬 Episode {nxt}", callback_data=f"edsrgoep_{f_id}_{si}_{nxt}")]]
    if st.get("pending_ops"):
        btns.append([InlineKeyboardButton(f"👁 Review & Confirm ({len(st['pending_ops'])})", callback_data=f"edsrrev_{f_id}")])
    btns.append([InlineKeyboardButton("⬅️ Back", callback_data=f"edsraddmore_{f_id}")])
    await q.message.edit_text(f"⏭ **Next Episode (Season {si+1}):**\nনতুন **Episode নম্বর** লিখুন অথবা নিচের বাটনে ক্লিক করুন:", reply_markup=InlineKeyboardMarkup(btns))

@app.on_callback_query(filters.regex(r"^edsrgoep_") & filters.user(ADMIN_ID) & unique_cb)
async def edsrgoep_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st or "f_id" not in st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    _, rest = q.data.split("_", 1); f_id, si_s, eno = rest.rsplit("_", 2)
    st["s_idx"] = int(si_s); st["cur_ep_no"] = clean_ep_no(eno); st["orig_ei"] = None
    await show_edsr_addq_screen(q.message, q.from_user.id, f_id, edit=True)

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("edsr_nextep_wait") & ~filters.regex(r"^/") & unique_msg)
async def handle_edsr_nextep(c, m):
    st = admin_steps.get(m.from_user.id)
    if not st or "f_id" not in st: return
    st["cur_ep_no"] = clean_ep_no(m.text.strip()); st["orig_ei"] = None
    await show_edsr_addq_screen(m, m.from_user.id, st["f_id"], edit=False)

@app.on_callback_query(filters.regex(r"^edsrqdel_") & filters.user(ADMIN_ID) & unique_cb)
async def edsrqdel_cb(c, q):
    _, rest = q.data.split("_", 1); f_id, si_s, ei_s, qi_s = rest.rsplit("_", 3)
    si, ei, qi = int(si_s), int(ei_s), int(qi_s); doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
    if doc is not None and tdb is not None:
        ssns = doc.get("seasons", []); qs = ssns[si]["episodes"][ei]["qualities"]
        if 0 <= qi < len(qs): qs.pop(qi)
        await tdb["files"].update_one({"_id": doc["_id"]}, {"$set": {"seasons": ssns}}); invalidate_home_cache()
    await show_edit_ep_panel(q, f_id, si, ei, edit=True)

@app.on_callback_query(filters.regex(r"^edsrqadd_") & filters.user(ADMIN_ID) & unique_cb)
async def edsrqadd_cb(c, q):
    v = q.data.split("_", 1)[1]; st = admin_steps.get(q.from_user.id)
    if not st or "f_id" not in st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    f_id = st["f_id"]
    back_kb = InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Quality", callback_data=f"edsraddmore_{f_id}")]])
    if v == "custom": st["step"] = "edsr_custom_qname"; return await q.message.edit_text("✏️ কাস্টম কোয়ালিটির নাম লিখুন:", reply_markup=back_kb)
    st["current_quality"] = v; st["step"] = "edsr_addq_file"; await q.message.edit_text(f"📤 এবার E{st['cur_ep_no']} **{v}** [🌐 {st.get('current_lang') or 'Default'}] ফাইল পাঠান:", reply_markup=back_kb)

@app.on_callback_query(filters.regex(r"^edsraddmore_") & filters.user(ADMIN_ID) & unique_cb)
async def edsraddmore_cb(c, q):
    f_id = q.data.split("_", 1)[1]
    if q.from_user.id not in admin_steps: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    await show_edsr_addq_screen(q.message, q.from_user.id, f_id, edit=True)

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("edsr_custom_qname") & ~filters.regex(r"^/") & unique_msg)
async def handle_edsr_cq(c, m):
    st = admin_steps.get(m.from_user.id)
    if not st or "f_id" not in st: return
    st["current_quality"] = m.text.strip(); st["step"] = "edsr_addq_file"
    back_kb = InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Quality", callback_data=f"edsraddmore_{st['f_id']}")]])
    await m.reply(f"📤 এবার E{st['cur_ep_no']} **{m.text.strip()}** [🌐 {st.get('current_lang') or 'Default'}] ফাইল পাঠান:", reply_markup=back_kb)

@app.on_message((filters.video | filters.document | filters.audio) & filters.user(ADMIN_ID) & filters.private & is_in_step("edsr_addq_file") & unique_msg)
async def handle_edsr_qf(c, m):
    st = admin_steps.get(m.from_user.id)
    if not st or "f_id" not in st: return
    f_id, si, eno, qn, ql = st["f_id"], st["s_idx"], st["cur_ep_no"], st["current_quality"], st.get("current_lang", "")
    fid = m.video.file_id if m.video else (m.document.file_id if m.document else m.audio.file_id)
    st.setdefault("pending_ops", []).append({"s_idx": si, "ep_no": eno, "name": qn, "lang": ql, "file_id": fid})
    await show_edsr_addq_screen(m, m.from_user.id, f_id, edit=False, prefix=f"✅ E{eno} **{qn}** [🌐 {ql or 'Default'}] অস্থায়ীভাবে যুক্ত হয়েছে!")

async def render_edsr_review(mo, st, edit=True):
    f_id = st["f_id"]; si = st["s_idx"]; pend = st.get("pending_ops", [])
    lines = "\n".join([f"  `{i+1}.` S{x['s_idx']+1} E{x['ep_no']} — 🎬 **{x['name']}** [🌐 `{x.get('lang') or 'Default'}`]" for i, x in enumerate(pend)]) or "  ⚠️ কোনো পেন্ডিং ফাইল নেই!"
    txt = f"👁 **Review & Confirm Series Edit (সাইটে এখনো সেভ হয়নি):**\n\n📦 যোগ হতে যাওয়া ফাইল ({len(pend)}):\n{lines}\n\n👇 ভুল থাকলে রিমুভ করুন অথবা **Confirm** চাপুন:"
    btns = [[InlineKeyboardButton(f"🗑 Remove #{i+1}: E{x['ep_no']} {x['name']} ({x.get('lang') or 'Def'})", callback_data=f"edsrrmq_{f_id}_{i}")] for i, x in enumerate(pend)]
    btns.append([InlineKeyboardButton("⏭ Next Episode", callback_data=f"edsrnext_{f_id}_{si}"), InlineKeyboardButton(f"➕ Add to E{st['cur_ep_no']}", callback_data=f"edsraddmore_{f_id}")])
    if pend:
        btns.append([InlineKeyboardButton("✅ Confirm & Save to Site", callback_data=f"edsrconf_{f_id}")])
    btns.append([InlineKeyboardButton("❌ Discard & Back", callback_data=f"edsrs_{f_id}_{si}")])
    if edit: await mo.edit_text(txt, reply_markup=InlineKeyboardMarkup(btns))
    else: await mo.reply(txt, reply_markup=InlineKeyboardMarkup(btns))

@app.on_callback_query(filters.regex(r"^edsrrev_") & filters.user(ADMIN_ID) & unique_cb)
async def edsrrev_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st or "f_id" not in st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    await render_edsr_review(q.message, st, edit=True)

@app.on_callback_query(filters.regex(r"^edsrrmq_") & filters.user(ADMIN_ID) & unique_cb)
async def edsrrmq_cb(c, q):
    st = admin_steps.get(q.from_user.id)
    if not st or "f_id" not in st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    _, rest = q.data.split("_", 1); _, idx_s = rest.rsplit("_", 1); idx = int(idx_s)
    pend = st.get("pending_ops", [])
    if 0 <= idx < len(pend):
        rem = pend.pop(idx)
        await q.answer(f"🗑 E{rem['ep_no']} {rem['name']} রিমুভ হয়েছে!")
    await render_edsr_review(q.message, st, edit=True)

@app.on_callback_query(filters.regex(r"^edsrconf_") & filters.user(ADMIN_ID) & unique_cb)
async def edsrconf_cb(c, q):
    st = admin_steps.pop(q.from_user.id, None)
    if not st or "f_id" not in st: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    f_id = st["f_id"]; si_ret = st["s_idx"]; pend = st.get("pending_ops", [])
    if not pend: return await show_edit_season_panel(q, f_id, si_ret, edit=True)
    doc, tdb = await find_file_in_all_dbs(f_id, use_cache=False)
    if doc is not None and tdb is not None:
        ssns = doc.get("seasons", [])
        for op in pend:
            s_i = op["s_idx"]
            if not (0 <= s_i < len(ssns)): continue
            eps = ssns[s_i].setdefault("episodes", [])
            eno = clean_ep_no(op["ep_no"])
            ei = next((i for i, e in enumerate(eps) if clean_ep_no(e.get("ep_no", "")).lower() == eno.lower()), None)
            if ei is None:
                eps.append({"ep_no": eno, "qualities": []})
                ei = len(eps) - 1
            eps[ei].setdefault("qualities", []).append({"name": op["name"], "lang": op.get("lang", ""), "file_id": op["file_id"]})
        await tdb["files"].update_one({"_id": doc["_id"]}, {"$set": {"seasons": ssns}})
        invalidate_home_cache()
        await q.answer(f"✅ {len(pend)}টি ফাইল সাইটে সেভ হয়েছে!", show_alert=True)
    await show_edit_season_panel(q, f_id, si_ret, edit=True)

# ==========================================
# 9. LEGACY COMMANDS & SEPARATE ZONE / DIRECT LINK TASKS
# ==========================================
@app.on_message(filters.command("addfile", case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_addfile(c, m): admin_steps[m.from_user.id] = {"step": "name"}; await m.reply("১. ফাইলের নাম/টাইটেল দিন (যেমন: `Pushpa 2`):")

@app.on_message(filters.text & filters.user(ADMIN_ID) & filters.private & is_in_step("name") & ~filters.regex(r"^/") & unique_msg)
async def handle_admin_name(c, m): admin_steps[m.from_user.id]["title"] = m.text; admin_steps[m.from_user.id]["step"] = "thumb"; await m.reply("২. ফাইলের ল্যান্ডস্কোপ ছবি (Photo) দিন:")

@app.on_message((filters.photo | filters.document) & filters.user(ADMIN_ID) & filters.private & is_in_step("thumb") & unique_msg)
async def handle_admin_photo(c, m):
    msg = await m.reply("⏳ সেভ হচ্ছে...")
    enc, mime, tg_fid, err = await extract_image_from_message(c, m)
    if err or not enc:
        return await msg.edit_text(err or "❌ ছবি সেভ করা যায়নি, আবার ছবি পাঠান!")
    admin_steps[m.from_user.id]["poster_b64"] = enc
    admin_steps[m.from_user.id]["poster_mime"] = mime
    admin_steps[m.from_user.id]["tg_thumb_id"] = tg_fid
    await msg.edit_text("ভিডিও টাইপ?", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("💎 Premium", callback_data="ftype_prem")], [InlineKeyboardButton("👤 Regular", callback_data="ftype_reg")]]))

@app.on_callback_query(filters.regex(r"^ftype_") & filters.user(ADMIN_ID) & unique_cb)
async def filetype_cb(c, q): admin_steps[q.from_user.id]["is_premium"] = (q.data == "ftype_prem"); admin_steps[q.from_user.id]["step"] = "file"; await q.message.edit_text("✅ ৩. মূল ফাইল দিন:")

@app.on_message((filters.video | filters.document | filters.audio) & filters.user(ADMIN_ID) & filters.private & is_in_step("file") & unique_msg)
async def handle_admin_file(c, m):
    msg = await m.reply("⏳ সেভ হচ্ছে..."); sid = ''.join(random.choices(string.ascii_letters + string.digits, k=8))
    fid = m.video.file_id if m.video else (m.document.file_id if m.document else m.audio.file_id)
    tdb = await pick_least_used_db_async()
    st_data = admin_steps[m.from_user.id]
    conf = await get_config(); live_url = get_live_web_url(conf)
    thumb_url = ""
    if st_data.get("poster_b64"):
        thumb_url = await save_poster_to_mongo(tdb, sid, st_data["poster_b64"], st_data.get("poster_mime", "image/jpeg"), live_url)
    n, y = parse_name_year(st_data["title"], "")
    nf = {"_id": sid, "title": st_data["title"], "name": n or st_data["title"], "year": y, "category": "All", "categories": ["All"], "is_premium": st_data.get("is_premium", False), "file_id": fid, "thumb_url": thumb_url, "tg_thumb_id": st_data.get("tg_thumb_id"), "created_at": datetime.utcnow().isoformat() + "Z", "views": 0, "likes": [], "comments": []}
    await tdb["files"].insert_one(nf); del admin_steps[m.from_user.id]; invalidate_home_cache()
    asyncio.create_task(notify_new_post(c, nf, conf))
    await msg.edit_text(f"✅ ফাইল ও পোস্টার MongoDB-তে অ্যাড হয়েছে! ID: `{sid}`")

LEGACY_EXAMPLES = {
    "vidtitel": "`/vidtitel নতুন বাংলা নাটক`", "delfile": "`/delfile AbCd1234`",
    "mongo": "`/mongo mongodb+srv://user:pass@cluster.mongodb.net/`",
    "autochannel": "`/autochannel -100123456789 30 60`", "spincoin": "`/spincoin 10-50`",
    "addtask": "`/addtask Join Channel | https://t.me/mychannel | 50` বা Zone: `/addtask Watch Ad | 12242829 | 30 | 2`",
    "addzonetask": "`/addzonetask Monetag Task | 12242829 | 30` (অপশনাল স্টেপ: `| 2`)",
    "addlinktask": "`/addlinktask Direct Link Task | https://example.com/ad | 30` (অপশনাল স্টেপ: `| 2`)",
    "addlink": "`/addlink https://example.com`",
    "addcnl": "`/addcnl Backup Channel https://t.me/mychannel`", "vercnl": "`/vercnl -100123456789 https://t.me/mychannel`",
    "usd": "`/usd 100 5` (100 Coins = 5 USD)", "bdt": "`/bdt 100 50` (100 Coins = 50 BDT)",
    "addcred": "`/addcred 500 = 7 d`", "addrdiem": "`/addrdiem 12345678 30 d`", "allred": "`/allred 100 10-50`"
}

@app.on_message(filters.command(["vidtitel", "deltitel", "delpromot", "delfile", "delall", "mongo", "delmongo", "mongostats", "lockall", "autochannel", "delautochannel", "spincoin", "addtask", "addzonetask", "addlinktask", "deltask", "addlink", "delink", "addcnl", "delcnl", "vercnl", "delvrcnl", "logo", "autvid", "usd", "bdt", "addcred", "delcred", "addrdiem", "brodcast", "cnlbdcst", "allred"], case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_legacy_router(c, m):
    try:
        await get_db(); parts = m.text.split(); cmd = parts[0].lstrip("/").lower().split("@")[0]; arg = m.text.replace(parts[0], "", 1).strip()
        if cmd == "vidtitel":
            if not arg: return await m.reply(f"❌ **উদাহরণ:** {LEGACY_EXAMPLES['vidtitel']}")
            await titles_col.insert_one({"title": arg}); return await m.reply(f"✅ Added: **{arg}**")
        if cmd == "deltitel": ts = await titles_col.find().to_list(100); return await m.reply("ডিলিট:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(f"❌ {t['title'][:25]}", callback_data=f"delttl_{t['_id']}")] for t in ts])) if ts else await m.reply("❌ কোনো টাইটেল নেই!")
        if cmd == "delpromot": ps = await promotions_col.find().to_list(100); return await m.reply("ডিলিট:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(f"❌ {p['title'][:25]}", callback_data=f"delpromo_{p['_id']}")] for p in ps])) if ps else await m.reply("❌ কোনো প্রোমোট নেই!")
        if cmd == "delfile":
            if len(parts) < 2: return await m.reply(f"❌ **উদাহরণ:** {LEGACY_EXAMPLES['delfile']}")
            for d in await get_extra_dbs_async():
                if (await d["files"].delete_one({"_id": parts[1]})).deleted_count > 0:
                    for dx in await get_extra_dbs_async():
                        try: await dx["posters"].delete_one({"_id": parts[1]})
                        except: pass
                    poster_cache_del(parts[1])
                    invalidate_home_cache()
                    return await m.reply("✅ ফাইল ডিলিট হয়েছে!")
            return await m.reply("❌ ফাইল পাওয়া যায়নি!")
        if cmd == "delall":
            for d in await get_extra_dbs_async():
                await d["files"].delete_many({})
                await d["posters"].delete_many({})
            await stream_links_col.delete_many({})
            STREAM_LINK_CACHE.clear()
            POSTER_CACHE.clear()
            invalidate_home_cache()
            return await m.reply("✅ সব ফাইল ডিলিট হয়েছে!")
        if cmd == "mongo":
            if len(parts) < 2: return await m.reply(f"❌ **উদাহরণ:** {LEGACY_EXAMPLES['mongo']}")
            await AsyncIOMotorClient(parts[1], serverSelectionTimeoutMS=3000).server_info(); await mongos_col.insert_one({"uri": parts[1]}); EXTRA_URI_CACHE["uris"] = None; ASYNC_URI_CACHE["uris"] = None; TARGET_DB_CACHE["ts"] = 0; invalidate_home_cache(); return await m.reply("✅ MongoDB যুক্ত হয়েছে!")
        if cmd == "delmongo": dbs = await mongos_col.find().to_list(None); return await m.reply("ডিলিট:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(f"❌ {d['uri'][:25]}", callback_data=f"delmongo_{d['_id']}")] for d in dbs])) if dbs else await m.reply("❌ কোনো এক্সট্রা MongoDB নেই!")
        if cmd == "mongostats":
            dbs = await get_extra_dbs_async(); txt = "📊 **MongoDB Stats:**\n\n"
            for i, d in enumerate(dbs):
                try: st = await d.command("dbstats"); fc = await d["files"].count_documents({}); txt += f"{'🔹 Main' if i==0 else f'🔸 Extra {i}'}: {fc} files | {st['dataSize']/(1024*1024):.2f}/512 MB\n"
                except: txt += f"❌ DB {i} Error\n"
            return await m.reply(txt)
        if cmd == "lockall": await users_col.update_many({}, {"$set": {"unlocked_files": {}}}); return await m.reply("✅ সবার ভিডিও লক করা হয়েছে!")
        if cmd == "autochannel":
            if len(parts) < 3:
                return await m.reply(f"❌ **সঠিক নিয়ম ও উদাহরণ:**\n{LEGACY_EXAMPLES['autochannel']}\n_(প্রথম সংখ্যা = কত মিনিট পরপর পোস্ট, দ্বিতীয় সংখ্যা = কত মিনিট পর অটো ডিলিট; ডিলিট না চাইলে `0` দিন)_")
            try:
                interval_min = parse_minutes_val(parts[2])
                delete_min = parse_minutes_val(parts[3]) if len(parts) >= 4 else 0
                if interval_min <= 0 or delete_min < 0:
                    return await m.reply("❌ মিনিট সংখ্যা অবশ্যই `0` এর বেশি হতে হবে! উদাহরণ: `/autochannel -100123456789 30 60`")
            except:
                return await m.reply(f"❌ ভুল সংখ্যা! উদাহরণ: {LEGACY_EXAMPLES['autochannel']}")

            target = parse_chat_target(parts[1])
            try:
                chat = await c.get_chat(target)
                real_cid = str(chat.id)
                ch_title = getattr(chat, "title", None) or real_cid
                me_mem = await c.get_chat_member(chat.id, "me")
                if me_mem.status not in (enums.ChatMemberStatus.ADMINISTRATOR, enums.ChatMemberStatus.OWNER):
                    return await m.reply(f"❌ বট **{ch_title}** (`{real_cid}`) চ্যানেলে Admin নয়! আগে বটকে Admin (Post & Delete permission সহ) বানিয়ে তারপর চেষ্টা করুন।")
            except Exception as e:
                return await m.reply(f"❌ চ্যানেল পাওয়া যায়নি বা বট Admin নয় (`{parts[1]}`)!\nError: `{e}`")

            await auto_channels_col.update_one(
                {"chat_id": real_cid},
                {
                    "$set": {
                        "chat_id": real_cid,
                        "title": ch_title,
                        "interval": interval_min,
                        "delete_min": delete_min,
                        "last_post_time": 0,
                        "next_post_time": 0
                    },
                    "$setOnInsert": {"post_idx": 0}
                },
                upsert=True
            )
            del_txt = f"`{delete_min}` মিনিট পর অটো ডিলিট" if delete_min > 0 else "অটো ডিলিট **বন্ধ**"
            return await m.reply(f"✅ **Auto Channel Added!**\n📢 **{ch_title}** (`{real_cid}`)\n⏱ পোস্ট ইন্টারভাল: প্রতি `{interval_min}` মিনিটে\n🗑 ডিলিট টাইম: {del_txt}")
        if cmd == "delautochannel":
            chs = await auto_channels_col.find().to_list(100)
            if not chs:
                return await m.reply("❌ কোনো অটো চ্যানেল নেই!")
            btns = [
                [InlineKeyboardButton(
                    f"❌ {ch.get('title', ch['chat_id'])[:18]} | ⏱ {ch.get('interval', 0)}m | 🗑 {ch.get('delete_min', 0)}m",
                    callback_data=f"delautoch_{ch['_id']}"
                )]
                for ch in chs
            ]
            return await m.reply("🗑 ডিলিট করতে চ্যানেলে ক্লিক করুন:", reply_markup=InlineKeyboardMarkup(btns))
        if cmd == "spincoin":
            if "-" not in arg: return await m.reply(f"❌ **উদাহরণ:** {LEGACY_EXAMPLES['spincoin']}")
            mn, mx = map(int, parts[1].split("-")); await config_col.update_one({"_id": "settings"}, {"$set": {"spin_coin_min": mn, "spin_coin_max": mx}}); invalidate_home_cache(); return await m.reply("✅ Spin Coin Set!")
        if cmd in ("addtask", "addzonetask", "addlinktask"):
            if "|" not in arg: return await m.reply(f"❌ **উদাহরণ:** {LEGACY_EXAMPLES[cmd]}")
            segs = [x.strip() for x in arg.split("|")]
            if len(segs) < 3: return await m.reply(f"❌ **উদাহরণ:** {LEGACY_EXAMPLES[cmd]}")
            t, target, co = segs[0], segs[1], int(segs[2])
            steps = max(1, int(segs[3])) if len(segs) >= 4 and segs[3].isdigit() else 0
            if cmd == "addzonetask" or (cmd == "addtask" and target.isdigit()):
                await tasks_col.insert_one({"title": t, "task_type": "zone", "zone_id": target, "link": "", "coin": co, "steps": steps})
                return await m.reply(f"✅ **Monetag Zone Task Added!**\n🎯 {t}\n🆔 Zone ID: `{target}` | 🪙 `{co}`" + (f" | 🔢 Steps: `{steps}`" if steps else ""))
            else:
                await tasks_col.insert_one({"title": t, "task_type": "link", "zone_id": "", "link": target, "coin": co, "steps": steps})
                return await m.reply(f"✅ **Direct Link Task Added!**\n🎯 {t}\n🔗 Link: `{target}` | 🪙 `{co}`" + (f" | 🔢 Steps: `{steps}`" if steps else ""))
        if cmd == "deltask":
            ts = await tasks_col.find().to_list(100)
            if not ts: return await m.reply("❌ কোনো টাস্ক নেই!")
            btns = []
            for t in ts:
                tt = t.get("task_type")
                tag = "TG" if tt == "tg_join" else (f"Zone:{t['zone_id']}" if tt == "zone" or t.get("zone_id") else "Link")
                btns.append([InlineKeyboardButton(f"❌ [{tag}] {t['title'][:22]} (+{t.get('coin',0)})", callback_data=f"deltask_{t['_id']}")])
            return await m.reply("ডিলিট করতে ক্লিক করুন:", reply_markup=InlineKeyboardMarkup(btns))
        if cmd == "addlink":
            if len(parts) < 2: return await m.reply(f"❌ **উদাহরণ:** {LEGACY_EXAMPLES['addlink']}")
            await links_col.insert_one({"link": parts[1]}); invalidate_home_cache(); return await m.reply("✅ Ad Link Added!")
        if cmd == "delink": ls = await links_col.find().to_list(100); return await m.reply("ডিলিট:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(f"❌ {l['link'][:20]}", callback_data=f"dellink_{l['_id']}")] for l in ls])) if ls else await m.reply("❌ কোনো লিংক নেই!")
        if cmd == "addcnl":
            if len(parts) < 3: return await m.reply(f"❌ **উদাহরণ:** {LEGACY_EXAMPLES['addcnl']}")
            nm, lk = arg.rsplit(None, 1); await channels_col.update_one({"link": lk}, {"$set": {"name": nm, "link": lk, "type": "inline"}}, upsert=True); return await m.reply(f"✅ Added: {nm}")
        if cmd == "delcnl": chs = await channels_col.find({"type": "inline"}).to_list(100); return await m.reply("ডিলিট:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(f"❌ {ch['name']}", callback_data=f"delch_{ch['_id']}")] for ch in chs])) if chs else await m.reply("❌ কোনো চ্যানেল নেই!")
        if cmd == "vercnl":
            if len(parts) < 3: return await m.reply(f"❌ **উদাহরণ:** {LEGACY_EXAMPLES['vercnl']}")
            await channels_col.insert_one({"type": "must_join", "chat_id": int(parts[1]), "link": parts[2]}); invalidate_channel_cache(); return await m.reply("✅ Must Join Added!")
        if cmd == "delvrcnl": chs = await channels_col.find({"type": "must_join"}).to_list(100); return await m.reply("ডিলিট:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(f"❌ {ch['chat_id']}", callback_data=f"delch_{ch['_id']}")] for ch in chs])) if chs else await m.reply("❌ কোনো Must Join চ্যানেল নেই!")
        if cmd == "logo":
            if m.reply_to_message and (m.reply_to_message.photo or m.reply_to_message.document):
                enc, mime, tg_fid, err = await extract_image_from_message(c, m.reply_to_message)
                logo_fid = tg_fid or (m.reply_to_message.photo.file_id if m.reply_to_message.photo else m.reply_to_message.document.file_id)
                await config_col.update_one({"_id": "settings"}, {"$set": {"start_logo": logo_fid}}, upsert=True)
                if enc:
                    await save_poster_to_mongo(db, "site_logo", enc, mime)
                invalidate_home_cache()
                return await m.reply("✅ লোগো সেট হয়েছে! (বট স্টার্ট ও মিনি অ্যাপ স্প্ল্যাশ স্ক্রিনে দেখাবে)")
            if arg and arg.startswith("http"):
                await config_col.update_one({"_id": "settings"}, {"$set": {"start_logo": arg}}, upsert=True)
                poster_cache_del("site_logo")
                invalidate_home_cache()
                return await m.reply("✅ লোগো লিংক সেট হয়েছে!")
            return await m.reply("❌ **নিয়ম:** কোনো ছবিতে রিপ্লাই করে `/logo` লিখুন অথবা `/logo https://...` দিন।")
        if cmd == "autvid":
            if m.reply_to_message: await config_col.update_one({"_id": "settings"}, {"$set": {"autovid_msg_id": m.reply_to_message.id, "autovid_chat_id": m.chat.id}}); invalidate_home_cache(); return await m.reply("✅ Auto Video Set!")
            return await m.reply("❌ **নিয়ম:** কোনো ভিডিওতে রিপ্লাই করে `/autvid` লিখুন।")
        if cmd == "usd":
            if len(parts) < 3: return await m.reply(f"❌ **উদাহরণ:** {LEGACY_EXAMPLES['usd']}")
            await pkgs_col.insert_one({"type": "usd", "coins": int(parts[1]), "details": f"{parts[1]} Coins={parts[2]} USD"}); invalidate_home_cache(); return await m.reply("✅ USD Package Added!")
        if cmd == "bdt":
            if len(parts) < 3: return await m.reply(f"❌ **উদাহরণ:** {LEGACY_EXAMPLES['bdt']}")
            await pkgs_col.insert_one({"type": "bkash", "coins": int(parts[1]), "details": f"{parts[1]} Coins={parts[2]} BDT"}); invalidate_home_cache(); return await m.reply("✅ BDT Package Added!")
        if cmd == "addcred":
            if len(parts) < 5: return await m.reply(f"❌ **উদাহরণ:** {LEGACY_EXAMPLES['addcred']}")
            await pkgs_col.insert_one({"type": "coin", "coins": int(parts[1]), "amount": int(parts[3]), "unit": parts[4], "details": f"{parts[1]} Coins={parts[3]} {parts[4]}"}); invalidate_home_cache(); return await m.reply("✅ Coin Package Added!")
        if cmd == "delcred": ps = await pkgs_col.find().to_list(100); return await m.reply("ডিলিট:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(f"❌ {p['details']}", callback_data=f"delpkg_{p['_id']}")] for p in ps])) if ps else await m.reply("❌ কোনো প্যাকেজ নেই!")
        if cmd == "addrdiem":
            if len(parts) < 4: return await m.reply(f"❌ **উদাহরণ:** {LEGACY_EXAMPLES['addrdiem']}")
            secs = {"s": 1, "m": 60, "h": 3600, "d": 86400, "y": 31536000}.get(parts[3].lower(), 0)
            await users_col.update_one({"_id": int(parts[1])}, {"$set": {"premium_until": datetime.now() + timedelta(seconds=int(parts[2]) * secs)}}); return await m.reply("✅ Premium Added!")
        if cmd == "allred":
            if len(parts) < 3 or "-" not in parts[2]: return await m.reply(f"❌ **উদাহরণ:** {LEGACY_EXAMPLES['allred']}")
            rng = parts[2].split("-"); code = "RND" + ''.join(random.choices(string.ascii_uppercase + string.digits, k=6))
            await coupons_col.insert_one({"code": code, "limit": int(parts[1]), "used_by": [], "is_random": True, "min": int(rng[0]), "max": int(rng[1])}); return await m.reply(f"✅ Code: `{code}`")
        if cmd == "brodcast":
            if not m.reply_to_message: return await m.reply("❌ **নিয়ম:** কোনো মেসেজে রিপ্লাই করে `/brodcast` লিখুন।")
            msg = await m.reply("⏳ Broadcasting..."); s = 0
            for u in await users_col.find({}, {"_id": 1}).to_list(None):
                try: await m.reply_to_message.copy(u["_id"], reply_markup=m.reply_to_message.reply_markup); s += 1; await asyncio.sleep(0.05)
                except: pass
            return await msg.edit_text(f"✅ Sent to {s} users.")
        if cmd == "cnlbdcst":
            if not m.reply_to_message: return await m.reply("❌ **নিয়ম:** কোনো মেসেজে রিপ্লাই করে `/cnlbdcst` লিখুন।")
            msg = await m.reply("⏳ Broadcasting..."); s = 0; conf = await get_config(); chs = set()
            if conf.get("autopost_channel"): chs.add(conf["autopost_channel"])
            async for ch in auto_channels_col.find(): chs.add(int(ch["chat_id"]))
            async for ch in channels_col.find({"type": "must_join"}): chs.add(ch["chat_id"])
            for cid in chs:
                try: await m.reply_to_message.copy(cid, reply_markup=m.reply_to_message.reply_markup); s += 1; await asyncio.sleep(0.5)
                except: pass
            return await msg.edit_text(f"✅ Sent to {s} Channels!")
    except Exception as e:
        await m.reply(f"❌ Command Error: `{e}`")

@app.on_callback_query(filters.regex(r"^(delttl|delpromo|delmongo|delautoch|deltask|dellink|delch|delpkg)_") & filters.user(ADMIN_ID) & unique_cb)
async def legacy_del_cb(c, q):
    await get_db(); pfx, oid = q.data.split("_", 1)
    col_map = {"delttl": titles_col, "delpromo": promotions_col, "delmongo": mongos_col, "delautoch": auto_channels_col, "deltask": tasks_col, "dellink": links_col, "delch": channels_col, "delpkg": pkgs_col}
    await col_map[pfx].delete_one({"_id": ObjectId(oid)})
    if pfx == "delmongo":
        EXTRA_URI_CACHE["uris"] = None
        ASYNC_URI_CACHE["uris"] = None
        TARGET_DB_CACHE["ts"] = 0
    if pfx == "delch":
        invalidate_channel_cache()
    invalidate_home_cache()
    await q.message.edit_text("✅ ডিলিট করা হয়েছে!")

@app.on_message(filters.command(["auto", "auto2", "promot"], case_sensitive=False) & filters.user(ADMIN_ID) & unique_msg)
async def cmd_auto_promo(c, m):
    cmd = m.text.split()[0].lstrip("/").lower().split("@")[0]
    if cmd == "promot":
        if not m.reply_to_message or not (m.reply_to_message.photo or m.reply_to_message.document) or "|" not in m.text:
            return await m.reply("❌ **নিয়ম:** ফটোতে রিপ্লাই করে `/promot Title | https://t.me/...` লিখুন।")
        clean_txt = re.sub(r"^/promot(?:@\w+)?\s*", "", m.text, count=1, flags=re.IGNORECASE).strip()
        t, l = [x.strip() for x in clean_txt.split("|", 1)]
        enc, mime, _, err = await extract_image_from_message(c, m.reply_to_message)
        if err or not enc: return await m.reply(err or "❌ ছবি ডাউনলোড করা যায়নি!")
        await get_db(); conf = await get_config(); live_url = get_live_web_url(conf)
        pid = "promo_" + ''.join(random.choices(string.ascii_letters + string.digits, k=8))
        purl = await save_poster_to_mongo(db, pid, enc, mime, live_url)
        await promotions_col.insert_one({"title": t, "link": l, "image": purl}); invalidate_home_cache(); return await m.reply(f"✅ প্রোমোট ও পোস্টার MongoDB-তে অ্যাড হয়েছে: **{t}**")
    if not m.reply_to_message or not (m.reply_to_message.video or m.reply_to_message.document): return await m.reply("❌ ভিডিওতে রিপ্লাই করুন।")
    fid = (m.reply_to_message.video or m.reply_to_message.document).file_id
    if cmd == "auto":
        await get_db(); ts = await titles_col.find().to_list(100)
        if not ts: return await m.reply("❌ আগে `/vidtitel` দিয়ে টাইটেল অ্যাড করুন।")
        admin_steps[m.from_user.id] = {"file_id": fid}; return await m.reply("টাইটেল সিলেক্ট করুন:", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(t['title'], callback_data=f"selttl_{t['_id']}")] for t in ts]))
    title = re.sub(r"^/auto2(?:@\w+)?\s*", "", m.text, count=1, flags=re.IGNORECASE).strip()
    if not title: return await m.reply("❌ **উদাহরণ:** ভিডিওতে রিপ্লাই করে `/auto2 নতুন নাটক` লিখুন।")
    admin_steps[m.from_user.id] = {"step": "auto_wait", "title": title, "file_id": fid, "thumb_url": ""}
    await m.reply(f"✅ **{title}**", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("💎 Premium", callback_data="auto_prem")], [InlineKeyboardButton("👤 Regular", callback_data="auto_reg")]]))

@app.on_callback_query(filters.regex(r"^(selttl|auto)_") & filters.user(ADMIN_ID) & unique_cb)
async def legacy_auto_cb(c, q):
    sd = admin_steps.get(q.from_user.id)
    if not sd: return await q.answer("❌ সেশন এক্সপায়ার!", show_alert=True)
    if q.data.startswith("selttl_"):
        await get_db(); td = await titles_col.find_one({"_id": ObjectId(q.data.split("_")[1])})
        admin_steps[q.from_user.id] = {"step": "auto_wait", "title": td["title"], "file_id": sd["file_id"], "thumb_url": ""}
        return await q.message.edit_text(f"✅ **{td['title']}**", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("💎 Premium", callback_data="auto_prem")], [InlineKeyboardButton("👤 Regular", callback_data="auto_reg")]]))
    sid = ''.join(random.choices(string.ascii_letters + string.digits, k=8)); tdb = await pick_least_used_db_async()
    n, y = parse_name_year(sd["title"], "")
    nf = {"_id": sid, "title": sd["title"], "name": n or sd["title"], "year": y, "category": "All", "categories": ["All"], "is_premium": (q.data == "auto_prem"), "file_id": sd["file_id"], "thumb_url": sd["thumb_url"], "created_at": datetime.utcnow().isoformat() + "Z", "views": 0, "likes": [], "comments": []}
    await tdb["files"].insert_one(nf); del admin_steps[q.from_user.id]; invalidate_home_cache()
    asyncio.create_task(notify_new_post(c, nf, await get_config()))
    await q.message.edit_text(f"✅ আপলোড সফল! ID: `{sid}`")

# ==========================================
# 9B. GROUP SMART SEARCH (BANGLA / ENGLISH -> 3-LANGUAGE REPLY: BN + EN + HI + REQUEST TO ADMIN)
# ==========================================
_BN_DIGITS = str.maketrans("০১২৩৪৫৬৭৮৯", "0123456789")
_BN_PHONETIC = {
    "অ": "o", "আ": "a", "ই": "i", "ঈ": "i", "উ": "u", "ঊ": "u", "ঋ": "ri",
    "এ": "e", "ঐ": "oi", "ও": "o", "ঔ": "ou",
    "া": "a", "ি": "i", "ী": "i", "ু": "u", "ূ": "u", "ৃ": "ri",
    "ে": "e", "ৈ": "oi", "ো": "o", "ৌ": "ou", "্": "", "ং": "ng", "ঃ": "h", "ঁ": "n",
    "ক": "k", "খ": "kh", "গ": "g", "ঘ": "gh", "ঙ": "ng",
    "চ": "ch", "ছ": "ch", "জ": "j", "ঝ": "jh", "ঞ": "n",
    "ট": "t", "ঠ": "th", "ড": "d", "ঢ": "dh", "ণ": "n",
    "ত": "t", "থ": "th", "দ": "d", "ধ": "dh", "ন": "n",
    "প": "p", "ফ": "f", "ব": "b", "ভ": "v", "ম": "m",
    "য": "j", "র": "r", "ল": "l", "শ": "sh", "ষ": "sh", "স": "s", "হ": "h",
    "ড়": "r", "ঢ়": "rh", "য়": "y", "ৎ": "t",
    "ক্ষ": "kh", "জ্ঞ": "g"
}
_BN_WORDS = {
    "মুভি": "", "সিরিজ": "", "নাটক": "", "ফিল্ম": "", "ফুল": "", "ভিডিও": "", "লিংক": "", "লিঙ্ক": "",
    "ডাউনলোড": "", "বাংলা": "", "হিন্দি": "", "ইংলিশ": "", "ডাবড": "", "দিন": "", "দেন": "", "চাই": "",
    "লাগবে": "", "ভাই": "", "প্লিজ": "", "কোথায়": "", "পাবো": "", "আছে": "", "কি": "",
    "পয়েন্ট": "point", "ব্যাচেলর": "bachelor", "সিজন": "season", "এপিসোড": "episode",
    "ম্যান": "man", "কিং": "king", "বয়": "boy", "গার্ল": "girl", "ওয়ার": "war", "লাভ": "love",
    "হাউস": "house", "অ্যান্ড": "and", "এন্ড": "and", "দ্য": "the", "দ্যা": "the", "অফ": "of",
    "স্পাইডার": "spider", "আয়রন": "iron", "ব্যাট": "bat", "সুপার": "super", "ডার্ক": "dark",
    "পুষ্পা": "pushpa", "পুস্পা": "pushpa", "পাঠান": "pathaan", "জওয়ান": "jawan", "তুফান": "toofan",
    "প্রিয়তমা": "priyotoma", "কেজিএফ": "kgf", "আরআরআর": "rrr", "বাহুবলী": "bahubali", "দঙ্গল": "dangal",
    "অ্যাভেঞ্জার্স": "avengers", "এভেঞ্জার্স": "avengers", "টাইটানিক": "titanic", "অবতার": "avatar",
    "জোকার": "joker", "ব্যাটম্যান": "batman", "সুপারম্যান": "superman", "ডেডপুল": "deadpool"
}
_EN_NOISE = {"movie", "movies", "full", "series", "web", "webseries", "drama", "film", "hd", "4k", "download", "link", "please", "pls", "bro", "vai", "bhai", "give", "send", "need", "want", "chahiye", "milega", "kahan", "dubbed", "hindi", "bangla", "bengali", "english", "sub", "esub"}
PENDING_SEARCH_REQS = {}

def bn_to_latin(text):
    s = str(text or "").translate(_BN_DIGITS).strip().lower()
    for bw, ew in _BN_WORDS.items():
        if bw in s:
            s = s.replace(bw, f" {ew} ")
    out = []
    i = 0
    while i < len(s):
        if i + 2 < len(s) and s[i:i+3] in _BN_PHONETIC:
            out.append(_BN_PHONETIC[s[i:i+3]])
            i += 3
            continue
        ch = s[i]
        out.append(_BN_PHONETIC.get(ch, ch))
        i += 1
    res = "".join(out)
    res = re.sub(r"[^a-z0-9\s]", " ", res)
    return re.sub(r"\s+", " ", res).strip()

def _skeleton(latin):
    s = re.sub(r"[^a-z0-9]", "", (latin or "").lower())
    s = s.replace("ph", "f").replace("bh", "v").replace("oo", "u").replace("ee", "i").replace("aa", "a")
    s = re.sub(r"[aeiouy]+", "", s)
    return re.sub(r"(.)\1+", r"\1", s)

def _clean_search_query(raw_text):
    t = str(raw_text or "").translate(_BN_DIGITS).strip()
    raw_low = re.sub(r"[^\w\s\u0980-\u09FF]", " ", t).strip()
    tokens = [w for w in raw_low.split() if w.lower() not in _EN_NOISE and _BN_WORDS.get(w, w) != ""]
    cleaned = " ".join(tokens).strip()
    if len(cleaned) < 2:
        cleaned = raw_low
    return cleaned

async def get_group_search_index():
    now = time.time()
    db_ver = get_db_cache_ver()
    if GROUP_SEARCH_CACHE["items"] is not None and GROUP_SEARCH_CACHE["ver"] == db_ver and (now - GROUP_SEARCH_CACHE["ts"]) < 60:
        return GROUP_SEARCH_CACHE["items"]
    docs = await get_all_files_across_dbs(
        {},
        {"_id": 1, "title": 1, "name": 1, "year": 1, "type": 1, "category": 1, "categories": 1, "language": 1, "qualities.lang": 1, "seasons.episodes.qualities.lang": 1}
    )
    items = []
    for d in docs:
        title = str(d.get("title") or "").strip()
        name = str(d.get("name") or title).strip()
        if not title: continue
        lat = bn_to_latin(name + " " + str(d.get("year") or ""))
        lat_name = bn_to_latin(name)
        items.append({
            "_id": str(d["_id"]),
            "title": title,
            "name": name,
            "type": d.get("type", "movie"),
            "cats": get_doc_categories(d),
            "langs": get_doc_all_languages(d),
            "raw_low": title.lower(),
            "raw_name": name.lower(),
            "lat": lat,
            "lat_name": lat_name,
            "skel": _skeleton(lat_name),
            "tokens": set(lat_name.split())
        })
    GROUP_SEARCH_CACHE["items"] = items
    GROUP_SEARCH_CACHE["ts"] = now
    GROUP_SEARCH_CACHE["ver"] = db_ver
    return items

async def search_group_matches(raw_query, max_results=3):
    q_clean = _clean_search_query(raw_query)
    if len(q_clean) < 2:
        return []
    q_low = q_clean.lower()
    q_lat = bn_to_latin(q_clean)
    q_skel = _skeleton(q_lat)
    q_tokens = set(q_lat.split())
    if len(q_lat) < 2 and len(q_low) < 2:
        return []

    items = await get_group_search_index()
    scored = []
    for it in items:
        score = 0.0
        if q_low == it["raw_name"] or q_low == it["raw_low"]:
            score = 1.0
        elif len(q_low) >= 3 and (q_low in it["raw_low"] or q_low in it["raw_name"]):
            score = 0.94
        elif len(q_lat) >= 3 and (q_lat == it["lat_name"] or q_lat in it["lat_name"] or q_lat in it["lat"]):
            score = 0.91
        elif q_tokens and it["tokens"]:
            overlap = len(q_tokens & it["tokens"]) / max(len(q_tokens), 1)
            if overlap >= 0.75 and len(q_lat) >= 3:
                score = max(score, 0.84 + (0.08 * (len(q_tokens & it["tokens"]) / max(len(it["tokens"]), 1))))
        if score < 0.80 and len(q_skel) >= 3 and len(it["skel"]) >= 3:
            if q_skel == it["skel"]:
                score = 0.89
            elif q_skel in it["skel"] and len(q_skel) >= 4:
                score = 0.83
            else:
                r_sk = difflib.SequenceMatcher(None, q_skel, it["skel"]).ratio()
                r_lt = difflib.SequenceMatcher(None, q_lat, it["lat_name"]).ratio()
                best_r = max(r_sk, r_lt)
                if best_r >= 0.78:
                    score = best_r
        if score >= 0.78:
            scored.append((score, it))

    scored.sort(key=lambda x: x[0], reverse=True)
    return [x[1] for x in scored[:max_results]]

def build_3lang_search_reply(matches):
    lines = []
    for i, it in enumerate(matches, 1):
        t_icon = "📺 Series" if it["type"] == "series" else "🎬 Movie"
        langs_str = ", ".join(it["langs"]) if it["langs"] else "Default / Original"
        cats_str = ", ".join(it["cats"]) if it["cats"] else "All"
        exact_name = it["name"] or it["title"]
        lines.append(
            f"**{i}. {it['title']}** ({t_icon})\n"
            f"🌐 **Available Language / ভাষা / भाषा:** `{langs_str}`\n"
            f"📂 Category: `{cats_str}`\n"
            f"🔎 **Exact Search Name (কপি করুন):** `{exact_name}`"
        )
    body = "\n\n".join(lines)
    txt = (
        f"✅ **সার্চ রেজাল্ট পাওয়া গেছে!**\n\n"
        f"{body}\n\n"
        f"━━━━━━━━━━━━━━━\n"
        f"🇧🇩 **বাংলা:** এই মুভি/সিরিজটি উপরে দেওয়া ভাষায় আপলোড করা আছে। বটে গিয়ে হুবহু উপরের **Exact Search Name**-এ ট্যাপ করে কপি করে সার্চ করুন।\n\n"
        f"🇬🇧 **English:** Available in the language(s) shown above. Open the bot and search with the exact name shown above.\n\n"
        f"🇮🇳 **हिन्दी:** यह मूवी/सीरीज़ ऊपर दी गई भाषा(ओं) में उपलब्ध है। बॉट में जाकर ठीक ऊपर दिया गया **Exact Search Name** लिखकर सर्च करें।"
    )
    kb = InlineKeyboardMarkup([[InlineKeyboardButton("🍿 Bot-এ গিয়ে সার্চ করুন / Watch Now", url=f"https://t.me/{BOT_USERNAME}?start=home")]])
    return txt, kb

@app.on_message(filters.command(["search", "find"], case_sensitive=False) & unique_msg)
async def cmd_search(c, m):
    q = re.sub(r"^/\w+(?:@\w+)?\s*", "", (m.text or "").strip(), count=1).strip()
    if not q:
        return await m.reply(
            "🔍 **সার্চ করার নিয়ম / How to search / सर्च कैसे करें:**\n\n"
            "🇧🇩 উদাহরণ: `/search Pushpa` অথবা `/search পুষ্পা`\n"
            "🇬🇧 Example: `/search Pushpa`\n"
            "🇮🇳 उदाहरण: `/search Pushpa`"
        )
    matches = await search_group_matches(q)
    if matches:
        txt, kb = build_3lang_search_reply(matches)
        return await m.reply(txt, reply_markup=kb)
    rk = ''.join(random.choices(string.ascii_letters + string.digits, k=10))
    if len(PENDING_SEARCH_REQS) > 2000: PENDING_SEARCH_REQS.clear()
    PENDING_SEARCH_REQS[rk] = q
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("📩 Send Request to Admin / অ্যাডমিনকে রিকোয়েস্ট পাঠান", callback_data=f"reqadm_{rk}")],
        [InlineKeyboardButton("🍿 Open Bot / বটে যান", url=f"https://t.me/{BOT_USERNAME}?start=home")]
    ])
    await m.reply(
        f"❌ **`{q}` খুঁজে পাওয়া যায়নি!**\n\n"
        f"🇧🇩 **বাংলা:** এই মুভি বা সিরিজটি এখনো আপলোড করা হয়নি (অথবা নাম ভুল হতে পারে)। নিচের বাটনে চাপ দিয়ে সরাসরি অ্যাডমিনকে রিকোয়েস্ট পাঠান।\n"
        f"🇬🇧 **English:** Not found or wrong spelling. Tap below to request this directly to Admin.\n"
        f"🇮🇳 **हिन्दी:** यह मूवी/सीरीज़ नहीं मिली। नीचे बटन दबाकर सीधे एडमिन को रिक्वेस्ट भेजें।",
        reply_markup=kb
    )

@app.on_callback_query(filters.regex(r"^reqadm_") & unique_cb)
async def reqadm_cb(c, q):
    rk = q.data.split("_", 1)[1]
    movie_name = PENDING_SEARCH_REQS.get(rk)
    if not movie_name:
        return await q.answer("❌ রিকোয়েস্টের সময় শেষ হয়েছে, আবার /search দিন।", show_alert=True)
    await get_db()
    uid = q.from_user.id
    full_name = f"{q.from_user.first_name} {q.from_user.last_name or ''}".strip()
    res = await requests_col.insert_one({
        "uid": uid, "name": full_name, "movie_name": movie_name,
        "status": "pending", "created_at": datetime.utcnow().isoformat() + "Z"
    })
    try:
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("✅ Added / Notify User", callback_data=f"reqdone_{res.inserted_id}")]])
        await c.send_message(
            ADMIN_ID,
            f"📥 **New Movie/Series Request (From Search)!**\n\n🎬 Name: **{movie_name}**\n👤 User: {full_name} (`{uid}`)",
            reply_markup=kb
        )
    except Exception as e:
        print("reqadm send error:", e, flush=True)
    await q.answer("✅ অ্যাডমিনের কাছে রিকোয়েস্ট পাঠানো হয়েছে!", show_alert=True)
    await q.message.edit_text(f"✅ আপনার **{movie_name}** রিকোয়েস্ট অ্যাডমিনের কাছে পাঠানো হয়েছে! আপলোড হলেই নোটিফিকেশন পাবেন।")

@app.on_message(filters.group & filters.text & ~filters.regex(r"^/") & unique_msg)
async def group_auto_search_handler(c, m):
    try:
        if not m.from_user or getattr(m.from_user, "is_bot", False):
            return
        txt_in = (m.text or "").strip()
        if len(txt_in) < 2 or len(txt_in) > 80:
            return
        matches = await search_group_matches(txt_in)
        if not matches:
            return
        txt, kb = build_3lang_search_reply(matches)
        await m.reply(txt, reply_markup=kb)
    except Exception as e:
        print("Group Search Error:", e, flush=True)
        # ==========================================
# 10. FLASK WEB API, STREAMING SERVER (10 PLAYERS), POPUNDER TIMER COIN & SHORTENER GATE
# ==========================================
@web.route('/ping')
@web.route('/health')
def health_ping():
    return jsonify({
        "status": "ok",
        "uptime_sec": int(time.time() - SERVER_START_TS),
        "pings": UPTIME_STATS["pings"],
        "last_status": UPTIME_STATS["last_status"]
    })

@web.route('/uptime')
def uptime_view():
    return jsonify({
        "server_uptime_sec": int(time.time() - SERVER_START_TS),
        "stats": UPTIME_STATS
    })

@web.route('/poster/<poster_id>')
def serve_poster_from_mongo(poster_id):
    if poster_id == "default":
        return Response(make_clean_placeholder_svg(), mimetype="image/svg+xml", headers={"Cache-Control": "public, max-age=3600"})

    req_v = request.args.get("v", "").strip()
    cache_hdr = "public, max-age=86400" if req_v else "no-cache, max-age=0, must-revalidate"

    if poster_id in POSTER_CACHE:
        cached = POSTER_CACHE[poster_id]
        raw, mime = cached[0], cached[1]
        c_ver = cached[2] if len(cached) > 2 else ""
        if req_v and c_ver == req_v:
            return Response(raw, mimetype=mime, headers={"Cache-Control": cache_hdr})

    for d in get_extra_dbs_sync():
        try:
            pdoc = d["posters"].find_one({"_id": poster_id})
            if pdoc and pdoc.get("data"):
                raw, mime = decode_b64_to_bytes(pdoc["data"])
                final_mime = pdoc.get("mime", mime)
                if final_mime == "image/jpg": final_mime = "image/jpeg"
                db_ver = str(pdoc.get("ver", req_v or ""))
                if raw:
                    poster_cache_put(poster_id, raw, final_mime, ver=db_ver)
                    return Response(raw, mimetype=final_mime, headers={"Cache-Control": cache_hdr})
        except: pass

    if poster_id.startswith("promo_"):
        try:
            pr = sync_db["promotions"].find_one({"_id": ObjectId(poster_id[6:])})
            if pr and pr.get("image"):
                if pr["image"].startswith("data:image"):
                    raw, mime = decode_b64_to_bytes(pr["image"])
                    if raw:
                        poster_cache_put(poster_id, raw, mime, ver=req_v)
                        return Response(raw, mimetype=mime, headers={"Cache-Control": cache_hdr})
                elif pr["image"].startswith("http"):
                    return redirect(pr["image"])
        except: pass

    if poster_id.startswith("upc_"):
        try:
            up = sync_db["upcoming"].find_one({"_id": ObjectId(poster_id[4:])})
            if up and up.get("thumb_url"):
                if up["thumb_url"].startswith("data:image"):
                    raw, mime = decode_b64_to_bytes(up["thumb_url"])
                    if raw:
                        poster_cache_put(poster_id, raw, mime, ver=req_v)
                        return Response(raw, mimetype=mime, headers={"Cache-Control": cache_hdr})
                elif up["thumb_url"].startswith("http"):
                    return redirect(up["thumb_url"])
        except: pass

    for d in get_extra_dbs_sync():
        try:
            fdoc = d["files"].find_one({"_id": poster_id})
            if fdoc and fdoc.get("thumb_url"):
                tu = fdoc["thumb_url"]
                if tu.startswith("data:image"):
                    raw, mime = decode_b64_to_bytes(tu)
                    if raw:
                        poster_cache_put(poster_id, raw, mime, ver=req_v)
                        return Response(raw, mimetype=mime, headers={"Cache-Control": cache_hdr})
                elif tu.startswith("http") and "/poster/" not in tu:
                    return redirect(tu)
        except: pass

    return Response(make_clean_placeholder_svg(), mimetype="image/svg+xml", headers={"Cache-Control": "no-cache, max-age=60"})

def warm_site_logo_sync(req_v=""):
    if "site_logo" in POSTER_CACHE:
        cached = POSTER_CACHE["site_logo"]
        c_ver = cached[2] if len(cached) > 2 else ""
        if not req_v or c_ver == req_v:
            return cached[0], cached[1]
    try:
        pdoc = sync_db["posters"].find_one({"_id": "site_logo"})
        if pdoc and pdoc.get("data"):
            raw, mime = decode_b64_to_bytes(pdoc["data"])
            final_mime = pdoc.get("mime", mime)
            db_ver = str(pdoc.get("ver", req_v or ""))
            if raw:
                poster_cache_put("site_logo", raw, final_mime, ver=db_ver)
                return raw, final_mime
    except: pass
    conf = sync_db["config"].find_one({"_id": "settings"}) or {}
    logo = conf.get("start_logo")
    if logo and not str(logo).startswith("http") and BOT_TOKEN:
        try:
            raw = _bot_api_download_sync(logo)
            if raw:
                poster_cache_put("site_logo", raw, "image/jpeg", ver=req_v)
                try:
                    sync_db["posters"].update_one({"_id": "site_logo"}, {"$set": {"data": base64.b64encode(raw).decode("utf-8"), "mime": "image/jpeg"}}, upsert=True)
                except: pass
                return raw, "image/jpeg"
        except: pass
    return None, None

@web.route('/site_logo')
def serve_site_logo():
    req_v = request.args.get("v", "").strip()
    cache_hdr = "public, max-age=86400" if req_v else "no-cache, max-age=0, must-revalidate"
    if "site_logo" in POSTER_CACHE:
        cached = POSTER_CACHE["site_logo"]
        c_ver = cached[2] if len(cached) > 2 else ""
        if req_v and c_ver == req_v:
            return Response(cached[0], mimetype=cached[1], headers={"Cache-Control": cache_hdr})
    raw, mime = warm_site_logo_sync(req_v)
    if raw:
        return Response(raw, mimetype=mime, headers={"Cache-Control": cache_hdr})
    conf = sync_db["config"].find_one({"_id": "settings"}) or {}
    logo = conf.get("start_logo")
    if logo and str(logo).startswith("http"):
        return redirect(logo)
    sn = (conf.get("site_name") or "FB").strip()
    initials = "".join([w[0].upper() for w in sn.split()[:2]]) or "FB"
    svg = f"""<svg xmlns="http://www.w3.org/2000/svg" width="200" height="200" viewBox="0 0 200 200">
  <defs><linearGradient id="lg" x1="0%" y1="0%" x2="100%" y2="100%"><stop offset="0%" stop-color="#ff4d4d"/><stop offset="50%" stop-color="#7c3aed"/><stop offset="100%" stop-color="#06b6d4"/></linearGradient></defs>
  <rect width="200" height="200" rx="46" fill="url(#lg)"/>
  <text x="100" y="118" font-family="sans-serif" font-weight="800" font-size="72" fill="#fff" text-anchor="middle">{initials}</text>
</svg>"""
    return Response(svg.encode("utf-8"), mimetype="image/svg+xml", headers={"Cache-Control": "public, max-age=600"})

@web.route('/api/avatar/<int:uid>')
def serve_user_avatar(uid):
    raw, mime = fetch_tg_user_avatar_bytes_sync(uid)
    if raw:
        return Response(raw, mimetype=mime or "image/jpeg", headers={"Cache-Control": "public, max-age=3600"})
    name_arg = (request.args.get("n") or "").strip()
    if not name_arg:
        u = sync_db["users"].find_one({"_id": uid}, {"name": 1}) or {}
        name_arg = u.get("name") or "U"
    ch = html.escape(name_arg[:1].upper() or "U")
    colors = ["#4f46e5", "#7c3aed", "#db2777", "#e11d48", "#059669", "#0284c7", "#d97706"]
    col = colors[abs(uid) % len(colors)]
    svg = f"""<svg xmlns="http://www.w3.org/2000/svg" width="64" height="64" viewBox="0 0 64 64"><rect width="64" height="64" rx="32" fill="{col}"/><text x="32" y="41" font-family="sans-serif" font-weight="700" font-size="28" fill="#fff" text-anchor="middle">{ch}</text></svg>"""
    return Response(svg.encode("utf-8"), mimetype="image/svg+xml", headers={"Cache-Control": "public, max-age=3600"})

@web.route('/api/welcome_audio')
def serve_welcome_audio():
    conf = sync_db["config"].find_one({"_id": "settings"}) or {}
    sn = (conf.get("site_name") or "Moviee Link").strip()
    clean_name = re.sub(r"\bbot\b", "", sn, flags=re.IGNORECASE).strip() or sn
    phrase = f"Welcome to our {clean_name} Bot"
    h = hashlib.md5(phrase.encode("utf-8")).hexdigest()[:12]
    mp3_path = f"/tmp/welcome_{h}.mp3"
    if not os.path.exists(mp3_path) or os.path.getsize(mp3_path) < 300:
        try:
            r = requests.get(
                "https://translate.google.com/translate_tts",
                params={"ie": "UTF-8", "q": phrase, "tl": "en", "client": "tw-ob"},
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=8
            )
            if r.status_code == 200 and len(r.content) > 300:
                with open(mp3_path, "wb") as f:
                    f.write(r.content)
        except Exception as e:
            print("Welcome TTS error:", e, flush=True)
    if os.path.exists(mp3_path) and os.path.getsize(mp3_path) > 300:
        return send_file(mp3_path, mimetype="audio/mpeg")
    return "", 204

@web.route('/tutorial_video')
def serve_tutorial_video():
    tut_id = request.args.get("id", "").strip()
    vid = None
    if tut_id and tut_id != "default":
        try:
            tdoc = sync_db["tutorials"].find_one({"_id": ObjectId(tut_id)})
            if tdoc: vid = tdoc.get("video_id")
        except: pass
    if not vid:
        conf = sync_db["config"].find_one({"_id": "settings"}) or {}
        vid = conf.get("tutorial_vid")
    if not vid:
        return "Tutorial video not set", 404
    if str(vid).startswith("http"):
        return redirect(vid)

    cache_path = ensure_tutorial_cached_sync(vid)
    if not cache_path or not os.path.exists(cache_path) or os.path.getsize(cache_path) == 0:
        return "Tutorial video unavailable", 404

    file_size = os.path.getsize(cache_path)
    range_header = request.headers.get("Range", None)
    if range_header:
        byte1, byte2 = 0, None
        m = re.search(r"bytes=(\d+)-(\d*)", range_header)
        if m:
            byte1 = int(m.group(1))
            if m.group(2): byte2 = int(m.group(2))
        if byte2 is None or byte2 >= file_size: byte2 = file_size - 1
        if byte1 >= file_size: return Response(status=416, headers={"Content-Range": f"bytes */{file_size}"})
        length = byte2 - byte1 + 1

        def generate_range():
            with open(cache_path, "rb") as f:
                f.seek(byte1); rem = length
                while rem > 0:
                    ch = f.read(min(65536, rem))
                    if not ch: break
                    rem -= len(ch); yield ch

        rv = Response(generate_range(), 206, mimetype="video/mp4", direct_passthrough=True)
        rv.headers["Content-Range"] = f"bytes {byte1}-{byte2}/{file_size}"
        rv.headers["Accept-Ranges"] = "bytes"
        rv.headers["Content-Length"] = str(length)
        rv.headers["Cache-Control"] = "public, max-age=86400"
        return rv

    def generate_full():
        with open(cache_path, "rb") as f:
            while True:
                ch = f.read(65536)
                if not ch: break
                yield ch

    rv = Response(generate_full(), 200, mimetype="video/mp4", direct_passthrough=True)
    rv.headers["Accept-Ranges"] = "bytes"
    rv.headers["Content-Length"] = str(file_size)
    rv.headers["Cache-Control"] = "public, max-age=86400"
    return rv

@web.route('/api/send_tutorial', methods=['POST'])
def api_send_tutorial():
    d = request.json or {}
    uid = d.get("uid")
    tut_id = (d.get("tut_id") or "").strip()
    if not uid: return jsonify({"status": "error", "msg": "❌ ইউজার আইডি পাওয়া যায়নি!"})
    vid, title = None, "Tutorial Video"
    if tut_id and tut_id != "default":
        try:
            td = sync_db["tutorials"].find_one({"_id": ObjectId(tut_id)})
            if td: vid = td.get("video_id"); title = f"{td.get('title', 'Tutorial')} ({td.get('lang', '')})"
        except: pass
    if not vid:
        conf = sync_db["config"].find_one({"_id": "settings"}) or {}
        vid = conf.get("tutorial_vid")
    if not vid: return jsonify({"status": "error", "msg": "❌ টিউটোরিয়াল ভিডিও সেট করা নেই!"})
    ok = send_tg_tutorial_sync(int(uid), vid, title)
    if ok: return jsonify({"status": "success", "msg": "✅ টিউটোরিয়াল ভিডিওটি আপনার টেলিগ্রাম বটে পাঠানো হয়েছে!"})
    return jsonify({"status": "error", "msg": "❌ টেলিগ্রামে পাঠানো যায়নি, বটকে /start দিয়ে দেখুন!"})

# ==========================================
# LOG CHANNEL STREAMING SERVER + 10 HIGH-QUALITY PLAYERS
# ==========================================
RESOLVED_LOG_CHATS = set()

def get_stream_doc_sync(code):
    sdoc = sync_db["stream_links"].find_one({"_id": code})
    if not sdoc:
        return None
    if not sdoc.get("file_size") and getattr(app, "is_connected", False):
        try:
            async def _fetch_meta():
                ct = parse_chat_target(sdoc["log_chat_id"])
                if str(ct) not in RESOLVED_LOG_CHATS:
                    await app.get_chat(ct)
                    RESOLVED_LOG_CHATS.add(str(ct))
                return await app.get_messages(ct, int(sdoc["log_msg_id"]))
            msg = asyncio.run_coroutine_threadsafe(_fetch_meta(), loop).result(timeout=10)
            media = msg.video or msg.document or msg.audio or msg.animation
            if media:
                f_size = int(getattr(media, "file_size", 0) or 0)
                m_type = getattr(media, "mime_type", None) or sdoc.get("mime_type", "video/mp4")
                f_name = getattr(media, "file_name", None) or sdoc.get("file_name", "video.mp4")
                sync_db["stream_links"].update_one({"_id": code}, {"$set": {"file_size": f_size, "mime_type": m_type, "file_name": f_name}})
                sdoc["file_size"], sdoc["mime_type"], sdoc["file_name"] = f_size, m_type, f_name
        except Exception as e:
            print("get_stream_doc_sync meta err:", e, flush=True)
    return sdoc

def _safe_stream_filename(sdoc, fname=None):
    raw = fname or sdoc.get("file_name") or "video.mp4"
    clean = re.sub(r"[^A-Za-z0-9._-]+", "_", str(raw)).strip("_") or "video.mp4"
    if "." not in clean:
        clean += ".mp4"
    return clean

@web.route('/stream/<stream_code>', methods=['GET', 'HEAD'])
@web.route('/stream/<stream_code>/<path:fname>', methods=['GET', 'HEAD'])
def stream_log_file(stream_code, fname=None):
    sdoc = get_stream_doc_sync(stream_code)
    if not sdoc:
        return "❌ Stream link not found or expired!", 404
    if not getattr(app, "is_connected", False):
        return "⏳ Bot client is connecting, please retry in a moment.", 503

    file_size = int(sdoc.get("file_size") or 0)
    mime_type = sdoc.get("mime_type") or "video/mp4"
    file_name = _safe_stream_filename(sdoc, fname)
    if not mime_type.startswith(("video/", "audio/")):
        ext = file_name.lower().rsplit(".", 1)[-1] if "." in file_name else "mp4"
        mime_type = {"mkv": "video/x-matroska", "webm": "video/webm", "avi": "video/x-msvideo", "mov": "video/quicktime"}.get(ext, "video/mp4")

    range_header = request.headers.get("Range", "")
    start, end = 0, (file_size - 1 if file_size > 0 else 0)
    is_partial = False

    if range_header and file_size > 0:
        m = re.search(r"bytes=(\d*)-(\d*)", range_header)
        if m:
            is_partial = True
            s_str, e_str = m.group(1), m.group(2)
            if s_str:
                start = int(s_str)
                end = int(e_str) if e_str else file_size - 1
            elif e_str:
                suffix = int(e_str)
                start = max(0, file_size - suffix)
                end = file_size - 1

    if file_size > 0:
        if start >= file_size:
            return Response(status=416, headers={"Content-Range": f"bytes */{file_size}"})
        end = min(end, file_size - 1)
        req_len = (end - start) + 1
    else:
        req_len = 0

    disp = "attachment" if request.args.get("dl") == "1" else "inline"
    headers = {
        "Content-Type": mime_type,
        "Accept-Ranges": "bytes",
        "Content-Disposition": f'{disp}; filename="{file_name}"',
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Headers": "Range, Origin, Content-Type",
        "Access-Control-Expose-Headers": "Content-Range, Content-Length, Accept-Ranges",
        "X-Accel-Buffering": "no",
        "Cache-Control": "no-store"
    }
    if file_size > 0:
        headers["Content-Length"] = str(req_len)
        if is_partial:
            headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"

    if request.method == "HEAD":
        return Response("", 206 if is_partial else 200, headers=headers)

    chunk_size = 1024 * 1024
    offset_chunks = start // chunk_size
    first_cut = start % chunk_size
    limit_chunks = ((end // chunk_size) - offset_chunks + 1) if file_size > 0 else 0

    def stream_generator():
        q = queue.Queue(maxsize=4)
        stop_ev = threading.Event()

        async def _stream_target(target):
            idx = 0
            sent_bytes = 0
            kwargs = {"offset": offset_chunks}
            if limit_chunks > 0:
                kwargs["limit"] = limit_chunks
            async for part in app.stream_media(target, **kwargs):
                if stop_ev.is_set():
                    break
                if idx == 0 and first_cut > 0:
                    part = part[first_cut:]
                if req_len > 0:
                    rem = req_len - sent_bytes
                    if rem <= 0:
                        break
                    if len(part) > rem:
                        part = part[:rem]
                if part:
                    sent_bytes += len(part)
                    while not stop_ev.is_set():
                        try:
                            q.put(bytes(part), timeout=1.0)
                            break
                        except queue.Full:
                            continue
                idx += 1
                if req_len > 0 and sent_bytes >= req_len:
                    break
            return sent_bytes

        async def _pump():
            sent = 0
            try:
                ct = parse_chat_target(sdoc["log_chat_id"])
                if str(ct) not in RESOLVED_LOG_CHATS:
                    try:
                        await app.get_chat(ct)
                        RESOLVED_LOG_CHATS.add(str(ct))
                    except: pass
                try:
                    msg = await app.get_messages(ct, int(sdoc["log_msg_id"]))
                    if msg and (msg.video or msg.document or msg.audio or msg.animation):
                        sent = await _stream_target(msg)
                except Exception as e1:
                    print(f"Log msg stream fallback ({stream_code}): {e1}", flush=True)

                if sent == 0 and not stop_ev.is_set() and sdoc.get("file_id"):
                    try:
                        sent = await _stream_target(sdoc["file_id"])
                    except Exception as e2:
                        print(f"Direct file_id stream fallback ({stream_code}): {e2}", flush=True)
            except Exception as ex:
                print(f"Stream Pump Error ({stream_code}): {ex}", flush=True)

            if sent == 0 and not stop_ev.is_set() and BOT_TOKEN and (file_size == 0 or file_size <= 20 * 1024 * 1024) and sdoc.get("file_id"):
                try:
                    gf = get_tg_http().get(f"https://api.telegram.org/bot{BOT_TOKEN}/getFile", params={"file_id": sdoc["file_id"]}, timeout=10).json()
                    if gf.get("ok") and gf.get("result", {}).get("file_path"):
                        fpath = gf["result"]["file_path"]
                        rh = {"Range": f"bytes={start}-{end}"} if (is_partial and file_size > 0) else {}
                        with get_tg_http().get(f"https://api.telegram.org/file/bot{BOT_TOKEN}/{fpath}", headers=rh, stream=True, timeout=60) as vr:
                            for ch in vr.iter_content(chunk_size=65536):
                                if stop_ev.is_set(): break
                                if ch: q.put(ch)
                except Exception as e3:
                    print(f"HTTP Bot API stream fallback ({stream_code}): {e3}", flush=True)
            try: q.put(None, timeout=1.0)
            except: pass

        asyncio.run_coroutine_threadsafe(_pump(), loop)
        try:
            while True:
                item = q.get(timeout=45)
                if item is None:
                    break
                yield item
        except:
            pass
        finally:
            stop_ev.set()

    return Response(stream_generator(), 206 if is_partial else 200, headers=headers)

PLAYER_LAUNCHER_HTML = r"""<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1">
<title>{{ player_name }} — {{ title }}</title>
<style>
*{box-sizing:border-box}
body{margin:0;min-height:100vh;background:radial-gradient(circle at top,#1e1b4b,#090d16 72%);color:#fff;font-family:system-ui,-apple-system,sans-serif;display:flex;align-items:center;justify-content:center;padding:16px}
.card{width:100%;max-width:440px;background:rgba(255,255,255,.06);border:1px solid rgba(255,255,255,.15);backdrop-filter:blur(12px);border-radius:22px;padding:22px 18px;text-align:center;box-shadow:0 20px 50px rgba(0,0,0,.45)}
.badge{display:inline-block;background:linear-gradient(90deg,#6366f1,#ec4899);padding:4px 12px;border-radius:20px;font-size:12px;font-weight:700;margin-bottom:10px}
h2{margin:0 0 6px 0;font-size:19px}
p{margin:0 0 14px 0;font-size:13px;color:#cbd5e1;line-height:1.5}
.btn{display:flex;align-items:center;justify-content:center;gap:8px;width:100%;padding:13px 16px;border-radius:14px;border:none;font-size:14.5px;font-weight:700;color:#fff;text-decoration:none;cursor:pointer;margin-bottom:10px}
.b1{background:linear-gradient(90deg,#ff512f,#dd2476)}
.b2{background:linear-gradient(90deg,#4f46e5,#06b6d4)}
.b3{background:rgba(255,255,255,.12);border:1px solid rgba(255,255,255,.2)}
.grid{display:grid;grid-template-columns:repeat(2,1fr);gap:8px;margin-top:12px}
.mini{background:rgba(255,255,255,.08);color:#e2e8f0;text-decoration:none;padding:9px 8px;border-radius:10px;font-size:12px;font-weight:700;border:1px solid rgba(255,255,255,.12);display:block}
</style>
</head>
<meta name="419dbc012d5fd549d76b9ec41ea466c4bfaa3371" content="419dbc012d5fd549d76b9ec41ea466c4bfaa3371" />
<body>
<div class="card">
  <div class="badge">{{ player_name }}</div>
  <h2>{{ title }}</h2>
  <p>অ্যাপ অটোমেটিক না খুললে নিচের <b>Open in {{ player_name }}</b>, <b>Open with Any Phone Player</b> অথবা <b>Web HD Player</b> দিয়ে সরাসরি দেখুন।</p>
  <a id="open-app" class="btn b1" href="{{ deep_link }}">🚀 Open in {{ player_name }}</a>
  {% if alt_link %}<a class="btn b2" href="{{ alt_link }}">⚡ Alternate {{ player_name }} Link</a>{% endif %}
  <a class="btn b2" href="{{ any_player_link }}">📱 Open with Any Phone Player (Chooser)</a>
  <a class="btn b2" href="{{ watch_url }}">🌐 Watch in Web HD Player (Browser)</a>
  <a class="btn b3" href="{{ stream_url }}?dl=1">⬇️ Direct Download (MP4)</a>
  <button class="btn b3" onclick="navigator.clipboard.writeText('{{ stream_url }}');this.innerText='✅ HTTPS Stream URL Copied!'">📋 Copy HTTPS Stream URL</button>
  <button class="btn b3" onclick="navigator.clipboard.writeText('{{ http_stream_url }}');this.innerText='✅ HTTP Stream URL Copied!'">📋 Copy HTTP Stream URL</button>
  <div class="grid">
    <a class="mini" href="/play/vlc/{{ code }}">🎬 VLC</a>
    <a class="mini" href="/play/mx/{{ code }}">📱 MX Player</a>
    <a class="mini" href="/play/playit/{{ code }}">▶️ PlayIt</a>
    <a class="mini" href="/play/gphotos/{{ code }}">🖼️ Google Photos</a>
    <a class="mini" href="/play/kmplayer/{{ code }}">🎥 KMPlayer</a>
    <a class="mini" href="/play/nova/{{ code }}">🌟 Nova Player</a>
    <a class="mini" href="/play/splayer/{{ code }}">⚡ SPlayer</a>
    <a class="mini" href="/play/xplayer/{{ code }}">🎞️ XPlayer</a>
    <a class="mini" href="/play/nplayer/{{ code }}">🎧 nPlayer</a>
    <a class="mini" href="/play/kodi/{{ code }}">📺 Kodi</a>
  </div>
</div>
{% if auto_launch %}
<script>setTimeout(function(){try{window.location.href={{ deep_link_json | safe }};}catch(e){}},350);</script>
{% endif %}
</body>
</html>"""

WATCH_HD_HTML = r"""<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1">
<title>{{ title }} — HD Stream</title>
<style>
*{box-sizing:border-box}
body{margin:0;min-height:100vh;background:#090d16;color:#fff;font-family:system-ui,-apple-system,sans-serif;padding:12px}
.wrap{max-width:720px;margin:0 auto}
.v-box{width:100%;border-radius:16px;overflow:hidden;background:#000;border:1.5px solid rgba(99,102,241,.45);box-shadow:0 12px 32px rgba(0,0,0,.6)}
video{width:100%;max-height:62vh;display:block;background:#000}
h2{font-size:18px;margin:12px 2px 6px 2px}
.note{font-size:12px;color:#94a3b8;margin-bottom:10px}
.v-msg{font-size:12px;color:#fbbf24;margin-bottom:10px;display:none}
.grid{display:grid;grid-template-columns:repeat(2,1fr);gap:8px}
.pbtn{display:flex;align-items:center;justify-content:center;gap:6px;padding:11px 10px;border-radius:12px;background:linear-gradient(90deg,#4f46e5,#7c3aed);color:#fff;text-decoration:none;font-size:13px;font-weight:700;border:none;cursor:pointer}
.pbtn.alt{background:linear-gradient(90deg,#ff512f,#dd2476)}
.pbtn.dark{background:#1e293b;border:1px solid #334155}
</style>
</head>
<body>
<div class="wrap">
  <div class="v-box">
    <video id="hdv" controls autoplay playsinline preload="metadata" src="{{ stream_url }}"></video>
  </div>
  <h2>🎬 {{ title }}</h2>
  <div id="v-msg" class="v-msg">⚠️ ব্রাউজারে এই ভিডিও ফরম্যাট সাপোর্ট না করলে নিচের Any Phone Player / VLC / MX Player বাটনে চাপ দিন।</div>
  <div class="note">🖼️ সরাসরি প্লেয়ার অ্যাপে বা ব্রাউজারে স্ট্রিম করতে নিচের বাটন ব্যবহার করুন:</div>
  <div class="grid">
    <a class="pbtn alt" href="{{ any_player_link }}" style="grid-column:span 2;">📱 Open with Any Phone Video Player</a>
    <a class="pbtn" href="/play/vlc/{{ code }}">🎬 VLC Player</a>
    <a class="pbtn" href="/play/mx/{{ code }}">📱 MX Player</a>
    <a class="pbtn" href="/play/playit/{{ code }}">▶️ PlayIt</a>
    <a class="pbtn alt" href="{{ stream_url }}?dl=1">🖼️ Save / Google Photos</a>
    <a class="pbtn" href="/play/kmplayer/{{ code }}">🎥 KMPlayer</a>
    <a class="pbtn" href="/play/nova/{{ code }}">🌟 Nova Player</a>
    <a class="pbtn" href="/play/splayer/{{ code }}">⚡ SPlayer</a>
    <a class="pbtn" href="/play/xplayer/{{ code }}">🎞️ XPlayer</a>
    <a class="pbtn" href="/play/nplayer/{{ code }}">🎧 nPlayer</a>
    <a class="pbtn" href="/play/kodi/{{ code }}">📺 Kodi Player</a>
    <button class="pbtn dark" style="grid-column:span 2;" onclick="navigator.clipboard.writeText('{{ stream_url }}');this.innerText='✅ HTTPS Stream URL Copied!'">📋 Copy Direct Stream URL</button>
  </div>
</div>
<script>
document.getElementById('hdv').onerror=function(){document.getElementById('v-msg').style.display='block';};
</script>
</body>
</html>"""

def _build_player_urls(stream_code, sdoc):
    conf = get_sync_ad_meta()["conf"]
    live_url = get_live_web_url(conf).rstrip("/")
    fname = _safe_stream_filename(sdoc)
    stream_url = f"{live_url}/stream/{stream_code}/{fname}"
    host_path = re.sub(r"^https?://", "", stream_url)
    http_stream_url = f"http://{host_path}"
    watch_url = f"{live_url}/watch/{stream_code}"
    scheme = "https" if stream_url.startswith("https://") else "http"
    return stream_url, http_stream_url, host_path, watch_url, scheme

@web.route('/play/<player>/<stream_code>')
def player_launcher(player, stream_code):
    sdoc = get_stream_doc_sync(stream_code)
    if not sdoc:
        return "❌ Stream link not found!", 404
    stream_url, http_stream_url, host_path, watch_url, scheme = _build_player_urls(stream_code, sdoc)
    title = sdoc.get("title") or "Video"
    enc_title = quote(title)
    fb_url = quote(watch_url, safe="")

    def _intent(pkg=None, use_type=True, extra=""):
        pkg_part = f"package={pkg};" if pkg else ""
        type_part = "type=video/*;" if use_type else ""
        return f"intent://{host_path}#Intent;action=android.intent.action.VIEW;scheme={scheme};{type_part}{pkg_part}S.title={enc_title};S.browser_fallback_url={fb_url};{extra}end"

    any_player_link = _intent(None, True)
    p_map = {
        "vlc": ("🎬 VLC Player", _intent("org.videolan.vlc", True), _intent("org.videolan.vlc", False), True),
        "mx": ("📱 MX Player", _intent("com.mxtech.videoplayer.ad", True), _intent("com.mxtech.videoplayer.pro", True), True),
        "playit": ("▶️ PlayIt Player", _intent("com.playit.videoplayer", True), f"playit://playerv2/video?url={quote(stream_url)}", True),
        "gphotos": ("🖼️ Google Photos / Web HD", watch_url, f"{stream_url}?dl=1", False),
        "kmplayer": ("🎥 KMPlayer", _intent("com.kmplayer", True), f"kmplayer://{stream_url}", True),
        "nova": ("🌟 Nova Video Player", _intent("org.courville.nova", True), _intent("org.courville.nova", False), True),
        "splayer": ("⚡ SPlayer", f"splayer://player?url={quote(stream_url)}&title={enc_title}", _intent("com.splayer", True), True),
        "xplayer": ("🎞️ XPlayer", _intent("video.player.videoplayer", True), _intent("video.player.videoplayer", False), True),
        "nplayer": ("🎧 nPlayer", f"nplayer-{stream_url}", _intent("com.newin.nplayer.pro", True), True),
        "kodi": ("📺 Kodi Player", _intent("org.xbmc.kodi", True), watch_url, True)
    }
    pname, dlink, alink, auto_l = p_map.get(player.lower(), ("📺 HD Player", watch_url, stream_url, False))
    if player.lower() == "gphotos":
        return redirect(watch_url)
    return render_template_string(
        PLAYER_LAUNCHER_HTML,
        player_name=pname, title=title, deep_link=dlink, deep_link_json=json.dumps(dlink),
        any_player_link=any_player_link, alt_link=alink, watch_url=watch_url,
        stream_url=stream_url, http_stream_url=http_stream_url, code=stream_code, auto_launch=auto_l
    )

@web.route('/watch/<stream_code>')
def watch_hd_page(stream_code):
    sdoc = get_stream_doc_sync(stream_code)
    if not sdoc:
        return "❌ Stream link not found!", 404
    stream_url, _, host_path, watch_url, scheme = _build_player_urls(stream_code, sdoc)
    title = sdoc.get("title") or "Video"
    any_player_link = f"intent://{host_path}#Intent;action=android.intent.action.VIEW;scheme={scheme};type=video/*;S.title={quote(title)};S.browser_fallback_url={quote(watch_url, safe='')};end"
    return render_template_string(WATCH_HD_HTML, title=title, stream_url=stream_url, any_player_link=any_player_link, code=stream_code)
def create_ad_token(uid, kind, target, min_sec):
    tok = secrets.token_urlsafe(16)
    now = time.time()
    with AD_TOKENS_LOCK:
        if len(AD_TOKENS) > 5000:
            expired = [k for k, v in AD_TOKENS.items() if (now - v["ts"]) > 3600]
            for k in expired: AD_TOKENS.pop(k, None)
        AD_TOKENS[tok] = {
            "uid": int(uid) if uid else 0,
            "kind": kind,
            "target": str(target),
            "min_sec": max(0, int(min_sec)),
            "ts": now,
            "used": False
        }
    return tok

def verify_ad_token(tok, uid):
    if not tok:
        return False, "❌ অ্যাড ভেরিফিকেশন টোকেন পাওয়া যায়নি! আবার অ্যাড দেখুন।"
    with AD_TOKENS_LOCK:
        rec = AD_TOKENS.get(tok)
        if not rec:
            return False, "❌ অ্যাড সেশন বাতিল বা মেয়াদ শেষ হয়েছে! পুনরায় অ্যাড দেখুন।"
        if rec.get("used"):
            return False, "❌ এই অ্যাড সেশন আগেই ব্যবহার হয়েছে! পুনরায় অ্যাড দেখুন।"
        if rec["uid"] != 0 and int(uid or 0) != rec["uid"]:
            return False, "❌ অবৈধ অ্যাড সেশন!"
        elapsed = time.time() - rec["ts"]
        req_sec = max(0, rec["min_sec"] - 1)
        if elapsed < req_sec:
            return False, "❌ অ্যাড শেষ হওয়ার আগেই ফিরে এসেছেন! পুনরায় অ্যাড দেখুন।"
        rec["used"] = True
        return True, "ok"

@web.route('/api/ad_start', methods=['POST'])
def api_ad_start():
    d = request.json or {}
    uid = int(d.get("uid") or 0)
    kind = d.get("kind", "file")
    target = str(d.get("target") or "")
    mode = d.get("mode", "link")
    conf = get_sync_ad_meta()["conf"]
    strict_ad = bool(conf.get("strict_ad", True))
    req_sec = 0
    if strict_ad:
        if mode == "monetag":
            req_sec = int(conf.get("monetag_wait", 4))
        elif kind == "file":
            base_fid = extract_base_file_id(target)
            fd = None
            if base_fid in FILE_DOC_CACHE:
                fd = FILE_DOC_CACHE[base_fid][0]
            else:
                for dbx in get_extra_dbs_sync():
                    fd = dbx["files"].find_one({"_id": base_fid}, {"is_premium": 1})
                    if fd: break
            if fd and fd.get("is_premium"):
                req_sec = int(conf.get("prem_vid_wait", 10))
            else:
                dw = conf.get("direk_wait", [5])
                req_sec = int(min(dw)) if dw else 5
        elif kind == "earn":
            req_sec = int(conf.get("task_wait_sec", 10))
        elif kind == "short":
            dw = conf.get("direk_wait", [5])
            req_sec = int(min(dw)) if dw else 5
    tok = create_ad_token(uid, kind, target, req_sec)
    return jsonify({"status": "success", "token": tok, "min_sec": req_sec, "strict_ad": strict_ad})

# ==========================================
# PROFILE TIMER COIN (POPUNDER + MULTI BANNER ADS + /setstop)
# ==========================================
@web.route('/api/pop_ads/<int:uid>')
def api_pop_ads(uid):
    meta = get_sync_ad_meta()
    conf = meta["conf"]
    total_min = float(conf.get("pop_time_min", 2) or 2)
    total_sec = max(5, int(round(total_min * 60)))
    stop_sec = max(0, int(conf.get("pop_stop_sec", 30) or 0))
    pop_coin = max(1, int(conf.get("pop_coin", 50) or 50))
    items = list(sync_db["pop_ads"].find().sort("_id", -1))
    ads_out = []
    for it in items:
        ads_out.append({
            "_id": str(it["_id"]),
            "code": it.get("code", ""),
            "kind": it.get("kind", "html")
        })
    return jsonify({
        "status": "success",
        "total_min": total_min,
        "total_sec": total_sec,
        "stop_sec": stop_sec,
        "pop_coin": pop_coin,
        "ads": ads_out,
        "fallback_links": meta["links"],
        "zone_ids": meta["zones"]
    })

@web.route('/pop_frame')
def serve_pop_frame():
    meta = get_sync_ad_meta()
    items = list(sync_db["pop_ads"].find().sort("_id", -1))
    paused = (request.args.get("paused") == "1")
    btn_lbl = html.escape(request.args.get("lbl") or "▶️ Click Ad & Resume Timer")
    pause_msg = html.escape(request.args.get("pmsg") or "⏸️ Timer paused! Tap the button below to open ad & resume:")

    blocks = []
    pop_scripts = []
    direct_urls = []
    for idx, it in enumerate(items, 1):
        c = str(it.get("code", "")).strip()
        k = it.get("kind", "html")
        low = c.lower()
        if k == "url" and c:
            direct_urls.append(c)
            js_u = json.dumps(c)
            blocks.append(f'<div class="b-card" onclick="openExtAd({js_u})">🔥 Sponsored Ad #{idx} — Tap to View Full Ad ↗️</div>')
        elif k == "popscript" and c:
            if any(tag in low for tag in ("<div", "<ins", "<iframe", "<a ")):
                blocks.append(f'<div class="b-wrap">{c}</div>')
            else:
                pop_scripts.append(c)
        elif k == "html" and c:
            blocks.append(f'<div class="b-wrap">{c}</div>')

    if not direct_urls:
        direct_urls = list(meta["links"] or [])

    mid = (len(blocks) // 2) if len(blocks) >= 2 else len(blocks)
    top_html = "\n".join(blocks[:mid])
    bot_html = "\n".join(blocks[mid:])
    scripts_html = "\n".join(pop_scripts)
    resume_disp = "flex" if paused else "none"

    page = f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1">
<style>
*{{box-sizing:border-box}}
html,body{{margin:0;padding:8px;min-height:100vh;width:100%;background:#090d16;color:#fff;font-family:system-ui,sans-serif;overflow-x:hidden;display:flex;flex-direction:column;align-items:center}}
.b-wrap{{margin:8px auto;width:100%;display:flex;flex-direction:column;align-items:center;justify-content:center;text-align:center;border-radius:12px;background:rgba(255,255,255,.04);padding:8px;min-height:60px;overflow:auto}}
.b-wrap iframe,.b-wrap img{{max-width:100%!important}}
.b-card{{margin:8px auto;width:100%;padding:16px 14px;border-radius:14px;background:linear-gradient(90deg,#4f46e5,#ec4899);color:#fff;font-weight:700;font-size:14px;text-align:center;cursor:pointer;box-shadow:0 4px 15px rgba(79,70,229,.35)}}
.mid-resume{{width:100%;margin:12px auto;padding:14px 12px;border-radius:16px;background:rgba(30,27,75,.92);border:1.5px solid rgba(255,81,47,.7);box-shadow:0 6px 24px rgba(221,36,118,.35);flex-direction:column;align-items:center;gap:8px;text-align:center}}
.mid-pause-txt{{font-size:12.5px;font-weight:700;color:#fca5a5}}
.mid-resume-btn{{width:100%;border:none;border-radius:12px;padding:13px 16px;background:linear-gradient(90deg,#ff512f,#dd2476);color:#fff;font-size:14.5px;font-weight:800;cursor:pointer;box-shadow:0 4px 15px rgba(221,36,118,.45)}}
.mid-resume-btn:active{{transform:scale(.96)}}
</style>
<script>
const DIRECT_URLS={json.dumps(direct_urls)};
function openExtAd(u){{
  try{{window.parent.postMessage({{popOpenUrl:u}},'*');}}catch(e){{}}
}}
function onFrameResumeClick(){{
  var box=document.getElementById('mid-resume-box');
  if(box)box.style.display='none';
  var picked='';
  if(DIRECT_URLS.length){{
    picked=DIRECT_URLS[Math.floor(Math.random()*DIRECT_URLS.length)];
  }}
  var hasTg=false;
  try{{hasTg=!!(window.parent&&window.parent.Telegram&&window.parent.Telegram.WebApp&&window.parent.Telegram.WebApp.openLink);}}catch(e){{}}
  var opened=false;
  if(picked && !hasTg){{
    try{{var w=window.open(picked,'_blank');opened=(w!==null);}}catch(e){{}}
  }}
  try{{window.parent.postMessage({{popAction:'resume',url:picked,alreadyOpened:opened}},'*');}}catch(e){{}}
}}
window.addEventListener('message',function(ev){{
  if(!ev||!ev.data)return;
  var box=document.getElementById('mid-resume-box');
  if(!box)return;
  if(ev.data.popState==='paused'){{
    if(ev.data.pmsg)document.getElementById('mid-pause-msg').innerText=ev.data.pmsg;
    if(ev.data.lbl)document.getElementById('mid-resume-btn').innerText=ev.data.lbl;
    box.style.display='flex';
  }}else if(ev.data.popState==='running'||ev.data.popState==='done'){{
    box.style.display='none';
  }}
}});
</script></head><body>
{top_html}
<div id="mid-resume-box" class="mid-resume" style="display:{resume_disp};">
  <div id="mid-pause-msg" class="mid-pause-txt">{pause_msg}</div>
  <button type="button" id="mid-resume-btn" class="mid-resume-btn" onclick="onFrameResumeClick()">{btn_lbl}</button>
</div>
{bot_html}
{scripts_html}
</body></html>"""
    return Response(page, mimetype="text/html", headers={"Cache-Control": "no-store"})

@web.route('/api/pop_start', methods=['POST'])
def api_pop_start():
    d = request.json or {}
    uid = int(d.get("uid") or 0)
    if not uid:
        return jsonify({"status": "error", "msg": "Invalid user"})
    conf = get_sync_ad_meta()["conf"]
    total_sec = max(5, int(round(float(conf.get("pop_time_min", 2) or 2) * 60)))
    tok = secrets.token_urlsafe(16)
    now = time.time()
    with POP_TOKENS_LOCK:
        if len(POP_TOKENS) > 4000:
            old = [k for k, v in POP_TOKENS.items() if (now - v["ts"]) > 7200]
            for k in old: POP_TOKENS.pop(k, None)
        POP_TOKENS[tok] = {"uid": uid, "req_sec": total_sec, "ts": now, "used": False}
    return jsonify({"status": "success", "token": tok, "req_sec": total_sec})

@web.route('/api/pop_claim', methods=['POST'])
def api_pop_claim():
    d = request.json or {}
    uid = int(d.get("uid") or 0)
    tok = d.get("token")
    if not uid or not tok:
        return jsonify({"status": "error", "msg": "❌ টাইমার সেশন পাওয়া যায়নি!"})
    with POP_TOKENS_LOCK:
        rec = POP_TOKENS.get(tok)
        if not rec or rec.get("used") or rec["uid"] != uid:
            return jsonify({"status": "error", "msg": "❌ টাইমার সেশন বাতিল হয়েছে, আবার শুরু করুন!"})
        if (time.time() - rec["ts"]) < max(0, rec["req_sec"] - 2):
            return jsonify({"status": "error", "msg": "⏳ নির্ধারিত সময় এখনো পূর্ণ হয়নি!"})
        rec["used"] = True
    conf = get_sync_ad_meta()["conf"]
    coin = max(1, int(conf.get("pop_coin", 50) or 50))
    sync_db["users"].update_one({"_id": uid}, {"$inc": {"balance": coin}}, upsert=True)
    return jsonify({"status": "success", "msg": f"🎉 +{coin} Timer Coins পেয়েছেন!", "coin": coin})

@web.route('/api/shorten', methods=['POST'])
def api_shorten():
    url = (request.json.get("url") or "").strip()
    if not url.startswith("http"): return jsonify({"status": "error", "msg": "সঠিক URL দিন (https://...)"})
    try:
        code = ''.join(random.choices(string.ascii_letters + string.digits, k=6))
        while sync_db["short_links"].find_one({"_id": code}):
            code = ''.join(random.choices(string.ascii_letters + string.digits, k=6))
        sync_db["short_links"].insert_one({
            "_id": code,
            "url": url,
            "clicks": 0,
            "created_at": datetime.utcnow().isoformat() + "Z"
        })
        conf = get_sync_ad_meta()["conf"]
        live_url = get_live_web_url(conf)
        return jsonify({"status": "success", "short_url": f"{live_url}/s/{code}"})
    except Exception as e:
        return jsonify({"status": "error", "msg": f"Shortener ত্রুটি: {e}"})

SHORT_VERIFY_HTML = r"""<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1,user-scalable=no">
<title>{{ site_name }} — Link Verification</title>
<script src="https://telegram.org/js/telegram-web-app.js"></script>
<script>try{if(window.Telegram&&Telegram.WebApp){Telegram.WebApp.ready();Telegram.WebApp.expand();}}catch(e){}</script>
{% for z in zone_ids %}<script src="https://libtl.com/sdk.js" data-zone="{{ z }}" data-sdk="show_{{ z }}" defer></script>{% endfor %}
<style>
*{box-sizing:border-box}
body{margin:0;min-height:100vh;background:linear-gradient(135deg,#0f172a,#1e1b4b);color:#fff;font-family:system-ui,-apple-system,sans-serif;display:flex;align-items:center;justify-content:center;padding:18px}
.card{background:#fff;color:#0f172a;width:100%;max-width:420px;border-radius:22px;padding:24px 20px;text-align:center;box-shadow:0 20px 50px rgba(0,0,0,.35)}
.badge{display:inline-block;background:#eef2ff;color:#4f46e5;font-weight:700;font-size:12px;padding:4px 12px;border-radius:20px;margin-bottom:10px}
h2{margin:0 0 8px 0;font-size:21px}
p{margin:0 0 18px 0;font-size:13.5px;color:#64748b}
.btn{width:100%;border:none;padding:13px 16px;border-radius:14px;font-size:15px;font-weight:700;cursor:pointer;margin-bottom:10px;display:flex;align-items:center;justify-content:center;gap:8px;transition:transform .2s}
.btn:active{transform:scale(.95)}
.btn-monetag{background:linear-gradient(90deg,#6c5ce7,#4f46e5);color:#fff}
.btn-link{background:linear-gradient(90deg,#ff512f,#dd2476);color:#fff}
.btn-go{background:linear-gradient(90deg,#10b981,#059669);color:#fff;display:none;text-decoration:none}
.timer-box{display:none;background:#f8fafc;border:1px solid #e2e8f0;border-radius:14px;padding:14px;margin-bottom:12px}
.timer-num{font-size:38px;font-weight:800;color:#e11d48;line-height:1.1}
.warn-msg{display:none;background:#fee2e2;color:#b91c1c;border:1px solid #fca5a5;border-radius:12px;padding:10px;font-size:13px;font-weight:600;margin-bottom:12px}
.inapp-ad-ov{display:none;position:fixed;inset:0;z-index:10050;background:#0f172a;flex-direction:column}
.inapp-ad-hdr{display:flex;align-items:center;justify-content:space-between;gap:8px;padding:10px 12px;background:#1e293b;color:#fff;border-bottom:1px solid rgba(255,255,255,.12)}
.inapp-back-btn{background:rgba(255,255,255,.14);color:#fff;border:1px solid rgba(255,255,255,.22);padding:6px 12px;border-radius:10px;font-size:13px;font-weight:700;cursor:pointer}
.inapp-ad-urlbox{flex:1;min-width:0;background:rgba(15,23,42,.85);border:1px solid rgba(255,255,255,.16);border-radius:14px;padding:5px 10px;text-align:left}
.inapp-ad-ttl{font-size:11.5px;font-weight:700;color:#e2e8f0;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.inapp-ad-url{font-size:10.5px;color:#38bdf8;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;font-family:monospace}
.inapp-ad-badge{background:linear-gradient(90deg,#f59e0b,#ef4444);color:#fff;padding:5px 11px;border-radius:14px;font-size:12px;font-weight:800;white-space:nowrap}
.inapp-ad-body{position:relative;flex:1;width:100%;height:100%;background:#fff;overflow:hidden}
.inapp-ad-loader{position:absolute;inset:0;display:flex;flex-direction:column;gap:10px;align-items:center;justify-content:center;background:#0f172a;color:#cbd5e1;font-size:13.5px;font-weight:600;z-index:2}
.inapp-ad-frame{width:100%;height:100%;border:none;display:block;background:#fff}
</style>
</head>
<body>
<div class="card">
  <div class="badge">🔗 {{ site_name }} Safe Link</div>
  <h2>লিংকটি ভেরিফাই করুন</h2>
  <p>অ্যাড শেষ না হওয়া পর্যন্ত ব্যাক করবেন না। সময়ের আগে ফিরে আসলে টাইমার থেমে যাবে এবং পুনরায় নতুন অ্যাড দেখতে হবে।</p>
  <div class="warn-msg" id="warn-msg"></div>

  <div id="verify-options">
    {% if zone_ids %}
    <button class="btn btn-monetag" onclick="verifyMonetag()">📺 Monetag Ad দিয়ে Verify করুন</button>
    {% endif %}
    {% if ad_links %}
    <button class="btn btn-link" onclick="verifyLinkAd()">🔗 Link Ad (Adsterra) দিয়ে Verify করুন</button>
    {% endif %}
    {% if not zone_ids and not ad_links %}
    <button class="btn btn-monetag" onclick="startDirectWait()">⚡ Verify &amp; Continue</button>
    {% endif %}
  </div>

  <div class="timer-box" id="timer-box">
    <div id="t-status" style="font-size:13px;color:#475569;">অ্যাড ভেরিফিকেশন চলছে, অনুগ্রহ করে অপেক্ষা করুন...</div>
    <div class="timer-num" id="t-num">{{ wait_time }}</div>
    <button id="t-retry-btn" class="btn btn-link" style="display:none;margin-top:10px;margin-bottom:0;" onclick="verifyLinkAd()">🔗 পুনরায় নতুন অ্যাড দেখুন (Retry Ad)</button>
  </div>

  <a id="go-btn" class="btn btn-go" href="#">✅ লিংক আনলক হয়েছে — এখানে ক্লিক করুন</a>
</div>

<div id="inapp-ad-ov" class="inapp-ad-ov">
  <div class="inapp-ad-hdr">
    <button type="button" id="inapp-ad-back" class="inapp-back-btn">❮ Back</button>
    <div class="inapp-ad-urlbox">
      <div class="inapp-ad-ttl" id="inapp-ad-ttl">🔒 WebApp Ad Browser</div>
      <div class="inapp-ad-url" id="inapp-ad-url"></div>
    </div>
    <button type="button" class="inapp-back-btn" onclick="var u=document.getElementById('inapp-ad-url').innerText;if(u){if(tg&&tg.openLink)tg.openLink(u);else window.open(u,'_blank');}">🌐</button>
    <div id="inapp-ad-badge" class="inapp-ad-badge">⏳ {{ wait_time }}s</div>
  </div>
  <div class="inapp-ad-body">
    <div id="inapp-ad-loader" class="inapp-ad-loader">⏳ অ্যাড লোড হচ্ছে...</div>
    <iframe id="inapp-ad-frame" class="inapp-ad-frame" referrerpolicy="no-referrer-when-downgrade" allow="autoplay; fullscreen; popups"></iframe>
  </div>
</div>

<script>
const tg=window.Telegram?.WebApp;
const shortCode={{ short_code_json | safe }};
const adLinks={{ ad_links_json | safe }};
const zoneIds={{ zone_ids_json | safe }};
const waitTime={{ wait_time }};
const monetagWait={{ monetag_wait }};
const strictAd={{ strict_ad_json | safe }};
const adBrowser={{ ad_browser_json | safe }};
let curToken=null, curIv=null, cleanupList=[], lastUsedLink=null;

function pickNextLink(){
  if(!adLinks||!adLinks.length)return null;
  if(adLinks.length===1)return adLinks[0];
  const pool=adLinks.filter(l=>l!==lastUsedLink);
  const chosen=pool[Math.floor(Math.random()*pool.length)];
  lastUsedLink=chosen;
  return chosen;
}
function closeInApp(){
  const ov=document.getElementById('inapp-ad-ov'), fr=document.getElementById('inapp-ad-frame'), ld=document.getElementById('inapp-ad-loader');
  if(ov)ov.style.display='none';
  if(fr){fr.onload=null;fr.src='about:blank';}
  if(ld)ld.style.display='flex';
}
function cleanupWatchers(){
  if(curIv){clearInterval(curIv);curIv=null;}
  while(cleanupList.length){try{cleanupList.pop()();}catch(e){}}
  closeInApp();
}
function showWarn(msg){
  cleanupWatchers();
  const w=document.getElementById('warn-msg');
  w.innerText=msg; w.style.display='block';
  document.getElementById('timer-box').style.display='block';
  document.getElementById('t-retry-btn').style.display='flex';
  document.getElementById('verify-options').style.display='none';
}
async function startServerAdToken(mode,minSec){
  const r=await fetch('/api/ad_start',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({uid:0,kind:'short',target:shortCode,mode,min_sec:minSec})});
  const d=await r.json(); curToken=d.token; return d;
}
async function unlockTarget(){
  cleanupWatchers();
  const r=await fetch('/api/verify_short',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({code:shortCode,ad_token:curToken})});
  const d=await r.json();
  if(d.status!=='success'){
    showWarn(d.msg||'❌ ভেরিফিকেশন ব্যর্থ হয়েছে! আবার অ্যাড দেখুন।');
    return;
  }
  document.getElementById('warn-msg').style.display='none';
  document.getElementById('verify-options').style.display='none';
  document.getElementById('timer-box').style.display='none';
  const g=document.getElementById('go-btn'); g.style.display='flex'; g.href=d.url;
}
async function verifyMonetag(){
  document.getElementById('warn-msg').style.display='none';
  const zid=zoneIds[Math.floor(Math.random()*zoneIds.length)];
  await startServerAdToken('monetag',monetagWait);
  const t0=Date.now();
  if(zid && typeof window['show_'+zid]==='function'){
    try{
      await window['show_'+zid]();
      const el=(Date.now()-t0)/1000;
      if(strictAd && monetagWait>0 && el<monetagWait){
        curToken=null;
        showWarn(`❌ অ্যাড শেষ হওয়ার আগেই ব্যাক করেছেন (${Math.floor(el)}s)! অন্তত ${monetagWait}s অপেক্ষা করে আবার দেখুন।`);
        return;
      }
      await unlockTarget(); return;
    }catch(e){
      if(strictAd){curToken=null;showWarn('❌ অ্যাড সম্পূর্ণ না করেই ফিরে এসেছেন! আবার অ্যাড দেখুন।');return;}
    }
  }
  startCountdown(3, false, null);
}
async function verifyLinkAd(){
  document.getElementById('warn-msg').style.display='none';
  document.getElementById('t-retry-btn').style.display='none';
  const link=pickNextLink();
  await startServerAdToken('link',waitTime||5);
  startCountdown(waitTime||5, true, link);
}
async function startDirectWait(){
  await startServerAdToken('link',3);
  startCountdown(3, false, null);
}
function startCountdown(sec, trackEarly, targetAdUrl){
  cleanupWatchers();
  document.getElementById('verify-options').style.display='none';
  const tb=document.getElementById('timer-box'), tn=document.getElementById('t-num'), ts=document.getElementById('t-status'), rb=document.getElementById('t-retry-btn'), wm=document.getElementById('warn-msg');
  const inappOv=document.getElementById('inapp-ad-ov'), inappBack=document.getElementById('inapp-ad-back'), inappBadge=document.getElementById('inapp-ad-badge'), inappLoader=document.getElementById('inapp-ad-loader'), inappFrame=document.getElementById('inapp-ad-frame'), inappTtl=document.getElementById('inapp-ad-ttl'), inappUrl=document.getElementById('inapp-ad-url');
  tb.style.display='block'; rb.style.display='none'; wm.style.display='none';
  ts.style.color='#475569'; ts.innerText='অ্যাড ভেরিফিকেশন চলছে, অনুগ্রহ করে অপেক্ষা করুন...';
  tn.style.color='#e11d48'; tn.innerText=sec;

  const useInApp=(adBrowser==='inapp');
  const startTs=Date.now();
  let leftPage=false, leftAt=0, paused=false, completed=false;

  function pauseEarly(msg){
    if(paused||completed)return;
    paused=true; cleanupWatchers(); curToken=null;
    const rem=Math.max(1,Math.ceil(sec-((Date.now()-startTs)/1000)));
    tn.style.color='#f59e0b'; tn.innerText=rem+'s ⏸️';
    ts.style.color='#dc2626'; ts.innerHTML='<b>⏸️ টাইমার বন্ধ হয়েছে! নিচের বাটনে ক্লিক করে নতুন অ্যাড দেখুন।</b>';
    wm.innerText=msg||'❌ অ্যাডের সময় শেষ হওয়ার আগেই ফিরে এসেছেন! পুনরায় অ্যাডে ক্লিক করুন।';
    wm.style.display='block'; rb.style.display='flex';
  }
  function handleEarlyBack(){
    if(paused||completed)return;
    const el=(Date.now()-startTs)/1000;
    if(el<sec-0.4)pauseEarly(); else{completed=true;unlockTarget();}
  }
  function checkReturnNow(){
    if(!leftPage||paused||completed||document.hidden)return;
    if(tg&&tg.isActive===false)return;
    if((Date.now()-leftAt)<100)return;
    const el=(Date.now()-startTs)/1000;
    if(el<sec-0.4)pauseEarly(); else{completed=true;unlockTarget();}
  }

  if(targetAdUrl){
    if(useInApp){
      try{inappTtl.innerText='🔒 '+(new URL(targetAdUrl).hostname);}catch(e){inappTtl.innerText='🔒 Safe Ad Viewer';}
      inappUrl.innerText=targetAdUrl;
      inappBadge.innerText='⏳ '+sec+'s';
      inappLoader.style.display='flex';
      inappFrame.onload=()=>{inappLoader.style.display='none';};
      const ldt=setTimeout(()=>{inappLoader.style.display='none';},2200);
      inappFrame.src=targetAdUrl; inappOv.style.display='flex'; inappBack.onclick=handleEarlyBack;
      cleanupList.push(()=>{clearTimeout(ldt);inappBack.onclick=null;});
      if(tg?.BackButton){
        try{tg.BackButton.show();tg.BackButton.onClick(handleEarlyBack);cleanupList.push(()=>{try{tg.BackButton.offClick(handleEarlyBack);tg.BackButton.hide();}catch(e){}});}catch(e){}
      }
    } else {
      let opened=false;
      if(tg&&tg.openLink){
        try{if(adBrowser==='chrome')tg.openLink(targetAdUrl,{try_browser:'chrome'});else tg.openLink(targetAdUrl);opened=true;}catch(e){}
      }
      if(!opened){try{const w=window.open(targetAdUrl,'_blank');opened=(w!==null);}catch(e){}}
      if(!opened){
        // Fallback to in-app frame if external/Telegram popup blocked
        inappUrl.innerText=targetAdUrl; inappBadge.innerText='⏳ '+sec+'s';
        inappFrame.src=targetAdUrl; inappOv.style.display='flex'; inappBack.onclick=handleEarlyBack;
        cleanupList.push(()=>{inappBack.onclick=null;});
      }
    }
  }

  if(strictAd && trackEarly && targetAdUrl){
    const markLeft=()=>{if(!leftPage){leftPage=true;leftAt=Date.now();}};
    const onVis=()=>{if(document.hidden)markLeft();else checkReturnNow();};
    document.addEventListener('visibilitychange',onVis);
    window.addEventListener('blur',markLeft);
    window.addEventListener('focus',checkReturnNow);
    window.addEventListener('pagehide',markLeft);
    window.addEventListener('pageshow',checkReturnNow);
    cleanupList.push(()=>document.removeEventListener('visibilitychange',onVis),()=>window.removeEventListener('blur',markLeft),()=>window.removeEventListener('focus',checkReturnNow),()=>window.removeEventListener('pagehide',markLeft),()=>window.removeEventListener('pageshow',checkReturnNow));
    if(tg?.onEvent&&tg?.offEvent){
      tg.onEvent('deactivated',markLeft); tg.onEvent('activated',checkReturnNow);
      cleanupList.push(()=>{try{tg.offEvent('deactivated',markLeft);tg.offEvent('activated',checkReturnNow);}catch(e){}});
    }
    if(!useInApp){
      let lastRaf=performance.now(), rafId=0;
      const rafLoop=(now)=>{
        if(paused||completed)return;
        if((now-lastRaf)>650){if(!leftPage){leftPage=true;leftAt=Date.now()-150;}checkReturnNow();if(paused||completed)return;}
        lastRaf=now; rafId=requestAnimationFrame(rafLoop);
      };
      rafId=requestAnimationFrame(rafLoop);
      cleanupList.push(()=>cancelAnimationFrame(rafId));
    }
  }

  curIv=setInterval(()=>{
    if(paused||completed)return;
    if(strictAd && trackEarly && targetAdUrl){
      const away=document.hidden||(tg&&tg.isActive===false);
      if(away){if(!leftPage){leftPage=true;leftAt=Date.now();}}
      else if(leftPage){checkReturnNow();if(paused||completed)return;}
    }
    const elapsed=(Date.now()-startTs)/1000, rem=Math.max(0,Math.ceil(sec-elapsed));
    tn.innerText=rem; if(targetAdUrl)inappBadge.innerText=rem>0?('⏳ '+rem+'s'):'✅ 0s';
    if(elapsed>=sec){completed=true;unlockTarget();}
  },200);
}
</script>
</body>
</html>"""

@web.route('/s/<code>')
def short_link_gate(code):
    doc = sync_db["short_links"].find_one({"_id": code})
    if not doc:
        return "<h2 style='font-family:sans-serif;text-align:center;margin-top:50px;'>❌ লিংকটি পাওয়া যায়নি বা মেয়াদ শেষ হয়েছে!</h2>", 404
    sync_db["short_links"].update_one({"_id": code}, {"$inc": {"clicks": 1}})
    meta = get_sync_ad_meta()
    conf = meta["conf"]
    links = meta["links"]
    zones = meta["zones"]
    wait_time = random.choice(conf.get("direk_wait", [5]))
    return render_template_string(
        SHORT_VERIFY_HTML,
        site_name=conf.get("site_name", "Moviee Link"),
        short_code_json=json.dumps(code),
        ad_links=links,
        ad_links_json=json.dumps(links),
        zone_ids=zones,
        zone_ids_json=json.dumps(zones),
        wait_time=wait_time,
        monetag_wait=int(conf.get("monetag_wait", 4)),
        strict_ad_json=json.dumps(bool(conf.get("strict_ad", True))),
        ad_browser_json=json.dumps(conf.get("ad_browser", "inapp"))
    )

@web.route('/api/verify_short', methods=['POST'])
def api_verify_short():
    d = request.json or {}
    code = d.get("code")
    tok = d.get("ad_token")
    doc = sync_db["short_links"].find_one({"_id": code})
    if not doc:
        return jsonify({"status": "error", "msg": "❌ লিংক পাওয়া যায়নি!"})
    conf = get_sync_ad_meta()["conf"]
    if conf.get("strict_ad", True):
        ok, msg = verify_ad_token(tok, 0)
        if not ok:
            return jsonify({"status": "error", "msg": msg})
    return jsonify({"status": "success", "url": doc["url"]})

@web.route('/api/rates')
def api_rates():
    try:
        r = requests.get("https://open.er-api.com/v6/latest/USD", timeout=4).json()
        if r.get("rates"): return jsonify(r["rates"])
    except: pass
    return jsonify({"USD": 1, "BDT": 120.5, "EUR": 0.92, "GBP": 0.79, "SAR": 3.75, "AED": 3.67, "INR": 84.4, "MYR": 4.45})

def extract_base_file_id(file_key):
    s = str(file_key or "")
    if s.startswith(("mfile_", "sfile_")):
        parts = s.split("_")
        if len(parts) >= 2:
            return parts[1]
    if s.startswith("file_"):
        return s[5:]
    return s

@web.route('/api/get_ad/<int:user_id>/<file_id>')
def get_ad_api(user_id, file_id):
    meta = get_sync_ad_meta()
    config = meta["conf"]
    user = sync_db["users"].find_one({"_id": user_id}) or {}
    fd = None
    base_fid = extract_base_file_id(file_id)
    if base_fid in FILE_DOC_CACHE:
        fd = FILE_DOC_CACHE[base_fid][0]
    else:
        for d in get_extra_dbs_sync():
            fd = d["files"].find_one({"_id": base_fid}, {"is_premium": 1})
            if fd: break
    if user.get("premium_until") and user["premium_until"] > datetime.now():
        return jsonify({"show_ad": False, "is_unlocked": True, "requires_coin": False})
    if file_id in user.get("unlocked_files", {}):
        try:
            if datetime.fromisoformat(user["unlocked_files"][file_id].replace("Z", "")) > datetime.utcnow():
                return jsonify({"show_ad": False, "is_unlocked": True, "requires_coin": False})
        except: pass
    zones = meta["zones"]
    links = meta["links"]
    coin_price = config.get("premium_vid_coin", 50)
    is_prem_file = bool(fd and fd.get("is_premium"))
    ads_on = config.get("ads_on", True)
    steps = max(1, int(config.get("prstep", 1) if is_prem_file else config.get("regstep", 1)))
    wait_t = int(config.get("prem_vid_wait", 10)) if is_prem_file else random.choice(config.get("direk_wait", [5]))
    if is_prem_file or (ads_on and (links or zones)):
        return jsonify({
            "show_ad": True,
            "is_unlocked": False,
            "is_premium_file": is_prem_file,
            "requires_coin": is_prem_file,
            "coin_price": coin_price,
            "user_balance": user.get("balance", 0),
            "steps": steps,
            "ad_links": links,
            "zone_ids": zones,
            "ad_link": random.choice(links) if links else None,
            "zone_id": random.choice(zones) if zones else None,
            "wait_time": wait_t,
            "monetag_wait": int(config.get("monetag_wait", 4)),
            "strict_ad": bool(config.get("strict_ad", True))
        })
    return jsonify({"show_ad": False, "is_unlocked": True})

@web.route('/api/unlock_file', methods=['POST'])
def unlock_file():
    d = request.json or {}; uid, fid, m = d['uid'], d['file_id'], d['method']
    meta = get_sync_ad_meta()
    conf = meta["conf"]
    u = sync_db["users"].find_one({"_id": uid}) or {}
    if m == "coin":
        cost = conf.get("premium_vid_coin", 50)
        if u.get("balance", 0) < cost: return jsonify({"status": "error", "msg": "❌ পর্যাপ্ত কয়েন নেই!"})
        sync_db["users"].update_one({"_id": uid}, {"$inc": {"balance": -cost}})
    else:
        is_prem_user = bool(u.get("premium_until") and u["premium_until"] > datetime.now())
        if not is_prem_user and conf.get("strict_ad", True):
            if meta["zones"] or meta["links"] or DEFAULT_ZONE_ID:
                ok, msg = verify_ad_token(d.get("ad_token"), uid)
                if not ok:
                    return jsonify({"status": "error", "msg": msg})
    rl = get_relock_seconds(conf)
    if rl < 0:
        exp = (datetime.utcnow() + timedelta(seconds=52560000)).isoformat() + "Z"
        sync_db["users"].update_one({"_id": uid}, {"$set": {f"unlocked_files.{fid}": exp}}, upsert=True)
    elif rl == 0:
        exp = datetime.utcnow().isoformat() + "Z"
        sync_db["users"].update_one({"_id": uid}, {"$unset": {f"unlocked_files.{fid}": ""}})
    else:
        exp = (datetime.utcnow() + timedelta(seconds=rl)).isoformat() + "Z"
        sync_db["users"].update_one({"_id": uid}, {"$set": {f"unlocked_files.{fid}": exp}}, upsert=True)
    return jsonify({"status": "success", "expiry": exp, "relock_sec": rl})

@web.route('/api/earn_info/<int:uid>')
def get_earn_info(uid):
    meta = get_sync_ad_meta()
    conf = meta["conf"]; u = sync_db["users"].find_one({"_id": uid}) or {}; td = datetime.now().strftime("%Y-%m-%d")
    if u.get("last_activity_date") != td:
        sync_db["users"].update_one({"_id": uid}, {"$set": {"last_activity_date": td, "spin_count": 0, "task_count": 0, "custom_tasks_done": []}}, upsert=True)
        u["spin_count"], u["task_count"], u["custom_tasks_done"] = 0, 0, []
    cts = list(sync_db["custom_tasks"].find())
    for t in cts:
        t["_id"] = str(t["_id"])
        if not t.get("task_type"):
            t["task_type"] = "zone" if t.get("zone_id") else "link"
    return jsonify({
        "spins_done": u.get("spin_count", 0),
        "spin_limit": conf.get("spin_limit", 5),
        "tasks_done": u.get("task_count", 0),
        "task_limit": conf.get("task_limit", 5),
        "task_step": max(1, int(conf.get("task_step", 1))),
        "custom_tasks": cts,
        "custom_tasks_done": u.get("custom_tasks_done", []),
        "zone_ids": meta["zones"],
        "ad_links": meta["links"],
        "wait_time": int(conf.get("task_wait_sec", 10)),
        "monetag_wait": int(conf.get("monetag_wait", 4)),
        "strict_ad": bool(conf.get("strict_ad", True))
    })

@web.route('/api/get_earn_ad/<ad_type>')
def get_earn_ad_dynamic(ad_type):
    meta = get_sync_ad_meta()
    conf = meta["conf"]
    links = meta["links"]
    zones = meta["zones"]
    return jsonify({
        "ad_link": random.choice(links) if links else None,
        "zone_id": random.choice(zones) if zones else None,
        "ad_links": links,
        "zone_ids": zones,
        "task_step": max(1, int(conf.get("task_step", 1))),
        "wait_time": int(conf.get("task_wait_sec", 10)),
        "monetag_wait": int(conf.get("monetag_wait", 4)),
        "strict_ad": bool(conf.get("strict_ad", True))
    })

@web.route('/api/verify_tg_task', methods=['POST'])
def api_verify_tg_task():
    d = request.json or {}
    uid = d.get("uid")
    tid = d.get("task_id")
    if not uid or not tid:
        return jsonify({"status": "error", "msg": "❌ তথ্য সঠিক নয়!"})
    try:
        t = sync_db["custom_tasks"].find_one({"_id": ObjectId(tid)})
    except:
        t = None
    if not t or t.get("task_type") != "tg_join":
        return jsonify({"status": "error", "msg": "❌ টাস্ক পাওয়া যায়নি!"})
    u = sync_db["users"].find_one({"_id": int(uid)}) or {}
    if tid in u.get("custom_tasks_done", []):
        return jsonify({"status": "error", "msg": "❌ আপনি এই টাস্ক আগেই সম্পন্ন করেছেন!"})
    if not BOT_TOKEN:
        return jsonify({"status": "error", "msg": "❌ বট টোকেন কনফিগার করা নেই!"})
    try:
        r = get_tg_http().get(
            f"https://api.telegram.org/bot{BOT_TOKEN}/getChatMember",
            params={"chat_id": t["chat_id"], "user_id": int(uid)},
            timeout=8
        ).json()
        if not r.get("ok"):
            return jsonify({"status": "error", "msg": "❌ ভেরিফাই করা যায়নি! বট ওই চ্যানেল/গ্রুপে Admin কিনা নিশ্চিত করুন অথবা চ্যানেলে জয়েন হয়ে আবার চেষ্টা করুন।"})
        res = r.get("result", {})
        st = res.get("status", "left")
        joined = (st in ("member", "administrator", "creator")) or (st == "restricted" and bool(res.get("is_member")))
        if not joined:
            return jsonify({"status": "error", "msg": "❌ আপনি এখনো চ্যানেল/গ্রুপে জয়েন করেননি! আগে জয়েন হয়ে তারপর Verify-এ ক্লিক করুন।"})
    except Exception as e:
        return jsonify({"status": "error", "msg": f"❌ টেলিগ্রাম চেক এরর: {e}"})
    sync_db["users"].update_one({"_id": int(uid)}, {"$inc": {"balance": t["coin"]}, "$addToSet": {"custom_tasks_done": tid}}, upsert=True)
    return jsonify({"status": "success", "msg": f"🎉 ভেরিফাই সফল! +{t['coin']} কয়েন পেয়েছেন!"})

@web.route('/api/claim_earn', methods=['POST'])
def claim_earn():
    d = request.json or {}; uid, tt = d['uid'], d['type']
    meta = get_sync_ad_meta()
    conf = meta["conf"]; u = sync_db["users"].find_one({"_id": uid}) or {}; td = datetime.now().strftime("%Y-%m-%d")
    if u.get("last_activity_date") != td:
        sync_db["users"].update_one({"_id": uid}, {"$set": {"last_activity_date": td, "spin_count": 0, "task_count": 0, "custom_tasks_done": []}}, upsert=True)
        u["spin_count"], u["task_count"], u["custom_tasks_done"] = 0, 0, []
    if conf.get("strict_ad", True):
        need_ad = bool(meta["zones"] or meta["links"] or DEFAULT_ZONE_ID)
        if tt.startswith("custom_"):
            tid = tt.split("_")[1]
            t = sync_db["custom_tasks"].find_one({"_id": ObjectId(tid)})
            if t and t.get("task_type") == "tg_join":
                return jsonify({"status": "error", "msg": "❌ টেলিগ্রাম টাস্কের জন্য Verify বাটন ব্যবহার করুন!"})
            need_ad = bool(t and (t.get("zone_id") or t.get("link")))
        if need_ad:
            ok, msg = verify_ad_token(d.get("ad_token"), uid)
            if not ok:
                return jsonify({"status": "error", "msg": msg})
    if tt == "spin":
        if u.get("spin_count", 0) >= conf.get("spin_limit", 5): return jsonify({"status": "error", "msg": "❌ স্পিন লিমিট শেষ!"})
        c = random.randint(conf.get("spin_coin_min", 10), conf.get("spin_coin_max", 50))
        sync_db["users"].update_one({"_id": uid}, {"$inc": {"balance": c, "spin_count": 1}}); return jsonify({"status": "success", "msg": f"🎉 +{c} কয়েন পেয়েছেন!"})
    if tt == "task":
        if u.get("task_count", 0) >= conf.get("task_limit", 5): return jsonify({"status": "error", "msg": "❌ টাস্ক লিমিট শেষ!"})
        c = conf.get("task_coin", 20); sync_db["users"].update_one({"_id": uid}, {"$inc": {"balance": c, "task_count": 1}}); return jsonify({"status": "success", "msg": f"🎉 +{c} কয়েন পেয়েছেন!"})
    if tt.startswith("custom_"):
        tid = tt.split("_")[1]
        if tid in u.get("custom_tasks_done", []): return jsonify({"status": "error", "msg": "❌ আগেই করেছেন!"})
        t = sync_db["custom_tasks"].find_one({"_id": ObjectId(tid)})
        if t: sync_db["users"].update_one({"_id": uid}, {"$inc": {"balance": t["coin"]}, "$push": {"custom_tasks_done": tid}}); return jsonify({"status": "success", "msg": f"🎉 +{t['coin']} কয়েন পেয়েছেন!"})
    return jsonify({"status": "error", "msg": "Invalid"})

@web.route('/api/redeem', methods=['POST'])
def redeem_coupon():
    d = request.json; uid, code = d['uid'], d['code'].strip(); c = sync_db["coupons"].find_one({"code": code})
    if not c: return jsonify({"status": "error", "msg": "❌ কোডটি সঠিক নয়!"})
    if uid in c.get("used_by", []): return jsonify({"status": "error", "msg": "❌ আপনি এটি ব্যবহার করেছেন!"})
    if len(c.get("used_by", [])) >= c.get("limit", 0): return jsonify({"status": "error", "msg": "❌ কোডের মেয়াদ শেষ!"})
    sync_db["coupons"].update_one({"code": code}, {"$push": {"used_by": uid}})
    if c.get("is_premium_code"):
        secs = c.get("duration_seconds", 86400); u = sync_db["users"].find_one({"_id": uid}) or {}
        base = u.get("premium_until") if u.get("premium_until") and u["premium_until"] > datetime.now() else datetime.now()
        sync_db["users"].update_one({"_id": uid}, {"$set": {"premium_until": base + timedelta(seconds=secs)}}, upsert=True)
        lbl = c.get("duration_label", "Premium"); send_tg_api_fallback(uid, f"🎉 {lbl} প্রিমিয়াম চালু হয়েছে!")
        return jsonify({"status": "success", "msg": f"✅ Activated {lbl} Premium!"})
    coin = random.randint(c["min"], c["max"]) if c.get("is_random") else c.get("coins", 0)
    sync_db["users"].update_one({"_id": uid}, {"$inc": {"balance": coin}}, upsert=True); send_tg_api_fallback(uid, f"🎉 +{coin} Coins")
    return jsonify({"status": "success", "msg": f"✅ Redeemed {coin} coins!"})

@web.route('/api/buy_with_coin', methods=['POST'])
def buy_with_coin():
    d = request.json; uid, pid = d['uid'], d['pkg_id']; u = sync_db["users"].find_one({"_id": uid}); p = sync_db["packages"].find_one({"_id": ObjectId(pid)})
    if not u or not p: return jsonify({"status": "error", "msg": "Invalid"})
    if u.get("balance", 0) < p["coins"]: return jsonify({"status": "error", "msg": "❌ পর্যাপ্ত কয়েন নেই!"})
    secs = {"s": 1, "m": 60, "h": 3600, "d": 86400, "y": 31536000}.get(p.get("unit", "d").lower()[0], 86400)
    sync_db["users"].update_one({"_id": uid}, {"$inc": {"balance": -p["coins"]}, "$set": {"premium_until": datetime.now() + timedelta(seconds=p["amount"] * secs)}})
    send_tg_api_fallback(uid, f"🎉 {p['coins']} কয়েন দিয়ে প্রিমিয়াম কিনেছেন!"); return jsonify({"status": "success", "msg": "✅ Premium Purchased!"})

@web.route('/api/request_movie', methods=['POST'])
def request_movie():
    d = request.json or {}
    name = (d.get("movie_name") or "").strip()
    if not name:
        return jsonify({"status": "error", "msg": "❌ মুভির নাম লিখুন!"})
    uid = int(d.get("uid") or 0)
    u_doc = sync_db["users"].find_one({"_id": uid}, {"name": 1}) if uid else {}
    full_name = (d.get("full_name") or (u_doc or {}).get("name") or f"User {uid}").strip()
    source = (d.get("source") or "MiniApp").strip()
    res = sync_db["movie_requests"].insert_one({
        "uid": uid,
        "name": full_name,
        "movie_name": name,
        "source": source,
        "status": "pending",
        "created_at": datetime.utcnow().isoformat() + "Z"
    })
    msg_html = (
        f"📥 <b>New Movie / Series Request!</b>\n\n"
        f"🎬 <b>Name:</b> {html.escape(name)}\n"
        f"👤 <b>User:</b> {html.escape(full_name)} (<code>{uid}</code>)\n"
        f"📍 <b>Source:</b> {html.escape(source)}"
    )
    rm = {"inline_keyboard": [[{"text": "✅ Added / Notify User", "callback_data": f"reqdone_{res.inserted_id}"}]]}
    sent = send_tg_api_fallback(ADMIN_ID, msg_html, reply_markup=rm, parse_html=True)
    if not sent:
        return jsonify({"status": "error", "msg": "⚠️ অ্যাডমিনের সাথে সংযোগে সমস্যা হয়েছে, আবার চেষ্টা করুন!"})
    return jsonify({"status": "success", "msg": "✅ আপনার রিকোয়েস্ট অ্যাডমিনের কাছে পাঠানো হয়েছে!"})

@web.route('/api/search_history', methods=['GET', 'POST'])
def api_search_history():
    if request.method == 'GET':
        uid = int(request.args.get("uid") or 0)
        if not uid: return jsonify({"history": []})
        u = sync_db["users"].find_one({"_id": uid}, {"search_history": 1}) or {}
        return jsonify({"history": u.get("search_history", [])})
    d = request.json or {}
    uid = int(d.get("uid") or 0)
    act = d.get("action", "add")
    q = (d.get("query") or "").strip()[:80]
    if not uid: return jsonify({"status": "error", "history": []})
    u = sync_db["users"].find_one({"_id": uid}, {"search_history": 1}) or {}
    hist = [str(x) for x in u.get("search_history", []) if str(x).strip()]
    if act == "clear":
        hist = []
    elif act == "delete" and q:
        hist = [x for x in hist if x.lower() != q.lower()]
    elif act == "add" and q:
        hist = [q] + [x for x in hist if x.lower() != q.lower()]
        hist = hist[:25]
    sync_db["users"].update_one({"_id": uid}, {"$set": {"search_history": hist}}, upsert=True)
    return jsonify({"status": "success", "history": hist})

def record_daily_unique_view_sync(fid, uid):
    if not fid or not uid:
        return False, None
    try:
        today = datetime.now().strftime("%Y-%m-%d")
        u = sync_db["users"].find_one({"_id": int(uid)}, {"daily_viewed": 1}) or {}
        dv = u.get("daily_viewed", {})
        today_list = dv.get(today, [])
        if fid in today_list:
            return False, None
        sync_db["users"].update_one({"_id": int(uid)}, {"$set": {"daily_viewed": {today: today_list + [fid]}}}, upsert=True)
        for dbx in get_extra_dbs_sync():
            res = dbx["files"].update_one({"_id": fid}, {"$inc": {"views": 1}})
            if res.matched_count > 0:
                doc = dbx["files"].find_one({"_id": fid}, {"views": 1}) or {}
                new_v = int(doc.get("views", 1))
                if HOME_DATA_CACHE["data"] and HOME_DATA_CACHE["data"].get("files"):
                    for it in HOME_DATA_CACHE["data"]["files"]:
                        if it.get("_id") == fid:
                            it["views"] = new_v
                            break
                return True, new_v
    except:
        pass
    return False, None

@web.route('/api/action', methods=['POST'])
def handle_actions():
    d = request.json or {}
    act, uid, fid = d.get('action'), d.get('uid'), d.get('file_id')
    if act == "history":
        sync_db["users"].update_one({"_id": uid}, {"$addToSet": {"history": fid}}, upsert=True)
        _, new_v = record_daily_unique_view_sync(fid, uid)
        return jsonify({"status": "success", "views": new_v})
    elif act == "clear_history":
        sync_db["users"].update_one({"_id": uid}, {"$set": {"history": []}}, upsert=True)
        return jsonify({"status": "success"})
    elif act == "favorite":
        u = sync_db["users"].find_one({"_id": uid}) or {}
        if fid in u.get("favorites", []):
            sync_db["users"].update_one({"_id": uid}, {"$pull": {"favorites": fid}})
            return jsonify({"status": "success", "saved": False})
        sync_db["users"].update_one({"_id": uid}, {"$addToSet": {"favorites": fid}}, upsert=True)
        return jsonify({"status": "success", "saved": True})
    elif act == "like":
        for dbx in get_extra_dbs_sync():
            if dbx["files"].update_one({"_id": fid}, {"$addToSet": {"likes": uid}}).modified_count > 0:
                if HOME_DATA_CACHE["data"] and HOME_DATA_CACHE["data"].get("files"):
                    for it in HOME_DATA_CACHE["data"]["files"]:
                        if it.get("_id") == fid:
                            if uid not in it.setdefault("likes", []): it["likes"].append(uid)
                            break
                break
    elif act == "rate":
        st = max(1, min(5, int(d.get("stars", 5))))
        for dbx in get_extra_dbs_sync():
            doc = dbx["files"].find_one({"_id": fid})
            if doc:
                rs = [r for r in doc.get("ratings", []) if r.get("uid") != uid] + [{"uid": uid, "stars": st}]
                dbx["files"].update_one({"_id": fid}, {"$set": {"ratings": rs}})
                if HOME_DATA_CACHE["data"] and HOME_DATA_CACHE["data"].get("files"):
                    for it in HOME_DATA_CACHE["data"]["files"]:
                        if it.get("_id") == fid:
                            it["ratings"] = rs
                            break
                return jsonify({"status": "success"})
    elif act == "comment":
        txt = (d.get("text") or "").strip()[:500]
        if not txt:
            return jsonify({"status": "error", "msg": "Empty comment"})
        u_doc = sync_db["users"].find_one({"_id": uid}, {"name": 1, "photo_url": 1}) if uid else {}
        full_name = (d.get("full_name") or (u_doc or {}).get("name") or f"User {uid}").strip()
        photo_url = (d.get("photo_url") or (u_doc or {}).get("photo_url") or "").strip()
        if uid:
            upd = {"name": full_name}
            if photo_url: upd["photo_url"] = photo_url
            sync_db["users"].update_one({"_id": uid}, {"$set": upd}, upsert=True)
        cmt = {
            "uid": uid,
            "full_name": full_name,
            "photo_url": photo_url or f"/api/avatar/{uid}?n={quote(full_name[:12])}",
            "text": txt,
            "time": datetime.now().strftime("%Y-%m-%d %H:%M")
        }
        for dbx in get_extra_dbs_sync():
            if dbx["files"].update_one({"_id": fid}, {"$push": {"comments": cmt}}).modified_count > 0:
                if HOME_DATA_CACHE["data"] and HOME_DATA_CACHE["data"].get("files"):
                    for it in HOME_DATA_CACHE["data"]["files"]:
                        if it.get("_id") == fid:
                            it.setdefault("comments", []).append(cmt)
                            break
                break
        return jsonify({"status": "success", "comment": cmt})
    return jsonify({"status": "success"})

def build_user_state_dict(user_id):
    u = sync_db["users"].find_one({"_id": user_id}); is_p, exp = False, None
    if u and u.get("premium_until") and u["premium_until"] > datetime.now(): is_p, exp = True, get_expiry_str(u["premium_until"])
    return {
        "balance": u.get("balance", 0) if u else 0,
        "is_premium": is_p,
        "expiry": exp,
        "history": u.get("history", []) if u else [],
        "favorites": u.get("favorites", []) if u else [],
        "search_history": u.get("search_history", []) if u else [],
        "unlocked_files": u.get("unlocked_files", {}) if u else {}
    }

@web.route('/api/user/<int:user_id>', methods=['GET', 'POST'])
def get_user(user_id):
    if request.method == 'POST':
        d = request.json or {}
        upd = {}
        if d.get("full_name"): upd["name"] = str(d["full_name"]).strip()
        if d.get("photo_url"): upd["photo_url"] = str(d["photo_url"]).strip()
        if upd:
            sync_db["users"].update_one({"_id": user_id}, {"$set": upd}, upsert=True)
    return jsonify(build_user_state_dict(user_id))

@web.route('/api/file/<file_id>')
def api_file_details(file_id):
    for dbx in get_extra_dbs_sync():
        doc = dbx["files"].find_one({"_id": file_id}, {"branded_covers": 0, "non_video_fids": 0, "file_id": 0, "tg_thumb_id": 0})
        if doc:
            return jsonify({
                "status": "success",
                "likes": doc.get("likes", []),
                "views": doc.get("views", 0),
                "ratings": doc.get("ratings", []),
                "comments": doc.get("comments", [])
            })
    return jsonify({"status": "error"})

@web.route('/api/catalog')
def api_catalog():
    p = _fetch_home_payload()
    tp = request.args.get("type", "all").strip().lower()
    yr = request.args.get("year", "All").strip()
    years_set = set()
    items = []
    for f in p["files"]:
        if is_doc_adult(f):
            continue
        if tp == "movie" and f.get("type") == "series": continue
        if tp == "series" and f.get("type") != "series": continue
        y_int = extract_year_int(f)
        y_str = str(y_int) if y_int > 0 else "Other"
        years_set.add(y_str)
        if yr != "All" and y_str != yr:
            continue
        items.append({
            "_id": f["_id"],
            "title": f.get("title", ""),
            "name": f.get("name") or f.get("title", ""),
            "year": y_str,
            "type": f.get("type", "movie"),
            "languages": get_doc_all_languages(f)
        })
    sorted_years = sorted([y for y in years_set if y.isdigit()], key=lambda x: int(x), reverse=True)
    if "Other" in years_set: sorted_years.append("Other")
    return jsonify({"years": sorted_years, "items": items})

@web.route('/api/home_data')
def api_home_data():
    p = _fetch_home_payload()
    uid_arg = request.args.get("uid", "")
    u_state = None
    if uid_arg.isdigit():
        try: u_state = build_user_state_dict(int(uid_arg))
        except: pass
    resp = jsonify({"files": p["files"], "user": u_state, "ad_browser": p["config"].get("ad_browser", "inapp")})
    resp.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
    return resp
    # ==========================================
# 11. HTML MINI APP UI & SERVER RUNNER
# ==========================================
HTML_TEMPLATE = r"""<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1,user-scalable=no">
<title>{{ site_name }}</title>
<script src="https://telegram.org/js/telegram-web-app.js"></script>
<script>try{if(window.Telegram&&Telegram.WebApp){Telegram.WebApp.ready();Telegram.WebApp.expand();}}catch(e){}</script>
<style>
*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}
html,body{background:#0b0d17;margin:0;min-height:100vh}
body{color:#111;font-family:'Hind Siliguri',system-ui,-apple-system,sans-serif;padding-bottom:94px}
body.ready{background:#f4f5f7}
#app-splash{position:fixed;inset:0;z-index:999999;background:radial-gradient(circle at top,#1f1638,#0b0d17 70%);display:flex;flex-direction:column;align-items:center;justify-content:center;color:#fff;transition:opacity .25s ease}
#app-splash.hide{opacity:0;pointer-events:none}
.spl-ring{width:96px;height:96px;border-radius:26px;padding:3px;background:linear-gradient(135deg,#ff4d4d,#7c3aed,#06b6d4);box-shadow:0 12px 35px rgba(124,58,237,.45);animation:floatLogo 1.8s ease-in-out infinite;margin-bottom:14px}
.spl-ring img{width:100%;height:100%;border-radius:23px;object-fit:cover;display:block;background:#141624}
.spl-title{font-size:21px;font-weight:700;letter-spacing:.3px;margin-bottom:12px}
.spl-bar{width:170px;height:4px;background:rgba(255,255,255,.14);border-radius:10px;overflow:hidden}
.spl-bar-fill{width:45%;height:100%;background:linear-gradient(90deg,#ff4d4d,#7c3aed,#06b6d4);border-radius:10px;animation:splMove 1.1s ease-in-out infinite}
@keyframes splMove{0%{transform:translateX(-110%)}100%{transform:translateX(260%)}}
@keyframes btnShine{0%{left:-120%}100%{left:150%}}
@keyframes gradFlow{0%{background-position:0% 50%}50%{background-position:100% 50%}100%{background-position:0% 50%}}
@keyframes fadeInSlide{from{opacity:0;transform:translateY(10px)}to{opacity:1;transform:translateY(0)}}
@keyframes popIn{from{opacity:0;transform:scale(.9)}to{opacity:1;transform:scale(1)}}
@keyframes pulseGlow{0%,100%{box-shadow:0 0 0 0 rgba(108,92,231,.4),0 0 10px rgba(236,72,153,.24)}50%{box-shadow:0 0 0 6px rgba(108,92,231,0),0 0 14px rgba(6,182,212,.38)}}
@keyframes detPosterNeon{0%{box-shadow:0 0 20px rgba(124,58,237,.55),0 0 34px rgba(236,72,153,.3)}50%{box-shadow:0 0 24px rgba(6,182,212,.68),0 0 38px rgba(124,58,237,.4)}100%{box-shadow:0 0 20px rgba(124,58,237,.55),0 0 34px rgba(236,72,153,.3)}}
@keyframes neonBtnGlow{0%,100%{box-shadow:0 4px 12px rgba(108,92,231,.42)}50%{box-shadow:0 4px 16px rgba(6,182,212,.5)}}
@keyframes neonTextGlow{0%,100%{text-shadow:0 0 8px rgba(124,58,237,.24)}50%{text-shadow:0 0 12px rgba(6,182,212,.4)}}
@keyframes floatLogo{0%,100%{transform:translateY(0) scale(1)}50%{transform:translateY(-4px) scale(1.03)}}
@keyframes spinRing{from{transform:rotate(0deg)}to{transform:rotate(360deg)}}
@keyframes dotBlink{0%,100%{opacity:1;transform:scale(1)}50%{opacity:.35;transform:scale(.75)}}
@keyframes navPop{0%{transform:translateY(0) scale(1)}50%{transform:translateY(-4px) scale(1.16)}100%{transform:translateY(-1px) scale(1.05)}}
@keyframes rippleAnim{to{transform:scale(4);opacity:0}}

.anim-btn,button,.cat-pill,.lang-pill,.watch-pill,.q-btn,.s-tab,.btn-p,.unlock-opt,.p-like,.p-dl,.p-save,.tut-btn,.back-btn,.shr-c,.tut-lang-pill,.lang-big-btn,.tut-tg-btn,.ui-lang-b{
  transition:transform .16s cubic-bezier(.34,1.56,.64,1),box-shadow .2s ease,background .2s ease;
  position:relative;overflow:hidden;
}
button:active,.cat-pill:active,.lang-pill:active,.nav-i:active,.watch-pill:active,.q-btn:active,.s-tab:active,.btn-p:active,.unlock-opt:active,.p-like:active,.p-dl:active,.p-save:active,.tut-btn:active,.tut-lang-pill:active,.lang-big-btn:active,.tut-tg-btn:active{
  transform:scale(.93)!important;
}
.btn-p,.q-btn,.p-dl,.unlock-opt,.watch-pill,.tut-btn,.tut-tg-btn{animation:gradFlow 3.5s ease infinite,neonBtnGlow 3s ease-in-out infinite}
.ripple-fx{position:absolute;border-radius:50%;background:rgba(255,255,255,.45);transform:scale(0);animation:rippleAnim .45s linear;pointer-events:none}

.top-header{position:sticky;top:0;z-index:90;background:#fff;padding:8px 12px;display:flex;justify-content:space-between;align-items:center;gap:6px;box-shadow:0 2px 12px rgba(124,58,237,.12)}
.brand{display:flex;align-items:center;gap:6px;font-size:17px;font-weight:700;min-width:0}
.hdr-logo{width:28px;height:28px;border-radius:8px;object-fit:cover;box-shadow:0 2px 8px rgba(124,58,237,.3);flex-shrink:0}
.brand-badge{background:linear-gradient(90deg,#d90429,#ef233c,#ff4d6d);background-size:200% 200%;color:#fff;font-size:11px;padding:2px 7px;border-radius:6px}
.hdr-r{display:flex;align-items:center;gap:6px;flex-shrink:0}
.ui-lang-sw{display:flex;background:#f1f5f9;border-radius:14px;padding:2px;border:1px solid #e2e8f0}
.ui-lang-b{border:none;background:transparent;color:#475569;font-size:10.5px;font-weight:700;padding:3px 6px;border-radius:11px;cursor:pointer;white-space:nowrap}
.ui-lang-b.active{background:linear-gradient(90deg,#4f46e5,#7c3aed);color:#fff;box-shadow:0 2px 6px rgba(79,70,229,.35)}
.coin-pill{background:#fff3cd;color:#856404;border:1px solid #ffeeba;padding:3px 8px;border-radius:14px;font-size:11.5px;font-weight:700;white-space:nowrap}
.r-search{width:34px;height:34px;border-radius:50%;position:relative;display:flex;align-items:center;justify-content:center;cursor:pointer;flex-shrink:0}
.r-search::before,.float-search::before{content:"";position:absolute;inset:0;border-radius:50%;background:conic-gradient(#ff4d4d,#ffb703,#00d4ff,#6c5ce7,#ff4d4d);animation:spinRing 4s linear infinite}
.r-search-in{position:relative;z-index:2;width:28px;height:28px;background:#fff;border-radius:50%;display:flex;align-items:center;justify-content:center;font-size:13px}
.float-search{position:fixed;bottom:82px;right:14px;z-index:95;width:46px;height:46px;border-radius:50%;display:flex;align-items:center;justify-content:center;box-shadow:0 6px 20px rgba(124,58,237,.35);cursor:pointer}
.float-search .r-search-in{width:38px;height:38px;font-size:16px}

.live-bar{background:linear-gradient(90deg,#4b39ef,#7c3aed,#ec4899);background-size:200% 200%;animation:gradFlow 6s ease infinite;color:#fff;display:flex;align-items:center;height:32px;overflow:hidden}
.live-pill{display:flex;align-items:center;gap:5px;padding:0 10px;font-size:11px;font-weight:700;background:rgba(0,0,0,.25);height:100%;white-space:nowrap}
.live-dot{width:8px;height:8px;background:#ff3b30;border-radius:50%;animation:dotBlink 1s infinite}.marquee-wrap{flex:1;overflow:hidden;white-space:nowrap}
.marquee-txt{display:inline-block;padding-left:100%;font-size:12px;animation:scr 18s linear infinite}@keyframes scr{0%{transform:translateX(0)}100%{transform:translateX(-100%)}}

/* === YOUTUBE STYLE SEARCH BAR WITH CROSS BUTTON === */
.search-box-wrap{display:none;padding:10px 14px;background:#fff;border-bottom:1.5px solid #e2e8f0;position:sticky;top:50px;z-index:88}.search-box-wrap.open{display:block;animation:fadeInSlide .2s ease}
.s-inp-row{display:flex;gap:6px;align-items:center}
.s-inp-wrap{position:relative;flex:1;min-width:0}
.s-input{width:100%;padding:10px 14px;border-radius:12px;border:1.5px solid #cbd5e1;background:#f8fafc;font-size:14px;outline:none;color:#111}
.s-input:focus{border-color:#6366f1;background:#fff}
.s-clr-x{position:absolute;right:8px;top:50%;transform:translateY(-50%);width:24px;height:24px;border-radius:50%;background:#e2e8f0;color:#1e293b;border:none;font-size:13px;font-weight:800;display:none;align-items:center;justify-content:center;cursor:pointer;padding:0;line-height:1}
.s-close-btn{background:#f1f5f9;color:#475569;border:1px solid #cbd5e1;border-radius:12px;padding:10px 11px;font-size:12px;font-weight:700;cursor:pointer;flex-shrink:0}
.sh-wrap{margin-top:10px;display:none}
.sh-hdr{display:flex;justify-content:space-between;align-items:center;font-size:12px;color:#64748b;font-weight:700;margin-bottom:6px}
.sh-clr{background:#fee2e2;color:#dc2626;border:none;border-radius:10px;padding:3px 10px;font-size:11px;font-weight:700;cursor:pointer}
.sh-list{display:flex;flex-direction:column;gap:4px}
.sh-row{display:flex;align-items:center;justify-content:space-between;gap:10px;padding:9px 10px;border-radius:12px;background:#f8fafc;border:1px solid #e2e8f0;cursor:pointer}
.sh-row:active{background:#eef2ff}
.sh-row-l{display:flex;align-items:center;gap:10px;min-width:0;flex:1;font-size:13.5px;font-weight:600;color:#1e293b}
.sh-row-txt{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.sh-del{background:#e2e8f0;color:#334155;border:none;width:24px;height:24px;border-radius:50%;font-size:11px;font-weight:700;display:inline-flex;align-items:center;justify-content:center;cursor:pointer;padding:0;flex-shrink:0}
body.yt-search-idle #cat-pills,body.yt-search-idle #lang-pills,body.yt-search-idle .catalog-bar,body.yt-search-idle #pinned-section,body.yt-search-idle #feed-list{display:none!important}
.yt-empty-hint{text-align:center;color:#64748b;font-size:12.5px;padding:18px 8px}

.cat-scroll{display:flex;flex-wrap:nowrap;gap:8px;overflow-x:auto;overflow-y:hidden;-webkit-overflow-scrolling:touch;touch-action:pan-x;padding:8px 14px 4px 14px;scrollbar-width:none}
.cat-scroll::-webkit-scrollbar{display:none}
.cat-pill{flex:0 0 auto;width:max-content;background:#fff;color:#333;padding:6px 14px;border-radius:20px;font-size:12.5px;font-weight:600;white-space:nowrap;cursor:pointer;box-shadow:0 2px 6px rgba(124,58,237,.08);border:1px solid #e2e8f0}
.cat-pill.active{background:linear-gradient(90deg,#ff512f,#dd2476,#ff512f);background-size:200% 200%;color:#fff;border-color:transparent}
.cat-pill.adult{background:linear-gradient(90deg,#5e0b2b,#9d174d);color:#fff;border-color:transparent}
.lang-pill{flex:0 0 auto;width:max-content;background:#eef2ff;color:#4338ca;padding:5px 12px;border-radius:14px;font-size:11.5px;font-weight:600;white-space:nowrap;cursor:pointer}
.lang-pill.active{background:linear-gradient(90deg,#4338ca,#6366f1,#ec4899);color:#fff}

.catalog-bar{padding:4px 14px 4px 14px;display:flex;gap:8px;align-items:center}
.catalog-open-btn{flex:1;background:linear-gradient(90deg,#0f172a,#312e81,#4f46e5);color:#fff;border:none;border-radius:14px;padding:9px 14px;font-size:12.5px;font-weight:700;cursor:pointer;display:flex;align-items:center;justify-content:space-between;box-shadow:0 4px 12px rgba(49,46,129,.25)}

.page{display:none}.page.active{display:block;animation:fadeInSlide .22s ease}
.sec-head{padding:10px 14px 6px 14px;font-size:15px;font-weight:700;display:flex;justify-content:space-between;align-items:center}
.pin-scroll{display:flex;flex-wrap:nowrap;gap:10px;overflow-x:auto;-webkit-overflow-scrolling:touch;touch-action:pan-x;padding:4px 14px 12px 14px;scrollbar-width:none}.pin-scroll::-webkit-scrollbar{display:none}
.pin-card{flex:0 0 auto;min-width:166px;max-width:166px;cursor:pointer}.pin-card:active{transform:scale(.95)}
.pin-img-w{position:relative;width:100%;aspect-ratio:16/9;border-radius:12px;overflow:hidden;background:#141624;box-shadow:0 4px 14px rgba(124,58,237,.22)}.pin-img-w img{width:100%;height:100%;object-fit:cover;display:block}
.pin-tag{position:absolute;top:6px;left:6px;z-index:4;background:linear-gradient(90deg,#ff512f,#dd2476);color:#fff;font-size:10px;font-weight:700;padding:2px 8px;border-radius:10px}
.pin-views{position:absolute;bottom:6px;right:6px;z-index:4;background:rgba(0,0,0,.78);color:#fff;font-size:10px;font-weight:700;padding:2px 7px;border-radius:8px}
.pin-t{font-size:12.5px;font-weight:600;margin-top:5px;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden}

.feed-wrap{padding:4px 14px}.feed-card{background:#fff;border-radius:16px;margin-bottom:14px;overflow:hidden;border:1.5px solid rgba(124,58,237,.28);box-shadow:0 4px 14px rgba(124,58,237,.12);cursor:pointer;content-visibility:auto;contain-intrinsic-size:260px}
.feed-card:active{transform:scale(.97)}
.feed-img-w{position:relative;width:100%;aspect-ratio:16/9;background:#141624;overflow:hidden}.feed-img-w img{width:100%;height:100%;object-fit:cover;display:block;transition:filter .3s ease}
.b-new{position:absolute;top:10px;left:10px;z-index:4;background:linear-gradient(90deg,#2979ff,#00b0ff);color:#fff;font-size:11px;font-weight:700;padding:3px 9px;border-radius:8px}.b-type{position:absolute;top:10px;right:10px;z-index:4;background:rgba(0,0,0,.78);color:#fff;font-size:10.5px;padding:3px 8px;border-radius:8px;border:1px solid rgba(255,255,255,.18)}
.feed-body{padding:10px 12px 12px 12px}.feed-title{font-size:15px;font-weight:700;margin-bottom:3px}.feed-meta{font-size:12px;color:#64748b;display:flex;justify-content:space-between;gap:8px}
.car-wrap{display:flex;flex-wrap:nowrap;gap:12px;overflow-x:auto;-webkit-overflow-scrolling:touch;padding:4px 0 12px 0;scrollbar-width:none}.car-wrap::-webkit-scrollbar{display:none}
.p-slide{flex:0 0 auto;min-width:78%;background:#fff;border-radius:16px;overflow:hidden;box-shadow:0 4px 14px rgba(124,58,237,.14);border:1.5px solid rgba(124,58,237,.3)}.p-slide img{width:100%;aspect-ratio:16/9;object-fit:cover;display:block}.p-slide-b{padding:10px 12px}
.watch-pill{background:linear-gradient(90deg,#e63946,#d90429,#ff4d6d);background-size:200% 200%;color:#fff;border:none;padding:7px 17px;border-radius:20px;font-size:12.5px;font-weight:700;cursor:pointer}

.brand-mark{
  position:absolute;bottom:8px;left:8px;z-index:6;
  display:inline-flex;align-items:center;gap:5px;
  padding:3px 10px;border-radius:10px;
  background:rgba(10,12,24,0.82);backdrop-filter:blur(6px);
  border:1px solid rgba(255,215,0,0.72);
  color:#fff;font-size:10.5px;font-weight:800;letter-spacing:0.4px;
  box-shadow:0 2px 12px rgba(0,0,0,0.5);pointer-events:none;
}
.brand-mark::before{content:"";width:6px;height:6px;border-radius:50%;background:linear-gradient(135deg,#ff4d4d,#ffb703);box-shadow:0 0 8px #ffb703}
.adult-blur{filter:blur(22px) brightness(0.72)!important;transform:scale(1.08)!important}
.blur-ov{position:absolute;inset:0;z-index:5;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:5px;background:rgba(15,10,25,0.38);color:#fff;text-align:center;padding:10px;cursor:pointer}
.blur-ov span{background:linear-gradient(90deg,#be123c,#9333ea);padding:6px 14px;border-radius:20px;font-size:12px;font-weight:700;border:1px solid rgba(255,255,255,.35)}

.cat-box-list{padding:8px 14px;display:flex;flex-direction:column;gap:9px}
.cat-item-box{background:#fff;border-radius:14px;padding:12px 14px;border:1.5px solid rgba(99,102,241,.25);box-shadow:0 2px 10px rgba(79,70,229,.08);display:flex;justify-content:space-between;align-items:center;gap:10px;cursor:pointer;content-visibility:auto;contain-intrinsic-size:66px}
.cat-item-box:active{transform:scale(.97)}
.cat-item-title{font-size:14.5px;font-weight:700;color:#0f172a;margin-bottom:4px}
.cat-item-meta{display:flex;flex-wrap:wrap;gap:6px;align-items:center;font-size:11.5px}
.cat-yr-b{background:#eef2ff;color:#4338ca;padding:2px 8px;border-radius:8px;font-weight:700}
.cat-tp-b{background:#f1f5f9;color:#334155;padding:2px 8px;border-radius:8px;font-weight:700}
.cat-ln-b{background:#ecfdf5;color:#047857;padding:2px 8px;border-radius:8px;font-weight:700}
.notfound-card{background:#fff;border-radius:18px;padding:20px 16px;text-align:center;border:1.5px solid #e2e8f0;box-shadow:0 4px 16px rgba(0,0,0,.06);margin:10px 0}

/* === DETAILS PAGE + 2-COLUMN BUTTONS + SEASON & EPISODE BOXES + DISCLAIMER === */
.det-hdr{background:linear-gradient(90deg,#ffffff,#f5f3ff,#ffffff);padding:12px 14px;display:flex;align-items:center;gap:12px;border-bottom:1.5px solid rgba(124,58,237,.28);box-shadow:0 4px 18px rgba(124,58,237,.18);position:sticky;top:0;z-index:95}
.det-hdr b{background:linear-gradient(90deg,#4f46e5,#9333ea,#ec4899);-webkit-background-clip:text;-webkit-text-fill-color:transparent;animation:neonTextGlow 3s ease-in-out infinite}
.back-btn{width:36px;height:36px;border-radius:50%;background:linear-gradient(135deg,#eef2ff,#e0e7ff);color:#4f46e5;border:1.5px solid rgba(99,102,241,.45);font-size:18px;font-weight:700;cursor:pointer;box-shadow:0 0 12px rgba(99,102,241,.35)}
.det-img-w{position:relative;width:calc(100% - 20px);margin:10px auto 4px auto;border-radius:18px;aspect-ratio:16/9;max-height:260px;background:#141624;overflow:hidden;border:2px solid transparent;background-image:linear-gradient(#141624,#141624),linear-gradient(120deg,#7c3aed,#ec4899,#06b6d4,#7c3aed);background-origin:border-box;background-clip:content-box,border-box;background-size:200% 200%;animation:gradFlow 4s ease infinite,detPosterNeon 3.5s ease-in-out infinite}
.det-img-w img{width:100%;height:100%;object-fit:cover;display:block;transition:filter .35s ease,transform .35s ease}
.hd-b{position:absolute;top:12px;left:12px;z-index:4;background:linear-gradient(90deg,#ffb703,#fb8500);color:#000;font-weight:800;font-size:11px;padding:3px 10px;border-radius:8px;box-shadow:0 0 14px rgba(255,183,3,.75)}
.det-body{background:#fff;padding:14px 16px;margin-top:8px;border-top:1px solid rgba(124,58,237,.15);box-shadow:0 -4px 20px rgba(124,58,237,.08)}
.det-title{font-size:20px;font-weight:800;margin:0 0 10px 0;background:linear-gradient(90deg,#1e1b4b,#6d28d9,#be185d);-webkit-background-clip:text;-webkit-text-fill-color:transparent;animation:neonTextGlow 3.2s ease-in-out infinite}
.d-tags{display:flex;flex-wrap:wrap;gap:6px;margin-bottom:12px}
.d-tag{background:linear-gradient(135deg,#eef2ff,#fdf2f8);color:#4338ca;border:1px solid rgba(124,58,237,.3);padding:4px 11px;border-radius:12px;font-size:11.5px;font-weight:700;box-shadow:0 2px 10px rgba(124,58,237,.18)}
.stats-r{display:flex;justify-content:space-around;align-items:center;padding:11px 6px;border-radius:16px;background:linear-gradient(180deg,#faf5ff,#ffffff);border:1.5px solid rgba(124,58,237,.25);box-shadow:0 4px 16px rgba(124,58,237,.14);margin-bottom:12px}
.stat-i{text-align:center;font-size:12px;color:#64748b;font-weight:600}.stat-i b{display:block;font-size:16px;color:#4f46e5}
.shr-c{width:42px;height:42px;border-radius:50%;background:linear-gradient(135deg,#eef2ff,#e0e7ff);color:#4f46e5;border:1.5px solid #818cf8;font-size:17px;cursor:pointer;animation:pulseGlow 2.4s infinite}
.tip-ban{background:linear-gradient(90deg,#fffbeb,#fef3c7,#fffbeb);border:1.5px solid #f59e0b;color:#92400e;padding:10px 12px;border-radius:12px;font-size:13px;font-weight:700;text-align:center;margin-bottom:12px}
.tut-btn{display:block;margin:0 auto 12px auto;background:linear-gradient(90deg,#2563eb,#7c3aed,#ec4899);background-size:200% 200%;color:#fff;border:1.5px solid rgba(255,255,255,.35);padding:10px 22px;border-radius:24px;font-size:13.5px;font-weight:700;cursor:pointer}
.tut-box{display:none;margin:0 auto 14px auto;background:#0f172a;border-radius:14px;overflow:hidden;box-shadow:0 0 24px rgba(79,70,229,.45);position:relative;border:2px solid #6366f1}
.tut-lang-row{display:flex;gap:6px;overflow-x:auto;padding:8px 10px;background:#1e293b;scrollbar-width:none}.tut-lang-row::-webkit-scrollbar{display:none}
.tut-lang-pill{flex:0 0 auto;background:#334155;color:#e2e8f0;border:1px solid #475569;padding:5px 12px;border-radius:16px;font-size:12px;font-weight:700;cursor:pointer;white-space:nowrap}
.tut-lang-pill.active{background:linear-gradient(90deg,#06b6d4,#6366f1);color:#fff;border-color:transparent}
.tut-box video{width:100%;max-height:250px;display:block;background:#000}
.tut-status{color:#e2e8f0;font-size:12px;text-align:center;padding:6px;background:rgba(15,23,42,.9)}
.tut-tg-btn{width:100%;border:none;background:linear-gradient(90deg,#0ea5e9,#2563eb,#7c3aed);background-size:200% 200%;color:#fff;padding:11px;font-size:13px;font-weight:700;cursor:pointer}

.act-r{display:flex;gap:10px;margin-bottom:14px}
.p-like{flex:1;background:linear-gradient(135deg,#fff1f2,#ffe4e6);border:1.5px solid #fb7185;color:#e11d48;padding:11px;border-radius:25px;font-weight:700;cursor:pointer}
.p-dl{flex:1.25;background:linear-gradient(90deg,#4f46e5,#7c3aed,#06b6d4);background-size:200% 200%;border:1.5px solid rgba(255,255,255,.35);color:#fff;padding:11px;border-radius:25px;font-weight:700;cursor:pointer}
.p-save{flex:1;background:linear-gradient(135deg,#fffbeb,#fef3c7);border:1.5px solid #fbbf24;color:#d97706;padding:11px;border-radius:25px;font-weight:700;cursor:pointer}
.sel-box{background:linear-gradient(180deg,#f8fafc,#f5f3ff);border:1.5px solid rgba(124,58,237,.35);border-radius:16px;padding:14px;margin-bottom:14px}
.q-grid{display:grid;grid-template-columns:repeat(2,1fr);gap:8px;margin-top:8px}
.q-btn{width:100%;background:linear-gradient(90deg,#4f46e5,#7c3aed,#ec4899);background-size:200% 200%;color:#fff;border:1px solid rgba(255,255,255,.3);padding:10px 8px;border-radius:12px;font-size:12.5px;font-weight:700;cursor:pointer;display:flex;align-items:center;justify-content:center;text-align:center}
.lang-sel-grid{display:grid;grid-template-columns:repeat(2,1fr);gap:10px;margin:8px 0 12px 0}
.lang-sel-grid.one{grid-template-columns:1fr}
.lang-big-btn{background:#fff;border:2px solid #a5b4fc;color:#1e293b;padding:13px 12px;border-radius:14px;font-size:14.5px;font-weight:700;cursor:pointer;display:flex;align-items:center;justify-content:center;gap:7px}
.lang-big-btn.active{background:linear-gradient(90deg,#4f46e5,#7c3aed,#ec4899);background-size:200% 200%;color:#fff;border-color:transparent}
.season-box{background:#fff;border:1.5px solid rgba(99,102,241,.35);border-radius:14px;padding:10px;margin-bottom:10px;box-shadow:0 2px 10px rgba(79,70,229,.08)}
.season-grid{display:grid;grid-template-columns:repeat(2,1fr);gap:8px}
.s-tab{width:100%;background:#f8fafc;border:1.5px solid #a5b4fc;color:#334155;padding:9px 10px;border-radius:11px;font-size:12.5px;font-weight:700;cursor:pointer;text-align:center}.s-tab.active{background:linear-gradient(90deg,#111827,#4f46e5,#7c3aed);color:#fff;border-color:#6366f1}
.ep-card{background:#fff;border:1.5px solid rgba(124,58,237,.32);border-radius:14px;padding:12px;margin-top:10px;box-shadow:0 3px 12px rgba(124,58,237,.08)}
.ep-hdr{display:flex;justify-content:space-between;align-items:center;font-size:13.5px;font-weight:700;color:#1e1b4b;padding-bottom:6px;border-bottom:1px dashed #e2e8f0}
.disc-box{background:#f8fafc;border:1px solid #cbd5e1;border-left:4px solid #f59e0b;color:#475569;border-radius:12px;padding:10px 12px;font-size:11.5px;line-height:1.5;margin-bottom:14px}
.rate-c{background:linear-gradient(90deg,#fffbeb,#fef3c7);border:1.5px solid #fbbf24;border-radius:14px;padding:11px 14px;display:flex;justify-content:space-between;align-items:center;margin-bottom:14px;font-size:13px;font-weight:700}.star-b{font-size:22px;color:#cbd5e1;background:none;border:none;cursor:pointer;padding:0 2px}.star-b.lit{color:#f59e0b}
.cmt-sec{background:#fff;margin-top:10px;padding:14px 16px 80px 16px;border-top:1.5px solid rgba(124,58,237,.18)}.cmt-sec h4{color:#4f46e5}
.cmt-row{display:flex;gap:10px;align-items:flex-start;padding:10px 0;border-bottom:1px solid #f1f5f9}
.cmt-av{width:30px;height:30px;border-radius:50%;object-fit:cover;border:1.5px solid #c7d2fe;flex-shrink:0;background:#eef2ff}
.cmt-uid{display:inline-block;background:#eef2ff;color:#4f46e5;font-size:10px;font-weight:700;padding:1px 6px;border-radius:8px;margin-left:4px}
.cmt-bar{position:fixed;bottom:0;left:0;width:100%;background:#fff;padding:10px 14px;border-top:1.5px solid rgba(124,58,237,.28);display:none;gap:10px;z-index:120}.cmt-bar input{flex:1;background:#f1f5f9;border:1.5px solid #cbd5e1;border-radius:22px;padding:10px 16px;outline:none;font-size:14px}.cmt-bar button{width:42px;height:42px;border-radius:50%;background:linear-gradient(135deg,#4f46e5,#ec4899);color:#fff;border:none;font-size:16px;cursor:pointer}
.card-box{background:#fff;border-radius:16px;padding:16px;margin:12px 14px;box-shadow:0 3px 12px rgba(124,58,237,.08);border:1px solid #e2e8f0}.btn-p{width:100%;background:linear-gradient(90deg,#6c5ce7,#4f46e5,#ec4899);background-size:200% 200%;color:#fff;border:none;padding:11px;border-radius:12px;font-weight:700;font-size:14px;cursor:pointer}

.pop-timer-card{background:linear-gradient(135deg,#1e1b4b,#312e81,#4c1d95);color:#fff;border-radius:18px;padding:16px;margin:12px 14px;box-shadow:0 8px 24px rgba(79,70,229,.3);border:1.5px solid rgba(167,139,250,.45);display:flex;align-items:center;justify-content:space-between;gap:12px;cursor:pointer}
.pop-clk-ico{width:52px;height:52px;border-radius:16px;background:rgba(255,255,255,.15);display:flex;align-items:center;justify-content:center;font-size:28px;flex-shrink:0;animation:floatLogo 2s ease-in-out infinite}
.pop-full-ov{display:none;position:fixed;inset:0;width:100%;height:100vh;z-index:9900;background:#090d16;color:#fff;flex-direction:column}
.pop-full-hdr{background:#111827;padding:10px 12px;border-bottom:1px solid rgba(255,255,255,.12);flex-shrink:0}
.pop-full-top{display:flex;align-items:center;justify-content:space-between;gap:8px}
.pop-clk-num{font-size:26px;font-weight:800;color:#38bdf8;font-variant-numeric:tabular-nums;line-height:1}
.pop-prog-w{width:100%;height:6px;background:rgba(255,255,255,.15);border-radius:10px;overflow:hidden;margin:8px 0 6px 0}
.pop-prog-f{height:100%;width:0%;background:linear-gradient(90deg,#4f46e5,#ec4899,#06b6d4);transition:width .3s ease}
.pop-banners-box{flex:1;width:100%;height:100%;overflow-y:auto;background:#090d16;display:flex;flex-direction:column}
.pop-banners-box iframe{flex:1;width:100%;min-height:100%;border:none;display:block;background:#090d16}
.tools-hero{text-align:center;padding:12px 14px 4px 14px}.tools-stats{display:flex;gap:10px;padding:10px 14px}.t-stat{flex:1;background:#fff;border-radius:16px;padding:12px 8px;text-align:center;box-shadow:0 3px 10px rgba(0,0,0,.05)}.t-stat b{font-size:20px;display:block}
.t-grid{display:grid;grid-template-columns:1fr 1fr;gap:12px;padding:4px 14px 10px 14px}.t-card{background:#fff;border-radius:18px;padding:14px;position:relative;overflow:hidden;box-shadow:0 4px 14px rgba(124,58,237,.1);cursor:pointer;border:1px solid #e2e8f0}
.t-blob{position:absolute;top:-16px;right:-16px;width:62px;height:62px;border-radius:50%;opacity:.55}.t-new{position:absolute;top:8px;right:8px;background:#10b981;color:#fff;font-size:9.5px;font-weight:700;padding:2px 7px;border-radius:10px;z-index:2}
.t-ico{width:42px;height:42px;border-radius:12px;display:flex;align-items:center;justify-content:center;font-size:21px;margin-bottom:10px}.t-name{font-size:13.5px;font-weight:700;color:#0f172a;margin-bottom:3px}.t-desc{font-size:11px;color:#64748b;line-height:1.35}
.tool-lbl{display:block;text-align:left;font-size:12px;font-weight:600;color:#475569;margin:6px 0 3px 2px}.tool-res{background:#f1f5f9;border-radius:12px;padding:12px;margin-top:10px;font-size:13.5px;text-align:left;word-break:break-word}

.bottom-nav{position:fixed;bottom:8px;left:6px;right:6px;background:rgba(255,255,255,.97);backdrop-filter:blur(12px);border-radius:24px;display:grid;grid-template-columns:repeat(7,1fr);align-items:center;padding:6px 2px;box-shadow:0 6px 24px rgba(124,58,237,.2);z-index:100;border:1px solid rgba(124,58,237,.22)}
.nav-i{display:flex;flex-direction:column;align-items:center;justify-content:center;font-size:9.5px;color:#64748b;cursor:pointer;font-weight:600;padding:3px 1px;letter-spacing:-0.2px;white-space:nowrap}
.nav-i.active{color:#d90429;font-weight:700;animation:navPop .3s cubic-bezier(.34,1.56,.64,1)}
.nav-i span{font-size:17px;margin-bottom:1px;line-height:1.1}
.av-badge{width:20px;height:20px;border-radius:50%;background:linear-gradient(135deg,#f43f5e,#8b5cf6);color:#fff;font-size:9px;display:flex;align-items:center;justify-content:center;font-weight:700;margin-bottom:2px}
.modal-ov{display:none;position:fixed;top:0;left:0;width:100%;height:100%;background:rgba(0,0,0,.65);z-index:9999;justify-content:center;align-items:center;backdrop-filter:blur(4px);padding:14px}
.modal-card{background:#fff;color:#111;border-radius:22px;padding:22px 18px;width:100%;max-width:390px;text-align:center;box-shadow:0 15px 40px rgba(0,0,0,.25);max-height:88vh;overflow-y:auto;position:relative;animation:popIn .24s ease}
.age-card{background:#1c1d2b;color:#fff;border-radius:22px;padding:24px 20px;width:100%;max-width:370px;text-align:center;border:1px solid rgba(255,255,255,.1)}.age-warn{background:rgba(239,68,68,.12);border:1px solid #ef4444;color:#fca5a5;padding:12px;border-radius:12px;font-size:13px;margin:14px 0}
.wel-logo-ring{width:88px;height:88px;margin:0 auto 12px auto;border-radius:24px;padding:3px;background:linear-gradient(135deg,#ff4d4d,#7c3aed,#06b6d4);box-shadow:0 8px 24px rgba(124,58,237,.35);margin-bottom:12px}
.wel-logo-ring img{width:100%;height:100%;border-radius:21px;object-fit:cover;display:block;background:#141624}
.wel-voice-btn{background:#eef2ff;color:#4f46e5;border:1px solid #c7d2fe;border-radius:16px;padding:6px 14px;font-size:12px;font-weight:700;cursor:pointer;margin-bottom:10px;display:inline-flex;align-items:center;gap:5px}
.wel-item{text-align:left;font-size:13.5px;line-height:1.55;margin-bottom:8px;color:#334155}
.unlock-opt{width:100%;border:none;border-radius:14px;padding:13px 14px;font-size:14px;font-weight:700;cursor:pointer;margin-bottom:10px;display:flex;align-items:center;justify-content:space-between;color:#fff}
.step-badge{display:inline-block;background:#eef2ff;color:#4f46e5;font-size:12px;font-weight:700;padding:4px 12px;border-radius:16px;margin-bottom:8px}
.clr-hist-btn{background:#fee2e2;color:#dc2626;border:none;padding:5px 12px;border-radius:12px;font-size:11.5px;font-weight:700;cursor:pointer}
.pkg-tabs{display:grid;grid-template-columns:repeat(3,1fr);gap:7px;margin-bottom:12px}
.pkg-tab{border:1px solid #e2e8f0;background:#f8fafc;color:#475569;padding:9px 4px;border-radius:12px;font-size:12px;font-weight:700;cursor:pointer;text-align:center;white-space:nowrap}
.pkg-tab.active{background:linear-gradient(90deg,#6c5ce7,#4f46e5,#ec4899);color:#fff;border-color:transparent}
.inapp-ad-ov{display:none;position:fixed;inset:0;z-index:10050;background:#0f172a;flex-direction:column}
.inapp-ad-hdr{display:flex;align-items:center;justify-content:space-between;gap:8px;padding:10px 12px;background:#1e293b;color:#fff;border-bottom:1px solid rgba(255,255,255,.12);flex-shrink:0}
.inapp-back-btn{background:rgba(255,255,255,.14);color:#fff;border:1px solid rgba(255,255,255,.22);padding:6px 12px;border-radius:10px;font-size:13px;font-weight:700;cursor:pointer}
.inapp-ad-urlbox{flex:1;min-width:0;background:rgba(15,23,42,.85);border:1px solid rgba(255,255,255,.16);border-radius:14px;padding:5px 10px;display:flex;flex-direction:column;justify-content:center}
.inapp-ad-ttl{font-size:11.5px;font-weight:700;color:#e2e8f0;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.inapp-ad-url{font-size:10.5px;color:#38bdf8;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;font-family:monospace}
.inapp-ad-badge{background:linear-gradient(90deg,#f59e0b,#ef4444);color:#fff;padding:5px 11px;border-radius:14px;font-size:12px;font-weight:800;white-space:nowrap}
.inapp-ad-body{position:relative;flex:1;width:100%;height:100%;background:#fff;overflow:hidden}
.inapp-ad-loader{position:absolute;inset:0;display:flex;align-items:center;justify-content:center;background:#0f172a;color:#cbd5e1;font-size:13.5px;font-weight:600;z-index:2;pointer-events:none}
.inapp-ad-frame{width:100%;height:100%;border:none;display:block;background:#fff}
</style>
</head>
<body>

<div id="app-splash">
  <div class="spl-ring"><img src="/site_logo?v={{ logo_ver }}" alt="{{ site_name }}" loading="eager" decoding="sync"></div>
  <div class="spl-title">{{ site_name }}</div>
  <div class="spl-bar"><div class="spl-bar-fill"></div></div>
  <div id="spl-sub" style="font-size:12px;color:#94a3b8;margin-top:8px;">Loading movies &amp; series...</div>
</div>

<audio id="welcome-audio" preload="auto" playsinline style="display:none;"></audio>

<div id="main-chrome">
  <div class="top-header">
    <div class="brand"><img class="hdr-logo" src="/site_logo?v={{ logo_ver }}" alt="Logo"><span id="brand-title"></span></div>
    <div class="hdr-r">
      <div class="ui-lang-sw" id="ui-lang-sw">
        <button class="ui-lang-b" data-uil="en" onclick="setSiteLang('en')">EN</button>
        <button class="ui-lang-b" data-uil="bn" onclick="setSiteLang('bn')">বাংলা</button>
        <button class="ui-lang-b" data-uil="hi" onclick="setSiteLang('hi')">हिन्दी</button>
      </div>
      <div class="coin-pill">🪙 <span id="hdr-bal">0</span></div>
      <div class="r-search" onclick="toggleSearch()"><div class="r-search-in">🔍</div></div>
    </div>
  </div>
  <div class="live-bar"><div class="live-pill"><span class="live-dot"></span> LIVE</div><div class="marquee-wrap"><div class="marquee-txt" id="marquee-txt">{{ marquee_text }}</div></div></div>
  <div class="search-box-wrap" id="search-drawer">
    <div class="s-inp-row">
      <div class="s-inp-wrap">
        <input type="text" id="search-inp" class="s-input" style="padding-right:38px;" placeholder="Search movies / series..." onfocus="onSearchFocus()" oninput="onSearchInput()" onkeyup="onSearchKeyUp(event)">
        <button type="button" id="search-clear-btn" class="s-clr-x" onclick="clearSearchInput()">✕</button>
      </div>
      <button class="btn-p" style="width:auto;padding:10px 14px;flex-shrink:0;" onclick="commitSearchAction()">🔍</button>
      <button type="button" class="s-close-btn" onclick="closeSearchDrawer()">✕</button>
    </div>
    <div class="sh-wrap" id="sh-wrap">
      <div class="sh-hdr"><span id="sh-title">🕒 Recent Searches</span><button class="sh-clr" id="sh-clr-btn" onclick="clearSearchHistory()">🗑 Clear</button></div>
      <div class="sh-list" id="sh-chips"></div>
    </div>
  </div>
</div>

<div id="welcome-modal" class="modal-ov" onclick="ensureWelcomeVoice()"><div class="modal-card">
  <div class="wel-logo-ring"><img id="wel-logo-img" src="/site_logo?v={{ logo_ver }}" alt="{{ site_name }}"></div>
  <h2 id="wel-h" style="margin:0 0 8px 0;font-size:20px;">👋 Welcome to<br>{{ site_name }} Bot!</h2>
  <button id="wel-voice-btn" class="wel-voice-btn" onclick="event.stopPropagation();playWelcomeVoice(true)">🔊 Play Welcome Voice</button>
  <div id="wel-items"></div>
  <button id="wel-ok-btn" class="btn-p" style="margin-top:8px;" onclick="event.stopPropagation();closeWelcome()">OK ✅</button>
</div></div>

<div id="age-modal" class="modal-ov"><div class="age-card">
  <div style="font-size:52px;margin-bottom:8px;">🔞</div><h2 id="age-h" style="margin:0 0 10px 0;">Age Verification</h2>
  <p id="age-p" style="font-size:13.5px;color:#cbd5e1;margin:0;"></p>
  <div id="age-w" class="age-warn"></div>
  <button id="age-yes" class="btn-p" style="background:linear-gradient(90deg,#00e5a3,#00d4ff);color:#000;margin-bottom:10px;" onclick="confirm18()"></button>
  <button id="age-no" class="btn-p" style="background:transparent;border:1px solid #475569;color:#94a3b8;" onclick="deny18()"></button>
</div></div>

<div id="unlock-modal" class="modal-ov"><div class="modal-card">
  <button onclick="document.getElementById('unlock-modal').style.display='none'" style="position:absolute;top:12px;right:14px;background:#f1f5f9;border:none;width:30px;height:30px;border-radius:50%;font-size:16px;cursor:pointer;">✕</button>
  <div style="font-size:38px;margin-bottom:4px;">🔓</div>
  <div class="step-badge" id="unlock-step-badge">Step 1 / 1</div>
  <h3 id="unlock-h" style="margin:0 0 6px 0;color:#0f172a;">Unlock File</h3>
  <p id="unlock-p" style="font-size:13px;color:#64748b;margin:0 0 14px 0;"></p>
  <div id="unlock-options-area"></div>
</div></div>

<div id="task-ad-modal" class="modal-ov"><div class="modal-card">
  <button onclick="document.getElementById('task-ad-modal').style.display='none'" style="position:absolute;top:12px;right:14px;background:#f1f5f9;border:none;width:30px;height:30px;border-radius:50%;font-size:16px;cursor:pointer;">✕</button>
  <div style="font-size:38px;margin-bottom:4px;">⚡</div>
  <div class="step-badge" id="task-step-badge">Step 1 / 1</div>
  <h3 id="task-modal-title" style="margin:0 0 6px 0;color:#0f172a;">Task Verification</h3>
  <p id="task-modal-desc" style="font-size:13px;color:#64748b;margin:0 0 14px 0;"></p>
  <div id="task-options-area"></div>
</div></div>

<div id="ad-modal" class="modal-ov"><div class="modal-card">
  <button onclick="cancelActiveAd()" style="position:absolute;top:12px;right:14px;background:#f1f5f9;border:none;width:30px;height:30px;border-radius:50%;font-size:16px;cursor:pointer;">✕</button>
  <h3 id="ad-m-h" style="margin-top:0;color:#4f46e5;">🚀 Ad Verification</h3>
  <p id="ad-status-msg" style="font-size:13px;color:#64748b;"></p>
  <h1 id="ad-timer" style="font-size:46px;color:#e11d48;margin:10px 0;">5</h1>
  <button id="ad-retry-btn" class="btn-p" style="display:none;background:linear-gradient(90deg,#ff512f,#dd2476);margin-bottom:8px;"></button>
  <button id="ad-action-btn" class="btn-p" style="display:none;"></button>
</div></div>

<div id="pop-timer-modal" class="pop-full-ov">
  <div class="pop-full-hdr">
    <div class="pop-full-top">
      <button onclick="closePopTimerModal()" class="inapp-back-btn">❮ Back</button>
      <div style="text-align:center;flex:1;min-width:0;">
        <div id="pop-m-title" style="font-size:14px;font-weight:700;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;">⏰ Timer Coin</div>
        <div id="pop-m-sub" style="font-size:11px;color:#94a3b8;"></div>
      </div>
      <div class="pop-clk-num" id="pop-clk-num">00:00</div>
    </div>
    <div class="pop-prog-w"><div class="pop-prog-f" id="pop-prog-f"></div></div>
    <div id="pop-status-txt" style="font-size:12px;font-weight:700;color:#cbd5e1;text-align:center;margin-bottom:4px;"></div>
    <button id="pop-claim-btn" class="btn-p" style="display:none;background:linear-gradient(90deg,#10b981,#059669);padding:10px;margin-bottom:4px;" onclick="claimPopCoins()">🎉 Claim Timer Coins</button>
  </div>
  <div class="pop-banners-box" id="pop-banners-wrap">
    <div id="pop-injected-scripts" style="width:100%;"></div>
    <div id="pop-banners-area" style="flex:1;width:100%;display:flex;flex-direction:column;"></div>
  </div>
</div>

<div id="inapp-ad-ov" class="inapp-ad-ov">
  <div class="inapp-ad-hdr">
    <button type="button" id="inapp-ad-back" class="inapp-back-btn">❮ Back</button>
    <div class="inapp-ad-urlbox">
      <div class="inapp-ad-ttl" id="inapp-ad-ttl">🔒 WebApp Ad Browser</div>
      <div class="inapp-ad-url" id="inapp-ad-url"></div>
    </div>
    <button type="button" class="inapp-back-btn" onclick="var u=document.getElementById('inapp-ad-url').innerText;if(u)openAdExternalBrowser(u,'default');">🌐</button>
    <div id="inapp-ad-badge" class="inapp-ad-badge">⏳ 5s</div>
  </div>
  <div class="inapp-ad-body">
    <div id="inapp-ad-loader" class="inapp-ad-loader">⏳ Loading ad...</div>
    <iframe id="inapp-ad-frame" class="inapp-ad-frame" referrerpolicy="no-referrer-when-downgrade" allow="autoplay; fullscreen; popups"></iframe>
  </div>
</div>

<div id="tool-modal" class="modal-ov"><div class="modal-card"><button onclick="document.getElementById('tool-modal').style.display='none'" style="position:absolute;top:12px;right:14px;background:#f1f5f9;border:none;width:30px;height:30px;border-radius:50%;font-size:16px;cursor:pointer;">✕</button><h3 id="tool-m-title" style="margin:0 0 10px 0;"></h3><div id="tool-m-body"></div></div></div>

<div id="page-home" class="page active">
  <div class="cat-scroll" id="cat-pills"></div>
  <div class="cat-scroll" id="lang-pills" style="padding-top:2px;"></div>
  <div class="catalog-bar">
    <button class="catalog-open-btn" onclick="openYearCatalog()">
      <span id="cat-btn-lbl">📋 Uploaded Movies &amp; Series List (Year-wise)</span>
      <span>➡️</span>
    </button>
  </div>
  <div id="pinned-section"><div class="sec-head" id="home-pinned-head">🔥 Top Trending</div><div class="pin-scroll" id="pinned-list"></div></div>
  <div class="feed-wrap" id="feed-list"></div>
</div>

<div id="page-catalog" class="page">
  <div class="det-hdr"><button class="back-btn" onclick="closeYearCatalog()">❮</button><b id="cat-pg-hdr" style="font-size:16px;">📋 Year-wise Movie &amp; Series List</b></div>
  <div style="padding:10px 14px 4px 14px;display:flex;gap:8px;" id="cat-type-row"></div>
  <div class="cat-scroll" id="cat-year-pills"></div>
  <div style="padding:2px 14px 4px 14px;font-size:12px;color:#64748b;font-weight:700;" id="cat-count-lbl"></div>
  <div class="cat-box-list" id="cat-box-list"></div>
</div>

<div id="page-details" class="page">
  <div class="det-hdr"><button class="back-btn" onclick="closeDetails()">❮</button><b id="det-hdr-t" style="font-size:16px;">✨ Video Details</b></div>
  <div class="det-img-w" id="det-poster-wrap" onclick="handleDetPosterTap()">
    <img id="det-poster" src="">
    <div class="hd-b">HD</div>
    <div id="det-brand-slot"></div>
    <div class="blur-ov" id="det-blur-ov" style="display:none;"><span id="det-blur-txt">🔞 Tap Poster to Reveal</span></div>
  </div>
  <div class="det-body">
    <h2 class="det-title" id="det-title"></h2><div class="d-tags" id="det-tags"></div>
    <div class="stats-r"><div class="stat-i">❤️<b id="det-likes">0</b><span id="lbl-like-s">Like</span></div><div class="stat-i">👁️<b id="det-views">0</b><span id="lbl-dl-s">Views</span></div><div class="stat-i">💬<b id="det-cmts-cnt">0</b><span id="lbl-cmt-s">Comments</span></div><button class="shr-c" onclick="shareCurrent()">🔗</button></div>
    <div class="tip-ban" id="det-tip-ban">💡 Tap the button below to download easily</div>
    <button class="tut-btn" id="tut-toggle-btn" onclick="toggleInlineTutorial()">❓ Need help? Watch the tutorial</button>
    <div class="tut-box" id="inline-tut-box">
      <div class="tut-lang-row" id="tut-lang-row" style="display:none;"></div>
      <div class="tut-status" id="tut-status">⏳ Loading tutorial video...</div>
      <video id="det-tut-vid" controls playsinline webkit-playsinline preload="auto"><source id="det-tut-src" type="video/mp4"></video>
      <button class="tut-tg-btn" id="tut-tg-btn" onclick="sendTutorialToTelegram()">📲 Get Tutorial Video in Telegram</button>
    </div>
    <div class="act-r"><button class="p-like" id="btn-like" onclick="likeCurrent()">🤍 Like</button><button class="p-dl" id="btn-dl-main" onclick="scrollToDownload()">⬇️ Download</button><button class="p-save" id="btn-save" onclick="saveCurrent()">🔖 Save</button></div>
    <div id="det-selector-area"></div>
    <div class="disc-box" id="det-disclaimer"></div>
    <div class="rate-c"><span><span id="lbl-rate-it">Rate it:</span> <span id="star-row"></span></span><span id="rate-avg">⭐ 0.0 (0)</span></div>
  </div>
  <div class="cmt-sec"><h4 style="margin:0 0 10px 0;"><span id="lbl-cmts-h">Comments</span> (<span id="cmt-cnt-h">0</span>)</h4><div id="det-cmt-list"></div></div>
</div>
<div class="cmt-bar" id="cmt-bar"><input type="text" id="cmt-inp" placeholder="Add a public comment..."><button onclick="sendComment()">➤</button></div>

<div id="page-favorite" class="page">
  <div class="sec-head" id="fav-sec-h">🔖 Saved Favorites</div>
  <div class="feed-wrap" id="fav-list"></div>
  <div class="sec-head"><span id="hist-sec-h">🕒 Watch History</span><button class="clr-hist-btn" id="hist-clr-btn" onclick="clearHistory()">🗑 Clear</button></div>
  <div class="feed-wrap" id="hist-list"></div>
</div>

<div id="page-tools" class="page">
  <div class="tools-hero"><div id="tools-h" style="font-size:20px;font-weight:700;color:#6366f1;">🛠️ Smart Tools</div><div id="tools-sub" style="font-size:12px;color:#64748b;margin-bottom:10px;">All the essential tools in one place ✨</div><input type="text" id="tool-search" class="s-input" placeholder="🔍 Search tools..." onkeyup="renderTools()"></div>
  <div class="tools-stats"><div class="t-stat"><b style="color:#8b5cf6;">20</b><small id="ts-1">Total Tools</small></div><div class="t-stat"><b style="color:#0ea5e9;">7</b><small id="ts-2">Newly added</small></div><div class="t-stat"><b style="color:#10b981;">100%</b><small id="ts-3">Free to use</small></div></div>
  <div id="tools-container"></div>
</div>

<div id="page-upcoming" class="page"><div class="sec-head" id="upc-sec-h">📅 Upcoming Upload Schedule</div><div class="feed-wrap" id="upcoming-list"></div><div class="sec-head" id="promo-sec-h">⭐ Featured Promotions</div><div class="feed-wrap" id="promo-full-list"></div></div>

<div id="page-profile" class="page">
  <div class="card-box" style="text-align:center;">
    <img id="u-pic" src="/poster/default" style="width:76px;height:76px;border-radius:50%;object-fit:cover;border:3px solid #6c5ce7;">
    <h3 id="u-name" style="margin:8px 0 2px 0;">User</h3><div style="font-size:12px;color:#64748b;">ID: <span id="u-id"></span></div>
    <div id="u-prem-status" style="display:inline-block;margin-top:8px;padding:4px 12px;border-radius:14px;font-size:12px;font-weight:700;background:#f1f5f9;">👤 Regular Member</div>
    <div id="u-prem-exp" style="font-size:11.5px;color:#d97706;margin-top:4px;"></div><h2 style="margin:12px 0 0 0;color:#4f46e5;">🪙 <span id="u-bal">0</span> <span id="lbl-coins-u">Coins</span></h2>
  </div>
  <div class="pop-timer-card" onclick="openPopTimerModal()">
    <div class="pop-clk-ico">⏰</div>
    <div style="flex:1;min-width:0;">
      <div id="pop-card-t" style="font-size:15.5px;font-weight:800;">⏰ Timer Coin</div>
      <div id="pop-card-sub" style="font-size:12px;color:#e0e7ff;margin-top:2px;">Watch ads &amp; earn bonus coins!</div>
    </div>
    <div style="background:rgba(255,255,255,.2);padding:7px 12px;border-radius:12px;font-size:12px;font-weight:800;white-space:nowrap;" id="pop-card-btn">Start ❯</div>
  </div>
  <div class="card-box"><h4 id="ref-h" style="margin:0 0 8px 0;">🎁 Refer &amp; Earn ({{ ref_coin }} Coins)</h4><div style="display:flex;gap:8px;"><input type="text" id="ref-inp" class="s-input" readonly><button id="ref-copy-btn" class="btn-p" style="width:auto;padding:0 16px;" onclick="copyRef()">Copy</button></div></div>
  <div class="card-box"><h3 id="req-h" style="margin:0 0 8px 0;">📥 Movie / Series Request</h3><div style="display:flex;gap:8px;"><input type="text" id="req-inp" class="s-input" placeholder="Pushpa 2 (2024)"><button id="req-send-btn" class="btn-p" style="width:auto;padding:0 16px;" onclick="sendMovieRequest()">Send</button></div></div>
  <div class="card-box"><h3 id="red-h" style="margin:0 0 8px 0;">🎟 Redeem Code</h3><div style="display:flex;gap:8px;"><input type="text" id="coupon-inp" class="s-input" placeholder="VIP10 / RND123"><button id="red-btn" class="btn-p" style="width:auto;padding:0 16px;" onclick="redeemCoupon()">Redeem</button></div></div>
  <div id="earn-area"></div>
  <div class="card-box">
    <h3 id="vip-h" style="margin-top:0;margin-bottom:12px;">👑 Buy VIP / Coins</h3>
    <div class="pkg-tabs">
      <button type="button" id="ptab-coin" class="pkg-tab active" onclick="switchPkgTab('coin', this)">Redeem Coin</button>
      <button type="button" id="ptab-bkash" class="pkg-tab" onclick="switchPkgTab('bkash', this)">Bkash Coin</button>
      <button type="button" id="ptab-usd" class="pkg-tab" onclick="switchPkgTab('usd', this)">USD Coin</button>
    </div>
    <div id="pkg-list-wrap">
      {% for pkg in pkgs %}
      <div class="pkg-item" data-pkg-type="{{ pkg.type|lower }}" style="padding:10px;border:1px solid #eee;border-radius:12px;margin-bottom:8px;display:{{ 'flex' if pkg.type|lower == 'coin' else 'none' }};justify-content:space-between;align-items:center;">
        <div><b>{{ pkg.details }}</b><br><small style="color:#64748b;">{{ pkg.type|upper }}</small></div>
        {% if pkg.type|lower == 'coin' %}<button class="watch-pill pkg-ex-btn" style="background:#6c5ce7;" onclick="buyWithCoin('{{ pkg._id }}', {{ pkg.coins }})">Exchange</button>
        {% else %}<button class="watch-pill pkg-buy-btn" onclick="openTgLink('https://t.me/{{ admin_username }}')">Buy Now</button>{% endif %}
      </div>
      {% endfor %}
      <div id="pkg-empty-msg" style="display:none;text-align:center;color:#64748b;padding:14px 8px;font-size:13px;">No packages available in this category.</div>
    </div>
  </div>
</div>

<div class="float-search" id="float-search-btn" onclick="toggleSearch()"><div class="r-search-in">🔍</div></div>

<div class="bottom-nav" id="bottom-nav">
  <div class="nav-i active" data-tab="home" onclick="switchTab('home', this, 'all')"><span>🏠</span><small id="nav-t-home">Home</small></div>
  <div class="nav-i" data-tab="movie" onclick="switchTab('home', this, 'movie')"><span>🎬</span><small id="nav-t-movie">Movie</small></div>
  <div class="nav-i" data-tab="series" onclick="switchTab('home', this, 'series')"><span>📺</span><small id="nav-t-series">Series</small></div>
  <div class="nav-i" data-tab="favorite" onclick="switchTab('favorite', this)"><span>🔖</span><small id="nav-t-fav">Fav</small></div>
  <div class="nav-i" data-tab="tools" onclick="switchTab('tools', this)"><span>🛠️</span><small id="nav-t-tools">Tools</small></div>
  <div class="nav-i" data-tab="upcoming" onclick="switchTab('upcoming', this)"><span>📅</span><small id="nav-t-upc">Upcoming</small></div>
  <div class="nav-i" data-tab="profile" onclick="switchTab('profile', this)"><div class="av-badge" id="nav-av">U</div><small id="nav-t-prof">Profile</small></div>
</div>    
<script>
const tg=window.Telegram?.WebApp;
const botUsername="{{ bot_username }}", siteName="{{ site_name }}", recGroupLink={{ rec_group_link_json | safe }};
const hasTutorial={{ has_tutorial_json | safe }}, tutorialVer={{ tutorial_ver_json | safe }}, siteNameHash={{ site_name_hash_json | safe }};
const brandName={{ brand_name_json | safe }};
const tutorialsList={{ tutorials_json | safe }};
let allFiles={{ files_json | safe }};
const categories={{ categories_json | safe }}, dbLanguages={{ languages_json | safe }};
const promotions={{ promotions_json | safe }}, upcomingList={{ upcoming_json | safe }}, zoneIds={{ zone_ids_json | safe }};
const adConfig={{ ad_config_json | safe }};
const initialUserState={{ initial_user_json | safe }};
const defaultMarquee={{ marquee_text_json | safe }};
const refCoinVal={{ ref_coin }};

(function(){const p=siteName.trim().split(/\s+/),e=document.getElementById('brand-title');e.innerHTML=p.length>1?`${p[0]} <span class="brand-badge">${p.slice(1).join(' ')}</span>`:`${siteName} <span class="brand-badge">Bot</span>`;})();

/* === 3-LANGUAGE OFFLINE DICTIONARY & TRANSLITERATION (EN / BN / HI — ZERO API) === */
let siteLang=localStorage.getItem('site_ui_lang')||'en';
const I18N={
  en:{
    loading:'Loading movies & series...',
    searchPh:'🔍 Search movies or series (English / বাংলা)...',
    recentSearch:'🕒 Recent Searches', clear:'🗑 Clear',
    ytEmptyHint:'Type any letter (e.g. A) to live search movies & series...',
    all:'All', allLangs:'All Languages',
    catalogBtn:'📋 Uploaded Movies & Series List (Year-wise)',
    catalogHdr:'📋 Year-wise Movie & Series List',
    allYears:'All Years', other:'Other',
    topAll:'🔥 Top Movies & Series (Most Viewed)', topMov:'🔥 Top Movies (Most Viewed)', topSer:'🔥 Top Series (Most Viewed)',
    badgeNew:'🆕 New', badgeMov:'🎬 Movie', badgeSer:'📺 Series', badgeVip:'💎 VIP',
    badgeSaved:'🔖 Saved', badgeWatched:'🕒 Watched', badgeUpc:'📅 UPCOMING', badgePromo:'⭐ PROMO',
    watchNow:'Watch Now', loadMore:'⬇️ Load More (+10)', remaining:'more',
    recent:'Recently', minAgo:'min ago', hrAgo:'hr ago',
    tapView:'🔞 Tap Poster to View', tapReveal:'🔞 Tap Poster to Reveal',
    notFoundT:'😕 No movie or series found!',
    notFoundSub:'Not uploaded yet or wrong spelling? Request Admin directly below:',
    reqBtn:'📥 Request to Admin', reqPh:'Movie / Series name...',
    detHdr:'✨ Video Details', like:'Like', liked:'Liked', dl:'Download', views:'Views', save:'Save', saved:'Saved', cmts:'Comments',
    tipBan:'💡 Tap the button below to download easily',
    disclaimer:'⚠️ Disclaimer: We do not host any files on our servers. All files and links are collected from third-party websites and public sources on the internet.',
    tutShow:'❓ Need help? Watch the tutorial', tutHide:'🔼 Hide tutorial video',
    tutLoad:'⏳ Loading tutorial video...', tutErr:'⚠️ Video taking time to load, or get it in Telegram below.',
    tutTg:'📲 Get Tutorial Video in Telegram',
    selLang:'🌐 Select Language', selLangHint:'👆 Tap a language above to see download links.',
    selSsn:'📦 Select Season', selEp:'🎬 Episodes', selQual:'🎞 Select Quality', dlMov:'⬇️ Download Movie',
    noEpLang:'No episodes added in this language yet.', noQLang:'No qualities added in this language yet.',
    rateIt:'Rate it:', cmtPh:'Add a public comment...', noCmts:'No comments yet.',
    favH:'🔖 Saved Favorites', histH:'🕒 Watch History', noFav:'No saved favorites yet!', noHist:'No watch history yet!',
    toolsH:'🛠️ Smart Tools', toolsSub:'All the essential tools in one place ✨', toolsPh:'🔍 Search tools (e.g. Age, BMI, QR)...',
    ts1:'Total Tools', ts2:'Newly added', ts3:'Free to use',
    upcH:'📅 Upcoming Upload Schedule', promoH:'⭐ Featured Promotions', noUpc:'No upcoming schedule yet!', release:'Release',
    regMem:'👤 Regular Member', premMem:'💎 Premium Member', expiry:'Expiry', coins:'Coins',
    popCardT:'⏰ Timer Coin (Popunder & Ads)', popCardSub:'Tap clock to view ads & earn bonus coins!', popStart:'Start ❯',
    popPaused:'⏸️ Timer paused! Tap the button below to open ad & resume:', popRunning:'⏳ Timer running — stay here & view the ads below...',
    popResume:'▶️ Click Ad & Resume Timer', popClaim:'🎉 Claim Timer Coins', popDone:'✅ Time completed! Claim your reward below:',
    refH:`🎁 Refer & Earn (${refCoinVal} Coins)`, copy:'Copy', reqH:'📥 Movie / Series Request', send:'Send',
    redH:'🎟 Redeem Code', redeem:'Redeem', vipH:'👑 Buy VIP / Coins',
    ptabCoin:'Redeem Coin', ptabBkash:'Bkash Coin', ptabUsd:'USD Coin', exchange:'Exchange', buyNow:'Buy Now',
    noPkg:'No packages available in this category.',
    spinTitle:'🎡 Daily Spin', taskTitle:'📱 Daily Task', spinBtn:'Spin & Earn', taskBtn:'Complete Task',
    compBtn:'Complete', doneBtn:'Completed', joinBtn:'📢 Join', verBtn:'✅ Verify', verDone:'Verified ✅',
    tgHint:'Telegram Join Task • Join before verifying', step:'Step',
    navHome:'Home', navMovie:'Movie', navSeries:'Series', navFav:'Fav', navTools:'Tools', navUpc:'Upcoming', navProf:'Profile',
    welTitle:`👋 Welcome to<br>${siteName} Bot!`, welVoice:'🔊 Play Welcome Voice',
    wel1:'🎬 Watch thousands of Movies, Web Series, Drama & Anime here.',
    wel2:'🔍 Use Search (in English or Bangla) to find your favorite Movie.',
    wel3:'🎵 If you face audio issues, play using VLC Player or MX Player.',
    wel4:'📥 Cannot find a Movie? Send a Movie Request from Search or Profile.',
    wel5:'🍿 Happy Watching! ❤️',
    ageH:'Age Verification', ageP:'Content in this section is strictly for users aged <b style="color:#00d4ff;">18+ years</b>.',
    ageW:'⚠️ Do not enter this category if you are under 18.',
    ageY:'✅ Yes, I am 18+ years old', ageN:'❌ No, Go Back',
    unlockH:'Unlock File', unlockP:'Do not go back before the ad finishes, or you must watch it again:',
    adH:'🚀 Ad Verification', adMsg:'Do not go back before timer finishes, otherwise no coin/video will be rewarded.',
    adCancel:'⚠️ Ad cancelled! Timer stopped. Tap Retry to view a new ad.', adContinue:'✅ Continue', adRetry:'🔗 Retry Ad (New Link)',
    adBrowser:'🔒 WebApp Ad Browser', adLoading:'⏳ Loading ad, please wait...',
    autoPub:'Auto-Upload Scheduled'
  },
  bn:{
    loading:'মুভি ও সিরিজ লোড হচ্ছে...',
    searchPh:'🔍 মুভি বা সিরিজ খুঁজুন (বাংলা / English)...',
    recentSearch:'🕒 সাম্প্রতিক সার্চ হিস্টোরি', clear:'🗑 সব মুছুন',
    ytEmptyHint:'যেকোনো অক্ষর (যেমন: A) লিখলেই সাথে সাথে মুভি ও সিরিজ ভেসে উঠবে...',
    all:'সব', allLangs:'সব ভাষা',
    catalogBtn:'📋 আপলোডকৃত মুভি ও সিরিজ লিস্ট (সাল অনুযায়ী)',
    catalogHdr:'📋 সাল-ভিত্তিক মুভি ও সিরিজ লিস্ট',
    allYears:'সব সাল', other:'অন্যান্য',
    topAll:'🔥 সেরা মুভি ও সিরিজ (সবচেয়ে বেশি ভিউ)', topMov:'🔥 সেরা মুভি (বেশি ভিউ)', topSer:'🔥 সেরা সিরিজ (বেশি ভিউ)',
    badgeNew:'🆕 নতুন', badgeMov:'🎬 মুভি', badgeSer:'📺 সিরিজ', badgeVip:'💎 ভিআইপি',
    badgeSaved:'🔖 সেভড', badgeWatched:'🕒 দেখা হয়েছে', badgeUpc:'📅 আপকামিং', badgePromo:'⭐ প্রোমো',
    watchNow:'এখনই দেখুন', loadMore:'⬇️ আরও ১০টি লোড করুন (+10)', remaining:'টি বাকি',
    recent:'এইমাত্র', minAgo:'মি. আগে', hrAgo:'ঘণ্টা আগে',
    tapView:'🔞 দেখতে পোস্টারে ট্যাপ করুন', tapReveal:'🔞 আনব্লার করতে ট্যাপ করুন',
    notFoundT:'😕 এই নামে কোনো মুভি বা সিরিজ পাওয়া যায়নি!',
    notFoundSub:'নাম ভুল লিখেছেন অথবা এখনো আপলোড হয়নি? নিচ থেকে অ্যাডমিনকে রিকোয়েস্ট পাঠান:',
    reqBtn:'📥 অ্যাডমিনকে রিকোয়েস্ট পাঠান', reqPh:'মুভি বা সিরিজের নাম...',
    detHdr:'✨ ভিডিও ডিটেইলস', like:'লাইক', liked:'লাইকড', dl:'ডাউনলোড', views:'ভিউ', save:'সেভ', saved:'সেভড', cmts:'কমেন্ট',
    tipBan:'💡 সহজে ডাউনলোড করতে নিচের বাটনে ট্যাপ করুন',
    disclaimer:'⚠️ ডিসক্লেইমার: এই ফাইলগুলো আমরা নিজেরা হোস্ট করি না। সকল ফাইল ও তথ্য ইন্টারনেটের বিভিন্ন থার্ড-পার্টি সাইট ও পাবলিক সোর্স থেকে সংগ্রহ করে দেখানো হয়েছে।',
    tutShow:'❓ সাহায্য লাগবে? টিউটোরিয়াল দেখুন', tutHide:'🔼 টিউটোরিয়াল লুকান',
    tutLoad:'⏳ টিউটোরিয়াল ভিডিও লোড হচ্ছে...', tutErr:'⚠️ ভিডিও লোড হতে সময় নিচ্ছে, অথবা নিচের বাটন থেকে টেলিগ্রামে দেখুন।',
    tutTg:'📲 টেলিগ্রামে টিউটোরিয়াল ভিডিও নিন',
    selLang:'🌐 ভাষা সিলেক্ট করুন', selLangHint:'👆 ডাউনলোড লিংক দেখতে উপরের ভাষায় ক্লিক করুন।',
    selSsn:'📦 সিজন সিলেক্ট করুন', selEp:'🎬 এপিসোড লিস্ট', selQual:'🎞 কোয়ালিটি সিলেক্ট করুন', dlMov:'⬇️ মুভি ডাউনলোড করুন',
    noEpLang:'এই ভাষায় এখনো কোনো এপিসোড অ্যাড করা হয়নি।', noQLang:'এই ভাষায় এখনো কোনো কোয়ালিটি অ্যাড করা হয়নি।',
    rateIt:'রেটিং দিন:', cmtPh:'একটি কমেন্ট লিখুন...', noCmts:'এখনো কোনো কমেন্ট নেই।',
    favH:'🔖 সেভ করা ফেভারিট', histH:'🕒 ওয়াচ হিস্টোরি', noFav:'কোনো ফেভারিট ভিডিও সেভ করা নেই!', noHist:'কোনো ওয়াচ হিস্টোরি নেই!',
    toolsH:'🛠️ স্মার্ট টুলস', toolsSub:'প্রয়োজনীয় সব টুলস এক জায়গায় ✨', toolsPh:'🔍 টুলস খুঁজুন (যেমন: Age, BMI, QR)...',
    ts1:'মোট টুলস', ts2:'নতুন যোগ', ts3:'ফ্রি ব্যবহার',
    upcH:'📅 আপকামিং আপলোড শিডিউল', promoH:'⭐ ফিচার্ড প্রোমোশন', noUpc:'কোনো আপকামিং শিডিউল নেই!', release:'রিলিজ',
    regMem:'👤 রেগুলার মেম্বার', premMem:'💎 প্রিমিয়াম মেম্বার', expiry:'মেয়াদ', coins:'কয়েন',
    popCardT:'⏰ Timer Coin (ঘড়ি ও অ্যাড)', popCardSub:'ঘড়িতে ক্লিক করে অ্যাড দেখুন ও কয়েন আয় করুন!', popStart:'শুরু করুন ❯',
    popPaused:'⏸️ টাইমার দাঁড়িয়ে গেছে! পুনরায় চালু করতে নিচের বাটনে (অ্যাড) ক্লিক করুন:', popRunning:'⏳ টাইমার চলছে — নিচের ব্যানার ও পপান্ডার অ্যাড দেখুন...',
    popResume:'▶️ অ্যাডে ক্লিক করে টাইমার চালু করুন', popClaim:'🎉 কয়েন ক্লেইম করুন', popDone:'✅ সময় সম্পন্ন হয়েছে! নিচে ক্লিক করে কয়েন নিন:',
    refH:`🎁 রেফার করে আয় (${refCoinVal} কয়েন)`, copy:'কপি', reqH:'📥 মুভি / সিরিজ রিকোয়েস্ট', send:'পাঠান',
    redH:'🎟 রিডিম কোড', redeem:'রিডিম', vipH:'👑 ভিআইপি / কয়েন কিনুন',
    ptabCoin:'কয়েন দিয়ে', ptabBkash:'বিকাশ কয়েন', ptabUsd:'ডলার কয়েন', exchange:'বদলান', buyNow:'কিনুন',
    noPkg:'এই ক্যাটাগরিতে কোনো প্যাকেজ নেই।',
    spinTitle:'🎡 ডেইলি স্পিন', taskTitle:'📱 ডেইলি টাস্ক', spinBtn:'স্পিন ও আয়', taskBtn:'টাস্ক সম্পন্ন করুন',
    compBtn:'সম্পন্ন করুন', doneBtn:'সম্পন্ন ✅', joinBtn:'📢 জয়েন', verBtn:'✅ ভেরিফাই', verDone:'ভেরিফাইড ✅',
    tgHint:'টেলিগ্রাম জয়েন টাস্ক • আগে জয়েন হয়ে তারপর ভেরিফাই করুন', step:'ধাপ',
    navHome:'হোম', navMovie:'মুভি', navSeries:'সিরিজ', navFav:'সেভ', navTools:'টুলস', navUpc:'আপকামিং', navProf:'প্রোফাইল',
    welTitle:`👋 স্বাগতম<br>${siteName} বটে!`, welVoice:'🔊 স্বাগতম ভয়েস শুনুন',
    wel1:'🎬 এখানে পাবেন হাজারো মুভি, ওয়েব সিরিজ, নাটক ও অ্যানিমে।',
    wel2:'🔍 পছন্দের মুভি খুঁজতে ইংরেজি বা বাংলায় সার্চ করুন।',
    wel3:'🎵 সাউন্ড সমস্যা হলে VLC Player বা MX Player দিয়ে প্লে করুন।',
    wel4:'📥 কোনো মুভি না পেলে সার্চ বা প্রোফাইল থেকে রিকোয়েস্ট পাঠান।',
    wel5:'🍿 শুভ দর্শন! ❤️',
    ageH:'বয়স নিশ্চিতকরণ', ageP:'এই সেকশনের কনটেন্ট শুধুমাত্র <b style="color:#00d4ff;">১৮ বছর বা তার বেশি বয়সীদের</b> জন্য।',
    ageW:'⚠️ আপনার বয়স ১৮+ না হলে এই ক্যাটাগরিতে প্রবেশ করবেন না।',
    ageY:'✅ হ্যাঁ, আমার বয়স ১৮+ বছর', ageN:'❌ না, ফিরে যান',
    unlockH:'ফাইল আনলক করুন', unlockP:'অ্যাড শেষ না হওয়া পর্যন্ত ব্যাক করবেন না, নইলে পুনরায় অ্যাড দেখতে হবে:',
    adH:'🚀 অ্যাড ভেরিফিকেশন', adMsg:'সময় শেষ না হওয়া পর্যন্ত ব্যাক করবেন না, নইলে কোনো কয়েন/ভিডিও পাবেন না।',
    adCancel:'⚠️ সময়ের আগেই ব্যাক করেছেন! টাইমার বন্ধ হয়েছে, নতুন অ্যাড দেখতে Retry চাপুন।', adContinue:'✅ এগিয়ে যান', adRetry:'🔗 পুনরায় নতুন অ্যাড দেখুন',
    adBrowser:'🔒 ওয়েবঅ্যাপ অ্যাড ব্রাউজার', adLoading:'⏳ অ্যাড লোড হচ্ছে, অপেক্ষা করুন...',
    autoPub:'অটো আপলোড নির্ধারিত'
  },
  hi:{
    loading:'मूवी और सीरीज़ लोड हो रही हैं...',
    searchPh:'🔍 मूवी या सीरीज़ खोजें (English / বাংলা / हिन्दी)...',
    recentSearch:'🕒 हाल की खोज', clear:'🗑 साफ़ करें',
    ytEmptyHint:'कोई भी अक्षर (जैसे: A) लिखते ही मूवी और सीरीज़ लाइव दिखेंगी...',
    all:'सभी', allLangs:'सभी भाषाएँ',
    catalogBtn:'📋 अपलोड की गई मूवी और सीरीज़ लिस्ट (साल के अनुसार)',
    catalogHdr:'📋 साल के अनुसार मूवी और सीरीज़ लिस्ट',
    allYears:'सभी साल', other:'अन्य',
    topAll:'🔥 टॉप मूवी और सीरीज़ (सबसे ज़्यादा व्यूज़)', topMov:'🔥 टॉप मूवी (ज़्यादा व्यूज़)', topSer:'🔥 टॉप सीरीज़ (ज़्यादा व्यूज़)',
    badgeNew:'🆕 नया', badgeMov:'🎬 मूवी', badgeSer:'📺 सीरीज़', badgeVip:'💎 वीआईपी',
    badgeSaved:'🔖 सेव्ड', badgeWatched:'🕒 देखा गया', badgeUpc:'📅 आने वाली', badgePromo:'⭐ प्रोमो',
    watchNow:'अभी देखें', loadMore:'⬇️ और 10 लोड करें (+10)', remaining:'बाकी',
    recent:'अभी', minAgo:'मिनट पहले', hrAgo:'घंटे पहले',
    tapView:'🔞 देखने के लिए पोस्टर पर टैप करें', tapReveal:'🔞 देखने के लिए टैप करें',
    notFoundT:'😕 इस नाम से कोई मूवी या सीरीज़ नहीं मिली!',
    notFoundSub:'गलत नाम लिखा है या अभी अपलोड नहीं हुई? नीचे से एडमिन को रिक्वेस्ट भेजें:',
    reqBtn:'📥 एडमिन को रिक्वेस्ट भेजें', reqPh:'मूवी / सीरीज़ का नाम...',
    detHdr:'✨ वीडियो विवरण', like:'लाइक', liked:'लाइक्ड', dl:'डाउनलोड', views:'व्यूज़', save:'सेव', saved:'सेव्ड', cmts:'कमेंट्स',
    tipBan:'💡 आसानी से डाउनलोड करने के लिए नीचे बटन दबाएं',
    disclaimer:'⚠️ अस्वीकरण: हम अपनी साइट पर कोई फ़ाइल होस्ट नहीं करते हैं। सभी फ़ाइलें इंटरनेट की थर्ड-पार्टी साइटों और सार्वजनिक स्रोतों से एकत्र की गई हैं।',
    tutShow:'❓ मदद चाहिए? ट्यूटोरियल देखें', tutHide:'🔼 ट्यूटोरियल छुपाएं',
    tutLoad:'⏳ ट्यूटोरियल वीडियो लोड हो रहा है...', tutErr:'⚠️ लोड होने में समय लग रहा है, या नीचे टेलीग्राम में पाएं।',
    tutTg:'📲 टेलीग्राम में ट्यूटोरियल वीडियो पाएं',
    selLang:'🌐 भाषा चुनें', selLangHint:'👆 डाउनलोड लिंक देखने के लिए ऊपर भाषा चुनें।',
    selSsn:'📦 सीज़न चुनें', selEp:'🎬 एपिसोड्स', selQual:'🎞 क्वालिटी चुनें', dlMov:'⬇️ मूवी डाउनलोड करें',
    noEpLang:'इस भाषा में अभी कोई एपिसोड नहीं है।', noQLang:'इस भाषा में अभी कोई क्वालिटी नहीं है।',
    rateIt:'रेटिंग दें:', cmtPh:'कमेंट लिखें...', noCmts:'अभी कोई कमेंट नहीं है।',
    favH:'🔖 सेव्ड पसंदीदा', histH:'🕒 देखने का इतिहास', noFav:'कोई पसंदीदा वीडियो सेव नहीं है!', noHist:'कोई देखने का इतिहास नहीं है!',
    toolsH:'🛠️ स्मार्ट टूल्स', toolsSub:'सभी ज़रूरी टूल्स एक जगह ✨', toolsPh:'🔍 टूल खोजें (जैसे: Age, BMI, QR)...',
    ts1:'कुल टूल्स', ts2:'नए जोड़े गए', ts3:'मुफ़्त उपयोग',
    upcH:'📅 आने वाले अपलोड शेड्यूल', promoH:'⭐ विशेष प्रमोशन', noUpc:'कोई आने वाला शेड्यूल नहीं है!', release:'रिलीज़',
    regMem:'👤 रेगुलर मेंबर', premMem:'💎 प्रीमियम मेंबर', expiry:'समाप्ति', coins:'कॉइन',
    popCardT:'⏰ Timer Coin (घड़ी और विज्ञापन)', popCardSub:'घड़ी पर क्लिक करें, विज्ञापन देखें और कॉइन कमाएं!', popStart:'शुरू करें ❯',
    popPaused:'⏸️ टाइमर रुक गया है! फिर से शुरू करने के लिए नीचे विज्ञापन पर क्लिक करें:', popRunning:'⏳ टाइमर चल रहा है — नीचे दिए विज्ञापन देखें...',
    popResume:'▶️ विज्ञापन पर क्लिक कर टाइमर शुरू करें', popClaim:'🎉 कॉइन क्लेम करें', popDone:'✅ समय पूरा हुआ! नीचे क्लिक करके कॉइन लें:',
    refH:`🎁 रेफर करें और कमाएं (${refCoinVal} कॉइन)`, copy:'कॉपी', reqH:'📥 मूवी / सीरीज़ रिक्वेस्ट', send:'भेजें',
    redH:'🎟 रिडीम कोड', redeem:'रिडीम', vipH:'👑 वीआईपी / कॉइन खरीदें',
    ptabCoin:'कॉइन से', ptabBkash:'बिकाश कॉइन', ptabUsd:'यूएसडी कॉइन', exchange:'बदलें', buyNow:'खरीदें',
    noPkg:'इस श्रेणी में कोई पैकेज उपलब्ध नहीं है।',
    spinTitle:'🎡 डेली स्पिन', taskTitle:'📱 डेली टास्क', spinBtn:'स्पिन और कमाएं', taskBtn:'टास्क पूरा करें',
    compBtn:'पूरा करें', doneBtn:'पूर्ण ✅', joinBtn:'📢 जॉइन', verBtn:'✅ वेरिफाई', verDone:'वेरिफाइड ✅',
    tgHint:'टेलीग्राम जॉइन टास्क • वेरिफाई से पहले जॉइन करें', step:'चरण',
    navHome:'होम', navMovie:'मूवी', navSeries:'सीरीज़', navFav:'पसंद', navTools:'टूल्स', navUpc:'आने वाली', navProf:'प्रोफ़ाइल',
    welTitle:`👋 स्वागत है<br>${siteName} बॉट में!`, welVoice:'🔊 स्वागत आवाज़ सुनें',
    wel1:'🎬 यहाँ हज़ारों मूवी, वेब सीरीज़, ड्रामा और एनीमे देखें।',
    wel2:'🔍 पसंदीदा मूवी खोजने के लिए सर्च का उपयोग करें।',
    wel3:'🎵 आवाज़ की समस्या हो तो VLC या MX Player में चलाएं।',
    wel4:'📥 कोई मूवी न मिले तो सर्च या प्रोफ़ाइल से रिक्वेस्ट भेजें।',
    wel5:'🍿 देखने का आनंद लें! ❤️',
    ageH:'आयु सत्यापन', ageP:'इस सेक्शन की सामग्री केवल <b style="color:#00d4ff;">18+ वर्ष</b> के उपयोगकर्ताओं के लिए है।',
    ageW:'⚠️ यदि आपकी उम्र 18 से कम है तो प्रवेश न करें।',
    ageY:'✅ हाँ, मेरी उम्र 18+ वर्ष है', ageN:'❌ नहीं, वापस जाएं',
    unlockH:'फ़ाइल अनलॉक करें', unlockP:'विज्ञापन समाप्त होने से पहले वापस न जाएं:',
    adH:'🚀 विज्ञापन सत्यापन', adMsg:'टाइमर समाप्त होने से पहले वापस न जाएं, अन्यथा कोई कॉइन/वीडियो नहीं मिलेगा।',
    adCancel:'⚠️ समय से पहले वापस आए! टाइमर बंद है, नया विज्ञापन देखने के लिए Retry दबाएं।', adContinue:'✅ आगे बढ़ें', adRetry:'🔗 फिर से नया विज्ञापन देखें',
    adBrowser:'🔒 वेबऐप विज्ञापन ब्राउज़र', adLoading:'⏳ विज्ञापन लोड हो रहा है...',
    autoPub:'ऑटो-अपलोड निर्धारित'
  }
};
function T(k){return (I18N[siteLang]||I18N.en)[k]||I18N.en[k]||k;}

const WORD_TR={
  'movie':{bn:'মুভি',hi:'मूवी'},'movies':{bn:'মুভিজ',hi:'मूवीज़'},'series':{bn:'সিরিজ',hi:'सीरीज़'},
  'action':{bn:'অ্যাকশন',hi:'एक्शन'},'comedy':{bn:'কমেডি',hi:'कॉमेडी'},'drama':{bn:'ড্রামা',hi:'ड्रामा'},
  'horror':{bn:'হরর',hi:'हॉरर'},'thriller':{bn:'থ্রিলার',hi:'थ्रिलर'},'romantic':{bn:'রোমান্টিক',hi:'रोमांटिक'},
  'romance':{bn:'রোমান্স',hi:'रोमांस'},'crime':{bn:'ক্রাইম',hi:'क्राइम'},'anime':{bn:'অ্যানিমে',hi:'एनीमे'},
  'bangla':{bn:'বাংলা',hi:'बांग्ला'},'bengali':{bn:'বাংলা',hi:'बंगाली'},'hindi':{bn:'হিন্দি',hi:'हिन्दी'},
  'english':{bn:'ইংরেজি',hi:'अंग्रेज़ी'},'dubbed':{bn:'ডাবড',hi:'डब्ड'},'tamil':{bn:'তামিল',hi:'तमिल'},
  'telugu':{bn:'তেলেগু',hi:'तेलुगु'},'korean':{bn:'কোরিয়ান',hi:'कोरियन'},'adult':{bn:'অ্যাডাল্ট',hi:'एडल्ट'},
  'point':{bn:'পয়েন্ট',hi:'पॉइंट'},'bachelor':{bn:'ব্যাচেলর',hi:'बैचलर'},'season':{bn:'সিজন',hi:'सीज़न'},
  'episode':{bn:'এপিসোড',hi:'एपिसोड'},'part':{bn:'পার্ট',hi:'पार्ट'},'chapter':{bn:'চ্যাপ্টার',hi:'चैप्टर'},
  'king':{bn:'কিং',hi:'किंग'},'love':{bn:'লাভ',hi:'लव'},'war':{bn:'ওয়ার',hi:'वॉर'},'man':{bn:'ম্যান',hi:'मैन'},
  'dark':{bn:'ডার্ক',hi:'डार्क'},'night':{bn:'নাইট',hi:'नाइट'},'house':{bn:'হাউস',hi:'हाउस'},
  'pushpa':{bn:'পুষ্পা',hi:'पुष्पा'},'pathaan':{bn:'পাঠান',hi:'पठान'},'jawan':{bn:'জওয়ান',hi:'जवान'},
  'toofan':{bn:'তুফান',hi:'तूफ़ान'},'kgf':{bn:'কেজিএফ',hi:'केजीएफ'},'rrr':{bn:'আরআরআর',hi:'आरआरआर'},
  'bahubali':{bn:'বাহুবলী',hi:'बाहुबली'},'baahubali':{bn:'বাহুবলী',hi:'बाहुबली'},
  'avengers':{bn:'অ্যাভেঞ্জার্স',hi:'एवेंजर्स'},'spider':{bn:'স্পাইডার',hi:'स्पाइडर'},'iron':{bn:'আয়রন',hi:'आयरन'},
  'batman':{bn:'ব্যাটম্যান',hi:'बैटमैन'},'superman':{bn:'সুপারম্যান',hi:'सुपरमैन'},'joker':{bn:'জোকার',hi:'जोकर'},
  'deadpool':{bn:'ডেডপুল',hi:'डेडपूल'},'avatar':{bn:'অবতার',hi:'अवतार'},'titanic':{bn:'টাইটানিক',hi:'टाइटैनिक'},
  'coming':{bn:'আসছে',hi:'आ रहा है'},'soon':{bn:'শীঘ্রই',hi:'जल्द'},'all':{bn:'সব',hi:'सभी'},
  'full':{bn:'ফুল',hi:'फुल'},'new':{bn:'নতুন',hi:'नया'},'special':{bn:'স্পেশাল',hi:'स्पेशल'},
  'the':{bn:'দ্য',hi:'द'},'of':{bn:'অফ',hi:'ऑफ'},'and':{bn:'অ্যান্ড',hi:'एंड'},'in':{bn:'ইন',hi:'इन'}
};

function latinToScriptWord(w, target){
  const lw=w.toLowerCase();
  if(WORD_TR[lw]&&WORD_TR[lw][target])return WORD_TR[lw][target];
  if(!/^[a-z]+$/i.test(w))return w;
  const bnDig=[['sh','শ'],['ch','চ'],['th','থ'],['kh','খ'],['ph','ফ'],['bh','ভ'],['gh','ঘ'],['dh','ধ'],['jh','ঝ'],['ng','ং'],['oo','উ'],['ee','ই'],['aa','আ']];
  const bnMap={a:'আ',b:'ব',c:'ক',d:'দ',e:'এ',f:'ফ',g:'গ',h:'হ',i:'ই',j:'জ',k:'ক',l:'ল',m:'ম',n:'ন',o:'ও',p:'প',q:'ক',r:'র',s:'স',t:'ট',u:'উ',v:'ভ',w:'ও',x:'ক্স',y:'ই',z:'জ'};
  const bnVow={a:'া',e:'ে',i:'ি',o:'ো',u:'ু'};
  const hiDig=[['sh','श'],['ch','च'],['th','थ'],['kh','ख'],['ph','फ'],['bh','भ'],['gh','घ'],['dh','ध'],['jh','झ'],['ng','ंग'],['oo','ऊ'],['ee','ई'],['aa','आ']];
  const hiMap={a:'अ',b:'ब',c:'क',d:'द',e:'ए',f:'फ',g:'ग',h:'ह',i:'इ',j:'ज',k:'क',l:'ल',m:'म',n:'न',o:'ओ',p:'प',q:'क',r:'र',s:'स',t:'ट',u:'उ',v:'व',w:'व',x:'क्स',y:'य',z:'ज़'};
  const hiVow={a:'ा',e:'े',i:'ि',o:'ो',u:'ु'};
  const digs=target==='bn'?bnDig:hiDig;
  const cmap=target==='bn'?bnMap:hiMap;
  const vmap=target==='bn'?bnVow:hiVow;
  let out='', prevCons=false, i=0;
  while(i<lw.length){
    let matched=false;
    for(const [dg,rep] of digs){
      if(lw.startsWith(dg,i)){
        out+=rep; prevCons=!(dg==='oo'||dg==='ee'||dg==='aa'); i+=dg.length; matched=true; break;
      }
    }
    if(matched)continue;
    const ch=lw[i];
    if(prevCons&&vmap[ch]){out+=vmap[ch];prevCons=false;}
    else{out+=(cmap[ch]||ch);prevCons=!'aeiou'.includes(ch);}
    i++;
  }
  return out;
}

function trPostText(txt){
  const s=String(txt||'');
  if(!s||siteLang==='en')return s;
  return s.replace(/[A-Za-z]+/g,w=>latinToScriptWord(w,siteLang));
}
function trTagText(txt){
  const s=String(txt||'').trim();
  if(!s||siteLang==='en')return s;
  return s.split(',').map(part=>part.trim().replace(/[A-Za-z]+/g,w=>latinToScriptWord(w,siteLang))).join(', ');
}

function setSiteLang(l){
  siteLang=l;
  localStorage.setItem('site_ui_lang',l);
  applySiteTranslations();
}

function applySiteTranslations(){
  document.querySelectorAll('.ui-lang-b').forEach(b=>b.classList.toggle('active',b.getAttribute('data-uil')===siteLang));
  const setTxt=(id,val)=>{const el=document.getElementById(id);if(el)el.innerText=val;};
  const setHtml=(id,val)=>{const el=document.getElementById(id);if(el)el.innerHTML=val;};
  setTxt('spl-sub',T('loading'));
  const si=document.getElementById('search-inp');if(si)si.placeholder=T('searchPh');
  setTxt('sh-title',T('recentSearch'));
  setTxt('sh-clr-btn',T('clear'));
  setTxt('cat-btn-lbl',T('catalogBtn'));
  setTxt('cat-pg-hdr',T('catalogHdr'));
  setTxt('det-hdr-t',T('detHdr'));
  setTxt('det-blur-txt',T('tapReveal'));
  setTxt('lbl-like-s',T('like')); setTxt('lbl-dl-s',T('views')); setTxt('lbl-cmt-s',T('cmts'));
  setTxt('det-tip-ban',T('tipBan'));
  setTxt('det-disclaimer',T('disclaimer'));
  const box=document.getElementById('inline-tut-box');
  setTxt('tut-toggle-btn',(box&&box.style.display==='block')?T('tutHide'):T('tutShow'));
  setTxt('tut-tg-btn',T('tutTg'));
  setTxt('btn-dl-main','⬇️ '+T('dl'));
  setTxt('lbl-rate-it',T('rateIt')); setTxt('lbl-cmts-h',T('cmts'));
  const ci=document.getElementById('cmt-inp');if(ci)ci.placeholder=T('cmtPh');
  setTxt('fav-sec-h',T('favH')); setTxt('hist-sec-h',T('histH')); setTxt('hist-clr-btn',T('clear'));
  setTxt('tools-h',T('toolsH')); setTxt('tools-sub',T('toolsSub'));
  const ts=document.getElementById('tool-search');if(ts)ts.placeholder=T('toolsPh');
  setTxt('ts-1',T('ts1')); setTxt('ts-2',T('ts2')); setTxt('ts-3',T('ts3'));
  setTxt('upc-sec-h',T('upcH')); setTxt('promo-sec-h',T('promoH'));
  setTxt('lbl-coins-u',T('coins'));
  setTxt('pop-card-t',T('popCardT')); setTxt('pop-card-sub',T('popCardSub')); setTxt('pop-card-btn',T('popStart'));
  setTxt('ref-h',T('refH')); setTxt('ref-copy-btn',T('copy'));
  setTxt('req-h',T('reqH')); setTxt('req-send-btn',T('send'));
  setTxt('red-h',T('redH')); setTxt('red-btn',T('redeem'));
  setTxt('vip-h',T('vipH'));
  setTxt('ptab-coin',T('ptabCoin')); setTxt('ptab-bkash',T('ptabBkash')); setTxt('ptab-usd',T('ptabUsd'));
  document.querySelectorAll('.pkg-ex-btn').forEach(b=>b.innerText=T('exchange'));
  document.querySelectorAll('.pkg-buy-btn').forEach(b=>b.innerText=T('buyNow'));
  setTxt('nav-t-home',T('navHome')); setTxt('nav-t-movie',T('navMovie')); setTxt('nav-t-series',T('navSeries'));
  setTxt('nav-t-fav',T('navFav')); setTxt('nav-t-tools',T('navTools')); setTxt('nav-t-upc',T('navUpc')); setTxt('nav-t-prof',T('navProf'));
  setHtml('wel-h',T('welTitle')); setTxt('wel-voice-btn',T('welVoice')); setTxt('wel-ok-btn','OK ✅');
  setHtml('wel-items',[1,2,3,4,5].map(n=>`<div class="wel-item">${T('wel'+n)}</div>`).join(''));
  setTxt('age-h',T('ageH')); setHtml('age-p',T('ageP')); setTxt('age-w',T('ageW')); setTxt('age-yes',T('ageY')); setTxt('age-no',T('ageN'));
  setTxt('unlock-h',T('unlockH')); setTxt('unlock-p',T('unlockP'));
  setTxt('ad-m-h',T('adH')); setTxt('ad-status-msg',T('adMsg')); setTxt('ad-action-btn',T('adContinue')); setTxt('ad-retry-btn',T('adRetry'));
  setTxt('inapp-ad-ttl',T('adBrowser')); setTxt('inapp-ad-loader',T('adLoading'));
  const mq=document.getElementById('marquee-txt');if(mq)mq.innerText=trPostText(defaultMarquee);

  renderFilters();
  renderTopSlider();
  renderFeed();
  renderFavs();
  renderUpcoming();
  if(document.getElementById('page-catalog').classList.contains('active'))renderYearCatalog();
  if(document.getElementById('page-details').classList.contains('active')&&curFile){
    document.getElementById('det-title').innerText=trPostText(curFile.title);
    renderSelectors();
    renderComments();
  }
  if(document.getElementById('page-tools').classList.contains('active'))renderTools();
  if(document.getElementById('page-profile').classList.contains('active')){applyUserStateUI();if(earnState)renderEarnUI();}
}

/* === BANGLA / HINDI TO ENGLISH PHONETIC SEARCH + 1-CHARACTER LIVE SEARCH === */
const BN_MAP={'অ':'o','আ':'a','ই':'i','ঈ':'i','উ':'u','ঊ':'u','ঋ':'ri','এ':'e','ঐ':'oi','ও':'o','ঔ':'ou','া':'a','ি':'i','ী':'i','ু':'u','ূ':'u','ৃ':'ri','ে':'e','ৈ':'oi','ো':'o','ৌ':'ou','্':'','ং':'ng','ঃ':'h','ঁ':'n','ক':'k','খ':'kh','গ':'g','ঘ':'gh','ঙ':'ng','চ':'ch','ছ':'ch','জ':'j','ঝ':'jh','ঞ':'n','ট':'t','ঠ':'th','ড':'d','ঢ':'dh','ণ':'n','ত':'t','থ':'th','দ':'d','ধ':'dh','ন':'n','প':'p','ফ':'f','ব':'b','ভ':'v','ম':'m','য':'j','র':'r','ল':'l','শ':'sh','ষ':'sh','স':'s','হ':'h','ড়':'r','ঢ়':'rh','য়':'y','ৎ':'t','০':'0','১':'1','২':'2','৩':'3','৪':'4','৫':'5','৬':'6','৭':'7','৮':'8','৯':'9'};
const HI_MAP={'अ':'a','आ':'a','इ':'i','ई':'i','उ':'u','ऊ':'u','ए':'e','ऐ':'ai','ओ':'o','औ':'au','ा':'a','ि':'i','ी':'i','ु':'u','ू':'u','े':'e','ै':'ai','ो':'o','ौ':'au','्':'','ं':'n','ः':'h','ँ':'n','क':'k','ख':'kh','ग':'g','घ':'gh','च':'ch','छ':'ch','ज':'j','झ':'jh','ट':'t','ठ':'th','ड':'d','ढ':'dh','ण':'n','त':'t','थ':'th','द':'d','ध':'dh','न':'n','प':'p','फ':'f','ब':'b','भ':'bh','म':'m','य':'y','र':'r','ल':'l','व':'v','श':'sh','ष':'sh','स':'s','ह':'h'};
const PHON_WORDS={'মুভি':'','সিরিজ':'','নাটক':'','ফিল্ম':'','ফুল':'','ডাউনলোড':'','বাংলা':'','হিন্দি':'','পয়েন্ট':'point','ব্যাচেলর':'bachelor','সিজন':'season','এপিসোড':'episode','ম্যান':'man','কিং':'king','লাভ':'love','ওয়ার':'war','হাউস':'house','স্পাইডার':'spider','আয়রন':'iron','পুষ্পা':'pushpa','পুস্পা':'pushpa','পাঠান':'pathaan','জওয়ান':'jawan','তুফান':'toofan','প্রিয়তমা':'priyotoma','কেজিএফ':'kgf','আরআরআর':'rrr','বাহুবলী':'bahubali','দঙ্গল':'dangal','অ্যাভেঞ্জার্স':'avengers','এভেঞ্জার্স':'avengers','টাইটানিক':'titanic','অবতার':'avatar','জোকার':'joker','ব্যাটম্যান':'batman','সুপারম্যান':'superman','ডেডপুল':'deadpool','मूवी':'','सीरीज़':'','सीरीज':'','पुष्पा':'pushpa','पठान':'pathaan','जवान':'jawan','बाहुबली':'bahubali','दंगल':'dangal'};

function toLatinQuery(q){
  let s=String(q||'').trim().toLowerCase();
  for(const [k,v] of Object.entries(PHON_WORDS)){if(s.includes(k))s=s.split(k).join(' '+v+' ');}
  s=s.replace(/ক্ষ/g,'kh').replace(/জ্ঞ/g,'g');
  let out='';
  for(const ch of s){out+=(BN_MAP[ch]!==undefined?BN_MAP[ch]:(HI_MAP[ch]!==undefined?HI_MAP[ch]:ch));}
  return out.replace(/[^a-z0-9\s]/g,' ').replace(/\s+/g,' ').trim();
}
function skelStr(s){
  return String(s||'').toLowerCase().replace(/[^a-z0-9]/g,'').replace(/ph/g,'f').replace(/bh/g,'v').replace(/oo/g,'u').replace(/ee/g,'i').replace(/aa/g,'a').replace(/[aeiouy]+/g,'').replace(/(.)\1+/g,'$1');
}
function fileMatchScore(f, rawQ){
  const q=String(rawQ||'').trim().toLowerCase();
  if(!q)return 1;
  const t=(f.title||'').toLowerCase(), n=(f.name||'').toLowerCase(), cats=getFileCats(f).join(' ').toLowerCase();
  if(n.startsWith(q)||t.startsWith(q))return 100;
  const words=(n+' '+t).split(/\s+/);
  if(words.some(w=>w.startsWith(q)))return 90;
  if(q.length===1){
    const qLat=toLatinQuery(q);
    if(qLat&&(n.startsWith(qLat)||t.startsWith(qLat)||words.some(w=>w.startsWith(qLat))))return 85;
    if(t.includes(q)||n.includes(q))return 60;
    if(qLat&&(t.includes(qLat)||n.includes(qLat)))return 55;
    return 0;
  }
  if(t.includes(q)||n.includes(q)||cats.includes(q))return 80;
  const qLat=toLatinQuery(q);
  if(qLat.length>=1){
    const tLat=toLatinQuery(t);
    if(tLat.startsWith(qLat))return 75;
    if(tLat.includes(qLat))return 70;
    const qTokens=qLat.split(' ').filter(Boolean);
    if(qTokens.length&&qTokens.every(tok=>tLat.includes(tok)||skelStr(tLat).includes(skelStr(tok))))return 65;
    const qSk=skelStr(qLat), tSk=skelStr(tLat);
    if(qSk.length>=3&&tSk.includes(qSk))return 50;
  }
  return 0;
}

function brandBadgeHtml(){return brandName?`<div class="brand-mark">${brandName}</div>`:'';}
function getFileCats(f){
  if(!f)return ['All'];
  if(Array.isArray(f.categories)&&f.categories.length)return f.categories;
  const c=(f.category||'All').trim();
  if(!c||c==='All')return ['All'];
  return c.split(',').map(x=>x.trim()).filter(Boolean);
}
function isAdult(f){return getFileCats(f).some(c=>c.includes('18'));}
function getFileYearNum(f){
  if(f.year&&/^\d{4}$/.test(String(f.year).trim()))return parseInt(f.year,10);
  const m=String(f.title||'').match(/\b(19\d{2}|20\d{2})\b/);
  return m?parseInt(m[1],10):0;
}
function sortFilesByYearName(arr){
  return [...arr].sort((a,b)=>{
    const ya=getFileYearNum(a), yb=getFileYearNum(b);
    if(yb!==ya)return yb-ya;
    return String(a.name||a.title||'').localeCompare(String(b.name||b.title||''),undefined,{sensitivity:'base'});
  });
}

function ensureZoneSdk(zid){
  return new Promise((resolve)=>{
    if(!zid)return resolve(false);
    if(typeof window['show_'+zid]==='function')return resolve(true);
    let s=document.querySelector(`script[data-zone="${zid}"]`);
    if(!s){
      s=document.createElement('script');
      s.src='https://libtl.com/sdk.js';
      s.setAttribute('data-zone',zid);
      s.setAttribute('data-sdk','show_'+zid);
      s.async=true;
      document.head.appendChild(s);
    }
    let tries=0;
    const iv=setInterval(()=>{
      tries++;
      if(typeof window['show_'+zid]==='function'){clearInterval(iv);resolve(true);}
      else if(tries>=25){clearInterval(iv);resolve(false);}
    },200);
  });
}

document.addEventListener('click',function(e){
  const btn=e.target.closest('button,.cat-pill,.lang-pill,.watch-pill,.q-btn,.s-tab,.unlock-opt,.tut-lang-pill,.lang-big-btn');
  if(!btn)return;
  const r=document.createElement('span'); r.className='ripple-fx';
  const rect=btn.getBoundingClientRect(), sz=Math.max(rect.width,rect.height);
  r.style.width=r.style.height=sz+'px';
  r.style.left=(e.clientX-rect.left-sz/2)+'px'; r.style.top=(e.clientY-rect.top-sz/2)+'px';
  btn.appendChild(r); setTimeout(()=>r.remove(),480);
});

let userId=123456789, userFullName='User', userPhotoUrl='';
const urlP=new URLSearchParams(window.location.search);
if(tg?.initDataUnsafe?.user){
  const u=tg.initDataUnsafe.user;
  userId=u.id;
  localStorage.setItem("tg_user_id",userId);
  userFullName=(u.first_name+" "+(u.last_name||"")).trim()||'User';
  userPhotoUrl=u.photo_url||'';
  document.getElementById('u-name').innerText=userFullName;
  document.getElementById('nav-av').innerText=userFullName.slice(0,2).toUpperCase();
  if(userPhotoUrl)document.getElementById('u-pic').src=userPhotoUrl;
  else document.getElementById('u-pic').src=`/api/avatar/${userId}?n=${encodeURIComponent(userFullName)}`;
}else if(urlP.get('uid')){
  userId=parseInt(urlP.get('uid'));
  localStorage.setItem("tg_user_id",userId);
}else if(localStorage.getItem("tg_user_id")){
  userId=parseInt(localStorage.getItem("tg_user_id"));
}
document.getElementById('u-id').innerText=userId;
document.getElementById('ref-inp').value=`https://t.me/${botUsername}?start=${userId}`;
if(!userPhotoUrl)document.getElementById('u-pic').src=`/api/avatar/${userId}?n=${encodeURIComponent(userFullName)}`;

let welcomeVoicePlayed=false;
function getWelcomePhrase(){let cn=siteName.replace(/\bbot\b/gi,'').trim()||siteName;return `Welcome to our ${cn} Bot`;}
function playWelcomeVoice(forceReplay){
  if(welcomeVoicePlayed&&!forceReplay)return;
  welcomeVoicePlayed=true;
  const aud=document.getElementById('welcome-audio');
  if(!aud.getAttribute('src'))aud.src=`/api/welcome_audio?v=${siteNameHash}`;
  aud.currentTime=0;
  aud.play().catch(()=>{
    welcomeVoicePlayed=false;
    try{
      if('speechSynthesis' in window){
        window.speechSynthesis.cancel();
        const u=new SpeechSynthesisUtterance(getWelcomePhrase());
        u.lang='en-US'; u.rate=0.96;
        window.speechSynthesis.speak(u);
        welcomeVoicePlayed=true;
      }
    }catch(e){}
  });
}
function ensureWelcomeVoice(){if(!welcomeVoicePlayed)playWelcomeVoice(false);}
function maybeShowWelcome(){
  if(!sessionStorage.getItem('wel_seen')){
    document.getElementById('welcome-modal').style.display='flex';
    setTimeout(()=>playWelcomeVoice(false),250);
    document.addEventListener('pointerdown',()=>ensureWelcomeVoice(),{once:true});
  }
}
function closeWelcome(){ensureWelcomeVoice();sessionStorage.setItem('wel_seen','1');document.getElementById('welcome-modal').style.display='none';}

let userState=initialUserState||{balance:0,is_premium:false,expiry:null,history:[],favorites:[],search_history:[],unlocked_files:{}};
let searchHistory=[];
try{searchHistory=JSON.parse(localStorage.getItem('sh_'+userId)||'[]');}catch(e){searchHistory=[];}
if(Array.isArray(userState.search_history)&&userState.search_history.length)searchHistory=userState.search_history;

let activeCat='All',activeLang='All',activeType='all',pendingCat=null,curFile=null,curSeasonIdx=0,curSelectedLang=null,feedLimit=10,lastFilteredLen=0;
let catalogType='all', catalogYear='All';
let blurTimers={}, detBlurTimer=null, curTutId=(tutorialsList.length?tutorialsList[0]._id:'default');

function openTgLink(u){
  if(!u)return;
  try{
    if(tg&&tg.openTelegramLink&&/^https?:\/\/(t\.me|telegram\.me)\//i.test(u)){tg.openTelegramLink(u);return;}
    if(tg&&tg.openLink){tg.openLink(u);return;}
  }catch(e){}
  window.open(u,'_blank')||(window.location.href=u);
}

function applyUserStateUI(){
  document.getElementById('hdr-bal').innerText=userState.balance||0;
  document.getElementById('u-bal').innerText=userState.balance||0;
  if(userState.is_premium){
    document.getElementById('u-prem-status').innerHTML=T('premMem');
    document.getElementById('u-prem-status').style.background='#ede9fe';
    document.getElementById('u-prem-status').style.color='#5b21b6';
    document.getElementById('u-prem-exp').innerText=T('expiry')+': '+(userState.expiry||'');
  } else {
    document.getElementById('u-prem-status').innerHTML=T('regMem');
  }
  if(Array.isArray(userState.search_history)&&userState.search_history.length){
    searchHistory=userState.search_history;
    try{localStorage.setItem('sh_'+userId,JSON.stringify(searchHistory));}catch(e){}
    renderSearchHistory();
  }
  renderFavs();
}
async function loadUser(){
  try{
    const r=await fetch('/api/user/'+userId+'?_t='+Date.now(),{
      method:userFullName!=='User'?'POST':'GET',
      headers:userFullName!=='User'?{'Content-Type':'application/json'}:{},
      body:userFullName!=='User'?JSON.stringify({full_name:userFullName,photo_url:userPhotoUrl}):undefined,
      cache:'no-store'
    });
    userState=await r.json();
    applyUserStateUI();
  }catch(e){}
}

function hideSplash(){
  const sp=document.getElementById('app-splash');
  if(!sp||sp.classList.contains('hide'))return;
  document.body.classList.add('ready');
  sp.classList.add('hide');
  setTimeout(()=>{sp.style.display='none';maybeShowWelcome();},260);
}

async function hydrateAppFast(){
  const safety=setTimeout(hideSplash,4200);
  try{
    applySiteTranslations();
    if(allFiles.length>0)setTimeout(hideSplash,300);
    const r=await fetch('/api/home_data?uid='+userId+'&_t='+Date.now(),{cache:'no-store'});
    const d=await r.json();
    if(Array.isArray(d.files)){
      allFiles=sortFilesByYearName(d.files);
      renderTopSlider();
      renderFeed();
      renderFavs();
    }
    if(d.ad_browser)adConfig.ad_browser=d.ad_browser;
    if(d.user){
      userState=d.user;
      applyUserStateUI();
    }
    if(userFullName!=='User'||userPhotoUrl){
      fetch('/api/user/'+userId,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({full_name:userFullName,photo_url:userPhotoUrl})}).catch(()=>{});
    }
  }catch(e){}
  clearTimeout(safety);
  hideSplash();
  setTimeout(()=>{
    try{
      const l=document.createElement('link');
      l.rel='stylesheet';
      l.href='https://fonts.googleapis.com/css2?family=Hind+Siliguri:wght@400;500;600;700&display=swap';
      document.head.appendChild(l);
      (zoneIds||[]).forEach(z=>ensureZoneSdk(z));
    }catch(e){}
  },700);
}

/* === YOUTUBE-STYLE SEARCH BAR + CROSS BUTTON + 1-LETTER LIVE SEARCH === */
function updateSearchUIMode(){
  const drawer=document.getElementById('search-drawer');
  const inp=document.getElementById('search-inp');
  const clrBtn=document.getElementById('search-clear-btn');
  if(!drawer||!inp)return;
  const isOpen=drawer.classList.contains('open');
  const val=inp.value.trim();
  if(clrBtn)clrBtn.style.display=inp.value.length>0?'flex':'none';
  if(isOpen && !val){
    document.body.classList.add('yt-search-idle');
    renderSearchHistory();
  } else {
    document.body.classList.remove('yt-search-idle');
  }
}
function toggleSearch(){
  const d=document.getElementById('search-drawer');
  if(d.classList.contains('open')){
    closeSearchDrawer();
    return;
  }
  switchTab('home',document.querySelector('.nav-i[data-tab="home"]'),activeType||'all');
  d.classList.add('open');
  updateSearchUIMode();
  document.getElementById('search-inp').focus();
  window.scrollTo({top:0,behavior:'smooth'});
}
function closeSearchDrawer(){
  const d=document.getElementById('search-drawer'), inp=document.getElementById('search-inp');
  d.classList.remove('open');
  if(inp)inp.value='';
  document.body.classList.remove('yt-search-idle');
  const clrBtn=document.getElementById('search-clear-btn');
  if(clrBtn)clrBtn.style.display='none';
  feedLimit=10;
  renderFeed();
}
function clearSearchInput(){
  const inp=document.getElementById('search-inp');
  if(inp){inp.value='';inp.focus();}
  feedLimit=10;
  updateSearchUIMode();
  renderFeed();
}
function onSearchFocus(){updateSearchUIMode();}
function onSearchInput(){
  updateSearchUIMode();
  feedLimit=10;
  renderFeed();
}
function renderSearchHistory(){
  const wrap=document.getElementById('sh-wrap'), chips=document.getElementById('sh-chips');
  if(!wrap||!chips)return;
  const drawer=document.getElementById('search-drawer');
  if(!drawer.classList.contains('open')){wrap.style.display='none';return;}
  wrap.style.display='block';
  if(!searchHistory.length){
    chips.innerHTML=`<div class="yt-empty-hint">${T('ytEmptyHint')}</div>`;
    return;
  }
  chips.innerHTML=searchHistory.map((q,idx)=>`<div class="sh-row" onclick="useSearchHist(${idx})"><div class="sh-row-l"><span>🕒</span><span class="sh-row-txt">${q.replace(/</g,'&lt;')}</span></div><button class="sh-del" onclick="event.stopPropagation();delSearchHist(${idx})">✕</button></div>`).join('');
}
function saveSearchHistory(q){
  const clean=String(q||'').trim();
  if(clean.length<1)return;
  searchHistory=[clean,...searchHistory.filter(x=>x.toLowerCase()!==clean.toLowerCase())].slice(0,25);
  try{localStorage.setItem('sh_'+userId,JSON.stringify(searchHistory));}catch(e){}
  renderSearchHistory();
  fetch('/api/search_history',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({uid:userId,action:'add',query:clean})}).catch(()=>{});
}
function useSearchHist(idx){
  const q=searchHistory[idx]; if(!q)return;
  const inp=document.getElementById('search-inp'); inp.value=q;
  updateSearchUIMode();
  feedLimit=10; renderFeed();
}
function delSearchHist(idx){
  const q=searchHistory[idx]; if(!q)return;
  searchHistory.splice(idx,1);
  try{localStorage.setItem('sh_'+userId,JSON.stringify(searchHistory));}catch(e){}
  renderSearchHistory();
  fetch('/api/search_history',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({uid:userId,action:'delete',query:q})}).catch(()=>{});
}
function clearSearchHistory(){
  searchHistory=[];
  try{localStorage.setItem('sh_'+userId,'[]');}catch(e){}
  renderSearchHistory();
  fetch('/api/search_history',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({uid:userId,action:'clear'})}).catch(()=>{});
}
let searchSaveDeb=null;
function onSearchKeyUp(ev){
  if(ev&&ev.key==='Enter'){commitSearchAction();return;}
  if(searchSaveDeb)clearTimeout(searchSaveDeb);
  const v=document.getElementById('search-inp').value.trim();
  if(v.length>=2)searchSaveDeb=setTimeout(()=>saveSearchHistory(v),1400);
}
function commitSearchAction(){
  const v=document.getElementById('search-inp').value.trim();
  if(v)saveSearchHistory(v);
  updateSearchUIMode();
  feedLimit=10; renderFeed();
}

function renderFilters(){
  let cH=`<div class="cat-pill ${activeCat==='All'?'active':''}" onclick="setCat('All')">${T('all')}</div>`;
  categories.forEach(c=>{const i18=c.includes('18');cH+=`<div class="cat-pill ${activeCat===c?'active':(i18?'adult':'')}" onclick="setCat('${c.replace(/'/g,"\\'")}')">${i18?'🔞 ':''}${trTagText(c)}</div>`;});
  document.getElementById('cat-pills').innerHTML=cH;
  if(dbLanguages.length>0){
    document.getElementById('lang-pills').style.display='flex';
    document.getElementById('lang-pills').innerHTML=['All',...dbLanguages].map(l=>`<div class="lang-pill ${activeLang===l?'active':''}" onclick="setLang('${l.replace(/'/g,"\\'")}')">${l==='All'?T('allLangs'):trTagText(l)}</div>`).join('');
  } else document.getElementById('lang-pills').style.display='none';
}
function setCat(c){if(c.includes('18')&&sessionStorage.getItem('age_18_ok')!=='1'){pendingCat=c;document.getElementById('age-modal').style.display='flex';return;}activeCat=c;feedLimit=10;renderFilters();renderFeed();}
function confirm18(){sessionStorage.setItem('age_18_ok','1');document.getElementById('age-modal').style.display='none';if(pendingCat){activeCat=pendingCat;pendingCat=null;feedLimit=10;renderFilters();renderFeed();}}
function deny18(){pendingCat=null;document.getElementById('age-modal').style.display='none';activeCat='All';feedLimit=10;renderFilters();renderFeed();}
function setLang(l){activeLang=l;feedLimit=10;renderFilters();renderFeed();}

function matchesType(f){
  if(activeType==='movie')return f.type!=='series';
  if(activeType==='series')return f.type==='series';
  return true;
}

/* === TOP MOVIES & SERIES STRICTLY BY VIEWS === */
function renderTopSlider(){
  let base=allFiles.filter(f=>matchesType(f)&&!isAdult(f));
  let tops=[...base].sort((a,b)=>(b.views||0)-(a.views||0)).slice(0,10);
  const sec=document.getElementById('pinned-section');
  if(!tops.length){sec.style.display='none';return;}
  sec.style.display='block';
  document.getElementById('home-pinned-head').innerText=activeType==='movie'?T('topMov'):(activeType==='series'?T('topSer'):T('topAll'));
  document.getElementById('pinned-list').innerHTML=tops.map((f,idx)=>`<div class="pin-card" onclick="openDetails('${f._id}')"><div class="pin-img-w"><img loading="${idx<3?'eager':'lazy'}" decoding="async" src="${f.thumb_url||'/poster/default'}"><div class="pin-tag">🔥 #${idx+1}</div>${brandBadgeHtml()}<div class="pin-views">👁️ ${f.views||0}</div></div><div class="pin-t">${trPostText(f.title)}</div></div>`).join('');
}

function timeAgo(iso){
  if(!iso)return T('recent');
  const s=Math.floor((new Date()-new Date(iso))/1000);
  if(s<3600)return Math.max(1,Math.floor(s/60))+' '+T('minAgo');
  if(s<86400)return Math.floor(s/3600)+' '+T('hrAgo');
  return new Date(iso).toLocaleDateString();
}

function revealCardPoster(key, fid, ev){
  const img=document.getElementById('pimg-'+key);
  const ov=document.getElementById('blurov-'+key);
  if(img && img.classList.contains('adult-blur')){
    if(ev)ev.stopPropagation();
    img.classList.remove('adult-blur');
    if(ov)ov.style.display='none';
    if(blurTimers[key])clearTimeout(blurTimers[key]);
    const bsec=Number(adConfig.blur_sec||0);
    if(bsec>0){
      blurTimers[key]=setTimeout(()=>{
        const im=document.getElementById('pimg-'+key), o=document.getElementById('blurov-'+key);
        if(im)im.classList.add('adult-blur');
        if(o)o.style.display='flex';
      },bsec*1000);
    }
    return;
  }
  openDetails(fid);
}

function buildPosterCardHtml(f, i, pfx, badgeHtml){
  const adult=isAdult(f);
  const key=`${pfx}_${f._id}`;
  const imgCls=adult?'adult-blur':'';
  const tapAttr=adult?`onclick="revealCardPoster('${key}','${f._id}',event)"`:'';
  const blurOv=adult?`<div class="blur-ov" id="blurov-${key}"><span>${T('tapView')}</span></div>`:'';
  const catLbl=trTagText(getFileCats(f).join(', '));
  const langLbl=f.language?(' • '+trTagText(f.language)):'';
  return `<div class="feed-card" onclick="openDetails('${f._id}')"><div class="feed-img-w" ${tapAttr}><img id="pimg-${key}" class="${imgCls}" loading="${i<2?'eager':'lazy'}" decoding="async" src="${f.thumb_url||'/poster/default'}">${badgeHtml}${brandBadgeHtml()}${blurOv}</div><div class="feed-body"><div class="feed-title">${trPostText(f.title)}</div><div class="feed-meta"><span>${timeAgo(f.created_at)} • 👁️ ${f.views||0}</span><span>${catLbl}${langLbl}</span></div></div></div>`;
}

function renderFeed(){
  const rawQ=(document.getElementById('search-inp').value||'').trim();
  let list=[];
  if(rawQ){
    list=allFiles.map(f=>({f,sc:fileMatchScore(f,rawQ)})).filter(x=>{
      if(x.sc<=0)return false;
      const f=x.f;
      if(!matchesType(f))return false;
      const fCats=getFileCats(f);
      if(activeCat==='All'){if(isAdult(f))return false;}
      else{if(!fCats.includes(activeCat))return false;}
      if(activeLang!=='All'){
        const langs=getFileAvailLangs(f);
        if((f.language||'')!==activeLang && !langs.includes(activeLang))return false;
      }
      return true;
    }).sort((a,b)=>b.sc-a.sc).map(x=>x.f);
  } else {
    list=allFiles.filter(f=>{
      if(!matchesType(f))return false;
      const fCats=getFileCats(f);
      if(activeCat==='All'){if(isAdult(f))return false;}
      else{if(!fCats.includes(activeCat))return false;}
      if(activeLang!=='All'){
        const langs=getFileAvailLangs(f);
        if((f.language||'')!==activeLang && !langs.includes(activeLang))return false;
      }
      return true;
    });
  }
  lastFilteredLen=list.length;
  const shown=list.slice(0,feedLimit);
  let h='';
  shown.forEach((f,i)=>{
    const tl=f.type==='series'?T('badgeSer'):(f.is_premium?T('badgeVip'):T('badgeMov'));
    h+=buildPosterCardHtml(f,i,'feed',`<div class="b-new">${T('badgeNew')}</div><div class="b-type">${tl}</div>`);
    if(!rawQ&&(i+1)%4===0&&promotions.length>0)h+=`<div class="car-wrap">`+promotions.map(p=>`<div class="p-slide" onclick="openTgLink('${p.link}')"><img loading="lazy" decoding="async" src="${p.image||'/poster/default'}"><div class="p-slide-b"><div style="font-size:14px;font-weight:700;margin-bottom:6px;">${trPostText(p.title)}</div><button class="watch-pill">${T('watchNow')}</button></div></div>`).join('')+`</div>`;
  });
  if(list.length>feedLimit){
    h+=`<button class="btn-p" style="margin:6px 0 18px 0;" onclick="loadMoreFeed()">${T('loadMore')} (${list.length-feedLimit} ${T('remaining')})</button>`;
  }
  if(!h){
    const safeQ=rawQ.replace(/"/g,'&quot;');
    h=`<div class="notfound-card">
      <div style="font-size:38px;margin-bottom:6px;">🔎</div>
      <h3 style="margin:0 0 6px 0;color:#0f172a;">${T('notFoundT')}</h3>
      <p style="margin:0 0 12px 0;font-size:12.5px;color:#64748b;">${T('notFoundSub')}</p>
      <div style="display:flex;gap:8px;">
        <input type="text" id="nf-req-inp" class="s-input" value="${safeQ}" placeholder="${T('reqPh')}">
        <button class="btn-p" style="width:auto;padding:0 16px;white-space:nowrap;" onclick="sendNotFoundRequest()">${T('reqBtn')}</button>
      </div>
    </div>`;
  }
  document.getElementById('feed-list').innerHTML=h;
}
function loadMoreFeed(){feedLimit+=10;renderFeed();}

async function sendNotFoundRequest(){
  const inp=document.getElementById('nf-req-inp');
  const name=(inp?inp.value:'').trim();
  if(!name)return;
  const r=await fetch('/api/request_movie',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({uid:userId,full_name:userFullName,movie_name:name,source:'Search Not Found'})});
  const d=await r.json();
  alert(d.msg);
}

/* === YEAR-WISE NO-POSTER MOVIE & SERIES LIST === */
function openYearCatalog(){
  document.querySelectorAll('.page').forEach(p=>p.classList.remove('active'));
  document.getElementById('page-catalog').classList.add('active');
  window.scrollTo(0,0);
  renderYearCatalog();
}
function closeYearCatalog(){
  document.querySelectorAll('.page').forEach(p=>p.classList.remove('active'));
  document.getElementById('page-home').classList.add('active');
}
function renderYearCatalog(){
  const typeBtns=[['all',T('all')],['movie',T('badgeMov')],['series',T('badgeSer')]];
  document.getElementById('cat-type-row').innerHTML=typeBtns.map(([tp,lbl])=>`<button class="s-tab ${catalogType===tp?'active':''}" onclick="catalogType='${tp}';renderYearCatalog()">${lbl}</button>`).join('');

  const base=allFiles.filter(f=>{
    if(isAdult(f))return false;
    if(catalogType==='movie'&&f.type==='series')return false;
    if(catalogType==='series'&&f.type!=='series')return false;
    return true;
  });

  const ySet=new Set();
  base.forEach(f=>{
    const yn=getFileYearNum(f);
    ySet.add(yn>0?String(yn):'Other');
  });
  const years=[...ySet].filter(y=>/^\d{4}$/.test(y)).sort((a,b)=>parseInt(b)-parseInt(a));
  if(ySet.has('Other'))years.push('Other');
  if(catalogYear!=='All'&&!ySet.has(catalogYear))catalogYear='All';

  const ypH=[`<div class="cat-pill ${catalogYear==='All'?'active':''}" onclick="catalogYear='All';renderYearCatalog()">${T('allYears')}</div>`]
    .concat(years.map(y=>`<div class="cat-pill ${catalogYear===y?'active':''}" onclick="catalogYear='${y}';renderYearCatalog()">${y==='Other'?T('other'):y}</div>`)).join('');
  document.getElementById('cat-year-pills').innerHTML=ypH;

  const shown=sortFilesByYearName(base.filter(f=>{
    if(catalogYear==='All')return true;
    const yn=getFileYearNum(f);
    return (yn>0?String(yn):'Other')===catalogYear;
  }));

  document.getElementById('cat-count-lbl').innerText=`📊 Total: ${shown.length}`;
  document.getElementById('cat-box-list').innerHTML=shown.map(f=>{
    const yn=getFileYearNum(f);
    const yStr=yn>0?String(yn):T('other');
    const tpStr=f.type==='series'?T('badgeSer'):T('badgeMov');
    const langs=getFileAvailLangs(f);
    const langTxt=langs.length?trTagText(langs.join(', ')):(f.language?trTagText(f.language):'Original / Default');
    return `<div class="cat-item-box" onclick="openDetails('${f._id}')">
      <div style="min-width:0;flex:1;">
        <div class="cat-item-title">${trPostText(f.name||f.title)}</div>
        <div class="cat-item-meta">
          <span class="cat-yr-b">📅 ${yStr}</span>
          <span class="cat-tp-b">${tpStr}</span>
          <span class="cat-ln-b">🌐 ${langTxt}</span>
        </div>
      </div>
      <div style="font-size:18px;color:#4f46e5;">❯</div>
    </div>`;
  }).join('')||`<p style="text-align:center;color:#64748b;padding:24px;">No items found.</p>`;
}

function renderFavs(){
  const favIds=[...(userState.favorites||[])];
  const favIts=allFiles.filter(f=>favIds.includes(f._id));
  document.getElementById('fav-list').innerHTML=favIts.map((f,i)=>buildPosterCardHtml(f,i,'fav',`<div class="b-new">${T('badgeSaved')}</div>`)).join('')||`<p style='text-align:center;color:#777;padding:20px;'>${T('noFav')}</p>`;

  const histIds=(userState.history||[]).filter(id=>!favIds.includes(id));
  const histIts=allFiles.filter(f=>histIds.includes(f._id));
  document.getElementById('hist-list').innerHTML=histIts.map((f,i)=>buildPosterCardHtml(f,i,'hist',`<div class="b-new" style="background:#475569;">${T('badgeWatched')}</div>`)).join('')||`<p style='text-align:center;color:#777;padding:18px;'>${T('noHist')}</p>`;
}
async function clearHistory(){
  userState.history=[];
  renderFavs();
  await fetch('/api/action',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action:'clear_history',uid:userId})});
}
function renderUpcoming(){
  document.getElementById('upcoming-list').innerHTML=upcomingList.map(u=>`<div class="feed-card"><div class="feed-img-w"><img loading="lazy" decoding="async" src="${u.thumb_url||'/poster/default'}"><div class="b-new">${T('badgeUpc')}</div>${brandBadgeHtml()}<div class="b-type">🕒 ${trPostText(u.release_time)}</div></div><div class="feed-body"><div class="feed-title">${trPostText(u.title)}</div><div class="feed-meta"><span>${T('release')}: ${trPostText(u.release_time)}</span><span>${u.scheduled?('🚀 '+T('autoPub')):''}</span></div></div></div>`).join('')||`<p style='text-align:center;color:#777;padding:20px;'>${T('noUpc')}</p>`;
  document.getElementById('promo-full-list').innerHTML=promotions.map(p=>`<div class="feed-card" onclick="openTgLink('${p.link}')"><div class="feed-img-w"><img loading="lazy" decoding="async" src="${p.image||'/poster/default'}"><div class="b-new">${T('badgePromo')}</div></div><div class="feed-body"><div class="feed-title">${trPostText(p.title)}</div></div></div>`).join('');
}

function handleDetPosterTap(){
  if(!curFile||!isAdult(curFile))return;
  const img=document.getElementById('det-poster'), ov=document.getElementById('det-blur-ov');
  if(img.classList.contains('adult-blur')){
    img.classList.remove('adult-blur');
    ov.style.display='none';
    if(detBlurTimer)clearTimeout(detBlurTimer);
    const bsec=Number(adConfig.blur_sec||0);
    if(bsec>0){
      detBlurTimer=setTimeout(()=>{img.classList.add('adult-blur');ov.style.display='flex';},bsec*1000);
    }
  }
}
function openDetails(id){
  curFile=allFiles.find(f=>f._id===id); if(!curFile)return;
  if(isAdult(curFile)&&sessionStorage.getItem('age_18_ok')!=='1'){pendingCat=getFileCats(curFile).find(c=>c.includes('18'))||curFile.category;document.getElementById('age-modal').style.display='flex';return;}
  curSeasonIdx=0; curSelectedLang=null;
  document.getElementById('main-chrome').style.display='none'; document.getElementById('bottom-nav').style.display='none'; document.getElementById('float-search-btn').style.display='none';
  document.querySelectorAll('.page').forEach(p=>p.classList.remove('active')); document.getElementById('page-details').classList.add('active'); document.getElementById('cmt-bar').style.display='flex'; window.scrollTo(0,0);
  const tb=document.getElementById('inline-tut-box'), tv=document.getElementById('det-tut-vid'), tbtn=document.getElementById('tut-toggle-btn');
  tv.pause(); tb.style.display='none'; tbtn.innerText=T('tutShow');
  const dp=document.getElementById('det-poster'), dbov=document.getElementById('det-blur-ov');
  dp.src=curFile.thumb_url||'/poster/default';
  document.getElementById('det-brand-slot').innerHTML=brandBadgeHtml();
  if(detBlurTimer){clearTimeout(detBlurTimer);detBlurTimer=null;}
  if(isAdult(curFile)){dp.classList.add('adult-blur');dbov.style.display='flex';}
  else{dp.classList.remove('adult-blur');dbov.style.display='none';}
  document.getElementById('det-title').innerText=trPostText(curFile.title);
  document.getElementById('det-disclaimer').innerText=T('disclaimer');
  const cmtCnt=(curFile.comments&&curFile.comments.length)?curFile.comments.length:(curFile.comments_count||0);
  document.getElementById('det-likes').innerText=(curFile.likes||[]).length; document.getElementById('det-views').innerText=curFile.views||0;
  document.getElementById('det-cmts-cnt').innerText=cmtCnt; document.getElementById('cmt-cnt-h').innerText=cmtCnt;
  const fLangs=getFileAvailLangs(curFile);
  let tags=[]; if(curFile.year)tags.push(curFile.year);
  getFileCats(curFile).forEach(c=>{if(c&&c!=='All'&&!tags.includes(c))tags.push(c);});
  if(fLangs.length)fLangs.forEach(l=>{if(!tags.includes(l))tags.push(l);}); else if(curFile.language)tags.push(curFile.language);
  document.getElementById('det-tags').innerHTML=tags.map(t=>`<span class="d-tag">${trTagText(t)}</span>`).join('');
  document.getElementById('btn-save').innerText=(userState.favorites||[]).includes(id)?('✅ '+T('saved')):('🔖 '+T('save'));
  document.getElementById('btn-like').innerText=(curFile.likes||[]).includes(userId)?('❤️ '+T('liked')):('🤍 '+T('like'));
  renderRating(); renderComments(); renderSelectors();
  if(!(userState.history||[]).includes(id)){if(!userState.history)userState.history=[];userState.history.push(id);}
  fetch('/api/action',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action:'history',uid:userId,file_id:id})})
    .then(r=>r.json()).then(res=>{
      if(res&&res.views!==null&&res.views!==undefined&&curFile&&curFile._id===id){
        curFile.views=res.views;
        document.getElementById('det-views').innerText=res.views;
        renderTopSlider();
      }
    }).catch(()=>{});
  fetch('/api/file/'+encodeURIComponent(id)).then(r=>r.json()).then(det=>{
    if(det.status==='success'&&curFile&&curFile._id===id){
      curFile.likes=det.likes||[]; curFile.views=det.views||0; curFile.ratings=det.ratings||[]; curFile.comments=det.comments||[];
      curFile.comments_count=curFile.comments.length;
      document.getElementById('det-likes').innerText=curFile.likes.length;
      document.getElementById('det-views').innerText=curFile.views;
      document.getElementById('det-cmts-cnt').innerText=curFile.comments.length;
      document.getElementById('cmt-cnt-h').innerText=curFile.comments.length;
      document.getElementById('btn-like').innerText=curFile.likes.includes(userId)?('❤️ '+T('liked')):('🤍 '+T('like'));
      renderRating(); renderComments();
    }
  }).catch(()=>{});
}
function closeDetails(){
  const tb=document.getElementById('inline-tut-box'), tv=document.getElementById('det-tut-vid');
  tv.pause(); tb.style.display='none';
  if(detBlurTimer){clearTimeout(detBlurTimer);detBlurTimer=null;}
  document.getElementById('main-chrome').style.display='block';document.getElementById('bottom-nav').style.display='grid';document.getElementById('float-search-btn').style.display='flex';document.getElementById('cmt-bar').style.display='none';document.querySelectorAll('.page').forEach(p=>p.classList.remove('active'));document.getElementById('page-home').classList.add('active');
}

function renderTutorialLangs(){
  const row=document.getElementById('tut-lang-row');
  if(!tutorialsList.length){row.style.display='none';curTutId='default';return;}
  row.style.display='flex';
  if(!tutorialsList.some(t=>t._id===curTutId))curTutId=tutorialsList[0]._id;
  row.innerHTML=tutorialsList.map(t=>`<button class="tut-lang-pill ${t._id===curTutId?'active':''}" onclick="selectTutorial('${t._id}')">🌐 ${t.lang}${t.title?' • '+t.title:''}</button>`).join('');
}
function selectTutorial(tid){
  curTutId=tid;
  renderTutorialLangs();
  const vid=document.getElementById('det-tut-vid'), src=document.getElementById('det-tut-src'), st=document.getElementById('tut-status');
  st.style.display='block'; st.innerText=T('tutLoad');
  const vUrl=`/tutorial_video?id=${encodeURIComponent(tid)}&v=${tutorialVer}`;
  src.setAttribute('src',vUrl);
  vid.oncanplay=()=>{st.style.display='none';};
  vid.onplaying=()=>{st.style.display='none';};
  vid.onerror=()=>{st.style.display='block';st.innerText=T('tutErr');};
  vid.load(); vid.play().catch(()=>{});
}
function toggleInlineTutorial(){
  const box=document.getElementById('inline-tut-box'), vid=document.getElementById('det-tut-vid'), src=document.getElementById('det-tut-src'), btn=document.getElementById('tut-toggle-btn');
  if(!hasTutorial && !tutorialsList.length){alert('⚠️ Tutorial video is not set yet!');return;}
  if(box.style.display==='none'||!box.style.display){
    box.style.display='block'; renderTutorialLangs();
    if(!src.getAttribute('src'))selectTutorial(curTutId||'default');
    else vid.play().catch(()=>{});
    btn.innerText=T('tutHide');
  } else {
    vid.pause(); box.style.display='none'; btn.innerText=T('tutShow');
  }
}
async function sendTutorialToTelegram(){
  const tid=curTutId||'default';
  try{
    const r=await fetch('/api/send_tutorial',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({uid:userId,tut_id:tid})});
    const d=await r.json();
    if(d.status==='success'){alert(d.msg);return;}
  }catch(e){}
  openTgLink(`https://t.me/${botUsername}?start=tut_${tid}`);
}

function pad2(v){
  const s=String(v||'1').replace(/^(?:episode|ep|e|season|s)\s*[-_:]?\s*/i,'').trim();
  const m=s.match(/^(\d+)$/);
  if(m){return m[1].length<2?'0'+m[1]:m[1];}
  return s;
}
function sortNumKey(v){const m=String(v||'').match(/\d+/);return m?parseInt(m[0],10):999999;}

function getFileAvailLangs(f){
  if(!f)return [];
  const res=[], defL=(f.language||'').trim();
  const pushL=(l)=>{const val=(l||defL||'Default').trim();if(!res.includes(val))res.push(val);};
  let hasAnyTag=!!defL;
  if(f.type==='series'&&f.seasons?.length){
    f.seasons.forEach(s=>(s.episodes||[]).forEach(e=>(e.qualities||[]).forEach(q=>{if(q.lang&&q.lang.trim())hasAnyTag=true;})));
    if(!hasAnyTag)return [];
    f.seasons.forEach(s=>(s.episodes||[]).forEach(e=>(e.qualities||[]).forEach(q=>pushL(q.lang))));
    return res;
  }
  if(f.qualities?.length){
    f.qualities.forEach(q=>{if(q.lang&&q.lang.trim())hasAnyTag=true;});
    if(!hasAnyTag)return [];
    f.qualities.forEach(q=>pushL(q.lang));
    return res;
  }
  return defL?[defL]:[];
}
function selectFileLang(ln){curSelectedLang=ln;curSeasonIdx=0;renderSelectors();}

/* === 2-COLUMN BUTTONS + SEASON BOX & EPISODE BOX === */
function renderSelectors(){
  const area=document.getElementById('det-selector-area');
  const availLangs=getFileAvailLangs(curFile);
  const defL=(curFile.language||'').trim()||'Default';
  let h='';
  if(availLangs.length>0){
    if(curSelectedLang&&!availLangs.includes(curSelectedLang))curSelectedLang=null;
    h+=`<div class="sel-box"><div style="font-size:14px;font-weight:700;margin-bottom:4px;color:#0f172a;">${T('selLang')}</div>`;
    h+=`<div class="lang-sel-grid ${availLangs.length===1?'one':''}">`;
    availLangs.forEach(ln=>{
      const act=(curSelectedLang===ln), safeLn=ln.replace(/'/g,"\\'");
      h+=`<button class="lang-big-btn ${act?'active':''}" onclick="selectFileLang('${safeLn}')">🌐 ${trTagText(ln)} ${act?'✅':''}</button>`;
    });
    h+=`</div>`;
    if(!curSelectedLang){
      h+=`<div style="font-size:12.5px;color:#64748b;text-align:center;padding:8px 4px;">${T('selLangHint')}</div></div>`;
      area.innerHTML=h; return;
    }
  } else {
    h+=`<div class="sel-box">`;
  }

  const matchQ=(q)=>!availLangs.length||((q.lang||'').trim()||defL)===curSelectedLang;

  if(curFile.type==='series'&&curFile.seasons?.length){
    let ssns=[...curFile.seasons].sort((a,b)=>sortNumKey(a.season_no)-sortNumKey(b.season_no));
    ssns=ssns.map(s=>{
      const eps=[...(s.episodes||[])].sort((a,b)=>sortNumKey(a.ep_no)-sortNumKey(b.ep_no)).map(e=>{
        const qs=(e.qualities||[]).map((q,qi)=>({...q,_qidx:(q.orig_idx!==undefined?q.orig_idx:qi)})).filter(matchQ);
        return {...e,_qs:qs};
      }).filter(e=>e._qs.length>0);
      return {...s,_eps:eps};
    }).filter(s=>s._eps.length>0);

    if(!ssns.length){area.innerHTML=h+`<p style="color:#64748b;font-size:13px;text-align:center;">${T('noEpLang')}</p></div>`;return;}
    if(curSeasonIdx>=ssns.length)curSeasonIdx=0;
    const curS=ssns[curSeasonIdx], sOrig=(curS.orig_idx!==undefined)?curS.orig_idx:curSeasonIdx;

    h+=`<div class="season-box">`;
    h+=`<div style="font-size:13.5px;font-weight:700;margin-bottom:8px;color:#1e1b4b;">${T('selSsn')} ${curSelectedLang?'('+trTagText(curSelectedLang)+')':''}</div>`;
    h+=`<div class="season-grid">`;
    ssns.forEach((s,si)=>{
      const sLbl=pad2(s.season_no);
      h+=`<button class="s-tab ${si===curSeasonIdx?'active':''}" onclick="curSeasonIdx=${si};renderSelectors()">📦 Season ${sLbl}</button>`;
    });
    h+=`</div></div>`;

    h+=`<div style="font-size:13.5px;font-weight:700;margin:8px 0 4px 2px;color:#1e1b4b;">${T('selEp')} (${curS._eps.length})</div>`;
    curS._eps.forEach((e,ei)=>{
      const eOrig=(e.orig_idx!==undefined)?e.orig_idx:ei, eLbl=pad2(e.ep_no);
      h+=`<div class="ep-card"><div class="ep-hdr"><span>🎬 Episode ${eLbl}</span><span style="font-size:11px;color:#64748b;">S${pad2(curS.season_no)} • E${eLbl}</span></div><div class="q-grid">`;
      e._qs.forEach(q=>{h+=`<button class="q-btn" onclick="triggerDownload('sfile_${curFile._id}_${sOrig}_${eOrig}_${q._qidx}')">⬇️ Ep ${eLbl} ${q.name}</button>`;});
      h+=`</div></div>`;
    });
    area.innerHTML=h+`</div>`;
  } else if(curFile.qualities?.length){
    const qs=curFile.qualities.map((q,qi)=>({...q,_qidx:(q.orig_idx!==undefined?q.orig_idx:qi)})).filter(matchQ);
    if(!qs.length){area.innerHTML=h+`<p style="color:#64748b;font-size:13px;text-align:center;">${T('noQLang')}</p></div>`;return;}
    h+=`<div style="font-size:13.5px;font-weight:700;">${T('selQual')} ${curSelectedLang?'('+trTagText(curSelectedLang)+')':''}</div><div class="q-grid">`+qs.map(q=>`<button class="q-btn" onclick="triggerDownload('mfile_${curFile._id}_${q._qidx}')">⬇️ ${T('dl')} ${q.name}</button>`).join('')+`</div></div>`;
    area.innerHTML=h;
  } else {
    area.innerHTML=h+`<button class="btn-p" onclick="triggerDownload('file_${curFile._id}')">${T('dlMov')} ${curSelectedLang?'('+trTagText(curSelectedLang)+')':''}</button></div>`;
  }
}
function scrollToDownload(){document.getElementById('det-selector-area')?.scrollIntoView({behavior:'smooth'});}

function isFileLocallyUnlocked(btnKey){
  if(userState.is_premium)return true;
  if(adConfig.relock_sec===0)return false;
  const exp=(userState.unlocked_files||{})[btnKey];
  if(!exp)return false;
  try{return new Date(exp)>new Date();}catch(e){return false;}
}

let pendingUnlockData=null, curAdToken=null, activeAdIv=null, activeAdCleanupList=[], activeAdCancelCb=null, lastShownAdLink=null;

function pickNextAdLink(pool, fallback){
  const list=(pool&&pool.length)?pool:(adConfig.ad_links||[]);
  if(!list.length)return fallback||null;
  if(list.length===1)return list[0];
  const filtered=list.filter(u=>u!==lastShownAdLink);
  const chosen=filtered[Math.floor(Math.random()*filtered.length)];
  lastShownAdLink=chosen;
  return chosen;
}

function closeInAppAdBrowser(){
  const box=document.getElementById('inapp-ad-ov'), fr=document.getElementById('inapp-ad-frame'), ld=document.getElementById('inapp-ad-loader'), u=document.getElementById('inapp-ad-url'), t=document.getElementById('inapp-ad-ttl');
  if(box)box.style.display='none';
  if(fr){fr.onload=null;fr.src='about:blank';}
  if(u)u.innerText='';
  if(t)t.innerText=T('adBrowser');
  if(ld)ld.style.display='flex';
}
function cleanupAdWatchers(){
  if(activeAdIv){clearInterval(activeAdIv);activeAdIv=null;}
  while(activeAdCleanupList.length){try{activeAdCleanupList.pop()();}catch(e){}}
  closeInAppAdBrowser();
}
function cancelActiveAd(reasonMsg){
  cleanupAdWatchers();
  curAdToken=null;
  document.getElementById('ad-modal').style.display='none';
  alert(reasonMsg||T('adCancel'));
  const cb=activeAdCancelCb; activeAdCancelCb=null;
  if(cb)cb();
}
async function startServerAdToken(kind,target,mode){
  try{
    const r=await fetch('/api/ad_start',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({uid:userId,kind,target,mode})});
    const d=await r.json();
    curAdToken=d.token||null;
    return d;
  }catch(e){curAdToken=null;return {token:null,min_sec:0,strict_ad:adConfig.strict_ad};}
}

function renderUnlockStepModal(){
  if(!pendingUnlockData)return;
  const {currentStep,totalSteps,waitT,adLinks,zList,coinPrice}=pendingUnlockData;
  document.getElementById('unlock-step-badge').innerText=`${T('step')} ${currentStep} / ${totalSteps}`;
  const randZone=zList.length?zList[Math.floor(Math.random()*zList.length)]:null;
  const randLink=pickNextAdLink(adLinks,null);
  pendingUnlockData.curZone=randZone; pendingUnlockData.curLink=randLink;

  let h=`<button class="unlock-opt" style="background:linear-gradient(90deg,#f59e0b,#d97706);" onclick="unlockWithCoin()"><span>🪙 ${coinPrice} ${T('coins')}</span><span>${userState.balance||0}</span></button>`;
  if(randZone)h+=`<button class="unlock-opt" style="background:linear-gradient(90deg,#6c5ce7,#4f46e5);" onclick="unlockWithMonetag('${randZone}')"><span>📺 Monetag Ad (${T('step')} ${currentStep}/${totalSteps})</span><span>Verify ⚡</span></button>`;
  if(randLink)h+=`<button class="unlock-opt" style="background:linear-gradient(90deg,#ff512f,#dd2476);" onclick="unlockWithAdsterra()"><span>🔗 Direct Link Ad (${T('step')} ${currentStep}/${totalSteps})</span><span>${waitT}s ⏳</span></button>`;
  if(!randZone&&!randLink)h+=`<button class="unlock-opt" style="background:linear-gradient(90deg,#10b981,#059669);" onclick="directStepWait()"><span>⚡ Verify &amp; Continue (${T('step')} ${currentStep}/${totalSteps})</span><span>${waitT}s ⏳</span></button>`;
  document.getElementById('unlock-options-area').innerHTML=h;
  document.getElementById('unlock-modal').style.display='flex';
}

function triggerDownload(sp){
  const dl=`https://t.me/${botUsername}?start=${sp}`;
  if(isFileLocallyUnlocked(sp)){openTgLink(dl);return;}
  const adLinks=adConfig.ad_links||[], zList=adConfig.zone_ids||zoneIds||[];
  const needsAd=curFile.is_premium||(adConfig.ads_on&&(adLinks.length>0||zList.length>0));
  if(!needsAd){openTgLink(dl);return;}
  const waitList=adConfig.wait_times||[5];
  const waitT=curFile.is_premium?(adConfig.prem_wait_time||10):(waitList[Math.floor(Math.random()*waitList.length)]||5);
  const totalSteps=Math.max(1,curFile.is_premium?(adConfig.prstep||1):(adConfig.regstep||1));
  const coinPrice=adConfig.coin_price||50;
  pendingUnlockData={sp,dl,totalSteps,currentStep:1,waitT,adLinks,zList,coinPrice,fileId:sp};
  renderUnlockStepModal();
}

async function completeUnlockStep(method){
  if(!pendingUnlockData)return;
  if(pendingUnlockData.currentStep<pendingUnlockData.totalSteps){pendingUnlockData.currentStep++;renderUnlockStepModal();return;}
  const {dl,sp}=pendingUnlockData, tok=curAdToken; curAdToken=null;
  const r=await fetch('/api/unlock_file',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({uid:userId,file_id:sp,method,ad_token:tok})});
  const d=await r.json();
  if(d.status!=='success'){alert(d.msg||'❌ Verification failed!');renderUnlockStepModal();return;}
  pendingUnlockData=null; document.getElementById('unlock-modal').style.display='none';
  if(d.expiry&&adConfig.relock_sec!==0){if(!userState.unlocked_files)userState.unlocked_files={};userState.unlocked_files[sp]=d.expiry;}
  openTgLink(dl);
}

async function unlockWithCoin(){
  if(!pendingUnlockData)return;
  const {dl,sp}=pendingUnlockData;
  const r2=await fetch('/api/unlock_file',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({uid:userId,file_id:sp,method:'coin'})});
  const d2=await r2.json();
  if(d2.status==='success'){
    if(d2.expiry&&adConfig.relock_sec!==0){if(!userState.unlocked_files)userState.unlocked_files={};userState.unlocked_files[sp]=d2.expiry;}
    pendingUnlockData=null; document.getElementById('unlock-modal').style.display='none'; loadUser(); openTgLink(dl);
  } else alert(d2.msg);
}

async function unlockWithMonetag(zid){
  if(!pendingUnlockData)return;
  document.getElementById('unlock-modal').style.display='none';
  await startServerAdToken('file',pendingUnlockData.sp,'monetag');
  const mWait=Number(adConfig.monetag_wait||0), t0=Date.now(), ok=await ensureZoneSdk(zid);
  if(ok&&typeof window['show_'+zid]==='function'){
    try{
      await window['show_'+zid]();
      const el=(Date.now()-t0)/1000;
      if(adConfig.strict_ad && mWait>0 && el<mWait){curAdToken=null;alert(`❌ Too fast (${Math.floor(el)}s)! Wait ${mWait}s.`);if(pendingUnlockData)renderUnlockStepModal();return;}
      await completeUnlockStep('monetag'); return;
    }catch(e){curAdToken=null;alert('❌ Ad not completed!');if(pendingUnlockData)renderUnlockStepModal();return;}
  }
  curAdToken=null; alert('⚠️ Monetag ad failed to load, try Direct Link.');
  if(pendingUnlockData)renderUnlockStepModal();
}

function unlockWithAdsterra(){
  if(!pendingUnlockData)return;
  const link=pickNextAdLink(pendingUnlockData.adLinks,pendingUnlockData.curLink), wt=pendingUnlockData.waitT||5;
  document.getElementById('unlock-modal').style.display='none';
  runAdTimer(link,wt,async()=>{await completeUnlockStep('adsterra');},()=>{if(pendingUnlockData)renderUnlockStepModal();},{kind:'file',target:pendingUnlockData.sp,adLinks:pendingUnlockData.adLinks});
}

async function directStepWait(){
  if(!pendingUnlockData)return;
  document.getElementById('unlock-modal').style.display='none';
  await startServerAdToken('file',pendingUnlockData.sp,'link');
  runAdTimer(null,pendingUnlockData.waitT||5,async()=>{await completeUnlockStep('direct');},()=>{if(pendingUnlockData)renderUnlockStepModal();});
}

function openAdExternalBrowser(url, mode){
  if(tg && tg.openLink){
    if(mode==='chrome'){
      try{tg.openLink(url,{try_browser:'chrome'});return true;}catch(e){}
    }
    try{tg.openLink(url);return true;}catch(e){}
  }
  try{
    const w=window.open(url,'_blank');
    return w!==null;
  }catch(e){return false;}
}

function runAdTimer(link,sec,onDone,onCancel,adMeta){
  cleanupAdWatchers();
  activeAdCancelCb=onCancel||null;
  if(link)lastShownAdLink=link;
  const brMode=adConfig.ad_browser||'inapp';
  let useInApp=(brMode==='inapp');
  const ov=document.getElementById('ad-modal'), tm=document.getElementById('ad-timer'), st=document.getElementById('ad-status-msg'), retryBtn=document.getElementById('ad-retry-btn'), btn=document.getElementById('ad-action-btn'),
        inappOv=document.getElementById('inapp-ad-ov'), inappBack=document.getElementById('inapp-ad-back'), inappBadge=document.getElementById('inapp-ad-badge'), inappLoader=document.getElementById('inapp-ad-loader'), inappFrame=document.getElementById('inapp-ad-frame'),
        inappTtl=document.getElementById('inapp-ad-ttl'), inappUrl=document.getElementById('inapp-ad-url');

  ov.style.display='flex'; btn.style.display='none'; retryBtn.style.display='none';
  st.style.color='#64748b'; st.innerText=T('adMsg'); tm.style.color='#e11d48'; tm.innerText=sec;

  const startTs=Date.now();
  let leftPage=false, leftAt=0, paused=false, completed=false;
  const tokenPromise=(adMeta&&adMeta.kind)?startServerAdToken(adMeta.kind,adMeta.target||'','link'):Promise.resolve(null);

  function finishTimer(){
    if(completed||paused)return;
    completed=true; cleanupAdWatchers();
    tm.style.color='#059669'; tm.innerText='0'; st.style.color='#059669'; st.innerText='✅ Verified!';
    retryBtn.style.display='none'; btn.style.display='block';
    btn.onclick=async()=>{
      btn.disabled=true;
      const tokRes=await tokenPromise;
      if(tokRes&&tokRes.token)curAdToken=tokRes.token;
      btn.disabled=false; ov.style.display='none'; activeAdCancelCb=null; onDone();
    };
  }
  function pauseEarly(msg){
    if(paused||completed)return;
    paused=true; cleanupAdWatchers(); curAdToken=null;
    const rem=Math.max(1,Math.ceil(sec-((Date.now()-startTs)/1000)));
    tm.style.color='#f59e0b'; tm.innerText=rem+'s ⏸️'; st.style.color='#dc2626'; st.innerText=msg||T('adCancel');
    btn.style.display='none'; retryBtn.style.display='block';
    retryBtn.onclick=()=>{
      const nextUrl=link?pickNextAdLink(adMeta?.adLinks,link):null;
      runAdTimer(nextUrl,sec,onDone,onCancel,adMeta);
    };
  }
  function handleEarlyBack(){
    if(paused||completed)return;
    const el=(Date.now()-startTs)/1000;
    if(el<sec-0.4){
      if(adConfig.strict_ad)pauseEarly();
      else closeInAppAdBrowser();
    } else finishTimer();
  }
  function checkReturnNow(){
    if(!leftPage||paused||completed||document.hidden)return;
    if(tg && tg.isActive===false)return;
    if((Date.now()-leftAt)<90)return;
    const el=(Date.now()-startTs)/1000;
    if(el<sec-0.4)pauseEarly(); else finishTimer();
  }

  function launchInAppOverlay(u){
    try{if(inappTtl)inappTtl.innerText='🔒 '+(new URL(u).hostname);}catch(e){if(inappTtl)inappTtl.innerText=T('adBrowser');}
    if(inappUrl)inappUrl.innerText=u;
    inappBadge.innerText='⏳ '+sec+'s';
    inappBadge.style.background='linear-gradient(90deg,#f59e0b,#ef4444)';
    inappLoader.style.display='flex';
    inappFrame.onload=()=>{inappLoader.style.display='none';};
    const ldTimer=setTimeout(()=>{inappLoader.style.display='none';},2000);
    inappFrame.src=u; inappOv.style.display='flex'; inappBack.onclick=handleEarlyBack;
    activeAdCleanupList.push(()=>{clearTimeout(ldTimer);inappBack.onclick=null;});
    if(tg?.BackButton){
      try{tg.BackButton.show();tg.BackButton.onClick(handleEarlyBack);activeAdCleanupList.push(()=>{try{tg.BackButton.offClick(handleEarlyBack);tg.BackButton.hide();}catch(e){}});}catch(e){}
    } else {
      try{history.pushState({inappAd:1},'');const onPop=()=>{handleEarlyBack();};window.addEventListener('popstate',onPop);activeAdCleanupList.push(()=>window.removeEventListener('popstate',onPop));}catch(e){}
    }
  }

  if(link){
    if(useInApp){
      launchInAppOverlay(link);
    } else {
      const opened=openAdExternalBrowser(link,brMode);
      if(!opened){
        // If Telegram In-App Browser is disabled / popup blocked, keep ad inside our WebApp overlay!
        useInApp=true;
        launchInAppOverlay(link);
      }
    }
  }
  if(adConfig.strict_ad && link){
    const markLeft=()=>{if(!leftPage){leftPage=true;leftAt=Date.now();}};
    const onVis=()=>{if(document.hidden)markLeft();else checkReturnNow();};
    document.addEventListener('visibilitychange',onVis);
    window.addEventListener('pagehide',markLeft);
    window.addEventListener('pageshow',checkReturnNow);
    activeAdCleanupList.push(()=>document.removeEventListener('visibilitychange',onVis),()=>window.removeEventListener('pagehide',markLeft),()=>window.removeEventListener('pageshow',checkReturnNow));
    if(tg?.onEvent && tg?.offEvent){
      tg.onEvent('deactivated',markLeft); tg.onEvent('activated',checkReturnNow);
      activeAdCleanupList.push(()=>{try{tg.offEvent('deactivated',markLeft);}catch(e){}},()=>{try{tg.offEvent('activated',checkReturnNow);}catch(e){}});
    }
    if(!useInApp){
      const onBlur=()=>markLeft();
      const onFocus=()=>checkReturnNow();
      window.addEventListener('blur',onBlur);
      window.addEventListener('focus',onFocus);
      activeAdCleanupList.push(()=>window.removeEventListener('blur',onBlur),()=>window.removeEventListener('focus',onFocus));

      // Heartbeat gap detector for Telegram official mini web sheet where blur may be delayed
      let lastRaf=performance.now(), rafId=0;
      const rafLoop=(now)=>{
        if(paused||completed)return;
        if((now-lastRaf)>550){
          if(!leftPage){leftPage=true;leftAt=Date.now()-150;}
          checkReturnNow();
          if(paused||completed)return;
        }
        lastRaf=now;
        rafId=requestAnimationFrame(rafLoop);
      };
      rafId=requestAnimationFrame(rafLoop);
      activeAdCleanupList.push(()=>cancelAnimationFrame(rafId));
    }
  }
  activeAdIv=setInterval(()=>{
    if(paused||completed)return;
    if(adConfig.strict_ad && link){
      const away=document.hidden || (tg && tg.isActive===false) || (!useInApp && !document.hasFocus());
      if(away){if(!leftPage){leftPage=true;leftAt=Date.now();}}
      else if(leftPage){checkReturnNow();if(paused||completed)return;}
    }
    const el=(Date.now()-startTs)/1000, rem=Math.max(0,Math.ceil(sec-el));
    tm.innerText=rem; if(link&&useInApp)inappBadge.innerText=rem>0?('⏳ '+rem+'s'):'✅ 0s';
    if(el>=sec)finishTimer();
  },200);
}

/* === PROFILE TIMER COIN (CLOCK + POPUNDER + MULTI BANNER ADS + /setstop) === */
let popCfg=null, popToken=null, popTimerIv=null, popTotalSec=120, popRemSec=120, popStopSec=30, popSincePause=0, popPaused=false, lastPopDirectUrl=null;

function formatMMSS(sec){
  const s=Math.max(0,Math.floor(sec)), m=Math.floor(s/60), r=s%60;
  return String(m).padStart(2,'0')+':'+String(r).padStart(2,'0');
}
window.addEventListener('message',function(ev){
  if(!ev||!ev.data)return;
  if(ev.data.popOpenUrl){openTgLink(ev.data.popOpenUrl);}
  if(ev.data.popAction==='resume'){resumePopTimer(ev.data.url||'', !!ev.data.alreadyOpened);}
});

function execPopScriptsInPage(ads, forceReload){
  const host=document.getElementById('pop-injected-scripts');
  if(!host||!ads)return;
  if(!forceReload && host.childElementCount>0)return;
  host.innerHTML='';
  const stamp=Date.now();
  ads.forEach(a=>{
    if(a.kind!=='popscript'||!a.code)return;
    const tmp=document.createElement('div');
    tmp.innerHTML=a.code;
    tmp.querySelectorAll('script').forEach(oldS=>{
      const txt=(oldS.textContent||'').trim();
      if(txt && (txt.includes('document.write') || txt.includes('atOptions')))return;
      const ns=document.createElement('script');
      for(const attr of oldS.attributes){
        if(attr.name==='src'){
          const sep=attr.value.includes('?')?'&':'?';
          ns.setAttribute('src', attr.value + sep + '_r=' + stamp);
        } else {
          ns.setAttribute(attr.name, attr.value);
        }
      }
      if(txt)ns.textContent=txt;
      host.appendChild(ns);
    });
  });
}

function reloadPopFrame(isPaused){
  const box=document.getElementById('pop-banners-area');
  if(!box)return;
  const u=`/pop_frame?paused=${isPaused?'1':'0'}&lbl=${encodeURIComponent(T('popResume'))}&pmsg=${encodeURIComponent(T('popPaused'))}&_t=${Date.now()}`;
  box.innerHTML=`<iframe id="pop-banners-iframe" src="${u}" style="flex:1;width:100%;min-height:460px;border:none;display:block;background:#090d16;" allow="autoplay; fullscreen; popups"></iframe>`;
}

function syncFramePauseState(){
  const fr=document.getElementById('pop-banners-iframe');
  if(!fr||!fr.contentWindow)return;
  try{
    fr.contentWindow.postMessage({
      popState: popRemSec<=0 ? 'done' : (popPaused ? 'paused' : 'running'),
      lbl: T('popResume'),
      pmsg: T('popPaused')
    }, '*');
  }catch(e){}
}

function pickPopDirectUrl(preferred){
  if(preferred)return preferred;
  const popUrls=(popCfg?.ads||[]).filter(a=>a.kind==='url'&&a.code).map(a=>a.code);
  const pool=popUrls.length?popUrls:((popCfg?.fallback_links&&popCfg.fallback_links.length)?popCfg.fallback_links:(adConfig.ad_links||[]));
  if(!pool.length)return '';
  if(pool.length===1)return pool[0];
  const filtered=pool.filter(u=>u!==lastPopDirectUrl);
  const chosen=filtered[Math.floor(Math.random()*filtered.length)];
  lastPopDirectUrl=chosen;
  return chosen;
}

function triggerPopunderClick(isUserGesture, preferredUrl, alreadyOpened){
  if(!popCfg||!popCfg.ads)return;
  execPopScriptsInPage(popCfg.ads, false);
  if(isUserGesture && !alreadyOpened){
    const pick=pickPopDirectUrl(preferredUrl);
    if(pick){
      const opened=openAdExternalBrowser(pick, adConfig.ad_browser||'default');
      if(!opened){
        const host=document.getElementById('pop-injected-scripts');
        if(host)host.insertAdjacentHTML('beforeend',`<div style="padding:8px;"><iframe src="${pick}" style="width:100%;height:260px;border:1px solid #334155;border-radius:12px;background:#fff;" allow="autoplay; fullscreen; popups"></iframe></div>`);
      }
    } else {
      const zList=(popCfg?.zone_ids&&popCfg.zone_ids.length)?popCfg.zone_ids:(zoneIds||[]);
      if(zList.length){
        const zid=zList[Math.floor(Math.random()*zList.length)];
        ensureZoneSdk(zid).then(ok=>{if(ok&&typeof window['show_'+zid]==='function'){try{window['show_'+zid]();}catch(e){}}});
      }
    }
  }
}

function updatePopClockUI(){
  const clk=document.getElementById('pop-clk-num'), pr=document.getElementById('pop-prog-f'), st=document.getElementById('pop-status-txt');
  const cb=document.getElementById('pop-claim-btn');
  if(clk)clk.innerText=formatMMSS(popRemSec);
  const pct=popTotalSec>0?Math.min(100,Math.round(((popTotalSec-popRemSec)/popTotalSec)*100)):100;
  if(pr)pr.style.width=pct+'%';
  if(popRemSec<=0){
    if(st){st.style.color='#059669';st.innerText=T('popDone');}
    if(cb)cb.style.display='block';
  } else if(popPaused){
    if(st){st.style.color='#fca5a5';st.innerText=T('popPaused');}
    if(cb)cb.style.display='none';
  } else {
    if(st){st.style.color='#cbd5e1';st.innerText=T('popRunning');}
    if(cb)cb.style.display='none';
  }
  syncFramePauseState();
}

async function openPopTimerModal(){
  if(popTimerIv){clearInterval(popTimerIv);popTimerIv=null;}
  document.getElementById('pop-m-title').innerText=T('popCardT');
  document.getElementById('pop-claim-btn').innerText=T('popClaim');
  document.getElementById('pop-timer-modal').style.display='flex';

  const r=await fetch('/api/pop_ads/'+userId+'?_t='+Date.now());
  popCfg=await r.json();

  popTotalSec=popCfg.total_sec||120;
  popRemSec=popTotalSec;
  popStopSec=popCfg.stop_sec||0;
  popSincePause=0;
  popPaused=false;
  document.getElementById('pop-m-sub').innerText=`🪙 +${popCfg.pop_coin} ${T('coins')} • ⏱ ${formatMMSS(popTotalSec)}`+(popStopSec>0?` • ⏸ ${popStopSec}s`:'');

  execPopScriptsInPage(popCfg.ads, true);
  reloadPopFrame(false);

  const sr=await fetch('/api/pop_start',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({uid:userId})});
  const sd=await sr.json();
  popToken=sd.token||null;

  updatePopClockUI();

  popTimerIv=setInterval(()=>{
    if(popPaused||popRemSec<=0)return;
    popRemSec=Math.max(0,popRemSec-1);
    popSincePause++;
    if(popRemSec>0 && popStopSec>0 && popSincePause>=popStopSec){
      popPaused=true;
      popSincePause=0;
      execPopScriptsInPage(popCfg?.ads, true);
      reloadPopFrame(true);
    }
    updatePopClockUI();
    if(popRemSec<=0){clearInterval(popTimerIv);popTimerIv=null;}
  },1000);
}

function resumePopTimer(preferredUrl, alreadyOpened){
  if(popRemSec<=0)return;
  triggerPopunderClick(true, preferredUrl, alreadyOpened);
  popPaused=false;
  popSincePause=0;
  updatePopClockUI();
}

function closePopTimerModal(){
  if(popTimerIv){clearInterval(popTimerIv);popTimerIv=null;}
  document.getElementById('pop-timer-modal').style.display='none';
  const box=document.getElementById('pop-banners-area');
  if(box)box.innerHTML='';
  const inj=document.getElementById('pop-injected-scripts');
  if(inj)inj.innerHTML='';
}
setTimeout(()=>{fetch('/api/pop_ads/'+userId+'?_t='+Date.now()).then(r=>r.json()).then(d=>{if(!popCfg)popCfg=d;}).catch(()=>{});},1200);
async function claimPopCoins(){
  const r=await fetch('/api/pop_claim',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({uid:userId,token:popToken})});
  const d=await r.json();
  alert(d.msg);
  if(d.status==='success'){
    closePopTimerModal();
    loadUser();
  }
}

function likeCurrent(){if(!curFile.likes)curFile.likes=[];if(!curFile.likes.includes(userId)){curFile.likes.push(userId);document.getElementById('det-likes').innerText=curFile.likes.length;document.getElementById('btn-like').innerText='❤️ '+T('liked');fetch('/api/action',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action:'like',uid:userId,file_id:curFile._id})});}}
async function saveCurrent(){
  const fid=curFile._id;
  if(!userState.favorites)userState.favorites=[];
  const wasSaved=userState.favorites.includes(fid);
  if(wasSaved){userState.favorites=userState.favorites.filter(x=>x!==fid);document.getElementById('btn-save').innerText='🔖 '+T('save');}
  else{userState.favorites.push(fid);document.getElementById('btn-save').innerText='✅ '+T('saved');}
  renderFavs();
  const r=await fetch('/api/action',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action:'favorite',uid:userId,file_id:fid})});
  const d=await r.json();
  document.getElementById('btn-save').innerText=d.saved?('✅ '+T('saved')):('🔖 '+T('save'));
  loadUser();
}
function shareCurrent(){
  const refUrl=`https://t.me/${botUsername}?start=${userId}`;
  const shareTxt=`🔥 Watch "${curFile.title}" & thousands of Movies/Series on ${siteName}!`;
  openTgLink(`https://t.me/share/url?url=${encodeURIComponent(refUrl)}&text=${encodeURIComponent(shareTxt)}`);
}
function renderRating(){const rs=curFile.ratings||[],avg=rs.length?(rs.reduce((a,b)=>a+b.stars,0)/rs.length).toFixed(1):'0.0';document.getElementById('rate-avg').innerText=`⭐ ${avg} (${rs.length})`;const my=(rs.find(r=>r.uid===userId)||{}).stars||0;document.getElementById('star-row').innerHTML=[1,2,3,4,5].map(n=>`<button class="star-b ${n<=my?'lit':''}" onclick="rateVideo(${n})">★</button>`).join('');}
async function rateVideo(stars){await fetch('/api/action',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action:'rate',uid:userId,file_id:curFile._id,stars})});if(!curFile.ratings)curFile.ratings=[];curFile.ratings=curFile.ratings.filter(x=>x.uid!==userId);curFile.ratings.push({uid:userId,stars});renderRating();}

function renderComments(){
  const cs=curFile.comments||[];
  document.getElementById('det-cmt-list').innerHTML=cs.map(c=>{
    const fn=(c.full_name||('User '+c.uid)).replace(/</g,'&lt;');
    const av=c.photo_url||`/api/avatar/${c.uid}?n=${encodeURIComponent(fn.slice(0,8))}`;
    const fb=`/api/avatar/${c.uid}?n=${encodeURIComponent(fn.slice(0,8))}`;
    const txt=String(c.text||'').replace(/</g,'&lt;');
    return `<div class="cmt-row">
      <img class="cmt-av" src="${av}" onerror="this.onerror=null;this.src='${fb}'" alt="U">
      <div style="flex:1;min-width:0;">
        <div style="font-size:12.5px;display:flex;flex-wrap:wrap;align-items:center;gap:4px;">
          <b>${fn}</b>
          <span class="cmt-uid">ID: ${c.uid}</span>
          <small style="color:#94a3b8;font-size:10.5px;">${c.time||''}</small>
        </div>
        <div style="font-size:13.5px;color:#1e293b;margin-top:2px;word-break:break-word;">${txt}</div>
      </div>
    </div>`;
  }).join('')||`<p style='color:#94a3b8;font-size:13px;'>${T('noCmts')}</p>`;
}
async function sendComment(){
  const i=document.getElementById('cmt-inp'), t=i.value.trim();
  if(!t||!curFile)return;
  i.value='';
  const r=await fetch('/api/action',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action:'comment',uid:userId,full_name:userFullName,photo_url:userPhotoUrl,file_id:curFile._id,text:t})});
  const d=await r.json();
  if(!curFile.comments)curFile.comments=[];
  if(d.comment)curFile.comments.push(d.comment);
  curFile.comments_count=curFile.comments.length;
  document.getElementById('det-cmts-cnt').innerText=curFile.comments.length;
  document.getElementById('cmt-cnt-h').innerText=curFile.comments.length;
  renderComments();
}

function switchTab(id,el,tp){
  document.querySelectorAll('.page').forEach(p=>p.classList.remove('active'));
  document.getElementById('page-'+id).classList.add('active');
  document.querySelectorAll('.nav-i').forEach(n=>n.classList.remove('active'));
  if(el)el.classList.add('active');
  if(id!=='home'){document.body.classList.remove('yt-search-idle');}
  if(id==='home'){activeType=tp||'all';feedLimit=10;updateSearchUIMode();renderTopSlider();renderFeed();window.scrollTo({top:0,behavior:'smooth'});}
  if(id==='favorite')renderFavs();
  if(id==='profile'){loadUser();loadEarn();}
  if(id==='tools')renderTools();
}

const TOOLS=[
  {id:'age',sec:'🔥 Popular Tools',ico:'🎂',bg:'#fef3c7',bl:'#ddd6fe',name:'Age Calculator',desc:'Calculate exact age'},
  {id:'bmi',sec:'🔥 Popular Tools',ico:'⚖️',bg:'#e0e7ff',bl:'#fbcfe8',name:'BMI Calculator',desc:'Body Mass Index'},
  {id:'curr',sec:'🔥 Popular Tools',ico:'💱',bg:'#d1fae5',bl:'#a7f3d0',name:'Currency Converter',desc:'Convert currencies'},
  {id:'love',sec:'🔥 Popular Tools',ico:'💘',bg:'#ffe4e6',bl:'#fecdd3',name:'Love Match',desc:'Love compatibility'},
  {id:'pass',sec:'🛡️ Utility Tools',ico:'🔐',bg:'#e0f2fe',bl:'#bae6fd',name:'Password Generator',desc:'Strong passwords'},
  {id:'blood',sec:'🛡️ Utility Tools',ico:'🩸',bg:'#fee2e2',bl:'#fecaca',name:'Blood Group Finder',desc:'Donor compatibility'},
  {id:'qr',sec:'🛡️ Utility Tools',ico:'📱',bg:'#f3e8ff',bl:'#e9d5ff',name:'QR Code Generator',desc:'Create QR for link'},
  {id:'rand',sec:'🛡️ Utility Tools',ico:'🎲',bg:'#fef9c3',bl:'#fde68a',name:'Random Picker',desc:'Pick random item'},
  {id:'style',sec:'⚡ Exclusive Tools',ico:'✨',bg:'#fae8ff',bl:'#e9d5ff',name:'Stylish Text Maker',desc:'Stylish Unicode fonts'},
  {id:'tasbih',sec:'⚡ Exclusive Tools',ico:'📿',bg:'#dcfce7',bl:'#bbf7d0',name:'Tasbih Counter',desc:'Digital tasbih counter'},
  {id:'tz',sec:'⚡ Exclusive Tools',ico:'🌍',bg:'#dbeafe',bl:'#bfdbfe',name:'Time Zone Converter',desc:'World live times'},
  {id:'unit',sec:'🧰 More Useful Tools',ico:'📏',bg:'#e0f2fe',bl:'#bae6fd',name:'Unit Converter',desc:'Length, weight, temp',n:1},
  {id:'pct',sec:'🧰 More Useful Tools',ico:'📊',bg:'#fef3c7',bl:'#fde68a',name:'Percentage Calculator',desc:'Calculate percentage',n:1},
  {id:'emi',sec:'🧰 More Useful Tools',ico:'💰',bg:'#d1fae5',bl:'#a7f3d0',name:'EMI Calculator',desc:'Monthly loan EMI',n:1},
  {id:'ddiff',sec:'🧰 More Useful Tools',ico:'📅',bg:'#f3e8ff',bl:'#e9d5ff',name:'Date Difference',desc:'Days between dates',n:1},
  {id:'word',sec:'🧰 More Useful Tools',ico:'🔤',bg:'#e0e7ff',bl:'#fecdd3',name:'Text Case & Word Count',desc:'Case & word count',n:1},
  {id:'zakat',sec:'🧰 More Useful Tools',ico:'🕌',bg:'#fef9c3',bl:'#bbf7d0',name:'Zakat Calculator',desc:'2.5% Zakat calc',n:1},
  {id:'color',sec:'🧰 More Useful Tools',ico:'🎨',bg:'#ffe4e6',bl:'#fbcfe8',name:'Color Picker',desc:'HEX, RGB, HSL codes',n:1},
  {id:'short',sec:'🌟 More Tools',ico:'🔗',bg:'#e0f2fe',bl:'#ddd6fe',name:'Link Shortener',desc:'Shorten with Ad Gate'},
  {id:'mrec',sec:'🌟 More Tools',ico:'🎬',bg:'#f1f5f9',bl:'#fecaca',name:'Movie Recommendation',desc:'Join Movie Group'}
];

function renderTools(){
  const q=(document.getElementById('tool-search').value||'').toLowerCase(), secs=[...new Set(TOOLS.map(t=>t.sec))]; let h='';
  secs.forEach(s=>{
    const its=TOOLS.filter(t=>t.sec===s&&(!q||t.name.toLowerCase().includes(q)||t.desc.toLowerCase().includes(q))); if(!its.length)return;
    h+=`<div class="sec-head"><span>${trPostText(s)}</span></div><div class="t-grid">`+its.map(t=>`<div class="t-card" onclick="openTool('${t.id}')"><div class="t-blob" style="background:${t.bl};"></div>${t.n?'<span class="t-new">NEW</span>':''}<div class="t-ico" style="background:${t.bg};">${t.ico}</div><div class="t-name">${trPostText(t.name)}</div><div class="t-desc">${trPostText(t.desc)}</div></div>`).join('')+`</div>`;
  });
  document.getElementById('tools-container').innerHTML=h;
}

let tasbihCnt=0;
function openTool(id){
  const t=TOOLS.find(x=>x.id===id); document.getElementById('tool-m-title').innerText=t.ico+' '+trPostText(t.name);
  const b=document.getElementById('tool-m-body'); document.getElementById('tool-modal').style.display='flex';
  const ui={
    age:`<span class="tool-lbl">Date of Birth</span><input type="date" id="ti1" class="s-input" value="2002-05-15"><br><br><button class="btn-p" onclick="calcAge()">Calculate</button><div id="tr" class="tool-res"></div>`,
    bmi:`<span class="tool-lbl">Weight (kg)</span><input type="number" id="ti1" class="s-input" placeholder="65"><span class="tool-lbl">Height (cm)</span><input type="number" id="ti2" class="s-input" placeholder="170"><br><br><button class="btn-p" onclick="calcBMI()">Calculate BMI</button><div id="tr" class="tool-res"></div>`,
    curr:`<span class="tool-lbl">Amount</span><input type="number" id="ti1" class="s-input" value="100"><span class="tool-lbl">From</span><select id="ti2" class="s-input"><option>USD</option><option>BDT</option><option>SAR</option><option>AED</option><option>INR</option><option>EUR</option><option>GBP</option><option>MYR</option></select><span class="tool-lbl">To</span><select id="ti3" class="s-input"><option>BDT</option><option>USD</option><option>SAR</option><option>AED</option><option>INR</option><option>EUR</option></select><br><br><button class="btn-p" onclick="calcCurr()">Convert</button><div id="tr" class="tool-res"></div>`,
    love:`<span class="tool-lbl">Your Name</span><input id="ti1" class="s-input" placeholder="Rahim"><span class="tool-lbl">Partner Name</span><input id="ti2" class="s-input" placeholder="Karim"><br><br><button class="btn-p" onclick="calcLove()">Check Match 💘</button><div id="tr" class="tool-res"></div>`,
    pass:`<span class="tool-lbl">Length</span><input type="number" id="ti1" class="s-input" value="12" min="6" max="32"><br><br><button class="btn-p" onclick="genPass()">Generate</button><div id="tr" class="tool-res"></div>`,
    blood:`<span class="tool-lbl">Blood Group</span><select id="ti1" class="s-input" onchange="showBlood()"><option value="O+">O+</option><option value="O-">O-</option><option value="A+">A+</option><option value="A-">A-</option><option value="B+">B+</option><option value="B-">B-</option><option value="AB+">AB+</option><option value="AB-">AB-</option></select><div id="tr" class="tool-res"></div>`,
    qr:`<span class="tool-lbl">Link or Text</span><input id="ti1" class="s-input" placeholder="https://google.com"><br><br><button class="btn-p" onclick="genQR()">Generate QR</button><div id="tr" class="tool-res" style="text-align:center;"></div>`,
    rand:`<span class="tool-lbl">Comma separated items</span><textarea id="ti1" class="s-input" rows="3" placeholder="Ali, Karim, Rahim"></textarea><br><br><button class="btn-p" onclick="pickRand()">Pick Random</button><div id="tr" class="tool-res"></div>`,
    style:`<span class="tool-lbl">English Text</span><input id="ti1" class="s-input" placeholder="Moviee Link" onkeyup="genStyle()"><div id="tr" class="tool-res"></div>`,
    tasbih:`<h1 id="tcnt" style="font-size:48px;color:#10b981;margin:8px 0;">${tasbihCnt}</h1><button class="btn-p" onclick="tasbihCnt++;document.getElementById('tcnt').innerText=tasbihCnt">Count (+1)</button><br><br><button class="btn-p" style="background:#64748b;" onclick="tasbihCnt=0;document.getElementById('tcnt').innerText=0">Reset</button>`,
    tz:`<div id="tr" class="tool-res"></div>`,
    unit:`<span class="tool-lbl">Value</span><input type="number" id="ti1" class="s-input" value="5"><span class="tool-lbl">Convert</span><select id="ti2" class="s-input"><option value="km_m">KM ➔ Meter</option><option value="kg_g">KG ➔ Gram</option><option value="kg_lb">KG ➔ Pound</option><option value="c_f">°C ➔ °F</option><option value="f_c">°F ➔ °C</option></select><br><br><button class="btn-p" onclick="calcUnit()">Convert</button><div id="tr" class="tool-res"></div>`,
    pct:`<span class="tool-lbl">Percentage %</span><input type="number" id="ti1" class="s-input" placeholder="15"><span class="tool-lbl">Total</span><input type="number" id="ti2" class="s-input" placeholder="1000"><br><br><button class="btn-p" onclick="calcPct()">Calculate</button><div id="tr" class="tool-res"></div>`,
    emi:`<span class="tool-lbl">Loan Amount</span><input type="number" id="ti1" class="s-input" placeholder="100000"><span class="tool-lbl">Annual Interest %</span><input type="number" id="ti2" class="s-input" placeholder="10"><span class="tool-lbl">Months</span><input type="number" id="ti3" class="s-input" placeholder="12"><br><br><button class="btn-p" onclick="calcEMI()">Calculate EMI</button><div id="tr" class="tool-res"></div>`,
    ddiff:`<span class="tool-lbl">Start Date</span><input type="date" id="ti1" class="s-input" value="2026-01-01"><span class="tool-lbl">End Date</span><input type="date" id="ti2" class="s-input" value="2026-12-31"><br><br><button class="btn-p" onclick="calcDDiff()">Calculate Days</button><div id="tr" class="tool-res"></div>`,
    word:`<span class="tool-lbl">Enter Text</span><textarea id="ti1" class="s-input" rows="3" placeholder="Hello World 2026" onkeyup="calcWord()"></textarea><div style="display:flex;gap:6px;margin-top:8px;"><button class="btn-p" onclick="ti1.value=ti1.value.toUpperCase();calcWord()">UPPER</button><button class="btn-p" onclick="ti1.value=ti1.value.toLowerCase();calcWord()">lower</button></div><div id="tr" class="tool-res"></div>`,
    zakat:`<span class="tool-lbl">Total Wealth</span><input type="number" id="ti1" class="s-input" placeholder="500000"><span class="tool-lbl">Debt (if any)</span><input type="number" id="ti2" class="s-input" placeholder="0" value="0"><br><br><button class="btn-p" onclick="calcZakat()">Calculate 2.5%</button><div id="tr" class="tool-res"></div>`,
    color:`<span class="tool-lbl">Pick Color</span><input type="color" id="ti1" value="#6c5ce7" style="width:100%;height:50px;border:none;cursor:pointer;" oninput="pickCol()"><div id="tr" class="tool-res"></div>`,
    short:`<span class="tool-lbl">Long URL</span><input id="ti1" class="s-input" placeholder="https://google.com"><br><br><button class="btn-p" onclick="shortUrl()">Shorten Link (With Ads)</button><div id="tr" class="tool-res"></div>`,
    mrec: recGroupLink
      ? `<p style="font-size:13.5px;color:#475569;margin-bottom:12px;">Join our official Movie Recommendation group!</p><div class="tool-res" style="margin-bottom:12px;text-align:center;">🔗 <b>${recGroupLink}</b></div><button class="btn-p" onclick="openTgLink('${recGroupLink}')">👥 Join Movie Group</button><br><br><button class="btn-p" style="background:#0f172a;" onclick="navigator.clipboard.writeText('${recGroupLink}');alert('✅ Group Link Copied!')">📋 Copy Group Link</button>`
      : `<div class="tool-res" style="text-align:center;">⚠️ Group link not set yet!<br><small>Admin: use <b>/setrecgroup https://t.me/...</b></small></div>`
  };
  b.innerHTML=ui[id];
  if(id==='blood')showBlood();
  if(id==='tz'){const zs=[['🇧🇩 Dhaka','Asia/Dhaka'],['🇸🇦 Riyadh','Asia/Riyadh'],['🇦🇪 Dubai','Asia/Dubai'],['🇮🇳 Delhi','Asia/Kolkata'],['🇬🇧 London','Europe/London'],['🇺🇸 New York','America/New_York']];document.getElementById('tr').innerHTML=zs.map(z=>`<b>${z[0]}:</b> ${new Date().toLocaleTimeString('en-US',{timeZone:z[1]})}`).join('<br>');}
  if(id==='color')pickCol();
}

function calcAge(){const d=new Date(ti1.value),n=new Date();if(isNaN(d))return;let y=n.getFullYear()-d.getFullYear(),m=n.getMonth()-d.getMonth(),dd=n.getDate()-d.getDate();if(dd<0){m--;dd+=30;}if(m<0){y--;m+=12;}tr.innerHTML=`🎂 <b>${y} Years, ${m} Months, ${dd} Days</b><br>Total Days: ${Math.floor((n-d)/86400000)}`;}
function calcBMI(){const w=+ti1.value,h=+ti2.value/100;if(!w||!h)return;const bmi=(w/(h*h)).toFixed(1);tr.innerHTML=`⚖️ BMI: <b>${bmi}</b> (${bmi<18.5?'Underweight':bmi<25?'Normal':bmi<30?'Overweight':'Obese'})`;}
async function calcCurr(){const r=await(await fetch('/api/rates')).json(),v=+ti1.value*(r[ti3.value]/r[ti2.value]);tr.innerHTML=`💱 <b>${ti1.value} ${ti2.value} = ${v.toFixed(2)} ${ti3.value}</b>`;}
function calcLove(){const s=(ti1.value+ti2.value).toLowerCase().replace(/\s/g,'');if(!s)return;let h=0;for(let i=0;i<s.length;i++)h=(h*31+s.charCodeAt(i))%101;tr.innerHTML=`💘 Compatibility: <b>${Math.max(45,h)}%</b> ❤️`;}
function genPass(){const cs="ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnpqrstuvwxyz23456789!@#$%&*",n=Math.min(32,Math.max(6,+ti1.value||12));let p="";for(let i=0;i<n;i++)p+=cs[Math.floor(Math.random()*cs.length)];tr.innerHTML=`🔐 <b>${p}</b>`;}
function showBlood(){const m={'O+':'Give: O+,A+,B+,AB+ | Take: O+,O-','O-':'Universal Donor! | Take: O-','A+':'Give: A+,AB+ | Take: A+,A-,O+,O-','A-':'Give: A+,A-,AB+,AB- | Take: A-,O-','B+':'Give: B+,AB+ | Take: B+,B-,O+,O-','B-':'Give: B+,B-,AB+,AB- | Take: B-,O-','AB+':'Give: AB+ | Take: All','AB-':'Give: AB+,AB- | Take: AB-,A-,B-,O-'};tr.innerHTML=`🩸 <b>${ti1.value}:</b><br>${m[ti1.value]}`;}
function genQR(){if(!ti1.value)return;tr.innerHTML=`<img src="https://api.qrserver.com/v1/create-qr-code/?size=180x180&data=${encodeURIComponent(ti1.value)}" style="border-radius:10px;">`;}
function pickRand(){const a=ti1.value.split(/[,\n]+/).map(x=>x.trim()).filter(Boolean);if(a.length)tr.innerHTML=`🎲 Winner: <b>${a[Math.floor(Math.random()*a.length)]}</b>`;}
function genStyle(){const t=ti1.value;if(!t){tr.innerHTML='';return;}const mp=(a,b)=>[...t].map(c=>{const i=c.charCodeAt(0);if(i>=65&&i<=90)return String.fromCodePoint(a+i-65);if(i>=97&&i<=122)return String.fromCodePoint(b+i-97);return c;}).join('');tr.innerHTML=[mp(0x1D400,0x1D41A),mp(0x1D4D0,0x1D4EA),mp(0x1D5D4,0x1D5EE),mp(0x1D670,0x1D68A),`★彡 ${t} 彡★`].map(x=>`<div style="padding:4px 0;border-bottom:1px solid #ddd;">${x}</div>`).join('');}
function calcUnit(){const v=+ti1.value,k=ti2.value,r=k==='km_m'?v*1000:k==='kg_g'?v*1000:k==='kg_lb'?v*2.20462:k==='c_f'?(v*9/5)+32:(v-32)*5/9;tr.innerHTML=`📏 Result: <b>${r.toFixed(2)}</b>`;}
function calcPct(){tr.innerHTML=`📊 ${ti1.value}% of ${ti2.value} = <b>${((+ti1.value/100)*+ti2.value).toFixed(2)}</b>`;}
function calcEMI(){const P=+ti1.value,r=(+ti2.value/12)/100,n=+ti3.value;if(!P||!n)return;const e=r?(P*r*Math.pow(1+r,n))/(Math.pow(1+r,n)-1):P/n;tr.innerHTML=`💰 Monthly EMI: <b>${e.toFixed(2)}</b><br>Total: ${(e*n).toFixed(2)}`;}
function calcDDiff(){const d1=new Date(ti1.value),d2=new Date(ti2.value);if(isNaN(d1)||isNaN(d2))return;tr.innerHTML=`📅 Difference: <b>${Math.abs(Math.round((d2-d1)/86400000))} Days</b>`;}
function calcWord(){const t=ti1.value;tr.innerHTML=`Words: <b>${t.trim()?t.trim().split(/\s+/).length:0}</b> | Chars: <b>${t.length}</b>`;}
function calcZakat(){const net=Math.max(0,(+ti1.value||0)-(+ti2.value||0));tr.innerHTML=`🕌 Net Wealth: <b>${net}</b><br>Zakat (2.5%): <b>${(net*0.025).toFixed(2)}</b>`;}
function pickCol(){const h=ti1.value,r=parseInt(h.slice(1,3),16),g=parseInt(h.slice(3,5),16),b=parseInt(h.slice(5,7),16);tr.innerHTML=`HEX: <b>${h}</b><br>RGB: <b>rgb(${r},${g},${b})</b>`;}
async function shortUrl(){const res=await(await fetch('/api/shorten',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({url:ti1.value})})).json();if(res.status==='success'){tr.innerHTML=`🔗 <a href="${res.short_url}" target="_blank">${res.short_url}</a><br><br><button class="btn-p" onclick="navigator.clipboard.writeText('${res.short_url}');alert('✅ Short Link Copied!')">📋 Copy Short Link</button>`;}else{tr.innerHTML=res.msg;}}

let earnState=null, pendingTaskData=null;
function renderEarnUI(){
  const d=earnState; if(!d)return;
  let h=`<div class="card-box"><b>${T('spinTitle')} (${d.spins_done}/${d.spin_limit})</b> <small style="color:#64748b;">(${d.task_step||1} ${T('step')})</small><br><br><button class="btn-p" onclick="doEarn('spin')" ${d.spins_done>=d.spin_limit?'disabled':''}>${T('spinBtn')}</button></div>`;
  h+=`<div class="card-box"><b>${T('taskTitle')} (${d.tasks_done}/${d.task_limit})</b> <small style="color:#64748b;">(${d.task_step||1} ${T('step')})</small><br><br><button class="btn-p" onclick="doEarn('task')" ${d.tasks_done>=d.task_limit?'disabled':''}>${T('taskBtn')}</button></div>`;
  (d.custom_tasks||[]).forEach((t,idx)=>{
    const dn=(d.custom_tasks_done||[]).includes(t._id);
    if(t.task_type==='tg_join'){
      h+=`<div class="card-box"><b>📢 ${trPostText(t.title)} (+${t.coin}C)</b><div style="font-size:11.5px;color:#64748b;margin:4px 0 10px 0;">${T('tgHint')}</div><div style="display:flex;gap:8px;"><button class="btn-p" style="background:linear-gradient(90deg,#0ea5e9,#2563eb);" onclick="openTgLink('${t.link}')">${T('joinBtn')}</button><button class="btn-p" onclick="verifyTgTask('${t._id}')" ${dn?'disabled':''}>${dn?T('verDone'):T('verBtn')}</button></div></div>`;
      return;
    }
    const isZ=(t.task_type==='zone'||!!t.zone_id);
    const badge=isZ?`📺 Monetag Zone (${t.zone_id})`:`🔗 Direct Link`;
    const stp=t.steps>0?t.steps:(d.task_step||1);
    h+=`<div class="card-box"><b>💎 ${trPostText(t.title)} (+${t.coin}C)</b><div style="font-size:11.5px;color:#64748b;margin:4px 0 10px 0;">${badge} • ${stp} ${T('step')}</div><button class="btn-p" onclick="doCustomEarnIdx(${idx})" ${dn?'disabled':''}>${dn?T('doneBtn'):T('compBtn')}</button></div>`;
  });
  document.getElementById('earn-area').innerHTML=h;
}
async function loadEarn(){
  const r=await fetch('/api/earn_info/'+userId);
  earnState=await r.json();
  renderEarnUI();
}

async function verifyTgTask(tid){
  const r=await fetch('/api/verify_tg_task',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({uid:userId,task_id:tid})});
  const d=await r.json();
  alert(d.msg);
  if(d.status==='success'){loadUser();loadEarn();}
}

function renderTaskStepModal(){
  if(!pendingTaskData)return;
  const {title,currentStep,totalSteps,mode,zoneList,linkList,fixedZone,fixedLink,waitT}=pendingTaskData;
  document.getElementById('task-step-badge').innerText=`${T('step')} ${currentStep} / ${totalSteps}`;
  document.getElementById('task-modal-title').innerText=title||'Task Verification';
  let h='';
  if(mode==='zone'){
    document.getElementById('task-modal-desc').innerText=`Monetag Zone (${fixedZone})`;
    h+=`<button class="unlock-opt" style="background:linear-gradient(90deg,#6c5ce7,#4f46e5);" onclick="runTaskMonetag('${fixedZone}')"><span>📺 Monetag Ad (${T('step')} ${currentStep}/${totalSteps})</span><span>Zone ${fixedZone} ⚡</span></button>`;
  } else if(mode==='link'){
    document.getElementById('task-modal-desc').innerText=T('adMsg');
    h+=`<button class="unlock-opt" style="background:linear-gradient(90deg,#ff512f,#dd2476);" onclick="runTaskLink('${encodeURIComponent(fixedLink)}')"><span>🔗 Direct Link Ad (${T('step')} ${currentStep}/${totalSteps})</span><span>${waitT}s ⏳</span></button>`;
  } else {
    document.getElementById('task-modal-desc').innerText=T('adMsg');
    const rz=zoneList.length?zoneList[Math.floor(Math.random()*zoneList.length)]:null;
    const rl=pickNextAdLink(linkList,null);
    if(rz)h+=`<button class="unlock-opt" style="background:linear-gradient(90deg,#6c5ce7,#4f46e5);" onclick="runTaskMonetag('${rz}')"><span>📺 Monetag Ad</span><span>${T('step')} ${currentStep}/${totalSteps} ⚡</span></button>`;
    if(rl)h+=`<button class="unlock-opt" style="background:linear-gradient(90deg,#ff512f,#dd2476);" onclick="runTaskLink('${encodeURIComponent(rl)}')"><span>🔗 Direct Link</span><span>${waitT}s ⏳</span></button>`;
  }
  document.getElementById('task-options-area').innerHTML=h;
  document.getElementById('task-ad-modal').style.display='flex';
}

async function completeTaskStep(){
  if(!pendingTaskData)return;
  if(pendingTaskData.currentStep<pendingTaskData.totalSteps){pendingTaskData.currentStep++;renderTaskStepModal();return;}
  const tp=pendingTaskData.claimType, tok=curAdToken; curAdToken=null;
  const ok=await claimEarn(tp,tok);
  if(ok){pendingTaskData=null;document.getElementById('task-ad-modal').style.display='none';}
  else if(pendingTaskData)renderTaskStepModal();
}

async function runTaskMonetag(zid){
  document.getElementById('task-ad-modal').style.display='none';
  await startServerAdToken('earn',pendingTaskData?pendingTaskData.claimType:'earn','monetag');
  const mWait=Number(adConfig.monetag_wait||0), t0=Date.now(), ok=await ensureZoneSdk(zid);
  if(ok&&typeof window['show_'+zid]==='function'){
    try{
      await window['show_'+zid]();
      const el=(Date.now()-t0)/1000;
      if(adConfig.strict_ad && mWait>0 && el<mWait){curAdToken=null;alert(`❌ Too fast (${Math.floor(el)}s)!`);if(pendingTaskData)renderTaskStepModal();return;}
      await completeTaskStep(); return;
    }catch(e){curAdToken=null;alert('❌ Ad not completed!');if(pendingTaskData)renderTaskStepModal();return;}
  }
  curAdToken=null; alert('⚠️ Monetag ad failed to load, use Direct Link.');
  if(pendingTaskData)renderTaskStepModal();
}

function runTaskLink(encLink){
  const link=decodeURIComponent(encLink||''), wt=(pendingTaskData&&pendingTaskData.waitT)||10;
  const pool=(pendingTaskData&&pendingTaskData.linkList&&pendingTaskData.linkList.length)?pendingTaskData.linkList:[link];
  document.getElementById('task-ad-modal').style.display='none';
  runAdTimer(link,wt,async()=>{await completeTaskStep();},()=>{if(pendingTaskData)renderTaskStepModal();},{kind:'earn',target:pendingTaskData?pendingTaskData.claimType:'earn',adLinks:pool});
}

async function doEarn(tp){
  const ad=await(await fetch('/api/get_earn_ad/'+tp)).json();
  const zList=ad.zone_ids||zoneIds||[], lList=ad.ad_links||[], steps=Math.max(1,ad.task_step||(earnState&&earnState.task_step)||1);
  if(!zList.length&&!lList.length)return claimEarn(tp,null);
  pendingTaskData={claimType:tp,title:tp==='spin'?T('spinTitle'):T('taskTitle'),mode:'popup',totalSteps:steps,currentStep:1,zoneList:zList,linkList:lList,waitT:ad.wait_time||adConfig.task_wait_sec||10};
  renderTaskStepModal();
}

function doCustomEarnIdx(idx){
  if(!earnState||!earnState.custom_tasks)return;
  const t=earnState.custom_tasks[idx]; if(!t)return;
  const steps=t.steps>0?t.steps:(earnState.task_step||1), isZ=(t.task_type==='zone'||!!t.zone_id);
  pendingTaskData={claimType:'custom_'+t._id,title:'💎 '+t.title,mode:isZ?'zone':'link',totalSteps:Math.max(1,steps),currentStep:1,fixedZone:t.zone_id||'',fixedLink:t.link||'',zoneList:[],linkList:t.link?[t.link]:[],waitT:earnState.wait_time||adConfig.task_wait_sec||10};
  renderTaskStepModal();
}

function doCustomEarn(id,lk){runAdTimer(lk,10,()=>claimEarn('custom_'+id,curAdToken),null,{kind:'earn',target:'custom_'+id,adLinks:[lk]});}
async function claimEarn(tp,adTok){
  const d=await(await fetch('/api/claim_earn',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({uid:userId,type:tp,ad_token:adTok})})).json();
  alert(d.msg); loadUser(); loadEarn(); return d.status==='success';
}
async function redeemCoupon(){const c=document.getElementById('coupon-inp').value.trim();if(!c)return;const d=await(await fetch('/api/redeem',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({uid:userId,code:c})})).json();alert(d.msg);if(d.status==='success'){document.getElementById('coupon-inp').value='';loadUser();}}
async function sendMovieRequest(){
  const n=document.getElementById('req-inp').value.trim();
  if(!n)return;
  const d=await(await fetch('/api/request_movie',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({uid:userId,full_name:userFullName,movie_name:n,source:'Profile'})})).json();
  alert(d.msg);
  document.getElementById('req-inp').value='';
}
async function buyWithCoin(pid,cost){if(!confirm(`${cost} Coins?`))return;const d=await(await fetch('/api/buy_with_coin',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({uid:userId,pkg_id:pid})})).json();alert(d.msg);loadUser();}
function switchPkgTab(tp, btn){
  document.querySelectorAll('.pkg-tab').forEach(b=>b.classList.remove('active'));
  if(btn)btn.classList.add('active');
  let cnt=0;
  document.querySelectorAll('#pkg-list-wrap .pkg-item').forEach(el=>{
    const show=(el.getAttribute('data-pkg-type')===tp);
    el.style.display=show?'flex':'none';
    if(show)cnt++;
  });
  const emp=document.getElementById('pkg-empty-msg');
  if(emp){emp.innerText=T('noPkg');emp.style.display=cnt===0?'block':'none';}
}
switchPkgTab('coin', document.querySelector('.pkg-tab.active'));
function copyRef(){const i=document.getElementById('ref-inp');i.select();navigator.clipboard.writeText(i.value);alert('✅ Link Copied!');}
hydrateAppFast();
</script>
</body>
</html>"""

def _fetch_shell_payload():
    now = time.time()
    db_ver = get_db_cache_ver()
    if (
        SHELL_DATA_CACHE["data"] is not None
        and SHELL_DATA_CACHE.get("ver") == db_ver
        and (now - SHELL_DATA_CACHE["ts"]) < 60
    ):
        return SHELL_DATA_CACHE["data"]

    def q_config():
        try: return sync_db["config"].find_one({"_id": "settings"}) or {}
        except: return {}

    def q_cats():
        try: return [c["name"] for c in sync_db["categories"].find()]
        except: return []

    def q_langs():
        try: return [l["name"] for l in sync_db["languages"].find()]
        except: return []

    def q_promos():
        try: return list(sync_db["promotions"].find())
        except: return []

    def q_upcs():
        try: return list(sync_db["upcoming"].find({"published": {"$ne": True}}, {"poster_b64": 0, "seasons": 0, "qualities": 0}).sort("_id", -1))
        except: return []

    def q_pkgs():
        try: return list(sync_db["packages"].find())
        except: return []

    def q_zones():
        try: return [z["zone_id"] for z in sync_db["zone_ids"].find()]
        except: return []

    def q_ad_links():
        try: return [l["link"] for l in sync_db["ad_links"].find() if l.get("link")]
        except: return []

    def q_tutorials():
        try: return list(sync_db["tutorials"].find())
        except: return []

    f_cfg = WEB_POOL.submit(q_config)
    f_cats = WEB_POOL.submit(q_cats)
    f_langs = WEB_POOL.submit(q_langs)
    f_promos = WEB_POOL.submit(q_promos)
    f_upcs = WEB_POOL.submit(q_upcs)
    f_pkgs = WEB_POOL.submit(q_pkgs)
    f_zones = WEB_POOL.submit(q_zones)
    f_links = WEB_POOL.submit(q_ad_links)
    f_tuts = WEB_POOL.submit(q_tutorials)

    config = f_cfg.result()
    cats = f_cats.result()
    langs = f_langs.result()
    promos = f_promos.result()
    upcs = f_upcs.result()
    pkgs = f_pkgs.result()
    zone_ids = f_zones.result()
    ad_links = f_links.result()
    raw_tuts = f_tuts.result()

    if not zone_ids and DEFAULT_ZONE_ID:
        zone_ids = [DEFAULT_ZONE_ID]

    live_url = get_live_web_url(config)
    for p in promos:
        p["_id"] = str(p["_id"])
        img = p.get("image") or ""
        if "/poster/" in img:
            p["image"] = f"{live_url}/poster/{img.split('/poster/', 1)[1]}"
        elif img.startswith("data:image"):
            p["image"] = f"{live_url}/poster/promo_{p['_id']}"

    for u in upcs:
        u["_id"] = str(u["_id"])
        tu = u.get("thumb_url") or ""
        if "/poster/" in tu:
            u["thumb_url"] = f"{live_url}/poster/{tu.split('/poster/', 1)[1]}"
        elif tu.startswith("data:image"):
            u["thumb_url"] = f"{live_url}/poster/upc_{u['_id']}"

    tutorials = []
    for t in raw_tuts:
        tutorials.append({
            "_id": str(t["_id"]),
            "lang": t.get("lang", "Bangla"),
            "title": t.get("title", "")
        })
    if not tutorials and config.get("tutorial_vid"):
        tutorials.append({"_id": "default", "lang": "Default", "title": "Tutorial"})

    payload = {
        "config": config,
        "cats": cats,
        "langs": langs,
        "promos": promos,
        "upcs": upcs,
        "pkgs": pkgs,
        "zone_ids": zone_ids,
        "ad_links": ad_links,
        "tutorials": tutorials
    }
    SHELL_DATA_CACHE["data"] = payload
    SHELL_DATA_CACHE["ts"] = time.time()
    SHELL_DATA_CACHE["ver"] = db_ver
    return payload

def _fetch_home_payload():
    now = time.time()
    db_ver = get_db_cache_ver()
    if (
        HOME_DATA_CACHE["data"] is not None
        and HOME_DATA_CACHE.get("ver") == db_ver
        and (now - HOME_DATA_CACHE["ts"]) < 120
    ):
        return HOME_DATA_CACHE["data"]

    with HOME_CACHE_LOCK:
        now = time.time()
        db_ver = get_db_cache_ver()
        if (
            HOME_DATA_CACHE["data"] is not None
            and HOME_DATA_CACHE.get("ver") == db_ver
            and (now - HOME_DATA_CACHE["ts"]) < 120
        ):
            return HOME_DATA_CACHE["data"]

        shell = _fetch_shell_payload()
        config = shell["config"]
        live_url = get_live_web_url(config)

        proj = {"branded_covers": 0, "non_video_fids": 0, "file_id": 0, "tg_thumb_id": 0}
        def _q_db(d):
            try: return list(d["files"].find({}, proj).sort("_id", -1))
            except: return []

        futs = [WEB_POOL.submit(_q_db, d) for d in get_extra_dbs_sync()]
        raw_files = []
        for ft in futs:
            raw_files.extend(ft.result())

        files = []
        for doc in raw_files:
            fid = str(doc["_id"])
            tu = doc.get("thumb_url") or ""
            if "/poster/" in tu:
                tu = f"{live_url}/poster/{tu.split('/poster/', 1)[1]}"
            elif tu.startswith("data:image"):
                tu = f"{live_url}/poster/{fid}"
            elif not tu or "placehold.co" in tu:
                tu = f"{live_url}/poster/default"

            indexed_seasons = []
            for si, s in enumerate(doc.get("seasons", [])):
                indexed_eps = []
                for ei, e in enumerate(s.get("episodes", [])):
                    ep_lbl = clean_ep_no(e.get("ep_no", "1"))
                    indexed_eps.append({
                        "ep_no": ep_lbl,
                        "orig_idx": ei,
                        "qualities": [
                            {"name": q.get("name", "HD"), "lang": q.get("lang", ""), "orig_idx": qi}
                            for qi, q in enumerate(e.get("qualities", []))
                        ]
                    })
                indexed_eps.sort(key=lambda x: natural_sort_key(x["ep_no"]))
                ssn_lbl = clean_season_no(s.get("season_no", "1"))
                indexed_seasons.append({
                    "season_no": ssn_lbl,
                    "orig_idx": si,
                    "episodes": indexed_eps
                })
            indexed_seasons.sort(key=lambda x: natural_sort_key(x["season_no"]))

            doc_cats = get_doc_categories(doc)
            yr_val = str(doc.get("year") or "").strip()
            if not yr_val:
                yi = extract_year_int(doc)
                if yi > 0: yr_val = str(yi)
            clean_doc = {
                "_id": fid,
                "type": doc.get("type", "movie"),
                "title": doc.get("title", ""),
                "name": doc.get("name", ""),
                "year": yr_val,
                "category": doc.get("category", "All"),
                "categories": doc_cats,
                "language": doc.get("language", ""),
                "is_premium": bool(doc.get("is_premium", False)),
                "thumb_url": tu,
                "pinned": bool(doc.get("pinned", False)),
                "ratings": doc.get("ratings", []),
                "created_at": doc.get("created_at", ""),
                "views": doc.get("views", 0),
                "likes": doc.get("likes", []),
                "comments": [],
                "comments_count": len(doc.get("comments", [])),
                "qualities": [
                    {"name": q.get("name", "HD"), "lang": q.get("lang", ""), "orig_idx": qi}
                    for qi, q in enumerate(doc.get("qualities", []))
                ],
                "seasons": indexed_seasons
            }
            files.append(clean_doc)

        files = sort_files_year_title(files)
        payload = {
            **shell,
            "files": files
        }
        HOME_DATA_CACHE["data"] = payload
        HOME_DATA_CACHE["ts"] = time.time()
        HOME_DATA_CACHE["ver"] = db_ver
        return payload

def warm_caches_loop():
    while True:
        try:
            warm_site_logo_sync()
            _fetch_home_payload()
        except: pass
        time.sleep(45)

@web.route('/')
def home():
    p = _fetch_home_payload()
    config = p["config"]
    tut_vid = config.get("tutorial_vid") or ""
    tut_ver = hashlib.md5((str(tut_vid) + str(len(p["tutorials"]))).encode()).hexdigest()[:8] if (tut_vid or p["tutorials"]) else "0"
    logo_val = config.get("start_logo") or config.get("site_name", "FB")
    logo_ver = hashlib.md5(str(logo_val).encode()).hexdigest()[:8]
    sn = config.get("site_name", "Moviee Link")
    site_name_hash = hashlib.md5(sn.encode("utf-8")).hexdigest()[:8]

    uid_arg = request.args.get("uid", "")
    initial_user = None
    if uid_arg.isdigit():
        try: initial_user = build_user_state_dict(int(uid_arg))
        except: pass

    initial_files = p["files"][:10] if p.get("files") else []
    mq_txt = config.get("marquee_text", "VLC Player অথবা MX Player দিয়ে চালিয়ে দেখুন। ✅ সাউন্ড/অডিও সমস্যা হলে ভিডিওটি ডাউনলোড করে দেখুন।")

    ad_config = {
        "ads_on": config.get("ads_on", True),
        "ad_browser": config.get("ad_browser", "inapp"),
        "strict_ad": bool(config.get("strict_ad", True)),
        "blur_sec": int(config.get("blur_sec", 20)),
        "coin_price": config.get("premium_vid_coin", 50),
        "prstep": max(1, int(config.get("prstep", 1))),
        "regstep": max(1, int(config.get("regstep", 1))),
        "relock_sec": get_relock_seconds(config),
        "prem_wait_time": int(config.get("prem_vid_wait", 10)),
        "task_wait_sec": int(config.get("task_wait_sec", 10)),
        "monetag_wait": int(config.get("monetag_wait", 4)),
        "ad_links": p["ad_links"],
        "zone_ids": p["zone_ids"],
        "wait_times": config.get("direk_wait", [5])
    }

    html_out = render_template_string(
        HTML_TEMPLATE,
        files_json=json.dumps(initial_files, default=str),
        categories_json=json.dumps(p["cats"]),
        languages_json=json.dumps(p["langs"]),
        promotions_json=json.dumps(p["promos"], default=str),
        upcoming_json=json.dumps(p["upcs"], default=str),
        zone_ids=p["zone_ids"],
        zone_ids_json=json.dumps(p["zone_ids"]),
        ad_config_json=json.dumps(ad_config),
        initial_user_json=json.dumps(initial_user),
        tutorials_json=json.dumps(p["tutorials"]),
        brand_name_json=json.dumps(config.get("brand_name", "")),
        pkgs=p["pkgs"],
        bot_username=BOT_USERNAME,
        admin_username=config.get("payment_admin", DEFAULT_ADMIN_USERNAME),
        site_name=sn,
        logo_ver=logo_ver,
        site_name_hash_json=json.dumps(site_name_hash),
        rec_group_link_json=json.dumps(config.get("rec_group_link", "")),
        has_tutorial_json=json.dumps(bool(tut_vid or p["tutorials"])),
        tutorial_ver_json=json.dumps(tut_ver),
        marquee_text=mq_txt,
        marquee_text_json=json.dumps(mq_txt),
        ref_coin=config.get("ref_coin", 10)
    )
    return Response(html_out, mimetype="text/html", headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0"})

app_flask = web

def run_flask():
    port = int(os.environ.get("PORT", 8080))
    print(f"🌐 Starting Flask Web on port {port} | WEB_URL={WEB_URL}", flush=True)
    web.run(host="0.0.0.0", port=port, debug=False, threaded=True, use_reloader=False)

async def main_bot():
    global BOT_USERNAME, bg_task_ref
    if not BOT_TOKEN:
        print("❌ ERROR: BOT_TOKEN environment variable is NOT set! Bot skipped.", flush=True)
        while True: await asyncio.sleep(3600)
    print("⏳ Connecting to MongoDB & Telegram...", flush=True)
    await get_db()
    conf = await get_config()
    live_url = get_live_web_url(conf)
    await app.start()
    BOT_USERNAME = app.me.username
    print(f"✅ Bot Started Successfully! (@{BOT_USERNAME})", flush=True)
    if conf.get("tutorial_vid") and not str(conf["tutorial_vid"]).startswith("http"):
        threading.Thread(target=ensure_tutorial_cached_sync, args=(conf["tutorial_vid"],), daemon=True).start()
    try:
        commands = [
            BotCommand("start", "বট স্টার্ট করুন"),
            BotCommand("search", "মুভি বা সিরিজ সার্চ করুন"),
            BotCommand("tutorial", "টিউটোরিয়াল ভিডিও দেখুন"),
            BotCommand("cmd", "সকল কমান্ড ও উদাহরণ (Admin)"),
            BotCommand("log", "স্ট্রিমিং লগ চ্যানেল সেট (Admin)"),
            BotCommand("dellog", "লগ চ্যানেল রিমুভ (Admin)"),
            BotCommand("popander", "পপান্ডার/ব্যানার অ্যাড কোড এড (Admin)"),
            BotCommand("delpopander", "পপান্ডার অ্যাড ডিলিট (Admin)"),
            BotCommand("poptime", "টাইমার কয়েন সময় মিনিটে সেট (Admin)"),
            BotCommand("popcoine", "টাইমার কয়েন পরিমাণ সেট (Admin)"),
            BotCommand("setstop", "টাইমার কত সেকেন্ডে দাঁড়াবে (Admin)"),
            BotCommand("stats", "বট স্ট্যাটিস্টিকস (Admin)"),
            BotCommand("uptime", "৩০ সেকেন্ডের আপটাইম রোবট (Admin)"),
            BotCommand("movies", "নতুন মুভি এড (Admin)"),
            BotCommand("editemovies", "মুভি এডিট (Admin)"),
            BotCommand("deletedmovies", "মুভি ডিলিট (Admin)"),
            BotCommand("addseries", "নতুন ওয়েব সিরিজ এড (Admin)"),
            BotCommand("editeseries", "ওয়েব সিরিজ এডিট (Admin)"),
            BotCommand("deleteseries", "সিরিজ ডিলিট (Admin)"),
            BotCommand("addupcoming", "আপকামিং বা অটো-পোস্ট এড (Admin)"),
            BotCommand("delupcoming", "আপকামিং ডিলিট (Admin)"),
            BotCommand("frotect", "মুভি/সিরিজ ফরোয়ার্ড প্রোটেক্ট (Admin)"),
            BotCommand("frotectadult", "১৮+ অ্যাডাল্ট ফরোয়ার্ড প্রোটেক্ট (Admin)"),
            BotCommand("setcategory", "ক্যাটাগরি এড (Admin)"),
            BotCommand("deletecategory", "ক্যাটাগরি ডিলিট (Admin)"),
            BotCommand("loadtime", "ফাইল লোডিং সময় সেট (Admin)"),
            BotCommand("blar", "১৮+ পোস্টার অটো ব্লার সময় (Admin)"),
            BotCommand("brand", "পোস্টারে ব্র্যান্ড নাম সেট (Admin)"),
            BotCommand("delbrand", "ব্র্যান্ড নাম রিমুভ (Admin)"),
            BotCommand("setlanguage", "ভাষা এড (Admin)"),
            BotCommand("deletelanguage", "ভাষা ডিলিট (Admin)"),
            BotCommand("setrecgroup", "Recommendation গ্রুপ সেট (Admin)"),
            BotCommand("delrecgroup", "Recommendation গ্রুপ রিমুভ (Admin)"),
            BotCommand("brouser", "অ্যাড ব্রাউজার সিলেক্ট (Admin)"),
            BotCommand("strictad", "অ্যাড শেষ না হলে বাতিল (Admin)"),
            BotCommand("regwait", "রেগুলার অ্যাডের সময় সেকেন্ড (Admin)"),
            BotCommand("prparadd", "প্রিমিয়াম অ্যাডের সময় সেকেন্ড (Admin)"),
            BotCommand("taskwait", "স্পিন ও টাস্ক অ্যাডের সময় (Admin)"),
            BotCommand("monetagwait", "Monetag ন্যূনতম সময় (Admin)"),
            BotCommand("addzoonid", "Monetag Zone ID এড (Admin)"),
            BotCommand("deletezoonid", "Zone ID ডিলিট (Admin)"),
            BotCommand("prstep", "প্রিমিয়াম অ্যাড স্টেপ (Admin)"),
            BotCommand("regstep", "রেগুলার অ্যাড স্টেপ (Admin)"),
            BotCommand("taskstep", "টাস্ক ও স্পিন অ্যাড স্টেপ (Admin)"),
            BotCommand("relocktime", "রিলক টাইম সেকেন্ডে সেট (Admin)"),
            BotCommand("tgtask", "টেলিগ্রাম জয়েন টাস্ক এড (Admin)"),
            BotCommand("deltgtask", "টেলিগ্রাম টাস্ক ডিলিট (Admin)"),
            BotCommand("addzonetask", "আলাদা Zone ID টাস্ক এড (Admin)"),
            BotCommand("addlinktask", "আলাদা Direct Link টাস্ক এড (Admin)"),
            BotCommand("addredeem", "রিডিম কোড তৈরি (Admin)"),
            BotCommand("premiumuserlist", "প্রিমিয়াম ইউজার লিস্ট (Admin)"),
            BotCommand("deletepremium", "প্রিমিয়াম রিমুভ (Admin)"),
            BotCommand("addtutorial", "ভাষা অনুযায়ী টিউটোরিয়াল এড (Admin)"),
            BotCommand("deltutorial", "টিউটোরিয়াল ডিলিট (Admin)"),
            BotCommand("settutorial", "ডিফল্ট টিউটোরিয়াল সেট (Admin)"),
            BotCommand("setnotice", "স্ক্রলিং নোটিশ সেট (Admin)"),
            BotCommand("cancel", "চলমান প্রসেস বাতিল (Admin)")
        ]
        await app.set_bot_commands(commands)
        await app.set_chat_menu_button(menu_button=MenuButtonWebApp(text="Watch Now 🎬", web_app=WebAppInfo(url=live_url)))
        print(f"✅ Menu WebApp URL set to: {live_url}", flush=True)
    except Exception as e:
        print(f"⚠️ Menu/Commands Setup Error: {e}", flush=True)
    if bg_task_ref is None or bg_task_ref.done():
        bg_task_ref = asyncio.create_task(background_tasks())
    await idle()
    await app.stop()

if __name__ == "__main__":
    try:
        instance_lock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        instance_lock.bind(("127.0.0.1", 9876))
    except socket.error:
        print("⚠️ বট আগে থেকেই রান হচ্ছে!", flush=True)
        sys.exit(1)

    if BOT_TOKEN:
        try: requests.get(f"https://api.telegram.org/bot{BOT_TOKEN}/deleteWebhook?drop_pending_updates=True", timeout=5)
        except: pass

    threading.Thread(target=warm_caches_loop, daemon=True).start()
    threading.Thread(target=keep_alive, daemon=True).start()
    threading.Thread(target=run_flask, daemon=True).start()
    while True:
        try: loop.run_until_complete(main_bot())
        except FloodWait as e: time.sleep(e.value)
        except Exception as e:
            print(f"❌ Bot Error: {e}", flush=True)
            traceback.print_exc()
            time.sleep(5)
