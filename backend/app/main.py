# ویس‌نویس — سایت معرفی و فروش نرم‌افزار آفلاین تبدیل صوت/ویدیو به متن (اندروید)
# FastAPI + SQLite/Postgres. بدون موتور تبدیل: تبدیل داخل نرم‌افزار حسین و آفلاین انجام می‌شود.
import hashlib, hmac, json, os, re, secrets, sqlite3, time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
from fastapi import FastAPI, File, Request, UploadFile
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

ROOT = Path(__file__).resolve().parent.parent
STATIC = ROOT / "static"
DATA = Path(os.getenv("DATA_DIR", ROOT / "data")); DATA.mkdir(parents=True, exist_ok=True)
DB_PATH = Path(os.getenv("DB_PATH", DATA / "visnevis.db"))
RELEASE_DIR = DATA / "releases"; RELEASE_DIR.mkdir(parents=True, exist_ok=True)
APP_ENV = os.getenv("APP_ENV", "dev")
BASE_URL = os.getenv("BASE_URL", "http://localhost:8000").rstrip("/")
SECRET = os.getenv("APP_SECRET", "dev-only-change-me")
DATABASE_URL = os.getenv("DATABASE_URL", "")
CROSS_SITE = os.getenv("CROSS_SITE", "0") == "1"
IS_PROD = APP_ENV in ("prod", "production")
COOKIE_SECURE = os.getenv("COOKIE_SECURE", "1" if BASE_URL.startswith("https") else "0") == "1"
# تست رایگان ۶۰ دقیقه‌ای داخل خود اپ اجرا می‌شود.
# کد فعال‌سازی بیرون از سایت و دستی توسط پشتیبانی صادر و ارسال می‌شود؛ سایت هیچ سازنده‌ای ندارد.
PLAN_DAYS = {"monthly": 30, "yearly": 365, "lifetime": None}
DEFAULT_PLANS = [
    ("monthly", "ماهیانه", 290_000, "یک ماه دسترسی کامل، تبدیل نامحدود آفلاین"),
    ("yearly", "سالیانه", 1_780_000, "دوازده ماه دسترسی کامل، تبدیل نامحدود آفلاین"),
    ("lifetime", "دائمی", 2_800_000, "پرداخت یک‌بار، دسترسی همیشگی و آپدیت رایگان"),
]

def now(): return datetime.now(timezone.utc)
def iso(dt): return dt.isoformat() if dt else None
def parse_iso(s): return datetime.fromisoformat(s) if s else None

class _PgCursor:
    """کرسر Postgres با رابط شبیه sqlite3: fetchone/fetchall و lastrowid."""
    def __init__(self, cur, returning=False):
        self._cur, self._returning, self._row = cur, returning, None
    @property
    def lastrowid(self):
        if self._row is None and self._returning:
            self._row = self._cur.fetchone()
        return self._row["id"] if self._row else None
    def fetchone(self): return self._cur.fetchone()
    def fetchall(self): return self._cur.fetchall()
    def __iter__(self): return iter(self._cur.fetchall())

class _PgConn:
    """Wrapper Postgres: ? به %s، INSERT OR IGNORE به ON CONFLICT DO NOTHING و RETURNING id برای lastrowid."""
    _ID_TABLES = {"users", "discounts", "orders", "otp", "waitlist", "releases", "audit", "receipts"}
    def __init__(self, conn): self._conn = conn
    def execute(self, sql, params=()):
        q = sql.strip()
        returning = False
        m = re.match(r"(?is)INSERT\s+OR\s+IGNORE\s+INTO\s+(\w+)", q)
        if m:
            q = re.sub(r"(?is)^INSERT\s+OR\s+IGNORE\s+INTO", "INSERT INTO", q) + " ON CONFLICT DO NOTHING"
        else:
            m2 = re.match(r"(?is)INSERT\s+INTO\s+(\w+)", q)
            if m2 and m2.group(1) in self._ID_TABLES and "RETURNING" not in q.upper() and "ON CONFLICT" not in q.upper():
                q += " RETURNING id"; returning = True
        cur = self._conn.execute(q.replace("?", "%s"), params)
        return _PgCursor(cur, returning)
    def executescript(self, script):
        for stmt in script.split(";"):
            if stmt.strip(): self._conn.execute(stmt)
    def commit(self): self._conn.commit()
    def rollback(self): self._conn.rollback()
    def close(self): self._conn.close()

@contextmanager
def db():
    if DATABASE_URL.startswith(("postgres://", "postgresql://")):
        import psycopg
        from psycopg.rows import dict_row
        conn = _PgConn(psycopg.connect(DATABASE_URL, row_factory=dict_row, connect_timeout=15))
    else:
        conn = sqlite3.connect(DB_PATH, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL"); conn.execute("PRAGMA foreign_keys=ON")
    try:
        yield conn; conn.commit()
    except Exception:
        conn.rollback(); raise
    finally:
        conn.close()

SCHEMA = """
CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY, name TEXT, contact TEXT UNIQUE NOT NULL,
 password_hash TEXT, is_admin INTEGER DEFAULT 0, created_at TEXT);
CREATE TABLE IF NOT EXISTS sessions(token_hash TEXT PRIMARY KEY, user_id INTEGER, expires_at TEXT);
CREATE TABLE IF NOT EXISTS plans(code TEXT PRIMARY KEY, title TEXT, price_toman INTEGER, descr TEXT, active INTEGER DEFAULT 1);
CREATE TABLE IF NOT EXISTS discounts(id INTEGER PRIMARY KEY, code TEXT UNIQUE NOT NULL, kind TEXT, value INTEGER,
 expires_at TEXT, max_uses INTEGER, max_per_user INTEGER DEFAULT 1, plan_code TEXT, min_amount INTEGER DEFAULT 0,
 active INTEGER DEFAULT 1, used_count INTEGER DEFAULT 0, created_at TEXT);
CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, user_id INTEGER, plan_code TEXT, list_amount INTEGER,
 discount_amount INTEGER DEFAULT 0, total_amount INTEGER, discount_id INTEGER, status TEXT DEFAULT 'pending',
 gateway TEXT, authority TEXT, ref_id TEXT, created_at TEXT, paid_at TEXT);
CREATE TABLE IF NOT EXISTS entitlements(user_id INTEGER PRIMARY KEY, plan_code TEXT, expires_at TEXT, updated_at TEXT);
CREATE TABLE IF NOT EXISTS otp(id INTEGER PRIMARY KEY, contact TEXT, code_hash TEXT, expires_at TEXT, used INTEGER DEFAULT 0, created_at TEXT);
CREATE TABLE IF NOT EXISTS waitlist(id INTEGER PRIMARY KEY, contact TEXT UNIQUE, platform TEXT DEFAULT 'windows', created_at TEXT);
CREATE TABLE IF NOT EXISTS releases(id INTEGER PRIMARY KEY, platform TEXT, version TEXT, filename TEXT, size INTEGER, created_at TEXT);
CREATE TABLE IF NOT EXISTS receipts(id INTEGER PRIMARY KEY, name TEXT, contact TEXT, plan_code TEXT, filename TEXT, content_type TEXT, data TEXT, created_at TEXT);
CREATE TABLE IF NOT EXISTS audit(id INTEGER PRIMARY KEY, actor TEXT, action TEXT, detail TEXT, created_at TEXT);
"""

def init_db():
    schema = SCHEMA
    if DATABASE_URL.startswith(("postgres://", "postgresql://")):
        schema = SCHEMA.replace("INTEGER PRIMARY KEY", "INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY")
    with db() as c:
        c.executescript(schema)
        for code, title, price, descr in DEFAULT_PLANS:
            c.execute("INSERT OR IGNORE INTO plans VALUES (?,?,?,?,1)", (code, title, price, descr))
        ac, ap = os.getenv("ADMIN_CONTACT"), os.getenv("ADMIN_PASSWORD")
        if ac and ap:
            username = norm_contact(ac).split("@")[0]  # نام کاربری مدیر: جیمیل بدون @gmail.com
            row = c.execute("SELECT id,password_hash FROM users WHERE contact IN (?,?)", (username, norm_contact(ac))).fetchone()
            if not row:
                c.execute("INSERT INTO users(name,contact,password_hash,is_admin,created_at) VALUES (?,?,?,?,?)",
                          ("مدیر", username, hash_pw(ap), 1, iso(now())))
            else:
                c.execute("UPDATE users SET contact=?,is_admin=1 WHERE id=?", (username, row["id"]))
                if os.getenv("ADMIN_PASSWORD_ROTATE")=="1" and not check_pw(ap, row["password_hash"]):
                    c.execute("UPDATE users SET password_hash=? WHERE id=?", (hash_pw(ap), row["id"]))

# ---------- امنیت ----------
def hash_pw(pw: str) -> str:
    salt = secrets.token_bytes(16)
    dk = hashlib.pbkdf2_hmac("sha256", pw.encode(), salt, 240_000)
    return f"pbkdf2$240000${salt.hex()}${dk.hex()}"

def check_pw(pw: str, stored: str | None) -> bool:
    if not stored: return False
    try:
        _, it, salt, dk = stored.split("$")
        cand = hashlib.pbkdf2_hmac("sha256", pw.encode(), bytes.fromhex(salt), int(it))
        return hmac.compare_digest(cand.hex(), dk)
    except Exception:
        return False

def norm_contact(s: str) -> str:
    s = (s or "").strip().lower()
    s = s.translate(str.maketrans("۰۱۲۳۴۵۶۷۸۹", "0123456789"))
    if re.fullmatch(r"(\+98|0098|98)?9\d{9}", s.replace(" ", "")):
        d = re.sub(r"\D", "", s)
        return "0" + d[-10:]
    return s

def valid_contact(s: str) -> bool:
    return bool(re.fullmatch(r"09\d{9}", s) or re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", s))

_rate: dict[str, list[float]] = {}
def rate_ok(key: str, limit: int, window: int = 600) -> bool:
    t = time.time(); lst = [x for x in _rate.get(key, []) if t - x < window]
    if len(lst) >= limit: _rate[key] = lst; return False
    lst.append(t); _rate[key] = lst; return True

def err(msg, code=400): return JSONResponse({"error": msg}, status_code=code)

app = FastAPI(title="VisNevis", docs_url=None, redoc_url=None)

@app.middleware("http")
async def security(request: Request, call_next):
    # CSRF: درخواست‌های تغییردهنده /api باید هدر اختصاصی داشته باشند (فرم ساده بین‌سایتی نمی‌تواند)
    if request.method in ("POST", "PUT", "PATCH", "DELETE") and request.url.path.startswith("/api/"):
        if request.headers.get("x-requested-with") != "visnevis":
            return err("درخواست نامعتبر است.", 403)
    resp = await call_next(request)
    resp.headers.update({
        "X-Content-Type-Options": "nosniff", "X-Frame-Options": "DENY",
        "Referrer-Policy": "strict-origin-when-cross-origin",
        "Permissions-Policy": "camera=(), microphone=(), geolocation=()",
    })
    if COOKIE_SECURE:
        resp.headers["Strict-Transport-Security"] = "max-age=31536000; includeSubDomains"
    return resp

from fastapi.middleware.cors import CORSMiddleware
app.add_middleware(CORSMiddleware,
                   allow_origins=["https://hosiinabaszadeh84.github.io",
                   "https://visnevis.s3-website.ir-central1.arvanstorage.ir",
                   "https://visnevis.s3.ir-central1.arvanstorage.ir"],
                   allow_credentials=True, allow_methods=["*"], allow_headers=["*"])

@app.exception_handler(Exception)
async def unhandled(request, exc):
    import traceback; traceback.print_exc()
    return err("خطای داخلی سرور. لطفاً دوباره تلاش کنید.", 500)

# ---------- سشن ----------
def make_session(c, user_id) -> str:
    token = secrets.token_urlsafe(32)
    c.execute("INSERT INTO sessions VALUES (?,?,?)",
              (hashlib.sha256(token.encode()).hexdigest(), user_id, iso(now() + timedelta(days=30))))
    return token

def current_user(request: Request):
    token = request.cookies.get("vn_session")
    if not token: return None
    with db() as c:
        row = c.execute("SELECT u.* FROM sessions s JOIN users u ON u.id=s.user_id "
                        "WHERE s.token_hash=? AND s.expires_at>?", (hashlib.sha256(token.encode()).hexdigest(), iso(now()))).fetchone()
        return dict(row) if row else None

def session_response(payload, token):
    r = JSONResponse(payload)
    r.set_cookie("vn_session", token, httponly=True, samesite="none" if CROSS_SITE else "lax", secure=True if CROSS_SITE else COOKIE_SECURE, max_age=30*86400, path="/")
    return r

def public_user(u): return {"id": u["id"], "name": u["name"], "contact": u["contact"], "is_admin": bool(u["is_admin"])}

# ---------- احراز هویت ----------
@app.post("/api/auth/register")
async def register(request: Request):
    if not rate_ok("reg:" + request.client.host, 10): return err("تلاش زیاد است؛ کمی بعد دوباره امتحان کنید.", 429)
    b = await request.json()
    name, contact, pw = (b.get("name") or "").strip(), norm_contact(b.get("contact", "")), b.get("password") or ""
    if len(name) < 2: return err("نام را کامل وارد کنید.")
    if not valid_contact(contact): return err("شماره موبایل یا ایمیل معتبر نیست.")
    if len(pw) < 8: return err("رمز عبور حداقل ۸ نویسه باشد.")
    with db() as c:
        if c.execute("SELECT id FROM users WHERE contact=?", (contact,)).fetchone():
            return err("با این شماره/ایمیل قبلاً ثبت‌نام شده است؛ وارد شوید.", 409)
        cur = c.execute("INSERT INTO users(name,contact,password_hash,created_at) VALUES (?,?,?,?)",
                        (name, contact, hash_pw(pw), iso(now())))
        uid = cur.lastrowid
        token = make_session(c, uid)
        u = dict(c.execute("SELECT * FROM users WHERE id=?", (uid,)).fetchone())
    return session_response({"user": public_user(u), "message": "ثبت‌نام انجام شد؛ نرم‌افزار را دانلود کنید و ۶۰ دقیقه داخل اپ رایگان تست کنید."}, token)

@app.post("/api/auth/login")
async def login(request: Request):
    b = await request.json()
    contact, pw = norm_contact(b.get("contact", "")), b.get("password") or ""
    if not rate_ok("login:" + contact, 10): return err("تلاش ورود زیاد است؛ ۱۰ دقیقه بعد امتحان کنید.", 429)
    with db() as c:
        u = c.execute("SELECT * FROM users WHERE contact=?", (contact,)).fetchone()
        if not u or not check_pw(pw, u["password_hash"]):
            return err("شماره/ایمیل یا رمز عبور درست نیست.", 401)
        token = make_session(c, u["id"]); u = dict(u)
    return session_response({"user": public_user(u)}, token)


@app.post("/api/auth/change-password")
async def change_password(request: Request):
    u = current_user(request)
    if not u: return err("وارد نشده‌اید.", 401)
    b = await request.json()
    cur, new = b.get("current") or "", b.get("new") or ""
    if len(new) < 8: return err("رمز تازه باید دست‌کم ۸ نویسه باشد.")
    with db() as c:
        row = c.execute("SELECT password_hash FROM users WHERE id=?", (u["id"],)).fetchone()
        if not row or not check_pw(cur, row["password_hash"]):
            return err("رمز فعلی درست نیست.", 401)
        c.execute("UPDATE users SET password_hash=? WHERE id=?", (hash_pw(new), u["id"]))
    return {"ok": True, "message": "رمز عبور عوض شد."}

@app.post("/api/auth/logout")
async def logout(request: Request):
    token = request.cookies.get("vn_session")
    if token:
        with db() as c:
            c.execute("DELETE FROM sessions WHERE token_hash=?", (hashlib.sha256(token.encode()).hexdigest(),))
    r = JSONResponse({"ok": True}); r.delete_cookie("vn_session", path="/", samesite="none" if CROSS_SITE else "lax", secure=True if CROSS_SITE else COOKIE_SECURE, httponly=True); return r

@app.post("/api/auth/otp/request")
async def otp_request(request: Request):
    b = await request.json(); contact = norm_contact(b.get("contact", ""))
    if not valid_contact(contact): return err("شماره موبایل یا ایمیل معتبر نیست.")
    if not rate_ok("otp:" + contact, 3): return err("کد قبلاً ارسال شده؛ کمی صبر کنید.", 429)
    code = f"{secrets.randbelow(900000)+100000}"
    with db() as c:
        c.execute("INSERT INTO otp(contact,code_hash,expires_at,created_at) VALUES (?,?,?,?)",
                  (contact, hashlib.sha256((contact + code).encode()).hexdigest(), iso(now() + timedelta(minutes=5)), iso(now())))
    sent = await send_sms(contact, f"کد ورود ویس‌نویس: {code}")
    payload = {"ok": True, "message": "اگر شماره درست باشد، کد ارسال شد."}
    if APP_ENV == "dev" and not sent: payload["dev_code"] = code  # هرگز در production
    return payload

async def send_sms(contact: str, text: str) -> bool:
    """آداپتر پیامک: SMS_WEBHOOK_URL (POST JSON {to,text} با هدر Authorization) — به پنل ایرانی وصل شود."""
    url = os.getenv("SMS_WEBHOOK_URL")
    if not url or "@" in contact: return False
    try:
        async with httpx.AsyncClient(timeout=10) as cl:
            r = await cl.post(url, json={"to": contact, "text": text},
                              headers={"Authorization": f"Bearer {os.getenv('SMS_API_KEY','')}"})
            return r.status_code < 300
    except Exception:
        return False

@app.post("/api/auth/otp/verify")
async def otp_verify(request: Request):
    b = await request.json(); contact = norm_contact(b.get("contact", "")); code = str(b.get("code", ""))
    if not rate_ok("otpv:" + contact, 10): return err("تلاش زیاد است.", 429)
    with db() as c:
        row = c.execute("SELECT * FROM otp WHERE contact=? AND used=0 AND expires_at>? ORDER BY id DESC",
                        (contact, iso(now()))).fetchone()
        if not row or not hmac.compare_digest(row["code_hash"], hashlib.sha256((contact + code).encode()).hexdigest()):
            return err("کد درست نیست یا منقضی شده است.", 401)
        c.execute("UPDATE otp SET used=1 WHERE id=?", (row["id"],))
        u = c.execute("SELECT * FROM users WHERE contact=?", (contact,)).fetchone()
        if not u:
            cur = c.execute("INSERT INTO users(name,contact,created_at) VALUES (?,?,?)",
                            ((b.get("name") or "کاربر ویس‌نویس").strip(), contact, iso(now())))
            uid = cur.lastrowid
            u = c.execute("SELECT * FROM users WHERE id=?", (uid,)).fetchone()
        token = make_session(c, u["id"]); u = dict(u)
    return session_response({"user": public_user(u)}, token)

@app.get("/api/me")
async def me(request: Request):
    u = current_user(request)
    if not u: return err("وارد نشده‌اید.", 401)
    with db() as c:
        ent = c.execute("SELECT * FROM entitlements WHERE user_id=?", (u["id"],)).fetchone()
        orders = [dict(r) for r in c.execute("SELECT id,plan_code,total_amount,status,ref_id,created_at,paid_at FROM orders WHERE user_id=? ORDER BY id DESC LIMIT 20", (u["id"],))]
        rel = c.execute("SELECT platform,version,size,created_at FROM releases ORDER BY id DESC").fetchone()
    return {"user": public_user(u),
            "entitlement": dict(ent) if ent else None,
            "orders": orders,
            "release": dict(rel) if rel else None}

@app.get("/api/plans")
async def plans():
    with db() as c:
        return {"plans": [dict(r) for r in c.execute("SELECT code,title,price_toman,descr FROM plans WHERE active=1")]}

# ---------- کد تخفیف و خرید ----------
def validate_discount(c, code, user_id, plan_code, amount):
    """برمی‌گرداند (discount_row, discount_amount) یا (None, پیام خطا)"""
    d = c.execute("SELECT * FROM discounts WHERE code=?", (code.strip().upper(),)).fetchone()
    if not d or not d["active"]: return None, "کد تخفیف معتبر نیست."
    if d["expires_at"] and parse_iso(d["expires_at"]) < now(): return None, "کد تخفیف منقضی شده است."
    if d["plan_code"] and d["plan_code"] != plan_code: return None, "این کد برای این پلن نیست."
    if amount < (d["min_amount"] or 0): return None, "مبلغ سفارش برای این کد کافی نیست."
    if d["max_uses"] is not None and d["used_count"] >= d["max_uses"]: return None, "ظرفیت این کد تمام شده است."
    used_by_user = c.execute("SELECT COUNT(*) n FROM orders WHERE discount_id=? AND user_id=? AND status='paid'",
                             (d["id"], user_id)).fetchone()["n"]
    if d["max_per_user"] is not None and used_by_user >= d["max_per_user"]:
        return None, "قبلاً از این کد استفاده کرده‌اید."
    disc = amount * d["value"] // 100 if d["kind"] == "percent" else min(d["value"], amount)
    return d, min(disc, amount)

@app.post("/api/discount/check")
async def discount_check(request: Request):
    u = current_user(request)
    if not u: return err("اول وارد شوید.", 401)
    if not rate_ok("disc:" + str(u["id"]), 20): return err("تلاش زیاد است.", 429)
    b = await request.json()
    with db() as c:
        plan = c.execute("SELECT * FROM plans WHERE code=? AND active=1", (b.get("plan_code"),)).fetchone()
        if not plan: return err("پلن معتبر نیست.")
        d, res = validate_discount(c, b.get("code", ""), u["id"], plan["code"], plan["price_toman"])
        if not d: return err(res)
        return {"list_amount": plan["price_toman"], "discount_amount": res, "total_amount": plan["price_toman"] - res}

@app.post("/api/checkout")
async def checkout(request: Request):
    u = current_user(request)
    if not u: return err("اول وارد شوید.", 401)
    b = await request.json(); plan_code = b.get("plan_code")
    gateway = os.getenv("PAYMENT_GATEWAY", "mock")  # mock | zarinpal | zibal
    with db() as c:
        plan = c.execute("SELECT * FROM plans WHERE code=? AND active=1", (plan_code,)).fetchone()
        if not plan: return err("پلن معتبر نیست.")
        amount, disc_amount, disc_id = plan["price_toman"], 0, None
        if b.get("discount_code"):
            d, res = validate_discount(c, b["discount_code"], u["id"], plan_code, amount)
            if not d: return err(res)
            disc_amount, disc_id = res, d["id"]
        total = amount - disc_amount
        cur = c.execute("INSERT INTO orders(user_id,plan_code,list_amount,discount_amount,total_amount,discount_id,gateway,created_at)"
                        " VALUES (?,?,?,?,?,?,?,?)", (u["id"], plan_code, amount, disc_amount, total, disc_id, gateway, iso(now())))
        oid = cur.lastrowid
    if total == 0:  # کد تخفیف ۱۰۰٪
        with db() as c: fulfill_order(c, oid, ref_id="FREE")
        return {"order_id": oid, "pay_url": "/dashboard?paid=1", "total_amount": 0}
    pay_url, authority, error = await gateway_request(gateway, oid, total, u)
    if error: return err(error, 502)
    with db() as c:
        c.execute("UPDATE orders SET authority=? WHERE id=?", (authority, oid))
    return {"order_id": oid, "pay_url": pay_url, "total_amount": total}

async def gateway_request(gateway, oid, total_toman, user):
    callback = f"{BASE_URL}/api/payments/callback/{gateway}?order_id={oid}"
    if gateway == "mock":
        if IS_PROD: return None, None, "درگاه پرداخت تنظیم نشده است."
        return f"/pay/mock/{oid}", f"MOCK-{oid}", None
    try:
        async with httpx.AsyncClient(timeout=20) as cl:
            if gateway == "zarinpal":
                r = await cl.post("https://payment.zarinpal.com/pg/v4/payment/request.json", json={
                    "merchant_id": os.getenv("ZARINPAL_MERCHANT_ID", ""), "amount": total_toman * 10,  # ریال
                    "callback_url": callback, "description": f"خرید پلن ویس‌نویس سفارش {oid}",
                    "metadata": {"mobile": user["contact"] if user["contact"].startswith("09") else ""}})
                data = r.json().get("data") or {}
                if data.get("code") == 100:
                    return f"https://payment.zarinpal.com/pg/StartPay/{data['authority']}", data["authority"], None
                return None, None, "درگاه زرین‌پال درخواست را نپذیرفت."
            if gateway == "zibal":
                r = await cl.post("https://gateway.zibal.ir/v1/request", json={
                    "merchant": os.getenv("ZIBAL_MERCHANT", ""), "amount": total_toman * 10,
                    "callbackUrl": callback, "description": f"خرید پلن ویس‌نویس سفارش {oid}", "orderId": str(oid)})
                data = r.json()
                if data.get("result") == 100:
                    return f"https://gateway.zibal.ir/start/{data['trackId']}", str(data["trackId"]), None
                return None, None, "درگاه زیبال درخواست را نپذیرفت."
    except Exception:
        return None, None, "اتصال به درگاه پرداخت ممکن نشد."
    return None, None, "درگاه پرداخت ناشناخته است."

async def gateway_verify(gateway, order, params) -> tuple[bool, str | None]:
    if gateway == "mock":
        return params.get("status") == "ok", f"MOCKREF-{order['id']}"
    try:
        async with httpx.AsyncClient(timeout=20) as cl:
            if gateway == "zarinpal":
                if params.get("Status") != "OK": return False, None
                r = await cl.post("https://payment.zarinpal.com/pg/v4/payment/verify.json", json={
                    "merchant_id": os.getenv("ZARINPAL_MERCHANT_ID", ""), "amount": order["total_amount"] * 10,
                    "authority": params.get("Authority") or order["authority"]})
                data = r.json().get("data") or {}
                return data.get("code") in (100, 101), str(data.get("ref_id") or "")
            if gateway == "zibal":
                if params.get("success") != "1": return False, None
                r = await cl.post("https://gateway.zibal.ir/v1/verify", json={
                    "merchant": os.getenv("ZIBAL_MERCHANT", ""), "trackId": int(params.get("trackId") or order["authority"])})
                data = r.json()
                return data.get("result") in (100, 201), str(data.get("refNumber") or "")
    except Exception:
        return False, None
    return False, None

def fulfill_order(c, oid, ref_id) -> bool:
    """idempotent: سفارش پرداخت‌شده دوباره شارژ نمی‌شود؛ فقط اشتراک/سفارش ثبت می‌شود."""
    o = c.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
    if not o or o["status"] == "paid": return False
    c.execute("UPDATE orders SET status='paid', ref_id=?, paid_at=? WHERE id=?", (ref_id, iso(now()), oid))
    if o["discount_id"]:
        c.execute("UPDATE discounts SET used_count=used_count+1 WHERE id=?", (o["discount_id"],))
    days = PLAN_DAYS.get(o["plan_code"])
    ent = c.execute("SELECT * FROM entitlements WHERE user_id=?", (o["user_id"],)).fetchone()
    base = now()
    if ent and ent["expires_at"] and parse_iso(ent["expires_at"]) > base :
        base = parse_iso(ent["expires_at"])  # تمدید روی باقی‌مانده
    exp = None if days is None else base + timedelta(days=days)
    c.execute("INSERT INTO entitlements VALUES (?,?,?,?) ON CONFLICT(user_id) DO UPDATE SET plan_code=excluded.plan_code,"
              "expires_at=excluded.expires_at,updated_at=excluded.updated_at",
              (o["user_id"], o["plan_code"], iso(exp), iso(now())))
    return True

@app.get("/api/payments/callback/{gateway}")
async def payment_callback(gateway: str, request: Request):
    params = dict(request.query_params)
    try: oid = int(params.get("order_id", "0"))
    except ValueError: oid = 0
    with db() as c:
        o = c.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
        if not o: return RedirectResponse("/dashboard?paid=0")
        if o["status"] == "paid": return RedirectResponse("/dashboard?paid=1")  # callback تکراری
        o = dict(o)
    ok, ref = await gateway_verify(gateway, o, params)
    if not ok:
        with db() as c:
            c.execute("UPDATE orders SET status='failed' WHERE id=? AND status!='paid'", (oid,))
        return RedirectResponse("/dashboard?paid=0")
    with db() as c:
        fulfill_order(c, oid, ref)
    return RedirectResponse("/dashboard?paid=1")

@app.get("/pay/mock/{oid}", response_class=HTMLResponse)
async def mock_pay(oid: int):
    if IS_PROD: return HTMLResponse("درگاه تست در محیط واقعی فعال نیست.", status_code=404)
    with db() as c:
        o = c.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
    if not o: return HTMLResponse("سفارش پیدا نشد.", status_code=404)
    return f"""<!doctype html><html lang="fa" dir="rtl"><meta charset="utf-8"><title>درگاه تست</title>
    <body style="font-family:Tahoma;max-width:420px;margin:60px auto;text-align:center">
    <h2>درگاه پرداخت تستی (mock)</h2><p>سفارش {oid} — مبلغ {o['total_amount']:,} تومان</p>
    <p><a href="/api/payments/callback/mock?order_id={oid}&status=ok" style="background:#2A2BD9;color:#fff;padding:12px 28px;border-radius:12px;text-decoration:none">پرداخت موفق</a>
    <a href="/api/payments/callback/mock?order_id={oid}&status=fail" style="padding:12px">انصراف</a></p></body></html>"""

# ---------- تحویل: دانلود APK ----------
@app.get("/api/download/android")
async def download_android(request: Request):
    # دانلود برای همه آزاد است: تست ۶۰ دقیقه‌ای داخل اپ و بدون ثبت‌نام/کد انجام می‌شود.
    with db() as c:
        rel = c.execute("SELECT * FROM releases WHERE platform='android' ORDER BY id DESC").fetchone()
    env_file = os.getenv("ANDROID_APK_PATH", "")
    path = Path(env_file) if env_file else (RELEASE_DIR / rel["filename"] if rel else None)
    if not path or not path.exists():
        return err("فایل نصبی اندروید هنوز روی سرور بارگذاری نشده است.", 404)
    return FileResponse(path, filename=path.name, media_type="application/vnd.android.package-archive")

@app.post("/api/waitlist/windows")
async def waitlist(request: Request):
    if not rate_ok("wait:" + request.client.host, 10): return err("تلاش زیاد است.", 429)
    b = await request.json(); contact = norm_contact(b.get("contact", ""))
    if not valid_contact(contact): return err("شماره موبایل یا ایمیل معتبر نیست.")
    with db() as c:
        c.execute("INSERT OR IGNORE INTO waitlist(contact,created_at) VALUES (?,?)", (contact, iso(now())))
    return {"ok": True, "message": "ثبت شد؛ وقتی نسخه ویندوز آماده شد خبرتان می‌کنیم."}

# ---------- ادمین ----------
def require_admin(request):
    u = current_user(request)
    return u if u and u["is_admin"] else None


@app.post("/api/receipt")
async def upload_receipt(request: Request):
    form = await request.form()
    name = (form.get("name") or "").strip(); contact = norm_contact(form.get("contact") or "")
    plan = (form.get("plan_code") or "").strip(); f = form.get("file")
    if not name or not contact or not f: return err("نام، موبایل/ایمیل و فایل فیش لازم است.")
    data = await f.read()
    if len(data) > 5*1024*1024: return err("فایل فیش حداکثر ۵ مگابایت باشد.")
    import base64
    with db() as c:
        c.execute("INSERT INTO receipts(name,contact,plan_code,filename,content_type,data,created_at) VALUES (?,?,?,?,?,?,?)",
                  (name, contact, plan, f.filename, f.content_type, base64.b64encode(data).decode(), iso(now())))
    return {"ok": True, "message": "فیش رسید؛ بعد از بررسی، کد فعال‌سازی برایتان ارسال می‌شود."}

@app.get("/api/admin/receipt/{rid}")
async def admin_receipt(request: Request, rid: int):
    if not require_admin(request): return err("دسترسی ندارید.", 403)
    with db() as c:
        r = c.execute("SELECT filename,content_type,data FROM receipts WHERE id=?", (rid,)).fetchone()
    if not r: return err("فیش پیدا نشد.", 404)
    import base64
    from fastapi.responses import Response
    return Response(base64.b64decode(r["data"]), media_type=r["content_type"] or "application/octet-stream",
                    headers={"Content-Disposition": f'attachment; filename="{r["filename"] or "receipt"}"'})

@app.get("/api/admin/overview")
async def admin_overview(request: Request):
    if not require_admin(request): return err("دسترسی ندارید.", 403)
    with db() as c:
        return {
            "users": [dict(r) for r in c.execute("SELECT id,name,contact,is_admin,created_at FROM users ORDER BY id DESC LIMIT 100")],
            "orders": [dict(r) for r in c.execute("SELECT * FROM orders ORDER BY id DESC LIMIT 100")],
            "discounts": [dict(r) for r in c.execute("SELECT * FROM discounts ORDER BY id DESC")],
            "plans": [dict(r) for r in c.execute("SELECT * FROM plans")],
            "waitlist_count": c.execute("SELECT COUNT(*) n FROM waitlist").fetchone()["n"],
            "releases": [dict(r) for r in c.execute("SELECT * FROM releases ORDER BY id DESC")],
            "receipts": [dict(r) for r in c.execute("SELECT id,name,contact,plan_code,filename,created_at FROM receipts ORDER BY id DESC LIMIT 100")],
        }

@app.post("/api/admin/discounts")
async def admin_discount_save(request: Request):
    if not require_admin(request): return err("دسترسی ندارید.", 403)
    b = await request.json()
    code = (b.get("code") or "").strip().upper()
    if not re.fullmatch(r"[A-Z0-9_-]{3,32}", code): return err("کد تخفیف باید ۳ تا ۳۲ نویسه لاتین/عدد باشد.")
    kind = b.get("kind"); value = int(b.get("value") or 0)
    if kind not in ("percent", "fixed") or value <= 0 or (kind == "percent" and value > 100):
        return err("نوع/مقدار تخفیف معتبر نیست.")
    with db() as c:
        c.execute("INSERT INTO discounts(code,kind,value,expires_at,max_uses,max_per_user,plan_code,min_amount,active,created_at)"
                  " VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT(code) DO UPDATE SET kind=excluded.kind,value=excluded.value,"
                  "expires_at=excluded.expires_at,max_uses=excluded.max_uses,max_per_user=excluded.max_per_user,"
                  "plan_code=excluded.plan_code,min_amount=excluded.min_amount,active=excluded.active",
                  (code, kind, value, b.get("expires_at") or None, b.get("max_uses"), b.get("max_per_user", 1),
                   b.get("plan_code") or None, int(b.get("min_amount") or 0), 1 if b.get("active", True) else 0, iso(now())))
    return {"ok": True}

@app.post("/api/admin/plans")
async def admin_plan_save(request: Request):
    if not require_admin(request): return err("دسترسی ندارید.", 403)
    b = await request.json()
    with db() as c:
        c.execute("UPDATE plans SET price_toman=?, active=? WHERE code=?",
                  (int(b["price_toman"]), 1 if b.get("active", True) else 0, b["code"]))
    return {"ok": True}

@app.post("/api/admin/grant")
async def admin_grant(request: Request):
    """شارژ/تمدید دستی اشتراک کاربر توسط ادمین."""
    if not require_admin(request): return err("دسترسی ندارید.", 403)
    b = await request.json()
    with db() as c:
        u = c.execute("SELECT * FROM users WHERE contact=?", (norm_contact(b.get("contact", "")),)).fetchone()
        if not u: return err("کاربر پیدا نشد.", 404)
        plan_code = b.get("plan_code")
        if plan_code not in PLAN_DAYS: return err("پلن معتبر نیست.")
        days = PLAN_DAYS[plan_code]
        exp = None if days is None else now() + timedelta(days=int(b.get("days") or days))
        c.execute("INSERT INTO entitlements VALUES (?,?,?,?) ON CONFLICT(user_id) DO UPDATE SET plan_code=excluded.plan_code,"
                  "expires_at=excluded.expires_at,updated_at=excluded.updated_at", (u["id"], plan_code, iso(exp), iso(now())))
        c.execute("INSERT INTO audit(actor,action,detail,created_at) VALUES (?,?,?,?)",
                  ("admin", "grant", f"{u['contact']} {plan_code}", iso(now())))
    return {"ok": True, "message": "اشتراک فعال شد؛ کد فعال‌سازی توسط پشتیبانی ارسال می‌شود."}

@app.post("/api/admin/release/android")
async def admin_release(request: Request, file: UploadFile = File(...), version: str = "1.0"):
    if not require_admin(request): return err("دسترسی ندارید.", 403)
    if not file.filename.lower().endswith(".apk"): return err("فقط فایل APK پذیرفته می‌شود.")
    safe_version = re.sub(r"[^A-Za-z0-9._-]", "", version)[:20] or "1.0"
    dest = RELEASE_DIR / f"visnevis-{safe_version}.apk"
    size = 0
    with open(dest, "wb") as f:
        while chunk := await file.read(1024 * 1024):
            size += len(chunk); f.write(chunk)
    with db() as c:
        c.execute("INSERT INTO releases(platform,version,filename,size,created_at) VALUES ('android',?,?,?,?)",
                  (safe_version, dest.name, size, iso(now())))
    return {"ok": True, "version": safe_version, "size": size}

# ---------- صفحه‌ها ----------
def page(name):
    p = STATIC / name
    return FileResponse(p) if p.exists() else HTMLResponse("صفحه پیدا نشد.", status_code=404)

@app.get("/", response_class=HTMLResponse)
async def home(): return page("index.html")
@app.get("/dashboard", response_class=HTMLResponse)
async def dashboard(): return page("dashboard.html")
@app.get("/admin", response_class=HTMLResponse)
async def admin_page(): return page("admin.html")
@app.get("/healthz")
async def healthz(): return {"ok": True, "env": APP_ENV}

LEGAL = {
    "about": ("درباره ما", "ویس‌نویس نرم‌افزار تبدیل صوت و ویدیو به متن فارسی است که کاملاً آفلاین و روی دستگاه خود کاربر کار می‌کند؛ فایل صوتی برای تبدیل به هیچ سروری ارسال نمی‌شود. نسخه فعلی برای اندروید است و نسخه ویندوز در دست ساخت است.\n\nسازنده و توسعه‌دهنده: حسین عباس‌زاده خرمشاهی\nنشانی: [نشانی — تکمیل شود]\nشناسه/کد ملی یا شناسه اقتصادی: [تکمیل شود]"),
    "contact": ("تماس با ما", "پشتیبانی ویس‌نویس:\nایمیل: hosiinabaszadeh84@gmail.com\nایتا: https://eitaa.com/H_o_s_e_i_i_n\nتلفن: [شماره تماس — تکمیل شود]\nنشانی: [نشانی — تکمیل شود]\nساعات پاسخ‌گویی: [تکمیل شود]"),
    "terms": ("قوانین و مقررات", "۱) خرید اشتراک به معنای پذیرش این قوانین است.\n۲) هر اشتراک روی تعداد دستگاه مشخص‌شده در همان پلن فعال می‌شود.\n۳) اشتراک و کد فعال‌سازی شخصی است و انتقال آن به دیگران مجاز نیست.\n۴) تبدیل فایل‌ها داخل نرم‌افزار و آفلاین انجام می‌شود؛ سرعت تبدیل به قدرت دستگاه کاربر بستگی دارد.\n۵) دانلود نرم‌افزار و فعال‌سازی اولیه به اینترنت نیاز دارد؛ پس از آن تبدیل بدون اینترنت انجام می‌شود.\n۶) تست رایگان شامل ۶۰ دقیقه تبدیل داخل نرم‌افزار است.\n[بندهای تکمیلی با نظر صاحب کسب‌وکار — تکمیل شود]"),
    "privacy": ("حریم خصوصی", "فایل‌های صوتی و ویدیویی شما هرگز به سرور ما ارسال نمی‌شود؛ تبدیل کاملاً روی دستگاه خودتان و آفلاین انجام می‌شود.\nاطلاعاتی که نگه می‌داریم: نام، شماره موبایل یا ایمیل، سفارش‌ها و وضعیت اشتراک؛ فقط برای ارائه خدمت و پشتیبانی.\nرمز عبور به‌صورت هش‌شده ذخیره می‌شود و قابل بازیابی نیست.\nاطلاعات شما به شخص ثالث فروخته نمی‌شود.\n[جزئیات تکمیلی — تکمیل شود]"),
    "refund": ("شرایط بازگشت وجه", "اگر نرم‌افزار روی دستگاه شما اجرا نشود و پشتیبانی نتواند مشکل را حل کند، تا [۷] روز پس از خرید وجه بازگردانده می‌شود.\nدرخواست بازگشت از راه ایمیل پشتیبانی ثبت می‌شود و پس از بررسی، مبلغ به همان کارت پرداخت‌کننده برمی‌گردد.\n[شرایط دقیق نهایی — با نظر صاحب کسب‌وکار تکمیل شود]"),
}

@app.get("/{slug}", response_class=HTMLResponse)
async def legal(slug: str):
    if slug not in LEGAL: return HTMLResponse("صفحه پیدا نشد.", status_code=404)
    title, body = LEGAL[slug]
    paras = "".join(f"<p>{line}</p>" for line in body.split("\n") if line.strip())
    nav = "".join(f'<a href="/{k}"{" class=on" if k==slug else ""}>{v[0]}</a>' for k, v in LEGAL.items())
    return f"""<!doctype html><html lang="fa" dir="rtl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>{title} — ویس‌نویس</title>
<style>
@font-face{{font-family:Vazir;src:local('Vazirmatn'),local('Vazir')}}
*{{box-sizing:border-box}}body{{margin:0;font-family:Vazir,Tahoma,sans-serif;background:#F4F5FC;color:#1B1C4D;min-height:100vh}}
.topbg{{background:linear-gradient(180deg,#14165C,#0C0F3D);padding:34px 0 30px}}
.wrap{{max-width:760px;margin:0 auto;padding:0 18px}}
.main{{padding:26px 18px 60px}}
.logo{{color:#fff;font-weight:900;font-size:1.35rem;text-decoration:none}}
.logo i{{display:inline-block;width:5px;height:20px;border-radius:3px;background:#FF6A2B;margin-inline:20px 8px;vertical-align:-3px;box-shadow:9px 0 0 #FFC43D,18px 0 0 #3EE8C5}}
h1{{color:#fff;font-size:2.1rem;margin:26px 0 18px}}
nav{{display:flex;flex-wrap:wrap;gap:8px;margin-bottom:22px}}
nav a{{color:#E7E8FF;text-decoration:none;font-size:.88rem;font-weight:700;padding:12px 18px;min-height:44px;display:inline-flex;align-items:center;border:1px solid rgba(255,255,255,.25);border-radius:999px}}
nav a.on{{background:#FF6A2B;border-color:#FF6A2B;color:#fff}}
.card{{background:#fff;border-radius:22px;padding:30px 28px;box-shadow:0 18px 50px rgba(12,15,61,.14);line-height:2.15;font-size:1rem}}
.card p{{margin:0 0 14px}}.card p:last-child{{margin:0}}
.back{{display:inline-block;margin-top:24px;color:#2A2BD9;font-weight:800;text-decoration:none}}
.foot{{text-align:center;color:#8A8EC4;font-size:.85rem;margin-top:34px;line-height:2}}
</style></head><body><div class="topbg"><div class="wrap">
<a class="logo" href="/"><i></i>ویس‌نویس</a>
<h1>{title}</h1>
<nav>{nav}</nav>
</div></div><div class="wrap main">
<div class="card">{paras}</div>
<a class="back" href="/">← بازگشت به صفحه اصلی</a>
<div class="foot">سازنده و توسعه‌دهنده: حسین عباس‌زاده<br>پشتیبانی: <span dir="ltr">hosiinabaszadeh84@gmail.com</span></div>
</div></body></html>"""

if STATIC.exists():
    app.mount("/static", StaticFiles(directory=STATIC), name="static")

init_db()
