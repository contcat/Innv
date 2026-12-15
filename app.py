"""
Invest Signal API
-----------------
Polls the source site, keeps every trade in SQLite (one record per trade, grouped by
trade date) and serves it as JSON.

Rules (same as the Excel version):
  * Sqr Off date present  ->  @SQ_off = LTP (if @SQ_off is empty)
  * closed trades are never overwritten
  * trade missing from server -> Sqr Off stamped (STAMP_ON_DISAPPEAR=1)

Env vars:
  SESSION_ID         source-site session token (same value as "session_id" in inv_config.json)
  ADMIN_KEY          optional - enables POST /admin/session to change the token without redeploying
                     (read endpoints are public, no key needed)
  REFRESH_SEC        poll interval, default 2
  DB_PATH            default ./data/trades.db   (put on a persistent disk)
  ACTIVE_WINDOW      optional IST window, e.g. "08:30-16:30" (polls only inside it)
  STAMP_ON_DISAPPEAR default 1
  SOURCE_URL / SOURCE_ORIGIN / SOURCE_REFERER / SOURCE_XDOMAIN  optional overrides
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import secrets
import sqlite3
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from fastapi import Depends, FastAPI, Header, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

try:
    from curl_cffi import requests as creq
    HAVE_CFFI = True
except Exception:
    creq = None
    HAVE_CFFI = False

log = logging.getLogger("invest")
IST = timezone(timedelta(hours=5, minutes=30))
TIME_FMT = "%Y-%m-%d %I:%M:%S %p"

COLUMNS = [
    "Symbol", "@Price", "@Fr", "@to", "LTP", "Status", "Trd Time",
    "SL1", "SL1 Sts", "SL2", "SL2 Sts", "Validity",
    "TP1", "TP1 Sts", "TP2", "TP2 Sts", "TP3", "TP3 Sts",
    "Sqr Off", "@SQ_off", "PnL%", "Qty",
]
PAYLOAD = {
    "skip": 0, "limit": 200, "isOrderBook": True, "isTradeBook": False,
    "isPositionBook": False, "isHoldings": False,
    "F_column1": "", "F_column2": "", "F_column3": "",
    "F_column4": "", "F_column5": "", "F_column6": "",
    "sortingOrder": "desc", "sortingColumn": "",
}


# ---------------- config ----------------
class Config:
    def __init__(self):
        e = os.environ.get
        self.admin_key = e("ADMIN_KEY", "")
        self.session_id = e("SESSION_ID", "")
        self.refresh_sec = max(0.5, float(e("REFRESH_SEC", "2")))
        self.db_path = e("DB_PATH", "./data/trades.db")
        self.window = e("ACTIVE_WINDOW", "")
        self.stamp = e("STAMP_ON_DISAPPEAR", "1").lower() not in ("0", "false", "no", "off", "")
        self.url = e("SOURCE_URL", "https://www.optumflex.live/fin/Dealer/End/User/Transactions")
        self.origin = e("SOURCE_ORIGIN", "https://research.inuvest.tech")
        self.referer = e("SOURCE_REFERER", "https://research.inuvest.tech/")
        self.xdomain = e("SOURCE_XDOMAIN", "research.inuvest.tech")


CFG = Config()


# ---------------- parsing ----------------
def now_ist() -> str:
    return datetime.now(IST).strftime(TIME_FMT)


def to_ist(s):
    if not s or not isinstance(s, str):
        return s
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(IST).strftime(TIME_FMT)
    except Exception:
        return s


def _safe(v):
    if v is None or v == "":
        return None
    return str(v) if isinstance(v, (list, tuple, dict, set)) else v


_RANGE = re.compile(r"^\s*([+-]?\d+(?:\.\d+)?)\s*[-–—]\s*([+-]?\d+(?:\.\d+)?)\s*$")


def split_range(v):
    if v in (None, ""):
        return None, None
    if isinstance(v, (int, float)):
        return v, None
    s = str(v).strip()
    m = _RANGE.match(s)
    if m:
        return float(m.group(1)), float(m.group(2))
    try:
        return float(s), None
    except ValueError:
        return s, None


def extract_records(data) -> list:
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        for k in ("transaction_data", "data", "records", "results", "rows", "items"):
            if isinstance(data.get(k), list):
                return data[k]
        for v in data.values():
            if isinstance(v, list) and v:
                return v
    return []


def flatten(rec: dict) -> dict:
    d = rec.get("details")
    first = d[0] if isinstance(d, list) and d and isinstance(d[0], dict) else {}
    frm, to = split_range(rec.get("entry_range"))
    g = rec.get
    row = [
        g("symbol"), g("transaction_price"), frm, to, g("last_traded_price"),
        g("progress_status"), to_ist(g("transaction_date")),
        g("stoploss1"), g("stoploss1_achieved"), g("stoploss2"), g("stoploss2_achieved"),
        g("validity"),
        g("target_price1"), g("target1_achieved"), g("target_price2"), g("target2_achieved"),
        g("target_price3"), g("target3_achieved"),
        to_ist(first.get("square_off_time")), first.get("square_off_position"),
        g("unrealized"), g("transaction_quantity"),
    ]
    return dict(zip(COLUMNS, map(_safe, row)))


def parse(data) -> list[dict]:
    recs = [r for r in extract_records(data) if isinstance(r, dict)]
    recs.sort(key=lambda r: str(r.get("transaction_date") or ""))
    return [flatten(r) for r in recs]


# ---------------- row rules ----------------
_NUM = re.compile(r"^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$")


def norm(v):
    if v is None:
        return None
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return round(float(v), 8)
    s = str(v).strip()
    if not s:
        return None
    if _NUM.match(s):
        return round(float(s), 8)
    return s


def blank(v) -> bool:
    return norm(v) in (None, 0.0)


def trade_key(r: dict) -> str:
    return f"{str(norm(r['Symbol']) or '').strip().upper()}|{norm(r['Trd Time']) or ''}"


def is_closed(r: dict) -> bool:
    if norm(r["Sqr Off"]) is not None or not blank(r["@SQ_off"]):
        return True
    s = str(r["Status"] or "").lower()
    return "close" in s or "square" in s or "sqr" in s


def fill_sq(r: dict) -> None:
    """Sqr Off date present -> LTP goes into @SQ_off."""
    if norm(r["Sqr Off"]) is not None and blank(r["@SQ_off"]) and not blank(r["LTP"]):
        r["@SQ_off"] = r["LTP"]


def trade_date(r: dict) -> str:
    return str(r["Trd Time"] or "")[:10] or datetime.now(IST).strftime("%Y-%m-%d")


# ---------------- storage ----------------
class Store:
    def __init__(self, path: str):
        if path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.lock = threading.Lock()
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS trades("
            "key TEXT PRIMARY KEY, trade_date TEXT NOT NULL, closed INTEGER NOT NULL,"
            "data TEXT NOT NULL, updated_at TEXT NOT NULL)")
        self.db.execute("CREATE INDEX IF NOT EXISTS ix_date ON trades(trade_date, closed)")

    def _save(self, k: str, r: dict, insert: bool) -> int:
        args = (is_closed(r), json.dumps(r, ensure_ascii=False), now_ist())
        if insert:
            return self.db.execute(
                "INSERT OR IGNORE INTO trades(key,trade_date,closed,data,updated_at) VALUES(?,?,?,?,?)",
                (k, trade_date(r), *args)).rowcount
        return self.db.execute(
            "UPDATE trades SET closed=?, data=?, updated_at=? WHERE key=?", (*args, k)).rowcount

    def sync(self, server_rows: list[dict], stamp_on_disappear: bool) -> int:
        changed = 0
        with self.lock, self.db:
            open_rows = {k: json.loads(d) for k, d in
                         self.db.execute("SELECT key,data FROM trades WHERE closed=0")}
            seen = set()
            for srow in server_rows:
                k = trade_key(srow)
                seen.add(k)
                cur = open_rows.get(k)
                if cur is None:                       # new (or already closed -> ignored)
                    fill_sq(srow)
                    changed += self._save(k, srow, insert=True)
                    continue
                new = dict(srow)
                if blank(new["LTP"]):
                    new["LTP"] = cur["LTP"]
                fill_sq(new)
                if any(norm(new[c]) != norm(cur[c]) for c in COLUMNS):
                    changed += self._save(k, new, insert=False)

            if stamp_on_disappear and server_rows:
                stamp = now_ist()
                for k, cur in open_rows.items():
                    if k in seen:
                        continue
                    cur["Sqr Off"] = stamp
                    fill_sq(cur)
                    changed += self._save(k, cur, insert=False)
                    log.info("Trade gone from server; stamped Sqr Off: %s", k)
        return changed

    def trades(self, day: str, status: str | None) -> list[dict]:
        q, a = "SELECT data FROM trades WHERE trade_date=?", [day]
        if status in ("open", "closed"):
            q += " AND closed=?"
            a.append(1 if status == "closed" else 0)
        with self.lock:
            rows = [json.loads(d) for (d,) in self.db.execute(q, a)]

        def t(r):
            try:
                return datetime.strptime(r["Trd Time"], TIME_FMT)
            except Exception:
                return datetime.min
        return sorted(rows, key=t)

    def dates(self) -> list[dict]:
        with self.lock:
            return [{"date": d, "trades": n, "open": o or 0} for d, n, o in self.db.execute(
                "SELECT trade_date, COUNT(*), SUM(1-closed) FROM trades GROUP BY trade_date "
                "ORDER BY trade_date DESC")]


# ---------------- fetcher / poller ----------------
class AuthError(Exception):
    pass


class Poller(threading.Thread):
    def __init__(self, store: Store):
        super().__init__(daemon=True)
        self.store = store
        self.stop = threading.Event()
        self.session = None
        self.last_hash = None
        self.fails = 0
        self.state = {"last_ok": None, "last_change": None, "last_error": None}

    def _session(self):
        if self.session is not None:
            try:
                self.session.close()
            except Exception:
                pass
        self.session = creq.Session(impersonate="chrome") if HAVE_CFFI else requests.Session()

    def _headers(self):
        h = {"Accept": "application/json, text/plain, */*", "Content-Type": "application/json",
             "Origin": CFG.origin, "Referer": CFG.referer, "X-Domain": CFG.xdomain,
             "Sec-Fetch-Dest": "empty", "Sec-Fetch-Mode": "cors", "Sec-Fetch-Site": "cross-site",
             "sessionid": CFG.session_id}
        if not HAVE_CFFI:
            h["User-Agent"] = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                               "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")
        return h

    def fetch(self):
        r = self.session.post(CFG.url, json=PAYLOAD, headers=self._headers(), timeout=12)
        if r.status_code in (401, 403):
            raise AuthError(f"HTTP {r.status_code} - session token expired?")
        if r.status_code >= 400:
            raise RuntimeError(f"HTTP {r.status_code}")
        digest = hashlib.md5(r.content).digest()
        if digest == self.last_hash:
            return None
        rows = parse(r.json())
        self.last_hash = digest
        return rows

    def _in_window(self) -> bool:
        if not CFG.window:
            return True
        try:
            a, b = CFG.window.split("-")
            n = datetime.now(IST).strftime("%H:%M")
            return a.strip() <= n <= b.strip()
        except Exception:
            return True

    def run(self):
        self._session()
        while not self.stop.is_set():
            delay = CFG.refresh_sec
            if not CFG.session_id:
                self.state["last_error"] = "SESSION_ID not set"
                delay = 10
            elif not self._in_window():
                delay = 30
            else:
                try:
                    rows = self.fetch()
                    if rows is not None:
                        n = self.store.sync(rows, CFG.stamp)
                        if n:
                            self.state["last_change"] = now_ist()
                            log.info("Synced %d server trades (%d rows changed)", len(rows), n)
                    self.state.update(last_ok=now_ist(), last_error=None)
                    self.fails = 0
                except AuthError as e:
                    self.fails += 1
                    self.state["last_error"] = str(e)
                    log.error("%s", e)
                    delay = 10
                except Exception as e:
                    self.fails += 1
                    self.state["last_error"] = f"{type(e).__name__}: {str(e)[:120]}"
                    log.warning("Fetch failed (%d): %s", self.fails, self.state["last_error"])
                    if self.fails % 3 == 0:
                        self._session()
                    delay = min(CFG.refresh_sec * 2 ** min(self.fails, 4), 15)
            self.stop.wait(delay)


# ---------------- API ----------------
store: Store
poller: Poller


@asynccontextmanager
async def lifespan(_: FastAPI):
    global store, poller
    logging.basicConfig(level=logging.INFO, format="[%(asctime)s] %(message)s", datefmt="%H:%M:%S")
    store = Store(CFG.db_path)
    poller = Poller(store)
    poller.start()
    yield
    poller.stop.set()


app = FastAPI(title="Invest Signal API", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["GET", "POST"], allow_headers=["*"])


def admin_auth(x_admin_key: str = Header(default="")):
    if not CFG.admin_key or not secrets.compare_digest(x_admin_key, CFG.admin_key):
        raise HTTPException(401, "Admin endpoint disabled or wrong key")


@app.get("/health")
def health():
    return {"ok": poller.is_alive(), "fails": poller.fails, **poller.state}


@app.get("/trades")
def get_trades(date: str | None = Query(None, pattern=r"^\d{4}-\d{2}-\d{2}$",
                                        description="YYYY-MM-DD (IST), default today"),
               status: str | None = Query(None, pattern="^(open|closed)$")):
    day = date or datetime.now(IST).strftime("%Y-%m-%d")
    rows = store.trades(day, status)
    return {"date": day, "count": len(rows), "updated": poller.state["last_change"], "trades": rows}


@app.get("/trades/dates")
def get_dates():
    return store.dates()


class SessionIn(BaseModel):
    session_id: str


@app.post("/admin/session", dependencies=[Depends(admin_auth)])
def set_session(body: SessionIn):
    """Update the source-site token when it expires (no redeploy needed)."""
    CFG.session_id = body.session_id.strip()
    poller.last_hash = None
    return {"ok": True}
