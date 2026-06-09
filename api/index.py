from flask import Flask, request, jsonify, send_from_directory
from flask_cors import CORS
import json, os, hashlib, uuid, time
from datetime import datetime, date
import yfinance as yf
import pandas as pd
import numpy as np

try:
    import psycopg2
    import psycopg2.extras
    from psycopg2.pool import ThreadedConnectionPool
    HAS_PG = True
except ImportError:
    HAS_PG = False

app = Flask(__name__, static_folder='../static', static_url_path='/static')
CORS(app)

# ─── STORAGE LAYER ───────────────────────────────────────────────────────────
# Uses PostgreSQL when DATABASE_URL is set, falls back to JSON files for local dev.

DATABASE_URL = os.environ.get('DATABASE_URL', '')
_pool = None

def get_pool():
    global _pool
    if not HAS_PG or not DATABASE_URL:
        return None
    if _pool is None:
        try:
            _pool = ThreadedConnectionPool(1, 5, DATABASE_URL, sslmode='require')
        except Exception:
            try:
                _pool = ThreadedConnectionPool(1, 5, DATABASE_URL)
            except Exception:
                _pool = None
    return _pool

def get_conn():
    p = get_pool()
    if p:
        return p.getconn()
    return None

def put_conn(conn):
    p = get_pool()
    if p and conn:
        p.putconn(conn)

def init_db():
    conn = get_conn()
    if not conn:
        return
    try:
        cur = conn.cursor()
        cur.execute("""
        CREATE TABLE IF NOT EXISTS users (
            id TEXT PRIMARY KEY,
            email TEXT UNIQUE NOT NULL,
            password TEXT NOT NULL,
            created_at TIMESTAMP DEFAULT NOW()
        );
        CREATE TABLE IF NOT EXISTS holdings (
            id TEXT PRIMARY KEY,
            user_id TEXT NOT NULL,
            symbol TEXT NOT NULL,
            name TEXT,
            buy_price DOUBLE PRECISION NOT NULL,
            qty DOUBLE PRECISION NOT NULL,
            date TEXT,
            industry TEXT DEFAULT '',
            sector TEXT DEFAULT '',
            created_at TIMESTAMP DEFAULT NOW()
        );
        CREATE TABLE IF NOT EXISTS watchlist (
            id TEXT PRIMARY KEY,
            user_id TEXT NOT NULL,
            symbol TEXT NOT NULL,
            name TEXT,
            industry TEXT DEFAULT '',
            added TEXT,
            UNIQUE(user_id, symbol)
        );
        CREATE TABLE IF NOT EXISTS trades (
            id TEXT PRIMARY KEY,
            user_id TEXT NOT NULL,
            symbol TEXT NOT NULL,
            name TEXT,
            buy_price DOUBLE PRECISION NOT NULL,
            sell_price DOUBLE PRECISION NOT NULL,
            qty DOUBLE PRECISION NOT NULL,
            buy_date TEXT,
            sell_date TEXT,
            pnl DOUBLE PRECISION,
            pnl_pct DOUBLE PRECISION,
            created_at TIMESTAMP DEFAULT NOW()
        );
        """)
        conn.commit()
        cur.close()
    except Exception as e:
        conn.rollback()
    finally:
        put_conn(conn)

# JSON fallback storage
PROJECT_DATA_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'data'))
DATA_DIR = os.environ.get('APEXWEALTH_DATA_DIR')
if not DATA_DIR:
    DATA_DIR = '/tmp/apexwealth_data' if os.environ.get('VERCEL') else PROJECT_DATA_DIR
os.makedirs(DATA_DIR, exist_ok=True)

USERS_FILE = os.path.join(DATA_DIR, 'users.json')
PORTFOLIOS_FILE = os.path.join(DATA_DIR, 'portfolios.json')
WATCHLISTS_FILE = os.path.join(DATA_DIR, 'watchlists.json')
TRADES_FILE = os.path.join(DATA_DIR, 'trades.json')

def load_json(path, default=None):
    if default is None:
        default = {}
    try:
        if os.path.exists(path):
            with open(path, encoding='utf-8') as f:
                return json.load(f)
    except Exception:
        pass
    return default

def save_json(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = f"{path}.tmp"
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(data, f, indent=2, default=str)
    os.replace(tmp, path)

# ─── CACHES ──────────────────────────────────────────────────────────────────
TOP_MOVERS_CACHE = {'ts': 0, 'data': None}
TOP_MOVERS_TTL = 300
YF_CACHE = {}
YF_QUOTE_TTL = 60
YF_HISTORY_TTL = 180

NIFTY50_SYMBOLS = [
    'ADANIENT','ADANIPORTS','APOLLOHOSP','ASIANPAINT','AXISBANK',
    'BAJAJ-AUTO','BAJFINANCE','BAJAJFINSV','BEL','BHARTIARTL',
    'CIPLA','COALINDIA','DRREDDY','EICHERMOT','ETERNAL',
    'GRASIM','HCLTECH','HDFCBANK','HDFCLIFE','HEROMOTOCO',
    'HINDALCO','HINDUNILVR','ICICIBANK','INDUSINDBK','INFY',
    'ITC','JIOFIN','JSWSTEEL','KOTAKBANK','LT',
    'M&M','MARUTI','NESTLEIND','NTPC','ONGC',
    'POWERGRID','RELIANCE','SBILIFE','SHRIRAMFIN','SBIN',
    'SUNPHARMA','TCS','TATACONSUM','TATAMOTORS','TATASTEEL',
    'TECHM','TITAN','TRENT','ULTRACEMCO','WIPRO'
]

INDEX_MAP = {
    'nifty50':   {'name': 'Nifty 50',   'ticker': '^NSEI'},
    'banknifty': {'name': 'Nifty Bank', 'ticker': '^NSEBANK'},
    'sensex':    {'name': 'BSE Sensex', 'ticker': '^BSESN'},
}

# ─── HELPERS ─────────────────────────────────────────────────────────────────
def _safe_float(v):
    try:
        if v is None or v != v:
            return None
        if hasattr(v, 'item'):
            v = v.item()
        return float(v)
    except Exception:
        return None

def _safe_int(v):
    try:
        f = _safe_float(v)
        return int(f) if f is not None else 0
    except Exception:
        return 0

def hash_password(pwd):
    return hashlib.sha256(pwd.encode()).hexdigest()

def get_nse_ticker(symbol):
    return f"{symbol}.NS"

def _strip_exchange_suffix(symbol):
    return str(symbol or '').upper().strip().replace('.NS','').replace('.BO','')

def _yf_symbol(symbol):
    sym = str(symbol or '').upper().strip()
    if not sym: return sym
    if sym.startswith('^') or sym.endswith('.NS') or sym.endswith('.BO'): return sym
    return f'{sym}.NS'

def _plain_symbol(symbol):
    return str(symbol or '').upper().strip().replace('.NS','').replace('.BO','')

def get_request_json():
    data = request.get_json(silent=True)
    return data if isinstance(data, dict) else {}

def _cache_get(key, ttl):
    item = YF_CACHE.get(key)
    if item and (time.time() - item['ts'] < ttl):
        return item['data']
    return None

def _cache_set(key, data):
    YF_CACHE[key] = {'ts': time.time(), 'data': data}
    return data

# ─── YFINANCE LAYER ──────────────────────────────────────────────────────────
def _yf_history(symbol, period='1mo', interval='1d', auto_adjust=False, use_cache=True):
    yf_sym = _yf_symbol(symbol)
    key = ('yf_hist', yf_sym, period, interval, auto_adjust)
    if use_cache:
        cached = _cache_get(key, YF_HISTORY_TTL)
        if cached is not None:
            return cached.copy()
    try:
        try:
            hist = yf.Ticker(yf_sym).history(period=period, interval=interval, auto_adjust=auto_adjust, prepost=False, actions=False, timeout=12)
        except TypeError:
            hist = yf.Ticker(yf_sym).history(period=period, interval=interval, auto_adjust=auto_adjust, prepost=False, actions=False)
        if hist is None:
            hist = pd.DataFrame()
        hist = hist.dropna(how='all')
    except Exception:
        hist = pd.DataFrame()
    return _cache_set(key, hist.copy()) if use_cache else hist

def _yahoo_chart(symbol, range_='1mo', interval='1d', use_cache=True):
    yf_sym = _yf_symbol(symbol)
    hist = _yf_history(yf_sym, period=range_, interval=interval, auto_adjust=False, use_cache=use_cache)
    rows = []
    if hist is not None and not hist.empty:
        for idx, row in hist.iterrows():
            close = _safe_float(row.get('Close'))
            if close is None: continue
            try:
                ts = int(idx.timestamp())
                dt_iso = idx.isoformat()
                dt_str = idx.strftime('%Y-%m-%d')
            except Exception:
                ts = int(time.time()); dt_iso = str(idx); dt_str = str(idx)[:10]
            rows.append({'timestamp': ts, 'date': dt_str, 'datetime': dt_iso,
                         'open': _safe_float(row.get('Open')), 'high': _safe_float(row.get('High')),
                         'low': _safe_float(row.get('Low')), 'close': close, 'volume': _safe_int(row.get('Volume'))})
    meta = {}
    if rows:
        meta = {'symbol': yf_sym, 'regularMarketPrice': rows[-1]['close'],
                'previousClose': rows[-2]['close'] if len(rows) >= 2 else rows[-1]['close']}
    return {'symbol': yf_sym, 'meta': meta, 'rows': rows}

def _yahoo_quotes(symbols, use_cache=True):
    yf_symbols = [_yf_symbol(s) for s in symbols if s]
    key = ('yf_quotes', ','.join(sorted(yf_symbols)))
    if use_cache:
        cached = _cache_get(key, YF_QUOTE_TTL)
        if cached is not None: return cached
    out = {}
    if not yf_symbols: return out
    try:
        tickers_obj = yf.Tickers(' '.join(yf_symbols))
        for yf_sym in yf_symbols:
            try:
                t = tickers_obj.tickers.get(yf_sym) or yf.Ticker(yf_sym)
                fast = getattr(t, 'fast_info', {})
                try: info = t.info or {}
                except Exception: info = {}
                def fi(attr):
                    try:
                        if hasattr(fast, attr): return getattr(fast, attr)
                        return fast.get(attr)
                    except: return None
                price = _safe_float(fi('last_price') or info.get('currentPrice') or info.get('regularMarketPrice'))
                prev = _safe_float(fi('previous_close') or info.get('previousClose') or info.get('regularMarketPreviousClose'))
                day_high = _safe_float(fi('day_high') or info.get('dayHigh') or info.get('regularMarketDayHigh'))
                day_low = _safe_float(fi('day_low') or info.get('dayLow') or info.get('regularMarketDayLow'))
                volume = _safe_int(info.get('regularMarketVolume') or info.get('volume') or fi('last_volume'))
                if price is None or prev is None:
                    hist = _yf_history(yf_sym, period='5d', interval='1d', auto_adjust=False, use_cache=use_cache)
                    if hist is not None and not hist.empty:
                        latest = hist.iloc[-1]
                        price = price if price is not None else _safe_float(latest.get('Close'))
                        prev = prev if prev is not None else (_safe_float(hist['Close'].iloc[-2]) if len(hist) >= 2 else price)
                        day_high = day_high if day_high is not None else _safe_float(latest.get('High'))
                        day_low = day_low if day_low is not None else _safe_float(latest.get('Low'))
                        volume = volume or _safe_int(latest.get('Volume'))
                if price is not None:
                    chg_pct = ((price - prev) / prev * 100) if prev else 0
                    out[yf_sym] = {
                        'symbol': yf_sym, 'shortName': info.get('shortName') or _plain_symbol(yf_sym),
                        'longName': info.get('longName') or info.get('shortName') or _plain_symbol(yf_sym),
                        'regularMarketPrice': price, 'regularMarketPreviousClose': prev if prev is not None else price,
                        'regularMarketDayHigh': day_high if day_high is not None else price,
                        'regularMarketDayLow': day_low if day_low is not None else price,
                        'regularMarketVolume': volume, 'regularMarketChangePercent': chg_pct,
                    }
            except Exception: continue
    except Exception: pass
    return _cache_set(key, out) if use_cache else out

def fetch_quote(symbol):
    sym = _plain_symbol(symbol)
    if not sym: return None
    try:
        qmap = _yahoo_quotes([sym], use_cache=False)
        item = qmap.get(_yf_symbol(sym))
        if not item: return None
        ltp = _safe_float(item.get('regularMarketPrice'))
        prev = _safe_float(item.get('regularMarketPreviousClose')) or ltp
        if ltp is None: return None
        chg_pct = _safe_float(item.get('regularMarketChangePercent')) or (((ltp - prev) / prev * 100) if prev else 0)
        return {'symbol': sym, 'ltp': round(ltp, 2), 'prev_close': round(prev or ltp, 2),
                'day_high': round(_safe_float(item.get('regularMarketDayHigh')) or ltp, 2),
                'day_low': round(_safe_float(item.get('regularMarketDayLow')) or ltp, 2),
                'volume': _safe_int(item.get('regularMarketVolume')), 'day_chg_pct': round(chg_pct, 2)}
    except Exception: return None

def fetch_return_profile(symbol, quote=None):
    returns = {'ret_1d': 0, 'ret_1w': 0, 'ret_1m': 0, 'ret_1y': 0}
    try:
        hist = _yf_history(symbol, period='1y', interval='1d', auto_adjust=True, use_cache=True)
        if hist is None or hist.empty or len(hist) < 2:
            if quote: returns['ret_1d'] = round(float(quote.get('day_chg_pct', 0)), 2)
            return returns
        closes = hist['Close'].dropna()
        if closes.empty: return returns
        ltp = float(closes.iloc[-1])
        def pct(n):
            if len(closes) > n:
                base = float(closes.iloc[-(n+1)])
                return round((ltp - base) / base * 100, 2) if base else 0
            return 0
        returns['ret_1d'] = round(float(quote.get('day_chg_pct', 0)), 2) if quote else pct(1)
        returns['ret_1w'] = pct(5); returns['ret_1m'] = pct(21)
        returns['ret_1y'] = pct(252) if len(closes) >= 252 else round((ltp - float(closes.iloc[0])) / float(closes.iloc[0]) * 100, 2)
        return returns
    except Exception:
        if quote: returns['ret_1d'] = round(float(quote.get('day_chg_pct', 0)), 2)
        return returns

def _row_pct(rows, lookback_rows):
    try:
        if not rows: return 0
        ltp = _safe_float(rows[-1].get('close'))
        idx = max(0, len(rows) - 1 - lookback_rows)
        base = _safe_float(rows[idx].get('close'))
        return round(((ltp - base) / base) * 100, 2) if ltp is not None and base else 0
    except Exception: return 0

# ─── STORAGE ABSTRACTION ─────────────────────────────────────────────────────
def db_get_user_by_email(email):
    conn = get_conn()
    if not conn:
        users = load_json(USERS_FILE)
        return users.get(email.lower())
    try:
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("SELECT * FROM users WHERE email=%s", (email.lower(),))
        row = cur.fetchone()
        cur.close()
        return dict(row) if row else None
    finally:
        put_conn(conn)

def db_create_user(user_id, email, password):
    conn = get_conn()
    if not conn:
        users = load_json(USERS_FILE)
        users[email.lower()] = {'id': user_id, 'email': email, 'password': password, 'created': str(datetime.now())}
        save_json(USERS_FILE, users)
        return
    try:
        cur = conn.cursor()
        cur.execute("INSERT INTO users (id, email, password) VALUES (%s, %s, %s)", (user_id, email.lower(), password))
        conn.commit(); cur.close()
    finally:
        put_conn(conn)

def db_update_password(email, new_password):
    conn = get_conn()
    if not conn:
        users = load_json(USERS_FILE)
        if email in users: users[email]['password'] = new_password; save_json(USERS_FILE, users)
        return
    try:
        cur = conn.cursor()
        cur.execute("UPDATE users SET password=%s WHERE email=%s", (new_password, email.lower()))
        conn.commit(); cur.close()
    finally:
        put_conn(conn)

def db_get_holdings(user_id):
    conn = get_conn()
    if not conn:
        portfolios = load_json(PORTFOLIOS_FILE)
        return portfolios.get(user_id, [])
    try:
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("SELECT * FROM holdings WHERE user_id=%s ORDER BY created_at", (user_id,))
        rows = [dict(r) for r in cur.fetchall()]
        cur.close()
        return rows
    finally:
        put_conn(conn)

def db_add_holding(user_id, holding):
    conn = get_conn()
    if not conn:
        portfolios = load_json(PORTFOLIOS_FILE)
        if user_id not in portfolios: portfolios[user_id] = []
        portfolios[user_id].append(holding); save_json(PORTFOLIOS_FILE, portfolios)
        return
    try:
        cur = conn.cursor()
        cur.execute("INSERT INTO holdings (id, user_id, symbol, name, buy_price, qty, date, industry, sector) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            (holding['id'], user_id, holding['symbol'], holding.get('name',''), holding['buy_price'], holding['qty'], holding.get('date',''), holding.get('industry',''), holding.get('sector','')))
        conn.commit(); cur.close()
    finally:
        put_conn(conn)

def db_edit_holding(user_id, holding_id, buy_price, qty, date_val):
    conn = get_conn()
    if not conn:
        portfolios = load_json(PORTFOLIOS_FILE)
        for h in portfolios.get(user_id, []):
            if h['id'] == holding_id:
                h['buy_price'] = buy_price; h['qty'] = qty; h['date'] = date_val
        save_json(PORTFOLIOS_FILE, portfolios); return True
    try:
        cur = conn.cursor()
        cur.execute("UPDATE holdings SET buy_price=%s, qty=%s, date=%s WHERE id=%s AND user_id=%s", (buy_price, qty, date_val, holding_id, user_id))
        affected = cur.rowcount; conn.commit(); cur.close()
        return affected > 0
    finally:
        put_conn(conn)

def db_delete_holding(user_id, holding_id):
    conn = get_conn()
    if not conn:
        portfolios = load_json(PORTFOLIOS_FILE)
        before = len(portfolios.get(user_id, []))
        portfolios[user_id] = [h for h in portfolios.get(user_id, []) if h['id'] != holding_id]
        save_json(PORTFOLIOS_FILE, portfolios)
        return before - len(portfolios[user_id])
    try:
        cur = conn.cursor()
        cur.execute("DELETE FROM holdings WHERE id=%s AND user_id=%s", (holding_id, user_id))
        deleted = cur.rowcount; conn.commit(); cur.close()
        return deleted
    finally:
        put_conn(conn)

def db_update_holding_qty(user_id, holding_id, new_qty):
    conn = get_conn()
    if not conn:
        portfolios = load_json(PORTFOLIOS_FILE)
        for h in portfolios.get(user_id, []):
            if h['id'] == holding_id: h['qty'] = new_qty
        save_json(PORTFOLIOS_FILE, portfolios); return
    try:
        cur = conn.cursor()
        cur.execute("UPDATE holdings SET qty=%s WHERE id=%s AND user_id=%s", (new_qty, holding_id, user_id))
        conn.commit(); cur.close()
    finally:
        put_conn(conn)

def db_get_watchlist(user_id):
    conn = get_conn()
    if not conn:
        wl = load_json(WATCHLISTS_FILE)
        return wl.get(user_id, [])
    try:
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("SELECT * FROM watchlist WHERE user_id=%s ORDER BY added", (user_id,))
        rows = [dict(r) for r in cur.fetchall()]
        cur.close()
        return rows
    finally:
        put_conn(conn)

def db_add_watchlist(user_id, symbol, name, industry, added):
    conn = get_conn()
    if not conn:
        wl = load_json(WATCHLISTS_FILE)
        if user_id not in wl: wl[user_id] = []
        if any(w['symbol'] == symbol for w in wl[user_id]): return False
        wl[user_id].append({'symbol': symbol, 'name': name, 'industry': industry, 'added': added})
        save_json(WATCHLISTS_FILE, wl); return True
    try:
        cur = conn.cursor()
        wid = str(uuid.uuid4())
        cur.execute("INSERT INTO watchlist (id, user_id, symbol, name, industry, added) VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (user_id, symbol) DO NOTHING",
            (wid, user_id, symbol, name, industry, added))
        inserted = cur.rowcount; conn.commit(); cur.close()
        return inserted > 0
    finally:
        put_conn(conn)

def db_remove_watchlist(user_id, symbol):
    conn = get_conn()
    target = _strip_exchange_suffix(symbol)
    if not conn:
        wl = load_json(WATCHLISTS_FILE)
        before = len(wl.get(user_id, []))
        wl[user_id] = [w for w in wl.get(user_id, []) if _strip_exchange_suffix(w.get('symbol')) != target]
        save_json(WATCHLISTS_FILE, wl)
        return before - len(wl[user_id])
    try:
        cur = conn.cursor()
        cur.execute("DELETE FROM watchlist WHERE user_id=%s AND symbol=%s", (user_id, target))
        removed = cur.rowcount; conn.commit(); cur.close()
        return removed
    finally:
        put_conn(conn)

def db_get_trades(user_id):
    conn = get_conn()
    if not conn:
        trades = load_json(TRADES_FILE)
        return trades.get(user_id, [])
    try:
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("SELECT * FROM trades WHERE user_id=%s ORDER BY created_at DESC", (user_id,))
        rows = [dict(r) for r in cur.fetchall()]
        cur.close()
        return rows
    finally:
        put_conn(conn)

def db_add_trade(user_id, trade):
    conn = get_conn()
    if not conn:
        trades = load_json(TRADES_FILE)
        if user_id not in trades: trades[user_id] = []
        trades[user_id].append(trade); save_json(TRADES_FILE, trades); return
    try:
        cur = conn.cursor()
        cur.execute("INSERT INTO trades (id, user_id, symbol, name, buy_price, sell_price, qty, buy_date, sell_date, pnl, pnl_pct) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            (trade['id'], user_id, trade['symbol'], trade.get('name',''), trade['buy_price'], trade['sell_price'], trade['qty'],
             trade.get('buy_date',''), trade.get('sell_date',''), trade.get('pnl',0), trade.get('pnl_pct',0)))
        conn.commit(); cur.close()
    finally:
        put_conn(conn)

# ─── ERROR HANDLERS ──────────────────────────────────────────────────────────
@app.errorhandler(404)
def json_404(e):
    if request.path.startswith('/api/'): return jsonify({'error': 'Not found'}), 404
    return send_from_directory('..', 'index.html')

@app.errorhandler(405)
def json_405(e):
    if request.path.startswith('/api/'): return jsonify({'error': 'Method not allowed'}), 405
    return jsonify({'error': 'Method not allowed'}), 405

@app.errorhandler(Exception)
def json_exception(e):
    if request.path.startswith('/api/'): return jsonify({'error': str(e) or 'Server error'}), 500
    raise e

# ─── ROUTES: STATIC ──────────────────────────────────────────────────────────
@app.route('/')
def index():
    return send_from_directory('..', 'index.html')

@app.route('/api/health')
def health():
    conn = get_conn()
    db_ok = False
    if conn:
        try:
            cur = conn.cursor(); cur.execute("SELECT 1"); db_ok = True; cur.close()
        except Exception: pass
        finally: put_conn(conn)
    return jsonify({'ok': True, 'db': 'postgres' if db_ok else 'json_fallback', 'vercel': bool(os.environ.get('VERCEL'))})

# ─── AUTH ─────────────────────────────────────────────────────────────────────
@app.route('/api/signup', methods=['POST'])
def signup():
    data = get_request_json()
    email = data.get('email', '').lower().strip()
    password = data.get('password', '')
    if not email or not password: return jsonify({'error': 'Email and password required'}), 400
    existing = db_get_user_by_email(email)
    if existing: return jsonify({'error': 'Email already registered'}), 409
    user_id = str(uuid.uuid4())
    db_create_user(user_id, email, hash_password(password))
    return jsonify({'message': 'Account created', 'user_id': user_id, 'email': email})

@app.route('/api/login', methods=['POST'])
def login():
    data = get_request_json()
    email = data.get('email', '').lower().strip()
    password = data.get('password', '')
    user = db_get_user_by_email(email)
    if not user or user['password'] != hash_password(password): return jsonify({'error': 'Invalid credentials'}), 401
    return jsonify({'message': 'Login successful', 'user_id': user['id'], 'email': email})

@app.route('/api/change-password', methods=['POST'])
def change_password():
    data = get_request_json()
    email = data.get('email', '').lower().strip()
    old_pwd = data.get('old_password', ''); new_pwd = data.get('new_password', '')
    user = db_get_user_by_email(email)
    if not user or user['password'] != hash_password(old_pwd): return jsonify({'error': 'Invalid credentials'}), 401
    db_update_password(email, hash_password(new_pwd))
    return jsonify({'message': 'Password changed'})

# ─── PORTFOLIO ────────────────────────────────────────────────────────────────
@app.route('/api/holdings/<user_id>', methods=['GET'])
def get_holdings(user_id):
    holdings = db_get_holdings(user_id)
    enriched = []
    for h in holdings:
        q = fetch_quote(h['symbol'])
        bp = float(h['buy_price']); qty = float(h['qty'])
        if q:
            ltp = q['ltp']; invested = bp * qty; curr_val = ltp * qty; pnl = curr_val - invested
            enriched.append({**h, 'ltp': ltp, 'day_chg_pct': q['day_chg_pct'], 'day_high': q.get('day_high'),
                              'day_low': q.get('day_low'), 'volume': q.get('volume'),
                              'invested': round(invested, 2), 'curr_value': round(curr_val, 2),
                              'pnl': round(pnl, 2), 'pnl_pct': round((pnl / invested * 100) if invested else 0, 2)})
        else:
            invested = bp * qty
            enriched.append({**h, 'ltp': bp, 'day_chg_pct': 0, 'day_high': None, 'day_low': None,
                              'invested': round(invested, 2), 'curr_value': round(invested, 2), 'pnl': 0, 'pnl_pct': 0})
    return jsonify(enriched)

@app.route('/api/holdings/<user_id>', methods=['POST'])
def add_holding(user_id):
    data = get_request_json()
    holding = {'id': str(uuid.uuid4()), 'symbol': data['symbol'].upper(),
               'name': data.get('name', data['symbol']),
               'buy_price': float(data['buy_price']), 'qty': float(data['qty']),
               'date': data.get('date', str(date.today())),
               'industry': data.get('industry', data.get('sector', '')), 'sector': ''}
    db_add_holding(user_id, holding)
    return jsonify({'message': 'Holding added', 'holding': holding})

@app.route('/api/holdings/<user_id>/<holding_id>', methods=['PUT'])
def edit_holding(user_id, holding_id):
    data = get_request_json()
    holdings = db_get_holdings(user_id)
    h = next((x for x in holdings if x['id'] == holding_id), None)
    if not h: return jsonify({'error': 'Not found'}), 404
    db_edit_holding(user_id, holding_id, float(data.get('buy_price', h['buy_price'])),
                    float(data.get('qty', h['qty'])), data.get('date', h['date']))
    return jsonify({'message': 'Updated'})

@app.route('/api/holdings/<user_id>/<holding_id>', methods=['DELETE'])
def delete_holding(user_id, holding_id):
    deleted = db_delete_holding(user_id, holding_id)
    return jsonify({'message': 'Deleted', 'deleted': deleted})

@app.route('/api/holdings/<user_id>/<holding_id>/delete', methods=['POST'])
def delete_holding_post(user_id, holding_id):
    deleted = db_delete_holding(user_id, holding_id)
    return jsonify({'message': 'Deleted', 'deleted': deleted})

@app.route('/api/sell/<user_id>/<holding_id>', methods=['POST'])
def sell_holding(user_id, holding_id):
    data = get_request_json()
    sell_price = float(data.get('sell_price', 0))
    holdings = db_get_holdings(user_id)
    holding = next((h for h in holdings if h['id'] == holding_id), None)
    if not holding: return jsonify({'error': 'Not found'}), 404
    available_qty = float(holding.get('qty', 0))
    sell_qty = float(data.get('qty', available_qty))
    if sell_price <= 0: return jsonify({'error': 'Enter a valid sell price'}), 400
    if sell_qty <= 0: return jsonify({'error': 'Enter a valid sell quantity'}), 400
    if sell_qty > available_qty: return jsonify({'error': f'Sell qty cannot exceed {available_qty:g}'}), 400
    invested_for_sold = float(holding['buy_price']) * sell_qty
    pnl = (sell_price - float(holding['buy_price'])) * sell_qty
    trade = {'id': str(uuid.uuid4()), 'symbol': holding['symbol'], 'name': holding.get('name', holding['symbol']),
             'buy_price': float(holding['buy_price']), 'sell_price': sell_price, 'qty': sell_qty,
             'buy_date': holding.get('date', ''), 'sell_date': str(date.today()),
             'pnl': round(pnl, 2), 'pnl_pct': round((pnl / invested_for_sold * 100) if invested_for_sold else 0, 2)}
    db_add_trade(user_id, trade)
    if sell_qty >= available_qty:
        db_delete_holding(user_id, holding_id)
    else:
        db_update_holding_qty(user_id, holding_id, round(available_qty - sell_qty, 6))
    return jsonify({'message': 'Sold', 'trade': trade, 'remaining_qty': max(0, round(available_qty - sell_qty, 6))})

# ─── WATCHLIST ────────────────────────────────────────────────────────────────
@app.route('/api/watchlist/<user_id>', methods=['GET'])
def get_watchlist(user_id):
    items = db_get_watchlist(user_id)
    enriched = []
    for item in items:
        q = fetch_quote(item['symbol'])
        returns = fetch_return_profile(item['symbol'], q)
        enriched.append({**item, **(q or {}), **returns})
    return jsonify(enriched)

@app.route('/api/watchlist/<user_id>', methods=['POST'])
def add_watchlist(user_id):
    data = get_request_json()
    symbol = data['symbol'].upper()
    ok = db_add_watchlist(user_id, symbol, data.get('name', symbol), data.get('industry', data.get('sector', '')), str(date.today()))
    if not ok: return jsonify({'error': 'Already in watchlist'}), 409
    return jsonify({'message': 'Added to watchlist'})

@app.route('/api/watchlist/<user_id>/<path:symbol>', methods=['DELETE'])
def remove_watchlist(user_id, symbol):
    removed = db_remove_watchlist(user_id, symbol)
    return jsonify({'message': 'Removed', 'removed': removed})

@app.route('/api/watchlist/<user_id>/<path:symbol>/delete', methods=['POST'])
def remove_watchlist_post(user_id, symbol):
    removed = db_remove_watchlist(user_id, symbol)
    return jsonify({'message': 'Removed', 'removed': removed})

# ─── TRADES ───────────────────────────────────────────────────────────────────
@app.route('/api/trades/<user_id>', methods=['GET'])
def get_trades(user_id):
    return jsonify(db_get_trades(user_id))

# ─── QUOTES / MARKET ──────────────────────────────────────────────────────────
@app.route('/api/quote/<symbol>', methods=['GET'])
def get_quote(symbol):
    q = fetch_quote(symbol)
    if q: return jsonify(q)
    return jsonify({'error': 'Quote unavailable'}), 404

@app.route('/api/quotes/batch', methods=['POST'])
def batch_quotes():
    data = get_request_json()
    symbols = data.get('symbols', [])
    if not symbols: return jsonify({})
    result = {}
    for sym in symbols:
        q = fetch_quote(sym)
        if q: result[sym] = q
    return jsonify(result)

@app.route('/api/market/indices', methods=['GET'])
def market_indices():
    result = []
    for key, meta in INDEX_MAP.items():
        try:
            daily_rows = _yahoo_chart(meta['ticker'], '1y', '1d').get('rows', [])
            intra_rows = _yahoo_chart(meta['ticker'], '1d', '5m').get('rows', [])
            source = intra_rows if intra_rows else daily_rows
            if not source: continue
            latest = source[-1]; ltp = _safe_float(latest.get('close'))
            prev = _safe_float((daily_rows[-2] or {}).get('close')) if len(daily_rows) >= 2 else (ltp)
            chg_abs = round((ltp - prev), 2) if ltp and prev else 0
            chg_pct = round(((ltp - prev) / prev) * 100, 2) if ltp and prev else 0
            day_high = max((_safe_float(r.get('high')) or 0) for r in source) if source else ltp
            day_low = min((_safe_float(r.get('low')) or 9e9) for r in source) if source else ltp
            result.append({'key': key, 'name': meta['name'], 'value': round(ltp, 2), 'chg': chg_abs,
                           'chg_pct': chg_pct, 'day_high': round(day_high, 2), 'day_low': round(day_low, 2),
                           'ret_1d': chg_pct, 'ret_1w': _row_pct(daily_rows, 5),
                           'ret_1m': _row_pct(daily_rows, 22), 'ret_1y': _row_pct(daily_rows, min(252, max(1, len(daily_rows)-1)))})
        except Exception: pass
    return jsonify(result)

@app.route('/api/market/index-chart/<index_key>', methods=['GET'])
def market_index_chart(index_key):
    meta = INDEX_MAP.get(index_key.lower())
    if not meta: return jsonify({'error': 'Unknown index'}), 404
    period = request.args.get('period', '1d')
    period_map = {'1d': ('1d', '5m'), '1w': ('5d', '30m'), '1m': ('1mo', '1d'), '1y': ('1y', '1wk')}
    yf_period, interval = period_map.get(period, ('1d', '5m'))
    try:
        rows = _yahoo_chart(meta['ticker'], yf_period, interval, use_cache=False).get('rows', [])
        if not rows and interval != '1d':
            rows = _yahoo_chart(meta['ticker'], yf_period, '1d', use_cache=False).get('rows', [])
        data = []
        for row in rows:
            close = _safe_float(row.get('close'))
            if close is None: continue
            dt = datetime.fromtimestamp(row['timestamp'])
            label = dt.strftime('%H:%M') if period == '1d' else dt.strftime('%d %b')
            data.append({'date': row.get('datetime') or row.get('date'), 'label': label,
                         'close': round(close, 2), 'high': round(_safe_float(row.get('high')) or close, 2),
                         'low': round(_safe_float(row.get('low')) or close, 2)})
        return jsonify({'key': index_key, 'name': meta['name'], 'period': period, 'data': data})
    except Exception as e: return jsonify({'error': str(e)}), 500

@app.route('/api/market/top-movers', methods=['GET'])
def top_movers():
    now = time.time()
    if TOP_MOVERS_CACHE.get('data') and (now - TOP_MOVERS_CACHE.get('ts', 0) < TOP_MOVERS_TTL):
        return jsonify(TOP_MOVERS_CACHE['data'])
    movers = []
    yf_symbols = [_yf_symbol(s) for s in NIFTY50_SYMBOLS]
    try:
        hist = yf.download(' '.join(yf_symbols), period='5d', interval='1d', group_by='ticker', auto_adjust=False, progress=False, threads=True, timeout=12)
        for raw_sym, yf_sym in zip(NIFTY50_SYMBOLS, yf_symbols):
            try:
                frame = hist[yf_sym] if len(yf_symbols) > 1 else hist
                frame = frame.dropna(how='all')
                if frame.empty: continue
                latest = frame.iloc[-1]
                prev_close = _safe_float(frame['Close'].iloc[-2]) if len(frame) >= 2 else _safe_float(latest.get('Close'))
                ltp = _safe_float(latest.get('Close'))
                if ltp is None: continue
                chg_pct = ((ltp - prev_close) / prev_close * 100) if prev_close else 0
                movers.append({'symbol': raw_sym, 'ltp': round(ltp, 2),
                               'prev_close': round(prev_close or ltp, 2), 'day_chg_pct': round(chg_pct, 2),
                               'day_high': round(_safe_float(latest.get('High')) or ltp, 2),
                               'day_low': round(_safe_float(latest.get('Low')) or ltp, 2),
                               'volume': _safe_int(latest.get('Volume'))})
            except Exception: continue
    except Exception:
        for sym in NIFTY50_SYMBOLS:
            q = fetch_quote(sym)
            if q: movers.append(q)
    gainers = sorted([m for m in movers if m['day_chg_pct'] > 0], key=lambda x: -x['day_chg_pct'])[:5]
    losers = sorted([m for m in movers if m['day_chg_pct'] < 0], key=lambda x: x['day_chg_pct'])[:5]
    data = {'gainers': gainers, 'losers': losers, 'count': len(movers)}
    TOP_MOVERS_CACHE['ts'] = now; TOP_MOVERS_CACHE['data'] = data
    return jsonify(data)

@app.route('/api/chart/<symbol>', methods=['GET'])
def chart_data(symbol):
    period = request.args.get('period', '1mo')
    interval = request.args.get('interval', '1d')
    period_map = {'1d': ('1d', '5m'), '1w': ('5d', '30m'), '1m': ('1mo', '1d'), '3m': ('3mo', '1d'), '6m': ('6mo', '1wk'), '1y': ('1y', '1d'), '5y': ('5y', '1wk')}
    yf_period, yf_interval = period_map.get(period, (period, interval))
    try:
        payload = _yahoo_chart(symbol, yf_period, yf_interval, use_cache=False)
        rows = payload.get('rows', [])
        data = []
        for row in rows:
            close = _safe_float(row.get('close'))
            if close is None: continue
            dt = datetime.fromtimestamp(row['timestamp'])
            label = dt.strftime('%H:%M') if yf_interval in ('5m', '15m', '30m') else dt.strftime('%d %b')
            data.append({'date': row.get('datetime') or row.get('date'), 'label': label,
                         'open': _safe_float(row.get('open')), 'close': round(close, 2),
                         'high': _safe_float(row.get('high')), 'low': _safe_float(row.get('low')),
                         'volume': row.get('volume', 0)})
        return jsonify({'symbol': symbol.upper(), 'period': period, 'data': data, 'meta': payload.get('meta', {})})
    except Exception as e: return jsonify({'error': str(e)}), 500

@app.route('/api/market/nifty-history', methods=['GET'])
def nifty_history():
    try:
        rows = _yahoo_chart('^NSEI', '1y', '1d', use_cache=True).get('rows', [])
        data = [{'date': r['date'], 'close': r['close']} for r in rows if r.get('close')]
        return jsonify(data)
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/api/fundamentals/<symbol>', methods=['GET'])
def get_fundamentals(symbol):
    def _fmt_stmt(df, title, max_periods=4):
        try:
            if df is None or df.empty: return {'title': title, 'columns': [], 'rows': []}
            df = df.iloc[:, :max_periods]
            cols = [c.strftime('%d-%b-%Y') if hasattr(c, 'strftime') else str(c)[:10] for c in df.columns]
            rows = []
            for metric, row in df.iterrows():
                vals = {}
                for orig_c, label in zip(df.columns, cols):
                    v = row.get(orig_c)
                    try:
                        if v is None or (isinstance(v, float) and (v != v)): vals[label] = None
                        elif hasattr(v, 'item'): vals[label] = round(float(v.item()), 2)
                        else: vals[label] = round(float(v), 2)
                    except Exception: vals[label] = None
                rows.append({'metric': str(metric), 'values': vals})
            return {'title': title, 'columns': cols, 'rows': rows}
        except Exception as e: return {'title': title, 'columns': [], 'rows': [], 'error': str(e)}
    try:
        t = yf.Ticker(get_nse_ticker(symbol))
        return jsonify({'symbol': symbol.upper(),
                        'annual_income_statement': _fmt_stmt(t.financials, 'Annual Income Statement'),
                        'quarterly_income_statement': _fmt_stmt(t.quarterly_income_stmt, 'Quarterly Income Statement'),
                        'quarterly_balance_sheet': _fmt_stmt(t.quarterly_balance_sheet, 'Quarterly Balance Sheet'),
                        'annual_cash_flow': _fmt_stmt(t.get_cash_flow(freq='yearly'), 'Annual Cash Flow')})
    except Exception as e: return jsonify({'error': str(e)}), 500

# ─── INIT ─────────────────────────────────────────────────────────────────────
with app.app_context():
    try:
        init_db()
    except Exception:
        pass

if __name__ == '__main__':
    app.run(debug=True, port=5000)
