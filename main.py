"""cTrader FIX (IC Markets) -> HTTP bridge for n8n.
GET /snapshot  (header: X-API-Key)  -> L2 + MTF candles JSON
GET /health
"""
import os, socket, ssl, threading, time, math, logging
from collections import deque
from datetime import datetime, timezone

import simplefix
from fastapi import FastAPI, Header, HTTPException

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("bridge")

FIX_HOST = os.environ.get("FIX_HOST", "demo.cfixapi.com")
FIX_PORT = int(os.environ.get("FIX_PORT", "5211"))        # 5211 = SSL
FIX_SENDER = os.environ["FIX_SENDER"]                      # demo.icmarkets.10151658
FIX_TARGET = os.environ.get("FIX_TARGET", "cServer")
FIX_SUBID = os.environ.get("FIX_SUBID", "QUOTE")
FIX_PASSWORD = os.environ["FIX_PASSWORD"]                  # tylko w zmiennych Railway
SYMBOL_ID = os.environ.get("SYMBOL_ID", "1")               # cTrader FIX uzywa numerycznych ID symboli (EURUSD zwykle 1)
API_KEY = os.environ["BRIDGE_API_KEY"]
PIP = 0.0001
DEPTH = 10

lock = threading.Lock()
book = {"bids": {}, "asks": {}}
last_update_ms = 0
ticks = deque(maxlen=200000)  # (ts_ms, mid)
flow = deque(maxlen=5000)     # (ts_ms, signed_delta) proxy CVD z ruchu mid


def now_ms():
    return int(time.time() * 1000)


def _apply(entry_type, action, price, size, entry_id):
    side = book["bids"] if entry_type == "0" else book["asks"]
    if action == "2":      # delete
        side.pop(entry_id, None)
    else:                  # 0 new / 1 change
        side[entry_id] = (price, size)


def _mid():
    if not book["bids"] or not book["asks"]:
        return None
    return (max(p for p, _ in book["bids"].values()) + min(p for p, _ in book["asks"].values())) / 2


def handle_md(msg, snapshot):
    global last_update_ms
    # powtarzajace sie grupy 269/270/271/278/279
    entries, cur = [], {}
    for tag, val in msg.pairs:
        tag = int(tag); val = val.decode()
        if tag == 279: cur = {"action": val}; entries.append(cur)
        elif tag == 269:
            if not cur or "type" in cur: cur = {"action": "0"}; entries.append(cur)
            cur["type"] = val
        elif tag == 270: cur["price"] = float(val)
        elif tag == 271: cur["size"] = float(val)
        elif tag == 278: cur["id"] = val
    with lock:
        if snapshot:
            book["bids"].clear(); book["asks"].clear()
        for i, e in enumerate(entries):
            if e.get("action") == "2":  # cTrader: delete ma tylko ID, bez 269
                book["bids"].pop(e.get("id"), None); book["asks"].pop(e.get("id"), None)
                continue
            if e.get("type") not in ("0", "1"): continue
            eid = e.get("id") or f"{e['type']}-{e.get('price')}-{i}"
            _apply(e["type"], e.get("action", "0"), e.get("price", 0.0), e.get("size", 0.0), eid)
        m = _mid()
        t = now_ms()
        if m is not None:
            if ticks:
                flow.append((t, m - ticks[-1][1]))
            ticks.append((t, m))
        last_update_ms = t


def fix_loop():
    seq = 1
    while True:
        try:
            raw = socket.create_connection((FIX_HOST, FIX_PORT), timeout=20)
            sock = ssl.create_default_context().wrap_socket(raw, server_hostname=FIX_HOST) if FIX_PORT == 5211 else raw
            sock.settimeout(35)
            parser = simplefix.FixParser()

            def send(mt, fields):
                nonlocal seq
                m = simplefix.FixMessage()
                m.append_pair(8, "FIX.4.4"); m.append_pair(35, mt)
                m.append_pair(49, FIX_SENDER); m.append_pair(56, FIX_TARGET)
                m.append_pair(50, FIX_SUBID); m.append_pair(57, FIX_SUBID)
                m.append_pair(34, seq); m.append_utc_timestamp(52, precision=3)
                for t, v in fields: m.append_pair(t, v)
                sock.sendall(m.encode()); seq += 1

            seq = 1
            send("A", [(98, 0), (108, 30), (141, "Y"), (553, FIX_SENDER.split(".")[-1]), (554, FIX_PASSWORD)])
            sent_sub = False
            last_hb = time.time()
            while True:
                try:
                    data = sock.recv(8192)
                except socket.timeout:
                    data = b""
                if not data and time.time() - last_hb < 120 and data is not None and data == b"":
                    pass
                if data:
                    parser.append_buffer(data)
                while True:
                    msg = parser.get_message()
                    if msg is None: break
                    mt = msg.get(35).decode()
                    if mt == "A" and not sent_sub:
                        log.info("FIX logon OK")
                        send("V", [(262, "n8n-md-1"), (263, 1), (264, 0), (265, 1), (267, 2),
                                   (269, 0), (269, 1), (146, 1), (55, SYMBOL_ID)])
                        sent_sub = True
                    elif mt == "W": handle_md(msg, True)
                    elif mt == "X": handle_md(msg, False)
                    elif mt == "1": send("0", [(112, msg.get(112).decode())])
                    elif mt == "5": raise ConnectionError("server logout")
                    elif mt == "3" or mt == "j": log.warning("FIX reject: %s", msg)
                if time.time() - last_hb > 25:
                    send("0", []); last_hb = time.time()
        except Exception as ex:
            log.error("FIX loop error: %s; reconnect in 10s", ex)
            time.sleep(10)


def candles(tf_min, n=60):
    ms = tf_min * 60000
    out, cur = [], None
    with lock:
        data = list(ticks)
    for t, p in data:
        b = t - t % ms
        if cur is None or cur["t"] != b:
            cur = {"t": b, "o": p, "h": p, "l": p, "c": p}; out.append(cur)
        else:
            cur["h"] = max(cur["h"], p); cur["l"] = min(cur["l"], p); cur["c"] = p
    return out[-n:]


def ema(vals, n):
    if not vals: return None
    k = 2 / (n + 1); e = vals[0]
    for v in vals[1:]: e = v * k + e * (1 - k)
    return e


def atr_pips(cs, n=14):
    if len(cs) < 2: return None
    trs = [max(c["h"] - c["l"], abs(c["h"] - p["c"]), abs(c["l"] - p["c"])) for p, c in zip(cs, cs[1:])]
    trs = trs[-n:]
    return round(sum(trs) / len(trs) / PIP, 2)


def rsi(vals, n=14):
    if len(vals) < n + 1: return None
    d = [b - a for a, b in zip(vals, vals[1:])][-n:]
    g = sum(x for x in d if x > 0) / n; l = -sum(x for x in d if x < 0) / n
    return 100.0 if l == 0 else round(100 - 100 / (1 + g / l), 2)


def tf_block(tf):
    cs = candles(tf)
    closes = [c["c"] for c in cs]
    return {
        "bars": len(cs),
        "last_close": closes[-1] if closes else None,
        "ema20": ema(closes, 20), "ema50": ema(closes, 50),
        "atr14_pips": atr_pips(cs), "rsi14": rsi(closes),
        "last_candles": cs[-5:],
        "note": "swiece budowane z ticków mostu od startu; po restarcie historia jest krótka",
    }


app = FastAPI()
threading.Thread(target=fix_loop, daemon=True).start()


@app.get("/health")
def health():
    return {"ok": True, "l2_age_ms": now_ms() - last_update_ms if last_update_ms else None}


@app.get("/snapshot")
def snapshot(x_api_key: str = Header(default="")):
    if x_api_key != API_KEY:
        raise HTTPException(401, "bad api key")
    with lock:
        bids = sorted(book["bids"].values(), key=lambda x: -x[0])[:DEPTH]
        asks = sorted(book["asks"].values(), key=lambda x: x[0])[:DEPTH]
        age = now_ms() - last_update_ms if last_update_ms else 999999
        cvd = sum(d for t, d in flow if now_ms() - t < 300000)
    bb = sum(s for _, s in bids); aa = sum(s for _, s in asks)
    best_b = bids[0][0] if bids else None; best_a = asks[0][0] if asks else None
    spread = round((best_a - best_b) / PIP, 2) if bids and asks else None
    return {
        "session": {"utc": datetime.now(timezone.utc).isoformat(), "pair": "EURUSD"},
        "microstructure_l2": {
            "ready": bool(bids and asks) and age < 60000,
            "l2_age_ms": age,
            "best_bid": best_b, "best_ask": best_a,
            "mid": round((best_a + best_b) / 2, 6) if bids and asks else None,
            "spread_pips": spread if spread is not None else 99,
            "bid_levels": len(bids), "ask_levels": len(asks),
            "bid_volume": bb, "ask_volume": aa,
            "imbalance": round((bb - aa) / (bb + aa), 4) if (bb + aa) else 0,
            "cvd_5m_proxy_pips": round(cvd / PIP, 2),
            "bids": bids, "asks": asks,
        },
        "technical_mtf": {"M15": tf_block(15), "H1": tf_block(60), "H4": tf_block(240)},
    }
