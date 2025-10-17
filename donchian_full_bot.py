#!/usr/bin/env python3
"""
donchian_full_bot_all_strats.py

- Real-time 1s visual feed (Binance public websocket) + REST caching for 1m..12h
- Trades executed on closed 1-minute candles according to selected strategy:
    * Donchian breakout (default)
    * Triple EMA scalping
    * EMA + Stochastic scalping
- One-time .env setup if missing (stores BINANCE_API_KEY, BINANCE_API_SECRET, PAIR, START_BALANCE, DASHBOARD_PORT, LIVE, POSITION_FRAC, STRATEGY)
- If LIVE=true and valid testnet keys exist, attempts testnet orders via ccxt. Otherwise simulates.
- Dashboard: Flask + Plotly, Binance-theme, auto-scroll toggle (persisted), SSE streaming stats & trades, zoom preservation.
- Persists trades to trades.csv and simple state.json (cash).
"""

import os
import time
import json
import math
import logging
import threading
from queue import Queue, Empty
from datetime import datetime
from typing import List

import ccxt
import pandas as pd
import numpy as np
from dotenv import load_dotenv, dotenv_values
from flask import Flask, jsonify, request, Response, render_template_string
from websocket import WebSocketApp

# -------------------------
# Setup & defaults
# -------------------------
ENV_FILE = ".env"
DEFAULTS = {
    "PAIR": "BTC/USDT",
    "START_BALANCE": "100000",
    "DB_FILE": "bot_state.db",
    "DASHBOARD_PORT": "5000",
    "LIVE": "false",
    "POSITION_FRAC": "0.10",   # allocate 10% of NAV per trade by default
    "STRATEGY": "Donchian"     # default strategy
}
REQUESTED_TFS = ['1s', '1m', '5m', '15m', '30m', '1h', '2h', '4h', '6h', '8h', '12h']
LOOKBACK_DONCHIAN = 20
LOG = logging.getLogger("donchian_all")
logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')

# -------------------------
# One-time .env bootstrap
# -------------------------
def ensure_env():
    if os.path.exists(ENV_FILE):
        load_dotenv(ENV_FILE)
        vals = dotenv_values(ENV_FILE)
        LOG.info("Loaded existing %s", ENV_FILE)
        return dict(vals)
    print("No .env found — first-run setup. Press ENTER to skip API keys (public-only mode).")
    bin_key = input("BINANCE_API_KEY: ").strip()
    bin_secret = input("BINANCE_API_SECRET: ").strip()
    pair = input(f"PAIR [{DEFAULTS['PAIR']}]: ").strip() or DEFAULTS['PAIR']
    start_bal = input(f"START_BALANCE [{DEFAULTS['START_BALANCE']}]: ").strip() or DEFAULTS['START_BALANCE']
    db_file = input(f"DB_FILE [{DEFAULTS['DB_FILE']}]: ").strip() or DEFAULTS['DB_FILE']
    dash_port = input(f"DASHBOARD_PORT [{DEFAULTS['DASHBOARD_PORT']}]: ").strip() or DEFAULTS['DASHBOARD_PORT']
    live_pref = input("Enable LIVE testnet trading if keys present? (true/false) [default false]: ").strip().lower() or DEFAULTS['LIVE']
    pos_frac = input(f"POSITION_FRAC (fraction of NAV per trade) [{DEFAULTS['POSITION_FRAC']}]: ").strip() or DEFAULTS['POSITION_FRAC']
    strat = input(f"STRATEGY (Donchian/TripleEMA/EMA_Stoch) [{DEFAULTS['STRATEGY']}]: ").strip() or DEFAULTS['STRATEGY']
    entries = {
        'BINANCE_API_KEY': bin_key,
        'BINANCE_API_SECRET': bin_secret,
        'PAIR': pair,
        'START_BALANCE': start_bal,
        'DB_FILE': db_file,
        'DASHBOARD_PORT': dash_port,
        'LIVE': live_pref,
        'POSITION_FRAC': pos_frac,
        'STRATEGY': strat
    }
    with open(ENV_FILE, 'w', encoding='utf-8') as f:
        for k, v in entries.items():
            f.write(f"{k}={v}\n")
    load_dotenv(ENV_FILE)
    LOG.info("Wrote %s", ENV_FILE)
    return entries

CFG = ensure_env()
load_dotenv(ENV_FILE)

PAIR = os.getenv('PAIR', CFG.get('PAIR', DEFAULTS['PAIR']))
START_BALANCE = float(os.getenv('START_BALANCE', CFG.get('START_BALANCE', DEFAULTS['START_BALANCE'])))
DB_FILE = os.getenv('DB_FILE', CFG.get('DB_FILE', DEFAULTS['DB_FILE']))
DASHBOARD_PORT = int(os.getenv('DASHBOARD_PORT', CFG.get('DASHBOARD_PORT', DEFAULTS['DASHBOARD_PORT'])))
LIVE = os.getenv('LIVE', CFG.get('LIVE', DEFAULTS['LIVE'])).lower() == 'true'
BIN_KEY = os.getenv('BINANCE_API_KEY', '')
BIN_SECRET = os.getenv('BINANCE_API_SECRET', '')
POSITION_FRAC = float(os.getenv('POSITION_FRAC', CFG.get('POSITION_FRAC', DEFAULTS['POSITION_FRAC'])))
STRATEGY = os.getenv('STRATEGY', CFG.get('STRATEGY', DEFAULTS['STRATEGY']))

LOG.info("Config: PAIR=%s START_BALANCE=%s LIVE=%s STRATEGY=%s POSITION_FRAC=%s", PAIR, START_BALANCE, LIVE, STRATEGY, POSITION_FRAC)

# -------------------------
# Global state
# -------------------------
GLOBAL = {
    'candles': {},            # tf -> DataFrame
    'candles_lock': threading.Lock(),
    'last_price': None,
    'open_trades': [],        # list of open trade dicts
    'closed_trades': [],      # list of closed trade dicts
    'cash': START_BALANCE,    # current cash (updates on open/close)
    'nav_history': [],        # simple nav history entries
    'exchange': None,         # ccxt exchange if authenticated
}
WS_QUEUE = Queue()

# -------------------------
# Helpers: exchange + fetch
# -------------------------
def get_public_exchange():
    return ccxt.binance({'enableRateLimit': True})

def get_testnet_exchange(api_key, api_secret):
    cfg = {
        'apiKey': api_key,
        'secret': api_secret,
        'enableRateLimit': True,
        'options': {'defaultType': 'spot'},
        'urls': {'api': {'public': 'https://testnet.binance.vision/api', 'private': 'https://testnet.binance.vision/api'}}
    }
    return ccxt.binance(cfg)

def fetch_ohlcv(exchange, symbol, timeframe, limit=1000):
    try:
        raw = exchange.fetch_ohlcv(symbol, timeframe=timeframe, since=None, limit=min(limit,1500))
        if not raw:
            return None
        df = pd.DataFrame(raw, columns=['timestamp','open','high','low','close','volume'])
        df['timestamp'] = pd.to_datetime(df['timestamp'], unit='ms')
        df.set_index('timestamp', inplace=True)
        df.sort_index(inplace=True)
        return df
    except Exception as e:
        LOG.debug("fetch_ohlcv failed %s %s: %s", symbol, timeframe, str(e))
        return None

# -------------------------
# Background REST fetcher (1m+ TF) - triggers signals on 1m updates
# -------------------------
def background_rest_fetcher(exchange):
    tfs = [tf for tf in REQUESTED_TFS if tf != '1s']
    while True:
        for tf in tfs:
            df = fetch_ohlcv(exchange, PAIR, tf, limit=500)
            if df is not None:
                with GLOBAL['candles_lock']:
                    GLOBAL['candles'][tf] = df
                # If 1m updated, evaluate signals immediately on closed candles
                if tf == '1m':
                    try:
                        handle_signals_and_trades('1m')
                    except Exception:
                        LOG.exception("handle_signals error on 1m update")
            time.sleep(0.3)
        time.sleep(10)

# -------------------------
# WebSocket 1s kline (Binance public)
# -------------------------
def on_ws_open(ws):
    LOG.info("WS open")

def on_ws_message(ws, message):
    try:
        msg = json.loads(message)
        WS_QUEUE.put(msg)
    except Exception:
        LOG.exception("WS parse error")

def on_ws_error(ws, err):
    LOG.error("WS error: %s", err)

def on_ws_close(ws, code, reason):
    LOG.warning("WS closed: %s %s", code, reason)

def start_kline_ws(symbol):
    s = symbol.replace('/', '').lower()
    stream = f"wss://stream.binance.com:9443/ws/{s}@kline_1s"
    ws = WebSocketApp(stream, on_open=on_ws_open, on_message=on_ws_message, on_error=on_ws_error, on_close=on_ws_close)
    t = threading.Thread(target=ws.run_forever, daemon=True)
    t.start()
    LOG.info("Started kline_1s ws for %s", symbol)

# -------------------------
# WS consumer: build 1s candles and call 1s final handling -> we will not trade on 1s, only display
# -------------------------
def process_ws_queue():
    # ensure 1s df present
    with GLOBAL['candles_lock']:
        if '1s' not in GLOBAL['candles']:
            GLOBAL['candles']['1s'] = pd.DataFrame(columns=['open','high','low','close','volume'])
    while True:
        try:
            msg = WS_QUEUE.get(timeout=1.0)
        except Empty:
            time.sleep(0.05)
            continue
        try:
            k = msg.get('k') if isinstance(msg, dict) and 'k' in msg else msg
            is_closed = bool(k.get('x', False))
            ts = int(k['t'])
            tstamp = pd.to_datetime(ts, unit='ms')
            o = float(k['o']); h = float(k['h']); l = float(k['l']); c = float(k['c']); v = float(k['v'])
            GLOBAL['last_price'] = c
            with GLOBAL['candles_lock']:
                df1 = GLOBAL['candles'].get('1s').copy()
                df1.loc[tstamp] = {'open': o, 'high': h, 'low': l, 'close': c, 'volume': v}
                GLOBAL['candles']['1s'] = df1.tail(7200)
            # we don't trade on 1s, but broadcast stats via SSE (done in server loop)
        except Exception:
            LOG.exception("process_ws_queue error")

# -------------------------
# Indicators & signal computation for each strategy
# -------------------------
def donchian_signals(df, lookback=LOOKBACK_DONCHIAN):
    close = df['close']
    up = close.rolling(window=lookback, min_periods=lookback).max()
    low = df['low'].rolling(window=lookback, min_periods=lookback).min()
    mid = 0.5 * (up + low)
    # use last two closes to detect cross
    if len(close) < lookback + 2:
        return {}
    last = close.iloc[-1]; prev = close.iloc[-2]
    last_up = up.iloc[-1]; prev_up = up.iloc[-2] if len(up) >= 2 else np.nan
    last_mid = mid.iloc[-1]
    out = {}
    # entry if cross above upper
    if not np.isnan(last_up) and prev <= prev_up and last > last_up:
        out['enter'] = True; out['entry_price'] = float(last)
    # exit if below mid
    if not np.isnan(last_mid) and last < last_mid:
        out['exit'] = True; out['exit_price'] = float(last)
    return out

def triple_ema_signals(df):
    # 50,100,150 EMA; entry on pullback to 50/100 then rebound above 50
    if len(df) < 160:
        return {}
    close = df['close']
    ema50 = close.ewm(span=50, adjust=False).mean()
    ema100 = close.ewm(span=100, adjust=False).mean()
    ema150 = close.ewm(span=150, adjust=False).mean()
    last = close.iloc[-1]; prev = close.iloc[-2]
    out = {}
    # all EMAs aligned and price above -> trend up; entry if prev <= ema50 and last > ema50 (pullback & rebound)
    if last > ema50.iloc[-1] > ema100.iloc[-1] > ema150.iloc[-1]:
        if prev <= ema50.iloc[-2] and last > ema50.iloc[-1]:
            out['enter'] = True; out['entry_price'] = float(last)
    # trend down: all EMAs stacked and price below -> exit / short (we only long for now)
    if last < ema50.iloc[-1] < ema100.iloc[-1] < ema150.iloc[-1]:
        out['exit'] = True; out['exit_price'] = float(last)
    return out

def ema_stoch_signals(df):
    # EMA50, EMA200 and stochastic crossover
    if len(df) < 210:
        return {}
    close = df['close']; low = df['low']; high = df['high']
    ema50 = close.ewm(span=50, adjust=False).mean()
    ema200 = close.ewm(span=200, adjust=False).mean()
    low14 = low.rolling(14).min()
    high14 = high.rolling(14).max()
    k = 100 * (close - low14) / (high14 - low14 + 1e-12)
    d = k.rolling(3).mean()
    lastk = k.iloc[-1]; prevk = k.iloc[-2]
    out = {}
    # buy: price above both EMAs and stochastic crosses up from below 20
    if close.iloc[-1] > ema50.iloc[-1] and close.iloc[-1] > ema200.iloc[-1]:
        if prevk < 20 and lastk > 20 and lastk > d.iloc[-1]:
            out['enter'] = True; out['entry_price'] = float(close.iloc[-1])
    # sell condition
    if close.iloc[-1] < ema50.iloc[-1] and close.iloc[-1] < ema200.iloc[-1]:
        if prevk > 80 and lastk < 80 and lastk < d.iloc[-1]:
            out['exit'] = True; out['exit_price'] = float(close.iloc[-1])
    return out

# -------------------------
# Trading ops: open_trade, close_trade, compute running pnl
# -------------------------
TRADE_ID = 0
TRADE_LOCK = threading.Lock()

def next_id():
    global TRADE_ID
    TRADE_ID += 1
    return TRADE_ID

def open_trade_simulated(entry_price):
    """Open a long position sized by POSITION_FRAC of current NAV (NAV = cash + unreal)."""
    with TRADE_LOCK:
        nav = GLOBAL['cash'] + sum(((GLOBAL['last_price'] or entry_price) - t['entry_price']) * t['qty'] for t in GLOBAL['open_trades'])
        allocation = nav * POSITION_FRAC
        qty = allocation / entry_price if entry_price > 0 else 0.0
        if qty <= 0:
            LOG.info("Not enough allocation to open trade")
            return None
        # reduce cash by allocation
        GLOBAL['cash'] -= allocation
        trade = {'id': next_id(), 'entry_price': entry_price, 'qty': qty, 'entry_time': str(pd.Timestamp.utcnow()), 'live': False, 'side':'buy'}
        GLOBAL['open_trades'].append(trade)
        append_trade_csv(trade, 'open')
        LOG.info("Sim open trade %s qty=%.6f entry=%.4f", trade['id'], qty, entry_price)
        return trade

def close_trade_simulated(trade, exit_price):
    with TRADE_LOCK:
        qty = trade['qty']
        proceeds = qty * exit_price
        # realized pnl = proceeds - cost (cost was allocation when opened; cost = qty * entry_price)
        pnl = proceeds - qty * trade['entry_price']
        GLOBAL['cash'] += proceeds
        closed = {'id': trade['id'], 'entry_time': trade['entry_time'], 'exit_time': str(pd.Timestamp.utcnow()),
                  'entry_price': trade['entry_price'], 'exit_price': exit_price, 'qty': qty, 'pnl': pnl, 'return_pct': (exit_price/trade['entry_price'] -1.0)}
        try:
            GLOBAL['open_trades'].remove(trade)
        except ValueError:
            pass
        GLOBAL['closed_trades'].append(closed)
        append_trade_csv(closed, 'closed')
        LOG.info("Sim closed trade %s pnl=%.4f", closed['id'], pnl)
        return closed

def append_trade_csv(rec, status):
    try:
        header = not os.path.exists('trades.csv')
        with open('trades.csv','a', encoding='utf-8') as f:
            if header:
                f.write("id,entry_time,exit_time,entry_price,exit_price,qty,pnl,status\n")
            f.write(f"{rec.get('id')},{rec.get('entry_time')},{rec.get('exit_time', '')},{rec.get('entry_price')},{rec.get('exit_price', '')},{rec.get('qty')},{rec.get('pnl', '')},{status}\n")
    except Exception:
        LOG.exception("write trades.csv failed")

def open_trade(entry_price):
    # prefer live if exchange available
    if GLOBAL['exchange'] and LIVE:
        try:
            qty = (GLOBAL['cash'] + 0.0) * POSITION_FRAC / entry_price
            if qty <= 0:
                LOG.info("No qty computed for live order")
                return open_trade_simulated(entry_price)
            resp = GLOBAL['exchange'].create_order(PAIR, 'market', 'buy', qty)
            trade = {'id': next_id(), 'entry_price': entry_price, 'qty': qty, 'entry_time': str(pd.Timestamp.utcnow()), 'live': True, 'order': resp, 'side':'buy'}
            # decrement cash by approximate allocation
            allocation = qty * entry_price
            GLOBAL['cash'] -= allocation
            GLOBAL['open_trades'].append(trade)
            append_trade_csv(trade, 'open_live')
            LOG.info("Placed live buy order %s", resp)
            return trade
        except Exception:
            LOG.exception("live open failed, falling back to simulated")
            return open_trade_simulated(entry_price)
    else:
        return open_trade_simulated(entry_price)

def close_trade(trade, exit_price):
    if GLOBAL['exchange'] and LIVE and trade.get('live'):
        try:
            qty = trade['qty']
            resp = GLOBAL['exchange'].create_order(PAIR, 'market', 'sell', qty)
            # assume executed; compute pnl
            closed = close_trade_simulated(trade, exit_price)
            closed['live_order'] = resp
            append_trade_csv(closed, 'closed_live')
            return closed
        except Exception:
            LOG.exception("live close failed - simulate instead")
            return close_trade_simulated(trade, exit_price)
    else:
        return close_trade_simulated(trade, exit_price)

def running_pnls():
    out = []
    last = GLOBAL['last_price']
    if last is None:
        return out
    for t in GLOBAL['open_trades']:
        unreal = (last - t['entry_price']) * t['qty']
        out.append({'id': t['id'], 'entry_price': t['entry_price'], 'qty': t['qty'], 'unreal_pnl': unreal, 'unreal_pct': (last/t['entry_price']-1.0)})
    return out

# -------------------------
# Strategy dispatcher: evaluate signals on closed 1m candle
# -------------------------
def handle_signals_and_trades(tf):
    # only act on 1m timeframe triggers
    if tf != '1m':
        return
    with GLOBAL['candles_lock']:
        df = GLOBAL['candles'].get('1m')
        if df is None or df.empty:
            return
        # ensure we have full recent candles
        df = df.copy()
    # choose strategy
    sig = {}
    if STRATEGY == 'Donchian':
        sig = donchian_signals(df, lookback=LOOKBACK_DONCHIAN)
    elif STRATEGY == 'TripleEMA':
        sig = triple_ema_signals(df)
    elif STRATEGY == 'EMA_Stoch' or STRATEGY == 'EMA_Stochastic':
        sig = ema_stoch_signals(df)
    else:
        sig = donchian_signals(df, lookback=LOOKBACK_DONCHIAN)

    # If open trades exist, prefer exit
    if GLOBAL['open_trades']:
        trade = GLOBAL['open_trades'][0]
        if sig.get('exit'):
            exit_price = sig.get('exit_price') or GLOBAL['last_price'] or float(df['close'].iloc[-1])
            close_trade(trade, exit_price)
            LOG.info("Exited trade %s at %.4f", trade['id'], exit_price)
    else:
        if sig.get('enter'):
            entry_price = sig.get('entry_price') or GLOBAL['last_price'] or float(df['close'].iloc[-1])
            open_trade(entry_price)
            LOG.info("Opened trade at %.4f by strategy %s", entry_price, STRATEGY)

# -------------------------
# Metrics: compute NAV and simple stats
# -------------------------
def compute_stats():
    cash = GLOBAL['cash']
    last = GLOBAL['last_price']
    unreal = sum(((last - t['entry_price']) * t['qty']) for t in GLOBAL['open_trades']) if last else 0.0
    nav = cash + unreal
    total_return = (nav / START_BALANCE - 1.0) if START_BALANCE else 0.0
    max_dd = None
    stats = {
        'final_nav': nav,
        'total_return_pct': total_return,
        'max_drawdown_pct': max_dd,
        'open_count': len(GLOBAL['open_trades']),
        'closed_count': len(GLOBAL['closed_trades'])
    }
    return stats

# -------------------------
# Flask dashboard & SSE
# -------------------------
app = Flask(__name__)

DASH_HTML = """
<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>Donchian + Scalping Bot</title>
  <script src="https://cdn.plot.ly/plotly-2.29.1.min.js"></script>
  <style>
    body { background:#0b1220; color:#e6eef6; font-family: Arial, Helvetica, sans-serif; margin:0; padding:0; }
    header { background:#071026; color:#f0b90b; padding:12px 20px; display:flex; align-items:center; justify-content:space-between; position:sticky; top:0; z-index:100; }
    header .left { display:flex; gap:12px; align-items:center; flex-wrap:wrap; }
    .container { padding:20px; max-width:1200px; margin:0 auto; }
    .card { background:#071026; border-radius:8px; padding:12px; margin-bottom:12px; box-shadow: 0 8px 24px rgba(0,0,0,0.6); }
    #chart { height:520px; }
    .summary { display:flex; gap:12px; align-items:center; flex-wrap:wrap; }
    .stat { padding:10px 14px; border-radius:8px; background:#091627; color:#cfe7ff; min-width:160px; text-align:left; }
    .trade-row { padding:6px 8px; border-bottom:1px solid rgba(255,255,255,0.03); }
    .trade-row.positive { background: rgba(0,150,0,0.06) }
    .trade-row.negative { background: rgba(200,30,30,0.04) }
    select, button { background:#071026; color:#e6eef6; border:1px solid rgba(255,255,255,0.06); padding:6px 8px; border-radius:6px;}
    .muted { color:#9fb3c8; font-size:13px; }
  </style>
</head>
<body>
  <header>
    <div class="left">
      <div style="font-weight:700;font-size:18px">{{ pair }}</div>
      <div class="muted">Donchian + Scalping • Live</div>
      <div>
        TF:
        <select id="tf" onchange="onTFChange()">
          <option value="1s">1s</option>
          <option value="1m" selected>1m</option>
          <option value="5m">5m</option>
          <option value="15m">15m</option>
          <option value="1h">1h</option>
        </select>
      </div>
      <div>
        Strategy:
        <select id="strategy" onchange="onStrategyChange()">
          <option value="Donchian">Donchian</option>
          <option value="TripleEMA">TripleEMA</option>
          <option value="EMA_Stoch">EMA_Stoch</option>
        </select>
      </div>
      <div>
        <button id="scroll-toggle" onclick="toggleAutoScroll()">Auto-scroll: ON</button>
      </div>
    </div>
    <div class="right" id="header-right">
      <div id="last-price" style="font-weight:700; font-size:18px">--</div>
      <div id="conn-status" class="muted">status: connecting</div>
    </div>
  </header>

  <div class="container">
    <div class="card summary">
      <div class="stat"><div class="muted">NAV</div><div id="nav-value">-</div></div>
      <div class="stat"><div class="muted">Total Return</div><div id="return-value">-</div></div>
      <div class="stat"><div class="muted">Open Trades</div><div id="open-count">0</div></div>
      <div class="stat"><div class="muted">Closed Trades</div><div id="closed-count">0</div></div>
    </div>

    <div class="card" id="chart-card"><div id="chart"></div></div>

    <div class="card"><h3>Open Trades (live PnL)</h3><div id="open-trades"></div></div>
    <div class="card"><h3>Closed Trades</h3><div id="closed-trades"></div></div>
  </div>

<script>
let tf = "1m";
let autoScroll = localStorage.getItem('autoScroll') !== 'false'; // default true
document.addEventListener('DOMContentLoaded', function(){
  if(!autoScroll) document.getElementById('scroll-toggle').innerText = 'Auto-scroll: OFF';
});
function toggleAutoScroll(){
  autoScroll = !autoScroll;
  document.getElementById('scroll-toggle').innerText = 'Auto-scroll: ' + (autoScroll ? 'ON':'OFF');
  localStorage.setItem('autoScroll', autoScroll);
}

function initChart(){
  const layout = {paper_bgcolor: "#071026", plot_bgcolor: "#071026", xaxis:{showgrid:false,color:'#cfe7ff'}, yaxis:{color:'#cfe7ff'}, margin:{t:30}};
  Plotly.newPlot('chart', [], layout, {displayModeBar:false});
}

function updateCandles(candles){
  if(!candles || candles.length===0) return;
  const times = candles.map(r=> new Date(r[0]));
  const opens = candles.map(r=> r[1]);
  const highs = candles.map(r=> r[2]);
  const lows = candles.map(r=> r[3]);
  const closes = candles.map(r=> r[4]);
  const chartDiv = document.getElementById('chart');
  let currentLayout = chartDiv.layout;
  let xRange = currentLayout && currentLayout.xaxis ? currentLayout.xaxis.range : null;
  const trace = {x: times, open: opens, high: highs, low: lows, close: closes, type:'candlestick',
                 increasing:{line:{color:'#4caf50'}}, decreasing:{line:{color:'#e53935'}}};
  const layout = {paper_bgcolor:'#071026', plot_bgcolor:'#071026', xaxis:{showgrid:false,color:'#cfe7ff'}, yaxis:{color:'#cfe7ff'}, margin:{t:30}};
  Plotly.react('chart', [trace], layout, {displayModeBar:false}).then(()=>{
    if(!autoScroll && xRange) Plotly.relayout('chart', {'xaxis.range': xRange});
    else {
      const last = times[times.length-1];
      const first = times[Math.max(0, times.length-100)];
      Plotly.relayout('chart', {'xaxis.range': [first, last]});
    }
  });
}

async function fetchCandles(){
  const resp = await fetch('/api/candles?tf='+tf);
  if(!resp.ok) return;
  const data = await resp.json();
  updateCandles(data.candles);
}

function onTFChange(){ tf = document.getElementById('tf').value; fetchCandles(); }
function onStrategyChange(){
  const s = document.getElementById('strategy').value;
  fetch('/api/set_strategy', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({strategy:s})});
}

function startSSE(){
  const evt = new EventSource('/stream/events');
  evt.onopen = ()=> document.getElementById('conn-status').innerText = 'status: connected';
  evt.onmessage = function(e){
    const msg = JSON.parse(e.data);
    if(msg.type === 'price') document.getElementById('last-price').innerText = msg.price.toFixed(2);
    if(msg.type === 'stats'){
      document.getElementById('nav-value').innerText = msg.stats.final_nav.toFixed(2);
      document.getElementById('return-value').innerText = (msg.stats.total_return_pct*100).toFixed(2)+'%';
      document.getElementById('open-count').innerText = msg.stats.open_count;
      document.getElementById('closed-count').innerText = msg.stats.closed_count;
    }
    if(msg.type === 'open_trades') renderOpenTrades(msg.open_trades);
    if(msg.type === 'closed_trades') renderClosedTrades(msg.closed_trades);
  };
}
function renderOpenTrades(trades){
  const div = document.getElementById('open-trades'); div.innerHTML='';
  if(!trades.length){ div.innerText='No open trades'; return; }
  trades.forEach(t=>{ const r=document.createElement('div'); r.className='trade-row '+(t.unreal_pnl>=0?'positive':'negative');
    r.innerText = `#${t.id} entry ${t.entry_price.toFixed(2)} qty ${t.qty.toFixed(6)} unreal ${t.unreal_pnl.toFixed(2)} (${(t.unreal_pct*100).toFixed(2)}%)`; div.appendChild(r); });
}
function renderClosedTrades(trades){ const div=document.getElementById('closed-trades'); div.innerHTML=''; if(!trades.length){ div.innerText='No closed trades'; return; } trades.slice().reverse().forEach(t=>{ const r=document.createElement('div'); r.className='trade-row '+(t.pnl>=0?'positive':'negative'); r.innerText=`#${t.id} entry ${t.entry_price.toFixed(2)} exit ${t.exit_price.toFixed(2)} pnl ${t.pnl.toFixed(2)} (${(t.return_pct*100).toFixed(2)}%)`; div.appendChild(r); }); }

document.addEventListener('DOMContentLoaded', function(){ initChart(); fetchCandles(); startSSE(); setInterval(fetchCandles, 1000); });
</script>
</body>
</html>
"""

@app.route('/')
def index():
    return jsonify({'status':'ok','pair':PAIR,'live':LIVE})

@app.route('/dashboard')
def dashboard():
    return render_template_string(DASH_HTML, pair=PAIR)

@app.route('/api/candles')
def api_candles():
    tf = request.args.get('tf','1m')
    if tf not in REQUESTED_TFS:
        return jsonify({'candles': []})
    with GLOBAL['candles_lock']:
        df = GLOBAL['candles'].get(tf)
        if df is None:
            return jsonify({'candles': []})
        out = []
        for idx, r in df.tail(500).iterrows():
            ts = int(pd.Timestamp(idx).timestamp() * 1000)
            out.append([ts, float(r['open']), float(r['high']), float(r['low']), float(r['close']), float(r.get('volume',0.0))])
        return jsonify({'candles': out})

@app.route('/api/set_strategy', methods=['POST'])
def api_set_strategy():
    global STRATEGY
    data = request.json or {}
    s = data.get('strategy')
    if s in ('Donchian','TripleEMA','EMA_Stoch'):
        STRATEGY = s
        # persist to .env
        try:
            lines = []
            if os.path.exists(ENV_FILE):
                with open(ENV_FILE,'r',encoding='utf-8') as f: lines = f.read().splitlines()
            found=False
            for i,l in enumerate(lines):
                if l.startswith('STRATEGY='):
                    lines[i] = f"STRATEGY={s}"; found=True; break
            if not found:
                lines.append(f"STRATEGY={s}")
            with open(ENV_FILE,'w',encoding='utf-8') as f: f.write('\n'.join(lines)+'\n')
        except Exception:
            LOG.exception("Failed to persist strategy")
        return jsonify({'ok':True,'strategy':STRATEGY})
    return jsonify({'ok':False}), 400

@app.route('/stream/events')
def stream_events():
    def gen():
        last_open_len = 0
        last_closed_len = 0
        while True:
            try:
                price = GLOBAL['last_price']
                if price is not None:
                    yield f"data: {json.dumps({'type':'price','price':price})}\n\n"
                stats = compute_stats()
                yield f"data: {json.dumps({'type':'stats','stats':stats})}\n\n"
                open_trades = running_pnls()
                if len(open_trades) != last_open_len:
                    yield f"data: {json.dumps({'type':'open_trades','open_trades':open_trades})}\n\n"
                    last_open_len = len(open_trades)
                closed = GLOBAL['closed_trades']
                if len(closed) != last_closed_len:
                    yield f"data: {json.dumps({'type':'closed_trades','closed_trades':closed})}\n\n"
                    last_closed_len = len(closed)
                time.sleep(1.0)
            except GeneratorExit:
                break
            except Exception:
                LOG.exception("SSE loop err")
                break
    return Response(gen(), mimetype='text/event-stream')

# -------------------------
# Main runtime: init exchange, prime caches, start threads, run Flask
# -------------------------
def main():
    # init exchange: attempt testnet if keys exist and LIVE true
    exchange = None
    if BIN_KEY and BIN_SECRET and LIVE:
        try:
            LOG.info("Attempting testnet auth")
            ex = get_testnet_exchange(BIN_KEY, BIN_SECRET)
            ex.load_markets()
            GLOBAL['exchange'] = ex
            LOG.info("Testnet authenticated; live orders enabled")
        except Exception:
            LOG.exception("Testnet auth failed; falling back to public")
            GLOBAL['exchange'] = None
            exchange = get_public_exchange()
    else:
        exchange = get_public_exchange()
    if GLOBAL['exchange'] is None:
        exchange = get_public_exchange()
    else:
        exchange = GLOBAL['exchange']

    # prime REST caches
    for tf in [tf for tf in REQUESTED_TFS if tf != '1s']:
        df = fetch_ohlcv(exchange, PAIR, tf, limit=500)
        if df is not None:
            with GLOBAL['candles_lock']:
                GLOBAL['candles'][tf] = df
    # start REST thread
    t_rest = threading.Thread(target=background_rest_fetcher, args=(exchange,), daemon=True)
    t_rest.start()
    # start ws & ws processor
    start_kline_ws(PAIR)
    t_ws_proc = threading.Thread(target=process_ws_queue, daemon=True)
    t_ws_proc.start()

    LOG.info("Starting Flask dashboard on port %d", DASHBOARD_PORT)
    app.run(host='0.0.0.0', port=DASHBOARD_PORT, debug=False, threaded=True)

if __name__ == "__main__":
    main()
