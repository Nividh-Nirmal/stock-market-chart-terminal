import os
import time
import json
import threading
import datetime
import random
import requests
import yfinance as yf
import pandas as pd
from websocket import WebSocketApp

# Global cache to keep track of the last known price for tickers (used to initialize simulation)
_price_cache = {}

# Timeframe mapping for yfinance
TIMEFRAME_MAP_YF = {
    '1m': '1m',
    '5m': '5m',
    '15m': '15m',
    '1h': '1h',
    '4h': '1h',
    '1d': '1d'
}

def get_yfinance_period(timeframe):
    """Return appropriate historical period based on timeframe to optimize download size."""
    if timeframe == '1m':
        return '5d'  # yfinance limit for 1m is 7d
    elif timeframe in ('5m', '15m'):
        return '1mo'
    elif timeframe in ('1h', '4h'):
        return '3mo'
    else:  # '1d'
        return '1y'

def is_indian_market_open():
    """Check if the Indian Stock market (NSE/BSE) is currently open.
    Indian Standard Time (IST) is UTC + 5:30.
    Market Hours: Mon-Fri, 9:15 AM to 3:30 PM IST.
    """
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    ist_offset = datetime.timedelta(hours=5, minutes=30)
    now_ist = now_utc + ist_offset
    
    # 0 = Monday, 6 = Sunday
    if now_ist.weekday() >= 5:
        return False
        
    market_start = now_ist.replace(hour=9, minute=15, second=0, microsecond=0)
    market_end = now_ist.replace(hour=15, minute=30, second=0, microsecond=0)
    
    return market_start <= now_ist <= market_end

# -------------------------------------------------------------------------
# HISTORICAL DATA FETCHERS
# -------------------------------------------------------------------------

def fetch_hyperliquid_history(symbol, timeframe, limit=1000):
    """Fetch candle snapshot from Hyperliquid REST API.
    Returns list of dicts with: time (unix sec), open, high, low, close, volume.
    """
    interval_seconds = {
        '1m': 60,
        '5m': 300,
        '15m': 900,
        '1h': 3600,
        '1d': 86400
    }.get(timeframe, 60)
    
    end_time_ms = int(time.time() * 1000)
    start_time_ms = end_time_ms - (limit * interval_seconds * 1000)
    
    url = "https://api.hyperliquid.xyz/info"
    payload = {
        "type": "candleSnapshot",
        "req": {
            "coin": symbol.upper(),
            "interval": timeframe,
            "startTime": start_time_ms,
            "endTime": end_time_ms
        }
    }
    
    response = requests.post(url, json=payload, timeout=10)
    if response.status_code != 200:
        raise Exception(f"Hyperliquid API error: {response.text}")
        
    data = response.json()
    if not data or not isinstance(data, list):
        return []
        
    candles = []
    for c in data:
        candles.append({
            "time": int(c['t'] // 1000),
            "open": float(c['o']),
            "high": float(c['h']),
            "low": float(c['l']),
            "close": float(c['c']),
            "volume": float(c['v'])
        })
    # Sort chronological
    candles.sort(key=lambda x: x['time'])
    
    # Cache the latest price
    if candles:
        _price_cache[( 'hyperliquid', symbol.upper() )] = candles[-1]['close']
        
    return candles

def fetch_yfinance_history(symbol, timeframe):
    """Fetch historical stock data from yfinance.
    Returns list of dicts with: time (unix sec), open, high, low, close, volume.
    """
    yf_interval = TIMEFRAME_MAP_YF.get(timeframe, '1m')
    yf_period = get_yfinance_period(timeframe)
    
    ticker = yf.Ticker(symbol)
    df = ticker.history(period=yf_period, interval=yf_interval)
    
    if df.empty:
        # Retry with uppercase in case user typed lowercase
        df = yf.Ticker(symbol.upper()).history(period=yf_period, interval=yf_interval)
        if df.empty:
            raise ValueError(f"No data returned for symbol: {symbol}")
            
    candles = []
    for index, row in df.iterrows():
        # Handle timezone-aware index
        if isinstance(index, pd.Timestamp):
            t_seconds = int(index.timestamp())
        else:
            t_seconds = int(time.mktime(index.timetuple()))
            
        # yfinance can sometimes have NaNs
        if pd.isna(row['Open']) or pd.isna(row['Close']):
            continue
            
        candles.append({
            "time": t_seconds,
            "open": float(row['Open']),
            "high": float(row['High']),
            "low": float(row['Low']),
            "close": float(row['Close']),
            "volume": float(row['Volume'])
        })
        
    candles.sort(key=lambda x: x['time'])
    
    # Cache the latest price
    if candles:
        _price_cache[( 'yfinance', symbol.upper() )] = candles[-1]['close']
        
    return candles

def get_historical_candles(source, symbol, timeframe):
    """Unified entrypoint for fetching history.
    This makes it super pluggable: to add another broker, check source and call its fetcher.
    """
    src_lower = source.lower()
    sym_upper = symbol.upper()
    
    if src_lower == 'hyperliquid':
        return fetch_hyperliquid_history(sym_upper, timeframe)
    elif src_lower == 'yfinance':
        return fetch_yfinance_history(sym_upper, timeframe)
    else:
        raise ValueError(f"Unknown data source: {source}")


# -------------------------------------------------------------------------
# LIVE SUBSCRIPTION MANAGER (MULTIPLEXER)
# -------------------------------------------------------------------------

class SubscriptionManager:
    """Manages active subscriptions and broadcasts updates to clients.
    Acts as the bridge between raw feeds (WS, Polling, Simulation) and Flask clients.
    """
    def __init__(self):
        self.subscriptions = {}  # Format: { (source, symbol, timeframe): set(callback_fns) }
        self.lock = threading.Lock()
        
        # Hyperliquid WebSocket state
        self.hl_ws = None
        self.hl_thread = None
        self.hl_connected = False
        
        # yfinance polling thread state
        self.yf_thread = None
        self.yf_running = False
        self.yf_last_prices = {}  # Cache last prices to avoid sudden jumps
        self.yf_last_poll_time = 0
        
        # Start backend processes
        self.start_yf_polling()
        self.start_hl_ws()

    # --- Client Subscription API ---
    def subscribe(self, source, symbol, timeframe, callback):
        source = source.lower()
        symbol = symbol.upper()
        key = (source, symbol, timeframe)
        
        print(f"[SubManager] Client subscribing to {source}:{symbol} ({timeframe})")
        with self.lock:
            if key not in self.subscriptions:
                self.subscriptions[key] = set()
            self.subscriptions[key].add(callback)
            
        # If Hyperliquid, trigger subscriptions update to external WebSocket if already open
        if source == 'hyperliquid' and self.hl_connected:
            self._send_hl_subscription(symbol, timeframe, subscribe=True)

    def unsubscribe(self, source, symbol, timeframe, callback):
        source = source.lower()
        symbol = symbol.upper()
        key = (source, symbol, timeframe)
        
        print(f"[SubManager] Client unsubscribing from {source}:{symbol} ({timeframe})")
        with self.lock:
            if key in self.subscriptions:
                self.subscriptions[key].discard(callback)
                if not self.subscriptions[key]:
                    # Nobody subscribed anymore
                    del self.subscriptions[key]
                    
                    # Unsubscribe from Hyperliquid WS
                    if source == 'hyperliquid' and self.hl_connected:
                        self._send_hl_subscription(symbol, timeframe, subscribe=False)

    def unsubscribe_all(self, callback):
        """Clean up all subscriptions for a disconnected websocket client."""
        with self.lock:
            keys_to_remove = []
            for key, callbacks in list(self.subscriptions.items()):
                callbacks.discard(callback)
                if not callbacks:
                    keys_to_remove.append(key)
                    
            for key in keys_to_remove:
                del self.subscriptions[key]
                source, symbol, timeframe = key
                if source == 'hyperliquid' and self.hl_connected:
                    self._send_hl_subscription(symbol, timeframe, subscribe=False)

    def _broadcast(self, source, symbol, timeframe, tick_data):
        """Send updates to all callbacks registered for this channel."""
        key = (source, symbol, timeframe)
        with self.lock:
            callbacks = list(self.subscriptions.get(key, []))
            
        for cb in callbacks:
            try:
                cb(tick_data)
            except Exception as e:
                print(f"[SubManager] Error in broadcast callback: {e}")

    # --- Hyperliquid WebSocket client ---
    def start_hl_ws(self):
        if self.hl_thread and self.hl_thread.is_alive():
            return
            
        self.hl_thread = threading.Thread(target=self._run_hl_ws_loop, daemon=True)
        self.hl_thread.start()

    def _run_hl_ws_loop(self):
        while True:
            try:
                print("[SubManager] Connecting to Hyperliquid WS...")
                self.hl_ws = WebSocketApp(
                    "wss://api.hyperliquid.xyz/ws",
                    on_open=self._on_hl_open,
                    on_message=self._on_hl_message,
                    on_error=self._on_hl_error,
                    on_close=self._on_hl_close
                )
                self.hl_ws.run_forever()
            except Exception as e:
                print(f"[SubManager] Hyperliquid WS Loop Exception: {e}")
            time.sleep(5)  # Reconnect delay

    def _on_hl_open(self, ws):
        print("[SubManager] Hyperliquid WS Connected.")
        self.hl_connected = True
        
        # Resubscribe to all active Hyperliquid symbols
        with self.lock:
            hl_keys = [key for key in self.subscriptions.keys() if key[0] == 'hyperliquid']
            
        for key in hl_keys:
            _, symbol, timeframe = key
            self._send_hl_subscription(symbol, timeframe, subscribe=True)

    def _on_hl_message(self, ws, message_str):
        try:
            msg = json.loads(message_str)
            if msg.get('channel') == 'candle':
                data = msg.get('data', {})
                symbol = data.get('s', '').upper()
                timeframe = data.get('i')
                
                # Standardize values
                tick = {
                    "source": "hyperliquid",
                    "symbol": symbol,
                    "timeframe": timeframe,
                    "time": int(data['t'] // 1000),
                    "open": float(data['o']),
                    "high": float(data['h']),
                    "low": float(data['l']),
                    "close": float(data['c']),
                    "volume": float(data['v'])
                }
                
                # Cache last price
                _price_cache[('hyperliquid', symbol)] = tick['close']
                self._broadcast('hyperliquid', symbol, timeframe, tick)
        except Exception as e:
            print(f"[SubManager] Error parsing Hyperliquid message: {e}")

    def _on_hl_error(self, ws, error):
        print(f"[SubManager] Hyperliquid WS Error: {error}")

    def _on_hl_close(self, ws, close_status_code, close_msg):
        print(f"[SubManager] Hyperliquid WS Closed ({close_status_code}): {close_msg}")
        self.hl_connected = False

    def _send_hl_subscription(self, symbol, timeframe, subscribe=True):
        if not self.hl_ws or not self.hl_connected:
            return
            
        action = "subscribe" if subscribe else "unsubscribe"
        payload = {
            "method": action,
            "subscription": {
                "type": "candle",
                "coin": symbol,
                "interval": timeframe
            }
        }
        try:
            self.hl_ws.send(json.dumps(payload))
            print(f"[SubManager] Sent Hyperliquid {action} for {symbol}:{timeframe}")
        except Exception as e:
            print(f"[SubManager] Error sending Hyperliquid subscription: {e}")

    # --- yfinance polling & Simulation ---
    def start_yf_polling(self):
        if self.yf_thread and self.yf_thread.is_alive():
            return
            
        self.yf_running = True
        self.yf_thread = threading.Thread(target=self._run_yf_loop, daemon=True)
        self.yf_thread.start()

    def _run_yf_loop(self):
        print("[SubManager] Starting yfinance polling/simulation loop...")
        
        # Track simulated bar structures per subscription
        # Format: { (symbol, timeframe): { "time": last_bar_time, "open": o, "high": h, "low": l, "close": c, "volume": v } }
        simulated_candles = {}
        
        while self.yf_running:
            start_tick_time = time.time()
            
            # 1. Gather active yfinance subscriptions
            with self.lock:
                yf_subs = [key for key in self.subscriptions.keys() if key[0] == 'yfinance']
                
            if yf_subs:
                is_open = is_indian_market_open()
                current_time = time.time()
                
                # Poll real yfinance values every 15 seconds when market is open
                poll_real = is_open and (current_time - self.yf_last_poll_time >= 15.0)
                
                if poll_real:
                    self.yf_last_poll_time = current_time
                    # Fetch real prices in background or quickly
                    for key in yf_subs:
                        _, symbol, timeframe = key
                        try:
                            # Fetch last day of 1m data to get latest real tick
                            # To minimize calls, yfinance has some latency, but history is reliable
                            ticker = yf.Ticker(symbol)
                            df = ticker.history(period="1d", interval="1m")
                            if not df.empty:
                                real_price = float(df['Close'].iloc[-1])
                                self.yf_last_prices[symbol] = real_price
                                _price_cache[('yfinance', symbol)] = real_price
                        except Exception as e:
                            print(f"[SubManager] Error polling yfinance for {symbol}: {e}")
                
                # Process updates/simulations for each active subscription
                for key in yf_subs:
                    _, symbol, timeframe = key
                    
                    # Determine current base price
                    base_price = self.yf_last_prices.get(symbol)
                    if base_price is None:
                        # Fallback to general cache
                        base_price = _price_cache.get(('yfinance', symbol))
                    if base_price is None:
                        # Default fallback if no history loaded yet
                        base_price = 1000.0
                        
                    # Generate simulated fluctuations (simulating live ticks)
                    # When market is closed, we simulate larger or standard moves.
                    # When open, we wiggle slightly around the fetched yfinance price.
                    change_percent = random.normalvariate(0, 0.0003)  # standard deviation of 0.03%
                    new_price = base_price * (1.0 + change_percent)
                    
                    # Round appropriately based on price scale
                    if new_price > 1000:
                        new_price = round(new_price, 2)
                    elif new_price > 10:
                        new_price = round(new_price, 3)
                    else:
                        new_price = round(new_price, 4)
                        
                    # Cache this simulated price for next loop iteration
                    self.yf_last_prices[symbol] = new_price
                    _price_cache[('yfinance', symbol)] = new_price
                    
                    # 2. Build or update candle bar
                    # Lightweight charts needs candle start time based on timeframe
                    interval_sec = {
                        '1m': 60,
                        '5m': 300,
                        '15m': 900,
                        '1h': 3600,
                        '4h': 14400,
                        '1d': 86400
                    }.get(timeframe, 60)
                    
                    # Align current time to the beginning of the interval
                    now_sec = int(time.time())
                    bar_time = (now_sec // interval_sec) * interval_sec
                    
                    sim_key = (symbol, timeframe)
                    if sim_key not in simulated_candles or simulated_candles[sim_key]['time'] < bar_time:
                        # Create a new bar
                        prev_close = simulated_candles[sim_key]['close'] if sim_key in simulated_candles else base_price
                        simulated_candles[sim_key] = {
                            "time": bar_time,
                            "open": prev_close,
                            "high": max(prev_close, new_price),
                            "low": min(prev_close, new_price),
                            "close": new_price,
                            "volume": float(random.randint(100, 2000))
                        }
                    else:
                        # Update existing bar
                        bar = simulated_candles[sim_key]
                        bar['high'] = max(bar['high'], new_price)
                        bar['low'] = min(bar['low'], new_price)
                        bar['close'] = new_price
                        bar['volume'] += float(random.randint(10, 200))
                        
                    tick = {
                        "source": "yfinance",
                        "symbol": symbol,
                        "timeframe": timeframe,
                        **simulated_candles[sim_key]
                    }
                    
                    self._broadcast('yfinance', symbol, timeframe, tick)
                    
            # Target 1.5 seconds per loop cycle (subtracted execution time)
            elapsed = time.time() - start_tick_time
            sleep_time = max(0.1, 1.5 - elapsed)
            time.sleep(sleep_time)


# Global instance of subscription manager
subscription_manager = SubscriptionManager()
