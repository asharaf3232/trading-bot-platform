# -*- coding: utf-8 -*-
# =======================================================================================
# --- 🧠 Trading Engine V6.3 (Live Chart Stream) 🧠 ---
# =======================================================================================
# This version adds a dedicated ChartStreamManager to handle live k-line data
# from Binance via a separate WebSocket, enabling a real-time charting experience.
# =======================================================================================
import os
import logging
import asyncio
import json
import time
import copy
from datetime import datetime
from zoneinfo import ZoneInfo
from collections import defaultdict
import aiosqlite
import httpx
import websockets
import pandas as pd
import pandas_ta as ta
import ccxt.async_support as ccxt
import feedparser

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
BINANCE_API_KEY = ""
BINANCE_API_SECRET = ""
DB_FILE = 'trading_bot_desktop.db'
SETTINGS_FILE = 'trading_bot_settings.json'
TIMEFRAME = '15m'
SCAN_INTERVAL_SECONDS = 900
EGYPT_TZ = ZoneInfo("Africa/Cairo")
DEFAULT_SETTINGS = {
    "real_trade_size_usdt": 15.0, "max_concurrent_trades": 5, "top_n_symbols_by_volume": 300,
    "worker_threads": 10, "atr_sl_multiplier": 2.5, "risk_reward_ratio": 2.0, "trailing_sl_enabled": True,
    "trailing_sl_activation_percent": 1.5, "trailing_sl_callback_percent": 1.0,
    "active_scanners": ["momentum_breakout", "breakout_squeeze_pro", "support_rebound", "sniper_pro"],
    "btc_trend_filter_enabled": True, "asset_blacklist": ["USDC", "DAI", "TUSD", "FDUSD", "USDT", "BNB", "BTC", "ETH"],
    "spread_filter": {"max_spread_percent": 0.5}, "trend_filters": {"ema_period": 200, "enabled": True},
    "volatility_filters": {"min_atr_percent": 0.8}, "volume_filter_multiplier": 2.0, "close_retries": 3,
}
SETTINGS_PRESETS = {
    "professional": copy.deepcopy(DEFAULT_SETTINGS),
    "strict": { **copy.deepcopy(DEFAULT_SETTINGS), "max_concurrent_trades": 3, "risk_reward_ratio": 2.5, "top_n_symbols_by_volume": 150, "volatility_filters": {"min_atr_percent": 1.0}, "volume_filter_multiplier": 2.5, },
    "lenient": { **copy.deepcopy(DEFAULT_SETTINGS), "max_concurrent_trades": 8, "risk_reward_ratio": 1.8, "top_n_symbols_by_volume": 400, "spread_filter": {"max_spread_percent": 0.7}, "volatility_filters": {"min_atr_percent": 0.6}, },
    "very_lenient": { **copy.deepcopy(DEFAULT_SETTINGS), "max_concurrent_trades": 12, "risk_reward_ratio": 1.6, "top_n_symbols_by_volume": 500, "trend_filters": {"enabled": False}, "volatility_filters": {"min_atr_percent": 0.4}, "spread_filter": {"max_spread_percent": 1.0}, "volume_filter_multiplier": 1.5, },
    "bold_heart": { **copy.deepcopy(DEFAULT_SETTINGS), "max_concurrent_trades": 15, "risk_reward_ratio": 1.5, "top_n_symbols_by_volume": 600, "btc_trend_filter_enabled": False, "trend_filters": {"enabled": False}, "volatility_filters": {"min_atr_percent": 0.2}, "spread_filter": {"max_spread_percent": 1.5}, "volume_filter_multiplier": 1.0, }
}
STRATEGY_NAMES_AR = { "momentum_breakout": "زخم اختراقي", "breakout_squeeze_pro": "اختراق انضغاطي", "support_rebound": "ارتداد الدعم", "sniper_pro": "القناص المحترف" }

# --- Helper Functions and Scanners (No Changes) ---
def find_col(df_columns, prefix):
    try: return next(col for col in df_columns if col.startswith(prefix))
    except StopIteration: return None
# ... (All strategy analysis functions remain the same) ...
def analyze_momentum_breakout(df):
    try:
        df.ta.vwap(append=True); df.ta.bbands(length=20, append=True); df.ta.macd(append=True); df.ta.rsi(append=True)
        last, prev = df.iloc[-2], df.iloc[-3]
        macd_col, macds_col, bbu_col, rsi_col = find_col(df.columns, "MACD_"), find_col(df.columns, "MACDs_"), find_col(df.columns, "BBU_"), find_col(df.columns, "RSI_")
        if not all([macd_col, macds_col, bbu_col, rsi_col]): return None
        if (prev[macd_col] <= prev[macds_col] and last[macd_col] > last[macds_col] and last['close'] > last[bbu_col] and last['close'] > last["VWAP_D"] and last[rsi_col] < 68): return {"reason": "momentum_breakout"}
    except Exception: return None
    return None
def analyze_breakout_squeeze_pro(df):
    try:
        df.ta.bbands(length=20, append=True); df.ta.kc(length=20, scalar=1.5, append=True); df.ta.obv(append=True)
        bbu_col, bbl_col, kcu_col, kcl_col = find_col(df.columns, "BBU_"), find_col(df.columns, "BBL_"), find_col(df.columns, "KCUe_"), find_col(df.columns, "KCLEe_")
        if not all([bbu_col, bbl_col, kcu_col, kcl_col]): return None
        last, prev = df.iloc[-2], df.iloc[-3]
        is_in_squeeze = prev[bbl_col] > prev[kcl_col] and prev[bbu_col] < prev[kcu_col]
        if is_in_squeeze and (last['close'] > last[bbu_col]) and (last['volume'] > df['volume'].rolling(20).mean().iloc[-2] * 1.5) and (df['OBV'].iloc[-2] > df['OBV'].iloc[-3]): return {"reason": "breakout_squeeze_pro"}
    except Exception: return None
    return None
async def analyze_support_rebound(df, exchange, symbol):
    try:
        ohlcv_1h = await exchange.fetch_ohlcv(symbol, '1h', limit=100)
        if len(ohlcv_1h) < 50: return None
        df_1h = pd.DataFrame(ohlcv_1h, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
        current_price, recent_lows = df_1h['close'].iloc[-1], df_1h['low'].rolling(window=10, center=True).min()
        supports = recent_lows[recent_lows.notna()]
        closest_support = max([s for s in supports if s < current_price], default=None)
        if not closest_support or ((current_price - closest_support) / closest_support * 100 > 1.0): return None
        last_candle_15m = df.iloc[-2]
        if last_candle_15m['close'] > last_candle_15m['open'] and last_candle_15m['volume'] > df['volume'].rolling(window=20).mean().iloc[-2] * 1.5: return {"reason": "support_rebound"}
    except Exception: return None
    return None
def analyze_sniper_pro(df):
    try:
        compression_candles = 24
        if len(df) < compression_candles + 2: return None
        compression_df = df.iloc[-compression_candles-1:-1]
        highest_high, lowest_low = compression_df['high'].max(), compression_df['low'].min()
        if lowest_low <= 0: return None
        volatility = (highest_high - lowest_low) / lowest_low * 100
        if volatility < 12.0 and df.iloc[-2]['close'] > highest_high and df.iloc[-2]['volume'] > compression_df['volume'].mean() * 2: return {"reason": "sniper_pro"}
    except Exception: return None
    return None
SCANNERS = {"momentum_breakout": analyze_momentum_breakout, "breakout_squeeze_pro": analyze_breakout_squeeze_pro, "support_rebound": analyze_support_rebound, "sniper_pro": analyze_sniper_pro}


class BotState:
    def __init__(self):
        self.settings = {}
        self.trading_enabled = False
        self.exchange = None
        self.all_markets = []
        self.last_markets_fetch = 0
        self.last_signal_time = defaultdict(float)

class TradingEngine:
    def __init__(self, command_queue, update_queue):
        self.command_queue = command_queue
        self.update_queue = update_queue
        self.bot_state = BotState()
        self.loop = None
        self.scan_lock = asyncio.Lock()
        self.trade_guardian = None
        self.user_data_stream = None
        self.chart_stream = None # <<< إضافة جديدة

    # ... (log_to_gui, update_gui, load/save_settings, init_database all remain the same) ...
    def log_to_gui(self, level, message): self.update_queue.put({'type': 'log', 'level': level, 'data': f"[{datetime.now(EGYPT_TZ).strftime('%H:%M:%S')}] {message}"})
    def update_gui(self, update_type, data): self.update_queue.put({'type': update_type, 'data': data})
    def load_settings(self):
        try:
            if os.path.exists(SETTINGS_FILE):
                with open(SETTINGS_FILE, 'r') as f: self.bot_state.settings = json.load(f)
            else: self.bot_state.settings = copy.deepcopy(DEFAULT_SETTINGS)
        except Exception: self.bot_state.settings = copy.deepcopy(DEFAULT_SETTINGS)
        for key, value in DEFAULT_SETTINGS.items(): self.bot_state.settings.setdefault(key, value)
        self.save_settings(); self.log_to_gui('info', "Settings loaded."); self.update_gui('settings_loaded', self.bot_state.settings)
    def save_settings(self):
        with open(SETTINGS_FILE, 'w') as f: json.dump(self.bot_state.settings, f, indent=4)
    async def init_database(self):
        try:
            async with aiosqlite.connect(DB_FILE) as conn:
                await conn.execute('''CREATE TABLE IF NOT EXISTS trades (id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp TEXT, symbol TEXT, entry_price REAL, take_profit REAL, stop_loss REAL, quantity REAL, status TEXT, reason TEXT, order_id TEXT, highest_price REAL DEFAULT 0, trailing_sl_active BOOLEAN DEFAULT 0, close_price REAL, pnl_usdt REAL)''')
                await conn.commit()
            self.log_to_gui('info', "Database initialized.")
        except Exception as e: self.log_to_gui('critical', f"Database initialization failed: {e}"); raise
    # ... (get_binance_markets, fetch_ohlcv_batch, worker_batch, perform_scan, etc. all remain the same) ...
    async def get_binance_markets(self):
        settings = self.bot_state.settings
        if time.time() - self.bot_state.last_markets_fetch > 300:
            try:
                self.log_to_gui('info', "Fetching and caching Binance markets...");
                all_tickers = await self.bot_state.exchange.fetch_tickers()
                if not all_tickers or len(all_tickers) == 0: self.log_to_gui('error', "CRITICAL: fetch_tickers() returned no data."); self.bot_state.all_markets = []; return []
                self.bot_state.all_markets = list(all_tickers.values())
                self.bot_state.last_markets_fetch = time.time(); self.log_to_gui('info', f"Successfully fetched {len(self.bot_state.all_markets)} market tickers.")
            except Exception as e: self.log_to_gui('error', f"Failed to fetch markets: {e}"); self.bot_state.all_markets = []; return []
        blacklist, min_volume = settings.get('asset_blacklist', []), 1000000 
        valid_markets = [t for t in self.bot_state.all_markets if t and 'symbol' in t and 'USDT' in t['symbol'] and t.get('quoteVolume', 0) > min_volume and t['symbol'].split('/')[0] not in blacklist and t.get('active', True)]
        valid_markets.sort(key=lambda m: m.get('quoteVolume', 0), reverse=True)
        return valid_markets[:settings['top_n_symbols_by_volume']]
    async def fetch_ohlcv_batch(self, symbols, timeframe, limit):
        tasks = [self.bot_state.exchange.fetch_ohlcv(s, timeframe, limit=limit) for s in symbols]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        return {symbols[i]: r for i, r in enumerate(results) if not isinstance(r, Exception) and r}
    async def worker_batch(self, queue, signals_list):
        settings, exchange = self.bot_state.settings, self.bot_state.exchange
        while not queue.empty():
            symbol = None
            try:
                market, ohlcv = await queue.get(); symbol = market['symbol']
                df = pd.DataFrame(ohlcv, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
                df['timestamp'] = pd.to_datetime(df['timestamp'], unit='ms'); df = df.set_index('timestamp').sort_index()
                if len(df) < 200: continue
                orderbook = await exchange.fetch_order_book(symbol, limit=1)
                if not orderbook['bids'] or not orderbook['asks']: continue
                spread_percent = ((orderbook['asks'][0][0] - orderbook['bids'][0][0]) / orderbook['bids'][0][0]) * 100
                if spread_percent > settings['spread_filter']['max_spread_percent']: continue
                if settings.get('trend_filters', {}).get('enabled', True):
                    ema_period = settings.get('trend_filters', {}).get('ema_period', 200)
                    df.ta.ema(length=ema_period, append=True)
                    ema_col = find_col(df.columns, f"EMA_{ema_period}")
                    if not ema_col or pd.isna(df[ema_col].iloc[-2]) or df['close'].iloc[-2] < df[ema_col].iloc[-2]: continue
                vol_filters = settings.get('volatility_filters', {})
                df.ta.atr(length=14, append=True)
                atr_col = find_col(df.columns, "ATRr_14")
                if not atr_col or pd.isna(df[atr_col].iloc[-2]): continue
                atr_percent = (df[atr_col].iloc[-2] / df['close'].iloc[-2]) * 100 if df['close'].iloc[-2] > 0 else 0
                if atr_percent < vol_filters.get('min_atr_percent', 0.8): continue
                df['volume_sma'] = ta.sma(df['volume'], length=20)
                if pd.isna(df['volume_sma'].iloc[-2]) or df['volume_sma'].iloc[-2] == 0 or (df['volume'].iloc[-2] / df['volume_sma'].iloc[-2]) < settings.get('volume_filter_multiplier', 2.0): continue
                confirmed_reasons = []
                for name in settings['active_scanners']:
                    if not (strategy_func := SCANNERS.get(name)): continue
                    func_args = {'df': df.copy()}
                    if name in ['support_rebound']: func_args.update({'exchange': exchange, 'symbol': symbol})
                    result = await strategy_func(**func_args) if asyncio.iscoroutinefunction(strategy_func) else strategy_func(**func_args)
                    if result: confirmed_reasons.append(result['reason'])
                if confirmed_reasons:
                    reason_str, entry_price = ' + '.join(set(confirmed_reasons)), df.iloc[-2]['close']
                    risk = df[atr_col].iloc[-2] * settings['atr_sl_multiplier']
                    signals_list.append({"symbol": symbol, "entry_price": entry_price, "take_profit": entry_price + (risk * settings['risk_reward_ratio']), "stop_loss": entry_price - risk, "reason": reason_str})
            except Exception: pass
            finally:
                if not queue.empty():
                    try: queue.task_done()
                    except ValueError: pass
    async def perform_scan(self):
        async with self.scan_lock:
            if not self.bot_state.trading_enabled: return
            scan_start_time = time.time(); self.log_to_gui('info', "--- Starting new market scan... ---"); settings = self.bot_state.settings
            if settings.get('btc_trend_filter_enabled', True):
                try:
                    ohlcv = await self.bot_state.exchange.fetch_ohlcv('BTC/USDT', '4h', limit=55)
                    df = pd.DataFrame(ohlcv, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume']); df['sma'] = ta.sma(df['close'], length=50)
                    if df['close'].iloc[-1] < df['sma'].iloc[-1]: self.log_to_gui('warning', "Scan paused: BTC is in a downtrend on 4h chart. 📉"); return
                except Exception as e: self.log_to_gui('error', f"Could not fetch BTC trend: {e}"); return
            try:
                balance = await self.bot_state.exchange.fetch_balance()
                if balance.get('USDT', {}).get('free', 0.0) < settings['real_trade_size_usdt']: self.log_to_gui('warning', "Scan skipped: Insufficient USDT balance."); return
            except Exception as e: self.log_to_gui('error', f"Failed to fetch balance: {e}"); return
            async with aiosqlite.connect(DB_FILE) as conn: active_trades_count = (await (await conn.execute("SELECT COUNT(*) FROM trades WHERE status = 'active' OR status = 'pending'")).fetchone())[0]
            if active_trades_count >= settings['max_concurrent_trades']: self.log_to_gui('info', f"Scan skipped: Max trades ({active_trades_count}) reached."); return
            top_markets = await self.get_binance_markets()
            if not top_markets: self.log_to_gui('warning', "Scan finished: No valid markets found after filtering."); return
            self.log_to_gui('info', f"Found {len(top_markets)} markets to analyze. Fetching historical data...")
            ohlcv_data = await self.fetch_ohlcv_batch([m['symbol'] for m in top_markets], TIMEFRAME, 220)
            self.log_to_gui('info', "Historical data fetched. Starting analysis workers...")
            queue, signals_found = asyncio.Queue(), []
            for market in top_markets:
                if market['symbol'] in ohlcv_data: await queue.put((market, ohlcv_data[market['symbol']]))
            if queue.empty(): self.log_to_gui('warning', "Scan finished: No historical data could be fetched."); return
            worker_tasks = [asyncio.create_task(self.worker_batch(queue, signals_found)) for _ in range(settings.get("worker_threads", 10))]
            await queue.join(); [task.cancel() for task in worker_tasks]
            trades_opened_count = 0
            signals_found.sort(key=lambda s: len(s['reason']), reverse=True)
            for signal in signals_found:
                async with aiosqlite.connect(DB_FILE) as conn: current_trades = (await (await conn.execute("SELECT COUNT(*) FROM trades WHERE status IN ('active', 'pending')")).fetchone())[0]
                if current_trades >= settings['max_concurrent_trades']: break
                if time.time() - self.bot_state.last_signal_time.get(signal['symbol'], 0) > (SCAN_INTERVAL_SECONDS * 0.9):
                    self.bot_state.last_signal_time[signal['symbol']] = time.time()
                    if await self.initiate_real_trade(signal): trades_opened_count += 1
                    await asyncio.sleep(2)
            duration = time.time() - scan_start_time
            self.log_to_gui('info', f"✅ Scan finished in {duration:.2f}s. Signals: {len(signals_found)}, New Trades: {trades_opened_count}.")
            self.update_gui('dashboard_updated', None)
    async def initiate_real_trade(self, signal):
        if not self.bot_state.trading_enabled: return False
        try:
            settings, exchange = self.bot_state.settings, self.bot_state.exchange
            amount_to_buy = settings['real_trade_size_usdt'] / signal['entry_price']
            buy_order = await exchange.create_market_buy_order(signal['symbol'], amount_to_buy)
            async with aiosqlite.connect(DB_FILE) as conn:
                await conn.execute("INSERT INTO trades (timestamp, symbol, reason, order_id, status, entry_price, take_profit, stop_loss) VALUES (?, ?, ?, ?, ?, ?, ?, ?)", (datetime.now(EGYPT_TZ).isoformat(), signal['symbol'], signal['reason'], buy_order['id'], 'pending', signal['entry_price'], signal['take_profit'], signal['stop_loss']))
                await conn.commit()
            self.update_gui('trades_updated', None); self.log_to_gui('info', f"🚀 Buy order sent for {signal['symbol']}. Awaiting execution..."); return True
        except Exception as e: self.log_to_gui('error', f"Failed to open trade for {signal['symbol']}: {e}"); return False
    async def activate_trade(self, order_id, symbol):
        try:
            order_details = await self.bot_state.exchange.fetch_order(order_id, symbol)
            filled_price, net_filled_quantity = float(order_details.get('average', 0.0)), float(order_details.get('filled', 0.0))
            if net_filled_quantity <= 0 or filled_price <= 0: return
            async with aiosqlite.connect(DB_FILE) as conn:
                conn.row_factory = aiosqlite.Row
                trade = await (await conn.execute("SELECT * FROM trades WHERE order_id = ? AND status = 'pending'", (order_id,))).fetchone()
                if not trade: return
                trade = dict(trade)
                risk = filled_price - trade['stop_loss']
                new_take_profit = filled_price + (risk * self.bot_state.settings['risk_reward_ratio'])
                await conn.execute("UPDATE trades SET status = 'active', entry_price = ?, quantity = ?, take_profit = ? WHERE id = ?", (filled_price, net_filled_quantity, new_take_profit, trade['id']))
                await conn.commit()
            self.update_gui('trades_updated', None)
            if self.trade_guardian: await self.trade_guardian.sync_subscriptions()
            msg = f"✅ Purchase confirmed | {symbol} | Price ${filled_price:,.4f}"
            self.log_to_gui('info', msg); self.update_gui('notification', {'title': 'Purchase Confirmed', 'message': msg})
        except Exception as e: self.log_to_gui('error', f"Error activating trade {order_id}: {e}")
    async def get_portfolio_data(self):
        try:
            balance = await self.bot_state.exchange.fetch_balance(); tickers = await self.bot_state.exchange.fetch_tickers()
            portfolio, total_value = {}, 0
            for asset, data in balance['total'].items():
                if data > 0:
                    value_usdt = 0
                    if asset == 'USDT': value_usdt = data
                    elif f'{asset}/USDT' in tickers: value_usdt = data * tickers[f'{asset}/USDT']['last']
                    if value_usdt > 1: portfolio[asset] = {'total': data, 'value_usdt': value_usdt}; total_value += value_usdt
            return {'assets': portfolio, 'total_value': total_value}
        except Exception as e: self.log_to_gui('error', f"Failed to fetch portfolio: {e}"); return None
    async def get_market_mood_data(self):
        try:
            fng_task = asyncio.create_task(self.get_fear_and_greed_index())
            if not self.bot_state.all_markets: await self.get_binance_markets()
            top_markets = [m for m in self.bot_state.all_markets if m and m.get('percentage') is not None and 'USDT' in m.get('symbol', '') and not any(k in m['symbol'] for k in ['UP', 'DOWN', 'BEAR', 'BULL'])]
            top_markets.sort(key=lambda m: m['percentage'], reverse=True)
            fng_index = await fng_task
            mood = "محايد"
            if fng_index:
                if fng_index > 75: mood = "طمع شديد"
                elif fng_index > 55: mood = "طمع"
                elif fng_index < 25: mood = "خوف شديد"
                elif fng_index < 45: mood = "خوف"
            return {"fng": fng_index or "N/A", "mood": mood, "gainers": top_markets[:5], "losers": top_markets[-5:]}
        except Exception as e: self.log_to_gui('error', f"Failed to fetch market mood: {e}"); return None
    async def get_fear_and_greed_index(self):
        try:
            async with httpx.AsyncClient() as client:
                r = await client.get("https://api.alternative.me/fng/?limit=1", timeout=10)
                return int(r.json()['data'][0]['value'])
        except Exception: return None

    async def main_loop(self):
        self.log_to_gui('info', "Trading engine started in background.")
        # <<< إضافة جديدة: بدء مدير الشارت الحي >>>
        self.chart_stream = ChartStreamManager(self)
        asyncio.create_task(self.chart_stream.run())
        
        self.trade_guardian = TradeGuardian(self)
        self.user_data_stream = UserDataStreamManager(self)
        asyncio.create_task(self.trade_guardian.run_public_ws())
        asyncio.create_task(self.user_data_stream.run())
        async def schedule(interval, func):
            while True:
                await asyncio.sleep(interval)
                try:
                    if self.bot_state.trading_enabled: await func()
                except Exception as e: self.log_to_gui('error', f"Error in scheduled task {func.__name__}: {e}")
        asyncio.create_task(schedule(SCAN_INTERVAL_SECONDS, self.perform_scan))
        while True:
            await asyncio.sleep(0.1) 
            if not self.command_queue.empty():
                command = self.command_queue.get()
                cmd_type, cmd_data = command.get('type'), command.get('data')
                
                # <<< إضافة جديدة: التعامل مع أمر الاشتراك في الشارت >>>
                if cmd_type == 'subscribe_to_chart':
                    if self.chart_stream:
                        symbol = cmd_data.get('symbol')
                        interval = cmd_data.get('interval')
                        self.log_to_gui('info', f"Received command to subscribe to {symbol}@{interval}")
                        asyncio.create_task(self.chart_stream.subscribe(symbol, interval))
                
                elif cmd_type == 'start':
                    if not self.bot_state.trading_enabled:
                        self.bot_state.trading_enabled = True; self.log_to_gui('info', "▶️ Trading has been enabled.")
                        self.log_to_gui('info', "Triggering immediate first scan...")
                        asyncio.create_task(self.perform_scan())
                elif cmd_type == 'stop':
                    if self.bot_state.trading_enabled: self.bot_state.trading_enabled = False; self.log_to_gui('warning', "⏹️ Trading has been disabled.")
                elif cmd_type == 'update_settings': self.bot_state.settings.update(cmd_data); self.save_settings(); self.log_to_gui('info', "⚙️ Settings have been updated.")
                elif cmd_type == 'apply_preset':
                    if cmd_data in SETTINGS_PRESETS: self.bot_state.settings = copy.deepcopy(SETTINGS_PRESETS[cmd_data]); self.save_settings(); self.log_to_gui('info', f"👍 Preset '{cmd_data}' applied."); self.update_gui('settings_loaded', self.bot_state.settings)
                elif cmd_type == 'get_data':
                    asyncio.create_task(self.handle_data_request(cmd_data, command))

    async def handle_data_request(self, data_type, command):
        if data_type == 'trades':
            async with aiosqlite.connect(DB_FILE) as conn: conn.row_factory = aiosqlite.Row; trades = [dict(row) for row in await (await conn.execute("SELECT * FROM trades ORDER BY id DESC")).fetchall()]; self.update_gui('all_trades_data', trades)
        elif data_type == 'dashboard':
            async with aiosqlite.connect(DB_FILE) as conn: active_trades = (await (await conn.execute("SELECT COUNT(*) FROM trades WHERE status = 'active'")).fetchone())[0]
            balance = await self.bot_state.exchange.fetch_balance(); self.update_gui('dashboard_data', {'active_trades': active_trades, 'balance': balance.get('USDT', {}).get('total', 0)})
        elif data_type == 'portfolio':
            portfolio_data = await self.get_portfolio_data();
            if portfolio_data: self.update_gui('portfolio_data', portfolio_data)
        elif data_type == 'market_mood':
            mood_data = await self.get_market_mood_data()
            if mood_data: self.update_gui('market_mood_data', mood_data)
        elif data_type == 'ohlcv_for_chart':
            symbol = command.get('symbol')
            interval = command.get('interval', '1m') # Default to 1m for historical fetch
            try: ohlcv = await self.bot_state.exchange.fetch_ohlcv(symbol, interval, limit=100); self.update_gui('chart_data', {'symbol': symbol, 'ohlcv': ohlcv})
            except Exception as e: self.log_to_gui('error', f"Could not fetch chart data for {symbol}: {e}")
    
    # ... (initialize_exchange and run methods remain the same) ...
    async def initialize_exchange(self):
        try:
            global BINANCE_API_KEY, BINANCE_API_SECRET
            while not BINANCE_API_KEY or not BINANCE_API_SECRET:
                if not self.command_queue.empty():
                    command = self.command_queue.get()
                    if command['type'] == 'init_api':
                        BINANCE_API_KEY, BINANCE_API_SECRET = command['data']['api_key'], command['data']['api_secret']
                        break
                await asyncio.sleep(0.1)
            self.bot_state.exchange = ccxt.binance({'apiKey': BINANCE_API_KEY, 'secret': BINANCE_API_SECRET, 'enableRateLimit': True, 'options': {'defaultType': 'spot', 'timeout': 20000 }})
            await self.bot_state.exchange.load_markets()
            await self.bot_state.exchange.fetch_balance()
            self.log_to_gui('info', "✅ Successfully connected to Binance.")
            self.update_gui('connection_status', {'connected': True})
            return True
        except Exception as e:
            self.log_to_gui('critical', f"🔥 Failed to connect to Binance: {e}")
            self.update_gui('connection_status', {'connected': False, 'error': str(e)})
            if self.bot_state.exchange: await self.bot_state.exchange.close()
            return False
    def run(self):
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        self.load_settings()
        self.loop.run_until_complete(self.init_database())
        is_connected = self.loop.run_until_complete(self.initialize_exchange())
        if is_connected: self.loop.run_until_complete(self.main_loop())

# ... (UserDataStreamManager and TradeGuardian classes remain the same) ...
class UserDataStreamManager:
    def __init__(self, engine): self.engine, self.exchange, self.listen_key, self.ws, self.is_running = engine, engine.bot_state.exchange, None, None, False
    async def _get_listen_key(self):
        try: self.listen_key = (await self.exchange.publicPostUserDataStream())['listenKey']; self.engine.log_to_gui('info', "UDS: Listen Key obtained.")
        except Exception as e: self.engine.log_to_gui('error', f"UDS: Failed to get listen key: {e}"); self.listen_key = None
    async def _keep_alive(self):
        while self.is_running:
            await asyncio.sleep(1800)
            if self.listen_key:
                try: await self.exchange.publicPutUserDataStream({'listenKey': self.listen_key})
                except Exception: self.listen_key = None
    async def run(self):
        self.is_running = True; asyncio.create_task(self._keep_alive())
        while self.is_running:
            await self.get_listen_key()
            if not self.listen_key: await asyncio.sleep(60); continue
            uri = f"wss://stream.binance.com:9443/ws/{self.listen_key}"
            try:
                async with websockets.connect(uri) as ws:
                    self.ws = ws; self.engine.log_to_gui('info', "✅ [UDS] Connected.")
                    async for message in ws:
                        data = json.loads(message)
                        if data.get('e') == 'executionReport' and data.get('x') == 'TRADE' and data.get('S') == 'BUY': await self.engine.activate_trade(data['i'], data['s'].replace('USDT', '/USDT'))
            except Exception as e:
                if self.is_running: self.engine.log_to_gui('warning', f"UDS: Connection lost: {e}. Reconnecting..."); await asyncio.sleep(5)
class TradeGuardian:
    def __init__(self, engine): self.engine, self.public_ws, self.subscriptions, self.is_running = engine, None, set(), False
    async def handle_ticker_update(self, message):
        try:
            data = json.loads(message)
            if 's' not in data: return
            symbol, current_price = data['s'].replace('USDT', '/USDT'), float(data['c'])
            async with aiosqlite.connect(DB_FILE) as conn:
                conn.row_factory = aiosqlite.Row
                trade = await (await conn.execute("SELECT * FROM trades WHERE symbol = ? AND status = 'active'", (symbol,))).fetchone()
                if not trade: return
                trade = dict(trade); settings = self.engine.bot_state.settings
                if settings.get('trailing_sl_enabled', True):
                    highest_price = max(trade.get('highest_price', 0), current_price)
                    if highest_price > trade.get('highest_price', 0): await conn.execute("UPDATE trades SET highest_price = ? WHERE id = ?", (highest_price, trade['id']))
                    if not trade['trailing_sl_active'] and current_price >= trade['entry_price'] * (1 + settings['trailing_sl_activation_percent'] / 100):
                        new_sl = trade['entry_price'] * (1 + 0.2 / 100)
                        await conn.execute("UPDATE trades SET trailing_sl_active = 1, stop_loss = ? WHERE id = ?", (new_sl, trade['id'])); self.engine.log_to_gui('info', f"🛡️ Trailing SL activated for #{trade['id']}. SL moved to entry.")
                    if trade['trailing_sl_active']:
                        new_sl = highest_price * (1 - settings['trailing_sl_callback_percent'] / 100)
                        if new_sl > trade['stop_loss']: await conn.execute("UPDATE trades SET stop_loss = ? WHERE id = ?", (new_sl, trade['id'])); trade['stop_loss'] = new_sl
                await conn.commit()
                if current_price >= trade['take_profit']: await self._close_trade(trade, "Successful (TP)", current_price)
                elif current_price <= trade['stop_loss']: reason = "Secured (TSL)" if trade['trailing_sl_active'] and current_price > trade['entry_price'] else "Failed (SL)"; await self._close_trade(trade, reason, current_price)
        except Exception as e: self.engine.log_to_gui('error', f"Guardian ticker error: {e}")
    async def _close_trade(self, trade, reason, close_price):
        symbol, trade_id, quantity = trade['symbol'], trade['id'], trade['quantity']
        self.engine.log_to_gui('info', f"Guardian: Attempting to close trade #{trade_id} for {symbol}. Reason: {reason}")
        try:
            await self.engine.bot_state.exchange.create_market_sell_order(symbol, quantity)
            pnl = (close_price - trade['entry_price']) * quantity
            async with aiosqlite.connect(DB_FILE) as conn:
                await conn.execute("UPDATE trades SET status = ?, close_price = ?, pnl_usdt = ? WHERE id = ?", (reason, close_price, pnl, trade_id)); await conn.commit()
            await self.sync_subscriptions(); self.engine.update_gui('trades_updated', None); self.engine.update_gui('dashboard_updated', None)
            msg = f"🔒 Trade Closed #{trade_id} {symbol}. PNL: ${pnl:.2f}"; self.engine.log_to_gui('info', msg); self.engine.update_gui('notification', {'title': 'Trade Closed', 'message': msg})
        except Exception as e: self.engine.log_to_gui('critical', f"CRITICAL FAILURE closing trade #{trade_id}: {e}")
    async def run_public_ws(self):
        self.is_running = True
        while self.is_running:
            await self.sync_subscriptions()
            stream_name = '/'.join([f"{s.lower().replace('/', '')}@ticker" for s in self.subscriptions])
            if not stream_name: await asyncio.sleep(5); continue
            uri = f"wss://stream.binance.com:9443/ws/{stream_name}"
            try:
                async with websockets.connect(uri) as ws:
                    self.public_ws = ws; self.engine.log_to_gui('info', f"✅ [Guardian] Connected. Watching {len(self.subscriptions)} symbols.")
                    async for message in ws: await self.handle_ticker_update(message)
            except Exception as e:
                if self.is_running: self.engine.log_to_gui('warning', f"Guardian: Connection lost: {e}. Reconnecting..."); await asyncio.sleep(5)
    async def sync_subscriptions(self):
        try:
            async with aiosqlite.connect(DB_FILE) as conn: active_symbols = {row[0] for row in await (await conn.execute("SELECT DISTINCT symbol FROM trades WHERE status = 'active'")).fetchall()}
            if active_symbols != self.subscriptions:
                self.subscriptions = active_symbols
                if self.public_ws and not self.public_ws.closed:
                    try: await self.public_ws.close()
                    except: pass
        except Exception as e: self.engine.log_to_gui('error', f"Failed to sync subscriptions: {e}")


# ==================================================================
# --- <<< فئة جديدة: مدير الشارت الحي >>> ---
# ==================================================================
class ChartStreamManager:
    def __init__(self, engine):
        self.engine = engine
        self.current_symbol = None
        self.current_interval = None
        self.ws = None
        self.is_running = False
        self.task = None

    async def subscribe(self, symbol, interval):
        # Stop previous stream if it exists
        if self.task:
            self.task.cancel()
            self.task = None
        
        self.current_symbol = symbol
        self.current_interval = interval
        
        # Start a new stream task
        self.task = asyncio.create_task(self._run_ws())

    async def _run_ws(self):
        if not self.current_symbol or not self.current_interval:
            return
        
        stream_name = f"{self.current_symbol.lower().replace('/', '')}@kline_{self.current_interval}"
        uri = f"wss://stream.binance.com:9443/ws/{stream_name}"
        self.engine.log_to_gui('info', f"ChartStream: Connecting to {uri}")

        try:
            async with websockets.connect(uri) as ws:
                self.ws = ws
                self.engine.log_to_gui('info', f"✅ ChartStream: Connected to {self.current_symbol}.")
                async for message in ws:
                    data = json.loads(message)
                    if data.get('e') == 'kline':
                        kline_data = data.get('k')
                        self.engine.update_gui('chart_update', {
                            'symbol': self.current_symbol,
                            'kline': {
                                't': kline_data['t'], 'o': kline_data['o'],
                                'h': kline_data['h'], 'l': kline_data['l'],
                                'c': kline_data['c'], 'v': kline_data['v']
                            }
                        })
        except asyncio.CancelledError:
            self.engine.log_to_gui('info', f"ChartStream: Disconnected from {self.current_symbol}.")
        except Exception as e:
            self.engine.log_to_gui('warning', f"ChartStream: Connection lost: {e}. A new connection will be attempted on next symbol selection.")

    async def run(self):
        # This manager is passive and only runs when a subscription is requested
        self.is_running = True
        while self.is_running:
            await asyncio.sleep(3600) # Sleep for a long time, waiting for commands