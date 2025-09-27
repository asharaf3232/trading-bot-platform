# -*- coding: utf-8 -*-
# =======================================================================================
# --- 🖥️ GUI Application V6.2 (Live Real-time Chart) 🖥️ ---
# =======================================================================================
# This version implements a live, real-time chart that updates automatically.
# It adds chart controls (symbol, interval) and the logic to process k-line
# stream updates from the new ChartStreamManager in the engine.
# =======================================================================================

import customtkinter as ctk
from tkinter import messagebox
import threading
from queue import Queue
import os
import json
import base64
import pandas as pd
import mplfinance as mpf
from matplotlib.backends.backend_tkagg import FigureCanvasTkAgg
import matplotlib.pyplot as plt

from trading_engine import TradingEngine, STRATEGY_NAMES_AR

DARK_BLUE_PRIMARY = "#0D1117"
MID_BLUE_SECONDARY = "#161B22"
ACCENT_GREEN = "#2ECC71"
ACCENT_RED = "#E74C3C"
ACCENT_YELLOW = "#F1C40F"
TEXT_COLOR = "#E6EDF3"
SUBTLE_TEXT_COLOR = "#8B949E"

class TradingAppDashboard(ctk.CTk):
    def __init__(self):
        super().__init__()
        self.title("لوحة تداول احترافية")
        self.geometry("1400x820")
        self.configure(fg_color=DARK_BLUE_PRIMARY)
        self.minsize(1200, 750)
        
        self.command_queue = Queue()
        self.update_queue = Queue()
        self.engine = TradingEngine(self.command_queue, self.update_queue)
        self.engine_thread = threading.Thread(target=self.engine.run, daemon=True)

        self.api_key = ctk.StringVar()
        self.api_secret = ctk.StringVar()
        self.save_keys_var = ctk.BooleanVar(value=True)
        self.is_connecting = False
        self.main_ui_created = False
        
        # <<< إضافة جديدة: متغيرات لحالة الشارت الحي >>>
        self.chart_df = None
        self.current_chart_symbol = "BTC/USDT"
        self.current_chart_interval = "1m"
        
        self.load_api_keys()
        self.create_login_frame()
        self.protocol("WM_DELETE_WINDOW", self.on_closing)
        self.after(100, self.process_updates)

    # ... (Login and connection methods remain the same) ...
    def load_api_keys(self):
        try:
            if os.path.exists("api_config.dat"):
                with open("api_config.dat", "r") as f: config = json.load(f)
                self.api_key.set(base64.b64decode(config['api_key'].encode('utf-8')).decode('utf-8'))
                self.api_secret.set(base64.b64decode(config['api_secret'].encode('utf-8')).decode('utf-8'))
                self.save_keys_var.set(True)
        except Exception as e: print(f"Could not load API keys: {e}")
    def save_api_keys(self):
        try:
            config = {
                'api_key': base64.b64encode(self.api_key.get().encode('utf-8')).decode('utf-8'),
                'api_secret': base64.b64encode(self.api_secret.get().encode('utf-8')).decode('utf-8')
            }
            with open("api_config.dat", "w") as f: json.dump(config, f)
        except Exception as e: print(f"Could not save API keys: {e}")
    def forget_api_keys(self):
        if os.path.exists("api_config.dat"): os.remove("api_config.dat")
    def create_login_frame(self):
        self.login_frame = ctk.CTkFrame(self, fg_color=DARK_BLUE_PRIMARY)
        self.login_frame.pack(pady=20, padx=60, fill="both", expand=True)
        ctk.CTkLabel(self.login_frame, text="Binance API مفاتيح", text_color=TEXT_COLOR, font=ctk.CTkFont(size=24, weight="bold")).pack(pady=(100, 30))
        ctk.CTkLabel(self.login_frame, text="API Key", text_color=SUBTLE_TEXT_COLOR).pack()
        ctk.CTkEntry(self.login_frame, textvariable=self.api_key, width=400, show="*").pack(pady=10)
        ctk.CTkLabel(self.login_frame, text="API Secret", text_color=SUBTLE_TEXT_COLOR).pack()
        ctk.CTkEntry(self.login_frame, textvariable=self.api_secret, width=400, show="*").pack(pady=10)
        ctk.CTkCheckBox(self.login_frame, text="حفظ المفاتيح للمرة القادمة", variable=self.save_keys_var).pack(pady=10)
        self.connect_button = ctk.CTkButton(self.login_frame, text="اتصال", command=self.connect_to_binance, height=40, font=ctk.CTkFont(size=16))
        self.connect_button.pack(pady=20)
    def connect_to_binance(self):
        if self.is_connecting: return
        key, secret = self.api_key.get(), self.api_secret.get()
        if not key or not secret: messagebox.showerror("خطأ", "المفاتيح مطلوبة."); return
        self.is_connecting = True
        self.connect_button.configure(state="disabled", text="جاري الاتصال...")
        self.command_queue.put({'type': 'init_api', 'data': {'api_key': key, 'api_secret': secret}})
        if not self.engine_thread.is_alive(): self.engine_thread.start()
        
    def build_main_dashboard(self):
        self.login_frame.destroy()
        self.main_ui_created = True
        self.grid_columnconfigure(1, weight=1); self.grid_rowconfigure(1, weight=1)
        self._create_sidebar()
        self._create_header()
        self._create_main_content_frame()
        self.dashboard_frame = self._create_dashboard_content(self.main_content_frame)
        self.portfolio_frame = self._create_portfolio_content(self.main_content_frame)
        self.trades_frame = self._create_trades_content(self.main_content_frame)
        self.logs_frame = self._create_logs_content(self.main_content_frame)
        self.show_frame(self.dashboard_frame)
        self.command_queue.put({'type': 'get_data', 'data': 'dashboard'})
        self.command_queue.put({'type': 'get_data', 'data': 'portfolio'})

    def show_frame(self, frame_to_show):
        frame_to_show.tkraise()

    def _create_sidebar(self):
        sidebar_frame = ctk.CTkFrame(self, width=100, corner_radius=0, fg_color=MID_BLUE_SECONDARY)
        sidebar_frame.grid(row=0, column=0, rowspan=2, sticky="nsw")
        sidebar_frame.grid_rowconfigure(6, weight=1)
        logo_label = ctk.CTkLabel(sidebar_frame, text="TB", font=ctk.CTkFont(size=28, weight="bold"), text_color=ACCENT_GREEN)
        logo_label.grid(row=0, column=0, padx=20, pady=20)
        buttons = {
            "الرئيسية": lambda: self.show_frame(self.dashboard_frame),
            "المحفظة": lambda: (self.show_frame(self.portfolio_frame), self.command_queue.put({'type': 'get_data', 'data': 'portfolio'})),
            "الصفقات": lambda: (self.show_frame(self.trades_frame), self.command_queue.put({'type': 'get_data', 'data': 'trades'})),
            "السجلات": lambda: self.show_frame(self.logs_frame),
        }
        for i, (text, command) in enumerate(buttons.items()):
            button = ctk.CTkButton(sidebar_frame, text=text, corner_radius=5, fg_color="transparent",
                                   text_color_disabled="white", font=ctk.CTkFont(size=14), command=command)
            button.grid(row=i + 1, column=0, sticky="ew", pady=5, padx=10)
        start_button = ctk.CTkButton(sidebar_frame, text="بدء", fg_color=ACCENT_GREEN, hover_color="#27AE60", command=lambda: self.command_queue.put({'type': 'start'}))
        start_button.grid(row=7, column=0, sticky="ews", padx=10, pady=(20, 5))
        stop_button = ctk.CTkButton(sidebar_frame, text="إيقاف", fg_color=ACCENT_RED, hover_color="#C0392B", command=lambda: self.command_queue.put({'type': 'stop'}))
        stop_button.grid(row=8, column=0, sticky="ews", padx=10, pady=(5, 20))

    def _create_header(self):
        header_frame = ctk.CTkFrame(self, height=70, corner_radius=0, fg_color=MID_BLUE_SECONDARY)
        header_frame.grid(row=0, column=1, sticky="new")
        header_frame.grid_columnconfigure(0, weight=1)
        self.header_balance_label = ctk.CTkLabel(header_frame, text="الرصيد: $0.00", font=ctk.CTkFont(size=18, weight="bold"), text_color=TEXT_COLOR)
        self.header_balance_label.grid(row=0, column=0, padx=20, pady=15, sticky="w")
        self.header_pnl_label = ctk.CTkLabel(header_frame, text="إجمالي الصفقات: 0", font=ctk.CTkFont(size=16), text_color=SUBTLE_TEXT_COLOR)
        self.header_pnl_label.grid(row=0, column=1, padx=20, pady=15)

    def _create_main_content_frame(self):
        self.main_content_frame = ctk.CTkFrame(self, fg_color="transparent")
        self.main_content_frame.grid(row=1, column=1, sticky="nsew", padx=20, pady=10)
        self.main_content_frame.grid_rowconfigure(0, weight=1); self.main_content_frame.grid_columnconfigure(0, weight=1)

    def _create_dashboard_content(self, parent):
        frame = ctk.CTkFrame(parent, fg_color="transparent")
        frame.grid(row=0, column=0, sticky="nsew")
        frame.grid_columnconfigure(0, weight=3); frame.grid_columnconfigure(1, weight=1); frame.grid_rowconfigure(0, weight=1)
        self._create_chart_area(frame)
        self._create_assets_panel(frame)
        return frame
        
    def _create_chart_area(self, parent_frame):
        chart_container = ctk.CTkFrame(parent_frame, fg_color=MID_BLUE_SECONDARY, corner_radius=10)
        chart_container.grid(row=0, column=0, sticky="nsew", padx=(0, 10))
        chart_container.grid_rowconfigure(2, weight=1); chart_container.grid_columnconfigure(0, weight=1)
        
        # <<< إضافة جديدة: عناصر التحكم بالشارت >>>
        controls_frame = ctk.CTkFrame(chart_container, fg_color="transparent")
        controls_frame.grid(row=0, column=0, sticky="ew", padx=10, pady=5)
        self.chart_symbol_entry = ctk.CTkEntry(controls_frame, width=120, placeholder_text="BTC/USDT")
        self.chart_symbol_entry.pack(side="left", padx=5)
        self.chart_symbol_entry.insert(0, "BTC/USDT")
        self.chart_interval_menu = ctk.CTkOptionMenu(controls_frame, values=["1m", "5m", "15m", "1h", "4h"])
        self.chart_interval_menu.pack(side="left", padx=5)
        self.chart_interval_menu.set("1m")
        load_chart_button = ctk.CTkButton(controls_frame, text="تحميل الشارت", command=self.load_chart_from_controls)
        load_chart_button.pack(side="left", padx=5)
        
        self.chart_live_label = ctk.CTkLabel(controls_frame, text="🔴 LIVE", text_color=ACCENT_RED, font=ctk.CTkFont(weight="bold"))
        self.chart_live_label.pack(side="right", padx=10)

        self.chart_frame = ctk.CTkFrame(chart_container, fg_color=MID_BLUE_SECONDARY)
        self.chart_frame.grid(row=2, column=0, sticky="nsew", padx=10, pady=10)
        
        # تحميل الشارت الافتراضي
        self.load_chart_from_controls()

    def _create_assets_panel(self, parent_frame):
        right_panel = ctk.CTkFrame(parent_frame, fg_color="transparent")
        right_panel.grid(row=0, column=1, sticky="nsew", padx=(10, 0))
        right_panel.grid_rowconfigure(0, weight=1); right_panel.grid_columnconfigure(0, weight=1)
        self.assets_scroll_frame = ctk.CTkScrollableFrame(right_panel, label_text="ملخص المحفظة", fg_color=MID_BLUE_SECONDARY,
                                                     label_font=ctk.CTkFont(size=16, weight="bold"), corner_radius=10)
        self.assets_scroll_frame.grid(row=0, column=0, sticky="nsew")

    # ... (Portfolio, Trades, Logs content creation methods are the same) ...
    def _create_portfolio_content(self, parent):
        frame = ctk.CTkFrame(parent, fg_color="transparent")
        frame.grid(row=0, column=0, sticky="nsew")
        frame.grid_columnconfigure(0, weight=1); frame.grid_rowconfigure(0, weight=1)
        self.full_portfolio_scroll_frame = ctk.CTkScrollableFrame(frame, label_text="تفاصيل المحفظة الكاملة", fg_color=MID_BLUE_SECONDARY, label_font=ctk.CTkFont(size=16, weight="bold"), corner_radius=10)
        self.full_portfolio_scroll_frame.grid(row=0, column=0, sticky="nsew", padx=10, pady=10)
        return frame
    def _create_trades_content(self, parent):
        frame = ctk.CTkFrame(parent, fg_color="transparent")
        frame.grid(row=0, column=0, sticky="nsew")
        frame.grid_columnconfigure(0, weight=1); frame.grid_rowconfigure(1, weight=1); frame.grid_rowconfigure(3, weight=2)
        ctk.CTkLabel(frame, text="الصفقات النشطة", font=ctk.CTkFont(size=18, weight="bold")).grid(row=0, column=0, sticky="w", padx=10, pady=(0, 5))
        self.active_trades_frame = ctk.CTkScrollableFrame(frame, fg_color=MID_BLUE_SECONDARY, corner_radius=10)
        self.active_trades_frame.grid(row=1, column=0, sticky="nsew", padx=5, pady=5)
        ctk.CTkLabel(frame, text="سجل الصفقات", font=ctk.CTkFont(size=18, weight="bold")).grid(row=2, column=0, sticky="w", padx=10, pady=(15, 5))
        self.trade_history_frame = ctk.CTkScrollableFrame(frame, fg_color=MID_BLUE_SECONDARY, corner_radius=10)
        self.trade_history_frame.grid(row=3, column=0, sticky="nsew", padx=5, pady=5)
        return frame
    def _create_logs_content(self, parent):
        frame = ctk.CTkFrame(parent, fg_color="transparent")
        frame.grid(row=0, column=0, sticky="nsew")
        frame.grid_rowconfigure(0, weight=1); frame.grid_columnconfigure(0, weight=1)
        self.log_box = ctk.CTkTextbox(frame, font=ctk.CTkFont(size=13), border_color=MID_BLUE_SECONDARY, border_width=2, corner_radius=10)
        self.log_box.grid(row=0, column=0, sticky="nsew")
        return frame

    # ==================================================================
    # --- 4. معالجة التحديثات وتعبئة البيانات ---
    # ==================================================================
    def process_updates(self):
        while not self.update_queue.empty():
            msg = self.update_queue.get()
            msg_type, data = msg.get('type'), msg.get('data')
            if msg_type == 'connection_status':
                if data['connected']:
                    if self.save_keys_var.get(): self.save_api_keys()
                    else: self.forget_api_keys()
                    self.build_main_dashboard()
                else:
                    messagebox.showerror("خطأ في الاتصال", f"فشل: {data['error']}"); self.is_connecting = False; self.connect_button.configure(state="normal", text="اتصال")
                continue
            if not self.main_ui_created:
                if msg_type == 'log': print(f"Early Log: {data}")
                continue
            if msg_type == 'log':
                if hasattr(self, 'log_box'): self.log_box.insert("end", f"{data}\n"); self.log_box.see("end")
            elif msg_type == 'dashboard_data': self._update_dashboard(data)
            elif msg_type == 'portfolio_data': self._populate_portfolio_panels(data)
            elif msg_type == 'all_trades_data': self._populate_trades_page(data)
            elif msg_type == 'chart_data': self._display_chart_data(data['ohlcv'])
            elif msg_type == 'chart_update': self._update_chart_live(data) # <<< إضافة جديدة
        self.after(100, self.process_updates)

    # ... (Dashboard and portfolio update methods are the same) ...
    def _update_dashboard(self, data):
        self.header_balance_label.configure(text=f"الرصيد (USDT): ${data.get('balance', 0):,.2f}")
        self.header_pnl_label.configure(text=f"الصفقات النشطة: {data.get('active_trades', 0)}")
    def _populate_portfolio_panels(self, data):
        panels = []
        if hasattr(self, 'assets_scroll_frame'): panels.append(self.assets_scroll_frame)
        if hasattr(self, 'full_portfolio_scroll_frame'): panels.append(self.full_portfolio_scroll_frame)
        for panel in panels:
            for widget in panel.winfo_children(): widget.destroy()
            assets = data.get('assets', {})
            for asset, details in sorted(assets.items(), key=lambda item: item[1]['value_usdt'], reverse=True):
                item_frame = ctk.CTkFrame(panel, fg_color="transparent")
                item_frame.pack(fill="x", pady=8, padx=5)
                ctk.CTkLabel(item_frame, text=asset, font=ctk.CTkFont(size=14, weight="bold"), anchor="w").pack(side="left", expand=True, padx=5)
                ctk.CTkLabel(item_frame, text=f"{details['total']:,.4f}", font=ctk.CTkFont(size=14), text_color=TEXT_COLOR).pack(side="left", padx=10)
                ctk.CTkLabel(item_frame, text=f"${details['value_usdt']:,.2f}", font=ctk.CTkFont(size=14), text_color=SUBTLE_TEXT_COLOR, anchor="e").pack(side="right", padx=5)
    def _populate_trades_page(self, trades_data):
        for widget in self.active_trades_frame.winfo_children(): widget.destroy()
        for widget in self.trade_history_frame.winfo_children(): widget.destroy()
        active_trades = [t for t in trades_data if t['status'] in ['active', 'pending']]
        closed_trades = [t for t in trades_data if t['status'] not in ['active', 'pending']]
        if not active_trades: ctk.CTkLabel(self.active_trades_frame, text="لا توجد صفقات نشطة حاليًا.", text_color=SUBTLE_TEXT_COLOR).pack(pady=20)
        else:
            for trade in active_trades: self._create_trade_widget(self.active_trades_frame, trade)
        for trade in closed_trades: self._create_trade_widget(self.trade_history_frame, trade)
    def _create_trade_widget(self, parent, trade):
        status, pnl = trade['status'], trade.get('pnl_usdt')
        color = SUBTLE_TEXT_COLOR
        if 'Successful' in status or 'Secured' in status: color = ACCENT_GREEN
        elif 'Failed' in status: color = ACCENT_RED
        elif status in ['active', 'pending']: color = ACCENT_YELLOW
        row = ctk.CTkFrame(parent, fg_color=DARK_BLUE_PRIMARY, border_color=MID_BLUE_SECONDARY, border_width=1, corner_radius=5)
        row.pack(fill="x", padx=5, pady=4, ipady=5)
        row.grid_columnconfigure((1,2,3,4,5), weight=1)
        ctk.CTkLabel(row, text=f"#{trade['id']}", text_color=SUBTLE_TEXT_COLOR).grid(row=0, column=0, padx=10)
        ctk.CTkLabel(row, text=trade['symbol'], font=ctk.CTkFont(weight="bold")).grid(row=0, column=1)
        ctk.CTkLabel(row, text=status, text_color=color).grid(row=0, column=2)
        pnl_text = f"${pnl:,.2f}" if pnl is not None else "---"
        ctk.CTkLabel(row, text=pnl_text, text_color=color).grid(row=0, column=3)
        reason_en = trade.get('reason', 'N/A'); reason_ar = STRATEGY_NAMES_AR.get(reason_en.split(' + ')[0], reason_en)
        ctk.CTkLabel(row, text=reason_ar, text_color=SUBTLE_TEXT_COLOR).grid(row=0, column=4)
        ctk.CTkButton(row, text="شارت", width=50, height=24, command=lambda s=trade['symbol']: self.load_chart_from_trade(s)).grid(row=0, column=5, padx=10)

    # ==================================================================
    # --- 5. منطق الشارت الحي والجديد ---
    # ==================================================================
    def load_chart_from_trade(self, symbol):
        """Used by the button on the trade widget"""
        self.chart_symbol_entry.delete(0, "end")
        self.chart_symbol_entry.insert(0, symbol)
        self.show_frame(self.dashboard_frame) # Switch to dashboard to see chart
        self.load_chart_from_controls()

    def load_chart_from_controls(self):
        """Gets symbol/interval from UI controls and requests data"""
        symbol = self.chart_symbol_entry.get().upper()
        interval = self.chart_interval_menu.get()
        if not symbol: return
        if "/" not in symbol: symbol += "/USDT"
        
        self.current_chart_symbol = symbol
        self.current_chart_interval = interval
        
        # 1. Request historical data to draw the initial chart
        self.command_queue.put({'type': 'get_data', 'data': 'ohlcv_for_chart', 'symbol': symbol, 'interval': interval})
        
        # 2. Request the engine to subscribe to the live k-line stream
        self.command_queue.put({'type': 'subscribe_to_chart', 'data': {'symbol': symbol, 'interval': interval}})

    def _display_chart_data(self, ohlcv_data):
        """Draws the initial chart with historical data."""
        try:
            df = pd.DataFrame(ohlcv_data, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
            df.rename(columns={'timestamp': 'Date', 'open': 'Open', 'high': 'High', 'low': 'Low', 'close': 'Close', 'volume': 'Volume'}, inplace=True)
            df['Date'] = pd.to_datetime(df['Date'], unit='ms')
            df.set_index('Date', inplace=True)
            self.chart_df = df # Store the dataframe for live updates
            self._redraw_chart()
        except Exception as e:
            if hasattr(self, 'log_box'): self.log_box.insert("end", f"ERROR: Could not load chart data. {e}\n")

    def _update_chart_live(self, msg_data):
        """Receives a single k-line update and redraws the chart."""
        if self.chart_df is None or msg_data['symbol'] != self.current_chart_symbol:
            return
        
        kline = msg_data['kline']
        timestamp = pd.to_datetime(kline['t'], unit='ms')
        
        # Create a new row (Series) for the update
        new_data = pd.Series({
            'Open': float(kline['o']), 'High': float(kline['h']),
            'Low': float(kline['l']), 'Close': float(kline['c']),
            'Volume': float(kline['v'])
        }, name=timestamp)
        
        # If the timestamp already exists, update the row; otherwise, append a new row
        if timestamp in self.chart_df.index:
            self.chart_df.loc[timestamp] = new_data
        else:
            self.chart_df = pd.concat([self.chart_df, new_data.to_frame().T])
        
        # Keep the chart to a reasonable size
        if len(self.chart_df) > 200:
            self.chart_df = self.chart_df.iloc[-200:]
            
        self._redraw_chart()

    def _redraw_chart(self):
        """The core function to plot the chart df on the canvas."""
        if self.chart_df is None or self.chart_df.empty:
            return

        mc = mpf.make_marketcolors(up=ACCENT_GREEN, down=ACCENT_RED, wick={'up': ACCENT_GREEN, 'down': ACCENT_RED}, volume=SUBTLE_TEXT_COLOR, edge="inherit")
        s = mpf.make_mpf_style(base_mpf_style='nightclouds', marketcolors=mc, facecolor=MID_BLUE_SECONDARY, gridstyle="", y_on_right=True)
        fig, axlist = mpf.plot(self.chart_df, type='candle', style=s, volume=True, returnfig=True, panel_ratios=(4, 1))
        fig.set_facecolor(MID_BLUE_SECONDARY)
        for ax in axlist:
            ax.set_facecolor(MID_BLUE_SECONDARY); ax.tick_params(axis='x', colors=SUBTLE_TEXT_COLOR); ax.tick_params(axis='y', colors=SUBTLE_TEXT_COLOR)
        
        for widget in self.chart_frame.winfo_children(): widget.destroy()
        
        canvas = FigureCanvasTkAgg(fig, master=self.chart_frame)
        canvas.draw()
        canvas.get_tk_widget().pack(fill="both", expand=True, padx=5, pady=5)
        # Prevent figure from being garbage collected
        self.chart_figure = fig

    def on_closing(self):
        if messagebox.askokcancel("خروج", "هل أنت متأكد أنك تريد إغلاق التطبيق؟"): self.destroy()

if __name__ == "__main__":
    app = TradingAppDashboard()
    app.mainloop()