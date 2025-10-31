#!/usr/bin/env python3
"""
BeezBot - Trading Bot using Binance Futures WebSocket (No API Keys Required)
"""

import asyncio
import json
import time
import random
from datetime import datetime
from typing import List, Dict, Optional
import websockets
import pandas as pd
import numpy as np
from aiohttp import web

# ============================================
# CONFIGURATION
# ============================================

# Telegram Configuration
BOT_TOKEN = "7887167602:AAEmpIny8aLfno4D-LbmEaP4hAjENKDdaoA"
CHAT_ID = "5244655536"

# Trading Symbols
SYMBOLS = [
    "BTCUSDT", "ETHUSDT", "BNBUSDT", "XRPUSDT", "ADAUSDT",
    "SOLUSDT", "DOGEUSDT", "MATICUSDT", "DOTUSDT", "LTCUSDT"
]

# Trading Parameters
CAPITAL = 10000  # Starting capital in USDT
RISK_PER_TRADE = 0.01  # 1% risk per trade
STOP_LOSS_PCT = 0.01  # 1% stop loss
PROFIT_LEVELS = [0.0025, 0.005, 0.0075, 0.01, 0.0125, 0.015, 0.0175]  # 0.25% to 1.75%

# ML Strategy Settings
ML_MIN_ACCURACY = 0.80
ML_MIN_CONFIDENCE = 0.80

# ============================================
# TELEGRAM
# ============================================

try:
    from telegram import Bot
    from telegram.constants import ParseMode
    TELEGRAM_AVAILABLE = True
except ImportError:
    TELEGRAM_AVAILABLE = False
    Bot = None
    ParseMode = None
    print("⚠️ Telegram غير متاح")

class TelegramNotifier:
    def __init__(self):
        self.bot = None
        self.chat_id = None
        if TELEGRAM_AVAILABLE and BOT_TOKEN and CHAT_ID:
            try:
                self.bot = Bot(token=BOT_TOKEN)
                self.chat_id = CHAT_ID
                print("✅ تم تهيئة Telegram")
            except Exception as e:
                print(f"❌ خطأ في تهيئة Telegram: {e}")

    async def send_message(self, message: str):
        if self.bot and self.chat_id:
            try:
                await self.bot.send_message(
                    chat_id=self.chat_id,
                    text=message,
                    parse_mode=ParseMode.HTML
                )
            except Exception as e:
                print(f"❌ خطأ في إرسال رسالة: {e}")

# ============================================
# TECHNICAL INDICATORS
# ============================================

def calculate_rsi(prices: pd.Series, period: int = 14) -> pd.Series:
    """Calculate RSI"""
    delta = prices.diff()
    gain = (delta.where(delta > 0, 0)).rolling(window=period).mean()
    loss = (-delta.where(delta < 0, 0)).rolling(window=period).mean()
    rs = gain / loss
    rsi = 100 - (100 / (1 + rs))
    return rsi

def calculate_macd(prices: pd.Series, fast: int = 12, slow: int = 26, signal: int = 9):
    """Calculate MACD"""
    ema_fast = prices.ewm(span=fast).mean()
    ema_slow = prices.ewm(span=slow).mean()
    macd = ema_fast - ema_slow
    signal_line = macd.ewm(span=signal).mean()
    return macd, signal_line

def calculate_bollinger_bands(prices: pd.Series, period: int = 20, std: float = 2.0):
    """Calculate Bollinger Bands"""
    sma = prices.rolling(window=period).mean()
    rolling_std = prices.rolling(window=period).std()
    upper = sma + (rolling_std * std)
    lower = sma - (rolling_std * std)
    return upper, sma, lower

def calculate_atr(df: pd.DataFrame, period: int = 14) -> pd.Series:
    """Calculate Average True Range (ATR)"""
    high = df['high']
    low = df['low']
    close = df['close']
    
    tr1 = high - low
    tr2 = abs(high - close.shift())
    tr3 = abs(low - close.shift())
    
    tr = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
    atr = tr.rolling(window=period).mean()
    
    return atr

# ============================================
# BINANCE FUTURES WEBSOCKET
# ============================================

class BinanceFuturesWS:
    """Binance Futures WebSocket Client (No API Keys Required)"""

    def __init__(self):
        self.ws_url = "wss://fstream.binance.com/ws/"
        self.running = False
        self.price_data = {}
        self.kline_data = {}

    async def stream_ticker(self, symbol: str, callback):
        """Stream real-time ticker data"""
        stream_name = f"{symbol.lower()}@ticker"
        uri = f"{self.ws_url}{stream_name}"

        while self.running:
            try:
                async with websockets.connect(uri, ping_interval=20, ping_timeout=10) as websocket:
                    print(f"✅ متصل بـ {symbol}")

                    async for message in websocket:
                        if not self.running:
                            break

                        try:
                            data = json.loads(message)
                            self.price_data[symbol] = float(data.get('c', 0))
                            await callback(symbol, data)
                        except Exception as e:
                            print(f"خطأ في معالجة البيانات: {e}")

            except Exception as e:
                print(f"خطأ في الاتصال: {e}")
                if self.running:
                    await asyncio.sleep(5)

    async def stream_klines(self, symbol: str, interval: str = "30m"):
        """Stream kline/candlestick data"""
        stream_name = f"{symbol.lower()}@kline_{interval}"
        uri = f"{self.ws_url}{stream_name}"

        while self.running:
            try:
                async with websockets.connect(uri, ping_interval=20, ping_timeout=10) as websocket:
                    async for message in websocket:
                        if not self.running:
                            break

                        try:
                            data = json.loads(message)
                            k = data.get('k', {})

                            if symbol not in self.kline_data:
                                self.kline_data[symbol] = []

                            kline = {
                                'time': k.get('t'),
                                'open': float(k.get('o', 0)),
                                'high': float(k.get('h', 0)),
                                'low': float(k.get('l', 0)),
                                'close': float(k.get('c', 0)),
                                'volume': float(k.get('v', 0))
                            }

                            self.kline_data[symbol].append(kline)
                            if len(self.kline_data[symbol]) > 100:
                                self.kline_data[symbol] = self.kline_data[symbol][-100:]

                        except Exception as e:
                            print(f"خطأ في معالجة الشموع: {e}")

            except Exception as e:
                print(f"خطأ في الاتصال: {e}")
                if self.running:
                    await asyncio.sleep(5)

    def start(self):
        self.running = True

    def stop(self):
        self.running = False

# ============================================
# TRADING BOT
# ============================================

class BeezBot:
    def __init__(self):
        self.capital = CAPITAL
        self.initial_capital = CAPITAL  # رأس المال الأولي
        self.current_capital = CAPITAL  # رأس المال الحالي (يتغير مع كل صفقة)
        self.ws = BinanceFuturesWS()
        self.telegram = TelegramNotifier()
        self.open_positions = {}
        self.running = False
        self.app = web.Application()
        self.app.router.add_get('/', self.health_check)
        self.app.router.add_get('/health', self.health_check)
        self.app.router.add_get('/status', self.get_status)

        print("=" * 60)
        print("🐝 BEEZBOT - Binance Futures Trading Bot")
        print("=" * 60)
        print(f"💰 Capital: ${self.capital:,.2f}")
        print(f"📊 Symbols: {len(SYMBOLS)}")
        print(f"🎯 Risk Per Trade: {RISK_PER_TRADE * 100}%")
        print(f"🛑 Stop Loss: {STOP_LOSS_PCT * 100}%")
        print("=" * 60)

    async def health_check(self, request):
        """Health check endpoint for Replit"""
        return web.json_response({
            'status': 'ok',
            'bot': 'BeezBot',
            'running': self.running,
            'open_positions': len(self.open_positions),
            'capital': self.capital,
            'timestamp': datetime.now().isoformat()
        })

    async def get_status(self, request):
        """Status endpoint"""
        return web.json_response({
            'status': 'running' if self.running else 'stopped',
            'symbols': SYMBOLS,
            'open_positions': list(self.open_positions.keys()),
            'capital': self.capital
        })

    async def analyze_symbol(self, symbol: str, data: Dict):
        """Analyze symbol and generate trading signals"""
        try:
            if symbol not in self.ws.kline_data or len(self.ws.kline_data[symbol]) < 30:
                return

            # Get kline data
            klines = self.ws.kline_data[symbol]
            df = pd.DataFrame(klines)

            # Calculate indicators
            rsi = calculate_rsi(df['close'])
            macd, signal = calculate_macd(df['close'])
            upper_bb, middle_bb, lower_bb = calculate_bollinger_bands(df['close'])
            atr = calculate_atr(df)

            current_price = df['close'].iloc[-1]
            current_rsi = rsi.iloc[-1]
            current_macd = macd.iloc[-1]
            current_signal = signal.iloc[-1]
            current_atr = atr.iloc[-1]

            # Check if already in position
            if symbol in self.open_positions:
                await self.manage_position(symbol, current_price)
                return

            # Generate signals
            signal_type = None
            confidence = 0

            # LONG Signal
            if (current_rsi < 35 and 
                current_macd > current_signal and 
                current_price <= lower_bb.iloc[-1]):
                signal_type = "BUY"
                confidence = min(90, 60 + (40 - current_rsi))

            # SHORT Signal
            elif (current_rsi > 65 and 
                  current_macd < current_signal and 
                  current_price >= upper_bb.iloc[-1]):
                signal_type = "SELL"
                confidence = min(90, 60 + (current_rsi - 60))

            # Open position if signal is strong
            if signal_type and confidence >= ML_MIN_CONFIDENCE * 100:
                await self.open_position(symbol, signal_type, current_price, confidence, current_atr)

        except Exception as e:
            print(f"خطأ في تحليل {symbol}: {e}")

    async def open_position(self, symbol: str, signal_type: str, entry_price: float, confidence: float, atr: float):
        """Open new trading position with ATR-based risk management (1:2 RR)"""
        try:
            # حساب Stop Loss بناءً على ATR (1.5x ATR)
            atr_multiplier = 1.5
            sl_distance = atr * atr_multiplier
            
            if signal_type == "BUY":
                stop_loss_price = entry_price - sl_distance
                take_profit_price = entry_price + (sl_distance * 2)  # 1:2 RR
            else:  # SELL
                stop_loss_price = entry_price + sl_distance
                take_profit_price = entry_price - (sl_distance * 2)  # 1:2 RR
            
            # حساب حجم الصفقة بناءً على المخاطرة 1%
            risk_amount = self.current_capital * RISK_PER_TRADE
            risk_per_unit = abs(entry_price - stop_loss_price)
            position_size = risk_amount / risk_per_unit
            
            # حساب نسبة Stop Loss و Take Profit
            sl_pct = (sl_distance / entry_price) * 100
            tp_pct = sl_pct * 2  # 1:2 RR

            # Create position
            position = {
                'symbol': symbol,
                'type': signal_type,
                'entry_price': entry_price,
                'size': position_size,
                'original_size': position_size,
                'stop_loss': stop_loss_price,
                'take_profit': take_profit_price,
                'atr': atr,
                'sl_distance': sl_distance,
                'profit_taken': [],
                'timestamp': time.time()
            }

            self.open_positions[symbol] = position

            # Send notification
            message = (
                f"🎯 <b>New Position (ATR-Based)</b>\n\n"
                f"🔹 {symbol}\n"
                f"📈 Type: {signal_type}\n"
                f"💰 Entry: ${entry_price:.2f}\n"
                f"📊 Size: {position_size:.4f}\n"
                f"📉 ATR: ${atr:.2f}\n"
                f"🛑 Stop Loss: ${stop_loss_price:.2f} ({sl_pct:.2f}%)\n"
                f"🎯 Take Profit: ${take_profit_price:.2f} ({tp_pct:.2f}%)\n"
                f"📊 Risk/Reward: 1:2\n"
                f"🎯 Confidence: {confidence:.0f}%\n"
                f"⏰ {datetime.now().strftime('%H:%M:%S')}"
            )

            await self.telegram.send_message(message)
            print(f"✅ فتح صفقة: {symbol} {signal_type} @ ${entry_price:.2f} | SL: ${stop_loss_price:.2f} | TP: ${take_profit_price:.2f}")

        except Exception as e:
            print(f"خطأ في فتح الصفقة: {e}")

    async def manage_position(self, symbol: str, current_price: float):
        """Manage open position with ATR-based targets"""
        try:
            position = self.open_positions[symbol]
            entry_price = position['entry_price']
            signal_type = position['type']
            take_profit = position['take_profit']

            # Calculate PnL
            if signal_type == "BUY":
                pnl_pct = (current_price - entry_price) / entry_price
            else:
                pnl_pct = (entry_price - current_price) / entry_price

            # Check stop loss
            if ((signal_type == "BUY" and current_price <= position['stop_loss']) or
                (signal_type == "SELL" and current_price >= position['stop_loss'])):
                await self.close_position(symbol, current_price, "STOP_LOSS")
                return

            # Check take profit (1:2 RR target)
            if ((signal_type == "BUY" and current_price >= take_profit) or
                (signal_type == "SELL" and current_price <= take_profit)):
                await self.close_position(symbol, current_price, "TAKE_PROFIT")
                return

            # Partial profit at 50% of TP (1:1 RR)
            half_tp_distance = position['sl_distance']
            if signal_type == "BUY":
                half_tp_price = entry_price + half_tp_distance
                if current_price >= half_tp_price and 'half_profit_taken' not in position:
                    await self.take_partial_profit(symbol, current_price, 0.5)
                    position['half_profit_taken'] = True
                    # Move SL to breakeven
                    position['stop_loss'] = entry_price
            else:
                half_tp_price = entry_price - half_tp_distance
                if current_price <= half_tp_price and 'half_profit_taken' not in position:
                    await self.take_partial_profit(symbol, current_price, 0.5)
                    position['half_profit_taken'] = True
                    # Move SL to breakeven
                    position['stop_loss'] = entry_price

        except Exception as e:
            print(f"خطأ في إدارة الصفقة: {e}")

    async def take_partial_profit(self, symbol: str, current_price: float, level: float):
        """Take partial profit at 1:1 RR (50% of position)"""
        position = self.open_positions[symbol]
        partial_size = position['size'] * 0.5  # إغلاق 50% عند 1:1 RR
        position['size'] -= partial_size
        
        entry_price = position['entry_price']
        if position['type'] == "BUY":
            pnl_pct = (current_price - entry_price) / entry_price * 100
        else:
            pnl_pct = (entry_price - current_price) / entry_price * 100

        message = (
            f"💰 <b>Partial Profit (1:1 RR)</b>\n\n"
            f"🔹 {symbol}\n"
            f"📈 PnL: {pnl_pct:.2f}%\n"
            f"💰 Price: ${current_price:.2f}\n"
            f"📊 Closed: {partial_size:.4f} (50%)\n"
            f"📉 Remaining: {position['size']:.4f}\n"
            f"🛡️ SL moved to breakeven"
        )

        await self.telegram.send_message(message)
        print(f"💰 ربح جزئي: {symbol} @ 1:1 RR | SL → Breakeven")

    async def close_position(self, symbol: str, exit_price: float, reason: str):
        """Close position"""
        try:
            position = self.open_positions.pop(symbol)
            entry_price = position['entry_price']
            signal_type = position['type']

            # Calculate final PnL
            if signal_type == "BUY":
                pnl_pct = (exit_price - entry_price) / entry_price * 100
            else:
                pnl_pct = (entry_price - exit_price) / entry_price * 100

            # حساب قيمة الربح/الخسارة بالدولار
            pnl_amount = (position['original_size'] * entry_price * pnl_pct) / 100

            # تحديث رأس المال الحالي
            self.current_capital += pnl_amount

            # حساب ROI% التراكمي (التغير من رأس المال الأولي)
            roi_pct = ((self.current_capital - self.initial_capital) / self.initial_capital) * 100

            emoji = "🟢" if pnl_pct > 0 else "🔴"

            message = (
                f"{emoji} <b>Position Closed</b>\n\n"
                f"🔹 {symbol}\n"
                f"📈 Type: {signal_type}\n"
                f"💰 Entry: ${entry_price:.2f}\n"
                f"📉 Exit: ${exit_price:.2f}\n"
                f"📊 PnL: {pnl_pct:+.2f}%\n"
                f"💵 ROI%: {roi_pct:+.2f}%\n"
                f"🔚 Reason: {reason}\n"
                f"⏰ {datetime.now().strftime('%H:%M:%S')}"
            )

            await self.telegram.send_message(message)
            print(f"✅ إغلاق صفقة: {symbol} PnL: {pnl_pct:+.2f}%")

        except Exception as e:
            print(f"خطأ في إغلاق الصفقة: {e}")

    async def run(self):
        """Main bot loop"""
        self.running = True
        self.ws.start()

        await self.telegram.send_message(
            f"🐝 <b>BeezBot Started</b>\n\n"
            f"💰 Capital: ${self.capital:,.2f}\n"
            f"📊 Symbols: {len(SYMBOLS)}\n"
            f"🎯 Ready to trade!"
        )

        # Start HTTP server for health checks
        runner = web.AppRunner(self.app)
        await runner.setup()
        site = web.TCPSite(runner, '0.0.0.0', 5000)
        await site.start()
        print("✅ HTTP Server started on port 5000")

        # Start WebSocket tasks
        tasks = []
        for symbol in SYMBOLS:
            tasks.append(asyncio.create_task(
                self.ws.stream_ticker(symbol, self.analyze_symbol)
            ))
            tasks.append(asyncio.create_task(
                self.ws.stream_klines(symbol)
            ))

        try:
            await asyncio.gather(*tasks)
        except KeyboardInterrupt:
            print("\n🛑 إيقاف البوت...")
            self.ws.stop()
            await runner.cleanup()

# ============================================
# MAIN
# ============================================

async def main():
    bot = BeezBot()
    await bot.run()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n✅ تم إيقاف البوت")