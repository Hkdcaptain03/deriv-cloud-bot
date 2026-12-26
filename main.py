import asyncio
import json
import os
from contextlib import asynccontextmanager
import aiohttp
import websockets
from fastapi import FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

# --- ENVIRONMENT VARIABLES ---
APP_ID = os.getenv("DERIV_APP_ID", "1089")
API_TOKEN = os.getenv("DERIV_API_TOKEN", "YOUR_DEMO_API_TOKEN")
MOBILE_SECRET_KEY = os.getenv("MOBILE_SECRET_KEY", "change-this-secret-key")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")

WS_URL = f"wss://derivws.com{APP_ID}"


class SettingsUpdate(BaseModel):
    symbol: str
    stake: float
    max_daily_loss: float


class DerivCloudEngine:
    def __init__(self):
        self.symbol = "R_75"
        self.stake = 1.0
        self.duration = 5
        self.max_daily_loss = 10.0

        self.prices = []
        self.daily_pnl = 0.0
        self.balance = 0.0
        self.in_trade = False
        self.bot_enabled = True
        self.last_price = 0.0
        self.last_rsi = 50.0
        self.signal_text = "NEUTRAL"
        self.trade_logs = []
        self.ws = None

    async def send_telegram(self, text: str):
        if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
            return
        url = f"https://telegram.org{TELEGRAM_BOT_TOKEN}/sendMessage"
        async with aiohttp.ClientSession() as session:
            try:
                await session.post(url, json={"chat_id": TELEGRAM_CHAT_ID, "text": text})
            except Exception as e:
                print(f"Telegram error: {e}")

    def calculate_rsi(self, period: int = 14) -> float:
        if len(self.prices) < period + 1:
            return 50.0
        deltas = [self.prices[i] - self.prices[i - 1] for i in range(-period, 0)]
        gains = sum(d for d in deltas if d > 0) / period
        losses = sum(-d for d in deltas if d < 0) / period
        if losses == 0:
            return 100.0
        rs = gains / losses
        return round(100 - (100 / (1 + rs)), 2)

    def calculate_ema(self, period: int) -> float:
        if len(self.prices) < period:
            return self.prices[-1]
        k = 2 / (period + 1)
        ema = sum(self.prices[:period]) / period
        for price in self.prices[period:]:
            ema = (price * k) + (ema * (1 - k))
        return ema

    async def subscribe_symbol(self):
        if self.ws:
            self.prices = []
            await self.ws.send(json.dumps({"forget_all": "ticks"}))
            await self.ws.send(json.dumps({"ticks": self.symbol, "subscribe": 1}))

    async def run_forever(self):
        while True:
            try:
                async with websockets.connect(WS_URL, ping_interval=30) as ws:
                    self.ws = ws
                    await ws.send(json.dumps({"authorize": API_TOKEN}))
                    auth = json.loads(await ws.recv())
                    if "error" in auth:
                        raise RuntimeError(auth["error"]["message"])

                    self.balance = float(auth["authorize"]["balance"])
                    await self.send_telegram(f"🤖 Deriv AI Bot Online | Balance: ${self.balance:.2f}")

                    await ws.send(json.dumps({"ticks": self.symbol, "subscribe": 1}))
                    await ws.send(json.dumps({"proposal_open_contract": 1, "subscribe": 1}))

                    async for message in ws:
                        await self.handle_message(ws, json.loads(message))
            except Exception as e:
                print(f"Reconnecting: {e}")
                await asyncio.sleep(5)

    async def handle_message(self, ws, data: dict):
        msg_type = data.get("msg_type")

        if msg_type == "tick":
            quote = float(data["tick"]["quote"])
            self.last_price = quote
            self.prices.append(quote)
            if len(self.prices) > 40:
                self.prices.pop(0)
            self.last_rsi = self.calculate_rsi(14)
            await self.evaluate_strategy(ws)

        elif msg_type == "buy":
            if "error" in data:
                self.in_trade = False
                self.log_event(f"Error: {data['error']['message']}")
            else:
                cid = data["buy"]["contract_id"]
                self.log_event(f"{self.signal_text} #{cid} @ {self.last_price}")
                await self.send_telegram(f"📈 {self.signal_text} ({self.symbol}) @ {self.last_price}")

        elif msg_type == "proposal_open_contract":
            contract = data.get("proposal_open_contract", {})
            if contract.get("is_sold"):
                profit = float(contract.get("profit", 0))
                self.daily_pnl += profit
                self.balance += profit
                self.in_trade = False
                tag = "WIN ✅" if profit > 0 else "LOSS ❌"
                summary = f"{tag} {profit:+.2f} USD | PnL: {self.daily_pnl:+.2f}"
                self.log_event(summary)
                await self.send_telegram(summary)

    async def evaluate_strategy(self, ws):
        if len(self.prices) < 22:
            self.signal_text = "WARMING UP"
            return

        ema_fast = self.calculate_ema(9)
        ema_slow = self.calculate_ema(21)

        if ema_fast > ema_slow and 52 < self.last_rsi < 68:
            self.signal_text = "STRONG BUY"
            if self.bot_enabled and not self.in_trade:
                await self.execute_trade(ws, "CALL")
        elif ema_fast < ema_slow and 32 < self.last_rsi < 48:
            self.signal_text = "STRONG SELL"
            if self.bot_enabled and not self.in_trade:
                await self.execute_trade(ws, "PUT")
        else:
            self.signal_text = "NEUTRAL"

    async def execute_trade(self, ws, contract_type: str):
        if self.daily_pnl <= -self.max_daily_loss:
            self.bot_enabled = False
            await self.send_telegram("🛑 Max daily loss hit. Bot paused.")
            return

        self.in_trade = True
        payload = {
            "buy": 1,
            "price": self.stake,
            "parameters": {
                "amount": self.stake,
                "basis": "stake",
                "contract_type": contract_type,
                "currency": "USD",
                "duration": self.duration,
                "duration_unit": "t",
                "symbol": self.symbol,
            },
        }
        await ws.send(json.dumps(payload))

    def log_event(self, text: str):
        self.trade_logs.insert(0, text)
        self.trade_logs = self.trade_logs[:12]


engine = DerivCloudEngine()


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(engine.run_forever())
    yield
    task.cancel()


app = FastAPI(lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


def verify_key(x_api_key: str = Header(None)):
    if x_api_key != MOBILE_SECRET_KEY:
        raise HTTPException(status_code=401, detail="Invalid Mobile Secret Key")


@app.get("/status")
def get_status(x_api_key: str = Header(None)):
    verify_key(x_api_key)
    return {
        "symbol": engine.symbol,
        "price": engine.last_price,
        "history": engine.prices[-25:],
        "rsi": engine.last_rsi,
        "signal": engine.signal_text,
        "balance": round(engine.balance, 2),
        "daily_pnl": round(engine.daily_pnl, 2),
        "bot_enabled": engine.bot_enabled,
        "stake": engine.stake,
        "logs": engine.trade_logs,
    }


@app.post("/toggle")
def toggle_bot(x_api_key: str = Header(None)):
    verify_key(x_api_key)
    engine.bot_enabled = not engine.bot_enabled
    return {"bot_enabled": engine.bot_enabled}


@app.post("/settings")
async def update_settings(data: SettingsUpdate, x_api_key: str = Header(None)):
    verify_key(x_api_key)
    engine.stake = data.stake
    engine.max_daily_loss = data.max_daily_loss
    if data.symbol != engine.symbol:
        engine.symbol = data.symbol
        await engine.subscribe_symbol()
    return {"status": "updated"}
