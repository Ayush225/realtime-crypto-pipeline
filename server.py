import os
import json
import asyncio
import redis
from fastapi import FastAPI, WebSocket
from fastapi.responses import HTMLResponse

r = redis.Redis(host='localhost', port=6379, decode_responses=True)

app = FastAPI()

with open("index.html") as f:
    html = f.read()

@app.get("/")
async def root():
    return HTMLResponse(html)

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    print("Browser connected")
    try:
        while True:
            prices = []
            for symbol in ["BTC", "ETH", "SOL"]:
                raw = r.get(f"price:{symbol}")
                if raw:
                    data = json.loads(raw)
                    prices.append(data)
            if prices:
                await websocket.send_json(prices)
            await asyncio.sleep(1)
    except Exception as e:
        print(f"Client disconnected: {e}")