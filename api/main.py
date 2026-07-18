import asyncio
import json
import os

import redis.asyncio as redis
import requests
from fastapi import FastAPI, Query
from fastapi.responses import FileResponse, JSONResponse
from sse_starlette.sse import EventSourceResponse
from fastapi.staticfiles import StaticFiles

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
MEILI_HTTP_ADDR = os.getenv("MEILI_HTTP_ADDR", "http://meilisearch:7700")
MEILI_MASTER_KEY = os.getenv("MEILI_MASTER_KEY", "masterKey123")

app = FastAPI()
app.mount("/static", StaticFiles(directory="static"), name="static")

def meili_headers():
    return {"Authorization": f"Bearer {MEILI_MASTER_KEY}"}

@app.get("/health")
def health():
    return {"status": "ok"}

@app.get("/")
def root():
    return FileResponse("static/index.html")

@app.get("/api/search")
def search(q: str = Query(default=""), category: str | None = None, in_stock: bool | None = None):
    filters = []
    if category:
        filters.append(f'category = "{category}"')
    if in_stock is not None:
        filters.append(f"in_stock = {str(in_stock).lower()}")

    payload = {
        "q": q,
        "filter": filters if filters else None,
        "limit": 20
    }
    r = requests.post(
        f"{MEILI_HTTP_ADDR}/indexes/products/search",
        headers={**meili_headers(), "Content-Type": "application/json"},
        json=payload,
        timeout=10
    )
    r.raise_for_status()
    return JSONResponse(r.json())

@app.get("/api/categories")
def categories():
    r = requests.post(
        f"{MEILI_HTTP_ADDR}/indexes/products/search",
        headers={**meili_headers(), "Content-Type": "application/json"},
        json={"q": "", "facets": ["category"], "limit": 0},
        timeout=10
    )
    r.raise_for_status()
    data = r.json()
    facet_distribution = data.get("facetDistribution", {})
    return {"categories": sorted(list(facet_distribution.get("category", {}).keys()))}

@app.get("/api/cdc-stream")
async def cdc_stream():
    client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    pubsub = client.pubsub()
    await pubsub.subscribe("cdc_events")

    async def event_generator():
        try:
            while True:
                message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=5.0)
                if message and message.get("data"):
                    yield {
                        "event": "cdc_event",
                        "data": message["data"]
                    }
                await asyncio.sleep(0.2)
        finally:
            await pubsub.unsubscribe("cdc_events")
            await pubsub.close()
            await client.close()

    return EventSourceResponse(event_generator())
