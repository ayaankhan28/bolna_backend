

import asyncio
import json
import logging
from datetime import datetime, timezone
from contextlib import asynccontextmanager
from typing import AsyncGenerator

import feedparser
import httpx
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from sse_starlette.sse import EventSourceResponse

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@asynccontextmanager
async def lifespan(app: FastAPI):
    asyncio.create_task(_poll_feed())
    logger.info("Background feed watcher started.")
    yield

app = FastAPI(title="OpenAI Status Tracker", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


FEED_URL = "https://status.openai.com/feed.atom"
STATUS_API = "https://status.openai.com/api/v2/summary.json"
INCIDENTS_API = "https://status.openai.com/api/v2/incidents.json"

_feed_state = {
    "etag": None,
    "last_modified": None,
    "last_entry_id": None,
}


_subscribers: set[asyncio.Queue] = set()


def _now_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


async def _poll_feed() -> None:
    while True:
        try:
            headers: dict[str, str] = {}
            if _feed_state["etag"]:
                headers["If-None-Match"] = _feed_state["etag"]
            if _feed_state["last_modified"]:
                headers["If-Modified-Since"] = _feed_state["last_modified"]

            async with httpx.AsyncClient(timeout=15) as client:
                resp = await client.get(FEED_URL, headers=headers)

            if resp.status_code == 304:
                pass
            elif resp.status_code == 200:
                _feed_state["etag"] = resp.headers.get("ETag")
                _feed_state["last_modified"] = resp.headers.get("Last-Modified")

                feed = feedparser.parse(resp.text)
                if feed.entries:
                    latest = feed.entries[0]
                    if latest.id != _feed_state["last_entry_id"]:
                        _feed_state["last_entry_id"] = latest.id

                        timestamp = _now_str()
                        title: str = latest.get("title", "Unknown service")
                        summary: str = latest.get("summary", "No details available")

                        print(f"[{timestamp}] Product: {title}")
                        print(f"Status: {summary}\n")

                        event_payload = json.dumps(
                            {
                                "timestamp": timestamp,
                                "product": title,
                                "status": summary,
                                "id": latest.id,
                            }
                        )

                        dead: set[asyncio.Queue] = set()
                        for q in _subscribers:
                            try:
                                q.put_nowait(event_payload)
                            except asyncio.QueueFull:
                                dead.add(q)
                        _subscribers.difference_update(dead)
            else:
                logger.warning("Feed returned HTTP %s", resp.status_code)

        except Exception as exc:  
            logger.error("Feed poll error: %s", exc)

        await asyncio.sleep(10) 


@app.get("/api/status")
async def get_status():
    async with httpx.AsyncClient(timeout=10) as client:
        resp = await client.get(STATUS_API)
        resp.raise_for_status()
        return resp.json()


@app.get("/api/incidents")
async def get_incidents():
    async with httpx.AsyncClient(timeout=10) as client:
        resp = await client.get(INCIDENTS_API)
        resp.raise_for_status()
        return resp.json()



@app.get("/api/stream")
async def stream_events():
    queue: asyncio.Queue = asyncio.Queue(maxsize=50)
    _subscribers.add(queue)

    async def event_generator() -> AsyncGenerator:
        yield {"event": "connected", "data": json.dumps({"message": "Subscribed to OpenAI status feed"})}
        try:
            while True:
                try:
                    payload = await asyncio.wait_for(queue.get(), timeout=25)
                    yield {"event": "incident", "data": payload}
                except asyncio.TimeoutError:
                    yield {"event": "ping", "data": json.dumps({"ts": _now_str()})}
        except asyncio.CancelledError:
            pass
        finally:
            _subscribers.discard(queue)

    return EventSourceResponse(event_generator())
