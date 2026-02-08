# RelayHook 🔁

A smart webhook relay API — receive, log, and fan-out webhooks to multiple destinations with automatic retries.

## Quick Start

pip install fastapi uvicorn aiosqlite httpx
python main.py

Server runs at http://localhost:8000
Interactive docs at http://localhost:8000/docs

## How It Works

1. Create an endpoint (your webhook inbox)
2. Add destinations (where webhooks get forwarded)
3. Send webhooks to your endpoint's unique URL
4. RelayHook fans out to all destinations, retries failures, and logs everything

## Features

- Fan-out: One webhook in → multiple destinations out
- Auto-retry: Failed deliveries retry 3x with exponential backoff (2s, 8s, 30s)
- Full logging: Every delivery attempt is logged with request/response data
- Any HTTP method: Supports GET, POST, PUT, PATCH, DELETE
- Toggle destinations: Enable/disable destinations without deleting them
- Stats dashboard: See success/failure rates per endpoint

## Tech Stack

- FastAPI — async Python web framework
- SQLite via aiosqlite — zero-config database
- httpx — async HTTP client for forwarding
- uvicorn — ASGI server