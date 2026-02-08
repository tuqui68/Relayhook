from fastapi import FastAPI, Request, HTTPException, Depends
from fastapi.responses import JSONResponse
from pydantic import BaseModel, HttpUrl
from typing import Optional
import aiosqlite
import httpx
import uuid
import json
import asyncio
from datetime import datetime, timezone

DB_PATH = "relayhook.db"
MAX_RETRIES = 3
RETRY_DELAYS = [2, 8, 30]  # exponential-ish backoff in seconds


# ─── Database Setup ───────────────────────────────────────────────

_db_initialized = False

async def get_db():
    global _db_initialized
    db = await aiosqlite.connect(DB_PATH)
    db.row_factory = aiosqlite.Row
    if not _db_initialized:
        await db.executescript("""
            CREATE TABLE IF NOT EXISTS endpoints (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                slug TEXT UNIQUE NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS destinations (
                id TEXT PRIMARY KEY,
                endpoint_id TEXT NOT NULL,
                url TEXT NOT NULL,
                active INTEGER DEFAULT 1,
                created_at TEXT NOT NULL,
                FOREIGN KEY (endpoint_id) REFERENCES endpoints(id) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS logs (
                id TEXT PRIMARY KEY,
                endpoint_id TEXT NOT NULL,
                destination_id TEXT,
                destination_url TEXT,
                method TEXT,
                request_headers TEXT,
                request_body TEXT,
                response_status INTEGER,
                response_body TEXT,
                status TEXT NOT NULL,
                attempt INTEGER DEFAULT 1,
                created_at TEXT NOT NULL,
                FOREIGN KEY (endpoint_id) REFERENCES endpoints(id) ON DELETE CASCADE
            );
        """)
        await db.commit()
        _db_initialized = True
    return db


app = FastAPI(
    title="RelayHook",
    description="A smart webhook relay API — receive, log, and fan-out webhooks to multiple destinations.",
    version="1.0.0",
)


# ─── Pydantic Models ─────────────────────────────────────────────

class EndpointCreate(BaseModel):
    name: str

class DestinationCreate(BaseModel):
    url: str

class DestinationUpdate(BaseModel):
    url: Optional[str] = None
    active: Optional[bool] = None


# ─── Helper ───────────────────────────────────────────────────────

def now():
    return datetime.now(timezone.utc).isoformat()

def gen_id():
    return uuid.uuid4().hex[:12]

def gen_slug():
    return uuid.uuid4().hex[:8]


# ─── Endpoints (the relay inboxes) ───────────────────────────────

@app.post("/endpoints", tags=["Endpoints"])
async def create_endpoint(data: EndpointCreate):
    """Create a new webhook relay endpoint (inbox)."""
    db = await get_db()
    endpoint_id = gen_id()
    slug = gen_slug()
    await db.execute(
        "INSERT INTO endpoints (id, name, slug, created_at) VALUES (?, ?, ?, ?)",
        (endpoint_id, data.name, slug, now()),
    )
    await db.commit()
    await db.close()
    return {
        "id": endpoint_id,
        "name": data.name,
        "slug": slug,
        "receive_url": f"/hook/{slug}",
        "created_at": now(),
    }


@app.get("/endpoints", tags=["Endpoints"])
async def list_endpoints():
    """List all relay endpoints."""
    db = await get_db()
    rows = await db.execute_fetchall("SELECT * FROM endpoints ORDER BY created_at DESC")
    await db.close()
    return [dict(r) for r in rows]


@app.get("/endpoints/{endpoint_id}", tags=["Endpoints"])
async def get_endpoint(endpoint_id: str):
    """Get details of a specific endpoint and its destinations."""
    db = await get_db()
    row = await db.execute_fetchall("SELECT * FROM endpoints WHERE id = ?", (endpoint_id,))
    if not row:
        await db.close()
        raise HTTPException(404, "Endpoint not found")
    destinations = await db.execute_fetchall(
        "SELECT * FROM destinations WHERE endpoint_id = ?", (endpoint_id,)
    )
    await db.close()
    return {**dict(row[0]), "destinations": [dict(d) for d in destinations]}


@app.delete("/endpoints/{endpoint_id}", tags=["Endpoints"])
async def delete_endpoint(endpoint_id: str):
    """Delete an endpoint and all its destinations/logs."""
    db = await get_db()
    await db.execute("DELETE FROM logs WHERE endpoint_id = ?", (endpoint_id,))
    await db.execute("DELETE FROM destinations WHERE endpoint_id = ?", (endpoint_id,))
    await db.execute("DELETE FROM endpoints WHERE id = ?", (endpoint_id,))
    await db.commit()
    await db.close()
    return {"deleted": True}


# ─── Destinations ─────────────────────────────────────────────────

@app.post("/endpoints/{endpoint_id}/destinations", tags=["Destinations"])
async def add_destination(endpoint_id: str, data: DestinationCreate):
    """Add a forwarding destination to an endpoint."""
    db = await get_db()
    row = await db.execute_fetchall("SELECT * FROM endpoints WHERE id = ?", (endpoint_id,))
    if not row:
        await db.close()
        raise HTTPException(404, "Endpoint not found")
    dest_id = gen_id()
    await db.execute(
        "INSERT INTO destinations (id, endpoint_id, url, created_at) VALUES (?, ?, ?, ?)",
        (dest_id, endpoint_id, data.url, now()),
    )
    await db.commit()
    await db.close()
    return {"id": dest_id, "endpoint_id": endpoint_id, "url": data.url, "active": True}


@app.patch("/endpoints/{endpoint_id}/destinations/{dest_id}", tags=["Destinations"])
async def update_destination(endpoint_id: str, dest_id: str, data: DestinationUpdate):
    """Update a destination (change URL or toggle active/inactive)."""
    db = await get_db()
    updates = []
    values = []
    if data.url is not None:
        updates.append("url = ?")
        values.append(data.url)
    if data.active is not None:
        updates.append("active = ?")
        values.append(1 if data.active else 0)
    if not updates:
        await db.close()
        raise HTTPException(400, "Nothing to update")
    values.extend([dest_id, endpoint_id])
    await db.execute(
        f"UPDATE destinations SET {', '.join(updates)} WHERE id = ? AND endpoint_id = ?",
        values,
    )
    await db.commit()
    await db.close()
    return {"updated": True}


@app.delete("/endpoints/{endpoint_id}/destinations/{dest_id}", tags=["Destinations"])
async def remove_destination(endpoint_id: str, dest_id: str):
    """Remove a destination from an endpoint."""
    db = await get_db()
    await db.execute(
        "DELETE FROM destinations WHERE id = ? AND endpoint_id = ?", (dest_id, endpoint_id)
    )
    await db.commit()
    await db.close()
    return {"deleted": True}


# ─── The Webhook Receiver ────────────────────────────────────────

@app.api_route("/hook/{slug}", methods=["GET", "POST", "PUT", "PATCH", "DELETE"], tags=["Webhook"])
async def receive_webhook(slug: str, request: Request):
    """
    The main entry point. Any service sends a webhook here,
    and RelayHook fans it out to all active destinations.
    """
    db = await get_db()

    # Find the endpoint by slug
    rows = await db.execute_fetchall("SELECT * FROM endpoints WHERE slug = ?", (slug,))
    if not rows:
        await db.close()
        raise HTTPException(404, "Webhook endpoint not found")

    endpoint = dict(rows[0])
    endpoint_id = endpoint["id"]

    # Parse incoming request
    body = await request.body()
    body_str = body.decode("utf-8", errors="replace")
    headers = dict(request.headers)

    # Get active destinations
    destinations = await db.execute_fetchall(
        "SELECT * FROM destinations WHERE endpoint_id = ? AND active = 1", (endpoint_id,)
    )

    if not destinations:
        # Log the received hook even with no destinations
        log_id = gen_id()
        await db.execute(
            """INSERT INTO logs (id, endpoint_id, method, request_headers, request_body, status, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (log_id, endpoint_id, request.method, json.dumps(headers), body_str, "no_destinations", now()),
        )
        await db.commit()
        await db.close()
        return {"received": True, "forwarded_to": 0, "message": "No active destinations configured"}

    await db.close()

    # Fan out to all destinations
    results = await fan_out(endpoint_id, request.method, headers, body_str, body, destinations)

    return {
        "received": True,
        "forwarded_to": len(destinations),
        "results": results,
    }


async def fan_out(endpoint_id, method, headers, body_str, body_bytes, destinations):
    """Forward the webhook to all destinations with retry logic."""
    results = []

    async with httpx.AsyncClient(timeout=10.0) as client:
        for dest in destinations:
            dest = dict(dest)
            dest_id = dest["id"]
            dest_url = dest["url"]

            # Build forwarding headers (skip hop-by-hop headers)
            skip = {"host", "content-length", "transfer-encoding", "connection"}
            forward_headers = {k: v for k, v in headers.items() if k.lower() not in skip}

            result = await deliver_with_retry(
                client, endpoint_id, dest_id, dest_url, method, forward_headers, body_str, body_bytes
            )
            results.append(result)

    return results


async def deliver_with_retry(client, endpoint_id, dest_id, dest_url, method, headers, body_str, body_bytes):
    """Attempt delivery with exponential backoff retries."""
    for attempt in range(1, MAX_RETRIES + 1):
        log_id = gen_id()
        try:
            response = await client.request(method, dest_url, headers=headers, content=body_bytes)

            status = "success" if response.status_code < 400 else "failed"
            resp_body = response.text[:2000]  # cap logged response

            db = await get_db()
            await db.execute(
                """INSERT INTO logs (id, endpoint_id, destination_id, destination_url, method,
                   request_headers, request_body, response_status, response_body, status, attempt, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (log_id, endpoint_id, dest_id, dest_url, method,
                 json.dumps(headers), body_str, response.status_code, resp_body, status, attempt, now()),
            )
            await db.commit()
            await db.close()

            if status == "success":
                return {"destination": dest_url, "status": "success", "code": response.status_code, "attempt": attempt}

            # If server error (5xx), retry
            if response.status_code >= 500 and attempt < MAX_RETRIES:
                await asyncio.sleep(RETRY_DELAYS[attempt - 1])
                continue

            return {"destination": dest_url, "status": "failed", "code": response.status_code, "attempt": attempt}

        except Exception as e:
            db = await get_db()
            await db.execute(
                """INSERT INTO logs (id, endpoint_id, destination_id, destination_url, method,
                   request_headers, request_body, response_body, status, attempt, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (log_id, endpoint_id, dest_id, dest_url, method,
                 json.dumps(headers), body_str, str(e)[:2000], "error", attempt, now()),
            )
            await db.commit()
            await db.close()

            if attempt < MAX_RETRIES:
                await asyncio.sleep(RETRY_DELAYS[attempt - 1])
                continue

            return {"destination": dest_url, "status": "error", "error": str(e), "attempt": attempt}


# ─── Logs ─────────────────────────────────────────────────────────

@app.get("/endpoints/{endpoint_id}/logs", tags=["Logs"])
async def get_logs(endpoint_id: str, limit: int = 50):
    """Get delivery logs for an endpoint."""
    db = await get_db()
    rows = await db.execute_fetchall(
        "SELECT * FROM logs WHERE endpoint_id = ? ORDER BY created_at DESC LIMIT ?",
        (endpoint_id, limit),
    )
    await db.close()
    return [dict(r) for r in rows]


@app.get("/endpoints/{endpoint_id}/logs/stats", tags=["Logs"])
async def get_log_stats(endpoint_id: str):
    """Get delivery stats for an endpoint."""
    db = await get_db()
    total = await db.execute_fetchall(
        "SELECT COUNT(*) as count FROM logs WHERE endpoint_id = ?", (endpoint_id,)
    )
    success = await db.execute_fetchall(
        "SELECT COUNT(*) as count FROM logs WHERE endpoint_id = ? AND status = 'success'", (endpoint_id,)
    )
    failed = await db.execute_fetchall(
        "SELECT COUNT(*) as count FROM logs WHERE endpoint_id = ? AND status = 'failed'", (endpoint_id,)
    )
    errors = await db.execute_fetchall(
        "SELECT COUNT(*) as count FROM logs WHERE endpoint_id = ? AND status = 'error'", (endpoint_id,)
    )
    await db.close()
    return {
        "total": total[0]["count"],
        "success": success[0]["count"],
        "failed": failed[0]["count"],
        "errors": errors[0]["count"],
    }


# ─── Health ───────────────────────────────────────────────────────

@app.get("/health", tags=["System"])
async def health():
    return {"status": "ok", "service": "RelayHook", "version": "1.0.0"}


# ─── Run ──────────────────────────────────────────────────────────

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)