import asyncio
from pathlib import Path
import psycopg2
import redis
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
import os

app = FastAPI()
db = psycopg2.connect(os.getenv("PG_DSN", "host=localhost port=5433 dbname=postgres user=postgres password=pass"))
db.autocommit = True
r = redis.Redis(host=os.getenv("REDIS_HOST", "localhost"), port=6379,
                decode_responses=True, socket_timeout=1)
watched = {1, 3, 4, 20}  # product ids shown on the page

def sql(query, args=()):
    with db.cursor() as c:
        c.execute(query, args)
        return c.fetchall() if c.description else []

def compare(pid, row, failed, redis_up):
    cached, note = {}, None
    if redis_up:
        try:
            cached = r.hgetall(f"products:{pid}")
        except redis.ResponseError:
            note = "Wrong type"
    deleted = cached.get("_deleted") == "1"
    if row is None:
        same = not cached or deleted
    else:
        name, price = row
        same = (not deleted and cached.get("name") == name
                and cached.get("price") == (None if price is None else str(price)))
    if f"products:{pid}" in failed:
        status = "Failed"
    elif not redis_up:
        status = "Redis down"
    else:
        status = "In sync" if same and not note else "Waiting"
    in_redis = note or ("Deleted" if deleted else
                        f"{cached.get('name')}, {cached.get('price')}" if cached else "None")
    return {"id": pid, "postgres": f"{row[0]}, {row[1]}" if row else "None",
            "redis": in_redis if redis_up else "Unavailable", "status": status}

def snapshot():
    rows = {i: (n, p) for i, n, p in sql(
        "SELECT id, name, price FROM products WHERE id = ANY(%s)", (list(watched),))}
    slot = sql("""SELECT active, pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint
                  FROM pg_replication_slots WHERE slot_name = 'cdc_slot'""")
    failed = {k for (k,) in sql("SELECT key FROM dlq")}
    try:
        handled, redis_up = int(r.get("stats:events") or 0), True
    except (redis.ConnectionError, redis.TimeoutError):
        handled, redis_up = None, False
    return {
        "running": bool(slot and slot[0][0]),
        "lag": slot[0][1] if slot else 0,
        "handled": handled,
        "redis_up": redis_up,
        "rows": [compare(i, rows.get(i), failed, redis_up) for i in sorted(watched)],
        "dlq": sql("SELECT key, op, error FROM dlq ORDER BY id DESC LIMIT 5"),
    }

@app.get("/")
def page():
    return FileResponse(Path(__file__).parent / "index.html")

@app.post("/save")
def save(id: int, name: str, price: int):
    sql("""INSERT INTO products VALUES (%s, %s, %s)
           ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, price = EXCLUDED.price""",
        (id, name, price))
    watched.add(id)

@app.post("/delete")
def delete(id: int):
    sql("DELETE FROM products WHERE id = %s", (id,))
    watched.add(id)

@app.websocket("/ws")
async def ws(socket: WebSocket):
    await socket.accept()
    try:
        while True:
            await socket.send_json(await asyncio.to_thread(snapshot))
            await asyncio.sleep(1)
    except (WebSocketDisconnect, RuntimeError):
        pass