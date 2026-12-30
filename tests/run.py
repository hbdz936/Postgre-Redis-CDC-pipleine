import atexit, random, statistics, subprocess, sys, time
from pathlib import Path
import psycopg2
import redis

READER = Path(__file__).parent.parent / "pipeline" / "reader.py"
db = psycopg2.connect("host=localhost port=5433 dbname=postgres user=postgres password=pass")
db.autocommit = True
cur = db.cursor()
r = redis.Redis(port=6379, decode_responses=True)

def start():
    p = subprocess.Popen([sys.executable, str(READER)], stdout=subprocess.DEVNULL)
    atexit.register(p.kill)
    return p

def stop(p):
    p.kill()  # hard kill, like a crash
    p.wait()
    time.sleep(2)

def wait_for(check, pause=0.001):
    deadline = time.time() + 180
    while not check():
        if time.time() > deadline:
            sys.exit("FAILED: timed out")
        time.sleep(pause)

def insert(i):
    cur.execute("INSERT INTO products VALUES (%s, 'test', 1)", (i,))

def mismatches(ids):
    cur.execute("SELECT id, price FROM products WHERE id BETWEEN %s AND %s", (ids[0], ids[-1]))
    rows = dict(cur.fetchall())
    pipe = r.pipeline()
    for i in ids:
        pipe.hgetall(f"products:{i}")
    return sum(
        h.get("price") != str(rows[i]) if i in rows else h.get("_deleted") != "1"
        for i, h in zip(ids, pipe.execute()))

base = (int(time.time()) % 200_000) * 10_000  # fresh ids on every run

# 1. Crash test
ids = range(base, base + 2000)
p = start()
for n, i in enumerate(ids):
    if n == 1000:
        wait_for(lambda: r.exists(f"products:{base}"))  # reader is working
        stop(p)
    insert(i)
cur.execute("UPDATE products SET price = 2 WHERE id BETWEEN %s AND %s", (base, base + 499))
cur.execute("DELETE FROM products WHERE id BETWEEN %s AND %s", (base + 500, base + 599))
p = start()
wait_for(lambda: mismatches(ids) == 0, pause=0.5)
print("Crash test PASSED: Redis matches Postgres")
stop(p)

# 2. Throughput: clear a backlog of 10,000 rows
ids = range(base + 2000, base + 12000)
cur.execute("INSERT INTO products SELECT g, 'bench', 1 FROM generate_series(%s, %s) g",
            (ids[0], ids[-1]))
p = start()
wait_for(lambda: r.exists(f"products:{ids[0]}"))
t0 = time.perf_counter()
wait_for(lambda: r.exists(f"products:{ids[-1]}"))
print(f"Throughput: {(len(ids) - 1) / (time.perf_counter() - t0):.0f} events/sec")

# 3. Latency: commit to visible in Redis
delays = []
for i in range(base + 12000, base + 12200):
    insert(i)
    t0 = time.perf_counter()
    wait_for(lambda: r.exists(f"products:{i}"))
    delays.append((time.perf_counter() - t0) * 1000)
    time.sleep(random.uniform(0, 0.1))
delays.sort()
print(f"Latency: median {statistics.median(delays):.1f} ms, p95 {delays[189]:.1f} ms")
stop(p)