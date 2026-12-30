import sys
import psycopg2
import redis
from sink import DSN, REDIS_HOST

# Write only if the key is missing, with the oldest possible version
LUA = """
if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
redis.call('HSET', KEYS[1], '_ver', '0000000000000000000000', unpack(ARGV))
return 1
"""

r = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)
script = r.register_script(LUA)
db = psycopg2.connect(DSN)

with db.cursor() as c:
    c.execute("SELECT 1 FROM pg_replication_slots WHERE slot_name = 'cdc_slot'")
    if not c.fetchone():
        sys.exit("Start the pipeline first, so changes made during the snapshot are captured.")

added = 0
with db.cursor(name="snapshot") as c:  # reads in chunks, not all at once
    c.execute("SELECT id::text, name, price::text FROM products")
    while rows := c.fetchmany(500):
        pipe = r.pipeline(transaction=False)
        for pid, name, price in rows:
            fields = []
            for column, value in (("id", pid), ("name", name), ("price", price)):
                if value is not None:
                    fields += [column, value]
            script(keys=[f"products:{pid}"], args=fields, client=pipe)
        added += sum(pipe.execute())

print(f"Snapshot done: {added} missing rows added")