import psycopg2
from sink import DSN, Sink

sink = Sink(on_wait=lambda: None)
db = psycopg2.connect(DSN)
db.autocommit = True
stuck = set()

with db.cursor() as c:
    c.execute("SELECT id, key, version, op, data FROM dlq ORDER BY version, id")
    for row_id, key, version, op, data in c.fetchall():
        if key in stuck:
            continue  # never skip ahead of a failed change
        result = sink._send([(version, [(key, op, data)])])[0]
        if isinstance(result, Exception):
            stuck.add(key)
            print("Still failing:", key, result)
        else:
            c.execute("DELETE FROM dlq WHERE id = %s", (row_id,))
            print("Replayed:", key, op, result)