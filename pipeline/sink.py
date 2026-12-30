import time
import psycopg2
from psycopg2.extras import Json
import redis
import os

LUA = """
local v = redis.call('HGET', KEYS[1], '_ver')
if v and ARGV[1] <= v then return 'IGNORED' end

if ARGV[2] == 'delete' then
  redis.call('DEL', KEYS[1])
  redis.call('HSET', KEYS[1], '_ver', ARGV[1], '_deleted', '1')
  return 'DELETED'
end

if redis.call('HEXISTS', KEYS[1], '_deleted') == 1 then
  redis.call('DEL', KEYS[1])
end
redis.call('HSET', KEYS[1], '_ver', ARGV[1])
for i = 3, #ARGV, 3 do
  if ARGV[i+1] == '1' then
    redis.call('HDEL', KEYS[1], ARGV[i])
  else
    redis.call('HSET', KEYS[1], ARGV[i], ARGV[i+2])
  end
end
return 'APPLIED'
"""

DSN = os.getenv("PG_DSN", "host=localhost port=5433 dbname=postgres user=postgres password=pass")
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
TEMPORARY = (redis.ConnectionError, redis.TimeoutError,
             redis.exceptions.OutOfMemoryError)

class Sink:
    def __init__(self, on_wait):
        self.redis = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)
        self.script = self.redis.register_script(LUA)
        self.on_wait = on_wait
        self.db = psycopg2.connect(DSN)
        self.db.autocommit = True
        with self.db.cursor() as c:
            c.execute("SELECT DISTINCT key FROM dlq")
            self.blocked = {row[0] for row in c.fetchall()}
    def apply_batch(self, events):
        failed, chunk, seen = 0, [], set()
        for event in events:
            names = {name for name, _, _ in self._changes(event)}
            if names & seen:  # key repeats: send what we have first
                failed += self._apply_unique(chunk)
                chunk, seen = [], set()
            chunk.append(event)
            seen |= names
        failed += self._apply_unique(chunk)
        try:
            self.redis.incrby("stats:events", len(events))
        except redis.RedisError:
            pass
        return failed
    
    def _apply_unique(self, events):
        todo, failed = [], 0
        for event in events:
            changes = self._changes(event)
            if any(name in self.blocked for name, _, _ in changes):
                self._dlq(changes, event["version"], "held: earlier change failed")
                failed += 1
            else:
                todo.append((event["version"], changes))

        results = iter(self._send(todo))
        for version, changes in todo:  # in order
            mine = [next(results) for _ in changes]
            error = next((x for x in mine if isinstance(x, Exception)), None)
            if any(name in self.blocked for name, _, _ in changes):
                self._dlq(changes, version, "held: earlier change failed")
                failed += 1
            elif error:
                self._dlq(changes, version, str(error))
                failed += 1
        return failed

    def _changes(self, event):
        table = event["table"]
        changes = []
        if "old_key" in event:
            changes.append((":".join([table, *event["old_key"].values()]), "delete", None))
        name = ":".join([table, *event["key"].values()])
        changes.append((name, event["op"], event["data"]))
        return changes

    def _send(self, todo):
        delay = 1
        while True:
            try:
                pipe = self.redis.pipeline(transaction=False)
                for version, changes in todo:
                    for name, op, data in changes:
                        args = [version, op]
                        for column, value in (data or {}).items():
                            args += [column, "1" if value is None else "0", value or ""]
                        self.script(keys=[name], args=args, client=pipe)
                results = pipe.execute(raise_on_error=False)
                for x in results:
                    if isinstance(x, TEMPORARY):
                        raise x
                return results
            except TEMPORARY:
                print(f"Redis unavailable, retrying in {delay}s")
                self.on_wait()
                time.sleep(delay)
                delay = min(delay * 2, 10)

    def _dlq(self, changes, version, error):
        with self.db.cursor() as c:
            for name, op, data in changes:
                c.execute(
                    "INSERT INTO dlq (key, version, op, data, error) "
                    "VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
                    (name, version, op, Json(data), error))
                self.blocked.add(name)