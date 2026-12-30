import asyncio
import time
import psycopg2
import os
from psycopg2.extras import LogicalReplicationConnection
from decoder import Decoder
from sink import Sink

DSN = os.getenv("PG_DSN", "host=localhost port=5433 dbname=postgres user=postgres password=pass")
SLOT = "cdc_slot"
QUEUE_SIZE = 1000
BATCH_SIZE = 100
state = {"lsn": 0}  # last fully written transaction

async def read(cur, queue):
    decoder = Decoder()
    sent, last_status, paused = 0, time.time(), False
    while True:
        if queue.full():
            if not paused:
                print("Queue full, pausing reads")
            paused = True
            await asyncio.sleep(0.1)
        else:
            paused = False
            msg = cur.read_message()
            if msg:
                event = decoder.decode(msg.payload)
                if event:
                    queue.put_nowait(event)
                await asyncio.sleep(0)  # give the writer a turn
            else:
                await asyncio.sleep(0.01)
        if state["lsn"] != sent or time.time() - last_status > 10:
            cur.send_feedback(flush_lsn=state["lsn"], force=True)
            sent, last_status = state["lsn"], time.time()

async def write(sink, queue):
    while True:
        batch = [await queue.get()]
        while len(batch) < BATCH_SIZE and not queue.empty():
            batch.append(queue.get_nowait())
        changes = [e for e in batch if e["op"] != "commit"]
        if changes:
            failed = await asyncio.to_thread(sink.apply_batch, changes)
            print(f"batch of {len(changes)}, {failed} sent to DLQ")
        commits = [e for e in batch if e["op"] == "commit"]
        if commits:  # confirm only after the whole batch is handled
            state["lsn"] = commits[-1]["end_lsn"]

async def main():
    conn = psycopg2.connect(DSN, connection_factory=LogicalReplicationConnection)
    cur = conn.cursor()
    try:
        cur.create_replication_slot(SLOT, output_plugin="pgoutput")
    except psycopg2.errors.DuplicateObject:
        pass
    cur.start_replication(slot_name=SLOT, decode=False,
        options={"proto_version": "1", "publication_names": "cdc_pub"})
    print("Listening...")
    queue = asyncio.Queue(maxsize=QUEUE_SIZE)
    sink = Sink(on_wait=lambda: None)  # read() now sends the status updates
    await asyncio.gather(read(cur, queue), write(sink, queue))

asyncio.run(main())