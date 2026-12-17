"""Seeded, finite batches. Ingestion ends before dispatch starts."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
from random import Random
from threading import Barrier
from localdb import cluster, connect, initialize
from service import enqueue, run_one, simulated_provider


def replay(dsn, streams):
    batch = [dict(event_id=f'{i}-{v}', stream_id=str(i), version=v, message=f'status {v}')
             for i in range(streams) for v in range(1,6)] * 2
    Random(42).shuffle(batch)
    gate = Barrier(4, timeout=20)

    def submit(part):
        with connect(dsn) as db:
            gate.wait()
            for row in part:
                _, status = enqueue(db, row)
                assert status in (200, 202)

    def drain(_):
        with connect(dsn) as db, connect(dsn) as provider:
            gate.wait()
            n = 0
            while run_one(db, simulated_provider(provider)):
                n += 1
            return n

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(submit, [batch[i::4] for i in range(4)]))
        counts = list(pool.map(drain, range(4)))
    with connect(dsn) as db:
        records = db.execute('SELECT * FROM outbox').fetchall()
        states = Counter(r['state'] for r in records)
        actual = {r['event_id'] for r in db.execute('SELECT * FROM receipts')}
        expected = {f'{i}-5' for i in range(streams)}
        assert actual == expected and sum(counts) == streams
        assert states == {'sent': streams, 'superseded': 4*streams}
        assert all(r['attempts'] == int(r['version'] == 5) for r in records)
        return dict(postgres=db.info.server_version, submissions=len(batch), unique_events=len(records),
                    duplicates=len(batch)-len(records), streams=streams, workers=len(counts),
                    **states, receipts=len(actual), unexpected_receipts=len(actual-expected),
                    missing_receipts=len(expected-actual))


if __name__ == '__main__':
    results = []
    for n in [100, 1000]:
        with cluster() as url, connect(url) as db:
            initialize(db)
            results.append(replay(url, n))
    print(json.dumps(results, indent=2))
