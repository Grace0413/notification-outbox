from concurrent.futures import ThreadPoolExecutor
from threading import Event
from localdb import cluster, connect, initialize
from service import app_for, pump

if __name__ == '__main__':
    with cluster() as dsn, ThreadPoolExecutor(max_workers=2) as pool:
        with connect(dsn) as db:
            initialize(db)
        stop = Event()
        workers = [pool.submit(pump, dsn, stop) for _ in range(2)]
        try:
            app_for(dsn).run(host='127.0.0.1', port=5055, use_reloader=False)
        finally:
            stop.set()
            for future in workers:
                future.result()
