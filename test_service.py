from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event
import pytest
from localdb import cluster, connect, initialize
from service import app_for, enqueue, run_one, simulated_provider, pump


@pytest.fixture(scope='session')
def dsn():
    with cluster() as url, connect(url) as db:
        initialize(db)
        yield url


@pytest.fixture(autouse=True)
def db(dsn):
    with connect(dsn) as conn:
        conn.execute('TRUNCATE receipts, outbox, streams')
        yield conn


@pytest.fixture
def client(dsn):
    return app_for(dsn).test_client()


def snapshot(n=1, stream='A'):
    return dict(event_id=f'{stream}-{n}', stream_id=stream, version=n, message='ready')


def states(db):
    return {r['event_id']:r['state'] for r in db.execute('SELECT * FROM outbox')}


def receipts(db):
    return {r['event_id'] for r in db.execute('SELECT * FROM receipts')}


def test_api(client, db, dsn):
    assert client.get('/events/A-1').status_code == 404
    assert client.post('/events', json=snapshot()).status_code == 202
    assert client.post('/events', json=snapshot()).status_code == 200
    assert client.post('/events', json=dict(snapshot(), message='changed')).status_code == 409
    assert client.post('/events', json=dict(snapshot(), event_id='other')).status_code == 409
    assert client.post('/events', json=dict(snapshot(), stream_id='B')).status_code == 409
    assert db.execute('SELECT count(*) AS n FROM streams').fetchone()['n'] == 1
    with connect(dsn) as provider:
        assert run_one(db, simulated_provider(provider))
    assert client.get('/events/A-1').json == dict(event_id='A-1', state='sent', attempts=1)
    assert client.post('/events', json=snapshot()).json['state'] == 'sent'
    assert not run_one(db, pytest.fail)


@pytest.mark.parametrize('patch', [dict(version=True), dict(version=0), dict(version=2**63),
                                   dict(message='é'*2049), dict(message='\x00'), dict(event_id='!'),
                                   dict(extra='x')])
def test_bad_input(client, db, patch):
    assert client.post('/events', json={**snapshot(), **patch}).status_code == 400
    assert states(db) == {}


def test_limits(client):
    assert client.post('/events', json=dict(snapshot(), message='é'*2048)).status_code == 202
    assert client.post('/events', json=dict(snapshot(), message='a'*33000)).status_code == 413


def test_late_and_superseded(db, dsn):
    for n in [2, 4, 1, 3, 4]:
        enqueue(db, snapshot(n))
    with connect(dsn) as provider:
        assert run_one(db, simulated_provider(provider))
        assert not run_one(db, simulated_provider(provider))
    assert receipts(db) == {'A-4'}
    assert states(db) == {f'A-{n}': 'sent' if n == 4 else 'superseded' for n in range(1,5)}


def fail(_):
    raise TimeoutError


def force_due(db):
    db.execute("UPDATE outbox SET due_at=now() WHERE state='queued'")


def test_backoff_dead_letter_and_isolation(db):
    enqueue(db, snapshot())
    enqueue(db, snapshot(stream='B'))
    for n in range(1,5):
        before = db.execute('SELECT clock_timestamp() AS t').fetchone()['t']
        assert run_one(db, fail)
        row = db.execute("SELECT * FROM outbox WHERE event_id='A-1'").fetchone()
        assert row['attempts'] == n
        if n == 1:
            assert run_one(db, lambda job: None)
            assert states(db)['B-1'] == 'sent'
        if n < 4:
            assert (row['due_at']-before).total_seconds() >= 2**(n-1)
            assert not run_one(db, pytest.fail)
            force_due(db)
    assert states(db)['A-1'] == 'dead'
    assert not run_one(db, pytest.fail)


def test_recovery(db, dsn):
    enqueue(db, snapshot())
    run_one(db, fail)
    force_due(db)
    with connect(dsn) as provider:
        run_one(db, simulated_provider(provider))
    assert receipts(db) == {'A-1'}
    assert states(db)['A-1'] == 'sent'


def test_interrupted_after_acceptance(db, dsn):
    enqueue(db, snapshot())
    with connect(dsn) as provider:
        send = simulated_provider(provider)
        def interrupt(job):
            send(job)
            raise RuntimeError('lost worker before commit')
        with connect(dsn) as worker, pytest.raises(RuntimeError):
            run_one(worker, interrupt)
        assert receipts(db) == {'A-1'} and states(db)['A-1'] == 'queued'
        assert run_one(db, send)
        assert states(db)['A-1'] == 'sent'
        assert db.execute('SELECT count(*) AS n FROM receipts').fetchone()['n'] == 1


def test_locked_job_does_not_block_others(db, dsn):
    enqueue(db, snapshot())
    enqueue(db, snapshot(stream='B'))
    with connect(dsn) as other, connect(dsn) as provider:
        def nested(job):
            assert job['stream_id'] == 'A'
            assert run_one(other, simulated_provider(provider))
            assert receipts(other) == {'B-1'}
            simulated_provider(provider)(job)
        assert run_one(db, nested)
        assert receipts(db) == {'A-1', 'B-1'}


def test_concurrent_submission(dsn, db):
    gate = Barrier(8, timeout=10)
    def submit(_):
        with connect(dsn) as conn:
            gate.wait()
            return enqueue(conn, snapshot())[1]
    with ThreadPoolExecutor(max_workers=8) as pool:
        assert sorted(pool.map(submit, range(8))) == [200]*7+[202]
    assert states(db) == {'A-1':'queued'}


def test_async_worker(dsn, db, client):
    stop = Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(pump, dsn, stop)
        try:
            assert client.post('/events', json=snapshot()).status_code == 202
            for _ in range(100):
                if states(db).get('A-1') == 'sent':
                    break
                stop.wait(0.02)
            assert states(db) == {'A-1':'sent'}
        finally:
            stop.set()
            future.result()


def test_new_version_cancels_pending_retry(db, dsn):
    enqueue(db, snapshot(1))
    run_one(db, fail)
    enqueue(db, snapshot(2))
    force_due(db)
    with connect(dsn) as provider:
        assert run_one(db, simulated_provider(provider))
        assert not run_one(db, simulated_provider(provider))
    assert receipts(db) == {'A-2'}
    assert states(db) == {'A-1':'superseded', 'A-2':'sent'}


def test_already_sent_cannot_be_retracted(db, dsn):
    with connect(dsn) as provider:
        for n in (2, 1, 3):
            enqueue(db, snapshot(n))
            run_one(db, simulated_provider(provider))
    assert receipts(db) == {'A-2', 'A-3'}
    assert states(db)['A-1'] == 'superseded'
