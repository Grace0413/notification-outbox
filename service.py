"""Synthetic snapshot notifications. A stream identifies one recipient/topic."""
import re
from flask import Flask, request
from localdb import connect

FIELDS = ('event_id', 'stream_id', 'version', 'message')
MAX_ATTEMPTS = 4


def valid(data):
    if not isinstance(data, dict) or set(data) != set(FIELDS):
        return False
    for key in ('event_id', 'stream_id'):
        if not isinstance(data[key], str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,80}', data[key]):
            return False
    version, message = data['version'], data['message']
    if type(version) is not int or not 0 < version < 2**63:
        return False
    try:
        return (isinstance(message, str) and bool(message.strip()) and
                '\x00' not in message and len(message.encode()) <= 4096)
    except UnicodeEncodeError:
        return False


def enqueue(db, data):
    if not valid(data):
        return {'error': 'invalid snapshot'}, 400
    event, stream, version, message = (data[k] for k in FIELDS)
    with db.transaction():
        created = db.execute('INSERT INTO streams VALUES (%s) ON CONFLICT DO NOTHING',
                             (stream,)).rowcount
        latest = db.execute('SELECT latest FROM streams WHERE stream_id=%s FOR UPDATE',
                            (stream,)).fetchone()['latest']
        state = 'queued' if version > latest else 'superseded'
        row = db.execute("""
            INSERT INTO outbox (event_id,stream_id,version,message,state)
            VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING event_id,state
        """, (event, stream, version, message, state)).fetchone()
        if row is None:
            old = db.execute('SELECT * FROM outbox WHERE event_id=%s', (event,)).fetchone()
            if old and all(data[k] == old[k] for k in FIELDS):
                return {'event_id': event, 'state': old['state']}, 200
            if created:
                db.execute('DELETE FROM streams WHERE stream_id=%s', (stream,))
            return {'error': 'event ID or stream version conflict'}, 409
        if version > latest:
            db.execute('UPDATE streams SET latest=%s WHERE stream_id=%s', (version, stream))
            db.execute("""UPDATE outbox SET state='superseded'
                          WHERE stream_id=%s AND state='queued' AND version<%s""",
                       (stream, version))
        return row, 202 if state == 'queued' else 200


def app_for(dsn):
    app = Flask(__name__)
    app.config['MAX_CONTENT_LENGTH'] = 32768

    @app.post('/events')
    def post():
        data = request.get_json()
        with connect(dsn) as db:
            return enqueue(db, data)

    @app.get('/events/<event_id>')
    def get(event_id):
        with connect(dsn) as db:
            row = db.execute('SELECT event_id,state,attempts FROM outbox WHERE event_id=%s',
                             (event_id,)).fetchone()
        return row if row else ({'error': 'unknown event'}, 404)
    return app


def simulated_provider(db):
    """A separate autocommit connection models an idempotent downstream service."""
    def send(job):
        db.execute('INSERT INTO receipts(event_id) VALUES (%s) ON CONFLICT DO NOTHING',
                   (job['event_id'],))
    return send


def run_one(db, send):
    # One short transaction per dispatch. Disconnect releases both row locks.
    with db.transaction():
        job = db.execute("""
            SELECT o.* FROM outbox o JOIN streams s USING(stream_id)
            WHERE o.state='queued' AND o.version=s.latest AND o.due_at<=now()
            ORDER BY o.due_at,o.event_id LIMIT 1 FOR UPDATE OF s,o SKIP LOCKED
        """).fetchone()
        if not job:
            return False
        attempt = job['attempts'] + 1
        try:
            send(job)
        except TimeoutError:
            state = 'dead' if attempt >= MAX_ATTEMPTS else 'queued'
        else:
            state = 'sent'
        db.execute("""UPDATE outbox SET state=%s, attempts=%s,
                   due_at=clock_timestamp() + %s * interval '1 second'
                   WHERE event_id=%s""",
                   (state, attempt, 2 ** (attempt - 1), job['event_id']))
    return True


def pump(dsn, stop):
    with connect(dsn) as db, connect(dsn) as provider:
        send = simulated_provider(provider)
        while not stop.is_set():
            if not run_one(db, send):
                stop.wait(0.05)
