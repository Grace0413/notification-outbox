"""Disposable PostgreSQL on a private Unix socket. No existing database is used."""
from contextlib import contextmanager
from pathlib import Path
import os
import subprocess
import sys
import tempfile

import psycopg
from psycopg.rows import dict_row

BIN = Path(os.environ.get('PG_BIN', Path(sys.prefix) / 'lib' /
           f'python{sys.version_info.major}.{sys.version_info.minor}' /
           'site-packages/pgserver/pginstall/bin'))


@contextmanager
def cluster():
    with tempfile.TemporaryDirectory(dir='/tmp', prefix='outbox-') as root:
        data = Path(root) / 'data'
        def run(exe, *args):
            subprocess.run([BIN / exe, '-D', data, *args], check=True,
                           stdout=subprocess.DEVNULL)
        run('initdb', '-U', 'lab', '--no-locale', '-E', 'UTF8',
            '--auth-local=trust', '--auth-host=reject')
        run('pg_ctl', '-w', '-l', Path(root) / 'log', '-o',
            f"-c listen_addresses='' -k {root} -c unix_socket_permissions=0700", 'start')
        try:
            yield f'host={root} dbname=postgres user=lab'
        finally:
            run('pg_ctl', '-w', '-m', 'fast', 'stop')


def connect(dsn):
    return psycopg.connect(dsn, row_factory=dict_row, autocommit=True)


def initialize(db):
    db.execute(Path(__file__).with_name('schema.sql').read_text())
