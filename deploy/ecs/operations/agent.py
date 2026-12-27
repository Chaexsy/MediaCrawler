"""Local read-only dashboard socket and independent hourly patrol entry points."""

import argparse
import fcntl
import json
import logging
import os
import socketserver
import subprocess
import threading
import time
from contextlib import closing
from pathlib import Path

import history
import metrics

STATE = Path.home() / '.local/state/birdie-ops'
DATABASE = STATE / 'monitor.sqlite3'
SOCKET = metrics.API / 'shared/operations/metrics.sock'
status_lock = threading.Lock()


def hourly(hour):
    with (STATE / 'patrol.lock').open('a') as lock, closing(history.initialize(DATABASE)) as db:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if db.execute('SELECT 1 FROM samples WHERE hour=?', (hour,)).fetchone():
            history.dispatch(db, pending_only=True)
            return
        snap = metrics.collect()
        reader = 'api' if any(s['key'] == 'api' and s['state'] == 'running' for s in snap['services']) else 'material'
        inventory = metrics.optional('inventory', metrics.probe, 'inventory', reader)
        with db:
            saved = history.save_hour(db, hour, snap, inventory)
        if saved:
            history.dispatch(db)
            print('Hourly sample', hour, 'healthy', sum(row['ok'] for row in snap['services']))


class Handler(socketserver.StreamRequestHandler):
    timeout = 15

    def handle(self):
        command = self.rfile.readline(32).strip()
        requested = time.monotonic()
        now = int(time.time())
        try:
            with closing(history.initialize(DATABASE)) as db:
                if command == b'status':
                    with status_lock:
                        # Share work only with requests already waiting for this measurement.
                        if self.server.completed < requested:
                            self.server.snapshot = metrics.collect()
                            snap = self.server.snapshot
                            self.server.observed = {code: self.server.observed.get(code, snap['at'])
                                                    for code in history.problems(snap)}
                            self.server.completed = time.monotonic()
                        data = history.live(db, self.server.snapshot.copy(), self.server.observed)
                elif command in (b'trends/7', b'trends/30'):
                    data = history.timeline(db, int(command.split(b'/')[1]), now)
                elif command == b'alerts':
                    data = {'items': history.alerts(db, now), 'at': now}
                else:
                    return
            self.wfile.write(json.dumps(data, ensure_ascii=False, allow_nan=False).encode())
        except Exception as exc:
            logging.warning('Dashboard query unavailable (%s)', type(exc).__name__)


def serve():
    with closing(history.initialize(DATABASE)):
        pass
    SOCKET.unlink(missing_ok=True)
    with socketserver.ThreadingUnixStreamServer(str(SOCKET), Handler) as server:
        server.completed = 0
        server.observed = {}
        # Only the API container's non-root uid may connect besides the owner.
        subprocess.run(['setfacl', '-m', 'u:999:rw', SOCKET], check=True)
        server.serve_forever()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['serve', 'hourly', 'inventory'])
    action = parser.parse_args().action
    os.umask(0o077)
    if action == 'serve':
        serve()
    elif action == 'hourly':
        hourly(int(time.time()) // history.HOUR * history.HOUR)
    else:
        with closing(history.initialize(DATABASE)) as connection, connection:
            history.cache_bucket(connection, metrics.probe('inventory', 'api'))
