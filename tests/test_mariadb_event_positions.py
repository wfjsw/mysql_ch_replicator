"""Every binlog event must get a distinct position, also on MariaDB.

MariaDB writes log_pos=0 in the headers of the events inside a transaction.  The
replicator uses (log_file, log_pos) as the event identity and de-duplicates by it,
so shared positions silently dropped all but the first row event of every bulk
statement or multi-statement transaction.
"""
import random

import pymysql
import pytest

from mysql_ch_replicator.pymysqlreplication import BinLogStreamReader
from mysql_ch_replicator.pymysqlreplication.row_event import (
    DeleteRowsEvent, UpdateRowsEvent, WriteRowsEvent,
)

MARIADB = dict(host='localhost', port=9307, user='root', passwd='admin', charset='utf8mb4')
DB = 'replication-test_db_positions'


def _connect():
    try:
        return pymysql.connect(autocommit=True, **MARIADB)
    except pymysql.err.OperationalError as error:
        pytest.skip(f'MariaDB test server is not available: {error}')


def _transaction_bounds(cursor, log_file, start):
    """(GTID end, XID end) of each transaction; MariaDB shows End_log_pos=0 in between."""
    cursor.execute(f"SHOW BINLOG EVENTS IN '{log_file}' FROM {start}")
    bounds = []
    for _, _, event_type, _, end_log_pos, _ in cursor.fetchall():
        if event_type == 'Gtid':
            gtid_end = end_log_pos
        elif event_type in ('Xid', 'Query') and end_log_pos:
            bounds.append((gtid_end, end_log_pos))
    return bounds


def _row_event_positions(log_file, log_pos):
    stream = BinLogStreamReader(
        connection_settings=MARIADB,
        server_id=random.randint(1000, 2 ** 31),
        blocking=False,
        resume_stream=True,
        log_file=log_file,
        log_pos=log_pos,
        only_events=[WriteRowsEvent, UpdateRowsEvent, DeleteRowsEvent],
    )
    positions = []
    rows = 0
    for event in stream:
        if getattr(event, 'schema', None) != DB:
            continue
        positions.append((stream.log_file, stream.log_pos))
        rows += len(event.rows)
    stream.close()
    return positions, rows


@pytest.mark.parametrize('start_mid_file', [False, True])
def test_mariadb_row_events_get_unique_real_end_positions(start_mid_file):
    connection = _connect()
    cursor = connection.cursor()
    cursor.execute("SELECT VERSION()")
    if 'mariadb' not in cursor.fetchone()[0].lower():
        pytest.skip('MariaDB-specific test')

    cursor.execute("SET SESSION binlog_annotate_row_events = ON")
    cursor.execute(f"DROP DATABASE IF EXISTS `{DB}`")
    cursor.execute(f"CREATE DATABASE `{DB}`")
    cursor.execute(f"CREATE TABLE `{DB}`.t (id INT PRIMARY KEY, payload VARCHAR(200))")
    cursor.execute("FLUSH BINARY LOGS")
    cursor.execute("SHOW MASTER STATUS")
    log_file, log_pos = cursor.fetchone()[:2]

    # one statement large enough to be split into many row events
    values = ', '.join(f"({i}, '{'x' * 150}')" for i in range(2000))
    cursor.execute(f"INSERT INTO `{DB}`.t VALUES {values}")
    # a multi-statement transaction
    cursor.execute("BEGIN")
    cursor.execute(f"UPDATE `{DB}`.t SET payload = 'u' WHERE id < 10")
    cursor.execute(f"DELETE FROM `{DB}`.t WHERE id >= 1990")
    cursor.execute(f"INSERT INTO `{DB}`.t VALUES (5000, 'a'), (5001, 'b')")
    cursor.execute("COMMIT")

    start = log_pos
    if start_mid_file:
        # resume inside the file, as the replicator does after a restart; the
        # server then sends artificial ROTATE/FORMAT_DESCRIPTION events first
        cursor.execute(f"SHOW BINLOG EVENTS IN '{log_file}' FROM {log_pos} LIMIT 1")
        start = cursor.fetchone()[4]

    positions, rows = _row_event_positions(log_file, start)
    bounds = _transaction_bounds(cursor, log_file, log_pos)

    assert rows == 2000 + 10 + 10 + 2
    assert len(positions) > 3
    assert len(set(positions)) == len(positions)
    assert positions == sorted(positions)
    # every row event stays inside its transaction, so ordering against real
    # positions (checkpoints, other transactions) is preserved
    for _, position in positions:
        assert any(gtid_end < position <= xid_end for gtid_end, xid_end in bounds), position
    # deterministic across reconnects
    assert _row_event_positions(log_file, start)[0] == positions

    cursor.execute(f"DROP DATABASE `{DB}`")
    connection.close()
