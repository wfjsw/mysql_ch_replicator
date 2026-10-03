"""MariaDB bulk statements and multi-statement transactions reach ClickHouse intact.

On MariaDB every row event of a transaction used to share one binlog position, and
the realtime replicator dropped all but the first of them as already processed.
"""
import os
import shutil
import time

from common import BinlogReplicatorRunner, DbReplicatorRunner
from mysql_ch_replicator import clickhouse_api, config, mysql_api

CFG = 'tests/tests_config_mariadb.yaml'
DB = 'replication-test_db'


def test_mariadb_bulk_writes_are_fully_replicated():
    cfg = config.Settings()
    cfg.load(CFG)
    shutil.rmtree(cfg.binlog_replicator.data_dir, ignore_errors=True)

    mysql = mysql_api.MySQLApi(database=None, mysql_settings=cfg.mysql)
    ch = clickhouse_api.ClickhouseApi(database=DB, clickhouse_settings=cfg.clickhouse)
    mysql.drop_database(DB)
    mysql.create_database(DB)
    mysql.set_database(DB)
    for db in (DB, DB + '_tmp'):
        ch.drop_database(db)
    mysql.execute('CREATE TABLE assets (id INT PRIMARY KEY, payload VARCHAR(200), qty INT)', commit=True)
    mysql.execute("INSERT INTO assets VALUES (0, 'seed', 0)", commit=True)

    binlog = BinlogReplicatorRunner(cfg_file=CFG)
    binlog.run()
    # Without saved state the binlog reader starts at the server's position when it
    # connects; wait until it captures events before writing the data under test.
    local_binlog_dir = os.path.join(cfg.binlog_replicator.data_dir, DB)
    deadline = time.time() + 60
    probe = 0
    while time.time() < deadline:
        probe += 1
        mysql.execute(f"UPDATE assets SET payload = 'seed {probe}' WHERE id = 0", commit=True)
        if os.path.isdir(local_binlog_dir) and any(f.endswith('.bin') for f in os.listdir(local_binlog_dir)):
            break
        time.sleep(0.5)
    dbrepl = DbReplicatorRunner(DB, cfg_file=CFG)
    dbrepl.run()

    def ch_count(where='1'):
        try:
            return ch.query(f'SELECT count() FROM `{DB}`.assets FINAL WHERE {where}').result_rows[0][0]
        except Exception:
            return None  # database or table not created yet


    deadline = time.time() + 60
    while ch_count() != 1 and time.time() < deadline:
        time.sleep(0.5)
    assert ch_count() == 1

    # realtime: one bulk statement (split into many row events) ...
    values = ', '.join(f"({i}, '{'x' * 150}', {i})" for i in range(1, 5001))
    mysql.execute(f'INSERT INTO assets VALUES {values}', commit=True)
    # ... and SeAT-style multi-statement transactions: delete + reinsert + update
    for batch in range(5):
        mysql.execute('BEGIN')
        mysql.execute(f'DELETE FROM assets WHERE id BETWEEN {batch * 100 + 1} AND {batch * 100 + 50}')
        mysql.execute(
            'INSERT INTO assets VALUES ' + ', '.join(f"({i}, 'reinserted', -1)" for i in range(batch * 100 + 1, batch * 100 + 51))
        )
        mysql.execute(f'UPDATE assets SET qty = qty + 1000 WHERE id BETWEEN {batch * 100 + 51} AND {batch * 100 + 100}')
        mysql.execute('COMMIT', commit=True)

    mysql.execute('SELECT count(*), sum(qty) FROM assets')
    expected = mysql.cursor.fetchall()[0]
    deadline = time.time() + 120
    while time.time() < deadline:
        got = ch.query(f'SELECT count(), sum(qty) FROM `{DB}`.assets FINAL').result_rows[0]
        if tuple(got) == tuple(expected):
            break
        time.sleep(1)
    dbrepl.stop()
    binlog.stop()
    assert tuple(got) == tuple(expected)
    mysql.drop_database(DB)
    ch.drop_database(DB)
