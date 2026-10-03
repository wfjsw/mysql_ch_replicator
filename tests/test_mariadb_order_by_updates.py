"""UPDATEs that change custom ORDER BY / PARTITION BY columns or the primary key.

ReplacingMergeTree only collapses rows with the same sorting key in the same
partition; without removing the previous version such updates left duplicates.
"""
import datetime
import os
import shutil
import time

from common import BinlogReplicatorRunner, DbReplicatorRunner
from mysql_ch_replicator import clickhouse_api, config, mysql_api

CFG = 'tests/tests_config_mariadb_order_by.yaml'
DB = 'replication-test_db'
COLUMNS = 'character_id, id, date, ref_type, amount'


def test_mariadb_updates_moving_rows_between_sorting_keys_and_partitions():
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
    mysql.execute(
        'CREATE TABLE journals (id BIGINT NOT NULL, character_id BIGINT NOT NULL, date DATETIME NOT NULL, '
        'ref_type VARCHAR(64) NOT NULL, amount DECIMAL(20, 2) NULL, PRIMARY KEY (character_id, id))',
        commit=True,
    )
    # rows that reach ClickHouse through initial replication
    mysql.execute(
        'INSERT INTO journals VALUES ' +
        ', '.join(f"({i}, 1, '2026-08-15 12:00:00', 'initial', {i})" for i in range(1, 21)),
        commit=True,
    )

    binlog = BinlogReplicatorRunner(cfg_file=CFG)
    binlog.run()
    local_binlog_dir = os.path.join(cfg.binlog_replicator.data_dir, DB)
    deadline = time.time() + 60
    probe = 0
    while time.time() < deadline:
        probe += 1
        mysql.execute(f'UPDATE journals SET amount = {probe} WHERE id = 20', commit=True)
        if os.path.isdir(local_binlog_dir) and any(f.endswith('.bin') for f in os.listdir(local_binlog_dir)):
            break
        time.sleep(0.5)
    dbrepl = DbReplicatorRunner(DB, cfg_file=CFG)
    dbrepl.run()

    try:
        def wait_for(condition, timeout=60):
            deadline = time.time() + timeout
            while time.time() < deadline:
                try:
                    if condition():
                        return True
                except Exception:
                    pass  # database or table not created yet
                time.sleep(0.5)
            return condition()

        assert wait_for(lambda: ch.query(f'SELECT count() FROM `{DB}`.journals FINAL').result_rows[0][0] == 20)

        mysql.execute(
            'INSERT INTO journals VALUES ' +
            ', '.join(f"({i}, 2, '2026-0{8 + i % 2}-10 08:00:00', 'bounty', {i})" for i in range(100, 300)),
            commit=True,
        )
        # ORDER BY column changes (rows from initial replication and from realtime)
        mysql.execute("UPDATE journals SET ref_type = 'donation' WHERE id BETWEEN 1 AND 10 OR id BETWEEN 100 AND 149", commit=True)
        # PARTITION BY (and ORDER BY) column changes: rows move to another month
        mysql.execute("UPDATE journals SET date = date + INTERVAL 40 DAY WHERE id BETWEEN 11 AND 15 OR id BETWEEN 150 AND 199", commit=True)
        # moving back to the previous identity
        mysql.execute("UPDATE journals SET ref_type = 'bounty' WHERE id BETWEEN 100 AND 109", commit=True)
        # non-identity column only
        mysql.execute('UPDATE journals SET amount = amount + 1 WHERE id BETWEEN 200 AND 249', commit=True)
        # primary key change
        mysql.execute('UPDATE journals SET id = id + 10000 WHERE id BETWEEN 250 AND 259', commit=True)
        mysql.execute('DELETE FROM journals WHERE id BETWEEN 260 AND 269', commit=True)
        # several identity changes of the same rows inside one transaction
        mysql.execute('BEGIN')
        mysql.execute("UPDATE journals SET ref_type = 'tax' WHERE id BETWEEN 270 AND 279")
        mysql.execute('UPDATE journals SET date = date - INTERVAL 31 DAY WHERE id BETWEEN 270 AND 279')
        mysql.execute("UPDATE journals SET ref_type = 'bounty' WHERE id BETWEEN 275 AND 279")
        mysql.execute('COMMIT', commit=True)

        def normalized(row):
            character_id, id_, date, ref_type, amount = row
            if date.tzinfo is not None:  # ClickHouse returns the server timezone
                date = date.astimezone(datetime.timezone.utc).replace(tzinfo=None)
            return character_id, id_, date, ref_type, f'{float(amount):.2f}'

        mysql.execute(f'SELECT {COLUMNS} FROM journals')
        expected = sorted(normalized(row) for row in mysql.cursor.fetchall())

        def clickhouse_rows():
            return sorted(
                normalized(row) for row in
                ch.query(f'SELECT {COLUMNS} FROM `{DB}`.journals FINAL').result_rows
            )

        wait_for(lambda: clickhouse_rows() == expected, timeout=120)
        actual = clickhouse_rows()
        duplicate_keys = ch.query(
            f'SELECT character_id, id, count() c FROM `{DB}`.journals FINAL GROUP BY character_id, id HAVING c > 1'
        ).result_rows
        assert duplicate_keys == []
        assert actual == expected
    finally:
        dbrepl.stop()
        binlog.stop()
    mysql.drop_database(DB)
    ch.drop_database(DB)
