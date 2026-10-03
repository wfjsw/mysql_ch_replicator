"""UPDATEs that move a row to another ClickHouse sorting key or partition.

ReplacingMergeTree only replaces rows with the same sorting key inside one
partition, so the previous version has to be deleted by its old identity.
"""
from mysql_ch_replicator.binlog_replicator import EventType, LogEvent
from mysql_ch_replicator.db_replicator_realtime import DbReplicatorRealtime

from test_ddl_replay_safety import FakeReplicator, _query_event


JOURNAL_DDL = (
    'create table `character_wallet_journals` (`id` bigint not null, `character_id` bigint not null, '
    '`date` datetime not null, `ref_type` varchar(64) not null, `amount` decimal(20,2) null, '
    'primary key (`character_id`, `id`))'
)


def _realtime(tmp_path, order_by=None, partition_by=None):
    log = []
    replicator = FakeReplicator(tmp_path / 'state.pckl', log)
    config = replicator.config
    config.get_order_bys = lambda db, table: [order_by] if order_by and table == 'character_wallet_journals' else []
    config.get_partition_bys = lambda db, table: [partition_by] if partition_by and table == 'character_wallet_journals' else []
    realtime = DbReplicatorRealtime(replicator)
    config.realtime_insert_flush_interval = 3600
    config.realtime_delete_flush_interval = 3600
    realtime.last_insert_upload_time = realtime.last_delete_upload_time = 10 ** 12
    return replicator, realtime, log


def _update(position, after_rows, before_changes):
    return LogEvent(
        transaction_id=('mysql-bin.032832', position),
        db_name='seat',
        table_name='character_wallet_journals',
        records=after_rows,
        event_type=EventType.ADD_EVENT.value,
        before_changes=before_changes,
    )


def _erases(log):
    return [entry for entry in log if entry[0] == 'erase']


def test_update_of_order_by_column_deletes_previous_version_by_old_identity(tmp_path):
    replicator, realtime, log = _realtime(tmp_path, order_by='ref_type, date, character_id, id')
    realtime.handle_event(_query_event(100, JOURNAL_DDL))
    log.clear()

    realtime.handle_event(_update(
        200, [[7, 42, '2026-09-01 10:00:00', 'bounty_prizes', '5.00']], [{3: 'player_donation'}],
    ))
    realtime.upload_records()

    assert ('erase', 'character_wallet_journals', ["7,42,'2026-09-01 10:00:00','player_donation'"]) in log
    assert replicator.clickhouse_api.erase_defer_flags  # flushed with the regular deletes


def test_update_of_non_identity_column_does_not_delete(tmp_path):
    replicator, realtime, log = _realtime(tmp_path, order_by='ref_type, date, character_id, id')
    realtime.handle_event(_query_event(100, JOURNAL_DDL))
    log.clear()

    realtime.handle_event(_update(200, [[7, 42, '2026-09-01 10:00:00', 'bounty_prizes', '6.00']], [{4: '5.00'}]))
    realtime.upload_records()

    assert _erases(log) == []


def test_partition_column_change_deletes_previous_version(tmp_path):
    replicator, realtime, log = _realtime(tmp_path, partition_by='toYYYYMM(date)')
    realtime.handle_event(_query_event(100, JOURNAL_DDL))
    log.clear()

    realtime.handle_event(_update(
        200, [[7, 42, '2026-09-01 10:00:00', 'bounty_prizes', '5.00']], [{2: '2026-08-31 23:00:00'}],
    ))
    realtime.upload_records()

    # identity = primary key + partition columns, in table column order
    assert _erases(log) == [('erase', 'character_wallet_journals', ["7,42,'2026-08-31 23:00:00'"])]


def test_moving_back_to_the_old_identity_cancels_the_pending_delete(tmp_path):
    replicator, realtime, log = _realtime(tmp_path, order_by='ref_type, date, character_id, id')
    realtime.handle_event(_query_event(100, JOURNAL_DDL))
    log.clear()

    realtime.handle_event(_update(200, [[7, 42, '2026-09-01 10:00:00', 'b', '5.00']], [{3: 'a'}]))
    realtime.handle_event(_update(201, [[7, 42, '2026-09-01 10:00:00', 'a', '5.00']], [{3: 'b'}]))
    realtime.upload_records()

    # only the intermediate version 'b' is removed; the current row 'a' survives
    assert _erases(log) == [('erase', 'character_wallet_journals', ["7,42,'2026-09-01 10:00:00','b'"])]
    inserts = [entry for entry in log if entry[0] == 'insert']
    assert inserts[-1][2][0][3] == 'a'


def test_primary_key_change_on_default_table_deletes_old_key(tmp_path):
    replicator, realtime, log = _realtime(tmp_path)
    realtime.handle_event(_query_event(100, 'create table `t` (`id` int not null, `v` int, primary key (`id`))'))
    log.clear()

    realtime.handle_event(LogEvent(
        transaction_id=('mysql-bin.032832', 200), db_name='seat', table_name='t',
        records=[[2, 10]], event_type=EventType.ADD_EVENT.value, before_changes=[{0: 1}],
    ))
    realtime.upload_records()

    assert _erases(log) == [('erase', 't', ['1'])]
    assert [entry for entry in log if entry[0] == 'insert'] == [('insert', 't', [[2, 10]])]


def test_pending_identity_delete_blocks_checkpoint_until_flushed(tmp_path):
    replicator, realtime, log = _realtime(tmp_path, order_by='ref_type, date, character_id, id')
    realtime.handle_event(_query_event(100, JOURNAL_DDL))
    realtime.handle_event(_update(200, [[7, 42, '2026-09-01 10:00:00', 'b', '5.00']], [{3: 'a'}]))

    assert realtime.has_pending_records()
    realtime.upload_records()
    assert not realtime.has_pending_records()
    assert replicator.state.last_processed_transaction == ('mysql-bin.032832', 200)


def test_legacy_events_without_before_values_still_insert(tmp_path):
    replicator, realtime, log = _realtime(tmp_path, order_by='ref_type, date, character_id, id')
    realtime.handle_event(_query_event(100, JOURNAL_DDL))
    log.clear()
    event = _update(200, [[7, 42, '2026-09-01 10:00:00', 'b', '5.00']], None)
    del event.before_changes  # pickled before the field existed

    realtime.handle_event(event)
    realtime.upload_records()

    assert _erases(log) == []
    assert [entry[0] for entry in log] == ['insert']
