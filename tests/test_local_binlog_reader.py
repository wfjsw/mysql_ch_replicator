from types import SimpleNamespace

from mysql_ch_replicator.binlog_replicator import (
    DataReader, EventType, FileWriter, LogEvent, get_file_name_by_num,
)
from mysql_ch_replicator.db_replicator_realtime import DbReplicatorRealtime


def _event(position, table='t', rows=1):
    return LogEvent(
        transaction_id=('mysql-bin.000001', position),
        db_name='seat',
        table_name=table,
        records=[[position, i] for i in range(rows)],
        event_type=EventType.ADD_EVENT.value,
    )


def _write_file(tmp_path, file_num, events):
    path = get_file_name_by_num(str(tmp_path), 'seat', file_num)
    (tmp_path / 'seat').mkdir(exist_ok=True)
    writer = FileWriter(path)
    for event in events:
        writer.write_event(event)
    writer.close()
    return path


def _reader(tmp_path):
    return DataReader(SimpleNamespace(data_dir=str(tmp_path)), 'seat')


def _read_all(reader):
    events = []
    while (event := reader.read_next_event()) is not None:
        events.append(event.transaction_id[1])
    return events


def test_set_position_handles_producer_restart_and_empty_files(tmp_path):
    _write_file(tmp_path, 1, [_event(100), _event(200), _event(300), _event(400)])
    # producer restarted and re-emitted from an older checkpoint
    _write_file(tmp_path, 2, [_event(250), _event(300), _event(400), _event(500)])
    _write_file(tmp_path, 3, [])  # crashed right after creating the file
    _write_file(tmp_path, 4, [_event(600)])

    reader = _reader(tmp_path)
    reader.set_position(('mysql-bin.000001', 320))

    assert _read_all(reader) == [250, 300, 400, 500, 600]


def test_set_position_starts_before_a_transaction_split_across_files(tmp_path):
    # legacy MariaDB files: all row events of one transaction share an id
    _write_file(tmp_path, 1, [_event(100), _event(500), _event(500)])
    _write_file(tmp_path, 2, [_event(500), _event(500), _event(900)])

    reader = _reader(tmp_path)
    reader.set_position(('mysql-bin.000001', 500))

    assert _read_all(reader) == [100, 500, 500, 500, 500, 900]


def test_reader_continues_after_a_gap_in_file_numbers(tmp_path):
    _write_file(tmp_path, 1, [_event(100)])
    _write_file(tmp_path, 3, [_event(300)])

    reader = _reader(tmp_path)
    reader.set_position(None)

    assert _read_all(reader) == [100, 300]


def test_last_transaction_id_skips_an_empty_newest_file(tmp_path):
    _write_file(tmp_path, 1, [_event(100), _event(200)])
    _write_file(tmp_path, 2, [])

    assert _reader(tmp_path).get_last_transaction_id() == ('mysql-bin.000001', 200)


def test_realtime_applies_every_event_sharing_a_legacy_transaction_id():
    realtime = DbReplicatorRealtime.__new__(DbReplicatorRealtime)
    handled = []
    state = SimpleNamespace(
        last_processed_transaction_non_uploaded=('mysql-bin.000001', 100),
    )
    realtime.replicator = SimpleNamespace(
        state=state,
        config=SimpleNamespace(is_table_matches=lambda name: True),
        stats=SimpleNamespace(events_count=0, last_transaction=None),
    )
    realtime.last_resume_skip_log_time = 0
    realtime.handle_insert_event = lambda event: handled.append(event.records[0][1])
    realtime.upload_records_if_required = lambda **kwargs: None
    realtime.save_state_if_required = lambda: None
    realtime.log_stats_if_required = lambda: None

    for event in [_event(50), _event(100, rows=1), _event(200, rows=3)]:
        realtime.handle_event(event)
    # three row events of one MariaDB transaction captured before the fix
    for idx in range(3):
        event = _event(300)
        event.records = [[300, idx]]
        realtime.handle_event(event)

    # 50 is older than the checkpoint; the checkpoint's own transaction is re-applied
    assert handled == [0, 0, 0, 1, 2]
