import datetime
import os
from types import SimpleNamespace

from mysql_ch_replicator.db_replicator_realtime import DbReplicatorRealtime
from mysql_ch_replicator.table_structure import TableField, TableStructure


def _structure(fields, primary_keys):
    structure = TableStructure(fields=fields, primary_keys=primary_keys)
    structure.preprocess()
    return structure


def test_realtime_preserves_only_unread_local_binlog_files(tmp_path):
    database_dir = tmp_path / 'seat'
    database_dir.mkdir()
    for file_num in (1, 2, 3):
        path = database_dir / f'{file_num}.bin'
        path.write_bytes(b'event')
        os.utime(path, (1, 1))

    realtime = DbReplicatorRealtime.__new__(DbReplicatorRealtime)
    realtime.last_binlog_touch_time = 0
    realtime.replicator = SimpleNamespace(
        database='seat',
        config=SimpleNamespace(
            binlog_replicator=SimpleNamespace(data_dir=str(tmp_path)),
        ),
        data_reader=SimpleNamespace(
            current_file_reader=SimpleNamespace(file_num=2),
        ),
    )

    realtime.preserve_unread_binlog_files_if_required()

    assert os.path.getmtime(database_dir / '1.bin') == 1
    assert os.path.getmtime(database_dir / '2.bin') > 1
    assert os.path.getmtime(database_dir / '3.bin') > 1


def test_record_id_quotes_clickhouse_enum_primary_key_values():
    realtime = DbReplicatorRealtime.__new__(DbReplicatorRealtime)
    structure = _structure(
        fields=[
            TableField(name='character_id', field_type='UInt64'),
            TableField(name='role', field_type='String'),
            TableField(
                name='scope',
                field_type="Enum8('roles' = 1, 'roles_at_hq' = 2, 'roles_at_base' = 3, 'roles_at_other' = 4)",
            ),
        ],
        primary_keys=['character_id', 'role', 'scope'],
    )

    record_id = realtime._get_record_id(
        structure,
        [2118165833, 'Config_Equipment', 'roles_at_other'],
    )

    assert record_id == "2118165833,'Config_Equipment','roles_at_other'"


def test_record_id_keeps_clickhouse_enum_index_values_numeric():
    realtime = DbReplicatorRealtime.__new__(DbReplicatorRealtime)
    structure = _structure(
        fields=[
            TableField(name='id', field_type='UInt64'),
            TableField(name='scope', field_type="Enum8('roles' = 1, 'roles_at_hq' = 2)"),
        ],
        primary_keys=['id', 'scope'],
    )

    record_id = realtime._get_record_id(structure, [1, 2])

    assert record_id == '1,2'


def test_record_id_quotes_wrapped_string_primary_key_values():
    realtime = DbReplicatorRealtime.__new__(DbReplicatorRealtime)
    structure = _structure(
        fields=[
            TableField(name='id', field_type='UInt64'),
            TableField(name='name', field_type='Nullable(LowCardinality(String))'),
            TableField(name='code', field_type='LowCardinality(FixedString(8))'),
        ],
        primary_keys=['id', 'name', 'code'],
    )

    record_id = realtime._get_record_id(structure, [1, 'hq', 'ABCDEFGH'])

    assert record_id == "1,'hq','ABCDEFGH'"


def test_record_id_escapes_clickhouse_string_primary_key_values():
    realtime = DbReplicatorRealtime.__new__(DbReplicatorRealtime)
    structure = _structure(
        fields=[
            TableField(name='id', field_type='UInt64'),
            TableField(name='scope', field_type='String'),
        ],
        primary_keys=['id', 'scope'],
    )

    record_id = realtime._get_record_id(structure, [1, "role\\owner's"])

    assert record_id == "1,'role\\\\owner\\'s'"


def test_record_id_encodes_datetime_primary_key_values_as_the_inserted_instant():
    """A quoted literal is parsed in the server timezone; inserts use the client's."""
    realtime = DbReplicatorRealtime.__new__(DbReplicatorRealtime)
    structure = _structure(
        fields=[
            TableField(name='id', field_type='UInt64'),
            TableField(name='created_at', field_type='DateTime64(3)'),
            TableField(name='updated_at', field_type='Nullable(DateTime)'),
        ],
        primary_keys=['id', 'created_at', 'updated_at'],
    )
    created_at = datetime.datetime(2026, 5, 7, 0, 30, 2, 123456)
    updated_at = datetime.datetime(2026, 5, 7, 0, 30, 2, 999999)

    record_id = realtime._get_record_id(structure, [1, created_at, updated_at])

    seconds = int(created_at.timestamp())
    assert record_id == (
        f'1,fromUnixTimestamp64Micro({seconds * 1000000 + 123000}),'  # DateTime64(3) keeps milliseconds
        f'fromUnixTimestamp64Micro({int(updated_at.timestamp()) * 1000000})'  # DateTime keeps seconds
    )


def test_record_id_quotes_wrapped_clickhouse_date_primary_key_values():
    realtime = DbReplicatorRealtime.__new__(DbReplicatorRealtime)
    structure = _structure(
        fields=[
            TableField(name='effective_date', field_type='Nullable(Date32)'),
        ],
        primary_keys=['effective_date'],
    )

    record_id = realtime._get_record_id(
        structure,
        [datetime.date(2026, 5, 7)],
    )

    assert record_id == "'2026-05-07'"
