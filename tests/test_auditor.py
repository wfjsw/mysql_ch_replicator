from mysql_ch_replicator.auditor import ConsistencyAuditor, OnlineRepairer
from mysql_ch_replicator.table_structure import TableField, TableStructure
import datetime
import zoneinfo


def _structure(primary_keys=('id',), id_type='UInt64'):
    structure = TableStructure(
        table_name='orders',
        fields=[
            TableField(name='id', field_type=id_type),
            TableField(name='value', field_type='String'),
        ],
        primary_keys=list(primary_keys),
    )
    structure.preprocess()
    return structure


class _Config:
    types_mapping = {}
    ignore_deletes = False

    def is_table_matches(self, table_name):
        return True

    def get_target_table_name(self, database, table_name):
        assert database == 'source'
        return f'{table_name}_replica'


class _MysqlApi:
    def __init__(self, records, primary_keys=('id',), collation_key=lambda value: value):
        self.collation_key = collation_key
        self.records = sorted(records, key=lambda record: collation_key(record[0]))
        self.primary_keys = list(primary_keys)
        self.calls = []
        self.lookup_calls = []

    def get_tables(self):
        return ['orders']

    def get_primary_keys(self, table_name):
        assert table_name == 'orders'
        return self.primary_keys

    def get_table_create_statement(self, table_name):
        return 'CREATE TABLE `orders` (`id` bigint, `value` varchar(255))'

    def get_records_after(self, table_name, primary_keys, limit, start_value):
        assert table_name == 'orders'
        assert primary_keys == self.primary_keys
        self.calls.append(start_value)
        records = self.records
        if start_value is not None:
            after = self.collation_key(start_value[0])
            records = [record for record in records if self.collation_key(record[0]) > after]
        return records[:limit]

    def get_records_by_keys(self, table_name, primary_keys, key_values):
        assert table_name == 'orders'
        assert primary_keys == self.primary_keys
        self.lookup_calls.append(list(key_values))
        wanted = {self.collation_key(key[0]) for key in key_values}
        return [record for record in self.records if self.collation_key(record[0]) in wanted]


def _as_clickhouse_value(value):
    # A timezone-less DateTime64 column stores and returns naive UTC.
    if isinstance(value, datetime.datetime) and value.tzinfo is not None:
        return value.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    return value


class _ClickhouseApi:
    def __init__(self, records, primary_keys=('id',), id_type='UInt64'):
        self.records = sorted(records)
        self.structure = _structure(primary_keys, id_type)
        self.calls = []
        self.lookup_calls = []
        self.version_initial_value = 0
        self.insert_calls = []
        self.erase_calls = []

    def get_table_structure(self, table_name):
        assert table_name == 'orders_replica'
        return self.structure

    def get_records_after(self, table_name, field_names, primary_keys, primary_key_types, limit, start_value):
        assert table_name == 'orders_replica'
        assert field_names == ['id', 'value']
        assert primary_keys == self.structure.primary_keys
        self.calls.append(start_value)
        records = self.records
        if start_value is not None:
            records = [record for record in records if record[0] > _as_clickhouse_value(start_value[0])]
        return records[:limit]

    def get_records_by_keys(self, table_name, field_names, primary_keys, primary_key_types, key_values):
        assert table_name == 'orders_replica'
        assert field_names == ['id', 'value']
        assert primary_keys == self.structure.primary_keys
        self.lookup_calls.append(list(key_values))
        wanted = {_as_clickhouse_value(key[0]) for key in key_values}
        return [record for record in self.records if record[0] in wanted]

    def get_max_record_version(self, table_name):
        assert table_name == 'orders_replica'
        return 42

    def insert(self, table_name, records, table_structure=None, record_versions=None):
        self.insert_calls.append((table_name, list(records), table_structure, list(record_versions)))

    def erase(self, table_name, field_name, field_values):
        self.erase_calls.append((table_name, list(field_name), list(field_values)))


class _Converter:
    def __init__(self, mysql_structure):
        self.mysql_structure = mysql_structure

    def parse_mysql_table_structure(self, create_statement, required_table_name):
        assert required_table_name == 'orders'
        return self.mysql_structure

    def convert_records(self, records, mysql_structure, clickhouse_structure):
        assert mysql_structure is self.mysql_structure
        return [tuple(record) for record in records]


def _auditor(source_records, clickhouse_records, *, batch_size=1, max_differences=100, include_values=False,
             source_primary_keys=('id',), clickhouse_primary_keys=('id',), id_type='UInt64',
             collation_key=lambda value: value):
    auditor = ConsistencyAuditor.__new__(ConsistencyAuditor)
    auditor.config = _Config()
    auditor.database = 'source'
    auditor.target_database = 'target'
    auditor.single_table = None
    auditor.batch_size = batch_size
    auditor.max_differences = max_differences
    auditor.include_values = include_values
    auditor.event_writer = None
    auditor.mysql_api = _MysqlApi(source_records, source_primary_keys, collation_key)
    auditor.clickhouse_api = _ClickhouseApi(clickhouse_records, clickhouse_primary_keys, id_type)
    auditor.converter = _Converter(_structure(source_primary_keys, id_type))
    return auditor


def _repairer(*args, repair_batch_size=1000, **kwargs):
    auditor = _auditor(*args, **kwargs)
    auditor.__class__ = OnlineRepairer
    auditor.repair_batch_size = repair_batch_size
    auditor.repair_progress_interval = 30
    auditor._repair_structures = {}
    auditor._repair_records = {}
    auditor._repair_versions = {}
    auditor._repair_keys = {}
    auditor.repaired_rows = 0
    auditor.deleted_rows = 0
    auditor.delete_missing_in_mysql = False
    auditor._delete_keys = {}
    auditor._repair_primary_keys = {}
    return auditor


def test_audit_table_detects_missing_extra_and_different_rows_across_pages():
    auditor = _auditor(
        source_records=[(1, 'same'), (2, 'source value'), (4, 'only in mysql')],
        clickhouse_records=[(1, 'same'), (2, 'clickhouse value'), (3, 'only in clickhouse')],
    )

    report = auditor.audit_table('orders')

    assert report.error is None
    assert report.target_table == 'orders_replica'
    assert report.source_rows == 3
    assert report.clickhouse_rows == 3
    assert report.missing_in_clickhouse == 1
    assert report.missing_in_mysql == 1
    assert report.differing_rows == 1
    assert report.differences == 3
    assert [(sample['kind'], sample['primary_key']) for sample in report.samples] == [
        ('different', (2,)),
        ('missing_in_mysql', (3,)),
        ('missing_in_clickhouse', (4,)),
    ]
    assert auditor.mysql_api.calls == [None, (1,), (2,), (4,)]
    assert auditor.clickhouse_api.calls == [None, (1,), (2,), (3,)]


def test_audit_table_caps_samples_but_counts_all_differences():
    auditor = _auditor(
        source_records=[(1, 'mysql'), (2, 'mysql')],
        clickhouse_records=[(1, 'clickhouse'), (3, 'clickhouse')],
        batch_size=10,
        max_differences=1,
        include_values=True,
    )

    report = auditor.audit_table('orders')

    assert report.error is None
    assert report.differing_rows == 1
    assert report.missing_in_clickhouse == 1
    assert report.missing_in_mysql == 1
    assert report.differences == 3
    assert len(report.samples) == 1
    assert report.samples[0] == {
        'kind': 'different',
        'primary_key': (1,),
        'mysql_hash': auditor._record_hash((1, 'mysql'), ('UInt64', 'String')),
        'clickhouse_hash': auditor._record_hash((1, 'clickhouse'), ('UInt64', 'String')),
        'different_columns': ['value'],
        'mysql': {'id': 1, 'value': {'bytes': 'bXlzcWw='}},
        'clickhouse': {'id': 1, 'value': {'bytes': 'Y2xpY2tob3VzZQ=='}},
    }


def test_online_repair_reinserts_only_current_source_rows_at_reserved_version():
    repairer = _repairer(
        source_records=[(1, 'same'), (2, 'source value'), (4, 'only in mysql')],
        clickhouse_records=[(1, 'same'), (2, 'clickhouse value'), (3, 'only in clickhouse')],
        batch_size=10,
        repair_batch_size=10,
    )

    report = repairer.audit_table('orders')
    repairer._flush_repairs('orders')

    assert report.differences == 3
    assert repairer.repaired_rows == 2
    assert repairer.clickhouse_api.insert_calls == [(
        'orders_replica',
        [(2, 'source value'), (4, 'only in mysql')],
        repairer.clickhouse_api.structure,
        [43, 43],
    )]


def test_online_repair_deletes_target_only_rows_only_when_explicitly_enabled():
    repairer = _repairer(
        source_records=[(1, 'same')],
        clickhouse_records=[(1, 'same'), (3, 'stale')],
        batch_size=10,
    )
    repairer.delete_missing_in_mysql = True

    repairer.audit_table('orders')
    repairer._flush_deletes('orders')

    assert repairer.clickhouse_api.insert_calls == []
    assert repairer.clickhouse_api.erase_calls == [
        ('orders_replica', ['id'], ['3']),
    ]


def test_online_repair_rereads_mysql_before_writing():
    repairer = _repairer(
        source_records=[(2, 'scanned value'), (4, 'deleted after scan')],
        clickhouse_records=[(2, 'clickhouse value')],
        batch_size=10,
        repair_batch_size=10,
    )
    repairer.audit_table('orders')

    # MySQL changes after the scan; realtime may already have applied it
    repairer.mysql_api.records = [(2, 'current value')]
    repairer._flush_repairs('orders')

    assert repairer.clickhouse_api.insert_calls[0][1] == [(2, 'current value')]
    assert repairer.repaired_rows == 1


def test_online_repair_does_not_delete_rows_inserted_after_the_scan():
    repairer = _repairer(
        source_records=[],
        clickhouse_records=[(3, 'stale'), (5, 'inserted after scan')],
        batch_size=10,
    )
    repairer.delete_missing_in_mysql = True
    repairer.audit_table('orders')

    repairer.mysql_api.records = [(5, 'inserted after scan')]
    repairer._flush_deletes('orders')

    assert repairer.clickhouse_api.erase_calls == [('orders_replica', ['id'], ['3'])]
    assert repairer.deleted_rows == 1


def test_audit_table_reports_unsupported_primary_key_type_without_reading_rows():
    auditor = _auditor(
        source_records=[(1, 'source')],
        clickhouse_records=[(1, 'clickhouse')],
        id_type='UUID',
    )

    report = auditor.audit_table('orders')

    assert 'audit supports only numeric, String, Date and DateTime primary keys' in report.error
    assert report.source_rows == 0
    assert report.clickhouse_rows == 0
    assert auditor.mysql_api.calls == []
    assert auditor.clickhouse_api.calls == []


def test_type_aware_normalization_avoids_false_decimal_and_string_differences():
    from decimal import Decimal

    source = (1, Decimal('1.1'), b'payload')
    clickhouse = (1, 1.1, 'payload')
    field_types = ('UInt64', 'Float64', 'String')

    assert ConsistencyAuditor._canonical_record(source, field_types) == \
        ConsistencyAuditor._canonical_record(clickhouse, field_types)


def test_timezone_less_datetime64_compares_mysql_and_clickhouse_instants():
    source = datetime.datetime(2026, 8, 11, 14, 30, tzinfo=zoneinfo.ZoneInfo('America/Chicago'))
    clickhouse = datetime.datetime(2026, 8, 11, 19, 30)

    assert ConsistencyAuditor._canonical_record((source,), ('Nullable(DateTime64(3))',)) == \
        ConsistencyAuditor._canonical_record((clickhouse,), ('Nullable(DateTime64(3))',))


class _EventWriter:
    def __init__(self):
        self.events = []

    def write(self, event):
        self.events.append(event)


def test_audit_streams_each_sampled_difference_before_table_completion():
    auditor = _auditor(
        source_records=[(1, 'source value')],
        clickhouse_records=[(1, 'clickhouse value')],
    )
    writer = _EventWriter()
    auditor.event_writer = writer

    report = auditor.audit_table('orders')

    assert report.differing_rows == 1
    assert writer.events == [{
        'record_type': 'audit_difference',
        'source_database': 'source',
        'target_database': 'target',
        'table': 'orders',
        'target_table': 'orders_replica',
        'kind': 'different',
        'primary_key': (1,),
        'mysql_hash': auditor._record_hash((1, 'source value'), ('UInt64', 'String')),
        'clickhouse_hash': auditor._record_hash((1, 'clickhouse value'), ('UInt64', 'String')),
        'different_columns': ['value'],
    }]


def test_run_streams_lifecycle_and_reports_capped_records():
    auditor = _auditor(
        source_records=[(1, 'mysql'), (2, 'mysql')],
        clickhouse_records=[(1, 'clickhouse'), (3, 'clickhouse')],
        batch_size=10,
        max_differences=1,
    )
    writer = _EventWriter()
    auditor.event_writer = writer

    report = auditor.run()

    assert [event['record_type'] for event in writer.events] == [
        'audit_started',
        'audit_table_started',
        'audit_difference',
        'audit_table_complete',
        'audit_complete',
    ]
    assert writer.events[-2]['differences'] == 3
    assert writer.events[-2]['emitted_difference_records'] == 1
    assert writer.events[-2]['difference_records_omitted'] == 2
    assert writer.events[-1]['tables'][0]['difference_records_omitted'] == 2
    assert report.tables[0].differences == 3


def test_audit_string_keys_ignores_collation_order_differences():
    # MariaDB's case-insensitive collation orders 'b' before 'C'; ClickHouse orders bytes ('C' < 'b').
    auditor = _auditor(
        source_records=[('a', 'same'), ('b', 'source value'), ('C', 'only in mysql')],
        clickhouse_records=[('a', 'same'), ('b', 'clickhouse value'), ('A', 'stale case variant'), ('d', 'stale')],
        batch_size=2,
        id_type='String',
        collation_key=str.lower,
    )

    report = auditor.audit_table('orders')

    assert report.error is None
    assert report.source_rows == 3
    assert report.clickhouse_rows == 4
    assert report.differing_rows == 1
    assert report.missing_in_clickhouse == 1
    assert report.missing_in_mysql == 2
    assert [(sample['kind'], sample['primary_key']) for sample in report.samples] == [
        ('different', ({'bytes': 'Yg=='},)),
        ('missing_in_clickhouse', ({'bytes': 'Qw=='},)),
        ('missing_in_mysql', ({'bytes': 'QQ=='},)),
        ('missing_in_mysql', ({'bytes': 'ZA=='},)),
    ]
    assert auditor.mysql_api.calls == [None, ('b',), ('C',)]
    assert auditor.clickhouse_api.calls == [None, ('a',), ('d',)]


def test_online_repair_deletes_string_keys_with_escaped_literals():
    repairer = _repairer(
        source_records=[('a', 'same')],
        clickhouse_records=[('a', 'same'), ("it's\\é", 'stale')],
        batch_size=10,
        id_type='String',
    )
    repairer.delete_missing_in_mysql = True

    report = repairer.audit_table('orders')
    repairer._flush_deletes('orders')

    assert report.missing_in_mysql == 1
    assert repairer.clickhouse_api.erase_calls == [
        ('orders_replica', ['id'], [r"'it\x27s\x5c\xc3\xa9'"]),
    ]


def test_online_repair_matches_datetime_keys_across_timezone_representations():
    chicago = zoneinfo.ZoneInfo('America/Chicago')
    repairer = _repairer(
        # MySQLApi attaches mysql_timezone; ClickHouse returns timezone-less DateTime64 as naive UTC.
        source_records=[
            (datetime.datetime(2026, 3, 8, 1, 30, tzinfo=chicago), 'same'),
            (datetime.datetime(2026, 3, 8, 3, 10, tzinfo=chicago), 'source value'),
            (datetime.datetime(2026, 3, 8, 3, 20, tzinfo=chicago), 'only in mysql'),
        ],
        clickhouse_records=[
            (datetime.datetime(2026, 3, 8, 7, 30), 'same'),
            (datetime.datetime(2026, 3, 8, 8, 10), 'clickhouse value'),
            (datetime.datetime(2026, 3, 8, 9, 0, 0, 123000), 'stale'),
        ],
        batch_size=2,
        id_type='DateTime64(3)',
    )
    repairer.delete_missing_in_mysql = True

    report = repairer.audit_table('orders')
    repairer._flush_repairs('orders')
    repairer._flush_deletes('orders')

    assert report.error is None
    assert report.source_rows == 3
    assert report.clickhouse_rows == 3
    assert report.differing_rows == 1
    assert report.missing_in_clickhouse == 1
    assert report.missing_in_mysql == 1
    assert [row[1] for row in repairer.clickhouse_api.insert_calls[0][1]] == ['source value', 'only in mysql']
    assert repairer.clickhouse_api.erase_calls == [
        ('orders_replica', ['id'], ["toDateTime64('2026-03-08 09:00:00.123000', 6, 'UTC')"]),
    ]
    assert all(
        key[0].tzinfo is not None
        for call in repairer.clickhouse_api.lookup_calls + repairer.mysql_api.lookup_calls
        for key in call
    )


def test_mysql_key_lookup_includes_wall_times_inside_dst_gap():
    from mysql_ch_replicator.mysql_api import MySQLApi

    api = MySQLApi.__new__(MySQLApi)
    api.mysql_timezone = 'America/Chicago'
    utc = datetime.timezone.utc

    # 02:30 does not exist on 2026-03-08 in Chicago; it is read as 08:30Z, like 03:30 CDT.
    assert api._session_time_candidates(datetime.datetime(2026, 3, 8, 8, 30, tzinfo=utc)) == [
        datetime.datetime(2026, 3, 8, 2, 30),
        datetime.datetime(2026, 3, 8, 3, 30),
    ]
    # clickhouse-connect returns values in the server timezone.
    shanghai = zoneinfo.ZoneInfo('Asia/Shanghai')
    assert api._session_time_candidates(datetime.datetime(2026, 3, 8, 16, 30, tzinfo=shanghai)) == [
        datetime.datetime(2026, 3, 8, 2, 30),
        datetime.datetime(2026, 3, 8, 3, 30),
    ]
    assert api._session_time_candidates(datetime.datetime(2026, 7, 1, 17, 0, 0, 999000, tzinfo=utc)) == [
        datetime.datetime(2026, 7, 1, 12, 0, 0, 999000),
    ]
    assert api._session_time_candidates('key') == ['key']
