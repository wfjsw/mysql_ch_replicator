import pickle

import pytest

from mysql_ch_replicator.binlog_replicator import EventType, LogEvent
from mysql_ch_replicator.clickhouse_api import ClickhouseApi
from mysql_ch_replicator.config import Settings
from mysql_ch_replicator.converter import MysqlToClickhouseConverter
from mysql_ch_replicator.db_replicator import DbReplicator, State, Statistics
from mysql_ch_replicator.db_replicator_realtime import DbReplicatorRealtime
from mysql_ch_replicator.common import Status


class FakeClickhouse:
    """Records DDL/DML in one ordered log, like a ClickHouse server would see it."""

    def __init__(self, log):
        self.log = log
        self.tables_last_record_version = {}
        self.tables_reserved_record_version = {}
        self.on_version_reservation = None
        self.erase_defer_flags = []

    def execute_command(self, query):
        self.log.append(('command', ' '.join(query.split())))

    def get_on_cluster_clause(self):
        return ''

    def create_table(self, structure, **kwargs):
        self.log.append(('create', structure.table_name, list(structure.primary_keys)))

    def insert(self, table_name, records, table_structure=None):
        self.log.append(('insert', table_name, [list(r) for r in records]))

    def erase(self, table_name, field_name, field_values, defer_on_backpressure=False):
        self.erase_defer_flags.append(defer_on_backpressure)
        self.log.append(('erase', table_name, sorted(field_values)))
        return True

    def get_stats(self):
        return {}


class FakeReplicator:
    create_clickhouse_table = DbReplicator.create_clickhouse_table
    bind_record_versions = DbReplicator.bind_record_versions

    def __init__(self, state_path, log):
        config = Settings()
        config.databases = 'seat'
        config.tables = '*'
        config.exclude_databases = ''
        config.exclude_tables = ''
        self.config = config
        self.database = 'seat'
        self.target_database = 'seat'
        self.state = State(str(state_path))
        self.clickhouse_api = FakeClickhouse(log)
        self.bind_record_versions()
        self.converter = MysqlToClickhouseConverter(self)
        self.stats = Statistics()

    def get_target_table_name(self, table_name):
        return table_name


def _query_event(position, query):
    return LogEvent(
        transaction_id=('mysql-bin.032832', position),
        db_name='seat',
        table_name='',
        records=query,
        event_type=EventType.QUERY.value,
    )


def _insert_event(position, table_name, rows):
    return LogEvent(
        transaction_id=('mysql-bin.032832', position),
        db_name='seat',
        table_name=table_name,
        records=rows,
        event_type=EventType.ADD_EVENT.value,
    )


def _realtime(tmp_path, log):
    replicator = FakeReplicator(tmp_path / 'state.pckl', log)
    realtime = DbReplicatorRealtime(replicator)
    # Keep rows buffered until a DDL barrier flushes them.
    replicator.config.realtime_insert_flush_interval = 3600
    replicator.config.realtime_delete_flush_interval = 3600
    realtime.last_insert_upload_time = realtime.last_delete_upload_time = 10 ** 12
    return replicator, realtime


def _create_srp_doctrines(replicator, realtime):
    realtime.handle_event(_query_event(100, (
        'create table `srp_doctrines` (`id` bigint unsigned not null auto_increment primary key, '
        '`name` varchar(255) not null, `fallback_program` text null, `flags` json null, '
        '`is_enabled` tinyint(1) not null, `description` text null)'
    )))


def test_ddl_event_flushes_buffered_rows_and_checkpoints_itself(tmp_path):
    log = []
    replicator, realtime = _realtime(tmp_path, log)
    _create_srp_doctrines(replicator, realtime)

    realtime.handle_event(_insert_event(200, 'srp_doctrines', [[1, 'a', 'x', '[]', 1, 'd']]))
    assert not any(entry[0] == 'insert' for entry in log)

    realtime.handle_event(_query_event(
        300, 'alter table `srp_doctrines` drop `fallback_program`, drop `flags`, drop `is_enabled`',
    ))

    kinds = [entry[0] for entry in log]
    # rows converted with the old structure reach ClickHouse before the ALTER
    assert kinds.index('insert') < kinds.index('command')
    assert log[kinds.index('insert')][2] == [[1, 'a', 'x', '[]', 1, 'd']]

    saved = State(str(tmp_path / 'state.pckl'))
    assert saved.last_processed_transaction == ('mysql-bin.032832', 300)
    assert [f.name for f in saved.tables_structure['srp_doctrines'][0].fields] == ['id', 'name', 'description']


def test_restart_after_applied_ddl_does_not_replay_it(tmp_path):
    log = []
    replicator, realtime = _realtime(tmp_path, log)
    events = [
        _query_event(100, 'create table `t` (`id` int not null, `old` int null, primary key (`id`))'),
        _query_event(200, 'alter table `t` drop `old`'),
    ]
    for event in events:
        realtime.handle_event(event)

    restarted_log = []
    restarted, restarted_realtime = _realtime(tmp_path, restarted_log)
    for event in events:
        restarted_realtime.handle_event(event)

    assert restarted_log == []


def test_replayed_drop_and_add_column_are_idempotent_in_clickhouse(tmp_path):
    """The production crash loop: ClickHouse already applied the ALTER, state did not."""
    log = []
    replicator, realtime = _realtime(tmp_path, log)
    _create_srp_doctrines(replicator, realtime)
    log.clear()

    realtime.handle_event(_query_event(
        300, 'alter table `srp_doctrines` drop `fallback_program`, drop `flags`, drop `is_enabled`',
    ))
    realtime.handle_event(_query_event(
        301, "alter table `srp_doctrines` add `is_listed` tinyint(1) not null default '1' after `description`",
    ))

    commands = [entry[1] for entry in log if entry[0] == 'command']
    assert commands == [
        'ALTER TABLE `seat`.`srp_doctrines` DROP COLUMN IF EXISTS `fallback_program`',
        'ALTER TABLE `seat`.`srp_doctrines` DROP COLUMN IF EXISTS `flags`',
        'ALTER TABLE `seat`.`srp_doctrines` DROP COLUMN IF EXISTS `is_enabled`',
        'ALTER TABLE `seat`.`srp_doctrines` ADD COLUMN IF NOT EXISTS `is_listed` Bool DEFAULT true AFTER `description`',
    ]


@pytest.mark.parametrize('query, expected_order, expected_command', [
    (
        'alter table `t` modify `a` varchar(50) null after `b`',
        ['id', 'b', 'a'],
        'ALTER TABLE `seat`.`t` MODIFY COLUMN `a` Nullable(String) AFTER `b`',
    ),
    (
        'alter table `t` modify column `b` int null first',
        ['b', 'id', 'a'],
        'ALTER TABLE `seat`.`t` MODIFY COLUMN `b` Nullable(Int32) FIRST',
    ),
    (
        'alter table `t` change `a` `a_new` varchar(10) null after `b`',
        ['id', 'b', 'a_new'],
        'ALTER TABLE `seat`.`t` RENAME COLUMN IF EXISTS `a` TO `a_new`',
    ),
])
def test_modify_and_change_column_follow_mysql_column_order(tmp_path, query, expected_order, expected_command):
    """Binlog rows use MySQL's physical column order, which these ALTERs change."""
    log = []
    replicator, realtime = _realtime(tmp_path, log)
    realtime.handle_event(_query_event(100, 'create table `t` (`id` int not null, `a` varchar(10) null, `b` int null, primary key (`id`))'))
    log.clear()

    realtime.handle_event(_query_event(101, query))

    mysql_structure, ch_structure = replicator.state.tables_structure['t']
    assert [f.name for f in mysql_structure.fields] == expected_order
    assert [f.name for f in ch_structure.fields] == expected_order
    assert expected_command in [entry[1] for entry in log]
    assert ch_structure.primary_key_ids == [expected_order.index('id')]


@pytest.mark.parametrize('column_definition, expected', [
    ("`f` tinyint(1) not null default '1'", 'Bool DEFAULT true'),
    ("`f` int not null default '0'", 'Int32 DEFAULT 0'),
    ("`f` varchar(10) not null default 'it''s'", "String DEFAULT 'it\\'s'"),
    ("`f` varchar(10) null comment 'default 5'", 'Nullable(String)'),
    ('`f` timestamp null default current_timestamp', None),
])
def test_add_column_uses_mysql_default_for_existing_rows(tmp_path, column_definition, expected):
    log = []
    replicator, realtime = _realtime(tmp_path, log)
    realtime.handle_event(_query_event(100, 'create table `t` (`id` int not null, primary key (`id`))'))
    log.clear()

    realtime.handle_event(_query_event(101, f'alter table `t` add {column_definition}'))

    command = [entry[1] for entry in log if entry[0] == 'command'][0]
    if expected is None:
        assert 'DEFAULT' not in command
    else:
        assert command == f'ALTER TABLE `seat`.`t` ADD COLUMN IF NOT EXISTS `f` {expected} AFTER `id`'


def test_drop_column_tolerates_structure_that_already_lacks_it(tmp_path):
    log = []
    replicator, realtime = _realtime(tmp_path, log)
    realtime.handle_event(_query_event(100, 'create table `t` (`id` int not null, primary key (`id`))'))

    realtime.handle_event(_query_event(200, 'alter table `t` drop column if exists `gone`'))
    realtime.handle_event(_query_event(201, 'alter table `t` drop `gone_too`'))

    assert [f.name for f in replicator.state.tables_structure['t'][0].fields] == ['id']


def test_laravel_create_table_without_primary_key_then_add_primary_key(tmp_path):
    log = []
    replicator, realtime = _realtime(tmp_path, log)

    realtime.handle_event(_query_event(100, (
        "create table `srp_legacy_strategy_listings` (`strategy` varchar(191) not null, "
        "`is_listed` tinyint(1) not null default '1', `created_at` timestamp null, "
        "`updated_at` timestamp null) default character set utf8mb4 collate utf8mb4_0900_ai_ci"
    )))
    assert not any(entry[0] == 'create' for entry in log)

    realtime.handle_event(_query_event(
        101, 'alter table `srp_legacy_strategy_listings` add primary key '
             '`srp_legacy_strategy_listings_strategy_primary`(`strategy`)',
    ))
    assert ('create', 'srp_legacy_strategy_listings', ['strategy']) in log

    realtime.handle_event(_insert_event(200, 'srp_legacy_strategy_listings', [['alpha', 1, None, None]]))
    realtime.upload_records()
    assert ('insert', 'srp_legacy_strategy_listings', [['alpha', 1, None, None]]) in log

    saved = State(str(tmp_path / 'state.pckl'))
    assert saved.tables_structure['srp_legacy_strategy_listings'][1].primary_keys == ['strategy']


def test_alters_on_table_waiting_for_primary_key_only_update_structure(tmp_path):
    log = []
    replicator, realtime = _realtime(tmp_path, log)
    realtime.handle_event(_query_event(100, 'create table `p` (`k` varchar(10) not null)'))
    realtime.handle_event(_query_event(101, 'alter table `p` add `v` int null'))
    realtime.handle_event(_query_event(102, 'alter table `p` add constraint `p_pk` primary key (`k`)'))

    assert [entry for entry in log if entry[0] == 'command'] == []
    assert ('create', 'p', ['k']) in log
    ch_structure = replicator.state.tables_structure['p'][1]
    assert [f.name for f in ch_structure.fields] == ['k', 'v']


def test_changing_existing_primary_key_fails_loudly(tmp_path):
    log = []
    replicator, realtime = _realtime(tmp_path, log)
    realtime.handle_event(_query_event(100, 'create table `t` (`id` int not null, `k` int not null, primary key (`id`))'))
    with pytest.raises(Exception, match='changing primary key'):
        realtime.handle_event(_query_event(101, 'alter table `t` add primary key (`id`, `k`)'))


@pytest.mark.parametrize('query', [
    "ALTER USER 'seat'@'%' IDENTIFIED BY 'x'",
    'ALTER DATABASE seat CHARACTER SET utf8mb4',
    'alter table `t` engine = InnoDB, algorithm=inplace, lock=none',
    'alter table `t` force',
    'alter table `t` add index `t_v_index`(`v`), drop index `t_old_index`',
    'alter table `t` add fulltext `ft`(`v`)',
    'alter table if exists `missing` add `c` int',
    'ALTER ONLINE TABLE `t` comment = "x"',
])
def test_alters_without_clickhouse_effect_are_ignored(tmp_path, query):
    log = []
    replicator, realtime = _realtime(tmp_path, log)
    realtime.handle_event(_query_event(100, 'create table `t` (`id` int not null, `v` text, primary key (`id`))'))
    log.clear()

    realtime.handle_event(_query_event(101, query))

    assert log == []


def test_rename_of_primary_key_column_keeps_record_ids_working(tmp_path):
    log = []
    replicator, realtime = _realtime(tmp_path, log)
    realtime.handle_event(_query_event(100, 'create table `t` (`id` int not null, `v` int, primary key (`id`))'))
    realtime.handle_event(_query_event(101, 'alter table `t` rename column `id` to `uid`'))

    mysql_structure, ch_structure = replicator.state.tables_structure['t']
    assert mysql_structure.primary_keys == ['uid']
    assert ch_structure.primary_keys == ['uid']
    assert ch_structure.primary_key_ids == [0]


def test_ddl_barrier_waits_for_deferred_deletes(tmp_path):
    log = []
    replicator, realtime = _realtime(tmp_path, log)
    realtime.handle_event(_query_event(100, 'create table `t` (`id` int not null, primary key (`id`))'))
    realtime.handle_event(LogEvent(
        transaction_id=('mysql-bin.032832', 150), db_name='seat', table_name='t',
        records=[[7]], event_type=EventType.REMOVE_EVENT.value,
    ))
    realtime.handle_event(_query_event(200, 'alter table `t` add `c` int null'))

    assert replicator.clickhouse_api.erase_defer_flags == [False]
    assert State(str(tmp_path / 'state.pckl')).last_processed_transaction == ('mysql-bin.032832', 200)


def test_drop_table_is_always_if_exists(tmp_path):
    log = []
    replicator, realtime = _realtime(tmp_path, log)
    realtime.handle_event(_query_event(100, 'create table `t` (`id` int not null, primary key (`id`))'))
    log.clear()
    realtime.handle_event(_query_event(200, 'DROP TABLE `t`'))
    assert log == [('command', 'DROP TABLE IF EXISTS `seat`.`t`')]


class FakeClient:
    def __init__(self, log):
        self.log = log

    def insert(self, table, data):
        self.log.append(('insert', table, [row[-1] for row in data]))


def _clickhouse_api(log):
    api = ClickhouseApi.__new__(ClickhouseApi)
    api.database = 'seat'
    api.clickhouse_settings = Settings().clickhouse
    api.version_initial_value = 0
    api.client = FakeClient(log)
    api.tables_last_record_version = {}
    api.tables_reserved_record_version = {}
    api.on_version_reservation = lambda: log.append(('reserve', dict(api.tables_reserved_record_version)))
    from mysql_ch_replicator.clickhouse_api import GeneralStats
    api.stats = GeneralStats()
    return api


def test_version_reservation_is_persisted_before_versions_reach_clickhouse():
    log = []
    api = _clickhouse_api(log)

    api.insert('t', [[1], [2]])
    api.insert('t', [[3]])

    assert log[0] == ('reserve', {'t': 3 + ClickhouseApi.VERSION_RESERVATION_SIZE})
    assert log[1] == ('insert', '`seat`.`t`', [1, 2])
    # the second batch fits in the reservation: no extra state save
    assert log[2] == ('insert', '`seat`.`t`', [4])
    assert len(log) == 3


def test_restart_continues_above_every_version_that_could_reach_clickhouse(tmp_path):
    state_path = tmp_path / 'state.pckl'
    log = []
    replicator = FakeReplicator(state_path, log)
    api = _clickhouse_api(log)
    api.tables_reserved_record_version = replicator.state.tables_last_record_version
    api.on_version_reservation = replicator.state.save

    api.insert('t', [[1], [2], [3]])
    highest_written = 3
    # crash: nothing else is saved

    restarted = FakeReplicator(state_path, [])
    assert restarted.clickhouse_api.tables_last_record_version['t'] > highest_written


def test_legacy_state_skips_a_reservation_block_once(tmp_path):
    state_path = tmp_path / 'state.pckl'
    state = State(str(state_path))
    state.status = Status.RUNNING_REALTIME_REPLICATION
    state.tables_last_record_version = {'character_assets': 1846170277}
    state.save()
    data = pickle.loads(state_path.read_bytes())
    del data['tables_last_record_version_reserved']
    state_path.write_bytes(pickle.dumps(data))

    loaded = State(str(state_path))
    assert loaded.tables_last_record_version == {
        'character_assets': 1846170277 + ClickhouseApi.VERSION_RESERVATION_SIZE,
    }
    loaded.save()
    assert State(str(state_path)).tables_last_record_version == loaded.tables_last_record_version
