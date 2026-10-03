import datetime
import json
import re
import uuid
import os.path
import time
from logging import getLogger
from collections import defaultdict

from .binlog_replicator import LogEvent, EventType
from .table_structure import TableStructure
from .utils import GracefulKiller, format_floats
from .converter import strip_sql_comments
from .common import Status


logger = getLogger(__name__)

SQL_IDENTIFIER_RE = re.compile(r'`([^`]+)`|\b([A-Za-z_][A-Za-z0-9_]*)\b')


class DbReplicatorRealtime:
    # Constants for realtime replication
    SAVE_STATE_INTERVAL = 10
    STATS_DUMP_INTERVAL = 60
    BINLOG_TOUCH_INTERVAL = 120
    READ_LOG_INTERVAL = 0.3

    def __init__(self, replicator):
        self.replicator = replicator
        
        # Initialize internal state
        self.records_to_insert = defaultdict(dict)  # table_name => {record_id=>record, ...}
        self.records_to_delete = defaultdict(set)  # table_name => {record_id, ...}
        # table_name => {identity, ...}: previous versions of updated rows whose
        # ClickHouse identity (primary key, ORDER BY and PARTITION BY columns)
        # changed, so ReplacingMergeTree will not replace them.
        self.records_to_delete_by_identity = defaultdict(set)
        self.identity_columns_cache = {}
        self.last_save_state_time = 0
        self.last_dump_stats_time = 0
        self.last_dump_stats_process_time = 0
        self.last_insert_upload_time = 0
        self.last_delete_upload_time = 0
        self.last_binlog_touch_time = 0
        self.last_resume_skip_log_time = 0
        self.start_time = time.time()

    def preserve_unread_binlog_files_if_required(self):
        """Prevent producer retention from deleting events this sink has not read.

        The producer's retention job works from file mtimes.  Refresh only the
        current reader file and newer files: older files have already been consumed
        and can still age out normally.  Without this, a slow realtime consumer can
        permanently lose INSERT/UPDATE events when the retention period elapses.
        """
        current_time = time.time()
        if current_time - self.last_binlog_touch_time < self.BINLOG_TOUCH_INTERVAL:
            return

        file_reader = self.replicator.data_reader.current_file_reader
        if file_reader is None:
            return

        binlog_directory = os.path.join(
            self.replicator.config.binlog_replicator.data_dir,
            self.replicator.database,
        )
        if not os.path.isdir(binlog_directory):
            return

        first_unread_file = file_reader.file_num
        for entry in os.scandir(binlog_directory):
            if not entry.is_file() or not entry.name.endswith('.bin'):
                continue
            try:
                file_num = int(entry.name[:-4])
            except ValueError:
                continue
            if file_num >= first_unread_file:
                os.utime(entry.path, None)
        self.last_binlog_touch_time = current_time

    def run_realtime_replication(self):
        if self.replicator.initial_only:
            logger.info('skip running realtime replication, only initial replication was requested')
            self.replicator.state.remove()
            return

        # Close MySQL connection as it's not needed for realtime replication
        if self.replicator.mysql_api:
            self.replicator.mysql_api.close()
            self.replicator.mysql_api = None
            
        logger.info(f'running realtime replication from the position: {self.replicator.state.last_processed_transaction}')
        self.replicator.state.status = Status.RUNNING_REALTIME_REPLICATION
        self.replicator.state.save()
        self.replicator.data_reader.set_position(self.replicator.state.last_processed_transaction)

        killer = GracefulKiller()

        while not killer.kill_now:
            self.preserve_unread_binlog_files_if_required()
            if self.replicator.config.auto_restart_interval:
                curr_time = time.time()
                if curr_time - self.start_time >= self.replicator.config.auto_restart_interval:
                    logger.info('process restart (check auto_restart_interval config option)')
                    break

            event = self.replicator.data_reader.read_next_event()
            if event is None:
                time.sleep(self.READ_LOG_INTERVAL)
                self.upload_records_if_required(table_name=None)
                self.replicator.stats.no_events_count += 1
                self.log_stats_if_required()
                continue
            assert event.db_name == self.replicator.database
            if self.replicator.database != self.replicator.target_database:
                event.db_name = self.replicator.target_database
            self.handle_event(event)

        logger.info('stopping db_replicator')
        try:
            self.upload_records()
        except self.replicator.clickhouse_api.ShutdownRequested:
            logger.warning('skip final records upload because shutdown was requested')
        self.save_state_if_required(force=True)
        logger.info('stopped')

    def handle_event(self, event: LogEvent):
        checkpoint = self.replicator.state.last_processed_transaction_non_uploaded
        if checkpoint is not None:
            # Files written before the binlog position fix give every row event of
            # a MariaDB transaction the same id, so a row event with the
            # checkpoint's id may not have been applied yet.  Re-applying rows in
            # order is idempotent; skipping them loses data.  DDL has its own
            # position and must not be replayed.
            if (
                event.transaction_id < checkpoint or
                (event.transaction_id == checkpoint and event.event_type == EventType.QUERY.value)
            ):
                now = time.time()
                if now - self.last_resume_skip_log_time >= self.STATS_DUMP_INTERVAL:
                    self.last_resume_skip_log_time = now
                    logger.info(
                        f'replaying local binlog while resuming; skipped events through '
                        f'{self.replicator.state.last_processed_transaction_non_uploaded}'
                    )
                return

        logger.debug(f'processing event {event.transaction_id}, {event.event_type}, {event.table_name}')

        event_handlers = {
            EventType.ADD_EVENT.value: self.handle_insert_event,
            EventType.REMOVE_EVENT.value: self.handle_erase_event,
            EventType.QUERY.value: self.handle_query_event,
        }

        if not event.table_name or self.replicator.config.is_table_matches(event.table_name):
            event_handlers[event.event_type](event)

        self.replicator.stats.events_count += 1
        self.replicator.stats.last_transaction = event.transaction_id
        self.replicator.state.last_processed_transaction_non_uploaded = event.transaction_id

        self.upload_records_if_required(table_name=event.table_name, can_flush_deletes=True)

        self.save_state_if_required()
        self.log_stats_if_required()

    def save_state_if_required(self, force=False):
        curr_time = time.time()
        if curr_time - self.last_save_state_time < self.SAVE_STATE_INTERVAL and not force:
            return
        self.last_save_state_time = curr_time
        self.replicator.state.tables_last_record_version = self.replicator.clickhouse_api.tables_reserved_record_version
        self.replicator.state.save()

    @staticmethod
    def _strip_clickhouse_type_wrapper(field_type: str, wrapper: str) -> str | None:
        prefix = f'{wrapper}('
        stripped_type = field_type.strip()
        if not stripped_type.lower().startswith(prefix.lower()) or not stripped_type.endswith(')'):
            return None
        return stripped_type[len(prefix):-1].strip()

    @classmethod
    def _unwrap_clickhouse_type(cls, field_type: str) -> str:
        stripped_type = field_type.strip()
        wrapped_type = cls._strip_clickhouse_type_wrapper(stripped_type, 'Nullable')
        if wrapped_type is not None:
            return cls._unwrap_clickhouse_type(wrapped_type)
        wrapped_type = cls._strip_clickhouse_type_wrapper(stripped_type, 'LowCardinality')
        if wrapped_type is not None:
            return cls._unwrap_clickhouse_type(wrapped_type)
        return stripped_type

    @classmethod
    def _is_clickhouse_enum_type(cls, field_type: str) -> bool:
        lower_type = cls._unwrap_clickhouse_type(field_type).lower()
        return lower_type.startswith('enum8(') or lower_type.startswith('enum16(')

    @classmethod
    def _is_clickhouse_string_literal_type(cls, field_type: str) -> bool:
        lower_type = cls._unwrap_clickhouse_type(field_type).lower()
        return (
            lower_type == 'string' or
            lower_type.startswith('fixedstring(') or
            cls._is_clickhouse_enum_type(field_type)
        )

    @classmethod
    def _is_clickhouse_temporal_literal_type(cls, field_type: str) -> bool:
        lower_type = cls._unwrap_clickhouse_type(field_type).lower()
        return (
            lower_type == 'date' or
            lower_type == 'date32' or
            lower_type.startswith('datetime')
        )

    @staticmethod
    def _escape_clickhouse_string(value):
        return str(value).replace('\\', '\\\\').replace("'", "\\'")

    @classmethod
    def _format_datetime_value(cls, field_type: str, value: datetime.datetime):
        """Literal for the exact instant clickhouse-connect stores for ``value``.

        A quoted string would be parsed in the server timezone, while inserts
        encode naive datetimes in the client's local timezone (x.timestamp());
        when they differ, deletes silently match nothing.
        """
        seconds = int(value.timestamp())
        microseconds = value.microsecond
        precision_match = re.match(r'datetime64\((\d+)', cls._unwrap_clickhouse_type(field_type).lower())
        if precision_match is None:
            microseconds = 0  # DateTime stores whole seconds
        else:
            precision = min(int(precision_match.group(1)), 6)
            scale = 10 ** (6 - precision)
            microseconds = microseconds // scale * scale
        return f'fromUnixTimestamp64Micro({seconds * 1000000 + microseconds})'

    @classmethod
    def _format_primary_key_value(cls, field_type: str, value):
        if value is None:
            return 'NULL'
        if isinstance(value, uuid.UUID):
            return f"'{value}'"
        if isinstance(value, datetime.datetime):
            return cls._format_datetime_value(field_type, value)
        if isinstance(value, (bytes, bytearray)):
            # str(b'..') would produce the Python repr, which matches nothing
            return f"unhex('{bytes(value).hex()}')"
        if cls._is_clickhouse_enum_type(field_type) and not isinstance(value, str):
            return value
        if (
            cls._is_clickhouse_string_literal_type(field_type) or
            cls._is_clickhouse_temporal_literal_type(field_type)
        ):
            return f"'{cls._escape_clickhouse_string(value)}'"
        return value

    def _get_record_id(self, ch_table_structure, record: list):
        result = []
        for idx in ch_table_structure.primary_key_ids:
            field_type = ch_table_structure.fields[idx].field_type
            result.append(self._format_primary_key_value(field_type, record[idx]))
        return ','.join(map(str, result))

    def handle_insert_event(self, event: LogEvent):
        if self.replicator.config.debug_log_level:
            logger.debug(
                f'processing insert event: {event.transaction_id}, '
                f'table: {event.table_name}, '
                f'records: {event.records}',
            )
        self.replicator.stats.insert_events_count += 1
        self.replicator.stats.insert_records_count += len(event.records)

        mysql_table_structure = self.replicator.state.tables_structure[event.table_name][0]
        clickhouse_table_structure = self.replicator.state.tables_structure[event.table_name][1]
        if not clickhouse_table_structure.primary_keys:
            logger.error(
                f'dropping {len(event.records)} rows for {event.table_name} at {event.transaction_id}: '
                'table has no primary key, so it has no ClickHouse table yet'
            )
            return
        records = self.replicator.converter.convert_records(event.records, mysql_table_structure, clickhouse_table_structure)

        current_table_records_to_insert = self.records_to_insert[event.table_name]
        current_table_records_to_delete = self.records_to_delete[event.table_name]
        current_table_identities_to_delete = self.records_to_delete_by_identity[event.table_name]
        identity_ids = self._get_identity_column_ids(event.table_name, clickhouse_table_structure)
        before_changes = event.before_changes or []
        for idx, record in enumerate(records):
            record_id = self._get_record_id(clickhouse_table_structure, record)
            current_table_records_to_insert[record_id] = record
            current_table_records_to_delete.discard(record_id)

            identity = self._get_identity(clickhouse_table_structure, identity_ids, record)
            # This row is the newest version of that identity again.
            current_table_identities_to_delete.discard(identity)

            changes = before_changes[idx] if idx < len(before_changes) else None
            if not changes or self.replicator.config.ignore_deletes:
                continue
            if not any(column_idx in identity_ids for column_idx in changes):
                continue
            # The update moved the row to another sorting key or partition: the
            # previous version is a different ClickHouse row and must be removed
            # by its full old identity (deleting by primary key would also remove
            # the new version).
            previous_raw = list(event.records[idx])
            for column_idx, value in changes.items():
                previous_raw[column_idx] = value
            previous_record = self.replicator.converter.convert_records(
                [previous_raw], mysql_table_structure, clickhouse_table_structure,
            )[0]
            previous_identity = self._get_identity(clickhouse_table_structure, identity_ids, previous_record)
            if previous_identity != identity:
                current_table_identities_to_delete.add(previous_identity)

    def _get_identity_column_ids(self, table_name, ch_table_structure):
        """Columns that tell ClickHouse rows apart: primary key, ORDER BY, PARTITION BY."""
        field_names = [field.name for field in ch_table_structure.fields]
        cache_key = (table_name, tuple(field_names), tuple(ch_table_structure.primary_keys))
        identity_ids = self.identity_columns_cache.get(cache_key)
        if identity_ids is not None:
            return identity_ids
        config = self.replicator.config
        names = set(ch_table_structure.primary_keys)
        expressions = (
            config.get_order_bys(self.replicator.database, table_name) +
            config.get_partition_bys(self.replicator.database, table_name)
        )
        for expression in expressions:
            for quoted, plain in SQL_IDENTIFIER_RE.findall(expression):
                name = quoted or plain
                if name in field_names:
                    names.add(name)
        identity_ids = [idx for idx, name in enumerate(field_names) if name in names]
        self.identity_columns_cache[cache_key] = identity_ids
        return identity_ids

    def _get_identity(self, ch_table_structure, identity_ids, record):
        return ','.join(
            str(self._format_primary_key_value(ch_table_structure.fields[idx].field_type, record[idx]))
            for idx in identity_ids
        )

    def handle_erase_event(self, event: LogEvent):
        if self.replicator.config.debug_log_level:
            logger.debug(
                f'processing erase event: {event.transaction_id}, '
                f'table: {event.table_name}, '
                f'records: {event.records}',
            )
        
        # If ignore_deletes is enabled, skip processing delete events
        if self.replicator.config.ignore_deletes:
            if self.replicator.config.debug_log_level:
                logger.debug(
                    f'ignoring erase event (ignore_deletes=True): {event.transaction_id}, '
                    f'table: {event.table_name}, '
                    f'records: {len(event.records)}',
                )
            return
            
        self.replicator.stats.erase_events_count += 1
        self.replicator.stats.erase_records_count += len(event.records)

        table_structure_ch: TableStructure = self.replicator.state.tables_structure[event.table_name][1]
        table_structure_mysql: TableStructure = self.replicator.state.tables_structure[event.table_name][0]
        if not table_structure_ch.primary_keys:
            logger.error(
                f'dropping {len(event.records)} deletes for {event.table_name} at {event.transaction_id}: '
                'table has no primary key, so it has no ClickHouse table yet'
            )
            return

        records = self.replicator.converter.convert_records(
            event.records, table_structure_mysql, table_structure_ch, only_primary=True,
        )
        keys_to_remove = [self._get_record_id(table_structure_ch, record) for record in records]

        current_table_records_to_insert = self.records_to_insert[event.table_name]
        current_table_records_to_delete = self.records_to_delete[event.table_name]
        for record_id in keys_to_remove:
            current_table_records_to_delete.add(record_id)
            current_table_records_to_insert.pop(record_id, None)

    def handle_query_event(self, event: LogEvent):
        if self.replicator.config.debug_log_level:
            logger.debug(f'processing query event: {event.transaction_id}, query: {event.records}')
        query = strip_sql_comments(event.records)
        query_lower = query.lower()
        handler = None
        if query_lower.startswith('alter'):
            handler = self.handle_alter_query
        elif query_lower.startswith('create table'):
            handler = self.handle_create_table_query
        elif query_lower.startswith('drop table'):
            handler = self.handle_drop_table_query
        elif query_lower.startswith('rename table'):
            handler = self.handle_rename_table_query
        elif query_lower.startswith('truncate'):
            handler = self.handle_truncate_query
        if handler is None:
            return

        # DDL is a barrier.  Buffered rows were converted with the old structure,
        # so flush all of them (waiting out mutation backpressure) before changing
        # it.  Afterwards checkpoint the DDL event itself: ClickHouse DDL has side
        # effects that a restart must never replay from an older checkpoint.
        self.upload_records(can_flush_deletes=True, defer_deletes=False)
        if self.has_pending_records():
            raise Exception(f'records still buffered before DDL at {event.transaction_id}')
        # Persist "everything before this DDL is applied" first.  If the process
        # dies after ClickHouse ran the DDL, a restart then replays only the
        # (idempotent) DDL, never row events converted for the old structure.
        # The checkpoint sits just below the DDL's id so that rows sharing a
        # legacy id with the previous event are not replayed either.
        log_file, log_pos = event.transaction_id
        self.replicator.state.last_processed_transaction = (log_file, log_pos - 1)
        self.replicator.state.last_processed_transaction_non_uploaded = (log_file, log_pos - 1)
        self.save_state_if_required(force=True)
        handler(query, event.db_name)
        self.replicator.state.last_processed_transaction = event.transaction_id
        self.replicator.state.last_processed_transaction_non_uploaded = event.transaction_id
        self.save_state_if_required(force=True)

    def handle_alter_query(self, query, db_name):
        self.replicator.converter.convert_alter_query(query, db_name)

    def handle_create_table_query(self, query, db_name):
        _, table_name, matches_config = self.replicator.converter.get_create_table_db_and_table_name(query, db_name)
        if not matches_config:
            logger.info(f'CREATE TABLE: table {table_name} does not match config, skipping')
            return

        mysql_structure, ch_structure = self.replicator.converter.parse_create_table_query(
            query, allow_missing_primary_key=True,
        )
        target_table_name = self.replicator.get_target_table_name(mysql_structure.table_name)
        ch_structure.table_name = target_table_name
        ch_structure.if_not_exists = True
        self.replicator.state.tables_structure[mysql_structure.table_name] = (mysql_structure, ch_structure)
        if not ch_structure.primary_keys:
            # Laravel and similar tools create the table first and add the
            # primary key with a following ALTER TABLE.
            logger.warning(
                f'CREATE TABLE: table {table_name} has no primary key yet; '
                'the ClickHouse table is created when one is added'
            )
            return
        self.replicator.create_clickhouse_table(mysql_structure.table_name, ch_structure)

    def handle_drop_table_query(self, query, db_name):
        tokens = query.split()
        if tokens[0].lower() != 'drop' or tokens[1].lower() != 'table':
            raise Exception('wrong drop table query', query)

        if_exists = (len(tokens) > 4 and
                tokens[2].lower() == 'if' and
                tokens[3].lower() == 'exists')
        if if_exists:
            del tokens[2:4]  # Remove the 'IF', 'EXISTS' tokens

        if len(tokens) != 3:
            raise Exception('wrong token count', query)

        db_name, table_name, matches_config = self.replicator.converter.get_db_and_table_name(tokens[2], db_name)
        if not matches_config:
            return

        target_table_name = self.replicator.get_target_table_name(table_name)
        if table_name in self.replicator.state.tables_structure:
            self.replicator.state.tables_structure.pop(table_name)
        self.records_to_insert.pop(table_name, None)
        self.records_to_delete.pop(table_name, None)
        self.records_to_delete_by_identity.pop(table_name, None)
        on_cluster = self.replicator.clickhouse_api.get_on_cluster_clause()
        # Always IF EXISTS: MySQL already validated the drop, and the ClickHouse
        # table may be absent (no primary key yet, or a replayed event).
        self.replicator.clickhouse_api.execute_command(f'DROP TABLE IF EXISTS `{db_name}`.`{target_table_name}` {on_cluster}')

    def handle_rename_table_query(self, query, db_name):
        tokens = query.split()
        if tokens[0].lower() != 'rename' or tokens[1].lower() != 'table':
            raise Exception('wrong rename table query', query)

        ch_clauses = []
        for rename_clause in ' '.join(tokens[2:]).split(','):
            tokens = rename_clause.split()

            if len(tokens) != 3:
                raise Exception('wrong token count', query)
            if tokens[1].lower() != 'to':
                raise Exception('"to" keyword expected', query)

            src_db_name, src_table_name, matches_config = self.replicator.converter.get_db_and_table_name(tokens[0], db_name)
            dest_db_name, dest_table_name, _ = self.replicator.converter.get_db_and_table_name(tokens[2], db_name)
            if not matches_config:
                continue

            if src_db_name != self.replicator.target_database or dest_db_name != self.replicator.target_database:
                raise Exception('cross databases table renames not implemented', tokens)
            
            src_target_table_name = self.replicator.get_target_table_name(src_table_name)
            dest_target_table_name = self.replicator.get_target_table_name(dest_table_name)
            
            if src_table_name in self.replicator.state.tables_structure:
                mysql_structure, ch_structure = self.replicator.state.tables_structure.pop(src_table_name)
                mysql_structure.table_name = dest_table_name
                ch_structure.table_name = dest_target_table_name
                self.replicator.state.tables_structure[dest_table_name] = (mysql_structure, ch_structure)
                if not ch_structure.primary_keys:
                    # No ClickHouse table exists until the primary key is added.
                    continue

            ch_clauses.append(f"`{src_db_name}`.`{src_target_table_name}` TO `{dest_db_name}`.`{dest_target_table_name}`")
        if not ch_clauses:
            return
        on_cluster = self.replicator.clickhouse_api.get_on_cluster_clause()
        self.replicator.clickhouse_api.execute_command(f'RENAME TABLE {", ".join(ch_clauses)} {on_cluster}')

    def handle_truncate_query(self, query, db_name):
        """Handle TRUNCATE TABLE operations by clearing data in ClickHouse"""
        tokens = query.strip().split()
        if len(tokens) < 2 or tokens[0].lower() != 'truncate':
            raise Exception('Invalid TRUNCATE query format', query)

        # MySQL supports both "TRUNCATE TABLE table_name" and "TRUNCATE table_name"
        if tokens[1].lower() == 'table':
            if len(tokens) < 3:
                raise Exception('Invalid TRUNCATE query format', query)
            table_token = tokens[2]
        else:
            table_token = tokens[1]
        
        # Parse database and table name from the token
        db_name, table_name, matches_config = self.replicator.converter.get_db_and_table_name(table_token, db_name)
        if not matches_config:
            return

        # Check if table exists in our tracking
        if table_name not in self.replicator.state.tables_structure:
            logger.warning(f'TRUNCATE: Table {table_name} not found in tracked tables, skipping')
            return

        # Clear any pending records for this table
        if table_name in self.records_to_insert:
            self.records_to_insert[table_name].clear()
        if table_name in self.records_to_delete:
            self.records_to_delete[table_name].clear()
        if table_name in self.records_to_delete_by_identity:
            self.records_to_delete_by_identity[table_name].clear()

        if not self.replicator.state.tables_structure[table_name][1].primary_keys:
            logger.info(f'TRUNCATE: table {table_name} has no ClickHouse table yet, skipping')
            return

        target_table_name = self.replicator.get_target_table_name(table_name)
        # Execute TRUNCATE on ClickHouse
        logger.info(f'Executing TRUNCATE on ClickHouse table: {db_name}.{target_table_name}')
        on_cluster = self.replicator.clickhouse_api.get_on_cluster_clause()
        self.replicator.clickhouse_api.execute_command(f'TRUNCATE TABLE `{db_name}`.`{target_table_name}` {on_cluster}')

    def log_stats_if_required(self):
        curr_time = time.time()
        if curr_time - self.last_dump_stats_time < self.STATS_DUMP_INTERVAL:
            return

        curr_process_time = time.process_time()

        time_spent = curr_time - self.last_dump_stats_time
        process_time_spent = curr_process_time - self.last_dump_stats_process_time

        if time_spent > 0.0:
            self.replicator.stats.cpu_load = process_time_spent / time_spent

        self.last_dump_stats_time = curr_time
        self.last_dump_stats_process_time = curr_process_time
        logger.info(f'stats: {json.dumps(format_floats(self.replicator.stats.__dict__))}')
        logger.info(f'ch_stats: {json.dumps(format_floats(self.replicator.clickhouse_api.get_stats()))}')
        # Reset stats for next period - reuse parent's stats object
        self.replicator.stats = type(self.replicator.stats)()

    def upload_records_if_required(self, table_name, can_flush_deletes=None):
        need_insert_dump = False
        need_delete_dump = False
        curr_time = time.time()
        has_pending_inserts = any(self.records_to_insert.values())
        has_pending_deletes = any(self.records_to_delete.values()) or any(self.records_to_delete_by_identity.values())

        if table_name is not None:
            if len(self.records_to_insert[table_name]) >= self.replicator.config.realtime_insert_flush_batch_size:
                need_insert_dump = True
            pending_table_deletes = (
                len(self.records_to_delete[table_name]) + len(self.records_to_delete_by_identity[table_name])
            )
            if pending_table_deletes >= self.replicator.config.realtime_delete_flush_batch_size:
                need_delete_dump = True

        if (
            has_pending_inserts and
            curr_time - self.last_insert_upload_time >= self.replicator.config.realtime_insert_flush_interval
        ):
            need_insert_dump = True
        if (
            has_pending_deletes and
            curr_time - self.last_delete_upload_time >= self.replicator.config.realtime_delete_flush_interval
        ):
            need_delete_dump = True

        if can_flush_deletes is None:
            can_flush_deletes = need_delete_dump

        if not need_insert_dump and not (need_delete_dump and can_flush_deletes):
            return

        self.upload_records(can_flush_inserts=need_insert_dump, can_flush_deletes=need_delete_dump and can_flush_deletes)

    def upload_records(self, can_flush_inserts=True, can_flush_deletes=True, defer_deletes=True):
        logger.debug(
            f'upload records, to insert: {len(self.records_to_insert)}, to delete: {len(self.records_to_delete)}',
        )

        if can_flush_inserts:
            for table_name, id_to_records in list(self.records_to_insert.items()):
                records = list(id_to_records.values())
                if not records:
                    continue
                _, ch_table_structure = self.replicator.state.tables_structure[table_name]
                target_table_name = self.replicator.get_target_table_name(table_name)
                if self.replicator.config.debug_log_level:
                    logger.debug(f'inserting into {target_table_name}, records: {records}')
                self.replicator.clickhouse_api.insert(target_table_name, records, table_structure=ch_table_structure)
                self.records_to_insert[table_name].clear()
            self.last_insert_upload_time = time.time()

        if can_flush_deletes:
            for table_name, keys_to_remove in list(self.records_to_delete.items()):
                if not keys_to_remove:
                    continue
                table_structure: TableStructure = self.replicator.state.tables_structure[table_name][0]
                primary_key_names = table_structure.primary_keys
                target_table_name = self.replicator.get_target_table_name(table_name)
                if self.replicator.config.debug_log_level:
                    logger.debug(f'erasing from {target_table_name}, primary key: {primary_key_names}, values: {keys_to_remove}')
                erased = self.replicator.clickhouse_api.erase(
                    table_name=target_table_name,
                    field_name=primary_key_names,
                    field_values=keys_to_remove,
                    defer_on_backpressure=defer_deletes,
                )
                if erased:
                    self.records_to_delete[table_name].clear()
                else:
                    # ClickHouse is applying too many mutations right now;
                    # keep the keys queued and let a later flush retry them.
                    continue
            for table_name, identities_to_remove in list(self.records_to_delete_by_identity.items()):
                if not identities_to_remove:
                    continue
                _, ch_table_structure = self.replicator.state.tables_structure[table_name]
                identity_ids = self._get_identity_column_ids(table_name, ch_table_structure)
                erased = self.replicator.clickhouse_api.erase(
                    table_name=self.replicator.get_target_table_name(table_name),
                    field_name=[ch_table_structure.fields[idx].name for idx in identity_ids],
                    field_values=identities_to_remove,
                    defer_on_backpressure=defer_deletes,
                )
                if erased:
                    identities_to_remove.clear()
            self.last_delete_upload_time = time.time()

        if not self.has_pending_records():
            self.replicator.state.last_processed_transaction = self.replicator.state.last_processed_transaction_non_uploaded
            self.save_state_if_required()
        elif can_flush_inserts:
            logger.debug('state position is not advanced because realtime delete records are still buffered')

    def has_pending_records(self):
        return (
            any(self.records_to_insert.values()) or
            any(self.records_to_delete.values()) or
            any(self.records_to_delete_by_identity.values())
        )
