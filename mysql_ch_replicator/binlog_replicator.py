import pickle
import struct
import time
import os
import os.path
import json
import random
import re

from enum import Enum
from logging import getLogger
from dataclasses import dataclass

from pymysql.err import OperationalError

from .pymysqlreplication import BinLogStreamReader
from .pymysqlreplication.row_event import (
    DeleteRowsEvent,
    UpdateRowsEvent,
    WriteRowsEvent,
)
from .pymysqlreplication.event import QueryEvent

from .config import Settings, BinlogReplicatorSettings
from .utils import GracefulKiller


logger = getLogger(__name__)

# ER_MASTER_FATAL_ERROR_READING_BINLOG, e.g. "Could not find first log file name in binary log index file"
BINLOG_NOT_AVAILABLE_ERROR_CODE = 1236


class EventType(Enum):
    UNKNOWN = 0
    ADD_EVENT = 1
    REMOVE_EVENT = 2
    QUERY = 3


@dataclass
class LogEvent:
    transaction_id: tuple = 0  # (file_name, log_pos)
    db_name: str = ''
    table_name: str = ''
    records: object = None
    event_type: int = EventType.UNKNOWN.value
    # UPDATE rows only: per record, {column index: value before the update} for
    # the columns the update changed (None if nothing changed).  Lets the consumer
    # remove the previous version when a ClickHouse sorting/partition key moved.
    before_changes: list = None


class FileWriter:
    FLUSH_INTERVAL = 1

    def __init__(self, file_path):
        self.num_records = 0
        self.file = open(file_path, 'wb')
        self.last_flush_time = 0

    def close(self):
        self.file.close()

    def write_event(self, log_event):
        data = pickle.dumps(log_event)
        data_size = len(data)
        data = struct.pack('>I', data_size) + data
        self.file.write(data)
        curr_time = time.time()
        if curr_time - self.last_flush_time > FileWriter.FLUSH_INTERVAL:
            self.file.flush()
        if log_event.event_type == EventType.QUERY.value:
            self.num_records += 1  # records is the SQL text
        else:
            self.num_records += len(log_event.records)


class FileReader:
    def __init__(self, file_path):
        self.file_path = file_path
        self.file = open(file_path, 'rb')
        self.current_buffer = b''
        self.file_num = int(os.path.basename(file_path).split('.')[0])

    def close(self):
        self.file.close()

    def read_next_event(self) -> LogEvent:

        # read size if we don't have enough bytes to get size
        if len(self.current_buffer) < 4:
            self.current_buffer += self.file.read(4 - len(self.current_buffer))

        # still no size - unable to read
        if len(self.current_buffer) < 4:
            return None

        size_data = self.current_buffer[:4]
        size_to_read = struct.unpack('>I', size_data)[0]

        # read
        if len(self.current_buffer) != size_to_read + 4:
            self.current_buffer += self.file.read(size_to_read + 4 - len(self.current_buffer))

        if len(self.current_buffer) != size_to_read + 4:
            return None

        event = pickle.loads(self.current_buffer[4:])
        self.current_buffer = b''
        return event


def get_existing_file_nums(data_dir, db_name):
    db_path = os.path.join(data_dir, db_name)
    if not os.path.exists(db_path):
        os.mkdir(db_path)
    existing_files = os.listdir(db_path)
    existing_files = [f for f in existing_files if f.endswith('.bin')]
    existing_file_nums = sorted([int(f.split('.')[0]) for f in existing_files])
    return existing_file_nums


def get_file_name_by_num(data_dir, db_name, file_num):
    return os.path.join(data_dir, db_name, f'{file_num}.bin')


class DataReader:
    GAP_CHECK_INTERVAL = 60

    def __init__(self, replicator_settings: BinlogReplicatorSettings, db_name: str):
        self.data_dir = replicator_settings.data_dir
        self.db_name = db_name
        self.current_file_reader: FileReader = None
        self.last_gap_check_time = 0

    def get_last_transaction_id(self):
        # The newest file can still be empty right after rotation; fall back to
        # the newest file that has events.
        for file_num in reversed(get_existing_file_nums(self.data_dir, self.db_name)):
            file_reader = FileReader(get_file_name_by_num(self.data_dir, self.db_name, file_num))
            last_transaction_id = None
            while True:
                event = file_reader.read_next_event()
                if event is None:
                    break
                last_transaction_id = event.transaction_id
            file_reader.close()
            if last_transaction_id is not None:
                return last_transaction_id
        return None

    def get_last_file_name(self):
        existing_file_nums = get_existing_file_nums(self.data_dir, self.db_name)
        if existing_file_nums:
            last_file_num = max(existing_file_nums)
            file_name = f'{last_file_num}.bin'
            file_name = os.path.join(self.data_dir, self.db_name, file_name)
            return file_name
        return None

    def get_first_transaction_id(self):
        existing_file_nums = get_existing_file_nums(self.data_dir, self.db_name)
        if not existing_file_nums:
            return None
        first_file_num = min(existing_file_nums)
        return self.get_first_transaction_in_file(first_file_num)

    def get_first_transaction_in_file(self, file_num):
        file_name = get_file_name_by_num(self.data_dir, self.db_name, file_num)
        file_reader = FileReader(file_name)
        try:
            first_event = file_reader.read_next_event()
        finally:
            file_reader.close()
        if first_event is None:
            return None
        return first_event.transaction_id

    def file_has_transaction(self, file_num, transaction_id) -> bool:
        file_name = get_file_name_by_num(self.data_dir, self.db_name, file_num)
        reader = FileReader(file_name)
        while True:
            event = reader.read_next_event()
            if event is None:
                break
            if event.transaction_id == transaction_id:
                reader.close()
                return True
        return False

    def get_file_with_transaction(self, existing_file_nums, transaction_id):
        matching_file_num = None
        prev_file_num = None
        for file_num in existing_file_nums:
            file_first_transaction = self.get_first_transaction_in_file(file_num)
            if file_first_transaction > transaction_id:
                matching_file_num = prev_file_num
                break
            prev_file_num = file_num
        if matching_file_num is None:
            matching_file_num = existing_file_nums[-1]

        idx = existing_file_nums.index(matching_file_num)
        for i in range(max(0, idx-10), idx+10):
            if i >= len(existing_file_nums):
                break
            file_num = existing_file_nums[i]
            if self.file_has_transaction(file_num, transaction_id):
                return file_num

        raise Exception('transaction not found', transaction_id)

    def set_position(self, transaction_id):
        existing_file_nums = get_existing_file_nums(self.data_dir, self.db_name)

        if transaction_id is None:
            # todo: handle empty files case
            if not existing_file_nums:
                self.current_file_reader = None
                logger.info(f'set position - no files found')
                return

            matching_file_num = existing_file_nums[0]
            file_name = get_file_name_by_num(self.data_dir, self.db_name, matching_file_num)
            self.current_file_reader = FileReader(file_name)
            logger.info(f'set position to the first file {file_name}')
            return

        # Start at the newest file whose first event is strictly older than the
        # checkpoint.  Scan backwards instead of binary searching: first ids are
        # not monotonic across files (after a producer restart the new file
        # re-emits events from an older checkpoint), empty files have no first
        # id, and with legacy shared MariaDB ids the checkpoint's transaction may
        # start in the previous file.  Every event at or after that file's first
        # id is in it or a later file, and only the first event of each file is
        # read, so this stays quick even with a large unread backlog.
        matching_file_num = existing_file_nums[0]
        for file_num in reversed(existing_file_nums):
            first_transaction = self.get_first_transaction_in_file(file_num)
            if first_transaction is not None and first_transaction < transaction_id:
                matching_file_num = file_num
                break

        file_name = get_file_name_by_num(self.data_dir, self.db_name, matching_file_num)
        logger.info(f'set position to {file_name}')

        # Start at the beginning of the selected file.  The realtime handler
        # already suppresses events at or before its persisted checkpoint.
        # Avoid scanning a potentially multi-gigabyte pickle stream here,
        # which otherwise prevents the realtime loop (and its stats heartbeat)
        # from starting after an automatic restart.
        self.current_file_reader = FileReader(file_name)
        logger.info(
            f'resuming from start of {file_name}; events through {transaction_id} '
            'will be skipped by the realtime checkpoint'
        )

    def read_next_event(self) -> LogEvent:
        if self.current_file_reader is None:
            # no file reader - try to read from the beginning
            existing_file_nums = get_existing_file_nums(self.data_dir, self.db_name)
            if not existing_file_nums:
                return None
            file_num = existing_file_nums[0]
            file_name = get_file_name_by_num(self.data_dir, self.db_name, file_num)
            self.current_file_reader = FileReader(file_name)
            return self.read_next_event()

        result = self.current_file_reader.read_next_event()

        if result is None:
            # no result in current file - check if new file available
            next_file_num = self.current_file_reader.file_num + 1
            next_file_path = get_file_name_by_num(self.data_dir, self.db_name, next_file_num)
            if not os.path.exists(next_file_path):
                next_file_num = self._find_file_after_gap()
                if next_file_num is None:
                    return None
                next_file_path = get_file_name_by_num(self.data_dir, self.db_name, next_file_num)
            if self.current_file_reader.current_buffer:
                logger.warning(
                    f'{self.current_file_reader.file_path} ends with an incomplete event '
                    f'({len(self.current_file_reader.current_buffer)} bytes); continuing with {next_file_path}'
                )
            logger.debug(f'switching to next file {next_file_path}')
            self.current_file_reader.close()
            self.current_file_reader = FileReader(next_file_path)
            return self.read_next_event()

        return result

    def _find_file_after_gap(self):
        """Return the first file after a hole in the numbering, at most once a minute.

        The producer numbers files contiguously, but a file removed out of band
        must not stop the reader forever while newer files keep arriving.
        """
        now = time.time()
        if now - self.last_gap_check_time < self.GAP_CHECK_INTERVAL:
            return None
        self.last_gap_check_time = now
        current_file_num = self.current_file_reader.file_num
        newer_file_nums = [
            file_num for file_num in get_existing_file_nums(self.data_dir, self.db_name)
            if file_num > current_file_num
        ]
        if not newer_file_nums:
            return None
        logger.error(
            f'local binlog files {current_file_num + 1}..{newer_file_nums[0] - 1} are missing; '
            f'events in them are lost, continuing with file {newer_file_nums[0]}'
        )
        return newer_file_nums[0]


class DataWriter:
    def __init__(self, replicator_settings: BinlogReplicatorSettings):
        self.data_dir = replicator_settings.data_dir
        if not os.path.exists(self.data_dir):
            os.mkdir(self.data_dir)
        self.records_per_file = replicator_settings.records_per_file
        self.db_file_writers: dict = {}  # db_name => FileWriter

    def store_event(self, log_event: LogEvent):
        logger.debug(f'store event {log_event.transaction_id}')
        file_writer = self.get_or_create_file_writer(log_event.db_name)
        file_writer.write_event(log_event)

    def get_or_create_file_writer(self, db_name: str) -> FileWriter:
        file_writer = self.db_file_writers.get(db_name)
        if file_writer is not None:
            if file_writer.num_records >= self.records_per_file:
                file_writer.close()
                del self.db_file_writers[db_name]
                file_writer = None
        if file_writer is None:
            file_writer = self.create_file_writer(db_name)
            self.db_file_writers[db_name] = file_writer
        return file_writer

    def create_file_writer(self, db_name: str) -> FileWriter:
        next_free_file = self.get_next_file_name(db_name)
        return FileWriter(next_free_file)

    def get_next_file_name(self, db_name: str):
        existing_file_nums = get_existing_file_nums(self.data_dir, db_name)

        last_file_num = 0
        if existing_file_nums:
            last_file_num = max(existing_file_nums)

        new_file_num = last_file_num + 1
        new_file_name = f'{new_file_num}.bin'
        new_file_name = os.path.join(self.data_dir, db_name, new_file_name)
        return new_file_name

    def remove_old_files(self, ts_from):
        PRESERVE_FILES_COUNT = 5

        subdirs = [f.path for f in os.scandir(self.data_dir) if f.is_dir()]
        for db_name in subdirs:
            existing_file_nums = get_existing_file_nums(self.data_dir, db_name)[:-1]
            for file_num in existing_file_nums[:-PRESERVE_FILES_COUNT]:
                file_path = os.path.join(self.data_dir, db_name, f'{file_num}.bin')
                modify_time = os.path.getmtime(file_path)
                if modify_time <= ts_from:
                    os.remove(file_path)

    def close_all(self):
        for file_writer in self.db_file_writers.values():
            file_writer.close()


class State:

    def __init__(self, file_name):
        self.file_name = file_name
        self.last_seen_transaction = None
        self.prev_last_seen_transaction = None
        self.pid = None
        self.load()

    def load(self):
        file_name = self.file_name
        if not os.path.exists(file_name):
            return
        data = open(file_name, 'rt').read()
        data = json.loads(data)
        self.last_seen_transaction = data['last_seen_transaction']
        self.prev_last_seen_transaction = data['prev_last_seen_transaction']
        self.pid = data.get('pid', None)
        if self.last_seen_transaction is not None:
            self.last_seen_transaction = tuple(self.last_seen_transaction)
        if self.prev_last_seen_transaction is not None:
            self.prev_last_seen_transaction = tuple(self.prev_last_seen_transaction)

    def save(self):
        file_name = self.file_name
        data = json.dumps({
            'last_seen_transaction': self.last_seen_transaction,
            'prev_last_seen_transaction': self.prev_last_seen_transaction,
            'pid': os.getpid(),
        })
        with open(file_name + '.tmp', 'wt') as f:
            f.write(data)
        os.rename(file_name + '.tmp', file_name)


class BinlogReplicator:
    SAVE_UPDATE_INTERVAL = 60
    BINLOG_CLEAN_INTERVAL = 5 * 60
    READ_LOG_INTERVAL = 0.3

    def __init__(self, settings: Settings):
        self.settings = settings
        self.mysql_settings = settings.mysql
        self.replicator_settings = settings.binlog_replicator
        mysql_settings = {
            'host': self.mysql_settings.host,
            'port': self.mysql_settings.port,
            'user': self.mysql_settings.user,
            'passwd': self.mysql_settings.password,
            'charset': self.mysql_settings.charset,
        }
        self.data_writer = DataWriter(self.replicator_settings)
        self.state = State(os.path.join(self.replicator_settings.data_dir, 'state.json'))
        logger.info(f'state start position: {self.state.prev_last_seen_transaction}')

        log_file, log_pos = None, None
        if self.state.prev_last_seen_transaction:
            # A row event can depend on a TABLE_MAP event earlier in the same
            # statement.  The persisted position is an arbitrary event position,
            # so resuming there can leave the stream without the table map and
            # silently discard the remainder of a large row batch.  Start at the
            # beginning of the checkpoint's file, rebuild the table map, and
            # suppress events until the checkpoint is reached.
            log_file, _ = self.state.prev_last_seen_transaction
            log_pos = 4
        self.resume_transaction_id = self.state.prev_last_seen_transaction
        self.resume_transaction_seen = self.resume_transaction_id is None

        self.stream = BinLogStreamReader(
            connection_settings=mysql_settings,
            server_id=random.randint(1, 2**32-2),
            blocking=False,
            resume_stream=True,
            log_pos=log_pos,
            log_file=log_file,
            mysql_timezone=settings.mysql_timezone,
        )
        self.last_state_update = 0
        self.last_binlog_clear_time = 0

    def clear_old_binlog_if_required(self):
        curr_time = time.time()
        if curr_time - self.last_binlog_clear_time < BinlogReplicator.BINLOG_CLEAN_INTERVAL:
            return

        self.last_binlog_clear_time = curr_time
        self.data_writer.remove_old_files(curr_time - self.replicator_settings.binlog_retention_period)

    @classmethod
    def _try_parse_db_name_from_query(cls, query: str) -> str:
        """
         Extract the database name from a MySQL CREATE TABLE or ALTER TABLE query.
         Supports multiline queries and quoted identifiers that may include special characters.

         Examples:
           - CREATE TABLE `mydb`.`mytable` ( ... )
           - ALTER TABLE mydb.mytable ADD COLUMN id int NOT NULL
           - CREATE TABLE IF NOT EXISTS mydb.mytable ( ... )
           - ALTER TABLE "mydb"."mytable" ...
           - CREATE TABLE IF NOT EXISTS `multidb` . `multitable` ( ... )
           - CREATE TABLE `replication-test_db`.`test_table_2` ( ... )

         Returns the database name, or an empty string if not found.
         """
        # Updated regex:
        # 1. Matches optional leading whitespace.
        # 2. Matches "CREATE TABLE" or "ALTER TABLE" (with optional IF NOT EXISTS).
        # 3. Optionally captures a database name, which can be either:
        #      - Quoted (using backticks or double quotes) and may contain special characters.
        #      - Unquoted (letters, digits, and underscores only).
        # 4. Allows optional whitespace around the separating dot.
        # 5. Matches the table name (which we do not capture).
        pattern = re.compile(
            r'^\s*'  # optional leading whitespace/newlines
            r'(?i:(?:create|alter))\s+table\s+'  # "CREATE TABLE" or "ALTER TABLE"
            r'(?:if\s+not\s+exists\s+)?'  # optional "IF NOT EXISTS"
            # Optional DB name group: either quoted or unquoted, followed by optional whitespace, a dot, and more optional whitespace.
            r'(?:(?:[`"](?P<dbname_quoted>[^`"]+)[`"]|(?P<dbname_unquoted>[a-zA-Z0-9_]+))\s*\.\s*)?'
            r'[`"]?[a-zA-Z0-9_]+[`"]?',  # table name (quoted or not)
            re.IGNORECASE | re.DOTALL  # case-insensitive, dot matches newline
        )

        m = pattern.search(query)
        if m:
            # Return the quoted db name if found; else return the unquoted name if found.
            if m.group('dbname_quoted'):
                return m.group('dbname_quoted')
            elif m.group('dbname_unquoted'):
                return m.group('dbname_unquoted')
        return ''

    def run(self):
        last_transaction_id = None

        killer = GracefulKiller()

        last_log_time = time.time()
        total_processed_events = 0

        while not killer.kill_now:
            try:
                curr_time = time.time()
                if curr_time - last_log_time > 60:
                    last_log_time = curr_time
                    logger.info(
                        f'last transaction id: {last_transaction_id}, processed events: {total_processed_events}',
                    )

                last_read_count = 0
                for event in self.stream:
                    last_read_count += 1
                    total_processed_events += 1
                    event_transaction_id = (self.stream.log_file, self.stream.log_pos)

                    logger.debug(f'received event {type(event)}, {event_transaction_id}')

                    if not self.resume_transaction_seen:
                        if event_transaction_id == self.resume_transaction_id:
                            self.resume_transaction_seen = True
                            logger.debug(
                                f'resumed binlog processing after checkpoint {self.resume_transaction_id}'
                            )
                        elif event_transaction_id > self.resume_transaction_id:
                            # The checkpoint may have been removed by binlog
                            # retention.  Do not discard the stream forever;
                            # resume from the first event after it.
                            self.resume_transaction_seen = True
                            logger.warning(
                                f'checkpoint {self.resume_transaction_id} was not found; '
                                f'resuming at {event_transaction_id}'
                            )
                        else:
                            continue

                    transaction_id = event_transaction_id
                    last_transaction_id = transaction_id
                    self.update_state_if_required(transaction_id)

                    if not isinstance(
                        event, (DeleteRowsEvent, UpdateRowsEvent, WriteRowsEvent, QueryEvent)
                    ):
                        continue

                    log_event = LogEvent()
                    if hasattr(event, 'table'):
                        log_event.table_name = event.table
                        if isinstance(log_event.table_name, bytes):
                            log_event.table_name = log_event.table_name.decode('utf-8')

                        if not self.settings.is_table_matches(log_event.table_name):
                            continue

                    log_event.db_name = event.schema

                    if isinstance(log_event.db_name, bytes):
                        log_event.db_name = log_event.db_name.decode('utf-8')

                    if isinstance(event, UpdateRowsEvent) or isinstance(event, WriteRowsEvent):
                        log_event.event_type = EventType.ADD_EVENT.value

                    if isinstance(event, DeleteRowsEvent):
                        log_event.event_type = EventType.REMOVE_EVENT.value

                    if isinstance(event, QueryEvent):
                        log_event.event_type = EventType.QUERY.value

                    if log_event.event_type == EventType.UNKNOWN.value:
                        continue

                    if log_event.event_type == EventType.QUERY.value:
                        db_name_from_query = self._try_parse_db_name_from_query(event.query)
                        if db_name_from_query:
                            log_event.db_name = db_name_from_query

                    if not self.settings.is_database_matches(log_event.db_name):
                        continue

                    logger.debug(f'event matched {transaction_id}, {log_event.db_name}, {log_event.table_name}')

                    log_event.transaction_id = transaction_id

                    if isinstance(event, QueryEvent):
                        log_event.records = event.query
                    else:
                        log_event.records = []
                        if isinstance(event, UpdateRowsEvent):
                            log_event.before_changes = []

                        for row in event.rows:
                            if isinstance(event, DeleteRowsEvent):
                                vals = row["values"]
                                vals = list(vals.values())
                                log_event.records.append(vals)

                            elif isinstance(event, UpdateRowsEvent):
                                after_values = row["after_values"]
                                before_values = row["before_values"]
                                log_event.records.append(list(after_values.values()))
                                changes = {
                                    idx: before_values[name]
                                    for idx, name in enumerate(after_values)
                                    if name in before_values and before_values[name] != after_values[name]
                                }
                                log_event.before_changes.append(changes or None)

                            elif isinstance(event, WriteRowsEvent):
                                vals = row["values"]
                                vals = list(vals.values())
                                log_event.records.append(vals)

                    if self.settings.debug_log_level:
                        # records serialization is heavy, only do it with debug log enabled
                        logger.debug(
                            f'store event {transaction_id}, '
                            f'event type: {log_event.event_type}, '
                            f'database: {log_event.db_name} '
                            f'table: {log_event.table_name} '
                            f'records: {log_event.records}',
                        )

                    self.data_writer.store_event(log_event)

                    if last_read_count > 1000:
                        break

                if last_transaction_id is not None:
                    self.update_state_if_required(last_transaction_id)
                self.clear_old_binlog_if_required()
                #print("last read count", last_read_count)
                if last_read_count < 50:
                    time.sleep(BinlogReplicator.READ_LOG_INTERVAL)

            except OperationalError as e:
                if e.args and e.args[0] == BINLOG_NOT_AVAILABLE_ERROR_CODE:
                    # The server purged the binlog we need.  Retrying would block
                    # on a dead dump connection and silently capture nothing.
                    logger.critical(
                        f'MySQL no longer has the binlog to resume from ({e}); events since '
                        f'{self.state.prev_last_seen_transaction} are lost. A full re-replication is required.'
                    )
                    raise
                logger.error(f'operational error {str(e)}', exc_info=True)
                time.sleep(15)
            except Exception as e:
                logger.error(f'unhandled error {str(e)}', exc_info=True)
                raise

        logger.info('stopping binlog_replicator')
        self.data_writer.close_all()
        self.update_state_if_required(last_transaction_id, force=True)
        logger.info('stopped')

    def update_state_if_required(self, transaction_id, force: bool = False):
        curr_time = time.time()
        if curr_time - self.last_state_update < BinlogReplicator.SAVE_UPDATE_INTERVAL and not force:
            return
        if not os.path.exists(self.replicator_settings.data_dir):
            os.mkdir(self.replicator_settings.data_dir)
        self.state.prev_last_seen_transaction = self.state.last_seen_transaction
        self.state.last_seen_transaction = transaction_id
        self.state.save()
        self.last_state_update = curr_time
        #print('saved state', transaction_id, self.state.prev_last_seen_transaction)
