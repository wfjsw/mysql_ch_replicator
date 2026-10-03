import datetime
import time
import re
import clickhouse_connect

from logging import getLogger
from dataclasses import dataclass, field
from collections import defaultdict

from .config import ClickhouseSettings
from .table_structure import TableStructure, TableField
from .utils import GracefulKiller


logger = getLogger(__name__)


CREATE_TABLE_QUERY = '''
CREATE TABLE {if_not_exists} `{db_name}`.`{table_name}` {on_cluster}
(
{fields},
    `_version` UInt64,
    {indexes}
)
{engine}
{partition_by}ORDER BY {primary_key}
SETTINGS index_granularity = 8192
'''

CREATE_DIST_TABLE_QUERY = '''
CREATE TABLE {if_not_exists} `{db_name}`.`{dist_table_name}` {on_cluster}
ENGINE = Distributed('{cluster}', '{db_name}', '{table_name}', rand());
'''

DELETE_QUERY = '''
DELETE FROM `{db_name}`.`{table_name}` {on_cluster} WHERE ({field_name}) IN ({field_values})
SETTINGS lightweight_deletes_sync = 0
'''


@dataclass
class SingleStats:
    duration: float = 0.0
    events: int = 0
    records: int = 0

    def to_dict(self):
        return self.__dict__


@dataclass
class InsertEraseStats:
    inserts: SingleStats = field(default_factory=SingleStats)
    erases: SingleStats = field(default_factory=SingleStats)

    def to_dict(self):
        return {
            'inserts': self.inserts.to_dict(),
            'erases': self.erases.to_dict(),
        }


@dataclass
class GeneralStats:
    general: InsertEraseStats = field(default_factory=InsertEraseStats)
    table_stats: dict[str, InsertEraseStats] = field(default_factory=lambda: defaultdict(InsertEraseStats))

    def on_event(self, table_name: str, is_insert: bool, duration: float, records: int):
        targets = []
        if is_insert:
            targets.append(self.general.inserts)
            targets.append(self.table_stats[table_name].inserts)
        else:
            targets.append(self.general.erases)
            targets.append(self.table_stats[table_name].erases)

        for target in targets:
            target.duration += duration
            target.events += 1
            target.records += records

    def to_dict(self):
        results = {'total': self.general.to_dict()}
        for table_name, table_stats in self.table_stats.items():
            results[table_name] = table_stats.to_dict()
        return results


class ClickhouseApi:
    MAX_RETRIES = 5
    RETRY_INTERVAL = 30
    SESSION_IS_LOCKED_ERROR_CODE = 373
    TOO_MANY_MUTATIONS_ERROR_CODE = 692
    DISTRIBUTED_TABLE_SUFFIX = '_distributed'
    # Versions are persisted in blocks: a reservation is saved before any version
    # from it is inserted, so a restart never reuses versions ClickHouse already has.
    VERSION_RESERVATION_SIZE = 1_000_000

    class ShutdownRequested(Exception):
        pass

    def __init__(self, database: str | None, clickhouse_settings: ClickhouseSettings, version_initial_value: int = 0):
        self.database = database
        self.clickhouse_settings = clickhouse_settings
        self.erase_batch_size = clickhouse_settings.erase_batch_size
        self.max_unfinished_mutations_to_wait = clickhouse_settings.max_unfinished_mutations_to_wait
        self.mutation_backpressure_sleep = clickhouse_settings.mutation_backpressure_sleep
        self.version_initial_value = version_initial_value
        self.client = clickhouse_connect.get_client(
            host=clickhouse_settings.host,
            port=clickhouse_settings.port,
            username=clickhouse_settings.user,
            password=clickhouse_settings.password,
            connect_timeout=clickhouse_settings.connection_timeout,
            send_receive_timeout=clickhouse_settings.send_receive_timeout,
            autogenerate_session_id=False,
            settings={'final': 1},
        )
        self.tables_last_record_version = {}
        self.tables_reserved_record_version = {}
        self.on_version_reservation = None
        self.stats = GeneralStats()

    def get_stats(self):
        stats = self.stats.to_dict()
        self.stats = GeneralStats()
        return stats

    def get_tables(self):
        query = 'SHOW TABLES'
        # todo: https://github.com/bakwc/mysql_ch_replicator/issues/225
        #query = f'SHOW TABLES FROM `{self.database}`'
        result = self.client.query(query)
        tables = result.result_rows
        table_list = [row[0] for row in tables]
        return table_list

    def get_table_structure(self, table_name):
        result = self.client.query(f'DESCRIBE TABLE `{self.database}`.`{table_name}`')
        structure = TableStructure()
        structure.table_name = table_name
        for row in result.result_rows:
            field_name = row[0]
            field_type = row[1]
            if field_name == '_version':
                continue
            structure.fields.append(TableField(
                name=field_name,
                field_type=field_type,
            ))
        
        create_statement = self.show_create_table(table_name)
        order_by_match = re.search(r'ORDER BY\s*\(([^)]+)\)', create_statement)
        if order_by_match:
            keys_str = order_by_match.group(1)
            structure.primary_keys = [k.strip().strip('`') for k in keys_str.split(',')]
        else:
            order_by_match = re.search(r'ORDER BY\s+(\S+)', create_statement)
            if order_by_match:
                structure.primary_keys = [order_by_match.group(1).strip('`')]
        
        structure.preprocess()
        return structure

    def get_databases(self):
        result = self.client.query('SHOW DATABASES')
        databases = result.result_rows
        database_list = [row[0] for row in databases]
        return database_list

    def execute_command(self, query):

        # helps run alter, rename, truncate & drop commands from other modules on cluster if cluster mode is enabled
        on_cluster = self.get_on_cluster_clause()
        query = self.apply_on_cluster(query, on_cluster) 

        if self.clickhouse_settings.cluster:
            # we are in cluster mode so we need to be careful with queries and run them in their desired context
            if query.startswith('USE') or query.startswith('SET') or query.startswith('SHOW') or query.startswith('SYSTEM') \
             or query.startswith('EXPLAIN') or query.startswith('CHECK') or query.startswith('DESCRIBE') or query.startswith('EXISTS') \
             or query.startswith('MOVE'):
                # nothing to be done here
                pass
            
            elif query.startswith('SELECT') and 'system.' not in query and self.DISTRIBUTED_TABLE_SUFFIX not in query:
                # if not selecting from system.* tables then we should be querying distributed table right?
                raise RuntimeError(f'SELECT in cluster mode should be done on distributed table: {query}')
            
            elif query.startswith('INSERT') and self.DISTRIBUTED_TABLE_SUFFIX not in query:
                # in cluster mode we should be inserting data to distubted table 
                raise RuntimeError(f'INSERT in cluster mode should be done on distributed table: {query}')

            elif query.startswith('CREATE') or query.startswith('ALTER') or query.startswith('DELETE') or query.startswith('GRANT') \
             or query.startswith('REVOKE') or query.startswith('UPDATE') or query.startswith('ATTACH') or query.startswith('DETACH') \
             or query.startswith('DROP') or query.startswith('UNDROP') or query.startswith('KILL') or query.startswith('OPTIMIZE') \
             or query.startswith('RENAME') or query.startswith('EXCHANGE') or query.startswith('TRUNCATE'):
                if 'ON CLUSTER' not in query:
                    raise NotImplementedError(f'This query should be run on cluster: {query}')
            else:
                raise RuntimeError(f'Not sure what to do with this query in cluster mode: {query}')


        for attempt in range(ClickhouseApi.MAX_RETRIES):
            try:                        
                self.client.command(query)
                break
            except clickhouse_connect.driver.exceptions.OperationalError as e:
                logger.error(f'error executing command {query}: {e}', exc_info=e)
                if attempt == ClickhouseApi.MAX_RETRIES - 1:
                    raise e
                time.sleep(ClickhouseApi.RETRY_INTERVAL)

    def _is_too_many_mutations_error(self, exc):
        return (
            str(ClickhouseApi.TOO_MANY_MUTATIONS_ERROR_CODE) in str(exc) and
            'TOO_MANY_MUTATIONS' in str(exc)
        )

    def _is_session_locked_error(self, exc):
        return (
            str(ClickhouseApi.SESSION_IS_LOCKED_ERROR_CODE) in str(exc) and
            'SESSION_IS_LOCKED' in str(exc)
        )

    def _is_retryable_delete_error(self, exc):
        return (
            isinstance(exc, clickhouse_connect.driver.exceptions.OperationalError) or
            self._is_too_many_mutations_error(exc) or
            self._is_session_locked_error(exc)
        )

    def _escape_clickhouse_string(self, value):
        return str(value).replace('\\', '\\\\').replace("'", "\\'")

    def _get_unfinished_mutations_count(self, table_name):
        database = self._escape_clickhouse_string(self.database)
        table_name = self._escape_clickhouse_string(table_name)
        query = (
            "SELECT count() "
            "FROM system.mutations "
            f"WHERE database = '{database}' "
            f"AND table = '{table_name}' "
            "AND is_done = 0"
        )
        result = self.client.query(query)
        if not result.result_rows:
            return 0
        return int(result.result_rows[0][0])

    def _wait_for_mutation_backlog(self, table_name, defer=False):
        if self.max_unfinished_mutations_to_wait == 0:
            return True

        if not defer:
            while True:
                if GracefulKiller.kill_now:
                    raise ClickhouseApi.ShutdownRequested()
                unfinished_mutations = self._get_unfinished_mutations_count(table_name)
                if unfinished_mutations < self.max_unfinished_mutations_to_wait:
                    return True
                logger.warning(f'waiting for unfinished ClickHouse mutations on {self.database}.{table_name}: {unfinished_mutations} >= {self.max_unfinished_mutations_to_wait}')
                time.sleep(self.mutation_backpressure_sleep)
        if GracefulKiller.kill_now:
            raise ClickhouseApi.ShutdownRequested()
        unfinished_mutations = self._get_unfinished_mutations_count(table_name)
        if unfinished_mutations >= self.max_unfinished_mutations_to_wait:
            # Do not block the single realtime event loop indefinitely.  The
            # caller keeps the delete batch queued and retries it on a later
            # flush, while inserts and the stats heartbeat continue.
            logger.warning(
                f'deferring ClickHouse delete on {self.database}.{table_name}: '
                f'{unfinished_mutations} unfinished mutations >= '
                f'{self.max_unfinished_mutations_to_wait}'
            )
            return False
        return True

    def recreate_database(self):
        self.drop_database(self.database)
        self.create_database(self.database)

    def get_last_used_version(self, table_name):
        if table_name in self.tables_last_record_version:
            return self.tables_last_record_version[table_name]
        return self.version_initial_value

    def set_last_used_version(self, table_name, last_used_version):
        self.tables_last_record_version[table_name] = last_used_version

    def reserve_versions(self, table_name, last_version):
        reserved_version = self.tables_reserved_record_version.get(table_name)
        if reserved_version is not None and last_version <= reserved_version:
            return
        self.tables_reserved_record_version[table_name] = last_version + self.VERSION_RESERVATION_SIZE
        if self.on_version_reservation is not None:
            self.on_version_reservation()

    def ensure_version_at_least(self, table_name, version):
        if version > self.get_last_used_version(table_name):
            self.set_last_used_version(table_name, version)
        self.reserve_versions(table_name, self.get_last_used_version(table_name))

    def get_on_cluster_clause(self):
        if self.clickhouse_settings.cluster:
            return f'ON CLUSTER {self.clickhouse_settings.cluster}' 
        return ''

    def apply_on_cluster(self, query, on_cluster):
        query = query.format(**{'on_cluster': on_cluster}) if '{on_cluster}' in query else query
        return query.strip()

    def get_distributed_table_schema(self, table_name, database, if_not_exists=False): 
        # distributed table schema
        table_name = table_name.replace(self.DISTRIBUTED_TABLE_SUFFIX, '') if table_name.endswith(self.DISTRIBUTED_TABLE_SUFFIX) else table_name
        return CREATE_DIST_TABLE_QUERY.format(**{
            'if_not_exists': 'IF NOT EXISTS' if if_not_exists else '',
            'db_name': database,
            'table_name': table_name,
            'dist_table_name': table_name + self.DISTRIBUTED_TABLE_SUFFIX,
            'on_cluster': self.get_on_cluster_clause(),
            'cluster': self.clickhouse_settings.cluster

        })


    def create_table(self, structure: TableStructure, additional_indexes: list | None = None, additional_partition_bys: list | None = None, additional_order_bys: list | None = None):
        if not structure.primary_keys:
            raise Exception(f'missing primary key for {structure.table_name}')

        fields = [
            f'    `{field.name}` {field.field_type}' for field in structure.fields
        ]
        fields = ',\n'.join(fields)
        partition_by = ''

        if additional_partition_bys:
            partition_by = f'PARTITION BY {additional_partition_bys[0]}\n'

        indexes = [
            'INDEX _version _version TYPE minmax GRANULARITY 1',
        ]
        if len(structure.primary_keys) == 1:
            indexes.append(
                f'INDEX idx_id {structure.primary_keys[0]} TYPE bloom_filter GRANULARITY 1',
            )
        if additional_indexes is not None:
            indexes += additional_indexes

        indexes = ',\n'.join(indexes)
        
        # Check for custom order_by first
        if additional_order_bys:
            primary_key = additional_order_bys[0]
            if ',' in primary_key:
                primary_key = f'({primary_key})'
        else:
            primary_key = ','.join(structure.primary_keys)
            if len(structure.primary_keys) > 1:
                primary_key = f'({primary_key})'

        engine = 'ENGINE = ReplacingMergeTree(_version)'        
        on_cluster = self.get_on_cluster_clause()
        queries = list()

        if self.clickhouse_settings.cluster:
            # will fail if shard & replica macros aren't configured in clickhouse-server config
            engine = "ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{database}/{table}/{shard}', '{replica}', _version)"
            query = self.get_distributed_table_schema(structure.table_name, self.database, structure.if_not_exists) 
            queries.append(query)


        query = CREATE_TABLE_QUERY.format(**{
            'if_not_exists': 'IF NOT EXISTS' if structure.if_not_exists else '',
            'db_name': self.database,
            'table_name': structure.table_name,
            'on_cluster': on_cluster,
            'fields': fields,
            'primary_key': primary_key,
            'engine': engine,
            'partition_by': partition_by,
            'indexes': indexes,
        })

        queries.insert(0, query) # in case of cluster mode we need to create Replicated Table first before Distributed one
        for query in queries:
            logger.debug(f'create table query: {query}')
            self.execute_command(query)

    def insert(self, table_name, records, table_structure: TableStructure = None, record_versions=None):
        """Insert records, optionally with caller-selected ReplacingMergeTree versions.

        Realtime replication normally lets this method allocate sequential versions.  A
        repair can instead use the one unused version immediately after the current
        table maximum; this leaves the realtime writer's next allocated version above
        the repair rows without changing its in-memory state.
        """
        auto_versions = record_versions is None
        if record_versions is not None:
            if len(record_versions) != len(records):
                raise ValueError('record_versions must have one entry for every record')
            if any(not isinstance(version, int) or version < 0 for version in record_versions):
                raise ValueError('record_versions must contain non-negative integers')
        else:
            current_version = self.get_last_used_version(table_name) + 1
            record_versions = range(current_version, current_version + len(records))
            if records:
                self.reserve_versions(table_name, current_version + len(records))

        records_to_insert = []
        for record, record_version in zip(records, record_versions):
            new_record = []
            for i, e in enumerate(record):
                if isinstance(e, datetime.date) and not isinstance(e, datetime.datetime):
                    try:
                        e = datetime.datetime.combine(e, datetime.time())
                    except ValueError:
                        e = datetime.datetime(1970, 1, 1)
                if isinstance(e, datetime.datetime):
                    try:
                        e.timestamp()
                    except ValueError:
                        e = datetime.datetime(1970, 1, 1)
                if table_structure is not None:
                    field: TableField = table_structure.fields[i]
                    is_datetime = (
                        ('DateTime' in field.field_type) or
                        ('Date32' in field.field_type)
                    )
                    if is_datetime and 'Nullable' not in field.field_type:
                        try:
                            e.timestamp()
                        except (ValueError, AttributeError):
                            e = datetime.datetime(1970, 1, 1)
                new_record.append(e)
            record = new_record

            records_to_insert.append(tuple(record) + (record_version,))

        # in cluster mode we want to insert data to distributed so that its replicated among other shards & replicas
        insert_table_name = table_name
        if self.clickhouse_settings.cluster:
            insert_table_name += self.DISTRIBUTED_TABLE_SUFFIX

        full_table_name = f'`{insert_table_name}`'
        if '.' not in full_table_name:
            full_table_name = f'`{self.database}`.`{insert_table_name}`'

        duration = 0.0
        for attempt in range(ClickhouseApi.MAX_RETRIES):
            try:
                t1 = time.time()
                self.client.insert(table=full_table_name, data=records_to_insert)
                t2 = time.time()
                duration += (t2 - t1)
                break
            except clickhouse_connect.driver.exceptions.OperationalError as e:
                logger.error(f'error inserting data: {e}', exc_info=e)
                if attempt == ClickhouseApi.MAX_RETRIES - 1:
                    raise e
                time.sleep(ClickhouseApi.RETRY_INTERVAL)

        self.stats.on_event(
            table_name=table_name,
            duration=duration,
            is_insert=True,
            records=len(records_to_insert),
        )

        if records_to_insert:
            # Keep the historical allocation behaviour: automatic inserts leave one
            # unused version between batches.  Explicit repair versions must not move
            # this counter, because the running realtime process owns it.
            if not auto_versions:
                return
            self.set_last_used_version(table_name, current_version + len(records))

    def erase(self, table_name, field_name, field_values, defer_on_backpressure=False):
        field_name = ','.join(field_name)
        
        # Batch large deletions to avoid ClickHouse max query size limit
        field_values_list = list(field_values)
        
        total_duration = 0.0
        total_records = len(field_values_list)
        on_cluster = self.get_on_cluster_clause()

        for i in range(0, len(field_values_list), self.erase_batch_size):
            batch = field_values_list[i:i + self.erase_batch_size]
            batch_field_values = ', '.join(f'({v})' for v in batch)
            
            query = DELETE_QUERY.format(**{
                'db_name': self.database,
                'table_name': table_name,
                'on_cluster': on_cluster,
                'field_name': field_name,
                'field_values': batch_field_values,
            })
            
            while True:
                if GracefulKiller.kill_now:
                    raise ClickhouseApi.ShutdownRequested()
                if not self._wait_for_mutation_backlog(table_name, defer=defer_on_backpressure):
                    if defer_on_backpressure:
                        return False
                    time.sleep(self.mutation_backpressure_sleep)
                    continue
                t1 = time.time()
                try:
                    self.execute_command(query)
                except (
                    clickhouse_connect.driver.exceptions.DatabaseError,
                    clickhouse_connect.driver.exceptions.OperationalError,
                ) as e:
                    if not self._is_retryable_delete_error(e):
                        raise
                    if defer_on_backpressure:
                        logger.warning(
                            f'deferring ClickHouse delete for {self.database}.{table_name}: {e}'
                        )
                        return False
                    time.sleep(self.mutation_backpressure_sleep)
                    continue
                t2 = time.time()
                total_duration += (t2 - t1)
                break
        
        self.stats.on_event(
            table_name=table_name,
            duration=total_duration,
            is_insert=False,
            records=total_records,
        )
        return True

    def drop_database(self, db_name):
        on_cluster = self.get_on_cluster_clause()
        self.execute_command(f'DROP DATABASE IF EXISTS `{db_name}` {on_cluster}')

    def create_database(self, db_name, if_not_exists=False):
        if_not_exists_clause = 'IF NOT EXISTS ' if if_not_exists else ''
        on_cluster = self.get_on_cluster_clause()
        self.execute_command(f'CREATE DATABASE {if_not_exists_clause}`{db_name}` {on_cluster}')

    def drop_table(self, table_name):
        on_cluster = self.get_on_cluster_clause()
        query = f'DROP TABLE IF EXISTS `{self.database}`.`{table_name}` {on_cluster}'
        logger.debug(query)
        self.execute_command(query)

    def select(self, table_name, where=None, final=None):
        query = f'SELECT * FROM {table_name}'
        if where:
            query += f' WHERE {where}'
        if final is not None:
            query += f' SETTINGS final = {int(final)};'
        result = self.client.query(query)
        rows = result.result_rows
        columns = result.column_names

        results = []
        for row in rows:
            results.append(dict(zip(columns, row)))
        return results

    @staticmethod
    def _audit_quote_identifier(name):
        return f'`{name.replace("`", "``")}`'

    @staticmethod
    def _audit_unwrap_type(field_type):
        result = field_type.strip()
        while True:
            lower = result.lower()
            if lower.startswith('nullable(') or lower.startswith('lowcardinality('):
                result = result[result.index('(') + 1:-1].strip()
                continue
            return result

    def get_records_after(self, table_name, field_names, primary_keys, primary_key_types, limit, start_value=None):
        """Read a FINAL, primary-key ordered page for consistency auditing."""
        if not primary_keys:
            raise ValueError('primary_keys must not be empty')
        if len(primary_keys) != len(primary_key_types):
            raise ValueError('primary_keys and primary_key_types must have equal length')
        fields = ', '.join(self._audit_quote_identifier(field) for field in field_names)
        keys = ', '.join(self._audit_quote_identifier(key) for key in primary_keys)
        database = self._audit_quote_identifier(self.database)
        table = self._audit_quote_identifier(table_name)
        query = f'SELECT {fields} FROM {database}.{table} FINAL'
        parameters = None
        if start_value is not None:
            if len(start_value) != len(primary_keys):
                raise ValueError('start_value and primary_keys must have equal length')
            parameter_names = [f'audit_key_{idx}' for idx in range(len(primary_keys))]
            values = ', '.join(
                f'{{{name}:{field_type}}}'
                for name, field_type in zip(parameter_names, primary_key_types)
            )
            parameters = dict(zip(parameter_names, start_value))
            query += f' WHERE ({keys}) > ({values})'
        query += f' ORDER BY {keys} LIMIT {int(limit)}'
        return [tuple(row) for row in self.client.query(query, parameters=parameters).result_rows]

    def get_records_by_keys(self, table_name, field_names, primary_keys, primary_key_types, key_values):
        """Read the FINAL rows whose primary key exactly matches one of ``key_values``."""
        if not primary_keys:
            raise ValueError('primary_keys must not be empty')
        if len(primary_keys) != len(primary_key_types):
            raise ValueError('primary_keys and primary_key_types must have equal length')
        if not key_values:
            return []
        fields = ', '.join(self._audit_quote_identifier(field) for field in field_names)
        keys = ', '.join(self._audit_quote_identifier(key) for key in primary_keys)
        database = self._audit_quote_identifier(self.database)
        table = self._audit_quote_identifier(table_name)
        key_types = [self._audit_unwrap_type(field_type) for field_type in primary_key_types]
        if len(primary_keys) == 1:
            condition = f'{keys} IN {{audit_keys:Array({key_types[0]})}}'
            values = [key[0] for key in key_values]
        else:
            condition = f'({keys}) IN {{audit_keys:Array(Tuple({", ".join(key_types)}))}}'
            values = [tuple(key) for key in key_values]
        query = f'SELECT {fields} FROM {database}.{table} FINAL WHERE {condition}'
        return [tuple(row) for row in self.client.query(query, parameters={'audit_keys': values}).result_rows]

    def query(self, query: str):
        return self.client.query(query)

    def show_create_table(self, table_name):
        return self.client.query(f'SHOW CREATE TABLE `{self.database}`.`{table_name}`').result_rows[0][0]

    def get_system_setting(self, name):
        results = self.select('system.settings', f"name = '{name}'")
        if not results:
            return None
        return results[0].get('value', None)

    def get_max_record_version(self, table_name):
        """
        Query the maximum _version value for a given table directly from ClickHouse.
        
        Args:
            table_name: The name of the table to query
            
        Returns:
            The maximum _version value as an integer, or None if the table doesn't exist
            or has no records
        """
        try:
            if self.clickhouse_settings.cluster:
                table_name += self.DISTRIBUTED_TABLE_SUFFIX

            query = f"SELECT MAX(_version) FROM `{self.database}`.`{table_name}`"
            result = self.client.query(query)
            if not result.result_rows or result.result_rows[0][0] is None:
                logger.warning(f"No records with _version found in table {table_name}")
                return None
            return result.result_rows[0][0]
        except Exception as e:
            logger.error(f"Error querying max _version for table {table_name}: {e}")
            return None

    def get_table_row_count(self, table_name) -> int:
        """
        Get the current row count of a table in ClickHouse.
        Used for estimating already-replicated rows when resuming initial replication.
        """
        try:
            query = f"SELECT COUNT() FROM `{self.database}`.`{table_name}`"
            result = self.client.query(query)
            if result.result_rows and result.result_rows[0][0] is not None:
                return int(result.result_rows[0][0])
            return 0
        except Exception as e:
            logger.warning(f"Could not get row count for table {table_name}: {e}")
            return 0
