import datetime
import itertools
import time
import zoneinfo

import mysql.connector

from .config import MysqlSettings
from .table_structure import TableStructure, TableField


class MySQLApi:
    RECONNECT_INTERVAL = 3 * 60

    def __init__(self, database: str, mysql_settings: MysqlSettings, mysql_timezone: str = 'UTC', read_only: bool = False):
        self.database = database
        self.mysql_settings = mysql_settings
        self.mysql_timezone = mysql_timezone
        self.read_only = read_only
        self.last_connect_time = 0
        self.reconnect_if_required()

    def close(self):
        self.db.close()
        self.last_connect_time = 0

    def reconnect_if_required(self, force=False):
        curr_time = time.time()
        if curr_time - self.last_connect_time < MySQLApi.RECONNECT_INTERVAL and not force:
            return
        conn_settings = dict(
            host=self.mysql_settings.host,
            port=self.mysql_settings.port,
            user=self.mysql_settings.user,
            passwd=self.mysql_settings.password,
            # Audit SELECTs must not hold one long InnoDB read transaction.
            autocommit=self.read_only,
        )
        # Use charset from config if available
        if hasattr(self.mysql_settings, 'charset'):
            conn_settings['charset'] = self.mysql_settings.charset
            # Set appropriate collation based on charset
            if self.mysql_settings.charset == 'utf8mb4':
                conn_settings['collation'] = 'utf8mb4_unicode_ci'
        try:
            self.db = mysql.connector.connect(**conn_settings)
        except mysql.connector.errors.DatabaseError as e:
            if 'Unknown collation' in str(e):
                conn_settings['charset'] = 'utf8mb4'
                conn_settings['collation'] = 'utf8mb4_general_ci'
                self.db = mysql.connector.connect(**conn_settings)
            else:
                raise
        self.cursor = self.db.cursor()
        
        if self.mysql_timezone and self.mysql_timezone != 'UTC':
            self.cursor.execute(f"SET time_zone = '{self.mysql_timezone}'")
        
        if self.database is not None:
            self.cursor.execute(f'USE `{self.database}`')
        self.last_connect_time = curr_time

    def drop_database(self, db_name):
        self.cursor.execute(f'DROP DATABASE IF EXISTS `{db_name}`')

    def drop_table(self, table_name):
        self.cursor.execute(f'DROP TABLE IF EXISTS `{table_name}`')

    def create_database(self, db_name):
        self.cursor.execute(f'CREATE DATABASE `{db_name}`')

    def execute(self, command, commit=False, args=None):
        if args:
            self.cursor.execute(command, args)
        else:
            self.cursor.execute(command)
        if commit:
            self.db.commit()

    def set_database(self, database):
        self.reconnect_if_required()
        self.database = database
        self.cursor = self.db.cursor()
        self.cursor.execute(f'USE `{self.database}`')

    def get_databases(self):
        self.reconnect_if_required(True)  # New database appear only after new connection
        self.cursor.execute('SHOW DATABASES')
        res = self.cursor.fetchall()
        tables = [x[0] for x in res]
        return tables

    def get_tables(self):
        self.reconnect_if_required()
        self.cursor.execute('SHOW FULL TABLES')
        res = self.cursor.fetchall()
        tables = [x[0] for x in res if x[1] == 'BASE TABLE']
        return tables

    def get_primary_keys(self, table_name):
        """Return declared primary-key columns in ordinal order."""
        self.reconnect_if_required()
        self.cursor.execute(
            'SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE '
            'WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s AND CONSTRAINT_NAME = \'PRIMARY\' '
            'ORDER BY ORDINAL_POSITION',
            (self.database, table_name),
        )
        return [row[0] for row in self.cursor.fetchall()]

    def get_records_after(self, table_name, primary_keys, limit, start_value=None):
        """Read a primary-key ordered page using bound parameters.

        This is deliberately separate from ``get_records``: audit pagination
        must support string, temporal, and composite keys without interpolating
        values into SQL.
        """
        self.reconnect_if_required()
        quote_identifier = lambda name: f'`{name.replace("`", "``")}`'
        quoted_keys = ', '.join(quote_identifier(key) for key in primary_keys)
        query = f'SELECT * FROM {quote_identifier(table_name)}'
        params = []
        if start_value is not None:
            placeholders = ', '.join(['%s'] * len(primary_keys))
            query += f' WHERE ({quoted_keys}) > ({placeholders})'
            params.extend(start_value)
        query += f' ORDER BY {quoted_keys} LIMIT %s'
        params.append(limit)
        self.cursor.execute(query, tuple(params))
        return self._attach_timezone(self.cursor.fetchall())

    def get_records_by_keys(self, table_name, primary_keys, key_values):
        """Read the rows whose primary key matches one of ``key_values``.

        Matching uses the column collation, so a case-insensitive key can return a
        row whose stored key differs from the requested bytes.
        """
        if not key_values:
            return []
        self.reconnect_if_required()
        key_values = [
            candidate
            for key in key_values
            for candidate in itertools.product(*(self._session_time_candidates(value) for value in key))
        ]
        quote_identifier = lambda name: f'`{name.replace("`", "``")}`'
        quoted_keys = ', '.join(quote_identifier(key) for key in primary_keys)
        if len(primary_keys) == 1:
            placeholders = ', '.join(['%s'] * len(key_values))
            condition = f'{quoted_keys} IN ({placeholders})'
        else:
            row_placeholder = '(' + ', '.join(['%s'] * len(primary_keys)) + ')'
            placeholders = ', '.join([row_placeholder] * len(key_values))
            condition = f'({quoted_keys}) IN ({placeholders})'
        params = [value for key in key_values for value in key]
        self.cursor.execute(f'SELECT * FROM {quote_identifier(table_name)} WHERE {condition}', tuple(params))
        return self._attach_timezone(self.cursor.fetchall())

    def _session_time_candidates(self, value):
        """Return the stored wall-clock times that ``_attach_timezone`` reads as this instant.

        Usually one, but a wall time inside a DST gap (e.g. 02:30 when clocks jump
        from 02:00 to 03:00) reads as the same instant as the valid time an hour later.
        """
        if not isinstance(value, datetime.datetime) or value.tzinfo is None:
            return [value]
        tz = zoneinfo.ZoneInfo(self.mysql_timezone or 'UTC')
        value = value.astimezone(datetime.timezone.utc)
        candidates = []
        for probe in (value - datetime.timedelta(days=1), value, value + datetime.timedelta(days=1)):
            wall = (value + probe.astimezone(tz).utcoffset()).replace(tzinfo=None)
            # Convert before comparing: PEP 495 makes a gap time unequal to every other zone.
            if wall not in candidates and wall.replace(tzinfo=tz).astimezone(datetime.timezone.utc) == value:
                candidates.append(wall)
        return candidates or [value.astimezone(tz).replace(tzinfo=None)]

    def _attach_timezone(self, records):
        if self.mysql_timezone and self.mysql_timezone != 'UTC':
            tz = zoneinfo.ZoneInfo(self.mysql_timezone)
            normalized_records = []
            for row in records:
                normalized_records.append(tuple(
                    value.replace(tzinfo=tz)
                    if isinstance(value, datetime.datetime) and value.tzinfo is None
                    else value
                    for value in row
                ))
            return normalized_records
        return [tuple(row) for row in records]

    def get_binlog_files(self):
        self.reconnect_if_required()
        self.cursor.execute('SHOW BINARY LOGS')
        res = self.cursor.fetchall()
        tables = [x[0] for x in res]
        return tables

    def get_table_create_statement(self, table_name) -> str:
        self.reconnect_if_required()
        self.cursor.execute(f'SHOW CREATE TABLE `{table_name}`')
        res = self.cursor.fetchall()
        create_statement = res[0][1].strip()
        return create_statement

    def get_table_row_estimate(self, table_name) -> int:
        """
        Get estimated row count from information_schema.
        This uses the MySQL optimizer's cardinality estimates and is NOT exact,
        but is fast and sufficient for progress reporting.
        """
        self.reconnect_if_required()
        self.cursor.execute(
            'SELECT TABLE_ROWS FROM information_schema.TABLES '
            'WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s',
            (self.database, table_name),
        )
        res = self.cursor.fetchone()
        if res and res[0] is not None:
            return int(res[0])
        return 0

    def get_pk_bounds(self, table_name, primary_key):
        """Return (min_val, max_val) for *primary_key* column, using a fast index-only scan.
        Returns (None, None) when the table is empty."""
        self.reconnect_if_required()
        self.cursor.execute(
            f'SELECT MIN(`{primary_key}`), MAX(`{primary_key}`) FROM `{table_name}`'
        )
        res = self.cursor.fetchone()
        if res and res[0] is not None:
            return res[0], res[1]
        return None, None

    def get_pk_split_points(self, table_name, primary_key, total_workers):
        """Return a list of (total_workers - 1) PK values that divide the table into
        roughly equal-sized chunks for parallel workers.

        This method avoids full ``COUNT(*)`` on huge tables (which can be too slow or hit
        max statement time).  Instead, it uses an index-driven jump strategy:
        - choose an initial jump size from information_schema row estimate
        - repeatedly seek a boundary with ``WHERE pk > last ORDER BY pk LIMIT jump-1,1``
        - if seek fails near the tail, reduce jump size and retry

        The boundary values are used as ``pk > split[i-1] AND pk <= split[i]`` predicates,
        which MySQL can satisfy via a PK index range scan.

        Returns an empty list when the table is empty or only one worker is used.
        """
        self.reconnect_if_required()
        if total_workers <= 1:
            return []

        # Ensure table is non-empty and initialize the first seek anchor.
        self.cursor.execute(
            f'SELECT `{primary_key}` FROM `{table_name}` ORDER BY `{primary_key}` LIMIT 1'
        )
        first_row = self.cursor.fetchone()
        if first_row is None:
            return []

        row_estimate = self.get_table_row_estimate(table_name)
        # Conservative fallback when estimate is unavailable.
        if row_estimate <= 0:
            row_estimate = total_workers * 1024

        jump = max(1, row_estimate // total_workers)
        split_points = []
        last_boundary = None
        for i in range(1, total_workers):
            current_jump = jump
            row = None

            # Adaptive retry: shrink jump size when near tail until we find a boundary.
            while current_jump >= 1:
                offset = current_jump - 1
                if last_boundary is None:
                    self.cursor.execute(
                        f'SELECT `{primary_key}` FROM `{table_name}` '
                        f'ORDER BY `{primary_key}` LIMIT %s,1',
                        (offset,),
                    )
                else:
                    self.cursor.execute(
                        f'SELECT `{primary_key}` FROM `{table_name}` '
                        f'WHERE `{primary_key}` > %s '
                        f'ORDER BY `{primary_key}` LIMIT %s,1',
                        (last_boundary, offset),
                    )
                row = self.cursor.fetchone()
                if row is not None:
                    break
                if current_jump == 1:
                    break
                current_jump = max(1, current_jump // 2)

            if row is None:
                break

            value = row[0]
            # Boundaries must be strictly increasing to avoid empty/overlapping slices.
            if split_points and split_points[-1] == value:
                break

            split_points.append(value)
            last_boundary = value

            # If we had to shrink jump, keep the reduced value for next boundary.
            jump = max(1, min(jump, current_jump))

        return split_points

    @staticmethod
    def _quote_pk_value(value):
        """Return a SQL literal for a PK value (int or string)."""
        if isinstance(value, (int, float)):
            return str(value)
        escaped = str(value).replace('\\', '\\\\').replace("'", "\\'")
        return f"'{escaped}'"

    def get_records(
        self,
        table_name,
        order_by,
        limit,
        start_value=None,
        worker_id=None,
        total_workers=None,
        where_conditions=None,
        enable_worker_hashing=True,
        partition_name=None,
    ):
        self.reconnect_if_required()

        # Escape column names with backticks to avoid issues with reserved keywords like "key"
        order_by_escaped = [f'`{col}`' for col in order_by]
        order_by_str = ','.join(order_by_escaped)

        where_clauses = []
        if start_value is not None:
            # Build the start_value condition for pagination
            start_value_str = ','.join(map(str, start_value))
            where_clauses.append(f'({order_by_str}) > ({start_value_str})')

        if where_conditions:
            where_clauses.extend(where_conditions)

        # Add partitioning filter for parallel processing (e.g., sharded crawling)
        if enable_worker_hashing and worker_id is not None and total_workers is not None and total_workers > 1:
            # Escape column names in COALESCE expressions
            coalesce_expressions = [f"COALESCE(`{key}`, '')" for key in order_by]
            concat_keys = f"CONCAT_WS('|', {', '.join(coalesce_expressions)})"
            hash_condition = f"CRC32({concat_keys}) % {total_workers} = {worker_id}"
            where_clauses.append(hash_condition)

        where = ''
        if where_clauses:
            where = f"WHERE {' AND '.join(where_clauses)} "

        partition_clause = ''
        if partition_name:
            partition_clause = f' PARTITION (`{partition_name}`)'

        # Construct final query
        query = f'SELECT * FROM `{table_name}`{partition_clause} {where}ORDER BY {order_by_str} LIMIT {limit}'

#         print("Executing query:", query)

        # Execute the query
        self.cursor.execute(query)
        res = self.cursor.fetchall()
        
        if self.mysql_timezone and self.mysql_timezone != 'UTC':
            tz = zoneinfo.ZoneInfo(self.mysql_timezone)
            records = []
            for row in res:
                new_row = []
                for value in row:
                    if isinstance(value, datetime.datetime) and value.tzinfo is None:
                        value = value.replace(tzinfo=tz)
                    new_row.append(value)
                records.append(tuple(new_row))
            return records
        
        records = [x for x in res]
        return records
