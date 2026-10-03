"""Read-only MariaDB to ClickHouse consistency auditing.

The auditor intentionally does not read or modify replication state, local
binlog files, or either database.  It compares rows after applying the same
source-to-ClickHouse conversions used by the realtime replicator.
"""

import base64
import datetime
import hashlib
import json
import math
import sys
import uuid
from dataclasses import asdict, dataclass, field
from decimal import Decimal
from logging import getLogger

from .clickhouse_api import ClickhouseApi
from .config import Settings
from .converter import MysqlToClickhouseConverter
from .mysql_api import MySQLApi


logger = getLogger(__name__)


class JsonlAuditWriter:
    """Write durable audit events without retaining the full result in memory."""

    def __init__(self, output_path=None):
        self.output = open(output_path, 'w', encoding='utf-8') if output_path else sys.stdout
        self.owns_output = output_path is not None

    def write(self, event):
        self.output.write(json.dumps(event, sort_keys=True, ensure_ascii=False, allow_nan=False))
        self.output.write('\n')
        self.output.flush()

    def close(self):
        if self.owns_output:
            self.output.close()


@dataclass
class TableAuditReport:
    table: str
    target_table: str
    source_rows: int = 0
    clickhouse_rows: int = 0
    missing_in_clickhouse: int = 0
    missing_in_mysql: int = 0
    differing_rows: int = 0
    samples: list[dict] = field(default_factory=list)
    error: str | None = None

    @property
    def differences(self):
        return self.missing_in_clickhouse + self.missing_in_mysql + self.differing_rows


@dataclass
class AuditReport:
    source_database: str
    target_database: str
    started_at: str
    finished_at: str | None = None
    tables: list[TableAuditReport] = field(default_factory=list)
    live_read_warning: str = (
        'This is a read-only, best-effort audit. Writes during the audit can produce transient differences; '
        'recheck candidate keys during a write pause before repair.'
    )
    target_only_rows_may_be_expected: bool = False

    def to_dict(self):
        data = asdict(self)
        for table in data['tables']:
            table['differences'] = (
                table['missing_in_clickhouse']
                + table['missing_in_mysql']
                + table['differing_rows']
            )
        data['differences'] = sum(table['differences'] for table in data['tables'])
        return data

    def summary_dict(self):
        """Return completion metadata without repeating streamed difference records."""
        data = self.to_dict()
        for table, table_report in zip(data['tables'], self.tables):
            del table['samples']
            table['emitted_difference_records'] = len(table_report.samples)
            table['difference_records_omitted'] = table['differences'] - len(table_report.samples)
        return data


class ConsistencyAuditor:
    """Compare current source and target values without performing repairs."""

    def __init__(
        self,
        config: Settings,
        database: str,
        target_database: str | None = None,
        table: str | None = None,
        batch_size: int = 1000,
        max_differences: int = 100,
        include_values: bool = False,
        event_writer: JsonlAuditWriter | None = None,
    ):
        if batch_size <= 0:
            raise ValueError('batch_size must be positive')
        if max_differences < 0:
            raise ValueError('max_differences must be non-negative')
        self.config = config
        self.database = database
        self.target_database = target_database or config.target_databases.get(database, database)
        self.single_table = table
        self.batch_size = batch_size
        self.max_differences = max_differences
        self.include_values = include_values
        self.event_writer = event_writer
        self.mysql_api = MySQLApi(database, config.mysql, config.mysql_timezone, read_only=True)
        self.clickhouse_api = ClickhouseApi(self.target_database, config.clickhouse, config.version_initial_value)
        self.converter = MysqlToClickhouseConverter()
        self.converter.types_mapping = config.types_mapping

    def _emit(self, event):
        event_writer = getattr(self, 'event_writer', None)
        if event_writer is not None:
            event_writer.write(event)

    @staticmethod
    def _unwrap_clickhouse_type(field_type):
        result = field_type.strip()
        while True:
            lower = result.lower()
            if lower.startswith('nullable(') or lower.startswith('lowcardinality('):
                result = result[result.index('(') + 1:-1].strip()
                continue
            return result

    @classmethod
    def _normalize_for_target_type(cls, value, field_type):
        """Match the Python value ClickHouse stores for the configured type."""
        if value is None:
            return None
        field_type = cls._unwrap_clickhouse_type(field_type).lower()
        if field_type.startswith('float'):
            return float(value)
        if field_type.startswith('decimal'):
            return Decimal(value)
        if field_type == 'bool':
            return bool(value)
        if field_type.startswith(('string', 'fixedstring')):
            if isinstance(value, str):
                return value.encode('utf-8', errors='surrogateescape')
            return bytes(value) if isinstance(value, bytearray) else value
        if field_type.startswith('enum'):
            return str(value).lower()
        if field_type == 'uuid':
            if isinstance(value, (bytes, bytearray)) and len(value) == 16:
                return uuid.UUID(bytes=bytes(value))
            return uuid.UUID(str(value))
        if field_type.startswith('datetime') and isinstance(value, datetime.datetime):
            # MySQLApi attaches ``mysql_timezone`` to values it reads.  A
            # timezone-less ClickHouse DateTime64 is stored as an epoch and is
            # returned by clickhouse-connect as a naive UTC datetime.  Compare the
            # same representation so a correct row is not repaired solely because
            # one driver carries tzinfo and the other does not.
            if value.tzinfo is not None:
                return value.astimezone(datetime.timezone.utc).replace(tzinfo=None)
        return value

    @staticmethod
    def _canonical_value(value):
        if isinstance(value, float):
            if math.isnan(value):
                return {'float': 'nan'}
            if math.isinf(value):
                return {'float': 'infinity' if value > 0 else '-infinity'}
        if isinstance(value, (bytes, bytearray)):
            if len(value) == 16:
                try:
                    return {'uuid': str(uuid.UUID(bytes=bytes(value)))}
                except ValueError:
                    pass
            return {'bytes': base64.b64encode(bytes(value)).decode('ascii')}
        if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
            return {'temporal': value.isoformat()}
        if isinstance(value, Decimal):
            return {'decimal': format(value, 'f')}
        if isinstance(value, uuid.UUID):
            return {'uuid': str(value)}
        if isinstance(value, tuple):
            return [ConsistencyAuditor._canonical_value(item) for item in value]
        if isinstance(value, list):
            return [ConsistencyAuditor._canonical_value(item) for item in value]
        if isinstance(value, dict):
            return {
                str(key): ConsistencyAuditor._canonical_value(item)
                for key, item in sorted(value.items(), key=lambda item: str(item[0]))
            }
        return value

    @classmethod
    def _canonical_record(cls, record, field_types):
        return [
            cls._canonical_value(cls._normalize_for_target_type(value, field_type))
            for value, field_type in zip(record, field_types)
        ]

    @classmethod
    def _canonical_record_by_field(cls, record, field_names, field_types):
        return dict(zip(field_names, cls._canonical_record(record, field_types)))

    @classmethod
    def _record_hash(cls, record, field_types):
        serialized = json.dumps(
            cls._canonical_record(record, field_types),
            sort_keys=True,
            separators=(',', ':'),
            ensure_ascii=True,
            allow_nan=False,
        )
        return hashlib.sha256(serialized.encode('utf-8')).hexdigest()

    @classmethod
    def _key(cls, record, key_ids, key_types):
        return tuple(
            cls._canonical_value(cls._normalize_for_target_type(record[idx], field_type))
            for idx, field_type in zip(key_ids, key_types)
        )

    @classmethod
    def _hashable_key(cls, record, key_ids, key_types):
        return json.dumps(cls._key(record, key_ids, key_types), sort_keys=True, allow_nan=False)

    @staticmethod
    def _sortable_value(value, field_type):
        """Normalize driver-specific key values while preserving key ordering."""
        value = ConsistencyAuditor._normalize_for_target_type(value, field_type)
        if isinstance(value, uuid.UUID):
            return str(value)
        if isinstance(value, (bytes, bytearray)):
            if len(value) == 16:
                try:
                    return str(uuid.UUID(bytes=bytes(value)))
                except ValueError:
                    pass
            return base64.b64encode(bytes(value)).decode('ascii')
        if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
            return value.isoformat()
        return value

    @classmethod
    def _key_for_order(cls, record, key_ids, key_types):
        return tuple(cls._sortable_value(record[idx], field_type) for idx, field_type in zip(key_ids, key_types))

    def _record_difference(
            self, report, kind, key, field_names, field_types, source_record=None, clickhouse_record=None,
    ):
        if kind == 'missing_in_clickhouse':
            report.missing_in_clickhouse += 1
        elif kind == 'missing_in_mysql':
            report.missing_in_mysql += 1
        elif kind == 'different':
            report.differing_rows += 1
        else:
            raise ValueError(f'unknown difference kind {kind}')

        if len(report.samples) >= self.max_differences:
            return
        sample = {
            'kind': kind,
            'primary_key': key,
            'mysql_hash': self._record_hash(source_record, field_types) if source_record is not None else None,
            'clickhouse_hash': self._record_hash(clickhouse_record, field_types) if clickhouse_record is not None else None,
        }
        if kind == 'different':
            source_values = self._canonical_record(source_record, field_types)
            clickhouse_values = self._canonical_record(clickhouse_record, field_types)
            sample['different_columns'] = [
                name for name, source_value, clickhouse_value in zip(field_names, source_values, clickhouse_values)
                if source_value != clickhouse_value
            ]
        if self.include_values:
            sample['mysql'] = (
                self._canonical_record_by_field(source_record, field_names, field_types)
                if source_record is not None else None
            )
            sample['clickhouse'] = (
                self._canonical_record_by_field(clickhouse_record, field_names, field_types)
                if clickhouse_record is not None else None
            )
        report.samples.append(sample)
        self._emit({
            'record_type': 'audit_difference',
            'source_database': self.database,
            'target_database': self.target_database,
            'table': report.table,
            'target_table': report.target_table,
            **sample,
        })

    def _tables(self):
        tables = self.mysql_api.get_tables()
        tables = [table for table in tables if self.config.is_table_matches(table)]
        if self.single_table:
            if self.single_table not in tables:
                raise ValueError(f'table {self.single_table} is not selected by the current configuration')
            return [self.single_table]
        return tables

    def _get_structures(self, table_name):
        primary_keys = self.mysql_api.get_primary_keys(table_name)
        if not primary_keys:
            raise ValueError('source table has no declared PRIMARY KEY')
        create_statement = self.mysql_api.get_table_create_statement(table_name)
        mysql_structure = self.converter.parse_mysql_table_structure(create_statement, required_table_name=table_name)
        mysql_structure.primary_keys = primary_keys
        mysql_structure.preprocess()
        target_table_name = self.config.get_target_table_name(self.database, table_name)
        clickhouse_structure = self.clickhouse_api.get_table_structure(target_table_name)
        clickhouse_structure.preprocess()

        mysql_fields = [field.name for field in mysql_structure.fields]
        clickhouse_fields = [field.name for field in clickhouse_structure.fields]
        if mysql_fields != clickhouse_fields:
            raise ValueError(
                'schema fields differ; audit requires identical source and ClickHouse field order '
                f'(source={mysql_fields}, clickhouse={clickhouse_fields})'
            )
        missing_primary_keys = [key for key in primary_keys if key not in clickhouse_fields]
        if missing_primary_keys:
            raise ValueError(
                'ClickHouse ORDER BY is missing source primary-key columns; exact row identity is unsupported '
                f'(source={primary_keys}, clickhouse={clickhouse_structure.primary_keys}, '
                f'missing={missing_primary_keys})'
            )
        primary_key_types = [clickhouse_structure.fields[mysql_fields.index(key)].field_type for key in primary_keys]
        unsupported = [
            field_type for field_type in primary_key_types
            if not self._is_numeric_key_type(field_type) and not self._is_lookup_key_type(field_type)
        ]
        if unsupported:
            raise ValueError(
                f'audit supports only numeric, String, Date and DateTime primary keys (types={unsupported})'
            )
        return mysql_structure, clickhouse_structure, target_table_name

    @classmethod
    def _is_numeric_key_type(cls, field_type):
        return cls._unwrap_clickhouse_type(field_type).lower().startswith(('int', 'uint', 'float', 'decimal', 'bool'))

    @classmethod
    def _is_lookup_key_type(cls, field_type):
        """Key types MariaDB may order differently: collation for strings, wall time for DATETIME."""
        field_type = cls._unwrap_clickhouse_type(field_type).lower()
        return field_type in ('string', 'date', 'date32') or field_type.startswith('datetime')

    @staticmethod
    def _bind_key(record, key_ids):
        """Return key values that bind to the same instant regardless of the host timezone."""
        return tuple(
            # MySQLApi leaves datetimes naive only when mysql_timezone is UTC, and
            # clickhouse-connect returns timezone-less DateTime columns as naive UTC.
            record[idx].replace(tzinfo=datetime.timezone.utc)
            if isinstance(record[idx], datetime.datetime) and record[idx].tzinfo is None
            else record[idx]
            for idx in key_ids
        )

    def audit_table(self, table_name):
        target_table_name = self.config.get_target_table_name(self.database, table_name)
        report = TableAuditReport(table=table_name, target_table=target_table_name)
        try:
            mysql_structure, clickhouse_structure, target_table_name = self._get_structures(table_name)
            report.target_table = target_table_name
            field_names = [field.name for field in clickhouse_structure.fields]
            field_types = [field.field_type for field in clickhouse_structure.fields]
            primary_keys = mysql_structure.primary_keys
            key_ids = mysql_structure.primary_key_ids
            key_types = [field_types[field_names.index(key)] for key in primary_keys]

            if any(self._is_lookup_key_type(field_type) for field_type in key_types):
                self._audit_by_key_lookup(
                    report, table_name, target_table_name, mysql_structure, clickhouse_structure,
                    field_names, field_types, primary_keys, key_ids, key_types,
                )
                return report

            source_after = None
            clickhouse_after = None
            source_records = []
            clickhouse_records = []
            source_index = 0
            clickhouse_index = 0
            source_done = False
            clickhouse_done = False

            def fetch_source():
                nonlocal source_after, source_records, source_index, source_done
                if source_done:
                    return
                raw_records = self.mysql_api.get_records_after(
                    table_name, primary_keys, self.batch_size, source_after,
                )
                if not raw_records:
                    source_done = True
                    source_records = []
                    return
                source_after = tuple(raw_records[-1][idx] for idx in key_ids)
                source_records = self.converter.convert_records(raw_records, mysql_structure, clickhouse_structure)
                report.source_rows += len(source_records)
                source_index = 0

            def fetch_clickhouse():
                nonlocal clickhouse_after, clickhouse_records, clickhouse_index, clickhouse_done
                if clickhouse_done:
                    return
                clickhouse_records = self.clickhouse_api.get_records_after(
                    target_table_name, field_names, primary_keys, key_types, self.batch_size, clickhouse_after,
                )
                if not clickhouse_records:
                    clickhouse_done = True
                    return
                clickhouse_after = tuple(clickhouse_records[-1][field_names.index(key)] for key in primary_keys)
                report.clickhouse_rows += len(clickhouse_records)
                clickhouse_index = 0

            fetch_source()
            fetch_clickhouse()
            while not source_done or not clickhouse_done:
                if source_index >= len(source_records) and not source_done:
                    fetch_source()
                    continue
                if clickhouse_index >= len(clickhouse_records) and not clickhouse_done:
                    fetch_clickhouse()
                    continue

                source_record = source_records[source_index] if source_index < len(source_records) else None
                clickhouse_record = clickhouse_records[clickhouse_index] if clickhouse_index < len(clickhouse_records) else None
                if source_record is None:
                    key = self._key(clickhouse_record, key_ids, key_types)
                    self._record_difference(
                        report, 'missing_in_mysql', key, field_names, field_types, clickhouse_record=clickhouse_record,
                    )
                    clickhouse_index += 1
                    continue
                if clickhouse_record is None:
                    key = self._key(source_record, key_ids, key_types)
                    self._record_difference(
                        report, 'missing_in_clickhouse', key, field_names, field_types, source_record=source_record,
                    )
                    source_index += 1
                    continue

                source_key = self._key(source_record, key_ids, key_types)
                clickhouse_key = self._key(clickhouse_record, key_ids, key_types)
                source_order_key = self._key_for_order(source_record, key_ids, key_types)
                clickhouse_order_key = self._key_for_order(clickhouse_record, key_ids, key_types)
                if source_order_key < clickhouse_order_key:
                    self._record_difference(
                        report, 'missing_in_clickhouse', source_key, field_names, field_types, source_record=source_record,
                    )
                    source_index += 1
                elif source_order_key > clickhouse_order_key:
                    self._record_difference(
                        report, 'missing_in_mysql', clickhouse_key, field_names, field_types, clickhouse_record=clickhouse_record,
                    )
                    clickhouse_index += 1
                else:
                    if self._canonical_record(source_record, field_types) != self._canonical_record(clickhouse_record, field_types):
                        self._record_difference(
                            report, 'different', source_key, field_names, field_types,
                            source_record=source_record, clickhouse_record=clickhouse_record,
                        )
                    source_index += 1
                    clickhouse_index += 1
        except Exception as exc:
            logger.exception('audit failed for %s.%s', self.database, table_name)
            report.error = str(exc)
        return report

    def _audit_by_key_lookup(
            self, report, table_name, target_table_name, mysql_structure, clickhouse_structure,
            field_names, field_types, primary_keys, key_ids, key_types,
    ):
        """Compare tables whose keys MariaDB and ClickHouse order differently.

        MariaDB orders strings by collation and DATETIME by wall-clock time, while
        ClickHouse orders String bytes and DateTime instants, so the two scans cannot
        be merged.  Each side is instead scanned in its own index order and every
        page is looked up by key on the other side.
        """
        source_after = None
        while True:
            raw_records = self.mysql_api.get_records_after(table_name, primary_keys, self.batch_size, source_after)
            if not raw_records:
                break
            source_after = tuple(raw_records[-1][idx] for idx in key_ids)
            source_records = self.converter.convert_records(raw_records, mysql_structure, clickhouse_structure)
            report.source_rows += len(source_records)
            clickhouse_records = self.clickhouse_api.get_records_by_keys(
                target_table_name, field_names, primary_keys, key_types,
                [self._bind_key(record, key_ids) for record in source_records],
            )
            clickhouse_by_key = {
                self._hashable_key(record, key_ids, key_types): record for record in clickhouse_records
            }
            for source_record in source_records:
                key = self._key(source_record, key_ids, key_types)
                clickhouse_record = clickhouse_by_key.get(self._hashable_key(source_record, key_ids, key_types))
                if clickhouse_record is None:
                    self._record_difference(
                        report, 'missing_in_clickhouse', key, field_names, field_types, source_record=source_record,
                    )
                elif self._canonical_record(source_record, field_types) != self._canonical_record(clickhouse_record, field_types):
                    self._record_difference(
                        report, 'different', key, field_names, field_types,
                        source_record=source_record, clickhouse_record=clickhouse_record,
                    )

        clickhouse_after = None
        while True:
            clickhouse_records = self.clickhouse_api.get_records_after(
                target_table_name, field_names, primary_keys, key_types, self.batch_size, clickhouse_after,
            )
            if not clickhouse_records:
                break
            clickhouse_after = self._bind_key(clickhouse_records[-1], key_ids)
            report.clickhouse_rows += len(clickhouse_records)
            raw_records = self.mysql_api.get_records_by_keys(
                table_name, primary_keys,
                [self._bind_key(record, key_ids) for record in clickhouse_records],
            )
            # A collation match (e.g. 'ABC' for 'abc') is not the same row.
            source_keys = {
                self._hashable_key(record, key_ids, key_types)
                for record in self.converter.convert_records(raw_records, mysql_structure, clickhouse_structure)
            }
            for clickhouse_record in clickhouse_records:
                if self._hashable_key(clickhouse_record, key_ids, key_types) not in source_keys:
                    key = self._key(clickhouse_record, key_ids, key_types)
                    self._record_difference(
                        report, 'missing_in_mysql', key, field_names, field_types, clickhouse_record=clickhouse_record,
                    )

    def run(self):
        started_at = datetime.datetime.now(datetime.timezone.utc).isoformat()
        report = AuditReport(
            self.database,
            self.target_database,
            started_at,
            target_only_rows_may_be_expected=self.config.ignore_deletes,
        )
        self._emit({
            'record_type': 'audit_started',
            'format_version': 1,
            'source_database': report.source_database,
            'target_database': report.target_database,
            'started_at': report.started_at,
            'live_read_warning': report.live_read_warning,
            'target_only_rows_may_be_expected': report.target_only_rows_may_be_expected,
            'max_difference_records_per_table': self.max_differences,
        })
        try:
            for table_name in self._tables():
                logger.info('auditing table %s.%s', self.database, table_name)
                self._emit({
                    'record_type': 'audit_table_started',
                    'source_database': self.database,
                    'target_database': self.target_database,
                    'table': table_name,
                })
                table_report = self.audit_table(table_name)
                report.tables.append(table_report)
                table_summary = asdict(table_report)
                del table_summary['samples']
                table_summary['differences'] = table_report.differences
                table_summary['emitted_difference_records'] = len(table_report.samples)
                table_summary['difference_records_omitted'] = table_report.differences - len(table_report.samples)
                self._emit({
                    'record_type': 'audit_table_complete',
                    'source_database': self.database,
                    'target_database': self.target_database,
                    **table_summary,
                })
        except Exception as exc:
            report.finished_at = datetime.datetime.now(datetime.timezone.utc).isoformat()
            self._emit({
                'record_type': 'audit_failed',
                'source_database': self.database,
                'target_database': self.target_database,
                'finished_at': report.finished_at,
                'error': str(exc),
            })
            raise
        report.finished_at = datetime.datetime.now(datetime.timezone.utc).isoformat()
        self._emit({'record_type': 'audit_complete', **report.summary_dict()})
        return report

    def close(self):
        """Close the read-only audit connections without touching replication state."""
        self.mysql_api.close()
        self.clickhouse_api.client.close()


class OnlineRepairer(ConsistencyAuditor):
    """Repair stale current rows without stopping realtime replication.

    Ordinary inserts leave one version unused between batches.  The value immediately
    after ``MAX(_version)`` is therefore available for a one-time repair: it wins over
    malformed historical rows, while the running replicator's next normal batch is
    higher.  This never writes MySQL or the db-replicator state file.

    It is an online converging repair, not a point-in-time snapshot. Every batch is
    re-read from MySQL right before it is written: rows deleted since the scan are not
    re-inserted, rows written use their current values, and target-only rows are only
    deleted if they are still absent.  Normal realtime replication resolves later
    source writes.
    """

    def __init__(self, *args, repair_batch_size=1000, delete_missing_in_mysql=False,
                 repair_progress_interval=30, **kwargs):
        super().__init__(*args, **kwargs)
        if repair_batch_size <= 0:
            raise ValueError('repair_batch_size must be positive')
        self.repair_batch_size = repair_batch_size
        self.delete_missing_in_mysql = delete_missing_in_mysql
        if repair_progress_interval <= 0:
            raise ValueError('repair_progress_interval must be positive')
        self.repair_progress_interval = repair_progress_interval
        self._repair_structures = {}
        self._repair_records = {}
        self._delete_keys = {}
        self._repair_primary_keys = {}
        self._repair_versions = {}
        self._repair_keys = {}
        self.repaired_rows = 0
        self.deleted_rows = 0

    def _get_structures(self, table_name):
        structures = super()._get_structures(table_name)
        mysql_structure, clickhouse_structure, target_table_name = structures
        max_version = self.clickhouse_api.get_max_record_version(target_table_name)
        if max_version is None:
            max_version = self.clickhouse_api.version_initial_value
        self._repair_structures[table_name] = (target_table_name, clickhouse_structure)
        key_ids = list(mysql_structure.primary_key_ids)
        self._repair_keys[table_name] = (
            mysql_structure,
            key_ids,
            [clickhouse_structure.fields[idx].field_type for idx in key_ids],
        )
        self._repair_records.setdefault(table_name, [])
        self._delete_keys.setdefault(table_name, [])
        self._repair_primary_keys[table_name] = list(mysql_structure.primary_keys)
        self._repair_versions[table_name] = int(max_version) + 1
        return structures

    @staticmethod
    def _clickhouse_literal(value):
        if value is None:
            return 'NULL'
        if isinstance(value, bool):
            return 'true' if value else 'false'
        if isinstance(value, (int, float)):
            return repr(value)
        if isinstance(value, Decimal):
            return format(value, 'f')
        if isinstance(value, datetime.datetime):
            if value.tzinfo is not None:
                value = value.astimezone(datetime.timezone.utc).replace(tzinfo=None)
            return f"toDateTime64('{value.isoformat(sep=' ', timespec='microseconds')}', 6, 'UTC')"
        if isinstance(value, datetime.date):
            return f"'{value.isoformat()}'"
        if isinstance(value, str):
            value = value.encode('utf-8', errors='surrogateescape')
        if isinstance(value, (bytes, bytearray)):
            escaped = ''.join(
                chr(byte) if 0x20 <= byte < 0x7f and byte not in (0x27, 0x5c) else f'\\x{byte:02x}'
                for byte in value
            )
            return f"'{escaped}'"
        raise ValueError(f'unsupported primary key value for delete: {value!r}')

    def _current_source_records(self, table_name, records):
        """Re-read ``records`` from MySQL by primary key; returns {key: current record}."""
        mysql_structure, key_ids, key_types = self._repair_keys[table_name]
        _, clickhouse_structure = self._repair_structures[table_name]
        raw_records = self.mysql_api.get_records_by_keys(
            table_name, self._repair_primary_keys[table_name],
            [self._bind_key(record, key_ids) for record in records],
        )
        current = self.converter.convert_records(raw_records, mysql_structure, clickhouse_structure)
        return {self._hashable_key(record, key_ids, key_types): record for record in current}

    def _flush_repairs(self, table_name):
        records = self._repair_records.get(table_name, [])
        if not records:
            return
        target_table_name, clickhouse_structure = self._repair_structures[table_name]
        _, key_ids, key_types = self._repair_keys[table_name]
        # The scan may be minutes old: write only rows that still exist, with
        # their current values.  Re-inserting a row realtime already deleted
        # would resurrect it permanently.
        current = self._current_source_records(table_name, records)
        records = []
        for key in dict.fromkeys(self._hashable_key(record, key_ids, key_types) for record in self._repair_records[table_name]):
            if key in current:
                records.append(current[key])
        self._repair_records[table_name] = []
        if not records:
            return
        repair_version = self._repair_versions[table_name]
        self.clickhouse_api.insert(
            target_table_name,
            records,
            table_structure=clickhouse_structure,
            record_versions=[repair_version] * len(records),
        )
        self.repaired_rows += len(records)

    def _flush_deletes(self, table_name):
        clickhouse_records = self._delete_keys.get(table_name, [])
        if not clickhouse_records:
            return
        target_table_name, clickhouse_structure = self._repair_structures[table_name]
        _, key_ids, key_types = self._repair_keys[table_name]
        # Delete only rows that are still absent from MySQL: one inserted since the
        # scan may already have been replicated, and deleting it would lose it.
        current = self._current_source_records(table_name, clickhouse_records)
        field_names = [field.name for field in clickhouse_structure.fields]
        keys = []
        for record in clickhouse_records:
            if self._hashable_key(record, key_ids, key_types) in current:
                continue
            keys.append(','.join(
                self._clickhouse_literal(record[field_names.index(name)])
                for name in self._repair_primary_keys[table_name]
            ))
        self._delete_keys[table_name] = []
        if not keys:
            return
        self.clickhouse_api.erase(
            target_table_name,
            self._repair_primary_keys[table_name],
            keys,
        )
        self.deleted_rows += len(keys)

    def _record_difference(
            self, report, kind, key, field_names, field_types, source_record=None, clickhouse_record=None,
    ):
        super()._record_difference(
            report, kind, key, field_names, field_types, source_record, clickhouse_record,
        )
        now = datetime.datetime.now(datetime.timezone.utc)
        last = getattr(self, '_progress_logged_at', None)
        if last is None or (now - last).total_seconds() >= self.repair_progress_interval:
            self._progress_logged_at = now
            scanned = max(report.source_rows, report.clickhouse_rows)
            logger.info(
                'repair progress for %s.%s: approximately %d rows scanned, %d differences, %d repaired, %d deleted',
                self.database, report.table, scanned, report.differences, self.repaired_rows, self.deleted_rows,
            )
        # Target-only rows may be valid deletes still propagating.  Delete them only
        # when the operator has explicitly asserted this is safe for the table.
        if kind == 'missing_in_mysql':
            if self.delete_missing_in_mysql:
                keys = self._delete_keys[report.table]
                keys.append(clickhouse_record)
                if len(keys) >= self.repair_batch_size:
                    self._flush_deletes(report.table)
            return

        # Only insert the authoritative current source row for missing/different
        # target rows.
        if kind not in ('missing_in_clickhouse', 'different'):
            return
        records = self._repair_records[report.table]
        records.append(source_record)
        if len(records) >= self.repair_batch_size:
            self._flush_repairs(report.table)

    def run(self):
        try:
            report = super().run()
            for table_name in list(self._repair_records):
                self._flush_repairs(table_name)
                self._flush_deletes(table_name)
            return report
        finally:
            # Do not discard a partial batch after a later table reports an error.
            for table_name in list(self._repair_records):
                self._flush_repairs(table_name)
                self._flush_deletes(table_name)
