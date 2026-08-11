#!/usr/bin/env python3

import argparse
import logging
from logging.handlers import RotatingFileHandler
import sys
import os

import importlib.metadata

from .config import Settings
from .db_replicator import DbReplicator
from .binlog_replicator import BinlogReplicator
from .db_optimizer import DbOptimizer
from .monitoring import Monitoring
from .runner import Runner
from .auditor import ConsistencyAuditor, JsonlAuditWriter, OnlineRepairer


def set_logging_config(tags, log_file=None, log_level_str=None):

    handlers = []
    handlers.append(logging.StreamHandler(sys.stderr))
    if log_file is not None:
        handlers.append(
            RotatingFileHandler(
                filename=log_file,
                maxBytes=50*1024*1024,  # 50 Mb
                backupCount=3,
                encoding='utf-8',
                delay=False,
            )
        )

    log_levels = {
        'critical': logging.CRITICAL,
        'error': logging.ERROR,
        'warning': logging.WARNING,
        'info': logging.INFO,
        'debug': logging.DEBUG,
    }

    log_level = log_levels.get(log_level_str)
    if log_level is None:
        print(f'[warning] unknown log level {log_level_str}, setting info')
        log_level = 'info'

    logging.basicConfig(
        level=log_level,
        format=f'[{tags} %(asctime)s %(levelname)8s] %(message)s',
        handlers=handlers,
    )


def run_binlog_replicator(args, config: Settings):
    if not os.path.exists(config.binlog_replicator.data_dir):
        os.mkdir(config.binlog_replicator.data_dir)

    log_file = os.path.join(
        config.binlog_replicator.data_dir,
        'binlog_replicator.log',
    )

    set_logging_config('binlogrepl', log_file=log_file, log_level_str=config.log_level)
    binlog_replicator = BinlogReplicator(
        settings=config,
    )
    binlog_replicator.run()


def run_db_replicator(args, config: Settings):
    if not args.db:
        raise Exception("need to pass --db argument")

    db_name = args.db

    if not os.path.exists(config.binlog_replicator.data_dir):
        os.mkdir(config.binlog_replicator.data_dir)

    db_dir = os.path.join(
        config.binlog_replicator.data_dir,
        db_name,
    )

    if not os.path.exists(db_dir):
        os.mkdir(db_dir)

    log_file = os.path.join(
        db_dir,
        'db_replicator.log',
    )

    # Set log tag according to whether this is a worker or main process
    if args.worker_id is not None:
        if args.table:
            log_tag = f'dbrepl {db_name} worker_{args.worker_id} table_{args.table}'
        else:
            log_tag = f'dbrepl {db_name} worker_{args.worker_id}'
    else:
        log_tag = f'dbrepl {db_name}'

    set_logging_config(log_tag, log_file=log_file, log_level_str=config.log_level)

    if args.table:
        logging.info(f"Processing specific table: {args.table}")

    db_replicator = DbReplicator(
        config=config,
        database=db_name,
        target_database=getattr(args, 'target_db', None),
        initial_only=args.initial_only,
        worker_id=args.worker_id,
        total_workers=args.total_workers,
        table=args.table,
        initial_replication_test_fail_records=getattr(args, 'initial_replication_test_fail_records', None),
        skip_initial_replication=args.skip_initial_replication,
    )
    db_replicator.run()


def run_db_optimizer(args, config: Settings):
    data_dir = config.binlog_replicator.data_dir
    if not os.path.exists(data_dir):
        os.mkdir(data_dir)

    log_file = os.path.join(
        data_dir,
        'db_optimizer.log',
    )

    set_logging_config(f'dbopt {args.db}', log_file=log_file, log_level_str=config.log_level)

    db_optimizer = DbOptimizer(
        config=config,
    )
    db_optimizer.run()


def run_monitoring(args, config: Settings):
    set_logging_config('monitor', log_level_str=config.log_level)
    monitoring = Monitoring(args.db or '', config)
    monitoring.run()


def run_all(args, config: Settings):
    set_logging_config('runner', log_level_str=config.log_level)
    runner = Runner(config, args.wait_initial_replication, args.db)
    runner.run()


def run_audit(args, config: Settings):
    if not args.db:
        raise Exception('need to pass --db argument')
    set_logging_config(f'audit {args.db}', log_level_str=config.log_level)
    writer = JsonlAuditWriter(args.audit_output)
    auditor = None
    try:
        auditor = ConsistencyAuditor(
            config=config,
            database=args.db,
            target_database=args.target_db,
            table=args.table,
            batch_size=args.audit_batch_size,
            max_differences=args.audit_max_differences,
            include_values=args.audit_include_values,
            event_writer=writer,
        )
        auditor.run()
    finally:
        try:
            if auditor is not None:
                auditor.close()
        finally:
            writer.close()


def run_repair(args, config: Settings):
    if not args.db:
        raise Exception('need to pass --db argument')
    set_logging_config(f'repair {args.db}', log_level_str=config.log_level)
    writer = JsonlAuditWriter(args.audit_output)
    repairer = None
    try:
        repairer = OnlineRepairer(
            config=config,
            database=args.db,
            target_database=args.target_db,
            table=args.table,
            batch_size=args.audit_batch_size,
            repair_batch_size=args.repair_batch_size,
            delete_missing_in_mysql=args.repair_delete_missing_in_mysql,
            max_differences=args.audit_max_differences,
            include_values=args.audit_include_values,
            event_writer=writer,
        )
        repairer.run()
        logging.info(
            'repaired %s current source rows and deleted %s target-only rows',
            repairer.repaired_rows,
            repairer.deleted_rows,
        )
    finally:
        try:
            if repairer is not None:
                repairer.close()
        finally:
            writer.close()


def main():
    # Get version information
    try:
        version = importlib.metadata.version("mysql-ch-replicator")
    except importlib.metadata.PackageNotFoundError:
        version = "unknown"  # fallback version
    
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--version", action="version", version=f"mysql-ch-replicator {version}"
    )
    parser.add_argument(
        "mode", help="run mode",
        type=str,
        choices=["run_all", "binlog_replicator", "db_replicator", "monitoring", "db_optimizer", "audit", "repair"],
        nargs="?"
    )
    parser.add_argument("--config", help="config file path", default='config.yaml', type=str)
    parser.add_argument("--db", help="source database(s) name", type=str)
    parser.add_argument("--target_db", help="target database(s) name, if not set will be same as source", type=str)
    parser.add_argument("--wait_initial_replication", type=bool, default=True)
    parser.add_argument(
        "--initial_only", type=bool, default=False,
        help="don't run realtime replication, run initial replication only",
    )
    parser.add_argument(
        "--worker_id", type=int, default=None,
        help="Worker ID for parallel initial replication (0-based)",
    )
    parser.add_argument(
        "--total_workers", type=int, default=None,
        help="Total number of workers for parallel initial replication",
    )
    parser.add_argument(
        "--table", type=str, default=None,
        help="Specific table to process (used with --worker_id for parallel processing of a single table)",
    )
    parser.add_argument(
        "--initial-replication-test-fail-records", type=int, default=None,
        help="FOR TESTING ONLY: Exit initial replication after processing this many records",
    )
    parser.add_argument(
        "--skip_initial_replication", action="store_true",
        help="Skip initial replication and start realtime replication directly",
    )
    parser.add_argument(
        '--audit-batch-size', type=int, default=1000,
        help='Rows read per source and ClickHouse audit page (audit mode only)',
    )
    parser.add_argument(
        '--audit-max-differences', type=int, default=100,
        help='Maximum mismatch samples written to the audit report (audit mode only)',
    )
    parser.add_argument(
        '--audit-output', type=str, default=None,
        help='Optional JSONL event-stream path (audit mode only)',
    )
    parser.add_argument(
        '--audit-include-values', action='store_true',
        help='Include source and ClickHouse values in mismatch samples (audit mode only)',
    )
    parser.add_argument(
        '--repair-batch-size', type=int, default=1000,
        help='Rows per ClickHouse repair insert (repair mode only)',
    )
    parser.add_argument(
        '--repair-delete-missing-in-mysql', action='store_true',
        help=(
            'Delete ClickHouse rows reported as missing in MySQL. Use only when '
            'those rows are known to be stale, not deletes still pending replication.'
        ),
    )
    args = parser.parse_args()

    # If no mode is provided, show help
    if not args.mode:
        parser.print_help()
        return

    config = Settings()
    config.load(args.config)
    if args.mode == 'binlog_replicator':
        run_binlog_replicator(args, config)
    if args.mode == 'db_replicator':
        run_db_replicator(args, config)
    if args.mode == 'db_optimizer':
        run_db_optimizer(args, config)
    if args.mode == 'monitoring':
        run_monitoring(args, config)
    if args.mode == 'run_all':
        run_all(args, config)
    if args.mode == 'audit':
        run_audit(args, config)
    if args.mode == 'repair':
        run_repair(args, config)


if __name__ == '__main__':
    main()
