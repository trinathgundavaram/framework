"""Command-line entry points (design §3)."""
from __future__ import annotations

import argparse
import json
import logging
import sys
from dataclasses import asdict, is_dataclass
from datetime import date, datetime

from govt_rgltry_framework.app import App, describe_modules, report, run_module
from govt_rgltry_framework.audit import EventLogger
from govt_rgltry_framework.common import FrameworkError, parse_as_of
from govt_rgltry_framework.config import resolve_scope, validate_all
from govt_rgltry_framework.db import Settings, held_locks, release_lock, schema_exists

log = logging.getLogger("govt_rgltry_framework")


def _json_default(o):
    if isinstance(o, (date, datetime)):
        return o.isoformat()
    if isinstance(o, set):
        return sorted(o)
    return asdict(o) if is_dataclass(o) else str(o)


def _print(obj) -> None:
    print(json.dumps(asdict(obj) if is_dataclass(obj) else obj, default=_json_default, indent=2))


def _setting(text: str) -> tuple[str, str]:
    name, sep, value = text.partition("=")
    if not sep:
        raise argparse.ArgumentTypeError(f"expected NAME=VALUE, got {text!r}")
    return name.strip(), value


def build_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--log-level", default="INFO")
    common.add_argument("--env-file", help="settings file (default FRAMEWORK_ENV_FILE or ./.env)")
    common.add_argument("--set", dest="settings", action="append", type=_setting, default=[], metavar="NAME=VALUE",
                        help="override a setting for this run (repeatable)")
    common.add_argument("--as-of", help="ISO-8601 date/timestamp used as 'now' (default: current time)")
    p = argparse.ArgumentParser(prog="govt_rgltry_framework",
                                description="CMS Government Regulatory framework on Teradata (options go after the command)")
    sub = p.add_subparsers(dest="cmd", required=True)
    add = lambda name, help_: sub.add_parser(name, help=help_, parents=[common])  # noqa: E731

    def scope(sp, project_required=False):
        sp.add_argument("--project", required=project_required)
        sp.add_argument("--table-group", help="table groups, comma separated")
        sp.add_argument("--table", help="tables, comma separated")
        sp.add_argument("--run-type", required=project_required)
        sp.add_argument("--source", help="Src_IDs or source names, comma separated")

    add("list-modules", "list the modules that 'run --module' can call, with their parameters")
    sp = add("run", "run one module by name (see list-modules)")
    sp.add_argument("--module", required=True, help="module name (see list-modules); case-insensitive")
    scope(sp)
    sp.add_argument("--period", help="BATCH_CREATION: SCHEDULED run types only - a built-in period name (or one in --period-file)")
    sp.add_argument("--period-file", help="BATCH_CREATION: project .py file defining PERIOD_SQL")
    sp.add_argument("--lookback-days", type=int, help="BATCH_CREATION")
    sp.add_argument("--lookback-weeks", type=int, help="BATCH_CREATION")
    sp.add_argument("--share", help="FILE_LOAD: NAS share, as <server>/<share> or <share>")
    sp.add_argument("--file", help="FILE_LOAD: one file, its path inside the share (with --share)")
    sp.add_argument("--folder", help="FILE_LOAD: one folder inside the share (with --share)")
    sp.add_argument("--batch", help="SOURCE_LOAD / EXPORT_LOAD / FILE_RULES: Btch_ID(s), comma separated")
    add("show-config", "print resolved settings (with their source) and the database target")
    sp = add("test-connection", "connect to the database and check the schema; with --source, an internal source")
    sp.add_argument("--source", help="Airflow Connection id of an internal source (Src_Conn_Cd)")
    sp.add_argument("--db-type", default="SQLSERVER", help="TERADATA or SQLSERVER (with --source)")
    add("validate-config", "validate the configuration tables and target tables")
    add("process-decisions", "apply approved reuse overrides and remove expired ones")
    scope(add("close-batches", "close the batches past their SLA hold, with or without data"))
    sp = add("close-batch", "close a batch past its SLA hold, with or without data (manual): every open source of it, "
                            "or the one in --src-id")
    sp.add_argument("--btch-id", required=True)
    sp.add_argument("--src-id")
    sp.add_argument("--closed-by", required=True)
    add("notify", "send pending notifications")
    add("locks", "list the lock rows; 'held' says whether a running run holds each one")
    sp = add("release-lock", "remove a lock row nobody holds (refused while a running run holds it)")
    sp.add_argument("--key", required=True, help="Lock_Key as printed by 'locks'")
    sp = add("health", "print operational health report")
    sp.add_argument("--project", help="one project's loads, overrides and batches (default every project)")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=args.log_level.upper(), format="%(asctime)s %(levelname)s %(name)s %(message)s")
    try:
        if args.cmd == "list-modules":
            _print(describe_modules())
            return 0
        settings = Settings.load(overrides=dict(args.settings), env_file=args.env_file)
        if args.cmd in ("test-connection", "show-config"):
            return _no_app(args, settings)
        with App.from_settings(settings, parse_as_of(args.as_of, settings.business_tz)) as app:
            return _dispatch(app, args)
    except (FrameworkError, ValueError, LookupError) as e:
        log.error("%s: %s", type(e).__name__, e)
        return 2


def _no_app(args, settings: Settings) -> int:
    target = settings.db_target()
    if args.cmd == "show-config":
        _print({"database": target, "settings": settings.describe()})
        return 0
    if getattr(args, "source", None):
        from govt_rgltry_framework.db import source_connection

        try:
            src = source_connection(args.source, args.db_type.strip().upper())
            cur = src.cursor()
            cur.execute("SELECT 1")
            cur.fetchall()
            cur.close()
            src.close()
        except Exception as e:  # noqa: BLE001
            _print({"source": args.source, "ok": False, "error": f"{type(e).__name__}: {str(e).splitlines()[0][:300]}"})
            return 1
        _print({"source": args.source, "ok": True, "error": None})
        return 0
    with settings.connect() as conn:
        ok = schema_exists(conn, settings.metadata_schema)
        _print({"database": target, "ok": ok, "error": None if ok else "framework tables not found (created separately from airflow_resources/sql/schema.sql)"})
        return 0 if ok else 1


def _dispatch(app: App, args) -> int:
    c = args.cmd
    if c == "validate-config":
        issues = validate_all(app.conn, app.settings, app.clock.today(app.settings.business_tz))
        _print([asdict(i) for i in issues])
        errors = [i for i in issues if i.severity == "ERROR"]
        if errors:
            with app.conn.transaction():
                EventLogger(app.conn, app.clock).audit(
                    "CONFIG_VALIDATION_FAILED", description="; ".join(f"{i.code}: {i.message}" for i in errors)[:4000])
        return 1 if errors else 0
    if c == "run":
        params = {k: getattr(args, k) for k in ("project", "table_group", "table", "run_type", "source", "period", "period_file",
                                                "lookback_days", "lookback_weeks", "share", "file", "folder", "batch")}
        out = run_module(app, args.module, params)
        _print(report(out))
        return out.exit_code
    if c == "process-decisions":
        s = app.decisions.run()
        _print(s)
        return 1 if s.invalid else 0
    if c == "close-batches":
        s = app.closer.run(resolve_scope(app.conn, args.project, args.table_group, args.table, args.run_type,
                                         args.source))
        _print(s)
        return 1 if s.deferred else 0
    if c == "close-batch":
        _print(app.closer.close(args.btch_id, args.closed_by, args.src_id))
        return 0
    if c == "notify":
        notifier = app.notifier()
        _print({"sent": notifier.run(), "failed": len(notifier.failed)})
        return 1 if notifier.failed else 0
    if c == "locks":
        _print(held_locks(app.conn))
        return 0
    if c == "release-lock":
        _print({"released": release_lock(app.conn, args.key)})
        return 0
    if c == "health":
        _print(app.health(args.project))
        return 0
    raise AssertionError(c)


if __name__ == "__main__":
    sys.exit(main())
