"""Airflow: the DAGs of the steps, their tasks and Variables, and the in-process entry points."""
from __future__ import annotations

import json
import logging
import os
from datetime import timedelta
from typing import Any, Mapping, Optional
from zoneinfo import ZoneInfo

import pendulum
from airflow.providers.smtp.operators.smtp import EmailOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, Connection, Param, Variable
try:
    from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException
except ImportError:  # Airflow 3.0
    from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.timetables.trigger import MultipleCronTriggerTimetable
from croniter import croniter

from govt_rgltry_framework.app import App, report, resolve_module
from govt_rgltry_framework.cli import _json_default, main as cli_main
from govt_rgltry_framework.common import FrameworkError, parse_as_of
from govt_rgltry_framework import db
from govt_rgltry_framework.db import Settings


# govt_rgltry_task: Airflow bridge: a step's Variable (configuration) + the Teradata and NAS Connections -> the framework.

logger = logging.getLogger(__name__)

TD_CONN_KEY = "td_conn_var"
NAS_CONN_KEY = "wdc_comp_oper_nas_var"
FILE_STEPS = ("FILE_CHECK", "FILE_LOAD", "FILE_MOVE")
DEFAULT_TIMEZONE = "America/Chicago"
STEPS = ("BATCH_CREATION", "FILE_CHECK", "FILE_LOAD", "SOURCE_LOAD", "EXPORT_LOAD", "FILE_RULES", "OVERRIDE_DECISIONS", "BATCH_CLOSE",
         "NOTIFY")
FAIL_ON_PROBLEMS = {"BATCH_CREATION": True, "FILE_CHECK": True, "FILE_LOAD": True, "SOURCE_LOAD": True, "EXPORT_LOAD": True, "FILE_RULES": True, "OVERRIDE_DECISIONS": False,
                    "BATCH_CLOSE": True, "NOTIFY": True}
SCOPE_KEYS = ("project", "table_group", "run_type", "period", "table", "period_file", "lookback_days", "lookback_weeks",
              "share", "file", "folder", "batch", "release", "hold", "source", "handoff")
_GRE_ENV = {"environment": "GRE_ENVIRONMENT", "meta_db": "GRE_META_DB", "log_level": "GRE_LOG_LEVEL",
            "log_dir": "GRE_LOG_DIR", "max_parallel_rules": "GRE_MAX_PARALLEL_RULES",
            "package_dir": "GRE_PACKAGE_DIR", "project_name": "GRE_PROJECT_NAME", "process_name": "GRE_PROCESS_NAME",
            "batch_column": "GRE_BATCH_COLUMN", "run_type_column": "GRE_RUN_TYPE_COLUMN"}
_GRE_PARAMS = {"run_params": "GRE_RUN_PARAMS", "text_params": "GRE_TEXT_PARAMS", "extra_filters": "GRE_EXTRA_FILTERS",
               "scope_filters": "GRE_SCOPE_FILTERS"}
_MERGED = ("settings", "gre")
QUIET_LOGGERS = ("smbprotocol", "smbclient", "spnego")


def _set_env(key: str, value) -> None:
    if value is None or value == "":
        return
    os.environ[str(key)] = str(value)


def _load_teradata_connection(conn_id: str) -> None:
    conn = Connection.get(conn_id)
    if not conn.host or not conn.login or not conn.password:
        raise ValueError(f"Airflow Connection '{conn_id}' needs host, login and password")
    _set_env("TERADATA_HOST", conn.host)
    _set_env("TERADATA_USER", conn.login)
    _set_env("TERADATA_PASSWORD", conn.password)
    extra = conn.extra_dejson or {}
    _set_env("TERADATA_LOGMECH", extra.get("logmech") or os.environ.get("TERADATA_LOGMECH") or "LDAP")
    logger.info("Loaded Teradata connection '%s': host=%s user=%s logmech=%s (password not logged)",
                conn_id, conn.host, conn.login, os.environ.get("TERADATA_LOGMECH"))


def _load_nas_connection(conn_id: str) -> None:
    conn = Connection.get(conn_id)
    if not conn.host or not conn.login or not conn.password:
        raise ValueError(f"Airflow Connection '{conn_id}' needs host, login and password")
    _set_env("NAS_HOST", conn.host)
    _set_env("NAS_USER", conn.login)
    _set_env("NAS_PASSWORD", conn.password)
    _set_env("NAS_PORT", conn.port)
    logger.info("Loaded NAS connection '%s': host=%s user=%s (password not logged)", conn_id, conn.host, conn.login)


def _keys(value: Optional[dict]) -> dict:
    """A Variable / trigger object with its keys in lower case (keys are not case sensitive)."""
    return {str(k).lower(): v for k, v in (value or {}).items()}


def conf_value(dag_run, params, key: str):
    """A trigger value by key in any case, else the form's parameter (passed on to the next DAG)."""
    value = _keys(getattr(dag_run, "conf", None)).get(key)
    return value if value not in (None, "", []) else (params or {}).get(key) or ""


def _load_variable(variable_key: str) -> dict:
    config = Variable.get(variable_key, default=None, deserialize_json=True)
    if config is None:
        raise ValueError(f"Airflow Variable '{variable_key}' is not set")
    if not isinstance(config, dict):
        raise ValueError(f"Airflow Variable '{variable_key}' must be a JSON object, got {type(config).__name__}")
    config = _keys(config)
    if isinstance(config.get("runs"), list):
        config["runs"] = [_keys(r) if isinstance(r, dict) else r for r in config["runs"]]
    return config


def load_dag_config(variable_key: str) -> dict:
    """The Variable for the DAG file ({} when missing or invalid, so a bad Variable cannot break parsing)."""
    try:
        return _load_variable(variable_key)
    except Exception as e:  # noqa: BLE001
        logger.warning("Government Regulatory DAG configuration: %s", e)
        return {}


def step_scopes(config: dict) -> list:
    """The Variable's `runs` (one task each: project / run type / period ...), or one scope: the Variable itself."""
    runs = config.get("runs")
    if not runs:
        return [{}]
    if not isinstance(runs, list) or not all(isinstance(r, dict) for r in runs):
        raise ValueError("'runs' must be a list of JSON objects")
    return runs


def timed_runs(config: dict) -> bool:
    """Whether the Variable's `runs` have their own schedule_interval: one DAG run per time, each with its entry."""
    try:
        return any(r.get("schedule_interval") for r in step_scopes(config))
    except ValueError:
        return False


def _codes(value) -> list:
    """A scope value (a list or one comma-separated text) as trimmed upper-case codes."""
    items = value if isinstance(value, (list, tuple)) else str(value if value is not None else "").split(",")
    return [str(v).strip().upper() for v in items if str(v).strip()]


def entry_scope(entry: dict, overrides: dict) -> tuple:
    """(the trigger's values for one runs entry, or None when the entry is outside the trigger's scope; why).

    For project / table_group / table / run_type / source set both in the entry and by the trigger, the entry is in
    scope when they share a value (not case sensitive), and the trigger's value is narrowed to the shared ones."""
    entry, out = _keys(entry), dict(overrides or {})
    for key in SCOPE:
        given, own = _codes(out.get(key)), _codes(entry.get(key))
        if not given or not own:
            continue
        both = [v for v in own if v in given]
        if not both:
            return None, f"its {key} is {','.join(own)}, the trigger asked for {','.join(given)}"
        if both != given:
            out[key] = ",".join(both)
    return out, ""


def matching_runs(runs: list, overrides: dict) -> list:
    """The indexes of the runs entries in the trigger's scope; ValueError when the trigger gives a scope that no
    entry has. All entries when the trigger gives no scope."""
    if not any(_codes((overrides or {}).get(k)) for k in SCOPE):
        return list(range(len(runs)))
    found = [i for i, r in enumerate(runs) if entry_scope(r, overrides)[0] is not None]
    if not found:
        asked = ", ".join(f"{k} {','.join(_codes(overrides[k]))}" for k in SCOPE if _codes((overrides or {}).get(k)))
        raise ValueError(f"no runs entry matches the trigger's {asked}")
    return found


def chosen_runs(variable: dict, dag_run, overrides: dict = None) -> list:
    """The `runs` entries a DAG run of a timed DAG works with (None = the Variable's own scope).

    `run` in the trigger's configuration names them (comma separated); otherwise a scheduled run takes the entries
    whose schedule_interval is its scheduled time, a manual or triggered run giving a scope (e.g. run_type) the
    entries in that scope (ValueError when there is none), and one without a scope the Variable's own scope.
    """
    runs = step_scopes(variable)
    names = [n.strip().upper() for n in str(_keys(dag_run.conf).get("run") or "").split(",") if n.strip()]
    if names:
        by_name = {str(r.get("name") or "").upper(): i for i, r in enumerate(runs)}
        unknown = [n for n in names if n not in by_name]
        if unknown:
            raise ValueError(f"run {unknown[0]} is not a name in runs ({', '.join(n for n in by_name if n) or 'none'})")
        return [by_name[n] for n in names]
    if str(getattr(dag_run.run_type, "value", dag_run.run_type)) != "scheduled":
        if runs != [{}] and any(_codes((overrides or {}).get(k)) for k in SCOPE):
            return matching_runs(runs, overrides)
        return [None]
    when = (dag_run.run_after or dag_run.logical_date).astimezone(ZoneInfo(DEFAULT_TIMEZONE)).replace(tzinfo=None)
    picked = [i for i, r in enumerate(runs) if r.get("schedule_interval") and croniter.match(r["schedule_interval"], when)]
    own = variable.get("schedule_interval")
    if own and croniter.match(own, when):
        picked.append(None)
    if not picked:
        logger.warning("no runs entry is scheduled at %s; the Variable's own scope is used", when)
    return picked or [None]


def _merged_ci(objects: list, what: str) -> dict:
    """JSON objects merged key by key, later ones winning; keys are not case sensitive (the last spelling is kept)."""
    out, names = {}, {}
    for obj in objects:
        if obj in (None, ""):
            continue
        if not isinstance(obj, dict):
            raise ValueError(f"{what} must be a JSON object")
        for k, v in obj.items():
            low = str(k).lower()
            if low in names:
                del out[names[low]]
            names[low] = k
            out[k] = v
    return out


def _filters(layers: tuple, gre: dict) -> dict:
    """run_params / text_params / extra_filters / scope_filters: gre.<key> of each layer, then <key> at the top of each
    layer (the top level wins on the same key)."""
    out = {}
    for key in FILTER_KEYS:
        under = _merged_ci([_keys(layer.get("gre")).get(key) if isinstance(layer.get("gre"), dict) else None
                            for layer in layers], f"gre.{key}")
        top = _merged_ci([layer.get(key) for layer in layers], key)
        clash = sorted(k for k in top for u in under if str(u).lower() == str(k).lower() and under[u] != top[k])
        if clash:
            logger.warning("%s: %s set both at the top of the Variable and under gre with different values; the top "
                           "level is used", key, ", ".join(clash))
        out[key] = _merged_ci([under, top], key)
    return out


def resolve_config(variable_key: str, overrides: dict = None, scope_index: int = None) -> tuple:
    """(configuration, framework settings): the Variable, then one entry of its `runs`, then the trigger's values."""
    variable = _load_variable(variable_key)
    scope = dict(step_scopes(variable)[scope_index]) if scope_index is not None else {}
    overrides = {k: v for k, v in _keys(overrides).items() if v not in (None, "", [])}
    layers = (variable, scope, overrides)
    merged = {key: {k: v for layer in layers for k, v in (_keys(layer.get(key)) if key == "gre" else (layer.get(key) or {})).items()}
              for key in _MERGED}
    config = {k: v for layer in layers for k, v in layer.items() if k not in (*_MERGED, "runs", *FILTER_KEYS)}
    config["gre"] = {**merged["gre"], **_filters(layers, merged["gre"])}
    for key in ("meta_db", TD_CONN_KEY, "load_env"):
        if not config.get(key):
            raise ValueError(f"'{key}' is required in Airflow Variable '{variable_key}'")
    settings = {str(k).upper(): ",".join(map(str, v)) if isinstance(v, (list, tuple)) else v
                for k, v in merged["settings"].items()}
    settings["METADATA_SCHEMA"] = config["meta_db"]
    settings.setdefault("ENVIRONMENT", config["load_env"])
    recipients = _names(config.get("email_recipient"))
    settings.setdefault("NOTIFY_BACKEND", "airflow")
    if recipients:
        settings.setdefault("DEFAULT_NOTIFY_EMAILS", ",".join(recipients))
        settings.setdefault("NOTIFY_FROM_EMAIL", recipients[0])
    return config, settings


def _connect_environment(config: dict, connection_id: str = None) -> None:
    gre = config.get("gre") or {}
    _load_teradata_connection(connection_id or config[TD_CONN_KEY])
    if config.get(NAS_CONN_KEY):
        _load_nas_connection(config[NAS_CONN_KEY])
    if gre and str(gre.get("connection_type") or "teradata").lower() != "teradata":
        raise ValueError("gre.connection_type must be 'teradata': the rules run on the framework's Teradata connection")
    defaults = {"environment": config.get("load_env"), "meta_db": config.get("meta_db"),
                "log_level": config.get("log_level") or "INFO", "max_parallel_rules": 1, "project_name": config.get("project")}
    for key, env_key in _GRE_ENV.items():
        _set_env(env_key, gre.get(key) if gre.get(key) not in (None, "") else defaults.get(key))
    for key, env_key in _GRE_PARAMS.items():
        if gre.get(key) is not None and not isinstance(gre[key], dict):
            raise ValueError(f"gre.{key} must be a JSON object")
        os.environ[env_key] = json.dumps(gre.get(key) or {})
    _set_env("GRE_META_CONNECTION", gre.get("meta_connection") or "teradata")


FILTER_KEYS = ("run_params", "text_params", "extra_filters", "scope_filters")
TRIGGER_KEYS = ("settings", "gre", "log_level", "fail_on_problems", *FILTER_KEYS)
HANDOFF = "handoff"
TRIGGER_FILE_KEYS = ("share", "file", "folder")
TRIGGER_BLOCKED_SETTINGS = ("RULE_ENGINE", "GRE_ENTRYPOINT", "FILE_STORE", "LOCAL_STORE_ROOT", "METADATA_SCHEMA",
                            "ENVIRONMENT", "ENV_VALUE", "LOCK_MODE")
TRIGGER_GRE_KEYS = ("run_params", "text_params", "extra_filters")


def _flag(value, default: bool) -> bool:
    """A yes / no value from a Variable (JSON true / false) or a trigger form (text 'true' / 'false')."""
    if isinstance(value, bool):
        return value
    text = str(value or "").strip().lower()
    return True if text in ("true", "yes", "y", "1") else False if text in ("false", "no", "n", "0") else default


def trigger_values(step: str, given: Optional[dict]) -> dict:
    """What a trigger may change for one run: the step's own inputs, settings and log level. The database, the
    connections, the file store, the rules engine and code to load (period_file, RULE_ENGINE) stay the Variable's."""
    allowed = {*STEP_PARAMS.get(step, ()), *TRIGGER_KEYS, *(TRIGGER_FILE_KEYS if step == "FILE_LOAD" else ()),
               *((HANDOFF,) if step in HANDOFF_TO else ())}
    out, ignored = {}, []
    for key, value in _keys(given).items():
        if key not in allowed:
            ignored.append(key)
            continue
        if key == "settings" and isinstance(value, dict):
            blocked = [k for k in value if str(k).upper().removeprefix("FRAMEWORK_") in TRIGGER_BLOCKED_SETTINGS]
            ignored += [f"settings.{k}" for k in blocked]
            value = {k: v for k, v in value.items() if k not in blocked}
        if key == "gre" and isinstance(value, dict):
            ignored += [f"gre.{k}" for k in value if str(k).lower() not in TRIGGER_GRE_KEYS]
            value = {k: v for k, v in value.items() if str(k).lower() in TRIGGER_GRE_KEYS}
        out[key] = value
    if ignored:
        logger.warning("%s: not taken from the trigger (set them in the Variable): %s", step, ", ".join(sorted(ignored)))
    return out


def _require_nas_connection(step: str, config: dict, settings: dict, variable_key: str) -> None:
    """The steps that read or move files on the NAS need the NAS Connection named in the Variable (no default)."""
    if step in FILE_STEPS and str(settings.get("FILE_STORE") or "nas").lower() == "nas" and not config.get(NAS_CONN_KEY):
        raise ValueError(f"'{NAS_CONN_KEY}' is required in Airflow Variable '{variable_key}'")


def run_govt_rgltry_step(step: str, variable_key: str, overrides: dict = None, scope_index: int = None,
                        connection_id: str = None):
    """Run one framework step. Problems the step reports (exit code 1, e.g. a rejected file) fail the task without a
    retry; a step that could not run (exit code 2) raises RuntimeError, which Airflow retries."""
    step = step.strip().upper()
    given = trigger_values(step, overrides)
    config, settings = resolve_config(variable_key, given, scope_index)
    _require_nas_connection(step, config, settings, variable_key)
    _connect_environment(config, connection_id)

    params = {k: config.get(k) for k in SCOPE_KEYS if k != HANDOFF and config.get(k) not in (None, "")}
    if HANDOFF in given:
        params[HANDOFF] = given[HANDOFF] if isinstance(given[HANDOFF], str) else json.dumps(given[HANDOFF])
    timeout = int(_minutes(config, "execution_timeout_minutes", STEP_TIMEOUT.get(step, timedelta(hours=1))).total_seconds() // 60)
    try:
        ttl = int(settings.get("LOCK_TTL_MINUTES") or Settings.lock_ttl_minutes)
    except (TypeError, ValueError):
        ttl = None   # the step reports the bad setting
    table_locks = str(settings.get("LOCK_MODE") or Settings.lock_mode).strip().upper() == "TABLE"
    if table_locks and ttl is not None and ttl < timeout + 30:
        settings["LOCK_TTL_MINUTES"] = timeout + 30
        logger.info("LOCK_TTL_MINUTES raised from %s to %s (the task's time limit is %s minutes), so a run cannot "
                    "outlive its locks", ttl, timeout + 30, timeout)
    for name in QUIET_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)
    outcome, exit_code = run_step(step, as_of=config.get("as_of") or None, settings=settings,
                                  log_level=config.get("log_level") or "INFO", **params)
    return _step_result(step, outcome, exit_code,
                        _flag(config.get("fail_on_problems"), FAIL_ON_PROBLEMS.get(step, True)))


def _step_result(step: str, outcome: dict, exit_code: int, fail_on_problems: bool) -> dict:
    """Log the step report and turn its exit code into the task result: 2 (could not run) raises RuntimeError, which
    Airflow retries; 1 (problems reported) fails without a retry unless fail_on_problems is off; 0 returns."""
    text = json.dumps(outcome, indent=2, default=str)
    if exit_code == 2:
        logger.error("%s report:\n%s", step, text)
        error = RuntimeError(f"{step}: {outcome.get('result') or 'failed'} (exit code 2); the report is above")
        error.outcome = outcome
        raise error
    if exit_code == 1 and fail_on_problems:
        logger.error("%s report:\n%s", step, text)
        problem = AirflowFailException(f"{step}: {outcome.get('result') or 'completed with problems'} (exit code 1); "
                                       "the report is above")
        problem.outcome = outcome
        raise problem
    (logger.warning if exit_code else logger.info)("%s report:\n%s", step, text)
    return outcome


# run_framework: Run one framework step or command in-process (no Airflow imports); returns (outcome, exit code).

log = logging.getLogger(__name__)

def _plain(value: Any) -> Any:
    """A JSON-serialisable copy (dataclasses, dates and sets flattened) - safe to return as an XCom."""
    return json.loads(json.dumps(value, default=_json_default))


def run_step(step: str, *, as_of: Optional[str] = None, settings: Optional[Mapping[str, Any]] = None,
             log_level: str = "INFO", **params) -> tuple[Optional[dict], int]:
    """Run one module for a project; context values the module does not take are ignored."""
    try:
        logging.getLogger("govt_rgltry_framework").setLevel(str(log_level or "INFO").upper())
        spec = resolve_module(step)
        unknown = sorted(set(params) - set(SCOPE_KEYS))
        if unknown:
            raise FrameworkError(f"unknown run parameter(s): {', '.join(unknown)}")
        accepted = {k: v for k, v in params.items() if k in spec.params and v not in (None, "")}
        dropped = sorted(k for k, v in params.items() if k not in spec.params and v not in (None, ""))
        resolved = Settings.load(env=db.Env(), overrides={k: str(v) for k, v in (settings or {}).items()})
        log.info("%s starting | project %s | %s%s", spec.name, accepted.get("project", "all projects"),
                 ", ".join(f"{k}={v}" for k, v in accepted.items() if k != "project") or "no other parameters",
                 f" | not used by {spec.name}: {', '.join(dropped)}" if dropped else "")
        with App.from_settings(resolved, parse_as_of(as_of, resolved.business_tz)) as app:
            out = app.run_module(spec.name, accepted)
    except (FrameworkError, ValueError, LookupError) as e:
        log.error("%s: %s", type(e).__name__, e)
        return {"step": step, "result": "COULD NOT RUN", "problem": f"{type(e).__name__}: {e}"}, 2
    except Exception as e:  # noqa: BLE001 - any other failure still ends with the step report
        log.exception("%s failed", step)
        return {"step": step, "result": "COULD NOT RUN", "problem": db.error_text(e)}, 2
    return _plain(report(out)), out.exit_code


if __name__ == "__main__":
    import sys

    sys.exit(cli_main())


# dag_factory: Builds the Government Regulatory DAGs: one DAG per framework step, each with its own Airflow Variable.

STEP_TIMEOUT = {"BATCH_CREATION": timedelta(hours=1), "FILE_CHECK": timedelta(hours=1), "FILE_LOAD": timedelta(hours=2), "SOURCE_LOAD": timedelta(hours=2), "EXPORT_LOAD": timedelta(hours=2), "FILE_RULES": timedelta(hours=2),
                "OVERRIDE_DECISIONS": timedelta(minutes=30), "BATCH_CLOSE": timedelta(minutes=30),
                "NOTIFY": timedelta(minutes=30)}
SCOPE = ("project", "table_group", "table", "run_type", "source")
STEP_PARAMS = {
    "BATCH_CREATION": (*SCOPE, "period", "lookback_days", "lookback_weeks", "as_of"),
    "FILE_CHECK": (*SCOPE, "as_of"),
    "FILE_LOAD": (*SCOPE, "as_of"),
    "SOURCE_LOAD": (*SCOPE, "batch", "release", "hold", "as_of"),
    "EXPORT_LOAD": (*SCOPE, "batch", "release", "hold", "as_of"),
    "FILE_RULES": (*SCOPE, "batch", "as_of"),
    "OVERRIDE_DECISIONS": (*SCOPE, "as_of"),
    "BATCH_CLOSE": (*SCOPE, "hold", "release", "as_of"),
    "NOTIFY": (*SCOPE, "as_of"),
}
PASSED_ON = (*SCOPE, "as_of")
# steps whose triggered DAGs still start when the task fails, if the count under this key of its report is above 0
TRIGGER_ON_PARTIAL = {"FILE_CHECK": "passed"}
# steps whose triggered DAGs start only when they hand batches on (their batch IDs and run types go in the trigger)
HANDOFF_FROM = ("EXPORT_LOAD",)
HANDOFF_TO = ("FILE_RULES",)
DEFAULT_RETRIES = 1
_TEXT = ["null", "string"]


def _failure_alert_ticket(assignment_group: str):
    def failure_alert_ticket(context):
        if not assignment_group:
            logger.warning("no snow_assignment_group in the Airflow Variable; no ServiceNow incident for %s",
                           context.get("task_instance"))
            return
        try:
            from snow import snow_integrations
        except ImportError:
            logger.warning("snow integration is not installed; no ServiceNow incident for %s",
                           context.get("task_instance"))
            return
        snow_integrations.create_incident(context, assignment_group)
    return failure_alert_ticket


def _schedule(dag_config: dict, tz: str):
    """The DAG's schedule: its schedule_interval, or with timed runs every time of the entries (and its own)."""
    if not timed_runs(dag_config):
        return dag_config.get("schedule_interval")
    crons = [c for c in [dag_config.get("schedule_interval"), *(r.get("schedule_interval") for r in dag_config["runs"])] if c]
    return MultipleCronTriggerTimetable(*dict.fromkeys(crons), timezone=tz)


def _dag(dag_id: str, dag_config: dict, description: str, params: dict, tag: str) -> DAG:
    tz = dag_config.get("schedule_timezone") or DEFAULT_TIMEZONE
    try:
        start_date = pendulum.datetime(2026, 1, 1, tz=tz)
    except Exception:  # noqa: BLE001
        tz = DEFAULT_TIMEZONE
        start_date = pendulum.datetime(2026, 1, 1, tz=tz)
    default_args = {
        "owner": dag_config.get("owner") or "oss",
        "depends_on_past": False,
        "start_date": start_date,
        "retries": _retries(dag_config),
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": _failure_alert_ticket(dag_config.get("snow_assignment_group")),
    }
    return DAG(dag_id=dag_id, description=description, default_args=default_args,
               schedule=_schedule(dag_config, tz), catchup=False, max_active_runs=1,
               dagrun_timeout=_minutes(dag_config, "dagrun_timeout_minutes", timedelta(hours=8)), params=params,
               user_defined_macros={"conf_value": conf_value, "handoff_value": handoff_value}, tags=[*_names(dag_config.get("tags")), tag])


def exported_batches(outcomes: list) -> list:
    """[{batch, run_type}] of the batches a step exported: at least one source EXPORTED and none FAILED."""
    seen: dict = {}
    for outcome in outcomes:
        for item in (outcome or {}).get("batches") or []:
            entry = seen.setdefault(item.get("batch"), {"run_type": item.get("run_type"), "statuses": set()})
            entry["statuses"].add(item.get("status"))
            entry["run_type"] = entry["run_type"] or item.get("run_type")
    return [{"batch": b, "run_type": e["run_type"]} for b, e in seen.items()
            if b and "EXPORTED" in e["statuses"] and "FAILED" not in e["statuses"]]


def handoff_value(ti, task_ids: list) -> str:
    """The batches the step's tasks handed on (XCom key handoff), as JSON for the triggered DAG."""
    found = []
    for task_id in task_ids:
        for item in ti.xcom_pull(task_ids=task_id, key=HANDOFF) or []:
            if item not in found:
                found.append(item)
    return json.dumps(found)


def _overrides(context, names) -> dict:
    """What the trigger gave (its configuration, else the form's parameters); empty values are left out."""
    conf = _keys(context["dag_run"].conf) if context.get("dag_run") else {}
    for name in names:
        if name not in conf and context["params"].get(name) not in (None, "", []):
            conf[name] = context["params"][name]
    return {k: v for k, v in conf.items() if v not in (None, "", [])}


def _add_emails(dag: DAG, dag_config: dict, upstream: list) -> None:
    email_recipient = dag_config.get("email_recipient")
    if not email_recipient:
        return
    load_env = dag_config.get("load_env") or ""
    success_email = EmailOperator(
        task_id="success_email", dag=dag, to=email_recipient, trigger_rule="none_failed_min_one_success",
        subject=f"Airflow EDEG-Compliance {load_env} Success: {dag.dag_id} DAG",
        html_content=f"DAG {dag.dag_id} run {{{{ run_id }}}} completed successfully")
    fail_email = EmailOperator(
        task_id="fail_email", dag=dag, to=email_recipient, trigger_rule="one_failed",
        subject=f"Airflow EDEG-Compliance {load_env} Failure: {dag.dag_id} DAG",
        html_content=f"DAG {dag.dag_id} run {{{{ run_id }}}} failed")
    upstream >> success_email
    upstream >> fail_email


def _task_id(step: str, scope: dict, index: int, scopes: list) -> str:
    """step_<project>_<table>_<run type> of a runs entry; entries that would share it also get their number."""
    if len(scopes) == 1:
        return step.lower()

    def base(s: dict, i: int) -> str:
        name = "_".join("_".join(map(str, s[k])) if isinstance(s[k], (list, tuple)) else str(s[k])
                        for k in ("project", "table_group", "table", "run_type", "source") if s.get(k)) or str(i + 1)
        return f"{step.lower()}_{''.join(c if c.isalnum() else '_' for c in name).lower()}"
    names = [base(s, i) for i, s in enumerate(scopes)]
    return names[index] if names.count(names[index]) == 1 else f"{names[index]}_{index + 1}"


def _names(value) -> list:
    """A list setting of the Variable (trigger_dags, tags) given as a list or as one comma-separated string."""
    if isinstance(value, str):
        return [v.strip() for v in value.split(",") if v.strip()]
    return list(value or [])


def _retries(dag_config: dict) -> int:
    """How often a failed task is tried again (Variable key `retries`, default 1; 0 = never)."""
    value = dag_config.get("retries")
    try:
        return max(0, int(value)) if value not in (None, "") else DEFAULT_RETRIES
    except (TypeError, ValueError):
        logger.warning("retries must be a whole number; using %s", DEFAULT_RETRIES)
        return DEFAULT_RETRIES


def _minutes(dag_config: dict, key: str, default: timedelta) -> timedelta:
    """A time limit from the Variable in minutes (`execution_timeout_minutes`, `dagrun_timeout_minutes`), else the default."""
    try:
        value = int(dag_config.get(key) or 0)
    except (TypeError, ValueError):
        logger.warning("%s must be a whole number of minutes; using %s", key, default)
        return default
    return timedelta(minutes=value) if value > 0 else default


def build_step_dag(dag_id: str, step: str, variable_key: str) -> DAG:
    """The DAG of one framework step; everything about it comes from its own Variable."""
    step = step.strip().upper()
    if step not in STEPS:
        raise ValueError(f"unknown step {step!r}; valid: {', '.join(STEPS)}")
    dag_config = load_dag_config(variable_key)
    timed = timed_runs(dag_config)
    names = (*STEP_PARAMS[step], "run") if timed else STEP_PARAMS[step]
    params = {name: Param(None, type=_TEXT) for name in names}
    dag = _dag(dag_id, dag_config, f"Government Regulatory batch framework - {step}", params, step.title())

    hands_on = step in HANDOFF_FROM
    partial = "exported" if hands_on else TRIGGER_ON_PARTIAL.get(step)

    def _passed(context, outcomes: list, ok: bool) -> None:
        if hands_on:
            batches = exported_batches(outcomes)
            context["ti"].xcom_push(key=HANDOFF, value=batches)
            context["ti"].xcom_push(key="partial", value={"ok": ok, "count": len(batches)})
        elif partial:
            context["ti"].xcom_push(key="partial", value={"ok": ok, "count": sum(int((o or {}).get(partial) or 0)
                                                                                 for o in outcomes)})

    def run_step(scope_index: int, **context):
        overrides = _overrides(context, names)
        if scope_index is not None:
            runs = step_scopes(_load_variable(variable_key))
            try:
                matching_runs(runs, overrides)
            except ValueError as e:
                _passed(context, [], False)
                raise AirflowFailException(f"{step}: {e}") from None
            overrides, why = entry_scope(runs[scope_index], overrides)
            if overrides is None:
                _passed(context, [], True)
                raise AirflowSkipException(f"{step}: runs entry {scope_index + 1} is skipped: {why}")
        try:
            outcome = run_govt_rgltry_step(step, variable_key, overrides=overrides, scope_index=scope_index)
        except AirflowFailException as e:
            _passed(context, [getattr(e, "outcome", None)], False)
            raise
        _passed(context, [outcome], True)
        return outcome

    def run_timed(**context):
        """A timed DAG run: the step once for each entry it works with (see chosen_runs)."""
        overrides = {k: v for k, v in _overrides(context, names).items() if k != "run"}
        outcomes, failed, reported = [], [], []
        variable = _load_variable(variable_key)
        try:
            chosen = chosen_runs(variable, context["dag_run"], overrides)
        except ValueError as e:
            _passed(context, [], False)
            raise AirflowFailException(f"{step}: {e}") from None
        for index in chosen:
            entry = "the Variable's own scope" if index is None else f"runs entry {index + 1}"
            given, why = (overrides, "") if index is None else entry_scope(step_scopes(variable)[index], overrides)
            if given is None:
                logger.error("%s with %s not run: %s", step, entry, why)
                failed.append((f"{entry} does not match the trigger: {why}", True))
                continue
            logger.info("%s with %s", step, entry)
            try:
                outcomes.append(run_govt_rgltry_step(step, variable_key, overrides=given, scope_index=index))
            except Exception as e:  # noqa: BLE001
                logger.error("%s with %s failed: %s", step, entry, e)
                failed.append((f"{entry}: {e}", isinstance(e, AirflowFailException)))
                reported.append(getattr(e, "outcome", None))
        _passed(context, outcomes + reported, not failed)
        if failed:
            text = f"{step}: {len(failed)} of {len(failed) + len(outcomes)} run(s) failed: {'; '.join(t for t, _ in failed)}"
            # retried only when a run could not run; problems the step reported fail without a retry
            raise AirflowFailException(text) if all(problem for _, problem in failed) else RuntimeError(text)
        return outcomes

    try:
        scopes = step_scopes(dag_config)
    except ValueError as e:
        logger.warning("%s: %s", dag_id, e)
        scopes = [{}]
    timeout = _minutes(dag_config, "execution_timeout_minutes", STEP_TIMEOUT[step])
    pool = {"pool": dag_config["pool"]} if dag_config.get("pool") else {}
    if timed:
        tasks = [PythonOperator(task_id=step.lower(), dag=dag, python_callable=run_timed, execution_timeout=timeout,
                                show_return_value_in_logs=False, **pool)]
    else:
        tasks = [PythonOperator(task_id=_task_id(step, scope, i, scopes), dag=dag, python_callable=run_step,
                                op_kwargs={"scope_index": i if dag_config.get("runs") else None},
                                execution_timeout=timeout, show_return_value_in_logs=False, **pool)
                 for i, scope in enumerate(scopes)]
    given = "{{ conf_value(dag_run, params, '%s') }}"
    wait = {"wait_for_completion": True, "deferrable": True, "poke_interval": 60, "allowed_states": ["success"],
            "failed_states": ["failed"]} if _flag(dag_config.get("wait_for_triggered"), False) else {}

    def _found(context) -> list:
        return [context["ti"].xcom_pull(task_ids=t.task_id, key="partial") or {"ok": False, "count": 0} for t in tasks]

    def check_partial(**context):
        """After a failed task: start the triggered DAGs only when the step still passed something (e.g. a file).
        A step that hands batches on starts them only when it has batches to hand on, also after a success."""
        found = _found(context)
        if all(f["ok"] for f in found) and not hands_on:
            return
        count = sum(f["count"] for f in found)
        if not count:
            raise AirflowSkipException(f"{step} {'handed on no batch' if hands_on else 'failed and no ' + partial + ' result'}; "
                                       "the triggered DAGs do not start")
        if all(f["ok"] for f in found):
            logger.info("%s handed on %s batch(es): the triggered DAGs start", step, count)
            return
        logger.warning("%s failed, but %s result(s) are %s: the triggered DAGs start", step, count, partial)

    def step_result(**context):
        """Keeps the DAG run failed when the step failed, even though its triggered DAGs started."""
        if not all(f["ok"] for f in _found(context)):
            raise AirflowFailException(f"{step} failed; see its task log (the ticket and email are already sent)")

    conf = {k: given % k for k in PASSED_ON}
    if hands_on:
        conf[HANDOFF] = "{{ handoff_value(ti, %s) }}" % json.dumps([t.task_id for t in tasks])
    gated = bool(partial and _names(dag_config.get("trigger_dags")))
    # a runs entry outside a trigger's scope is skipped; the triggered DAGs still start after the other entries
    triggers = [TriggerDagRunOperator(task_id=f"trigger_{str(target).lower()}", dag=dag, trigger_dag_id=str(target),
                                      trigger_rule="all_success" if gated else "none_failed_min_one_success", conf=conf,
                                      **wait)
                for target in _names(dag_config.get("trigger_dags"))]
    gate = []
    if gated:
        gate = [PythonOperator(task_id=f"check_{partial}", dag=dag, python_callable=check_partial, trigger_rule="all_done")]
        tasks >> gate[0]
    for trigger in triggers:
        (gate or tasks) >> trigger
    if gate:
        [*tasks, *triggers] >> PythonOperator(task_id=f"{step.lower()}_result", dag=dag, python_callable=step_result,
                                              trigger_rule="all_done", retries=0, on_failure_callback=None)
    _add_emails(dag, dag_config, [*tasks, *gate, *triggers])
    return dag


# file_move_dag: The standalone FILE_MOVE DAG: copies / moves files between folders (filemove.py); no database.

FILE_MOVE = "FILE_MOVE"
FILE_MOVE_TIMEOUT = timedelta(hours=1)
FILE_MOVE_PARAMS = ("job",)


def run_file_move_step(variable_key: str, overrides: dict = None) -> dict:
    """Run FILE_MOVE with its Variable (`job` from the trigger runs only the named jobs). Exit code 1 (a file could not
    be copied or moved) fails the task without a retry; exit code 2 (could not run) raises RuntimeError (retried)."""
    from govt_rgltry_framework.filemove import run_file_move

    config = _load_variable(variable_key)
    if not config.get("load_env"):
        raise ValueError(f"'load_env' is required in Airflow Variable '{variable_key}'")
    given = {k: v for k, v in _keys(overrides).items() if v not in (None, "", [])}
    ignored = sorted(k for k in given if k not in (*FILE_MOVE_PARAMS, "log_level", "fail_on_problems"))
    if ignored:
        logger.warning("%s: not taken from the trigger (set them in the Variable): %s", FILE_MOVE, ", ".join(ignored))
    config.update({k: v for k, v in given.items() if k not in ignored})
    settings = {str(k).upper(): v for k, v in (config.get("settings") or {}).items()}
    settings["ENVIRONMENT"] = config["load_env"]
    _require_nas_connection(FILE_MOVE, config, settings, variable_key)
    if config.get(NAS_CONN_KEY):
        _load_nas_connection(config[NAS_CONN_KEY])
    for name in QUIET_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)
    outcome, exit_code = run_file_move(config.get("jobs"), settings, only=config.get("job"),
                                       log_level=config.get("log_level") or "INFO")
    return _step_result(FILE_MOVE, outcome, exit_code, _flag(config.get("fail_on_problems"), True))


def build_file_move_dag(dag_id: str, variable_key: str) -> DAG:
    """The FILE_MOVE DAG: one task running the Variable's jobs; its trigger_dags start only when it moved or copied
    at least one file (also when some other file failed, and then the DAG run still fails)."""
    dag_config = load_dag_config(variable_key)
    params = {name: Param(None, type=_TEXT) for name in FILE_MOVE_PARAMS}
    dag = _dag(dag_id, dag_config, f"Government Regulatory batch framework - {FILE_MOVE}", params, "File_Move")

    def move(**context):
        try:
            outcome = run_file_move_step(variable_key, _overrides(context, FILE_MOVE_PARAMS))
        except Exception as e:
            context["ti"].xcom_push(key="handled", value={"ok": False, "count": int((getattr(e, "outcome", None) or {}).get("handled") or 0)})
            raise
        context["ti"].xcom_push(key="handled", value={"ok": True, "count": int(outcome.get("handled") or 0)})
        return outcome

    pool = {"pool": dag_config["pool"]} if dag_config.get("pool") else {}
    task = PythonOperator(task_id="file_move", dag=dag, python_callable=move, show_return_value_in_logs=False,
                          execution_timeout=_minutes(dag_config, "execution_timeout_minutes", FILE_MOVE_TIMEOUT), **pool)
    wait = {"wait_for_completion": True, "deferrable": True, "poke_interval": 60, "allowed_states": ["success"],
            "failed_states": ["failed"]} if _flag(dag_config.get("wait_for_triggered"), False) else {}
    triggers = [TriggerDagRunOperator(task_id=f"trigger_{str(target).lower()}", dag=dag, trigger_dag_id=str(target),
                                      trigger_rule="all_success", **wait)
                for target in _names(dag_config.get("trigger_dags"))]
    tail = [task]
    if triggers:
        def check_handled(**context):
            found = context["ti"].xcom_pull(task_ids="file_move", key="handled") or {"ok": False, "count": 0}
            if not found["count"]:
                raise AirflowSkipException(f"{FILE_MOVE} moved or copied no file; the triggered DAGs do not start")
            if not found["ok"]:
                logger.warning("%s failed, but %s file(s) were moved or copied: the triggered DAGs start",
                               FILE_MOVE, found["count"])

        def move_result(**context):
            found = context["ti"].xcom_pull(task_ids="file_move", key="handled") or {"ok": False}
            if not found["ok"]:
                raise AirflowFailException(f"{FILE_MOVE} failed; see its task log (the ticket and email are already sent)")

        gate = PythonOperator(task_id="check_files_handled", dag=dag, python_callable=check_handled, trigger_rule="all_done")
        task >> gate
        for trigger in triggers:
            gate >> trigger
        [task, *triggers] >> PythonOperator(task_id="file_move_result", dag=dag, python_callable=move_result,
                                            trigger_rule="all_done", retries=0, on_failure_callback=None)
        tail = [task, gate, *triggers]
    _add_emails(dag, dag_config, tail)
    return dag
