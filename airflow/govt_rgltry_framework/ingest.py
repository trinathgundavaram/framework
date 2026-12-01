"""FILE_LOAD and SOURCE_LOAD: a file or a source query into a batch."""
from __future__ import annotations

import logging
import os
import re
import tempfile
import time
import uuid
from dataclasses import dataclass, field
from datetime import date, timedelta
from enum import Enum
from functools import partial
from typing import Optional

from govt_rgltry_framework import config as cfgmod, db
from govt_rgltry_framework.adapters import (FileInfo, FileStore, basename, dirname, distinct_locations, location_key, parse_uri,
    same_location, sha256_file)
from govt_rgltry_framework.audit import EventLogger
from govt_rgltry_framework.batches import Releases, REOPENED_AWAITING_DATA, get_batch, has_data, current_load
from govt_rgltry_framework.common import (DATA_NOT_PROVIDED, REQUEST_COMPLETE, SOURCE_DATA_READY, SOURCE_DATA_READY_NO_DATA, Clock,
                     FileRejected, RowCountMismatch, check_transition, code, earliest_close_date)
from govt_rgltry_framework.config import FileConfig, MatchError, MatchResult, QueryConfig, Scope, TemplateMatcher, check_options
from govt_rgltry_framework.db import Connection, Settings, source_connection
from govt_rgltry_framework.filecheck import check_content, error_rows, file_columns
from govt_rgltry_framework.load import (ColumnMapping, LoadContext, PLACEHOLDER, QUERY_PREFIX, SequenceBusy, build_layout, check_core_types, column_mapping,
    columns, file_details,
    file_layout, raw_line, sanitize_db_error, sql_body, stage, stage_query, stage_rows, swap, write_error_log,
    write_reports)


# ingest: File ingest pipeline on Teradata (design §7 P5, §8, §9.4).

log = logging.getLogger(__name__)

TERMINAL_LOAD_STATS = {"REJECTED", "FILE_LOADED", "RELOADED"}
UNFINISHED_LOAD_STATS = ("RECEIVED", "STAGING", "STAGED")
STALE_LOCK = timedelta(minutes=30)
DEFER_WAIT_SECONDS = 30


class Action(str, Enum):
    LOAD = "LOAD"
    LOAD_REPLACE = "LOAD_REPLACE"
    LOAD_LATE = "LOAD_LATE"
    LOAD_CORRECTION = "LOAD_CORRECTION"
    REJECT_CLOSED = "REJECT_CLOSED"


@dataclass(frozen=True)
class ResolutionInput:
    batch_closed: bool
    has_data: bool
    override_ty: Optional[str] = None


@dataclass(frozen=True)
class ResolutionDecision:
    action: Action
    rule: str


def decide(inp: ResolutionInput) -> ResolutionDecision:
    if not inp.batch_closed:
        return ResolutionDecision(Action.LOAD_REPLACE, "O-2") if inp.has_data \
            else ResolutionDecision(Action.LOAD, "O-1")
    if inp.has_data and inp.override_ty == "CORRECTION":
        return ResolutionDecision(Action.LOAD_CORRECTION, "C-2")
    if not inp.has_data and inp.override_ty == "LATE_ARRIVAL":
        return ResolutionDecision(Action.LOAD_LATE, "C-1")
    return ResolutionDecision(Action.REJECT_CLOSED, "C-3")


def required_override_ty(has_data: bool) -> str:
    return "CORRECTION" if has_data else "LATE_ARRIVAL"


@dataclass
class IngestOutcome:
    load_id: Optional[int]
    result: str
    rule: Optional[str] = None
    event_ty: Optional[str] = None
    req_id: Optional[int] = None
    ovrd_id: Optional[int] = None
    message: Optional[str] = None


LOADED_RESULTS = ("LOADED", "LATE_LOADED", "CORRECTION_LOADED")
REJECTED_RESULTS = ("REJECTED_CLOSED",)


@dataclass
class PathIngestSummary:
    """Result of one process_path() sweep."""
    scanned: int = 0
    loaded: int = 0
    rejected: int = 0
    rejected_closed: int = 0
    other: int = 0
    skipped: int = 0
    locations: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    reports: list[str] = field(default_factory=list)
    files: list[dict] = field(default_factory=list)
    outcomes: list[IngestOutcome] = field(default_factory=list)
    held: list[dict] = field(default_factory=list)
    released: list[str] = field(default_factory=list)
    skipped_files: list[dict] = field(default_factory=list)

    def skip(self, name: str, reason: str) -> None:
        self.skipped += 1
        self.skipped_files.append({"file": name, "reason": reason})
        log.info("FILE_LOAD | %s | skipped: %s", name, reason)

    def tally(self, outcome: IngestOutcome, name: Optional[str] = None) -> None:
        self.outcomes.append(outcome)
        if outcome.result in LOADED_RESULTS:
            self.loaded += 1
        elif outcome.result == "REJECTED":
            self.rejected += 1
        elif outcome.result in REJECTED_RESULTS:
            self.rejected_closed += 1
        else:
            self.other += 1
            if name and outcome.message:
                self.skipped_files.append({k: v for k, v in (("file", name), ("load_id", outcome.load_id),
                                                             ("result", outcome.result), ("reason", outcome.message))
                                           if v is not None})
                log.info("FILE_LOAD | %s | %s: %s", name, outcome.result, outcome.message)


def _where(found: list) -> str:
    return ", ".join(f"{m.cfg.project_cd}/{m.cfg.table_nm}/{m.cfg.src_id}" for m in found)


def _as_date(value):
    return value.date() if hasattr(value, "hour") else value


class IngestPipeline:
    def __init__(self, conn: Connection, clock: Clock, settings: Settings, store: FileStore):
        self.conn = conn
        self.clock = clock
        self.settings = settings
        self.store = store
        self.logger = EventLogger(conn, clock)
        self._sweep_config: Optional[TemplateMatcher] = None
        self._handled: list[int] = []
        self._scope_project: Optional[str] = None
        self._load: tuple = ()

    def process_file(self, share: str, path: str, *, listed: bool = False) -> IngestOutcome:
        """Process one file; `listed` = it came from a folder listing, so another run may have moved it since."""
        obj = db.file_key(share, path)
        if not db.try_lock(self.conn, obj):
            return IngestOutcome(None, "IN_PROGRESS", message="another process is loading this file")
        try:
            if listed and not self.store.exists(share, path):
                return IngestOutcome(None, "GONE", message="already moved by another run")
            return self._process_registered(share, path)
        finally:
            db.unlock(self.conn, obj)

    def _process_registered(self, share: str, path: str) -> IngestOutcome:
        info = self.store.head(share, path)
        done = self._unmoved(info)
        if done is not None:
            self._archive(info, done["load_id"], rejected=done["load_stat"] not in ("FILE_LOADED", "RELOADED"))
            return IngestOutcome(done["load_id"], "MOVE_RETRIED",
                                 message="already processed; only the move to Archive / Error was tried again")
        load_id = self._register(info)
        self._handled.append(load_id)
        try:
            return self._process(load_id, info)
        except Exception as e:
            self._mark_technical_failure(load_id, e)
            raise

    def process_path(self, share: Optional[str] = None, folder: Optional[str] = None,
                     scope: Optional[Scope] = None) -> PathIngestSummary:
        """Process every file of one folder, or of the folders of a scope (a project, a table group or table, a run
        type), or of every configured folder."""
        scope = scope or Scope()
        project_cd = scope.project_cd
        if bool(share) != bool(folder):
            raise ValueError("share and folder must be given together, or both omitted")
        if (project_cd or scope.narrowed) and share:
            raise ValueError("a scoped sweep covers the scope's configured locations; omit share and folder")
        own = None
        if project_cd or scope.narrowed:
            locations, shared, own = self._scope_locations(scope)
        else:
            locations = [(share, folder if not folder or folder.endswith("/") else folder + "/")] if share \
                else self._configured_locations()
            shared = set()
        summary = PathIngestSummary(locations=[f"{b}/{p}" for b, p in locations])
        if (project_cd or scope.narrowed) and not locations:
            summary.errors.append(f"{scope.label()}: no active file config")
        self._sweep_config = self._load_config(project_cd)
        self._scope_project = project_cd
        try:
            self._sweep(locations, summary, shared, own, scope, self._others(project_cd))
        finally:
            summary.reports, summary.files = self.control_report()
            self._sweep_config = self._scope_project = None
        return summary

    def control_report(self) -> tuple[list[str], list[dict]]:
        """(control reports written, details of each file) for the files handled since the last call."""
        handled, self._handled = self._handled, []
        try:
            details = file_details(self.conn, handled, self._sweep_config or self._load_config(),
                                   self.settings.business_tz)
        except Exception as e:  # noqa: BLE001
            log.warning("could not read what happened to the files: %s", db.error_text(e))
            return [], []
        return write_reports(self.store, self.settings, self.clock, details), details

    def _scope_locations(self, scope: Scope) -> tuple[list[tuple[str, str]], set, TemplateMatcher]:
        """(the scope's inbound locations, the ones file configs outside the scope also use, the scope's templates)."""
        cfgs = cfgmod.active_file_configs(self.conn, self.settings)
        mine = [c for c in cfgs if scope.covers(c.project_cd, c.table_nm, src_id=c.src_id)]
        locations = distinct_locations(parse_uri(c.src_file_path) for c in mine)
        shared = {location_key(parse_uri(c.src_file_path)) for c in cfgs if c not in mine} & {location_key(l) for l in locations}
        return locations, shared, TemplateMatcher(mine)

    @staticmethod
    def not_ours(name: str, location: tuple, shared: set, own: Optional[TemplateMatcher], scope: Scope) -> str:
        """Why a listed file is not the scope's, "" when it is: in a folder shared with other file configs it must fit
        one of the scope's templates; with a run type, its name must carry that run type. Other files stay in place."""
        if own is None:
            return ""
        if location_key(location) in shared and not own.candidates(name):
            return (f"the folder is also the inbound folder of other file configs and the name fits no file name "
                    f"template of {scope.label()}")
        if scope.run_ty:
            try:
                run_ty = code(own.match(name).run_ty)
            except MatchError:
                return f"the name fits no file name template of {scope.label()}, so its run type is not known"
            if run_ty != scope.run_ty:
                return f"its run type {run_ty} is not this run's run type {scope.run_ty}"
        return ""

    def _sweep(self, locations: list[tuple[str, str]], summary: PathIngestSummary, shared: set,
               own: Optional[TemplateMatcher], scope: Scope, others: Optional[TemplateMatcher]) -> None:
        for loc_share, loc_folder in locations:
            try:
                files = self.store.list_files(loc_share, loc_folder)
            except Exception as e:  # noqa: BLE001
                log.warning("could not list %s/%s: %s", loc_share, loc_folder, e)
                summary.errors.append(f"{loc_share}/{loc_folder}: {db.error_text(e)}")
                continue
            log.info("FILE_LOAD | %s | %s file(s) found%s", self.store.uri(loc_share, loc_folder), len(files),
                     ": " + ", ".join(basename(i.path) for i in files[:50]) + (" ..." if len(files) > 50 else "") if files else "")
            for info in files:
                summary.scanned += 1
                why = self.not_ours(basename(info.path), (loc_share, loc_folder), shared, own, scope)
                if why:
                    summary.skip(basename(info.path), why)
                    continue
                left = self.elsewhere(basename(info.path), (info.share, dirname(info.path)), self._sweep_config, others)
                if left:
                    summary.skip(basename(info.path), f"left in place: {left}")
                    continue
                try:
                    out = self.process_file(loc_share, info.path, listed=True)
                except Exception as e:  # noqa: BLE001
                    log.error("FILE_LOAD | %s | failed: %s", basename(info.path), db.error_text(e))
                    summary.errors.append(f"{loc_share}/{info.path}: {db.error_text(e)}")
                    continue
                if out.result == "GONE":
                    summary.skip(basename(info.path), f"{out.message} (no longer in the folder when its turn came)")
                    continue
                summary.tally(out, basename(info.path))

    def _load_config(self, project_cd: Optional[str] = None) -> TemplateMatcher:
        """The compiled filename templates of the project's active file configs, or of every project's."""
        return TemplateMatcher([c for c in cfgmod.active_file_configs(self.conn, self.settings)
                                if not project_cd or c.project_cd == project_cd])

    def _others(self, project_cd: Optional[str]) -> Optional[TemplateMatcher]:
        """The templates of the other projects' active file configs (None in a run of every project)."""
        return TemplateMatcher([c for c in cfgmod.active_file_configs(self.conn, self.settings)
                                if c.project_cd != project_cd]) if project_cd else None

    def _in_xwalk(self, m: MatchResult) -> bool:
        """Whether the config's crosswalk has the file's run type, effective on the file's report start date."""
        return any(x.effective_start_dt <= m.rpt_start and (x.effective_end_dt is None or m.rpt_start <= x.effective_end_dt)
                   for x in cfgmod.xwalk_rows(self.conn, project_cd=m.cfg.project_cd, table_nm=m.cfg.table_nm,
                                              src_id=m.cfg.src_id, run_ty=code(m.run_ty)))

    def _has_batch(self, m: MatchResult) -> bool:
        """Whether the config's project has a batch (open or closed) for the file's run type and report dates."""
        return self._select_batch(m.cfg, code(m.run_ty), m.rpt_start, m.rpt_end) != (None, None)

    def choose(self, found: list[MatchResult], location: Optional[tuple] = None) -> tuple[list[MatchResult], str]:
        """A name that fits several templates: the configs whose inbound folder is the file's (`location`), of those
        the ones whose crosswalk has the file's run type, and when that still leaves several, the one with a batch for
        the file's report dates."""
        if location:
            here = [r for r in found if same_location(parse_uri(r.cfg.src_file_path), location)]
            if len(here) == 1:
                return here, f"only {_where(here)} has {location[0]}/{location[1]} as its inbound folder"
            found = here or found
        if not found:
            return [], ""
        m = found[0]
        typed = [r for r in found if self._in_xwalk(r)]
        why = f"run type {code(m.run_ty)} is in the crosswalk of {_where(typed) or 'none of them'}"
        if len(typed) < 2:
            return typed, why
        dated = [r for r in typed if self._has_batch(r)]
        if len(dated) == 1:
            return dated, why
        return typed, f"{why}; a batch for {m.rpt_start}..{m.rpt_end} exists in {_where(dated) or 'none of them'}"

    def elsewhere(self, name: str, location: tuple, mine: Optional[TemplateMatcher],
                  others: Optional[TemplateMatcher]) -> Optional[str]:
        """In a project's run: why a file is left in place for another project whose config has the same inbound folder
        and fits the name: this project's crosswalk lacks the file's run type and the other's has it, or this project
        has no batch for the file's report dates and the other has one. None = this project handles the file (a file
        no project can take is rejected as before)."""
        if mine is None or others is None:
            return None
        theirs = [r for r in others.readings(name) if same_location(parse_uri(r.cfg.src_file_path), location)]
        if not theirs:
            return None
        try:
            m = mine.match(name, lambda found: self.choose(found, location))
        except MatchError:
            return None
        typed = [r for r in theirs if self._in_xwalk(r)]
        if not self._in_xwalk(m):
            why, takers = f"run type {code(m.run_ty)} is not in the crosswalk of {_where([m])}", typed
        elif not self._has_batch(m):
            why = f"{_where([m])} has no {code(m.run_ty)} batch for {m.rpt_start}..{m.rpt_end}"
            takers = [r for r in typed if self._has_batch(r)]
        else:
            return None
        return f"{why}; left for {_where(takers)}" if takers else None

    def _configured_locations(self) -> list[tuple[str, str]]:
        """The distinct (share, folder) inbound locations of every active file config."""
        return distinct_locations(parse_uri(c.src_file_path) for c in cfgmod.active_file_configs(self.conn, self.settings))

    def health(self, project_cd: Optional[str] = None) -> dict[str, list[dict]]:
        """Loads stuck mid-pipeline, and current reject counts by reason (design §15.3); of one project's file configs
        when given."""
        q = partial(db.fetch_all, self.conn)
        stale_before = self.clock.now() - timedelta(minutes=self.settings.heartbeat_stale_minutes)
        own, mine = ("", ()) if not project_cd else (
            " AND Cfg_ID IN (SELECT Cfg_ID FROM GOVT_RGLTRY_SourceFileConfig WHERE UPPER(TRIM(Project_Cd)) = %s)", (code(project_cd),))
        return {
            "stale_loads": q(
                f"""SELECT Load_ID, File_Path, Load_Stat, LastUpdt_Dtts FROM GOVT_RGLTRY_FileLoad
                    WHERE Load_Stat IN ('RECEIVED','STAGING','STAGED','RULES_RUNNING','PROCESS_FAILURE')
                      AND LastUpdt_Dtts < %s{own} ORDER BY Load_ID""", stale_before, *mine),
            "rejected_by_reason": q(f"""SELECT Reject_Rsn_Cd, count(*) AS n FROM GOVT_RGLTRY_FileLoad
                                          WHERE Load_Stat='REJECTED'{own} GROUP BY Reject_Rsn_Cd ORDER BY n DESC""", *mine),
        }

    def _unmoved(self, info: FileInfo) -> Optional[dict]:
        """The finished load of this very file (same name, size and time) whose move out of the inbound folder failed."""
        marks, terminal = db.in_list(sorted(TERMINAL_LOAD_STATS))
        return self.conn.execute(
            f"""SELECT f.Load_ID, f.Load_Stat FROM GOVT_RGLTRY_FileLoad f
                 WHERE f.File_Share=%s AND f.File_Path=%s AND f.File_Version=%s AND f.Load_Stat IN ({marks})
                   AND EXISTS (SELECT 1 FROM GOVT_RGLTRY_ExceptionsAudit a
                                WHERE a.Load_ID = f.Load_ID AND a.Event_Ty = 'FILE_MOVE_FAILED')
                 ORDER BY f.Load_ID DESC""", [info.share, info.path, info.version, *terminal]).fetchone()

    def _register(self, info: FileInfo) -> int:
        """A new load row for this pickup of the file (the caller holds the file lock).

        Every pickup is a new delivery, whatever happened to the file before. A load of the same file left unfinished
        (a run that stopped) is closed as PROCESS_FAILURE.
        """
        now = self.clock.now()
        key = db.file_hash(info.share, info.path, f"{info.version}#{uuid.uuid4().hex}")
        marks, unfinished = db.in_list(UNFINISHED_LOAD_STATS)
        with self.conn.transaction():
            self.conn.execute(
                f"""UPDATE GOVT_RGLTRY_FileLoad SET Load_Stat='PROCESS_FAILURE', Error_Txt=%s, LastUpdt_Dtts=%s, LastUpdt_ID=USER
                     WHERE File_Share=%s AND File_Path=%s AND Load_Stat IN ({marks})""",
                ["not finished; the file was picked up again", now, info.share, info.path, *unfinished])
            self.conn.execute("""UPDATE GOVT_RGLTRY_FileLoad SET Load_Stat='RELOADED', LastUpdt_Dtts=%s, LastUpdt_ID=USER
                                  WHERE File_Share=%s AND File_Path=%s AND Load_Stat='LOAD_INCOMPLETE'""",
                              (now, info.share, info.path))
            self.conn.execute(
                """INSERT INTO GOVT_RGLTRY_FileLoad (File_Hash, File_Share, File_Path, File_Version,
                                                  File_Size_Byte, Load_Stat, Rules_Stat, Load_Dtts, LastUpdt_Dtts)
                   VALUES (%s,%s,%s,%s,%s,'RECEIVED','NOT_RUN',%s,%s)""",
                (key, info.share, info.path, info.version, info.size, now, now))
            return self.conn.execute("SELECT Load_ID FROM GOVT_RGLTRY_FileLoad WHERE File_Hash=%s", (key,)).fetchone()["load_id"]

    def _process(self, load_id: int, info: FileInfo) -> IngestOutcome:
        name = basename(info.path)
        matcher = self._sweep_config or self._load_config()
        try:
            m = matcher.match(name, lambda found: self.choose(found, (info.share, dirname(info.path))))
        except MatchError as e:
            return self._reject_file(load_id, info, e.event_ty, str(e), e.cfg)
        cfg = m.cfg
        if not same_location((info.share, dirname(info.path)), parse_uri(cfg.src_file_path)):
            return self._reject_file(load_id, info, "FILE_REJECTED_UNPARSEABLE",
                                    f"{name} matched Cfg_ID {cfg.cfg_id} but is not in its inbound location", cfg)
        run_ty = code(m.run_ty)
        batch, override = self._select_batch(cfg, run_ty, m.rpt_start, m.rpt_end)
        if batch is None:
            event = "FILE_REJECTED_BATCH_CLOSED" if override == "CLOSED" else "FILE_REJECTED_NO_BATCH"
            detail = ("every batch for this period is closed and no approved, valid override exists"
                      if override == "CLOSED" else "no batch exists for this period")
            return self._reject_file(load_id, info, event,
                                    f"{cfg.project_cd}/{cfg.table_nm}/{cfg.src_id}/{run_ty} "
                                    f"{m.rpt_start}..{m.rpt_end}: {detail}", cfg)
        with self.conn.transaction():
            self.conn.execute(
                """UPDATE GOVT_RGLTRY_FileLoad SET Cfg_ID=%s, Req_ID=%s, Btch_ID=%s, Load_Stat='STAGING', Reject_Rsn_Cd=NULL, Error_Txt=NULL,
                          LastUpdt_Dtts=%s, LastUpdt_ID=USER WHERE Load_ID=%s""",
                (cfg.cfg_id, batch["req_id"], batch["btch_id"], self.clock.now(), load_id))
        if info.size == 0 and cfg.has_header:
            return self._reject_file(load_id, info, "FILE_PARSE_ERROR", "zero-byte file but a header is expected",
                                    cfg, batch)
        stage_table = db.batch_key(f"STAGE {cfg.stg_schema_nm}.{cfg.stg_table_nm}".upper())
        with db.held(self.conn, db.req_key(batch), self.settings.lock_timeout_seconds):
            if not self._stage_lock(stage_table):
                return self._defer(load_id, f"staging table {cfg.stg_schema_nm}.{cfg.stg_table_nm}", stage_table)
            try:
                return self._process_locked(load_id, info, cfg, batch["req_id"])
            finally:
                db.unlock(self.conn, stage_table)

    def _stage_lock(self, key: str) -> bool:
        """The staging table's lock, waiting a little (a short load of another run) before giving up."""
        deadline = time.monotonic() + min(DEFER_WAIT_SECONDS, self.settings.lock_timeout_seconds or 0)
        while not db.try_lock(self.conn, key):
            if time.monotonic() >= deadline:
                return False
            time.sleep(1)
        return True

    def _defer(self, load_id: int, busy: str, key: str) -> IngestOutcome:
        """Another run is loading into the same staging table (or numbering rows of the same core table): no error,
        the next run picks this up. A lock held for STALE_LOCK is reported once."""
        text = f"{busy} is in use by another run; picked up by the next run"
        lock = self.conn.execute("SELECT Owner_ID, Acquired_Dtts FROM GOVT_RGLTRY_Lock WHERE Lock_Key=%s", (key,)).fetchone()
        now = self.clock.now()
        with self.conn.transaction():
            self.conn.execute("UPDATE GOVT_RGLTRY_FileLoad SET Load_Stat='LOAD_INCOMPLETE', Reject_Rsn_Cd='STAGING_TABLE_BUSY', "
                              "Error_Txt=%s, LastUpdt_Dtts=%s, LastUpdt_ID=USER WHERE Load_ID=%s", (text, now, load_id))
            if lock and lock["acquired_dtts"] and now - lock["acquired_dtts"] >= STALE_LOCK:
                detail = (f"{busy} has been locked since {lock['acquired_dtts']} by {lock['owner_id']}; its files and "
                          f"pulls wait until that run ends (the locks command shows whether a run still holds it; "
                          f"a row nobody holds: release-lock --key {key})")
                if not self.conn.execute("SELECT 1 AS ok FROM GOVT_RGLTRY_ExceptionsAudit WHERE Event_Ty="
                                         "'STAGING_LOCK_STALE' AND Event_Txt=%s", (detail,)).fetchone():
                    self.logger.audit("STAGING_LOCK_STALE", load_id=load_id, description=detail)
        log.warning("load %s deferred: %s (lock held by %s since %s)", load_id, text,
                    lock["owner_id"] if lock else "?", lock["acquired_dtts"] if lock else "?")
        return IngestOutcome(load_id, "DEFERRED", message=text)

    def _select_batch(self, cfg: FileConfig, run_ty: str, rpt_start, rpt_end) -> tuple[Optional[dict], Optional[str]]:
        """The batch a file belongs to (D-78)."""
        rows = self.conn.execute(
            """SELECT * FROM GOVT_RGLTRY_RequestControl
                WHERE UPPER(TRIM(Project_Cd))=%s AND UPPER(TRIM(Table_Nm))=%s AND UPPER(TRIM(Src_ID))=%s AND UPPER(TRIM(Run_Ty))=%s
                  AND Rpt_Start_Dt_Key=%s AND Rpt_End_Dt_Key=%s
                ORDER BY Req_Dt_Key DESC, Req_ID DESC""",
            (*map(code, (cfg.project_cd, cfg.table_nm, cfg.src_id, run_ty)), rpt_start, rpt_end)).fetchall()
        if not rows:
            return None, None
        today = self.clock.today(self.settings.business_tz)
        open_rows = [r for r in rows if r["batch_close_ind"] == 0]
        if open_rows:
            return next((r for r in open_rows if db.as_date(r["req_dt_key"]) <= today), open_rows[-1]), None
        for r in rows:
            ovrd = self.active_override(r, required_override_ty(self._has_data(r)), today)
            if ovrd:
                return r, code(ovrd["override_ty"])
        return None, "CLOSED"

    def active_override(self, batch: dict, override_ty: str, today) -> Optional[dict]:
        return self.conn.execute(
            """SELECT * FROM GOVT_RGLTRY_BatchOverride
                WHERE Req_ID=%s AND UPPER(TRIM(Override_Ty))=%s AND UPPER(TRIM(Apprvl_Stat))='APPROVED' AND Valid_Thru_Dt_Key >= %s""",
            (batch["req_id"], override_ty, today)).fetchone()

    def _has_data(self, batch: dict) -> bool:
        return has_data(self.conn, batch)

    def _process_locked(self, load_id: int, info: FileInfo, cfg: FileConfig, req_id: int) -> IngestOutcome:
        """The caller holds the batch lock and the lock of the staging table (stage and core load are one unit)."""
        batch = get_batch(self.conn, req_id)
        opts = check_options(cfg, cfgmod.file_checks(self.conn))
        layout = file_layout(self.conn, cfg, cfgmod.target_columns(self.conn), opts)
        ctx = LoadContext(batch["btch_id"], load_id, batch["run_ty"], batch["rpt_version"], cfg.src_id, basename(info.path),
                          self.clock.now(), cfg.project_cd, cfg.table_nm, _as_date(batch["rpt_start_dt_key"]),
                          _as_date(batch["rpt_end_dt_key"]), req_id, self.settings.business_tz)
        self._load = (layout, ctx)
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, basename(info.path))
            sha = self.store.download(info.share, info.path, path) or sha256_file(path)
            with self.conn.transaction():
                self.conn.execute("UPDATE GOVT_RGLTRY_FileLoad SET File_Sha256=%s, LastUpdt_Dtts=%s, LastUpdt_ID=USER WHERE Load_ID=%s",
                                  (sha, self.clock.now(), load_id))
            other = self.conn.execute(
                """SELECT TOP 1 Load_ID, Btch_ID FROM GOVT_RGLTRY_FileLoad WHERE File_Sha256=%s AND Req_ID<>%s
                      AND Load_Stat <> 'REJECTED'""", (sha, batch["req_id"])).fetchone()
            if other:
                with self.conn.transaction():
                    self.logger.audit("FILE_SAME_CONTENT_OTHER_BATCH", load_id=load_id, req_id=req_id,
                                      btch_id=batch["btch_id"], file_ref=self.store.uri(info.share, info.path),
                                      project_cd=cfg.project_cd, table_nm=cfg.table_nm, src_id=cfg.src_id,
                                      run_ty=batch["run_ty"],
                                      description=f"same content as load {other['load_id']} ({other['btch_id']})")
            if self.settings.check_on_load:
                details: list = []
                found = check_content(path, basename(info.path), cfg, len(layout.file_cols) + (1 if opts.record_types else 0),
                                      self.settings, opts, details,
                                      file_columns(layout) if opts.value_rules or opts.field_rules else None)
                if found:
                    return self._reject_file(load_id, info, "FILE_CONTENT_CHECK_FAILED",
                                            f"{len(found)} problem(s); first: {found[0][0]}: {found[0][1]}", cfg, batch,
                                            rows=error_rows(found, details))
            log.info("FILE_LOAD | %s | load %s | batch %s | %s bytes read", basename(info.path), load_id, batch["btch_id"],
                     info.size)
            try:
                staged_rows, how = stage(self.conn, self.settings, file_path=path, cfg=cfg, layout=layout, ctx=ctx,
                                         opts=opts)
            except FileRejected as e:
                return self._reject_file(load_id, info, e.event_ty, str(e), cfg, batch, local_path=path)
            except SequenceBusy as e:
                return self._defer(load_id, f"the ROW_SEQUENCE numbers of core table {e.core}", e.key)
        log.info("FILE_LOAD | %s | load %s | %s data row(s) staged into %s.%s with %s", basename(info.path), load_id,
                 staged_rows, cfg.stg_schema_nm, cfg.stg_table_nm, how)
        try:
            check_core_types(self.conn, cfg, layout, ctx)
        except FileRejected as e:
            return self._reject_file(load_id, info, e.event_ty, str(e), cfg, batch)
        with self.conn.transaction():
            self.conn.execute("UPDATE GOVT_RGLTRY_FileLoad SET Load_Stat='STAGED', Stg_Rcd_Cnt=%s, LastUpdt_Dtts=%s, LastUpdt_ID=USER "
                              "WHERE Load_ID=%s", (staged_rows, self.clock.now(), load_id))

        result = self._resolve(load_id, info, cfg, req_id, staged_rows)
        if "FASTLOAD not used" in how:
            result.message = "; ".join(m for m in (result.message, how[how.index("FASTLOAD not used"):]) if m)
        self._archive(info, load_id, rejected=result.result not in LOADED_RESULTS)
        return result

    def _resolve(self, load_id, info, cfg, req_id, rows: int, ref: Optional[str] = None) -> IngestOutcome:
        """Load the staged file into core (an empty file is the source's delivery too: it had no data), or reject it when
        its batch is closed without an override."""
        now = self.clock.now()
        ref = ref or self.store.uri(info.share, info.path)
        today = self.clock.today(self.settings.business_tz)
        with self.conn.transaction():
            b = get_batch(self.conn, req_id)
            closed = b["batch_close_ind"] == 1
            has_data = self._has_data(b)
            ovrd = self.active_override(b, required_override_ty(has_data), today) if closed else None
            d = decide(ResolutionInput(batch_closed=closed, has_data=has_data,
                                       override_ty=code(ovrd["override_ty"]) if ovrd else None))
            ctx = dict(project_cd=b["project_cd"], table_nm=b["table_nm"], src_id=b["src_id"], run_ty=b["run_ty"],
                       req_id=req_id, btch_id=b["btch_id"], load_id=load_id, file_ref=ref)
            out = IngestOutcome(load_id, "", d.rule, req_id=req_id, ovrd_id=ovrd["ovrd_id"] if ovrd else None)
            self.logger.batch_event("FILE_RECEIVED", req_id=req_id, btch_id=b["btch_id"], load_id=load_id,
                                    detail=f"{ref} rule={d.rule}")

            if d.action in (Action.LOAD, Action.LOAD_REPLACE, Action.LOAD_LATE, Action.LOAD_CORRECTION):
                if closed:
                    to_stat = REQUEST_COMPLETE if rows else DATA_NOT_PROVIDED
                else:
                    to_stat = SOURCE_DATA_READY if rows else SOURCE_DATA_READY_NO_DATA
                check_transition(b["req_stat"], to_stat)
                staged_cnt = self.conn.execute("SELECT Stg_Rcd_Cnt FROM GOVT_RGLTRY_FileLoad WHERE Load_ID=%s",
                                               (load_id,)).fetchone()["stg_rcd_cnt"]
                prior = current_load(self.conn, b["req_id"])
                if prior and prior["load_id"] != load_id:
                    self._supersede(prior["load_id"])
                res = swap(self.conn, cfg, *self._load, staged_cnt)
                self.conn.execute(
                    """UPDATE GOVT_RGLTRY_RequestControl SET Resolution_Ty=%s, Req_Stat=%s, Reuse_Btch_ID=NULL,
                              LastUpdt_Dtts=%s, LastUpdt_ID=USER WHERE Req_ID=%s""", ("NEW_FILE" if rows else "NO_DATA", to_stat, now, req_id))
                self.conn.execute("UPDATE GOVT_RGLTRY_FileLoad SET Load_Stat='FILE_LOADED', Rules_Stat='NOT_RUN', LastUpdt_Dtts=%s, LastUpdt_ID=USER "
                                  "WHERE Load_ID=%s", (now, load_id))
                if d.action == Action.LOAD_REPLACE:
                    self.logger.batch_event(
                        "FILE_REPLACED_BEFORE_CLOSE", req_id=req_id, btch_id=b["btch_id"], load_id=load_id,
                        detail=(f"replaces load {prior['load_id']}" if prior
                                else f"replaces carried data of {b['reuse_btch_id']}"))
                if b["resolution_ty"] == "CARRY_FORWARD":
                    self._end_carry_forward(b, load_id, now)
                loaded_event = {Action.LOAD_LATE: "LATE_ARRIVAL_LOADED",
                                  Action.LOAD_CORRECTION: "CORRECTION_LOADED"}.get(d.action, "FILE_LOADED")
                self.logger.batch_event(loaded_event, req_id=req_id, btch_id=b["btch_id"], load_id=load_id,
                                        ovrd_id=out.ovrd_id, detail=f"appended={res.appended_cnt} deleted={res.deleted_cnt}"
                                               + ("" if rows else "; the source had no data"))
                log.info("FILE_LOAD | load %s | %s row(s) loaded into %s.%s, %s earlier row(s) of the batch removed | "
                         "batch %s is %s", load_id, res.appended_cnt, cfg.core_schema_nm, cfg.core_table_nm, res.deleted_cnt,
                         b["btch_id"], to_stat)
                out.result = {Action.LOAD_LATE: "LATE_LOADED",
                              Action.LOAD_CORRECTION: "CORRECTION_LOADED"}.get(d.action, "LOADED")

            else:
                self._rejected_closed(load_id, "batch is closed and has no approved override", now)
                self.logger.audit("FILE_REJECTED_BATCH_CLOSED", description="no approved, valid override", **ctx)
                out.result, out.event_ty = "REJECTED_CLOSED", "FILE_REJECTED_BATCH_CLOSED"
        return out

    def _end_carry_forward(self, b: dict, load_id: int, now) -> None:
        """A real file replaced an applied carry-forward."""
        row = self.conn.execute("SELECT Ovrd_ID FROM GOVT_RGLTRY_BatchOverride WHERE Req_ID=%s "
                                "AND UPPER(TRIM(Override_Ty))='REUSE' AND UPPER(TRIM(Apprvl_Stat))='APPROVED'", (b["req_id"],)).fetchone()
        self.conn.execute(
            """UPDATE GOVT_RGLTRY_BatchOverride SET Valid_Thru_Dt_Key=%s, LastUpdt_Dtts=%s, LastUpdt_ID=USER
                WHERE Req_ID=%s AND UPPER(TRIM(Override_Ty))='REUSE' AND UPPER(TRIM(Apprvl_Stat))='APPROVED'""",
            (db.as_date(b["req_dt_key"]), now, b["req_id"]))
        self.logger.batch_event("CARRY_FORWARD_REMOVED", req_id=b["req_id"], btch_id=b["btch_id"], load_id=load_id,
                                ovrd_id=row["ovrd_id"] if row else None,
                                detail=f"reuse of {b['reuse_btch_id']} replaced by load {load_id}")

    def _supersede(self, load_id: int) -> None:
        self.conn.execute("UPDATE GOVT_RGLTRY_FileLoad SET Load_Stat='RELOADED', LastUpdt_Dtts=%s, LastUpdt_ID=USER "
                          "WHERE Load_ID=%s AND Load_Stat='FILE_LOADED'", (self.clock.now(), load_id))

    def _rejected_closed(self, load_id, detail, now) -> None:
        self.conn.execute(
            """UPDATE GOVT_RGLTRY_FileLoad SET Load_Stat='REJECTED', Reject_Rsn_Cd='FILE_REJECTED_BATCH_CLOSED',
                      Rules_Stat='NOT_RUN', Error_Txt=%s, LastUpdt_Dtts=%s, LastUpdt_ID=USER WHERE Load_ID=%s""",
            (detail[:4000] if detail else detail, now, load_id))

    def _reject_file(self, load_id: int, info: FileInfo, event_ty: str, message: str,
                    cfg: Optional[FileConfig] = None, batch: Optional[dict] = None,
                    local_path: Optional[str] = None, rows: Optional[list] = None) -> IngestOutcome:
        error_file = self._error_file(info, event_ty, message, local_path, rows)
        if error_file:
            message = f"{message}; details in {error_file}"
        with self.conn.transaction():
            self.conn.execute(
                """UPDATE GOVT_RGLTRY_FileLoad SET Load_Stat='REJECTED', Reject_Rsn_Cd=%s, Error_Txt=%s,
                          LastUpdt_Dtts=%s, LastUpdt_ID=USER WHERE Load_ID=%s""", (event_ty, message[:4000], self.clock.now(), load_id))
            if cfg:
                self.conn.execute("UPDATE GOVT_RGLTRY_FileLoad SET Cfg_ID=%s WHERE Load_ID=%s", (cfg.cfg_id, load_id))
            ctx = {"project_cd": self._scope_project} if self._scope_project else {}
            if cfg:
                ctx.update(project_cd=cfg.project_cd, table_nm=cfg.table_nm, src_id=cfg.src_id)
            if batch:
                ctx.update(run_ty=batch["run_ty"], req_id=batch["req_id"], btch_id=batch["btch_id"])
            self.logger.audit(event_ty, load_id=load_id, file_ref=self.store.uri(info.share, info.path),
                              description=message, **ctx)
        self._archive(info, load_id, rejected=True)
        return IngestOutcome(load_id, "REJECTED", event_ty=event_ty, message=message,
                             req_id=batch["req_id"] if batch else None)

    def _error_file(self, info, event_ty: str, message: str, local_path: Optional[str],
                    rows: Optional[list] = None) -> Optional[str]:
        """The error log of a rejected file: `rows`, else the reason with its line and record."""
        if rows is None:
            found = re.search(r"\bline (\d+)\b", message)
            line_no = int(found.group(1)) if found else None
            record = raw_line(local_path, line_no, self.settings.file_encoding) if local_path else None
            rows = [(event_ty, line_no, message, record)]
        return write_error_log(self.store, self.settings, info.share, info.path, rows)

    def _archive(self, info: FileInfo, load_id: int, rejected: bool = False) -> None:
        """A loaded file moves to <its folder>/Archive/, one that was not loaded to <its folder>/Error/."""
        folder = self.settings.error_folder if rejected else self.settings.archive_folder
        if not rejected and self.settings.archive_by_year:
            folder = f"{folder}/{self.clock.today(self.settings.business_tz):%Y}"
        try:
            moved = self.store.archive(info.share, info.path, folder)
            log.info("FILE_LOAD | %s | load %s | moved to %s", basename(info.path), load_id, self.store.uri(info.share, moved))
        except Exception as e:  # noqa: BLE001
            log.warning("moving %s to %s/ failed: %s", info.path, folder, e)
            if self.conn.execute("SELECT 1 AS ok FROM GOVT_RGLTRY_ExceptionsAudit WHERE Load_ID=%s "
                                 "AND Event_Ty='FILE_MOVE_FAILED'", (load_id,)).fetchone():
                return
            with self.conn.transaction():
                self.logger.audit("FILE_MOVE_FAILED", load_id=load_id, file_ref=self.store.uri(info.share, info.path),
                                  description=f"{type(e).__name__} moving to {folder}/; the file stays in the inbound "
                                              "folder and only the move is tried again by the next runs")

    def _mark_technical_failure(self, load_id: int, err: Exception) -> None:
        try:
            with self.conn.transaction():
                marks, terminal = db.in_list(sorted(TERMINAL_LOAD_STATS))
                self.conn.execute(
                    f"""UPDATE GOVT_RGLTRY_FileLoad SET Load_Stat='PROCESS_FAILURE', Error_Txt=%s, LastUpdt_Dtts=%s, LastUpdt_ID=USER
                        WHERE Load_ID=%s AND Load_Stat NOT IN ({marks})""",
                    [sanitize_db_error(db.error_text(err)), self.clock.now(), load_id, *terminal])
                if isinstance(err, RowCountMismatch):
                    self.logger.audit("CORE_LOAD_ROWCOUNT_MISMATCH", load_id=load_id, description=str(err))
                self._report_technical_failure(load_id, err)
        except Exception:  # noqa: BLE001
            log.exception("could not record technical failure for load %s", load_id)

    def _report_technical_failure(self, load_id: int, err: Exception) -> None:
        """One FILE_TECHNICAL_FAILURE event (emailed) per load."""
        if self.conn.execute("SELECT 1 AS ok FROM GOVT_RGLTRY_ExceptionsAudit WHERE Load_ID=%s "
                             "AND Event_Ty='FILE_TECHNICAL_FAILURE'", (load_id,)).fetchone():
            return
        row = self.conn.execute(
            """SELECT f.File_Share, f.File_Path, f.Req_ID, f.Btch_ID, c.Project_Cd, c.Table_Nm, c.Src_ID, c.Run_Ty
                 FROM GOVT_RGLTRY_FileLoad f LEFT JOIN GOVT_RGLTRY_RequestControl c ON c.Req_ID = f.Req_ID
                WHERE f.Load_ID=%s""", (load_id,)).fetchone() or {}
        self.logger.audit("FILE_TECHNICAL_FAILURE", load_id=load_id, req_id=row.get("req_id"), btch_id=row.get("btch_id"),
                          file_ref=_load_ref(self.store, row),
                          project_cd=row.get("project_cd") or self._scope_project, table_nm=row.get("table_nm"),
                          src_id=row.get("src_id"), run_ty=row.get("run_ty"),
                          description=sanitize_db_error(db.error_text(err))[:500])


# source_load: SOURCE_LOAD: pull a batch's data from an internal source with its own SELECT (GOVT_RGLTRY_InternalSourceConfig).

def _load_ref(store, row: dict) -> Optional[str]:
    """Where a load came from: the file's location, or the pull's source (a pull has no file on the NAS)."""
    if not row.get("file_path"):
        return None
    if str(row.get("file_share") or "").startswith(QUERY_PREFIX):
        return f"{row['file_share']} {row['file_path']}"
    return store.uri(row["file_share"], row["file_path"])


FRAMEWORK_KEYS = ("BATCH_ID", "SOURCE_ID", "LOAD_ID")


def _source_error(e: Exception) -> str:
    """A source driver's message (pyodbc: SQLSTATE and text) with data values masked (names stay readable)."""
    args = getattr(e, "args", ())
    if len(args) >= 2 and isinstance(args[1], str):
        text = args[1] if args[1].startswith(f"[{args[0]}]") else f"[{args[0]}] {args[1]}"
    else:
        text = db.error_line(e)
    text = re.sub(r"(value\s*:?\s*)'[^']*'", r"\1'***'", text, flags=re.IGNORECASE)
    return sanitize_db_error(re.sub(r"(value is )\([^)]*\)", r"\1(***)", text, flags=re.IGNORECASE))


class SourceLoader:
    def __init__(self, conn, clock, settings, pipeline):
        self.conn, self.clock, self.settings, self.pipeline = conn, clock, settings, pipeline
        self.logger = EventLogger(conn, clock)
        self._sources: dict = {}
        self._hold: tuple = ()

    def run(self, scope: Optional[Scope] = None, batches: Optional[list[str]] = None,
            release: bool = False, hold: tuple = ()) -> PathIngestSummary:
        """Pull the batches of the scope's query sources that have no data yet or were reopened, or the batches named
        in `batches` (whatever their data: a new pull replaces the batch's rows). Batches of scheduled run types
        wait until due, ad-hoc ones until released, and run types in `hold` until released, unless `release` releases them now."""
        scope = scope or Scope()
        cfgs = {(q.project_cd, q.table_nm, q.src_id): q for q in cfgmod.active_query_configs(self.conn, self.settings)
                if scope.covers(q.project_cd, q.table_nm, src_id=q.src_id)}
        summary = PathIngestSummary(locations=sorted({f"{q.db_ty} {q.conn_cd or 'same Teradata system'}"
                                                      for q in cfgs.values()}))
        self._hold = hold
        todo = self._held(self._batches(cfgs, scope, batches, summary), summary, release, bool(batches))
        summary.scanned = len(todo)
        log.info("SOURCE_LOAD | %s | %s batch(es) to pull%s", scope.label(), len(todo),
                 ": " + ", ".join(b["btch_id"] for b, _ in todo[:50]) if todo else "")
        handled = []
        try:
            for batch, q in todo:
                load_id = None
                try:
                    load_id = self._register(batch, q)
                    handled.append(load_id)
                    summary.tally(self._pull(load_id, batch, q))
                except Exception as e:  # noqa: BLE001
                    log.error("SOURCE_LOAD | %s source %s | failed: %s", batch["btch_id"], batch["src_id"], db.error_text(e))
                    summary.errors.append(f"{batch['btch_id']}: {db.error_text(e)}")
                    if load_id is not None:
                        self.pipeline._mark_technical_failure(load_id, e)
        finally:
            for c in self._sources.values():
                try:
                    c.close()
                except Exception:  # noqa: BLE001
                    log.debug("closing a source connection", exc_info=True)
            self._sources = {}
            try:
                summary.files = file_details(self.conn, handled, self.pipeline._load_config(), self.settings.business_tz)
            except Exception as e:  # noqa: BLE001
                log.warning("could not read what happened to the pulls: %s", db.error_text(e))
        return summary

    def _batches(self, cfgs: dict, scope: Scope, names: Optional[list[str]], summary) -> list[tuple[dict, QueryConfig]]:
        if names:
            out = []
            for name in dict.fromkeys(code(n) for n in names):
                rows = self.conn.execute("SELECT * FROM GOVT_RGLTRY_RequestControl WHERE UPPER(TRIM(Btch_ID)) = %s ORDER BY Req_ID",
                                         (code(name),)).fetchall()
                found = [(b, cfgs[_key(b)]) for b in rows if _key(b) in cfgs
                         and scope.covers(b["project_cd"], b["table_nm"], b["run_ty"], b["src_id"])]
                if not rows:
                    log.warning("SOURCE_LOAD | %s | not run: no such batch", name)
                    summary.errors.append(f"{name}: no such batch")
                elif not found:
                    log.warning("SOURCE_LOAD | %s | not run: no query source of this batch in %s", name, scope.label())
                    summary.errors.append(f"{name}: no query source of this batch in {scope.label()}")
                out.extend(found)
            return out
        if not cfgs:
            return []
        where, params = scope.sql("c")
        rows = self.conn.execute(
            f"""SELECT c.* FROM GOVT_RGLTRY_RequestControl c
                 WHERE c.Batch_Close_Ind = 0
                   AND (c.Req_Stat IN ('REQUEST_CREATED', 'SOURCE_DATA_READY_NO_DATA') OR {REOPENED_AWAITING_DATA})
                   AND c.Req_Dt_Key <= %s{where}
                 ORDER BY c.Req_ID""", [self.clock.today(self.settings.business_tz), *params]).fetchall()
        return [(b, cfgs[_key(b)]) for b in rows if _key(b) in cfgs]

    def _held(self, todo: list, summary, release: bool, named: bool) -> list:
        """The batches that may be pulled now; named batches always are."""
        if not todo:
            return todo
        r = Releases(self.conn, self.clock, self.settings, self._hold)
        ready, held = r.split([b for b, _ in todo], due=False)
        freed = held + r.unreleased_adhoc(ready) if release else []
        if freed:
            r.release(freed, "SOURCE_LOAD")
            summary.released = [b["btch_id"] for b in freed]
        elif not named and not release:
            summary.held = [{"batch": b["btch_id"], "hold": b["hold"]} for b in held]
            if held:
                log.info("SOURCE_LOAD | %s batch(es) held: %s", len(held), ", ".join(b["btch_id"] for b in held[:50]))
            go = {b["req_id"] for b in ready}
            return [(b, q) for b, q in todo if b["req_id"] in go]
        return todo

    def _register(self, batch: dict, q: QueryConfig) -> int:
        """The load row of one pull; its 'file' is the source and the batch."""
        now = self.clock.now()
        share = f"{QUERY_PREFIX}{q.conn_cd or 'LOCAL'}"
        path = f"{q.project_cd}/{q.table_nm}/{q.src_id}/{batch['btch_id']}"
        key = db.file_hash(share, path, f"{now.isoformat()}#{uuid.uuid4().hex}")
        with self.conn.transaction():
            self.conn.execute("""UPDATE GOVT_RGLTRY_FileLoad SET Load_Stat='RELOADED', LastUpdt_Dtts=%s, LastUpdt_ID=USER
                                  WHERE File_Share=%s AND File_Path=%s AND Load_Stat='LOAD_INCOMPLETE'""",
                              (now, share, path))
            self.conn.execute(
                """INSERT INTO GOVT_RGLTRY_FileLoad (File_Hash, File_Share, File_Path, File_Version, File_Size_Byte,
                                                  Load_Stat, Rules_Stat, Load_Dtts, LastUpdt_Dtts)
                   VALUES (%s,%s,%s,%s,0,'RECEIVED','NOT_RUN',%s,%s)""", (key, share, path, now.isoformat(), now, now))
            return self.conn.execute("SELECT Load_ID FROM GOVT_RGLTRY_FileLoad WHERE File_Hash=%s", (key,)).fetchone()["load_id"]

    def _layout_for(self, q: QueryConfig, opts, names: list[str]):
        mapping = column_mapping(q, cfgmod.target_columns(self.conn))
        if not opts.target_columns:
            given = {n.casefold() for n in names}
            mapping = ColumnMapping({c: v for c, v in mapping.items() if c.casefold() not in given or v in FRAMEWORK_KEYS},
                                    texts=mapping.texts)
        layout = build_layout(q.label, columns(self.conn, q.stg_schema_nm, q.stg_table_nm),
                              columns(self.conn, q.core_schema_nm, q.core_table_nm), mapping,
                              f"{q.stg_schema_nm}.{q.stg_table_nm}", f"{q.core_schema_nm}.{q.core_table_nm}",
                              () if opts.target_columns else tuple(n.lower() for n in names), None, opts.target_columns)
        if not opts.target_columns:
            free = {c.casefold() for c in layout.free_cols}
            twice = sorted({n for n in names if [x.casefold() for x in names].count(n.casefold()) > 1})
            if twice:
                raise FileRejected("SOURCE_DATA_REJECTED", f"the query returns a column name more than once: "
                                   f"{', '.join(twice)}; give each column its own name (AS ...)")
            unmatched = [n for n in names if n.casefold() not in free]
            if unmatched:
                raise FileRejected("SOURCE_DATA_REJECTED",
                                   f"the query returns columns that are not data columns of {q.stg_schema_nm}."
                                   f"{q.stg_table_nm} (a name that is not there, or the batch, source or load "
                                   "column, which the framework always fills): "
                                   f"{', '.join(unmatched[:10])}{' ...' if len(unmatched) > 10 else ''}; name each "
                                   "column after its staging column, or list them in TARGET_COLUMNS")
        return layout

    def _pull(self, load_id: int, batch: dict, q: QueryConfig) -> IngestOutcome:
        ref = f"{q.db_ty} {q.conn_cd or 'same Teradata system'}: {q.project_cd}/{q.table_nm}/{q.src_id} {batch['btch_id']}"
        with self.conn.transaction():
            self.conn.execute("UPDATE GOVT_RGLTRY_FileLoad SET Cfg_ID=NULL, Req_ID=%s, Btch_ID=%s, Load_Stat='STAGING', "
                              "LastUpdt_Dtts=%s, LastUpdt_ID=USER WHERE Load_ID=%s", (batch["req_id"], batch["btch_id"], self.clock.now(), load_id))
        opts = check_options(q, cfgmod.file_checks(self.conn))
        stage_lock = db.batch_key(f"STAGE {q.stg_schema_nm}.{q.stg_table_nm}".upper())
        with db.held(self.conn, db.req_key(batch), self.settings.lock_timeout_seconds):
            if not self.pipeline._stage_lock(stage_lock):
                return self.pipeline._defer(load_id, f"staging table {q.stg_schema_nm}.{q.stg_table_nm}", stage_lock)
            try:
                return self._pull_locked(load_id, batch, q, opts, ref)
            finally:
                db.unlock(self.conn, stage_lock)

    def _pull_locked(self, load_id: int, batch: dict, q: QueryConfig, opts, ref: str) -> IngestOutcome:
        b = get_batch(self.conn, batch["req_id"])
        pulled = self.clock.now()
        ctx = LoadContext(b["btch_id"], load_id, b["run_ty"],
                          b["rpt_version"], q.src_id,
                          f"{q.project_cd}_{q.table_nm}_{q.src_id}_{pulled:%Y%m%d%H%M%S}", pulled, q.project_cd, q.table_nm,
                          _as_date(b["rpt_start_dt_key"]), _as_date(b["rpt_end_dt_key"]), b["req_id"],
                          self.settings.business_tz)
        try:
            if q.same_system:
                rows, layout = stage_query(self.conn, cfg=q, layout_for=lambda names: self._layout_for(q, opts, names),
                                           ctx=ctx, sql=q.sql, settings=self.settings)
            else:
                rows, layout = self._stage_from_source(q, opts, ctx)
        except FileRejected as e:
            return self._reject(load_id, b, q, e.event_ty, str(e), ref)
        except SequenceBusy as e:
            return self.pipeline._defer(load_id, f"the ROW_SEQUENCE numbers of core table {e.core}", e.key)
        log.info("SOURCE_LOAD | %s | load %s | %s row(s) %s into %s.%s", b["btch_id"], load_id, rows,
                 "copied on Teradata" if q.same_system else f"read from {q.conn_cd}", q.stg_schema_nm, q.stg_table_nm)
        due = self._due(b)
        if rows == 0 and self.clock.today(self.settings.business_tz) < due:
            return self._not_yet(load_id, b, due)
        if rows == 0 and b["req_stat"] == SOURCE_DATA_READY_NO_DATA:
            return self._still_empty(load_id, b)
        try:
            check_core_types(self.conn, q, layout, ctx)
        except FileRejected as e:
            return self._reject(load_id, b, q, e.event_ty, str(e), ref)
        with self.conn.transaction():
            self.conn.execute("UPDATE GOVT_RGLTRY_FileLoad SET Load_Stat='STAGED', Stg_Rcd_Cnt=%s, LastUpdt_Dtts=%s, LastUpdt_ID=USER "
                              "WHERE Load_ID=%s", (rows, self.clock.now(), load_id))
        self.pipeline._load = (layout, ctx)
        return self.pipeline._resolve(load_id, None, q, b["req_id"], rows, ref=ref)

    def _source(self, q: QueryConfig):
        if q.conn_cd not in self._sources:
            self._sources[q.conn_cd] = source_connection(q.conn_cd, q.db_ty)
        return self._sources[q.conn_cd]

    def _stage_from_source(self, q: QueryConfig, opts, ctx: LoadContext):
        body = sql_body(f"{q.label}: Src_Sql_Txt", q.sql)
        params = ctx.sql_params()
        values = [_plain(params[n.lower()]) for n in PLACEHOLDER.findall(body)]
        db.log_sql(f"SOURCE_LOAD | {ctx.btch_id} source {ctx.src_id} | Src_Sql_Txt on {q.conn_cd}", body,
                   {k: _plain(v) for k, v in params.items()}, q.db_ty)
        try:
            cur = self._source(q).cursor()
        except Exception as e:  # noqa: BLE001
            raise FileRejected("SOURCE_QUERY_FAILED", f"could not connect to {q.conn_cd}: {_source_error(e)}")
        try:
            cur.execute(PLACEHOLDER.sub("?", body), values)
        except Exception as e:  # noqa: BLE001
            raise FileRejected("SOURCE_QUERY_FAILED", f"the query on {q.conn_cd} failed: {_source_error(e)}")
        try:
            names = [d[0] for d in cur.description]
            layout = self._layout_for(q, opts, names)

            def rows():
                while True:
                    chunk = cur.fetchmany(self.settings.insert_batch_rows)
                    if not chunk:
                        return
                    yield from (db.bind_row(r) for r in chunk)
            return stage_rows(self.conn, self.settings, cfg=q, layout=layout, ctx=ctx, records=rows()), layout
        finally:
            cur.close()

    def _due(self, b: dict) -> date:
        rt = cfgmod.run_type(self.conn, b["run_ty"])
        return earliest_close_date(_as_date(b["req_dt_key"]), rt.sla_days if rt else 1)

    def _not_yet(self, load_id: int, b: dict, due: date) -> IngestOutcome:
        """No rows before the due date: the source has no data yet; the batch stays open and is pulled again."""
        text = f"no rows yet; pulled again on the next runs until {due}"
        with self.conn.transaction():
            self.conn.execute("UPDATE GOVT_RGLTRY_FileLoad SET Load_Stat='NO_DATA_YET', Stg_Rcd_Cnt=0, Error_Txt=%s, "
                              "LastUpdt_Dtts=%s, LastUpdt_ID=USER WHERE Load_ID=%s", (text, self.clock.now(), load_id))
            self.logger.batch_event("SOURCE_NO_DATA_YET", req_id=b["req_id"], btch_id=b["btch_id"], load_id=load_id,
                                    detail=text)
        log.info("SOURCE_LOAD | %s | source %s | %s", b["btch_id"], b["src_id"], text)
        return IngestOutcome(load_id, "NO_DATA_YET", message=text, req_id=b["req_id"])

    def _still_empty(self, load_id: int, b: dict) -> IngestOutcome:
        """An open batch whose source had no rows is pulled again until it closes (a source loaded later in the day);
        while it still has none nothing changes."""
        text = "still no rows; pulled again on the next runs until the batch closes"
        with self.conn.transaction():
            self.conn.execute("UPDATE GOVT_RGLTRY_FileLoad SET Load_Stat='NO_DATA_YET', Stg_Rcd_Cnt=0, Error_Txt=%s, "
                              "LastUpdt_Dtts=%s, LastUpdt_ID=USER WHERE Load_ID=%s", (text, self.clock.now(), load_id))
        log.info("SOURCE_LOAD | %s | source %s | %s", b["btch_id"], b["src_id"], text)
        return IngestOutcome(load_id, "NO_DATA_YET", message=text, req_id=b["req_id"])

    def _reject(self, load_id: int, b: dict, q: QueryConfig, event_ty: str, message: str, ref: str) -> IngestOutcome:
        with self.conn.transaction():
            self.conn.execute("UPDATE GOVT_RGLTRY_FileLoad SET Load_Stat='REJECTED', Reject_Rsn_Cd=%s, Error_Txt=%s, "
                              "LastUpdt_Dtts=%s, LastUpdt_ID=USER WHERE Load_ID=%s", (event_ty, message[:4000], self.clock.now(), load_id))
            self.logger.audit(event_ty, load_id=load_id, file_ref=ref[:1024], description=message, project_cd=q.project_cd,
                              table_nm=q.table_nm, src_id=q.src_id, run_ty=b["run_ty"], req_id=b["req_id"],
                              btch_id=b["btch_id"])
        return IngestOutcome(load_id, "REJECTED", event_ty=event_ty, message=message, req_id=b["req_id"])


def _key(b: dict) -> tuple:
    """A batch row's (project, table, source), as the source configs are keyed."""
    return code(b["project_cd"]), code(b["table_nm"]), code(b["src_id"])


def _plain(value):
    """A parameter value a source driver accepts (dates stay dates)."""
    return value if value is None or isinstance(value, (str, int, float, date)) else str(value)
