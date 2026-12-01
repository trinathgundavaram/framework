"""Adapters to external systems: file store (NAS), rules engine, email."""
from __future__ import annotations

import errno
import hashlib
import html
import importlib
import logging
import os
import shutil
import stat
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from functools import cached_property
from pathlib import Path
from typing import Callable, Optional, Sequence
from urllib.parse import urlparse

from govt_rgltry_framework.common import ConfigError, RuleEngineNotConfigured
from govt_rgltry_framework.db import Settings, nas_settings, smb_client

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class FileInfo:
    share: str
    path: str
    version: str
    size: int


def parse_uri(uri: str) -> tuple[str, str]:
    """A file location -> (share, 'folder/').

    NAS: \\\\server\\share\\folder, //server/share/folder or smb://server/share/folder -> ('server/share', 'folder/');
    nas://share/folder -> ('share', 'folder/') on the server of the NAS connection.
    """
    text = (uri or "").strip().replace("\\", "/")
    p = urlparse(text)
    if text.startswith("//") or p.scheme == "smb":
        share, _, folder = p.path.lstrip("/").partition("/")
        if not p.netloc or not share:
            raise ValueError(f"NAS path {uri!r} must name a server and a share")
        share = f"{p.netloc.lower()}/{share.lower()}"
    elif p.scheme == "nas" and p.netloc:
        share, folder = p.netloc.lower(), p.path
    elif p.scheme == "local" and p.netloc:
        share, folder = p.netloc, p.path
    else:
        raise ValueError(f"unsupported file location {uri!r}: use \\\\server\\share\\folder "
                         "or nas://share/folder")
    folder = "/".join(x for x in folder.split("/") if x)
    return share, folder + "/" if folder else ""


def location_key(location: tuple) -> tuple[str, str]:
    """A (share, folder) as compared: not case sensitive (NAS paths are not)."""
    share, folder = location
    return (share or "").casefold(), (folder or "").casefold()


def same_location(a: tuple, b: tuple) -> bool:
    return location_key(a) == location_key(b)


def distinct_locations(locations) -> list[tuple[str, str]]:
    """(share, folder) locations without the ones that differ only in case (the first spelling is kept), sorted."""
    out: dict = {}
    for loc in locations:
        out.setdefault(location_key(loc), loc)
    return sorted(out.values(), key=location_key)


def basename(path: str) -> str:
    return path.rsplit("/", 1)[-1]


def dirname(path: str) -> str:
    return path.rsplit("/", 1)[0] + "/" if "/" in path else ""


def numbered(path: str, taken: Callable[[str], bool]) -> str:
    """`path`, or <name>_1<ext>, <name>_2<ext>, ... (the first that is free) when a file of that name is already there."""
    if not taken(path):
        return path
    folder, name = dirname(path), basename(path)
    ext = "_errors.txt" if name.endswith("_errors.txt") else os.path.splitext(name)[1]
    stem = name[:len(name) - len(ext)] if ext else name
    n = 1
    while taken(f"{folder}{stem}_{n}{ext}"):
        n += 1
    return f"{folder}{stem}_{n}{ext}"


def _hash_file(path, algorithm: str) -> str:
    h = hashlib.new(algorithm)
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def sha256_file(path: str) -> str:
    return _hash_file(path, "sha256")


def _copy_hashed(src, dst) -> str:
    """Copy one open file to another in 1 MB pieces; returns the SHA-256 (hex) of what was copied."""
    h = hashlib.sha256()
    for chunk in iter(lambda: src.read(1024 * 1024), b""):
        h.update(chunk)
        dst.write(chunk)
    return h.hexdigest()


class FileStore(ABC):
    @abstractmethod
    def head(self, share: str, path: str) -> FileInfo: ...

    @abstractmethod
    def exists(self, share: str, path: str) -> bool: ...

    @abstractmethod
    def list_files(self, share: str, folder: str) -> list[FileInfo]: ...

    @abstractmethod
    def download(self, share: str, path: str, dest: str) -> Optional[str]:
        """Copy the file to `dest`; returns its SHA-256 (hex) when computed on the way, else None."""

    @abstractmethod
    def copy(self, src_share: str, src_path: str, dst_share: str, dst_path: str) -> None: ...

    @abstractmethod
    def delete(self, share: str, path: str) -> None: ...

    def uri(self, share: str, path: str) -> str:
        return f"//{share}/{path}"

    def put(self, share: str, path: str, data: bytes) -> None:
        raise NotImplementedError

    def free_path(self, share: str, path: str) -> str:
        """`path`, numbered when a file of that name is already there."""
        return numbered(path, lambda p: self.exists(share, p))

    def archive(self, share: str, path: str, folder: str) -> str:
        """Move a file into <its own folder>/<folder>/ (numbered if the name is taken); returns the new path."""
        dst_path = self.free_path(share, f"{dirname(path)}{folder}/{basename(path)}")
        self.copy(share, path, share, dst_path)
        self.delete(share, path)
        return dst_path

    def rename(self, share: str, path: str, dst_path: str) -> None:
        """Rename a file on its share (replacing a file of that name)."""
        self.copy(share, path, share, dst_path)
        self.delete(share, path)

    def remove_folder(self, share: str, folder: str) -> None:
        """Remove a folder when it is empty; a folder with files stays."""


class LocalFileStore(FileStore):
    """<root>/<share>/<path>."""

    def __init__(self, root: str):
        self.root = Path(root)

    def _path(self, share: str, path: str) -> Path:
        p = (self.root / share / path).resolve()
        if not p.is_relative_to(self.root.resolve()):
            raise ValueError("path escapes the local store root")
        return p

    def put(self, share: str, path: str, data: bytes) -> None:
        p = self._path(share, path)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)

    def head(self, share, path):
        p = self._path(share, path)
        if not p.is_file():
            raise FileNotFoundError(f"local://{share}/{path}")
        return FileInfo(share, path, _hash_file(p, "md5"), p.stat().st_size)

    def exists(self, share, path):
        return self._path(share, path).is_file()

    def list_files(self, share, folder):
        """Files directly under <share>/<folder>, not recursive."""
        d = self._path(share, folder)
        if not d.is_dir():
            return []
        return [FileInfo(share, f"{folder}{p.name}", _hash_file(p, "md5"), p.stat().st_size)
                for p in sorted(d.iterdir()) if p.is_file()]

    def download(self, share, path, dest):
        with open(self._path(share, path), "rb") as src, open(dest, "wb") as dst:
            return _copy_hashed(src, dst)

    def copy(self, src_share, src_path, dst_share, dst_path):
        dst = self._path(dst_share, dst_path)
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(self._path(src_share, src_path), dst)

    def delete(self, share, path):
        p = self._path(share, path)
        if p.exists():
            os.remove(p)

    def rename(self, share, path, dst_path):
        dst = self._path(share, dst_path)
        dst.parent.mkdir(parents=True, exist_ok=True)
        os.replace(self._path(share, path), dst)

    def remove_folder(self, share, folder):
        try:
            self._path(share, folder).rmdir()
        except OSError:
            pass


_SMB_NOT_FOUND = {0xC000000F, 0xC0000034, 0xC000003A}


class NasFileStore(FileStore):
    """Files on an SMB share; share = '<server>/<share>', or '<share>' on the server of the NAS connection."""

    def __init__(self, settings: Settings):
        self.min_age_seconds = settings.nas_min_age_seconds

    @cached_property
    def smb(self):
        return smb_client()

    @cached_property
    def server(self) -> str:
        return nas_settings()["server"]

    @cached_property
    def nas(self) -> dict:
        """Session arguments of every smbclient call; read when the first file is touched."""
        return {k: v for k, v in nas_settings().items() if k != "server"}

    def _target(self, share: str) -> tuple[str, str]:
        server, _, share = share.rpartition("/")
        return server or self.server, share

    def _path(self, share: str, path: str) -> str:
        server, share = self._target(share)
        parts = [p for p in path.split("/") if p]
        if not share or ".." in parts:
            raise ValueError(f"invalid NAS path {share}/{path}")
        return "\\\\" + "\\".join([server, share, *parts])

    @staticmethod
    def _info(share: str, path: str, size: int, modified: datetime) -> FileInfo:
        return FileInfo(share, path, f"{size}-{modified:%Y%m%d%H%M%S%f}", size)

    def uri(self, share, path):
        return "//" + "/".join([*self._target(share), path])

    def head(self, share, path):
        st = self.smb.stat(self._path(share, path), **self.nas)
        return self._info(share, path, st.st_size, datetime.fromtimestamp(st.st_mtime_ns // 1000 / 1e6, timezone.utc))

    def exists(self, share, path):
        try:
            st = self.smb.stat(self._path(share, path), **self.nas)
        except OSError as e:
            if e.errno == errno.ENOENT or getattr(e, "ntstatus", None) in _SMB_NOT_FOUND:
                return False
            raise
        return stat.S_ISREG(st.st_mode)

    def list_files(self, share, folder):
        """Files directly in the folder; one changed in the last NAS_MIN_AGE_SECONDS may still be arriving and waits."""
        newest = datetime.now(timezone.utc) - timedelta(seconds=self.min_age_seconds)
        out = []
        for entry in self.smb.scandir(self._path(share, folder), **self.nas):
            if entry.is_file():
                size, modified = self._entry_info(share, f"{folder}{entry.name}", entry)
                if modified <= newest:
                    out.append(self._info(share, f"{folder}{entry.name}", size, modified))
        return sorted(out, key=lambda o: o.path)

    def _entry_info(self, share: str, path: str, entry) -> tuple[int, datetime]:
        """(size, last write time) of a directory entry, whichever way this smbprotocol version exposes it."""
        size = modified = None
        info = getattr(entry, "smb_info", None)
        if info is not None:
            size, modified = info.end_of_file, info.last_write_time
        else:
            try:
                raw = entry._dir_info
                size, modified = raw["end_of_file"].get_value(), raw["last_write_time"].get_value()
            except Exception:  # noqa: BLE001
                size = modified = None
        if size is None or not isinstance(modified, datetime):
            st = self.smb.stat(self._path(share, path), **self.nas)
            size, modified = st.st_size, datetime.fromtimestamp(st.st_mtime_ns // 1000 / 1e6, timezone.utc)
        if modified.tzinfo is None:
            modified = modified.replace(tzinfo=timezone.utc)
        return int(size), modified

    def download(self, share, path, dest):
        with self.smb.open_file(self._path(share, path), mode="rb", **self.nas) as src, open(dest, "wb") as dst:
            return _copy_hashed(src, dst)

    def copy(self, src_share, src_path, dst_share, dst_path):
        self.smb.makedirs(self._path(dst_share, dirname(dst_path)), exist_ok=True, **self.nas)
        with self.smb.open_file(self._path(src_share, src_path), mode="rb", **self.nas) as src, \
                self.smb.open_file(self._path(dst_share, dst_path), mode="wb", **self.nas) as dst:
            shutil.copyfileobj(src, dst, 1024 * 1024)

    def delete(self, share, path):
        self.smb.remove(self._path(share, path), **self.nas)

    def rename(self, share, path, dst_path):
        self.smb.makedirs(self._path(share, dirname(dst_path)), exist_ok=True, **self.nas)
        try:
            self.smb.replace(self._path(share, path), self._path(share, dst_path), **self.nas)
        except OSError as e:
            log.info("rename of %s not possible (%s); copying instead", path, e)
            self.copy(share, path, share, dst_path)
            self.delete(share, path)

    def remove_folder(self, share, folder):
        try:
            self.smb.rmdir(self._path(share, folder), **self.nas)
        except OSError:
            pass

    def put(self, share, path, data):
        self.smb.makedirs(self._path(share, dirname(path)), exist_ok=True, **self.nas)
        with self.smb.open_file(self._path(share, path), mode="wb", **self.nas) as dst:
            dst.write(data)

    def archive(self, share, path, folder):
        self.smb.makedirs(self._path(share, f"{dirname(path)}{folder}/"), exist_ok=True, **self.nas)
        dst_path = self.free_path(share, f"{dirname(path)}{folder}/{basename(path)}")
        try:
            self.smb.replace(self._path(share, path), self._path(share, dst_path), **self.nas)
        except OSError as e:
            log.info("rename of %s not possible (%s); copying instead", path, e)
            self.copy(share, path, share, dst_path)
            self.delete(share, path)
        return dst_path


def build_file_store(settings: Settings) -> FileStore:
    if settings.file_store == "nas":
        return NasFileStore(settings)
    if settings.file_store == "local":
        return LocalFileStore(settings.local_store_root)
    raise ValueError(f"unknown file store {settings.file_store!r}")


PASSED, PASSED_WITH_WARNINGS, FAILED, ERROR = "PASSED", "PASSED_WITH_WARNINGS", "FAILED", "ERROR"


@dataclass
class RuleOutcome:
    status: str
    failed_rules: list[str] = field(default_factory=list)
    warned_rules: list[str] = field(default_factory=list)
    error: Optional[str] = None
    rules_run: int = 1

    @property
    def passed(self) -> bool:
        return self.status in (PASSED, PASSED_WITH_WARNINGS)


class RuleEngine(ABC):
    @abstractmethod
    def run(self, conn, bindings: Sequence, run_params: dict, mode: str) -> RuleOutcome: ...


class CallableRuleEngine(RuleEngine):
    """Runs each bound GRE group/variant through `fn` and applies the validation mode."""

    def __init__(self, fn: Callable[..., list[dict]]):
        self.fn = fn

    def run(self, conn, bindings, run_params, mode):
        results: list[dict] = []
        try:
            for b in bindings:
                for r in self.fn(conn, b.gre_rule_group, b.gre_rule_variant, dict(run_params)):
                    if "rule_ref" not in r or "passed" not in r:
                        raise ValueError(f"rule engine returned an invalid result {r!r}")
                    results.append(r)
        except Exception as e:
            log.exception("rule engine technical failure")
            return RuleOutcome(ERROR, error=str(e))
        failed = [r["rule_ref"] for r in results if not r.get("passed")]
        warned = [r["rule_ref"] for r in results if r.get("passed") and r.get("warned")]
        if not failed:
            return RuleOutcome(PASSED_WITH_WARNINGS if warned else PASSED, warned_rules=warned, rules_run=len(results))
        if mode == "GATE":
            return RuleOutcome(FAILED, failed_rules=failed, warned_rules=warned, rules_run=len(results))
        return RuleOutcome(PASSED_WITH_WARNINGS, warned_rules=failed + warned, rules_run=len(results))


class NoRulesEngine(RuleEngine):
    """Passes everything."""

    def run(self, conn, bindings, run_params, mode):
        return RuleOutcome(PASSED)


def _import(ref: str, what: str):
    module, _, attr = ref.partition(":")
    if not module or not attr:
        raise ConfigError(f"{what} must be 'module:name', got {ref!r}")
    return getattr(importlib.import_module(module), attr)


def build_rule_engine(settings: Settings) -> RuleEngine:
    if settings.rule_engine == "none":
        return NoRulesEngine()
    if settings.rule_engine != "gre":
        return _import(settings.rule_engine, "RULE_ENGINE")()
    if not settings.gre_entrypoint:
        def missing(*_a, **_k):
            raise RuleEngineNotConfigured("GRE_ENTRYPOINT is not set (open question Q-12: GRE call mechanics)")
        return CallableRuleEngine(missing)
    return CallableRuleEngine(_import(settings.gre_entrypoint, "GRE_ENTRYPOINT"))


@dataclass
class Message:
    subject: str
    body: str
    recipients: list[str]


class Channel(ABC):
    @abstractmethod
    def send(self, msg: Message) -> None: ...


class LogChannel(Channel):
    """Writes emails to the log instead of sending them (local development, tests)."""

    def __init__(self):
        self.sent: list[Message] = []

    def send(self, msg):
        self.sent.append(msg)
        log.warning("EMAIL to=%s | %s | %s", msg.recipients, msg.subject, msg.body.replace("\n", " / "))


class AirflowEmailChannel(Channel):
    """Sends through the Airflow SMTP connection (`smtp_default`, as the DAGs' email tasks)."""

    def __init__(self, from_email: Optional[str] = None):
        self.from_email = from_email

    def send(self, msg):
        from airflow.providers.smtp.hooks.smtp import SmtpHook

        if not msg.recipients:
            log.warning("no recipients for %r; not sent", msg.subject)
            return
        with SmtpHook(smtp_conn_id="smtp_default") as hook:
            hook.send_email_smtp(to=msg.recipients, subject=msg.subject[:200], from_email=self.from_email,
                                 html_content="<pre>" + html.escape(msg.body) + "</pre>")


def build_channel(settings: Settings) -> Channel:
    if settings.notify_backend == "airflow":
        return AirflowEmailChannel(settings.notify_from_email)
    return LogChannel()
