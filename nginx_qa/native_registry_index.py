"""Bounded read-side index for legacy nginx-qa registry files.

The native executable streams JSON from an already opened descriptor. SQLite
holds only metadata and byte ranges of the exact source generation. This is
not an authoritative store or an authorization/validation cache. A changed
generation is rebuilt transactionally; a failed refresh never serves old data.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import threading
from typing import BinaryIO

SCANNER_ENV = "NGINX_QA_NATIVE_REGISTRY_SCANNER"
MAX_METADATA_BYTES = 64 * 1024
DEFAULT_VALUE_BYTES = 16 * 1024 * 1024
SCAN_TIMEOUT_SECONDS = 300


class NativeRegistryIndexError(RuntimeError):
    """Fixed diagnostic codes; do not disclose source payload or filenames."""


class _GenerationChanged(NativeRegistryIndexError):
    pass


def _open_source(path: Path) -> BinaryIO:
    """Open a source generation with delete/rename sharing on Windows."""
    if os.name != "nt":
        return path.open("rb")
    import ctypes
    from ctypes import wintypes
    import msvcrt

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    create_file = kernel32.CreateFileW
    create_file.argtypes = (
        wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, ctypes.c_void_p,
        wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE,
    )
    create_file.restype = wintypes.HANDLE
    handle = create_file(
        str(path.absolute()), 0x80000000,  # GENERIC_READ
        0x7,  # FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE
        None, 3, 0x80, None,  # OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL
    )
    if handle == ctypes.c_void_p(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    close_handle = kernel32.CloseHandle
    close_handle.argtypes = (wintypes.HANDLE,)
    close_handle.restype = wintypes.BOOL
    try:
        fd = msvcrt.open_osfhandle(handle, os.O_RDONLY | os.O_BINARY | os.O_NOINHERIT)
    except BaseException:
        close_handle(handle)
        raise
    try:
        return os.fdopen(fd, "rb")
    except BaseException:
        os.close(fd)
        raise


def _fingerprint(st):
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)


def _source_fingerprint(source: BinaryIO):
    if os.name != "nt":
        return _fingerprint(os.fstat(source.fileno()))

    # Windows pathname stat and CRT fstat can report different file IDs and
    # cached timestamps. Query the underlying NTFS handle for both sides of
    # the comparison, including the metadata change timestamp.
    import ctypes
    from ctypes import wintypes
    import msvcrt

    class FileInformation(ctypes.Structure):
        _fields_ = [
            ("attributes", wintypes.DWORD),
            ("created", wintypes.FILETIME),
            ("accessed", wintypes.FILETIME),
            ("written", wintypes.FILETIME),
            ("volume", wintypes.DWORD),
            ("size_high", wintypes.DWORD),
            ("size_low", wintypes.DWORD),
            ("links", wintypes.DWORD),
            ("index_high", wintypes.DWORD),
            ("index_low", wintypes.DWORD),
        ]

    class BasicInformation(ctypes.Structure):
        _fields_ = [
            ("created", ctypes.c_int64), ("accessed", ctypes.c_int64),
            ("written", ctypes.c_int64), ("changed", ctypes.c_int64),
            ("attributes", wintypes.DWORD),
        ]

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    get_info = kernel32.GetFileInformationByHandle
    get_info.argtypes = (wintypes.HANDLE, ctypes.POINTER(FileInformation))
    get_info.restype = wintypes.BOOL
    get_basic = kernel32.GetFileInformationByHandleEx
    get_basic.argtypes = (
        wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD,
    )
    get_basic.restype = wintypes.BOOL
    handle = msvcrt.get_osfhandle(source.fileno())
    info, basic = FileInformation(), BasicInformation()
    if not get_info(handle, ctypes.byref(info)):
        raise ctypes.WinError(ctypes.get_last_error())
    if not get_basic(handle, 0, ctypes.byref(basic), ctypes.sizeof(basic)):
        raise ctypes.WinError(ctypes.get_last_error())
    return (info.volume, (info.index_high << 32) | info.index_low,
            (info.size_high << 32) | info.size_low, basic.written, basic.changed)


def _assert_current(source: BinaryIO, path: Path, generation):
    try:
        if _source_fingerprint(source) != generation:
            raise _GenerationChanged("REGISTRY_GENERATION_CHANGED")
        if os.name == "nt":
            # Reopen by name to detect replacement, rather than comparing
            # pathname stat to metadata from the pinned handle.
            with _open_source(path) as current:
                observed = _source_fingerprint(current)
        else:
            observed = _fingerprint(path.stat())
        if observed != generation:
            raise _GenerationChanged("REGISTRY_GENERATION_CHANGED")
    except FileNotFoundError as exc:
        raise _GenerationChanged("REGISTRY_GENERATION_CHANGED") from exc


def _read_span(source, start, size, source_size, limit):
    if start < 0 or size <= 0 or start + size > source_size:
        raise NativeRegistryIndexError("REGISTRY_INDEX_RANGE_INVALID")
    if size > limit:
        raise NativeRegistryIndexError("REGISTRY_VALUE_TOO_LARGE")
    source.seek(start)
    raw = source.read(size)
    if len(raw) != size:
        raise _GenerationChanged("REGISTRY_GENERATION_CHANGED")
    try:
        return json.loads(raw)
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise NativeRegistryIndexError("REGISTRY_INDEX_VALUE_INVALID") from exc


def _encoded(value):
    return json.dumps(value, ensure_ascii=True, separators=(",", ":"), allow_nan=False)


class NativeRegistryIndex:
    """Process-local disk index; bounded metadata and selected-object reads.

    Build once per source fingerprint. New or replaced legacy documents are
    rescanned (O(file bytes), bounded RAM). Indexed queries do not read payload
    bytes. This must not be used by mutation, identity or authorization paths.
    """

    def __init__(self, executable: str | Path):
        self.executable = Path(executable)
        if not self.executable.is_absolute() or not self.executable.is_file():
            raise NativeRegistryIndexError("REGISTRY_SCANNER_UNAVAILABLE")
        self._lock = threading.RLock()
        try:
            self._temporary = tempfile.TemporaryDirectory(prefix="nginx-qa-registry-index-")
            self._db = sqlite3.connect(Path(self._temporary.name) / "index.sqlite", check_same_thread=False)
            self._db.execute("PRAGMA cache_size=-8192")
            self._db.execute("PRAGMA temp_store=FILE")
            self._db.executescript("""
                CREATE TABLE projects(
                    kind TEXT NOT NULL, seq INTEGER NOT NULL, project_key TEXT NOT NULL,
                    start INTEGER, size INTEGER, phone TEXT, name TEXT, current_sprint TEXT,
                    PRIMARY KEY(kind, seq), UNIQUE(kind, project_key)
                );
                CREATE TABLE sprints(
                    kind TEXT NOT NULL, project_seq INTEGER NOT NULL, seq INTEGER NOT NULL,
                    start INTEGER, size INTEGER, sprint_id TEXT, title TEXT, status TEXT,
                    PRIMARY KEY(kind, project_seq, seq)
                );
                CREATE TABLE checkpoints(
                    kind TEXT NOT NULL, project_seq INTEGER NOT NULL, seq INTEGER NOT NULL,
                    start INTEGER, size INTEGER, checkpoint_id TEXT, revision TEXT,
                    PRIMARY KEY(kind, project_seq, seq), UNIQUE(kind, project_seq, checkpoint_id)
                );
            """)
        except (OSError, sqlite3.Error) as exc:
            if hasattr(self, "_db"):
                self._db.close()
            if hasattr(self, "_temporary"):
                self._temporary.cleanup()
            raise NativeRegistryIndexError("REGISTRY_INDEX_UNAVAILABLE") from exc
        self._generations = {}
        self._closed = False

    def close(self):
        with self._lock:
            if not self._closed:
                self._closed = True
                self._db.close()
                self._temporary.cleanup()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def _clear(self, kind):
        for table in ("checkpoints", "sprints", "projects"):
            self._db.execute(f"DELETE FROM {table} WHERE kind=?", (kind,))

    def _refresh(self, kind, path):
        if kind not in {"config", "history"}:
            raise ValueError("invalid index kind")
        path = Path(path)
        # Cache identity includes path, not merely filesystem stat fields.
        for _ in range(3):
            try:
                try:
                    source = _open_source(path)
                except FileNotFoundError:
                    if path.exists():
                        continue
                    generation = (str(path.absolute()), None)
                    if self._generations.get(kind) != generation:
                        with self._db:
                            self._clear(kind)
                        self._generations[kind] = generation
                    return
                with source:
                    stat = _source_fingerprint(source)
                    generation = (str(path.absolute()), stat)
                    _assert_current(source, path, stat)
                    if self._generations.get(kind) == generation:
                        return
                    with tempfile.TemporaryFile(dir=self._temporary.name) as ranges:
                        try:
                            result = subprocess.run(
                                [str(self.executable), kind], stdin=source, stdout=ranges,
                                stderr=subprocess.DEVNULL, check=False,
                                timeout=SCAN_TIMEOUT_SECONDS,
                            )
                        except (OSError, subprocess.TimeoutExpired) as exc:
                            raise NativeRegistryIndexError("REGISTRY_SCANNER_FAILED") from exc
                        if result.returncode:
                            raise NativeRegistryIndexError("REGISTRY_SCAN_INVALID")
                        _assert_current(source, path, stat)
                        ranges.seek(0)
                        with self._db:
                            self._clear(kind)
                            self._ingest(kind, ranges, source, stat[2])
                            _assert_current(source, path, stat)
                        self._generations[kind] = generation
                    return
            except _GenerationChanged:
                continue
            except (OSError, sqlite3.Error, UnicodeError, ValueError, OverflowError) as exc:
                raise NativeRegistryIndexError("REGISTRY_INDEX_FAILED") from exc
        raise _GenerationChanged("REGISTRY_GENERATION_CHANGED")

    def _ingest(self, kind, ranges, source, source_size):
        # The scanner writes a fixed-width protocol. Limit even a faulty native
        # executable's line length. All SQL column names use closed mappings.
        columns = {
            "F": {"project_phone": "phone", "project_name": "name", "current_sprint_id": "current_sprint"},
            "T": {"id": "sprint_id", "title": "title", "status": "status"},
            "V": {"checkpoint_id": "checkpoint_id", "execution_revision": "revision"},
        }
        tables = {"F": "projects", "T": "sprints", "V": "checkpoints"}
        ended = False
        while raw := ranges.readline(512):
            if ended or not raw.endswith(b"\n"):
                raise NativeRegistryIndexError("REGISTRY_INDEX_PROTOCOL_INVALID")
            parts = raw.decode("ascii").split()
            op = parts[0] if parts else ""
            if op == "END":
                if len(parts) != 2 or int(parts[1]) != source_size:
                    raise NativeRegistryIndexError("REGISTRY_INDEX_PROTOCOL_INVALID")
                ended = True
                continue
            if len(parts) != (6 if op in columns else 5):
                raise NativeRegistryIndexError("REGISTRY_INDEX_PROTOCOL_INVALID")
            project, item = int(parts[1]), int(parts[2])
            start, size = int(parts[-2]), int(parts[-1])
            if min(project, item, start, size) < 0 or start + size > source_size:
                raise NativeRegistryIndexError("REGISTRY_INDEX_PROTOCOL_INVALID")
            if op == "P":
                key = _read_span(source, start, size, source_size, MAX_METADATA_BYTES)
                if not isinstance(key, str):
                    raise NativeRegistryIndexError("REGISTRY_INDEX_KEY_INVALID")
                self._db.execute("INSERT INTO projects(kind,seq,project_key) VALUES(?,?,?)", (kind, project, key))
            elif op in {"S", "K"}:
                table = "sprints" if op == "S" else "checkpoints"
                self._db.execute(f"INSERT INTO {table}(kind,project_seq,seq) VALUES(?,?,?)", (kind, project, item))
            elif op in {"R", "L", "C"}:
                table = {"R": "projects", "L": "sprints", "C": "checkpoints"}[op]
                clause, keys = ("kind=? AND seq=?", (kind, project)) if op == "R" else (
                    "kind=? AND project_seq=? AND seq=?", (kind, project, item))
                if size == 0:
                    raise NativeRegistryIndexError("REGISTRY_INDEX_RANGE_INVALID")
                if self._db.execute(f"UPDATE {table} SET start=?,size=? WHERE {clause}",
                                    (start, size, *keys)).rowcount != 1:
                    raise NativeRegistryIndexError("REGISTRY_INDEX_PROTOCOL_INVALID")
            elif op in columns and parts[3] in columns[op]:
                column, table = columns[op][parts[3]], tables[op]
                value = _read_span(source, start, size, source_size, MAX_METADATA_BYTES)
                if isinstance(value, (list, dict)):
                    raise NativeRegistryIndexError("REGISTRY_METADATA_NOT_SCALAR")
                clause, keys = ("kind=? AND seq=?", (kind, project)) if op == "F" else (
                    "kind=? AND project_seq=? AND seq=?", (kind, project, item))
                if self._db.execute(f"UPDATE {table} SET {column}=? WHERE {clause}",
                                    (_encoded(value), *keys)).rowcount != 1:
                    raise NativeRegistryIndexError("REGISTRY_INDEX_PROTOCOL_INVALID")
            else:
                raise NativeRegistryIndexError("REGISTRY_INDEX_PROTOCOL_INVALID")
        if not ended:
            raise NativeRegistryIndexError("REGISTRY_INDEX_PROTOCOL_INVALID")

    @staticmethod
    def _decoded(value):
        return json.loads(value) if value is not None else None

    def catalog(self, config_path, history_path):
        """Compatible legacy execution catalog, excluding managed runtimes."""
        with self._lock:
            self._refresh("config", config_path)
            self._refresh("history", history_path)
            projects = []
            for key, phone, name in self._db.execute(
                "SELECT project_key,phone,name FROM projects WHERE kind='config' ORDER BY seq"
            ):
                project_id = str(self._decoded(phone) or "")
                if not project_id:
                    continue
                sprints = [
                    {"sprint_id": self._decoded(sid), "title": self._decoded(title), "status": self._decoded(status)}
                    for sid, title, status in self._db.execute("""
                        SELECT s.sprint_id,s.title,s.status FROM sprints s
                        JOIN projects p ON p.kind=s.kind AND p.seq=s.project_seq
                        WHERE p.kind='history' AND p.project_key=? ORDER BY s.seq
                    """, (key,))
                ]
                projects.append({"project_id": project_id, "name": self._decoded(name) or project_id, "sprints": sprints})
            return projects

    def _selected(self, kind, path, statement, params, max_bytes):
        if type(max_bytes) is not int or not 1 <= max_bytes <= DEFAULT_VALUE_BYTES:
            raise ValueError("invalid selected-value byte budget")
        path = Path(path)
        with self._lock:
            for _ in range(3):
                self._refresh(kind, path)
                row = self._db.execute(statement, params).fetchone()
                if row is None:
                    return None
                expected = self._generations[kind][1]
                try:
                    with _open_source(path) as source:
                        _assert_current(source, path, expected)
                        value = _read_span(source, *row, expected[2], max_bytes)
                        _assert_current(source, path, expected)
                        return value
                except (_GenerationChanged, FileNotFoundError):
                    continue
            raise _GenerationChanged("REGISTRY_GENERATION_CHANGED")

    def read_project(self, kind, path, project_key, *, max_bytes=DEFAULT_VALUE_BYTES):
        """Read only one exact project, failing before allocating an oversized value."""
        return self._selected(kind, path, "SELECT start,size FROM projects WHERE kind=? AND project_key=?",
                              (kind, project_key), max_bytes)

    def read_sprint(self, history_path, project_key, sprint_id, *, max_bytes=DEFAULT_VALUE_BYTES):
        """Read a selected archived sprint by exact registry key and ID.

        The caller must independently resolve the canonical project and enforce
        the existing authorization policy. This is a bounded storage primitive.
        """
        return self._selected("history", history_path, """
            SELECT s.start,s.size FROM sprints s
            JOIN projects p ON p.kind=s.kind AND p.seq=s.project_seq
            WHERE s.kind='history' AND p.project_key=? AND s.sprint_id=?
            ORDER BY s.seq LIMIT 1
        """, (project_key, _encoded(sprint_id)), max_bytes)

    def read_checkpoint(self, config_path, project_key, checkpoint_id, *, max_bytes=DEFAULT_VALUE_BYTES):
        """Read and validate one saved checkpoint, never its entire parent state.

        This validates the selected payload, not the complete historical ledger.
        It is not a replacement for existing execution/authorization validation.
        """
        checkpoint = self._selected("config", config_path, """
            SELECT c.start,c.size FROM checkpoints c
            JOIN projects p ON p.kind=c.kind AND p.seq=c.project_seq
            WHERE c.kind='config' AND p.project_key=? AND c.checkpoint_id=?
        """, (project_key, _encoded(checkpoint_id)), max_bytes)
        if checkpoint is not None:
            from .execution_observability import _checkpoint_digest
            if (not isinstance(checkpoint, dict) or checkpoint.get("checkpoint_id") != checkpoint_id
                    or "snapshot" not in checkpoint or
                    _checkpoint_digest(checkpoint["snapshot"]) != checkpoint.get("snapshot_sha256")):
                raise NativeRegistryIndexError("REGISTRY_CHECKPOINT_DIGEST_INVALID")
        return checkpoint
