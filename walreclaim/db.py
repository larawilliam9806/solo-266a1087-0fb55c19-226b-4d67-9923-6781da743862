"""SQLite access and read-snapshot migration for the WAL reclamation app.

Three kinds of connections are used:

* Short-lived write connections (one per request) for inserting or correcting
  equipment readings.  They commit and close immediately.
* A single shared *read handle* per (report scope, data version).  A read
  handle owns one connection with one long-lived read transaction that pins
  the WAL frames it needs.  Several report pages opened against the same scope
  while no write committed into that scope share the same handle, so opening
  more reports does not add more long-lived read transactions.  Each report
  keeps its own token/link; only the underlying transaction is pooled.
* Connections to standalone snapshot files used after a report is migrated.

Scope versions
--------------
The ``scope_versions`` table stores one monotonically increasing counter per
report scope (``all`` and ``eq:<id>``).  Every committed write bumps the
scopes whose rows it can affect.  A report pins the version that is current
when it opens.  New reports opened after a write commits get a fresh handle
(and therefore the new data), while already-open reports stay on the old
handle and keep paging through the rows, row count and ordering as of open.
Writes to other equipment only bump that equipment's scope, so a single
equipment report keeps reusing its handle.

Read handles are reference counted.  The last report using a handle releases
it -- either by closing or by a *successful* migration.  A failed migration
leaves the report (and the shared handle) untouched, and paging of every other
report sharing that handle continues throughout.
"""

from __future__ import annotations

import os
import re
import sqlite3
import tempfile
import threading
import time
import urllib.parse
import uuid
from pathlib import Path

TOKEN_RE = re.compile(r"^[0-9a-f]{32}$")

# Rows per report page.  Deliberately small so paging is exercised.
PAGE_SIZE = 20

# Default number of rows copied per batch during export.  The read handle is
# only borrowed for the duration of one batch, so page views keep being served
# while a migration is in progress.
BATCH_SIZE = 200

SCHEMA = """
CREATE TABLE IF NOT EXISTS equipment (
    id          INTEGER PRIMARY KEY,
    code        TEXT    NOT NULL UNIQUE,
    name        TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS readings (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    equipment_id  INTEGER NOT NULL REFERENCES equipment(id),
    value         REAL    NOT NULL,
    unit          TEXT    NOT NULL DEFAULT '',
    taken_at      TEXT    NOT NULL,
    note          TEXT    NOT NULL DEFAULT '',
    recorded_by   TEXT    NOT NULL DEFAULT '',
    created_at    TEXT    NOT NULL,
    corrected_at  TEXT
);

CREATE INDEX IF NOT EXISTS idx_readings_equipment_taken
    ON readings (equipment_id, taken_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_readings_taken
    ON readings (taken_at DESC, id DESC);

-- Per-scope commit counters.  A write commits the data change and the version
-- bump together, so a report always sees a consistent (rows, version) pair.
CREATE TABLE IF NOT EXISTS scope_versions (
    scope   TEXT PRIMARY KEY,
    version INTEGER NOT NULL
);
"""

SNAPSHOT_SCHEMA = """
CREATE TABLE IF NOT EXISTS snapshot_meta (
    key    TEXT PRIMARY KEY,
    value  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS snapshot_rows (
    position      INTEGER PRIMARY KEY,
    id            INTEGER NOT NULL,
    code          TEXT NOT NULL,
    name          TEXT NOT NULL,
    value         REAL    NOT NULL,
    unit          TEXT    NOT NULL,
    taken_at      TEXT    NOT NULL,
    note          TEXT    NOT NULL,
    recorded_by   TEXT    NOT NULL,
    corrected_at  TEXT
);
"""

REPORT_ROW_COLUMNS = (
    "id",
    "code",
    "name",
    "value",
    "unit",
    "taken_at",
    "note",
    "recorded_by",
    "corrected_at",
)


class MigrationError(RuntimeError):
    """Raised when a read snapshot could not be migrated out."""


class SessionGone(LookupError):
    """Raised when a report token no longer refers to a live session."""


def utcnow() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def utcnow_from_epoch(epoch: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(epoch))


def snapshot_uri(path: Path, *, mode: str = "ro") -> str:
    """Build a SQLite URI for a snapshot file, safe for odd directory names."""
    quoted = urllib.parse.quote(path.as_posix(), safe="/")
    return f"file:{quoted}?mode={mode}"


def normalise_timestamp(raw: str) -> str:
    """Accept ``YYYY-MM-DDTHH:MM`` (datetime-local) or ISO text; store UTC."""
    text = (raw or "").strip()
    if not text:
        raise ValueError("时间不能为空")
    text = text.replace(" ", "T")
    if text.endswith("Z"):
        return text
    if len(text) == 16:  # 2026-11-29T14:30
        return text + ":00Z"
    if len(text) == 19:  # 2026-11-29T14:30:00
        return text + "Z"
    return text


def scope_for_equipment(equipment_id: int) -> str:
    return f"eq:{int(equipment_id)}"


class ReadHandle:
    """One pinned read transaction shared by every report on the same key.

    The key is ``(scope, version)``.  All borrowing sessions run their reads
    through :meth:`execute_read`, which serialises access to the single
    SQLite connection (SQLite connections are not safe for concurrent use).
    The handle stays open until its reference count drops to zero.
    """

    def __init__(self, store: "Store", scope: str, handle_id: int):
        self.store = store
        self.scope = scope
        self.version = 0
        self.handle_id = handle_id
        self.refcount = 0
        self._lock = threading.RLock()
        self.conn: sqlite3.Connection | None = None

    # -- lifecycle ---------------------------------------------------------

    def open(self) -> None:
        """Begin the read transaction and read the scope version atomically.

        The version is read *inside* this transaction, so the pool key always
        matches the rows this snapshot actually contains -- even if a write
        commits while the report is being opened.
        """
        conn = self.store.connect()
        try:
            conn.execute("BEGIN")
            # The first read establishes the snapshot; SQLite then pins the
            # WAL frames this transaction needs.
            conn.execute("SELECT COUNT(*) FROM equipment").fetchone()
            self.version = self.store._scope_version(conn, self.scope)
        except BaseException:
            conn.close()
            raise
        self.conn = conn

    def close(self) -> None:
        """Commit the read transaction and close the connection. Idempotent."""
        with self._lock:
            conn, self.conn = self.conn, None
            if conn is None:
                return
            try:
                conn.execute("COMMIT")
            except sqlite3.Error:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
            finally:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass

    @property
    def closed(self) -> bool:
        return self.conn is None

    # -- reads -------------------------------------------------------------

    def execute_read(self, fn):
        """Run ``fn(conn)`` against the pinned connection, serialised.

        Raises ``SessionGone`` if the handle has already been released.
        """
        with self._lock:
            if self.conn is None:
                raise SessionGone("共享读事务已释放")
            return fn(self.conn)


class Store:
    """Owns the database, the export directory and pinned report sessions."""

    def __init__(
        self,
        db_path: str | Path,
        export_dir: str | Path | None = None,
        *,
        batch_size: int = BATCH_SIZE,
        batch_delay: float = 0.0,
        simulate_export_failure: bool = False,
    ):
        self.db_path = Path(db_path).resolve()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        if export_dir is None:
            export_dir = self.db_path.parent / "exports"
        self.export_dir = Path(export_dir).resolve()
        self.export_dir.mkdir(parents=True, exist_ok=True)
        self.batch_size = max(1, int(batch_size))
        self.batch_delay = max(0.0, float(batch_delay))
        self.simulate_export_failure = bool(simulate_export_failure)
        self._lock = threading.RLock()
        self._sessions: dict[str, ReportSession] = {}
        # Pool of pinned read transactions keyed by (scope, scope version).
        self._handles: dict[tuple[str, int], ReadHandle] = {}
        self._next_handle_id = 1
        # A long-lived idle connection mirrors a server process that keeps the
        # database open.  Without it SQLite would delete the WAL file as soon
        # as the last short-lived connection closes, making WAL growth
        # invisible; the truncate action is still the only thing that
        # reclaims space while readers are around.
        self._holder: sqlite3.Connection | None = None

    # -- connections -------------------------------------------------------

    def connect(self, *, timeout: float = 5.0) -> sqlite3.Connection:
        conn = sqlite3.connect(
            str(self.db_path),
            timeout=timeout,
            isolation_level=None,  # explicit BEGIN/COMMIT only
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 5000")
        # Checkpointing is the operator's explicit action on the maintenance
        # page; leaving it off lets WAL growth be observed and reclaimed.
        conn.execute("PRAGMA wal_autocheckpoint = 0")
        return conn

    # -- schema / bootstrap ------------------------------------------------

    def initialise(self) -> None:
        conn = self.connect()
        try:
            mode = conn.execute("PRAGMA journal_mode = WAL").fetchone()[0]
            if str(mode).lower() != "wal":
                raise RuntimeError(f"could not enable WAL journal mode (got {mode!r})")
            conn.executescript(SCHEMA)
            # Every known scope starts at version 1 on a fresh database.
            conn.execute(
                "INSERT OR IGNORE INTO scope_versions(scope, version) "
                "VALUES ('all', 1)"
            )
            for row in conn.execute("SELECT id FROM equipment"):
                conn.execute(
                    "INSERT OR IGNORE INTO scope_versions(scope, version) "
                    "VALUES (?, 1)",
                    (scope_for_equipment(row[0]),),
                )
        finally:
            conn.close()
        with self._lock:
            if self._holder is None:
                holder = self.connect()
                # Touch the file so this connection is genuinely open; WAL
                # files are only removed when the last connection closes.
                holder.execute("SELECT COUNT(*) FROM sqlite_master").fetchone()
                self._holder = holder

    def close(self) -> None:
        self.close_all()
        with self._lock:
            holder, self._holder = self._holder, None
        if holder is not None:
            holder.close()

    def seed_demo_data(self, reading_count: int = 800) -> None:
        """Populate demo equipment/readings once, so the page is usable."""
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            if conn.execute("SELECT COUNT(*) FROM equipment").fetchone()[0]:
                conn.execute("COMMIT")
                return
            equipment = [
                ("P-101", "进料泵"),
                ("P-102", "循环泵"),
                ("V-201", "储罐"),
                ("HX-301", "换热器"),
                ("C-401", "压缩机"),
            ]
            conn.executemany(
                "INSERT INTO equipment (code, name) VALUES (?, ?)", equipment
            )
            ids = [r[0] for r in conn.execute("SELECT id FROM equipment ORDER BY id")]
            base = time.mktime(
                time.strptime("2026-11-01 00:00:00", "%Y-%m-%d %H:%M:%S")
            )
            rows = []
            for i in range(reading_count):
                ts = time.strftime(
                    "%Y-%m-%dT%H:%M:%SZ", time.gmtime(base + i * 137)
                )
                rows.append(
                    (
                        ids[i % len(ids)],
                        round(20 + (i * 37 % 1000) / 10.0, 2),
                        "bar" if i % 2 else "°C",
                        ts,
                        "",
                        "seed",
                        utcnow(),
                    )
                )
            conn.executemany(
                "INSERT INTO readings "
                "(equipment_id, value, unit, taken_at, note, recorded_by, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                rows,
            )
            # Seed data is the first committed content of every scope.
            conn.execute(
                "INSERT OR IGNORE INTO scope_versions(scope, version) "
                "VALUES ('all', 1)"
            )
            for eq_id in ids:
                conn.execute(
                    "INSERT OR IGNORE INTO scope_versions(scope, version) "
                    "VALUES (?, 1)",
                    (scope_for_equipment(eq_id),),
                )
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    # -- scope versions ----------------------------------------------------

    def _scopes_for_equipment(self, equipment_ids) -> list[str]:
        scopes = ["all"]
        for eq_id in dict.fromkeys(int(e) for e in equipment_ids):
            scopes.append(scope_for_equipment(eq_id))
        return scopes

    def _scope_version(self, conn: sqlite3.Connection, scope: str) -> int:
        row = conn.execute(
            "SELECT version FROM scope_versions WHERE scope = ?", (scope,)
        ).fetchone()
        # A scope row is created at initialise/seed time; fall back to 1 for
        # databases created before the version table existed.
        return int(row[0]) if row is not None else 1

    def _bump_versions_in_tx(
        self, conn: sqlite3.Connection, equipment_ids
    ) -> None:
        """Increment scope versions inside the caller's open transaction.

        The data change and the version increment commit together, so a report
        can never observe the new rows while still reading the old version.
        """
        for scope in self._scopes_for_equipment(equipment_ids):
            conn.execute(
                "INSERT INTO scope_versions(scope, version) VALUES (?, 1) "
                "ON CONFLICT(scope) DO UPDATE SET version = version + 1",
                (scope,),
            )

    # -- short-lived read / write operations -------------------------------

    def list_equipment(self) -> list[dict]:
        conn = self.connect()
        try:
            return [
                dict(r)
                for r in conn.execute(
                    "SELECT id, code, name FROM equipment ORDER BY id"
                )
            ]
        finally:
            conn.close()

    def get_equipment(self, equipment_id: int) -> dict | None:
        conn = self.connect()
        try:
            row = conn.execute(
                "SELECT id, code, name FROM equipment WHERE id = ?",
                (equipment_id,),
            ).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()

    def get_reading(self, reading_id: int) -> dict | None:
        conn = self.connect()
        try:
            row = conn.execute(
                "SELECT r.id, r.equipment_id, e.code, e.name, r.value, r.unit, "
                "r.taken_at, r.note, r.recorded_by, r.created_at, r.corrected_at "
                "FROM readings r JOIN equipment e ON e.id = r.equipment_id "
                "WHERE r.id = ?",
                (reading_id,),
            ).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()

    def add_reading(
        self,
        *,
        equipment_id: int,
        value: float,
        unit: str,
        taken_at: str,
        note: str,
        recorded_by: str,
    ) -> int:
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                "INSERT INTO readings "
                "(equipment_id, value, unit, taken_at, note, recorded_by, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (equipment_id, value, unit, taken_at, note, recorded_by, utcnow()),
            )
            new_id = int(cur.lastrowid)
            # Version bump rides the same commit as the new reading.
            self._bump_versions_in_tx(conn, [equipment_id])
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        return new_id

    def correct_reading(
        self,
        *,
        reading_id: int,
        value: float | None,
        unit: str | None,
        taken_at: str | None,
        note: str | None,
    ) -> bool:
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            current = conn.execute(
                "SELECT equipment_id, value, unit, taken_at, note "
                "FROM readings WHERE id = ?",
                (reading_id,),
            ).fetchone()
            if current is None:
                conn.execute("ROLLBACK")
                return False
            equipment_id = int(current[0])
            new = (
                current[1] if value is None else value,
                current[2] if unit is None else unit,
                current[3] if taken_at is None else taken_at,
                current[4] if note is None else note,
            )
            conn.execute(
                "UPDATE readings SET value = ?, unit = ?, taken_at = ?, note = ?, "
                "corrected_at = ? WHERE id = ?",
                (*new, utcnow(), reading_id),
            )
            # Version bump rides the same commit as the correction.
            self._bump_versions_in_tx(conn, [equipment_id])
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        return True

    def bulk_grow_readings(self, count: int) -> int:
        """Demo helper: insert a batch of readings without checkpointing.

        Returns the number of rows inserted.  The version bump is committed in
        the same transaction as the data, so reports opened afterwards see the
        new rows while already-open reports keep their old snapshot.
        """
        equipment = self.list_equipment()
        if not equipment:
            return 0
        count = min(2000, max(1, int(count)))
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            now = utcnow()
            rows = []
            touched: list[int] = []
            for i in range(count):
                eq = equipment[i % len(equipment)]
                touched.append(eq["id"])
                rows.append(
                    (
                        eq["id"],
                        round(20 + (i * 13 % 997) / 7.0, 2),
                        "bar",
                        now,
                        "WAL 压测",
                        "demo",
                        now,
                    )
                )
            conn.executemany(
                "INSERT INTO readings "
                "(equipment_id, value, unit, taken_at, note, recorded_by, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                rows,
            )
            # Version bump rides the same commit as the batch of readings.
            self._bump_versions_in_tx(conn, touched)
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        return count

    # -- WAL maintenance ---------------------------------------------------

    def wal_state(self) -> dict:
        db = str(self.db_path)
        wal = db + "-wal"
        shm = db + "-shm"

        def size(path: str) -> int:
            try:
                return os.path.getsize(path)
            except OSError:
                return 0

        return {
            "db_bytes": size(db),
            "wal_bytes": size(wal),
            "shm_bytes": size(shm),
        }

    def checkpoint_truncate(self) -> dict:
        """Run a TRUNCATE checkpoint; never blocks waiting for readers.

        SQLite reports ``(busy, log_frames, checkpointed_frames)``.  A busy
        result means some reader still pins frames, so the WAL cannot be
        truncated yet.  ``busy_timeout`` is forced to zero on this connection:
        a truncate that cannot obtain the WAL locks because a read transaction
        is active then returns busy immediately instead of waiting out the
        default 5 s timeout on every maintenance request.
        """
        conn = self.connect()
        try:
            conn.execute("PRAGMA busy_timeout = 0")
            busy, log_frames, checkpointed = conn.execute(
                "PRAGMA wal_checkpoint(TRUNCATE)"
            ).fetchone()
        finally:
            conn.close()
        busy = bool(busy)
        wal_bytes = self.wal_state()["wal_bytes"]
        return {
            "busy": busy,
            "log_frames": int(log_frames),
            "checkpointed_frames": int(checkpointed),
            "wal_bytes": wal_bytes,
            "truncated": (not busy) and int(log_frames) == 0 and wal_bytes == 0,
        }

    # -- shared read handle pool -------------------------------------------

    def _acquire_read_handle(self, scope: str) -> ReadHandle:
        """Return a shared handle for the scope's current snapshot.

        The version probe and the handle lookup/creation both happen under the
        pool lock.  A handle's transaction is opened while holding that lock,
        so two reports opening the same scope while no write commits are
        serialised onto the same key and share one transaction; a write that
        commits in between bumps the version and forces a new handle.  Because
        each handle reads its own version inside its own read transaction, the
        pool key and the pinned snapshot can never disagree.
        """
        with self._lock:
            probe = self.connect()
            try:
                version = self._scope_version(probe, scope)
            finally:
                probe.close()

            handle = self._handles.get((scope, version))
            if handle is not None and not handle.closed:
                handle.refcount += 1
                return handle

            handle = ReadHandle(self, scope, self._next_handle_id)
            self._next_handle_id += 1
            try:
                handle.open()
            except BaseException:
                # Never register a handle whose transaction failed to start.
                raise
            # Re-read the version from inside the new transaction: it is the
            # authoritative key for the snapshot this handle actually pinned.
            key = (scope, handle.version)
            existing = self._handles.get(key)
            if existing is not None and not existing.closed:
                # Lost a race for the same snapshot: discard the duplicate and
                # share the winner.
                handle.close()
                existing.refcount += 1
                return existing
            self._handles[key] = handle
            handle.refcount += 1
            return handle

    def _release_read_handle(self, handle: ReadHandle) -> None:
        """Drop one reference; the last reference closes the transaction."""
        with self._lock:
            handle.refcount -= 1
            if handle.refcount > 0:
                return
            existing = self._handles.pop((handle.scope, handle.version), None)
        # Close outside the pool lock so a slow SQLite COMMIT never blocks
        # reports opening on other scopes/versions.
        if existing is handle:
            handle.close()

    def read_handle_count(self) -> int:
        """Number of read transactions actually pinned against the WAL."""
        with self._lock:
            return len(self._handles)

    # -- pinned report sessions --------------------------------------------

    def open_report(self, scope: str) -> "ReportSession":
        equipment_id = None
        if scope not in ("", "all"):
            m = re.fullmatch(r"eq:(\d+)", scope)
            if not m:
                raise ValueError("未知的报表范围")
            equipment_id = int(m.group(1))
            equipment = self.get_equipment(equipment_id)
            if equipment is None:
                raise ValueError("设备不存在")
            scope_name = scope_for_equipment(equipment_id)
            title = f"{equipment['code']} {equipment['name']} · 设备读数"
        else:
            scope_name = "all"
            title = "全部读数"

        # The handle reads the scope version inside its own read transaction,
        # so the pinned snapshot and the pool key can never disagree.  Any
        # write that commits afterwards bumps the version and therefore cannot
        # join this report's shared transaction.
        handle = self._acquire_read_handle(scope_name)
        session = ReportSession(
            self,
            equipment_id=equipment_id,
            scope=scope_name,
            title=title,
            handle=handle,
        )
        try:
            session.begin()
        except BaseException:
            self._release_read_handle(handle)
            raise
        with self._lock:
            self._sessions[session.token] = session
        return session

    def get_session(self, token: str) -> "ReportSession | None":
        """Look up a live session, restoring a migrated one from disk."""
        if not TOKEN_RE.fullmatch(token or ""):
            return None
        with self._lock:
            session = self._sessions.get(token)
            if session is not None:
                return session
        restored = ReportSession.restore(self, token)
        if restored is None:
            return None
        with self._lock:
            # Another request may have restored it concurrently.
            return self._sessions.setdefault(token, restored)

    def require_session(self, token: str) -> "ReportSession":
        session = self.get_session(token)
        if session is None:
            raise SessionGone(token)
        return session

    def drop_session(self, token: str) -> "ReportSession | None":
        with self._lock:
            session = self._sessions.pop(token, None)
        if session is not None:
            session.close()
        return session

    def live_sessions(self) -> list[dict]:
        with self._lock:
            sessions = list(self._sessions.values())
        return [s.describe() for s in sessions]

    def open_pin_count(self) -> int:
        """Count of read transactions physically held open (the shared pool)."""
        return self.read_handle_count()

    def close_all(self) -> None:
        with self._lock:
            sessions = list(self._sessions.values())
            self._sessions.clear()
        for session in sessions:
            session.close()
        with self._lock:
            handles = list(self._handles.values())
            self._handles.clear()
        for handle in handles:
            handle.close()


class ReportSession:
    """One open report page, backed by a shared pinned read transaction.

    A session borrows a :class:`ReadHandle` for its whole pre-migration life.
    Many sessions may borrow the same handle; each keeps its own token, title,
    row count and link.  Reads and the migration copy go through the handle,
    which serialises access to the underlying SQLite connection.  On close or
    successful migration the session returns its reference; the read
    transaction itself is only closed when the last borrower does so.
    """

    def __init__(
        self,
        store: Store,
        *,
        equipment_id: int | None,
        title: str,
        scope: str = "all",
        token: str | None = None,
        opened_at: str | None = None,
        handle: ReadHandle | None = None,
    ):
        self.store = store
        self.equipment_id = equipment_id
        self.scope = scope
        self.title = title
        self.token = token or uuid.uuid4().hex
        self.opened_at = opened_at or utcnow()
        self.handle: ReadHandle | None = handle
        self.total_rows = 0
        self.snapshot_path: Path | None = None
        self.exported_at: str | None = None
        self.migrating = False
        self.last_error: str | None = None
        self._closed = False
        self._lock = threading.RLock()

    # -- lifecycle ---------------------------------------------------------

    def begin(self) -> None:
        with self._lock:
            if self.handle is None or self.snapshot_path is not None:
                return
            # Pin the row count as of this snapshot; later writes never change it.
            self.total_rows = self.handle.execute_read(
                lambda conn: self._count(conn)
            )
            self._closed = False

    def describe(self) -> dict:
        handle = self.handle
        return {
            "token": self.token,
            "title": self.title,
            "opened_at": self.opened_at,
            "total_rows": self.total_rows,
            "in_tx": self.in_tx,
            "migrated": self.snapshot_path is not None,
            "snapshot_path": str(self.snapshot_path) if self.snapshot_path else None,
            "exported_at": self.exported_at,
            "migrating": self.migrating,
            "scope": self.scope,
            "handle_id": handle.handle_id if handle is not None else None,
            "shared_refcount": handle.refcount if handle is not None else 0,
        }

    def close(self) -> None:
        """Return the borrowed read transaction.  Idempotent."""
        with self._lock:
            self._closed = True
            handle, self.handle = self.handle, None
        if handle is not None:
            self.store._release_read_handle(handle)

    @property
    def in_tx(self) -> bool:
        return self.handle is not None and not self.handle.closed

    @property
    def available(self) -> bool:
        return self.in_tx or self.snapshot_path is not None

    # -- reads -------------------------------------------------------------

    def _count(self, conn: sqlite3.Connection) -> int:
        if self.equipment_id is None:
            return int(conn.execute("SELECT COUNT(*) FROM readings").fetchone()[0])
        return int(
            conn.execute(
                "SELECT COUNT(*) FROM readings WHERE equipment_id = ?",
                (self.equipment_id,),
            ).fetchone()[0]
        )

    def _select(self, conn: sqlite3.Connection, offset: int, limit: int) -> list[dict]:
        if self.equipment_id is None:
            sql = (
                "SELECT r.id AS id, e.code AS code, e.name AS name, "
                "r.value AS value, r.unit AS unit, r.taken_at AS taken_at, "
                "r.note AS note, r.recorded_by AS recorded_by, "
                "r.corrected_at AS corrected_at "
                "FROM readings r JOIN equipment e ON e.id = r.equipment_id "
                "ORDER BY r.taken_at DESC, r.id DESC LIMIT ? OFFSET ?"
            )
            params: tuple = (limit, offset)
        else:
            sql = (
                "SELECT r.id AS id, e.code AS code, e.name AS name, "
                "r.value AS value, r.unit AS unit, r.taken_at AS taken_at, "
                "r.note AS note, r.recorded_by AS recorded_by, "
                "r.corrected_at AS corrected_at "
                "FROM readings r JOIN equipment e ON e.id = r.equipment_id "
                "WHERE r.equipment_id = ? "
                "ORDER BY r.taken_at DESC, r.id DESC LIMIT ? OFFSET ?"
            )
            params = (self.equipment_id, limit, offset)
        rows = conn.execute(sql, params).fetchall()
        return [{key: row[key] for key in REPORT_ROW_COLUMNS} for row in rows]

    def page(self, page_no: int) -> dict:
        """Return one page from the pinned snapshot.

        Before migration rows come from the shared pinned transaction (so
        pages that were never fetched still show data as of report open).
        Afterwards they come from the exported snapshot file.  The handle is
        only borrowed for the read itself, so paging and migration of other
        reports can interleave freely.
        """
        pages = max(1, (self.total_rows + PAGE_SIZE - 1) // PAGE_SIZE)
        page_no = min(max(1, int(page_no)), pages)
        offset = (page_no - 1) * PAGE_SIZE
        with self._lock:
            handle = self.handle
            snapshot_path = self.snapshot_path
            if handle is not None:
                rows = handle.execute_read(
                    lambda conn: self._select(conn, offset, PAGE_SIZE)
                )
            elif snapshot_path is not None:
                rows = self._read_snapshot(offset, PAGE_SIZE)
            else:
                raise SessionGone(self.token)
            total = self.total_rows
        return {
            "rows": rows,
            "total_rows": total,
            "page": page_no,
            "pages": pages,
            "has_prev": page_no > 1,
            "has_next": page_no < pages,
        }

    def _read_snapshot(self, offset: int, limit: int) -> list[dict]:
        path = self.snapshot_path
        if path is None:
            return []
        conn = sqlite3.connect(snapshot_uri(path), uri=True)
        try:
            rows = conn.execute(
                "SELECT id, code, name, value, unit, taken_at, note, "
                "recorded_by, corrected_at FROM snapshot_rows "
                "ORDER BY position LIMIT ? OFFSET ?",
                (limit, offset),
            ).fetchall()
        finally:
            conn.close()
        return [dict(zip(REPORT_ROW_COLUMNS, row)) for row in rows]

    # -- migration ---------------------------------------------------------

    def migrate(self) -> Path:
        """Copy this report's snapshot out and release its read reference.

        Raises ``MigrationError`` on any failure; in that case the shared read
        transaction (and every report borrowing it, including this one) stays
        fully usable.
        """
        with self._lock:
            if self.snapshot_path is not None:
                raise MigrationError("该报表的快照已经迁出")
            handle = self.handle
            if handle is None:
                raise MigrationError("报表会话已关闭，无法迁出")
            if self.migrating:
                raise MigrationError("该报表正在迁出，请稍候")
            self.migrating = True
            self.last_error = None

        final_path = self.store.export_dir / f"{self.token}.sqlite"
        tmp_path: Path | None = None
        try:
            fd, tmp_name = tempfile.mkstemp(
                prefix=f".migrating-{self.token}-", suffix=".sqlite",
                dir=str(self.store.export_dir),
            )
            os.close(fd)
            tmp_path = Path(tmp_name)

            exported = self._export_to(tmp_path, handle)
            if exported != self.total_rows:
                raise MigrationError(
                    f"快照行数校验失败：导出 {exported} 行，预期 {self.total_rows} 行"
                )
            os.replace(tmp_path, final_path)
            tmp_path = None
        except MigrationError:
            self._discard(tmp_path)
            with self._lock:
                self.migrating = False
                self.last_error = "快照迁出失败，报表继续使用原读事务"
            raise
        except BaseException as exc:
            self._discard(tmp_path)
            with self._lock:
                self.migrating = False
                self.last_error = f"快照迁出失败，报表继续使用原读事务：{exc}"
            raise MigrationError(str(exc)) from exc

        # Finalisation: switch to the snapshot, then return the read
        # reference.  The shared transaction is only actually closed when this
        # report was the last borrower.
        with self._lock:
            self.snapshot_path = final_path
            self.exported_at = utcnow()
            self.handle = None
            self.migrating = False
        self.store._release_read_handle(handle)
        return final_path

    def _export_to(self, path: Path, handle: ReadHandle) -> int:
        dst = sqlite3.connect(str(path), isolation_level=None)
        try:
            dst.executescript(SNAPSHOT_SCHEMA)
            position = 0
            while True:
                # The handle is borrowed per batch: other reports sharing the
                # transaction (and this report's own page views) are only
                # blocked while one batch reads, never for the whole export.
                def read_batch(conn):
                    if handle.closed:
                        raise MigrationError("原读事务已释放，无法完成迁出")
                    return self._select(conn, position, self.store.batch_size)

                rows = handle.execute_read(read_batch)
                if not rows:
                    break
                # One committed destination transaction per batch, so an
                # interrupted export never leaves a half-open write tx.
                dst.execute("BEGIN")
                dst.executemany(
                    "INSERT INTO snapshot_rows "
                    "(position, id, code, name, value, unit, taken_at, note, "
                    "recorded_by, corrected_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    [
                        (
                            position + i,
                            r["id"],
                            r["code"],
                            r["name"],
                            r["value"],
                            r["unit"],
                            r["taken_at"],
                            r["note"],
                            r["recorded_by"],
                            r["corrected_at"],
                        )
                        for i, r in enumerate(rows)
                    ],
                )
                dst.execute("COMMIT")
                position += len(rows)
                if self.store.simulate_export_failure:
                    # Drill switch: fail after the first batch has landed.
                    raise MigrationError("模拟的导出故障（演练开关）")
                if self.store.batch_delay:
                    # Yield time so page views/writes can interleave, and so
                    # the in-progress state is visible in a local demo.
                    time.sleep(self.store.batch_delay)
            dst.execute("BEGIN")
            meta = {
                "token": self.token,
                "title": self.title,
                "equipment_id": "" if self.equipment_id is None else str(self.equipment_id),
                "scope": self.scope,
                "opened_at": self.opened_at,
                "exported_at": utcnow(),
                "total_rows": str(position),
                "source_db": str(self.store.db_path),
                "app": "walreclaim",
                "schema_version": "2",
            }
            dst.executemany(
                "INSERT OR REPLACE INTO snapshot_meta (key, value) VALUES (?, ?)",
                list(meta.items()),
            )
            dst.execute("COMMIT")
            return position
        except sqlite3.Error as exc:
            raise MigrationError(f"写入快照文件失败：{exc}") from exc
        finally:
            dst.close()

    @staticmethod
    def _discard(path: Path | None) -> None:
        if path is None:
            return
        try:
            path.unlink()
        except OSError:
            pass

    # -- restore -----------------------------------------------------------

    @classmethod
    def restore(cls, store: Store, token: str) -> "ReportSession | None":
        """Re-create a session for an already-migrated report from disk."""
        path = store.export_dir / f"{token}.sqlite"
        if not path.is_file():
            return None
        try:
            conn = sqlite3.connect(snapshot_uri(path), uri=True)
            try:
                meta = dict(
                    conn.execute("SELECT key, value FROM snapshot_meta").fetchall()
                )
                row_count = int(
                    conn.execute("SELECT COUNT(*) FROM snapshot_rows").fetchone()[0]
                )
            finally:
                conn.close()
        except (sqlite3.Error, ValueError):
            return None
        if meta.get("token") != token:
            return None
        equipment_id = meta.get("equipment_id") or None
        session = cls(
            store,
            equipment_id=int(equipment_id) if equipment_id else None,
            scope=meta.get("scope") or "all",
            title=meta.get("title") or "已迁出报表",
            token=token,
            opened_at=meta.get("opened_at") or utcnow(),
        )
        session.total_rows = int(meta.get("total_rows", row_count))
        session.snapshot_path = path
        session.exported_at = meta.get("exported_at")
        session._closed = True
        return session
