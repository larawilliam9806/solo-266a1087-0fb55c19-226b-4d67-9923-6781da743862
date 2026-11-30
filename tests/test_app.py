"""End-to-end checks for the WAL reclamation console.

Run with:  python -m unittest discover -s tests -v
Requires Flask (requirements.txt).
"""

from __future__ import annotations

import os
import re
import sqlite3
import tempfile
import threading
import time
import unittest

from walreclaim.app import create_app
from walreclaim.db import PAGE_SIZE, MigrationError, Store


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db_path = os.path.join(self.tmp.name, "w.sqlite")
        self.export_dir = os.path.join(self.tmp.name, "exports")

    def make_store(self, **kwargs) -> Store:
        store = Store(self.db_path, self.export_dir, **kwargs)
        self.addCleanup(store.close)
        store.initialise()
        store.seed_demo_data(120)
        return store

    def make_client(self, store: Store):
        app = create_app(store)
        app.config.update(TESTING=True)
        return app.test_client()

    def open_report(self, client, scope: str = "all") -> str:
        response = client.post("/reports", data={"scope": scope})
        self.assertEqual(response.status_code, 302)
        m = re.search(r"/report/([0-9a-f]{32})", response.headers["Location"])
        self.assertIsNotNone(m)
        return m.group(1)


class TestReadings(Base):
    def test_record_and_correct(self):
        store = self.make_store()
        client = self.make_client(store)

        response = client.post(
            "/readings",
            data={
                "equipment_id": "1",
                "value": "42.5",
                "unit": "bar",
                "taken_at": "2026-11-29T10:00",
                "note": "巡检",
                "recorded_by": "E01",
            },
            follow_redirects=True,
        )
        self.assertEqual(response.status_code, 200)
        body = response.get_data(as_text=True)
        self.assertIn("读数已录入", body)
        self.assertIn("42.5 bar", body)
        self.assertIn("2026-11-29T10:00:00Z", body)

        reading = store.get_reading(1)
        self.assertIsNotNone(reading)

        response = client.post(
            "/readings/1/correct",
            data={
                "value": "77.7",
                "unit": "bar",
                "taken_at": "2026-11-29T09:00",
                "note": "传感器漂移补正",
            },
            follow_redirects=True,
        )
        self.assertIn("已补正", response.get_data(as_text=True))
        corrected = store.get_reading(1)
        self.assertEqual(corrected["value"], 77.7)
        self.assertEqual(corrected["taken_at"], "2026-11-29T09:00:00Z")
        self.assertIsNotNone(corrected["corrected_at"])

    def test_invalid_reading_is_rejected(self):
        store = self.make_store()
        client = self.make_client(store)
        response = client.post(
            "/readings",
            data={
                "equipment_id": "1",
                "value": "not-a-number",
                "unit": "bar",
                "taken_at": "2026-11-29T10:00",
            },
            follow_redirects=True,
        )
        self.assertIn("录入失败", response.get_data(as_text=True))
        # Demo data has 120 readings; the rejected insert must add none.
        conn = sqlite3.connect(self.db_path)
        try:
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM readings").fetchone()[0], 120
            )
        finally:
            conn.close()

    def test_correct_missing_reading_404s(self):
        client = self.make_client(self.make_store())
        self.assertEqual(client.get("/readings/999999/correct").status_code, 404)
        self.assertEqual(client.post("/readings/999999/correct", data={}).status_code, 404)


class TestPaging(Base):
    def test_pages_are_stable_and_bounded(self):
        store = self.make_store()
        client = self.make_client(store)
        token = self.open_report(client)

        first = client.get(f"/report/{token}?page=1")
        self.assertEqual(first.status_code, 200)
        body = first.get_data(as_text=True)
        self.assertIn("共 120 行", body)
        self.assertIn("第 1 / 6 页", body)

        last = client.get(f"/report/{token}?page=6").get_data(as_text=True)
        self.assertIn("第 6 / 6 页", last)
        beyond = client.get(f"/report/{token}?page=99").get_data(as_text=True)
        self.assertIn("第 6 / 6 页", beyond)

    def test_report_of_unknown_equipment_is_rejected(self):
        store = self.make_store()
        client = self.make_client(store)
        response = client.post(
            "/reports", data={"scope": "eq:99999"}, follow_redirects=True
        )
        self.assertIn("无法打开报表", response.get_data(as_text=True))

    def test_unknown_token(self):
        client = self.make_client(self.make_store())
        self.assertEqual(client.get("/report/" + "0" * 32).status_code, 404)
        self.assertEqual(client.get("/report/nope").status_code, 404)


class TestWalPinning(Base):
    def test_open_report_pins_wal_and_migration_releases_it(self):
        store = self.make_store()
        session = store.open_report("all")
        for i in range(80):
            store.add_reading(
                equipment_id=1,
                value=i,
                unit="bar",
                taken_at="2026-11-29T02:00:00Z",
                note="",
                recorded_by="op",
            )
        self.assertGreater(store.wal_state()["wal_bytes"], 0)
        busy = store.checkpoint_truncate()
        self.assertTrue(busy["busy"])
        self.assertFalse(busy["truncated"])

        path = session.migrate()
        self.assertTrue(os.path.isfile(path))
        self.assertFalse(session.in_tx)
        # No other reader: truncate must now succeed immediately.
        freed = store.checkpoint_truncate()
        self.assertFalse(freed["busy"])
        self.assertTrue(freed["truncated"])
        self.assertEqual(store.wal_state()["wal_bytes"], 0)

    def test_busy_checkpoint_is_retryable(self):
        store = self.make_store()
        blocked = store.open_report("all")
        moving = store.open_report("all")
        for i in range(40):
            store.add_reading(
                equipment_id=1,
                value=i,
                unit="bar",
                taken_at="2026-11-29T03:00:00Z",
                note="",
                recorded_by="op",
            )
        moving.migrate()
        self.assertFalse(store.checkpoint_truncate()["truncated"])
        store.drop_session(blocked.token)
        self.assertTrue(store.checkpoint_truncate()["truncated"])

    def test_report_gone_after_close(self):
        store = self.make_store()
        client = self.make_client(store)
        token = self.open_report(client)
        client.post(f"/report/{token}/close")
        self.assertEqual(client.get(f"/report/{token}").status_code, 404)


class TestMigrationBehaviour(Base):
    def test_report_keeps_original_snapshot_after_migration(self):
        store = self.make_store()
        client = self.make_client(store)
        token = self.open_report(client)
        opened = client.get(f"/report/{token}?page=1").get_data(as_text=True)

        # New readings and corrections after the report was opened.
        for i in range(30):
            store.add_reading(
                equipment_id=2,
                value=100 + i,
                unit="bar",
                taken_at="2026-11-29T04:00:00Z",
                note="post-open",
                recorded_by="op",
            )
        store.correct_reading(
            reading_id=1, value=1.23, unit="bar", taken_at=None, note="corrected"
        )

        response = client.post(f"/report/{token}/migrate", follow_redirects=False)
        self.assertEqual(response.status_code, 302)
        self.assertIn("checkpoint=ok", response.headers["Location"])

        after = client.get(f"/report/{token}?page=1")
        self.assertEqual(after.status_code, 200)
        body = after.get_data(as_text=True)
        self.assertIn("读快照已迁出", body)
        self.assertIn("共 120 行", body)  # not 150
        # Corrected value must not show up in the migrated snapshot.
        self.assertNotIn("1.23", body)

        # Pages that were never fetched before the migration still work and
        # still reflect the original snapshot.
        late = client.get(f"/report/{token}?page=6")
        self.assertEqual(late.status_code, 200)
        self.assertIn("第 6 / 6 页", late.get_data(as_text=True))

        # The URL survives a full app restart: restored from the snapshot file.
        fresh = self.make_client(Store(self.db_path, self.export_dir))
        restored = fresh.get(f"/report/{token}?page=2")
        self.assertEqual(restored.status_code, 200)
        self.assertIn("读快照已迁出", restored.get_data(as_text=True))

    def test_paging_and_writes_work_while_migrating(self):
        store = self.make_store(batch_size=10, batch_delay=0.01)
        client = self.make_client(store)
        token = self.open_report(client)

        errors: list[BaseException] = []

        def migrate():
            try:
                client.post(f"/report/{token}/migrate")
            except BaseException as exc:  # pragma: no cover - diagnostic
                errors.append(exc)

        worker = threading.Thread(target=migrate)
        worker.start()
        # Interleave page views and a write with the migration.
        for page_no in (2, 3, 4, 5):
            response = client.get(f"/report/{token}?page={page_no}")
            self.assertEqual(response.status_code, 200)
        add = client.post(
            "/readings",
            data={
                "equipment_id": "3",
                "value": "66.6",
                "unit": "bar",
                "taken_at": "2026-11-29T05:00",
                "recorded_by": "op",
            },
            follow_redirects=True,
        )
        self.assertIn("读数已录入", add.get_data(as_text=True))
        worker.join(timeout=10)
        self.assertFalse(errors)
        self.assertIn("读快照已迁出", client.get(f"/report/{token}").get_data(as_text=True))

    def test_failed_migration_keeps_original_read_transaction(self):
        store = self.make_store(simulate_export_failure=True)
        client = self.make_client(store)
        token = self.open_report(client)
        before = client.get(f"/report/{token}?page=1").get_data(as_text=True)

        response = client.post(f"/report/{token}/migrate", follow_redirects=True)
        body = response.get_data(as_text=True)
        self.assertIn("迁出失败", body)
        self.assertIn("继续使用原读事务", body)
        session = store.get_session(token)
        self.assertTrue(session.in_tx)
        self.assertIsNone(session.snapshot_path)
        # No partial file left behind.
        self.assertEqual(
            [n for n in os.listdir(self.export_dir) if n.endswith(".sqlite")], []
        )
        # Paging and writes still work on the original transaction.
        self.assertEqual(client.get(f"/report/{token}?page=2").status_code, 200)
        add = client.post(
            "/readings",
            data={
                "equipment_id": "1",
                "value": "9.9",
                "unit": "bar",
                "taken_at": "2026-11-29T06:00",
            },
            follow_redirects=True,
        )
        self.assertIn("读数已录入", add.get_data(as_text=True))
        self.assertIn("共 120 行", before)
        # Still pinned, so truncation is still blocked.
        self.assertFalse(store.checkpoint_truncate()["truncated"])

    def test_double_migration_is_refused(self):
        store = self.make_store()
        session = store.open_report("all")
        session.migrate()
        with self.assertRaises(MigrationError):
            session.migrate()


class TestSharedReadTransactions(Base):
    def _page_tokens(self, client, token, pages):
        out = []
        for page_no in range(1, pages + 1):
            response = client.get(f"/report/{token}?page={page_no}")
            self.assertEqual(response.status_code, 200)
            rows = re.findall(r"<td>(\d+)</td>", response.get_data(as_text=True))
            out.append(tuple(rows))
        return out

    def test_same_scope_reports_share_one_read_transaction(self):
        store = self.make_store()
        first = store.open_report("all")
        second = store.open_report("all")
        third = store.open_report("all")

        # Three report links, but only one physically pinned read transaction.
        self.assertEqual(store.open_pin_count(), 1)
        self.assertEqual(len(store.live_sessions()), 3)
        self.assertIs(first.handle, second.handle)
        self.assertIs(second.handle, third.handle)
        self.assertEqual(first.handle.refcount, 3)
        # Every report keeps its own link and its own frozen row count.
        self.assertNotEqual(first.token, second.token)
        self.assertEqual(first.total_rows, 120)
        self.assertEqual(second.total_rows, 120)

        # One WAL write after the reports were opened must not break the pin.
        store.add_reading(
            equipment_id=1,
            value=1.0,
            unit="bar",
            taken_at="2026-11-29T10:00:00Z",
            note="",
            recorded_by="op",
        )
        self.assertTrue(store.checkpoint_truncate()["busy"])

        # Dropping two of the three reports keeps the shared transaction alive.
        store.drop_session(first.token)
        store.drop_session(second.token)
        self.assertEqual(store.open_pin_count(), 1)
        self.assertTrue(store.checkpoint_truncate()["busy"])

        # The last report releases the transaction; the WAL then truncates.
        store.drop_session(third.token)
        self.assertEqual(store.open_pin_count(), 0)
        self.assertTrue(store.checkpoint_truncate()["truncated"])

    def test_new_write_creates_fresh_transaction_but_keeps_old_one(self):
        store = self.make_store()
        old = store.open_report("all")
        old_handle = old.handle

        store.add_reading(
            equipment_id=1,
            value=2.5,
            unit="bar",
            taken_at="2026-11-29T10:01:00Z",
            note="new",
            recorded_by="op",
        )

        new = store.open_report("all")
        self.assertIsNot(new.handle, old_handle)
        self.assertEqual(store.open_pin_count(), 2)
        # Old report keeps its open-time view; new report sees the write.
        self.assertEqual(old.total_rows, 120)
        self.assertEqual(new.total_rows, 121)
        old_page = old.page(1)
        new_page = new.page(1)
        self.assertEqual(old_page["total_rows"], 120)
        self.assertEqual(new_page["total_rows"], 121)
        # The freshly inserted row is the newest, so it leads page 1 of the
        # new report but is absent from the old one.
        self.assertEqual(new_page["rows"][0]["note"], "new")
        self.assertNotIn("new", [r["note"] for r in old_page["rows"]])

        # Opening another report now joins the new transaction, not the old.
        another = store.open_report("all")
        self.assertIs(another.handle, new.handle)
        self.assertEqual(store.open_pin_count(), 2)
        self.assertEqual(new.handle.refcount, 2)

    def test_other_equipment_writes_do_not_bump_equipment_report(self):
        store = self.make_store()
        eq1 = store.open_report("eq:1")
        eq1_rows = eq1.total_rows

        # Writes on equipment 2/3 must not invalidate the eq:1 handle.
        for eq_id in (2, 3):
            store.add_reading(
                equipment_id=eq_id,
                value=3.0,
                unit="bar",
                taken_at="2026-11-29T10:02:00Z",
                note="other-equipment",
                recorded_by="op",
            )
        eq1_again = store.open_report("eq:1")
        self.assertIs(eq1_again.handle, eq1.handle)
        self.assertEqual(store.open_pin_count(), 1)
        self.assertEqual(eq1_again.total_rows, eq1_rows)

        # A write on equipment 1 forces a new transaction for that scope.
        store.add_reading(
            equipment_id=1,
            value=4.0,
            unit="bar",
            taken_at="2026-11-29T10:03:00Z",
            note="same-equipment",
            recorded_by="op",
        )
        eq1_fresh = store.open_report("eq:1")
        self.assertIsNot(eq1_fresh.handle, eq1.handle)
        self.assertEqual(eq1_fresh.total_rows, eq1_rows + 1)

        # The all-scope report is affected by every write.
        all_report = store.open_report("all")
        self.assertIsNot(all_report.handle, eq1.handle)
        self.assertEqual(all_report.total_rows, 123)

    def test_correction_also_versions_the_scope(self):
        store = self.make_store()
        old = store.open_report("all")
        store.correct_reading(
            reading_id=1, value=9.99, unit="bar", taken_at=None, note="fix"
        )
        new = store.open_report("all")
        self.assertIsNot(new.handle, old.handle)
        self.assertEqual(store.open_pin_count(), 2)

        def row_by_id(session, reading_id):
            pages = max(1, (session.total_rows + 19) // 20)
            for page_no in range(1, pages + 1):
                for row in session.page(page_no)["rows"]:
                    if row["id"] == reading_id:
                        return row
            return None

        # Old report still shows the pre-correction value; the new one shows 9.99.
        self.assertEqual(row_by_id(old, 1)["value"], 20.0)
        self.assertEqual(row_by_id(new, 1)["value"], 9.99)
        # Row count and ordering are otherwise unchanged.
        self.assertEqual(old.total_rows, new.total_rows)
        old_ids = [r["id"] for r in old.page(1)["rows"]]
        new_ids = [r["id"] for r in new.page(1)["rows"]]
        self.assertEqual(old_ids, new_ids)

    def test_migration_releases_only_its_reference(self):
        store = self.make_store()
        moving = store.open_report("all")
        staying = store.open_report("all")
        self.assertIs(moving.handle, staying.handle)
        self.assertEqual(store.open_pin_count(), 1)

        store.add_reading(
            equipment_id=1,
            value=5.0,
            unit="bar",
            taken_at="2026-11-29T10:04:00Z",
            note="",
            recorded_by="op",
        )

        path = moving.migrate()
        self.assertTrue(os.path.isfile(path))
        self.assertFalse(moving.in_tx)
        # The other report still borrows the shared transaction, so the pin
        # and the old snapshot remain available.
        self.assertTrue(staying.in_tx)
        self.assertEqual(store.open_pin_count(), 1)
        self.assertTrue(store.checkpoint_truncate()["busy"])
        # The migrated report pages from its file, frozen at 120 rows.
        self.assertEqual(moving.page(1)["total_rows"], 120)
        # The staying report still pages through the same old transaction.
        self.assertEqual(staying.page(1)["total_rows"], 120)

        store.drop_session(staying.token)
        self.assertEqual(store.open_pin_count(), 0)
        self.assertTrue(store.checkpoint_truncate()["truncated"])

    def test_failed_migration_keeps_shared_transaction_for_everyone(self):
        store = self.make_store(simulate_export_failure=True)
        failing = store.open_report("all")
        sharing = store.open_report("all")
        handle = failing.handle
        self.assertEqual(store.open_pin_count(), 1)

        with self.assertRaises(MigrationError):
            failing.migrate()

        # Both reports still use the same, still-open read transaction.
        self.assertTrue(failing.in_tx)
        self.assertTrue(sharing.in_tx)
        self.assertIs(failing.handle, handle)
        self.assertIs(sharing.handle, handle)
        self.assertEqual(store.open_pin_count(), 1)
        self.assertTrue(store.checkpoint_truncate()["busy"])
        # No partial snapshot file remains.
        self.assertEqual(
            [n for n in os.listdir(self.export_dir) if n.endswith(".sqlite")], []
        )
        # Both reports still page normally.
        self.assertEqual(failing.page(2)["page"], 2)
        self.assertEqual(sharing.page(3)["page"], 3)

    def test_paging_order_and_rows_are_frozen_per_report(self):
        store = self.make_store()
        client = self.make_client(store)
        token_old = self.open_report(client)
        before = self._page_tokens(client, token_old, 6)

        # Grow via the maintenance endpoint: version bump rides the same
        # commit as the rows.
        store.bulk_grow_readings(60)
        token_new = self.open_report(client)
        after = self._page_tokens(client, token_new, 9)

        # Old report: still 6 pages, same ids and order on every page.
        self.assertEqual(self._page_tokens(client, token_old, 6), before)
        old_body = client.get(f"/report/{token_old}?page=1").get_data(as_text=True)
        self.assertIn("共 120 行", old_body)
        # New report: 180 rows = 9 pages, first page differs.
        new_body = client.get(f"/report/{token_new}?page=1").get_data(as_text=True)
        self.assertIn("共 180 行", new_body)
        self.assertEqual(len(after), 9)
        self.assertNotEqual(after[0], before[0])
        # Two distinct transactions are pinned simultaneously.
        self.assertEqual(store.open_pin_count(), 2)

    def test_concurrent_opens_share_one_transaction(self):
        store = self.make_store()
        sessions: list = []
        errors: list[BaseException] = []

        def open_many():
            try:
                for _ in range(10):
                    sessions.append(store.open_report("all"))
            except BaseException as exc:  # pragma: no cover - diagnostic
                errors.append(exc)

        threads = [threading.Thread(target=open_many) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)

        self.assertFalse(errors)
        self.assertEqual(len(sessions), 40)
        self.assertEqual(store.open_pin_count(), 1)
        handle = sessions[0].handle
        self.assertTrue(all(s.handle is handle for s in sessions))
        self.assertEqual(handle.refcount, 40)

        # Repeated paging from many threads on the shared connection works.
        page_errors: list[BaseException] = []

        def page_around(session):
            try:
                for page_no in range(1, 7):
                    session.page(page_no)
            except BaseException as exc:  # pragma: no cover - diagnostic
                page_errors.append(exc)

        workers = [
            threading.Thread(target=page_around, args=(s,))
            for s in sessions
        ]
        for t in workers:
            t.start()
        for t in workers:
            t.join(timeout=15)
        self.assertFalse(page_errors)

    def test_concurrent_paging_and_writes_during_migration(self):
        store = self.make_store(batch_size=10, batch_delay=0.01)
        moving = store.open_report("all")
        sharing = store.open_report("all")
        errors: list[BaseException] = []

        def migrate():
            try:
                moving.migrate()
            except BaseException as exc:  # pragma: no cover - diagnostic
                errors.append(exc)

        worker = threading.Thread(target=migrate)
        worker.start()
        # The sharing report keeps paging; writes keep committing meanwhile.
        for page_no in range(1, 7):
            self.assertEqual(sharing.page(page_no)["page"], page_no)
        for i in range(10):
            store.add_reading(
                equipment_id=(i % 5) + 1,
                value=10 + i,
                unit="bar",
                taken_at="2026-11-29T11:00:00Z",
                note="concurrent",
                recorded_by="op",
            )
        worker.join(timeout=15)
        self.assertFalse(errors)

        # Migration released one reference; sharing keeps the transaction up.
        self.assertTrue(sharing.in_tx)
        self.assertEqual(store.open_pin_count(), 1)
        self.assertEqual(sharing.page(1)["total_rows"], 120)
        # A post-migration report sees all the new writes.
        fresh = store.open_report("all")
        self.assertEqual(fresh.total_rows, 130)

    def test_maintenance_page_shows_actual_transaction_count(self):
        client = self.make_client(self.make_store())
        self.open_report(client, "all")
        self.open_report(client, "all")
        self.open_report(client, "eq:1")

        body = client.get("/maintenance").get_data(as_text=True)
        # Two distinct (scope, version) handles, three report sessions.
        self.assertIn("实际固定读事务", body)
        self.assertIn("打开报表 3 份", body)

    def test_bulk_grow_bumps_versions_atomically(self):
        store = self.make_store()
        old = store.open_report("all")
        store.bulk_grow_readings(50)
        new = store.open_report("all")
        self.assertEqual(old.total_rows, 120)
        self.assertEqual(new.total_rows, 170)
        self.assertIsNot(new.handle, old.handle)
        self.assertEqual(store.open_pin_count(), 2)

    def test_interleaved_opens_and_writes_keep_pool_consistent(self):
        store = self.make_store()
        errors: list[BaseException] = []
        opened: list = []
        lock = threading.Lock()

        def writer():
            try:
                for i in range(20):
                    store.add_reading(
                        equipment_id=(i % 5) + 1,
                        value=float(i),
                        unit="bar",
                        taken_at="2026-11-29T12:00:00Z",
                        note=f"w{i}",
                        recorded_by="t",
                    )
            except BaseException as exc:  # pragma: no cover - diagnostic
                errors.append(exc)

        def reader():
            try:
                for _ in range(15):
                    session = store.open_report("all")
                    seen = 0
                    pages = max(1, (session.total_rows + PAGE_SIZE - 1) // PAGE_SIZE)
                    for page_no in range(1, pages + 1):
                        seen += len(session.page(page_no)["rows"])
                    self.assertEqual(seen, session.total_rows)
                    with lock:
                        opened.append(session)
            except BaseException as exc:  # pragma: no cover - diagnostic
                errors.append(exc)

        threads = [threading.Thread(target=writer) for _ in range(2)]
        threads += [threading.Thread(target=reader) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=60)
        self.assertFalse(errors)

        # One unique handle per (scope, version); every session maps to its key.
        keys = list(store._handles.keys())
        self.assertEqual(len(keys), len(set(keys)))
        for session in store._sessions.values():
            if session.in_tx:
                self.assertIs(
                    store._handles[(session.scope, session.handle.version)],
                    session.handle,
                )
        # Reference counts equal the number of sessions on each handle.
        counts: dict = {}
        for session in store._sessions.values():
            if session.in_tx:
                key = (session.scope, session.handle.version)
                counts[key] = counts.get(key, 0) + 1
        for key, handle in store._handles.items():
            self.assertEqual(handle.refcount, counts[key])

        for token in list(store._sessions.keys()):
            store.drop_session(token)
        self.assertEqual(store.open_pin_count(), 0)
        self.assertTrue(store.checkpoint_truncate()["truncated"])

    def test_report_opened_after_commit_always_sees_the_write(self):
        # The version increment commits in the same transaction as the data,
        # so a report opened after the commit can never reuse the pre-write
        # snapshot.  Background openers hammer the pool to expose any window.
        store = self.make_store()
        errors: list[BaseException] = []

        def noisy_opener():
            try:
                for _ in range(60):
                    session = store.open_report("all")
                    store.drop_session(session.token)
            except BaseException as exc:  # pragma: no cover - diagnostic
                errors.append(exc)

        threads = [threading.Thread(target=noisy_opener) for _ in range(3)]
        for t in threads:
            t.start()

        expected = 120
        for i in range(15):
            store.add_reading(
                equipment_id=(i % 5) + 1,
                value=70 + i,
                unit="bar",
                taken_at="2026-11-29T13:00:00Z",
                note=f"commit-{i}",
                recorded_by="t",
            )
            expected += 1
            # Opened strictly after the commit: must observe every new row.
            session = store.open_report("all")
            self.assertEqual(session.total_rows, expected)
            store.drop_session(session.token)

        for t in threads:
            t.join(timeout=30)
        self.assertFalse(errors)
        self.assertEqual(
            store.open_report("all").total_rows, 135
        )

    def test_version_bump_rolls_back_with_failed_write(self):
        store = self.make_store()
        before = store.open_report("all").handle.version
        # A correction of a missing row commits nothing and must not bump.
        self.assertFalse(
            store.correct_reading(
                reading_id=999999, value=1.0, unit=None, taken_at=None, note=None
            )
        )
        after = store.open_report("all")
        self.assertEqual(after.handle.version, before)
        self.assertEqual(after.total_rows, 120)

    def test_busy_checkpoint_returns_immediately_with_active_readers(self):
        store = self.make_store()
        store.open_report("all")
        for i in range(30):
            store.add_reading(
                equipment_id=1,
                value=float(i),
                unit="bar",
                taken_at="2026-11-30T03:00:00Z",
                note="",
                recorded_by="op",
            )
        started = time.monotonic()
        result = store.checkpoint_truncate()
        elapsed = time.monotonic() - started
        self.assertTrue(result["busy"])
        self.assertFalse(result["truncated"])
        # With busy_timeout forced to zero the call must not wait out the
        # default 5 s lock timeout even while a reader pins the WAL.
        self.assertLess(elapsed, 1.0)


class TestMaintenancePages(Base):
    def test_checkpoint_ok_and_busy_banners(self):
        store = self.make_store()
        client = self.make_client(store)
        token = self.open_report(client)
        for i in range(40):
            store.add_reading(
                equipment_id=1,
                value=i,
                unit="bar",
                taken_at="2026-11-29T07:00:00Z",
                note="",
                recorded_by="op",
            )
        busy = client.post(
            "/maintenance/checkpoint",
            data={"next": "/maintenance"},
            follow_redirects=True,
        )
        self.assertIn("WAL 截断受阻", busy.get_data(as_text=True))
        self.assertIn("重试截断", busy.get_data(as_text=True))

        client.post(f"/report/{token}/close")
        ok = client.post(
            "/maintenance/checkpoint",
            data={"next": "/maintenance"},
            follow_redirects=True,
        )
        self.assertIn("WAL 截断成功", ok.get_data(as_text=True))

    def test_migration_shows_truncate_result_on_report(self):
        store = self.make_store()
        client = self.make_client(store)
        token = self.open_report(client)
        for i in range(40):
            store.add_reading(
                equipment_id=1,
                value=i,
                unit="bar",
                taken_at="2026-11-29T08:00:00Z",
                note="",
                recorded_by="op",
            )
        response = client.post(f"/report/{token}/migrate", follow_redirects=True)
        self.assertIn("WAL 截断成功", response.get_data(as_text=True))

        blocker = self.open_report(client)
        blocker_token = self.open_report(client)
        for i in range(40):
            store.add_reading(
                equipment_id=1,
                value=i,
                unit="bar",
                taken_at="2026-11-29T09:00:00Z",
                note="",
                recorded_by="op",
            )
        response = client.post(
            f"/report/{blocker_token}/migrate", follow_redirects=True
        )
        self.assertIn("WAL 截断受阻", response.get_data(as_text=True))
        self.assertIn("重试截断", response.get_data(as_text=True))

    def test_grow_wal_endpoint(self):
        store = self.make_store()
        client = self.make_client(store)
        before = store.wal_state()["wal_bytes"]
        response = client.post(
            "/maintenance/grow", data={"count": "50"}, follow_redirects=True
        )
        self.assertEqual(response.status_code, 200)
        self.assertGreater(store.wal_state()["wal_bytes"], before)

    def test_healthz(self):
        client = self.make_client(self.make_store())
        response = client.get("/healthz")
        self.assertEqual(response.status_code, 200)
        self.assertIn("wal_bytes", response.get_json())


if __name__ == "__main__":
    unittest.main()
