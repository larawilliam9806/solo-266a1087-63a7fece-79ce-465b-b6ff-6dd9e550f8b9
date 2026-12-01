"""数据库集成测试与并发场景验证。

需要一个可写的 PostgreSQL。默认读 DATABASE_URL；也兼容 docker compose 里常见的
POSTGRES_* 变量。未配置时整组跳过（单元测试仍会跑）。

    DATABASE_URL=postgresql://cleanup:cleanup_pw@localhost:5432/cleanup \
        python3 -m unittest tests.test_integration -v

每个测试用例用独立的 schema（search_path）隔离，结束时 DROP，不污染演示数据。
"""
from __future__ import annotations

import os
import sys
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def _database_url() -> str | None:
    if os.environ.get("DATABASE_URL"):
        return os.environ["DATABASE_URL"]
    if os.environ.get("PGHOST") or os.environ.get("POSTGRES_HOST"):
        user = os.environ.get("POSTGRES_USER", os.environ.get("PGUSER", "postgres"))
        password = os.environ.get("POSTGRES_PASSWORD", os.environ.get("PGPASSWORD", ""))
        host = os.environ.get("POSTGRES_HOST", os.environ.get("PGHOST", "localhost"))
        port = os.environ.get("POSTGRES_PORT", os.environ.get("PGPORT", "5432"))
        db = os.environ.get("POSTGRES_DB", os.environ.get("PGDATABASE", "postgres"))
        auth = f"{user}:{password}@" if password else f"{user}@"
        return f"postgresql://{auth}{host}:{port}/{db}"
    return None


DB_URL = _database_url()

try:  # 没有驱动时优雅跳过而不是报导入错误
    import psycopg
    from psycopg import Connection
except Exception:  # pragma: no cover
    psycopg = None
    Connection = object  # type: ignore

if DB_URL and psycopg:
    from app import domain
    from app.db import init_schema, run_lease_is_free


def _connect(schema: str | None = None) -> "Connection":
    conn = psycopg.connect(DB_URL, autocommit=False)
    if schema:
        with conn.cursor() as cur:
            cur.execute(f'SET search_path TO "{schema}", public')
        conn.commit()
    return conn


@unittest.skipUnless(DB_URL and psycopg, "需要 DATABASE_URL 指向可写的 PostgreSQL")
class DatabaseTestCase(unittest.TestCase):
    schema = ""

    @classmethod
    def setUpClass(cls):
        cls.schema = "t_" + uuid.uuid4().hex[:10]
        admin = _connect()
        with admin.cursor() as cur:
            cur.execute(f'CREATE SCHEMA "{cls.schema}"')
        admin.commit()
        admin.close()
        conn = _connect(cls.schema)
        init_schema(conn)
        conn.close()

    @classmethod
    def tearDownClass(cls):
        admin = _connect()
        with admin.cursor() as cur:
            cur.execute(f'DROP SCHEMA "{cls.schema}" CASCADE')
        admin.commit()
        admin.close()

    def setUp(self):
        self.conn = _connect(self.schema)
        with self.conn.cursor() as cur:
            cur.execute("TRUNCATE cleanup_run_items, cleanup_runs, guard_events, "
                        "build_logs, builds RESTART IDENTITY CASCADE")
        self.conn.commit()
        self.addCleanup(self._close)

    def _close(self):
        if not self.conn.closed:
            self.conn.rollback()
            self.conn.close()

    # ------------------------------------------------------------ helpers

    def _make_build(self, name: str, expires_in_h: float, log_count: int = 3,
                    *, expire_logs_in_h: float | None = None) -> int:
        conn = self.conn
        log_offset = expire_logs_in_h if expire_logs_in_h is not None else expires_in_h
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO builds (name, project, branch, status, expires_at, created_at) "
                "VALUES (%s, 'proj', 'main', 'failed', now() + make_interval(secs => %s), now()) "
                "RETURNING id",
                (name, expires_in_h * 3600),
            )
            build_id = int(cur.fetchone()[0])
            for seq in range(log_count):
                cur.execute(
                    "INSERT INTO build_logs (build_id, seq, content, bytes, expires_at) "
                    "VALUES (%s, %s, %s, %s, now() + make_interval(secs => %s))",
                    (build_id, seq, f"{name} line {seq}", 12, log_offset * 3600),
                )
        conn.commit()
        return build_id


class CleanupTests(DatabaseTestCase):
    def test_deletes_expired_groups_in_expiry_order(self):
        old = self._make_build("old", -48, log_count=4)
        mid = self._make_build("mid", -24, log_count=2)
        future = self._make_build("future", 12, log_count=5)

        outcome = domain.run_cleanup(self.conn, "oncall", limit=10)

        self.assertEqual([d["build_id"] for d in outcome.deleted], [old, mid])
        self.assertEqual(outcome.total_deleted_logs, 6)
        self.assertEqual(outcome.remaining_eligible, 0)
        with self.conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM builds WHERE id = %s", (future,))
            self.assertEqual(cur.fetchone()[0], 1)
            cur.execute("SELECT count(*) FROM build_logs WHERE build_id IN (%s, %s)",
                        (old, mid))
            self.assertEqual(cur.fetchone()[0], 0)  # 日志整组级联删除
            cur.execute("SELECT count(*) FROM cleanup_run_items WHERE run_id = %s",
                        (outcome.run_id,))
            self.assertEqual(cur.fetchone()[0], 2)
        self.conn.commit()

    def test_batch_limit_caps_group_count_not_log_count(self):
        for i in range(5):
            self._make_build(f"b{i}", -i - 1, log_count=10)

        outcome = domain.run_cleanup(self.conn, "oncall", limit=2)

        self.assertEqual(len(outcome.deleted), 2)
        self.assertEqual(outcome.total_deleted_logs, 20)
        self.assertEqual(outcome.remaining_eligible, 3)
        self.assertTrue(outcome.reached_limit)

    def test_committed_guard_preserves_whole_group(self):
        keep = self._make_build("keep", -5, log_count=4)
        drop = self._make_build("drop", -6, log_count=3)
        domain.begin_guard(self.conn, keep, "oncall", "排查中")
        domain.commit_guard(self.conn, keep, "oncall")

        outcome = domain.run_cleanup(self.conn, "oncall", limit=10)

        self.assertEqual([d["build_id"] for d in outcome.deleted], [drop])
        self.assertEqual([s["build_id"] for s in outcome.skipped_preserved], [keep])
        with self.conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s", (keep,))
            self.assertEqual(cur.fetchone()[0], 4)
        self.conn.commit()
        self.assertEqual(outcome.remaining_eligible, 0)

    def test_open_guard_is_skipped_then_checked_again_next_batch(self):
        locked = self._make_build("locked", -10, log_count=3)  # 最先到期
        other = self._make_build("other", -9, log_count=2)
        newer = self._make_build("newer", -1, log_count=2)
        domain.begin_guard(self.conn, locked, "oncall")

        first = domain.run_cleanup(self.conn, "oncall", limit=1)
        # 被锁的构建只跳过、不消耗上限，继续删掉其他项。
        self.assertEqual([d["build_id"] for d in first.deleted], [other])
        self.assertEqual([s["build_id"] for s in first.skipped_locked], [locked])

        second = domain.run_cleanup(self.conn, "oncall", limit=5)
        self.assertEqual([d["build_id"] for d in second.deleted], [newer])
        self.assertEqual([s["build_id"] for s in second.skipped_locked], [locked])

        # 回滚后下一批就能清理它。
        domain.rollback_guard(self.conn, locked, "oncall")
        third = domain.run_cleanup(self.conn, "oncall", limit=5)
        self.assertEqual([d["build_id"] for d in third.deleted], [locked])
        self.assertEqual(third.remaining_eligible, 0)

    def test_cleanup_first_then_guard_commit_reports_logs_cleaned(self):
        build = self._make_build("race", -3, log_count=3)
        domain.begin_guard(self.conn, build, "oncall")

        # 模拟"清理先提交"：另一个值班员强制回滚后清理掉整组。
        domain.force_rollback_guard(self.conn, build, "admin", forced=True)
        outcome = domain.run_cleanup(self.conn, "admin", limit=5)
        self.assertEqual([d["build_id"] for d in outcome.deleted], [build])

        result = domain.commit_guard(self.conn, build, "oncall")
        self.assertEqual(result["status"], "logs_cleaned")
        self.assertIn("已被清理", result["message"])

    def test_begin_guard_rejects_missing_build(self):
        with self.assertRaises(domain.DomainError):
            domain.begin_guard(self.conn, 999_999, "oncall")

    def test_concurrent_writers_do_not_deadlock_or_lose_guard_rows(self):
        """两个进程同时开启/回滚保全并并发清理，不应出现死锁或悬空 open。"""
        import threading

        ids = [self._make_build(f"conc{i}", -i - 1, log_count=2) for i in range(6)]
        errors: list[BaseException] = []

        def worker(build_id: int, actor: str):
            try:
                conn = _connect(self.schema)
                try:
                    # 构建可能已被并发清理：此时提示"可能已被清理"是正常结果。
                    try:
                        domain.begin_guard(conn, build_id, actor)
                    except domain.DomainError:
                        return
                    domain.rollback_guard(conn, build_id, actor)
                finally:
                    conn.close()
            except BaseException as exc:  # pragma: no cover - 失败时打印
                errors.append(exc)

        def cleaner():
            try:
                conn = _connect(self.schema)
                try:
                    domain.run_cleanup(conn, "cleaner", limit=10)
                finally:
                    conn.close()
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(bid, f"op{i}"))
                   for i, bid in enumerate(ids)]
        threads.append(threading.Thread(target=cleaner))
        for t in threads:
            t.start()
        for t in threads:
            t.join(20)
        self.assertEqual(errors, [])
        with self.conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM guard_events WHERE state = 'open'")
            self.assertEqual(cur.fetchone()[0], 0)
        self.conn.commit()

    def test_second_open_guard_is_rejected(self):
        build = self._make_build("dup", -1)
        domain.begin_guard(self.conn, build, "oncall")
        with self.assertRaises(domain.DomainError):
            domain.begin_guard(self.conn, build, "admin")

    def test_other_user_cannot_commit(self):
        build = self._make_build("owned", -1)
        domain.begin_guard(self.conn, build, "oncall")
        with self.assertRaises(domain.DomainError):
            domain.commit_guard(self.conn, build, "admin")
        result = domain.commit_guard(self.conn, build, "oncall")
        self.assertEqual(result["status"], "committed")

    def test_locked_build_is_skipped_when_other_txn_holds_row(self):
        """真实并发：另一个事务锁住构建行时，清理不阻塞、只跳过并继续。"""
        build = self._make_build("hot", -4, log_count=2)
        self._make_build("cold", -5, log_count=2)

        holder = _connect(self.schema)
        self.addCleanup(lambda: holder.closed or holder.close())
        with holder.cursor() as cur:
            cur.execute("SELECT 1 FROM builds WHERE id = %s FOR UPDATE", (build,))
        # 不提交：持有行锁直到下面 rollback()，模拟保全提交事务正在进行。

        outcome = domain.run_cleanup(self.conn, "oncall", limit=5)

        self.assertEqual([d["build_name"] for d in outcome.deleted], ["cold"])
        self.assertEqual([s["build_id"] for s in outcome.skipped_locked], [build])

        holder.rollback()
        again = domain.run_cleanup(self.conn, "oncall", limit=5)
        self.assertEqual([d["build_id"] for d in again.deleted], [build])

    def test_guard_committed_after_scan_is_not_deleted(self):
        """扫描后、删除前提交的保全，必须在锁内复核时被发现并整组保留。"""
        build = self._make_build("late", -2, log_count=2)
        domain.begin_guard(self.conn, build, "oncall")
        # 让清理先扫描到该构建（open 时它在候选里）……
        conn2 = _connect(self.schema)
        self.addCleanup(lambda: conn2.closed or conn2.close())
        candidates = domain.load_builds(conn2, expired_only=True)
        self.assertIn(build, [b.id for b in candidates])

        # ……然后同一构建被提交保全，再走单组删除路径：
        domain.commit_guard(self.conn, build, "oncall")
        result, _ = domain._delete_build(conn2, build)
        self.assertEqual(result, "preserved")
        with conn2.cursor() as cur:
            cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s", (build,))
            self.assertEqual(cur.fetchone()[0], 2)
        conn2.rollback()

    def test_multiple_logs_share_group_lifecycle(self):
        build = self._make_build("multi", -2, log_count=50)
        outcome = domain.run_cleanup(self.conn, "oncall", limit=1)
        self.assertEqual(outcome.deleted[0]["log_count"], 50)
        with self.conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s", (build,))
            self.assertEqual(cur.fetchone()[0], 0)
        self.conn.commit()

    # -------------------------------------------------- 明细/计数/中断恢复

    def _fetch_run(self, run_id: int) -> dict:
        return domain.fetch_run(self.conn, run_id)

    def test_run_counts_match_items_on_same_read(self):
        """同一批次的合计与明细来自同一快照，逐项加总必须一致。"""
        for i in range(6):
            self._make_build(f"grp{i}", -i - 1, log_count=i + 2)
        keep = self._make_build("keep", -20, log_count=3)
        domain.begin_guard(self.conn, keep, "oncall")
        domain.commit_guard(self.conn, keep, "oncall")

        outcome = domain.run_cleanup(self.conn, "oncall", limit=10)
        run = self._fetch_run(outcome.run_id)
        items = domain.fetch_run_items(self.conn, [outcome.run_id])[run["id"]]

        deleted = [i for i in items if i["outcome"] == "deleted"]
        preserved = [i for i in items if i["outcome"] == "preserved"]
        self.assertEqual(run["deleted_builds"], len(deleted))
        self.assertEqual(run["deleted_logs"], sum(i["log_count"] for i in deleted))
        self.assertEqual(run["skipped_preserved"], len(preserved))
        self.assertEqual(run["status"], "finished")

    def test_cleanup_underway_is_visible_before_it_finishes(self):
        """查询无需等清理结束：执行中的批次显示 running，且已有明细/计数。

        让第 2 组的明细写入挂起（第 1 组已提交），再从另一条连接轮询批次状态。
        """
        import threading
        import time

        ids = [self._make_build(f"underway{i}", -i - 1, log_count=2) for i in range(4)]
        second = ids[1]
        observing: dict = {}

        try:
            with self.conn.cursor() as cur:
                cur.execute(
                    "CREATE OR REPLACE FUNCTION test_pause_cleanup() RETURNS trigger "
                    "LANGUAGE plpgsql AS $$ BEGIN "
                    f"  IF NEW.build_id = {int(second)} THEN "
                    "    PERFORM pg_advisory_xact_lock(42); "
                    "  END IF; RETURN NULL; END $$"
                )
                cur.execute(
                    "CREATE TRIGGER test_pause AFTER INSERT ON cleanup_run_items "
                    "FOR EACH ROW EXECUTE FUNCTION test_pause_cleanup()"
                )
            self.conn.commit()
            self.addCleanup(self._drop_pause_trigger)

            held = _connect(self.schema)
            with held.cursor() as cur:
                cur.execute("SELECT pg_advisory_lock(42)")  # 预占，触发暂停
            held.commit()
            self.addCleanup(lambda: held.closed or held.close())

            def cleaner():
                conn = _connect(self.schema)
                try:
                    observing["outcome"] = domain.run_cleanup(conn, "oncall", limit=10)
                finally:
                    conn.close()

            thread = threading.Thread(target=cleaner)
            thread.start()

            probe = _connect(self.schema)
            self.addCleanup(lambda: probe.closed or probe.close())
            try:
                deadline = time.monotonic() + 5
                snapshot = None
                while time.monotonic() < deadline:
                    with probe.cursor() as cur:
                        cur.execute(
                            "SELECT id FROM cleanup_runs WHERE status = 'running' "
                            "ORDER BY id DESC LIMIT 1"
                        )
                        row = cur.fetchone()
                    snapshot = domain.fetch_run(probe, row[0]) if row else None
                    if snapshot and snapshot["deleted_builds"] >= 1:
                        break
                    time.sleep(0.05)
                self.assertIsNotNone(snapshot)
                self.assertEqual(snapshot["status"], "running")
                self.assertGreaterEqual(snapshot["deleted_builds"], 1)
                # 进行中也能读到已落库的明细，合计与明细对得上。
                items = domain.fetch_run_items(probe, [snapshot["id"]])[snapshot["id"]]
                deleted = [i for i in items if i["outcome"] == "deleted"]
                self.assertGreaterEqual(len(deleted), 1)
                self.assertEqual(snapshot["deleted_builds"], len(deleted))
                self.assertEqual(
                    snapshot["deleted_logs"], sum(i["log_count"] for i in deleted)
                )
            finally:
                with held.cursor() as cur:
                    cur.execute("SELECT pg_advisory_unlock(42)")
                held.commit()
                thread.join(10)
            self.assertFalse(thread.is_alive(), "清理线程未结束")
            self.assertEqual(observing["outcome"].status, "finished")
        finally:
            try:
                with self.conn.cursor() as cur:
                    cur.execute("SELECT pg_advisory_unlock_all()")
                self.conn.commit()
            except Exception:
                self.conn.rollback()

    def test_crash_recovery_keeps_committed_deletions_and_marks_interrupted(self):
        """模拟清理进程中途退出：已提交的删除/明细保留，启动恢复标记为中断。"""
        ids = [self._make_build(f"crash{i}", -i - 1, log_count=3) for i in range(5)]
        # 用一条独立连接"执行"：插入 running 批次，删除并记录前两组，然后不结束
        # 就断开（等价于进程被杀；会话锁随之释放）。
        other = _connect(self.schema)
        with other.cursor() as cur:
            cur.execute(
                "INSERT INTO cleanup_runs (actor, batch_limit, status) "
                "VALUES ('oncall', 5, 'running') RETURNING id"
            )
            run_id = int(cur.fetchone()[0])
        other.commit()

        for build_id in ids[:2]:
            with other.cursor() as cur:
                cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s", (build_id,))
                log_count = int(cur.fetchone()[0])
                cur.execute("DELETE FROM builds WHERE id = %s", (build_id,))
                cur.execute(
                    "INSERT INTO cleanup_run_items (run_id, build_id, build_name, project, "
                    "log_count, expires_at, outcome) VALUES (%s, %s, %s, 'proj', %s, now(), "
                    "'deleted')",
                    (run_id, build_id, f"crash{ids.index(build_id) + 1}", log_count),
                )
                cur.execute(
                    "UPDATE cleanup_runs SET deleted_builds = deleted_builds + 1, "
                    "deleted_logs = deleted_logs + %s WHERE id = %s",
                    (log_count, run_id),
                )
            other.commit()
        other.close()  # 进程退出：租约若存在也会自动释放

        # 恢复前：批次仍显示 running（查询不等清理结束）。
        self.assertEqual(domain.fetch_run(self.conn, run_id)["status"], "running")

        recovered = domain.recover_interrupted_runs(self.conn)
        self.assertGreaterEqual(recovered, 1)

        run = domain.fetch_run(self.conn, run_id)
        self.assertEqual(run["status"], "interrupted")
        self.assertIsNotNone(run["finished_at"])
        self.assertEqual(run["deleted_builds"], 2)
        self.assertEqual(run["deleted_logs"], 6)
        items = domain.fetch_run_items(self.conn, [run_id])[run_id]
        self.assertEqual([i["build_id"] for i in items], ids[:2])
        self.assertEqual([i["log_count"] for i in items], [3, 3])
        # 中断后剩余未删除的构建仍可被下一批清理。
        self.assertEqual(run["remaining_eligible"], 3)

    def test_recovery_leaves_actively_running_run_alone(self):
        """仍有活动会话持有租约时，启动恢复不得把批次误判为中断。"""
        other = _connect(self.schema)
        self.addCleanup(lambda: other.closed or other.close())
        with other.cursor() as cur:
            cur.execute(
                "INSERT INTO cleanup_runs (actor, batch_limit, status) "
                "VALUES ('oncall', 5, 'running') RETURNING id"
            )
            run_id = int(cur.fetchone()[0])
        other.commit()
        self.assertTrue(domain.acquire_run_lease(other, run_id))
        other.commit()
        self.assertFalse(run_lease_is_free(self.conn, run_id))

        recovered = domain.recover_interrupted_runs(self.conn)
        self.assertEqual(recovered, 0)
        self.assertEqual(domain.fetch_run(self.conn, run_id)["status"], "running")

        # 执行会话断开（等价于进程被杀）后租约自动释放，恢复才能标记中断。
        other.close()
        self.assertTrue(run_lease_is_free(self.conn, run_id))
        self.assertGreaterEqual(domain.recover_interrupted_runs(self.conn), 1)
        self.assertEqual(domain.fetch_run(self.conn, run_id)["status"], "interrupted")

    def test_failed_item_write_rolls_back_group_deletion(self):
        """某组明细写入失败时：该组构建与全部日志保留，其余构建照常按规则删除。"""
        ids = [self._make_build(f"fail{i}", -i - 1, log_count=2) for i in range(4)]
        bad = ids[1]
        self.addCleanup(self._drop_block_trigger)
        with self.conn.cursor() as cur:
            cur.execute(
                "CREATE OR REPLACE FUNCTION test_block_item() RETURNS trigger "
                "LANGUAGE plpgsql AS $$ BEGIN "
                f"  IF NEW.build_id = {int(bad)} THEN "
                "    RAISE EXCEPTION 'item write failed'; "
                "  END IF; RETURN NEW; END $$"
            )
            cur.execute(
                "CREATE TRIGGER test_block AFTER INSERT ON cleanup_run_items "
                "FOR EACH ROW EXECUTE FUNCTION test_block_item()"
            )
        self.conn.commit()

        outcome = domain.run_cleanup(self.conn, "oncall", limit=4)

        # 按到期先后：ids[0] 最早到期……ids[3] 最晚；中间的坏构建跳过，其余照删。
        self.assertEqual([d["build_id"] for d in outcome.deleted], [ids[3], ids[2], ids[0]])
        self.assertEqual([f["build_id"] for f in outcome.failed], [bad])
        with self.conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM builds WHERE id = %s", (bad,))
            self.assertEqual(cur.fetchone()[0], 1)
            cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s", (bad,))
            self.assertEqual(cur.fetchone()[0], 2)
        run = domain.fetch_run(self.conn, outcome.run_id)
        items = domain.fetch_run_items(self.conn, [outcome.run_id])[outcome.run_id]
        self.assertEqual(run["deleted_builds"], 3)
        self.assertEqual(run["deleted_logs"], 6)
        self.assertEqual(run["failed_builds"], 0)  # 明细写不进去，无法记录失败项
        self.assertEqual(len([i for i in items if i["outcome"] == "deleted"]), 3)

    def _drop_trigger(self, name: str, function: str) -> None:
        try:
            # 先结束测试连接上可能仍开着的只读事务，避免它持有表锁挡住 DROP。
            if not self.conn.closed:
                self.conn.rollback()
            conn = _connect(self.schema)
            try:
                with conn.cursor() as cur:
                    cur.execute("SET lock_timeout = '5s'")
                    cur.execute(f"DROP TRIGGER IF EXISTS {name} ON cleanup_run_items")
                    cur.execute(f"DROP FUNCTION IF EXISTS {function}()")
                conn.commit()
            finally:
                conn.close()
        except Exception:
            pass

    def _drop_pause_trigger(self):
        self._drop_trigger("test_pause", "test_pause_cleanup")

    def _drop_block_trigger(self):
        self._drop_trigger("test_block", "test_block_item")


class WebSmokeTests(DatabaseTestCase):
    """用 Flask test client 走一遍页面，确认路由与模板可用。

    Flask 使用自己的 DATABASE_URL 连接，无法继承测试 schema 的 search_path；
    因此本组只在 public schema 已建表（docker compose 启动后）时运行，否则跳过。
    """

    def setUp(self):
        super().setUp()
        try:
            from flask import Flask  # noqa: F401
            from werkzeug.security import generate_password_hash
            from app.web import create_app
        except Exception:  # pragma: no cover
            self.skipTest("flask / werkzeug 未安装")

        self.app = create_app({
            "DATABASE_URL": DB_URL,
            "BOOTSTRAP": False,
            "TESTING": True,
        })
        self.client = self.app.test_client()

        self.web_conn = _connect("public")
        with self.web_conn.cursor() as cur:
            cur.execute("SELECT to_regclass('public.builds')")
            if cur.fetchone()[0] is None:
                self.web_conn.close()
                self.skipTest("public schema 未建表（请先用 docker compose 启动）")
            cur.execute("DELETE FROM cleanup_run_items")
            cur.execute("DELETE FROM cleanup_runs")
            cur.execute("DELETE FROM guard_events")
            cur.execute("DELETE FROM build_logs")
            cur.execute("DELETE FROM builds")
            cur.execute(
                "INSERT INTO users (username, password_hash, role) VALUES "
                "(%s, %s, 'operator') ON CONFLICT (username) DO UPDATE "
                "SET password_hash = EXCLUDED.password_hash",
                ("oncall", generate_password_hash("oncall123")),
            )
            for name, hours, logs in (("web-expired", -5, 3), ("web-new", 20, 2)):
                cur.execute(
                    "INSERT INTO builds (name, project, branch, status, expires_at) "
                    "VALUES (%s, 'proj', 'main', 'failed', now() + make_interval(secs => %s)) "
                    "RETURNING id",
                    (name, hours * 3600),
                )
                build_id = cur.fetchone()[0]
                for seq in range(logs):
                    cur.execute(
                        "INSERT INTO build_logs (build_id, seq, content, bytes, expires_at) "
                        "VALUES (%s, %s, 'log line', 8, now() + make_interval(secs => %s))",
                        (build_id, seq, hours * 3600),
                    )
        self.web_conn.commit()
        self.addCleanup(self.web_conn.close)

    def _login(self):
        return self.client.post(
            "/login", data={"username": "oncall", "password": "oncall123"},
            follow_redirects=True,
        )

    def test_login_and_dashboard(self):
        resp = self._login()
        self.assertEqual(resp.status_code, 200)
        body = resp.get_data(as_text=True)
        self.assertIn("操作台", body)
        self.assertIn("web-expired", body)

    def test_cleanup_via_form_names_deleted_build(self):
        self._login()
        resp = self.client.post("/cleanup", data={"limit": "1"}, follow_redirects=True)
        self.assertEqual(resp.status_code, 200)
        body = resp.get_data(as_text=True)
        self.assertIn("批次", body)
        self.assertIn("web-expired", body)
        self.assertIn("已删除", body)
        self.assertIn("删除 1 个构建 / 3 条日志", body)
        with self.web_conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM builds WHERE name = 'web-new'")
            self.assertEqual(cur.fetchone()[0], 1)
        self.web_conn.commit()

    def test_run_detail_shows_interrupted_state_and_deleted_groups(self):
        """服务恢复后打开原批次链接：能看到中断状态、删除的构建编号及各组日志条数。"""
        self._login()
        with self.web_conn.cursor() as cur:
            cur.execute("SELECT id FROM builds WHERE name = 'web-expired'")
            build_id = cur.fetchone()[0]

        # 模拟上次进程在批次中途退出：批次行未结束、进程连接已断开。
        with self.web_conn.cursor() as cur:
            cur.execute(
                "INSERT INTO cleanup_runs (actor, batch_limit, status, deleted_builds, "
                "deleted_logs) VALUES ('oncall', 5, 'running', 1, 3) RETURNING id"
            )
            run_id = int(cur.fetchone()[0])
            cur.execute(
                "INSERT INTO cleanup_run_items (run_id, build_id, build_name, project, "
                "log_count, expires_at, outcome) VALUES (%s, %s, 'crashed-build', 'proj', "
                "4, now(), 'deleted')",
                (run_id, build_id),
            )
        self.web_conn.commit()

        conn = _connect("public")
        try:
            domain.recover_interrupted_runs(conn)
        finally:
            conn.close()

        resp = self.client.get(f"/cleanup/runs/{run_id}")
        self.assertEqual(resp.status_code, 200)
        body = resp.get_data(as_text=True)
        self.assertIn("已中断", body)
        self.assertIn("crashed-build", body)
        self.assertIn("整组删除构建数", body)
        self.assertIn("批次处理明细", body)
        with self.web_conn.cursor() as cur:
            cur.execute("SELECT status FROM cleanup_runs WHERE id = %s", (run_id,))
            self.assertEqual(cur.fetchone()[0], "interrupted")
        self.web_conn.commit()

    def test_guard_flow_via_forms(self):
        self._login()
        with self.web_conn.cursor() as cur:
            cur.execute("SELECT id FROM builds WHERE name = 'web-expired'")
            build_id = cur.fetchone()[0]
        self.web_conn.commit()

        resp = self.client.post(
            f"/builds/{build_id}/guard", data={"reason": "工单-42"}, follow_redirects=True
        )
        self.assertEqual(resp.status_code, 200)
        self.assertIn("保全事务", resp.get_data(as_text=True))

        # 保全开启时清理会跳过它；另一个已过期的构建照常删除。
        self.client.post("/cleanup", data={"limit": "5"}, follow_redirects=True)
        with self.web_conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM builds WHERE id = %s", (build_id,))
            self.assertEqual(cur.fetchone()[0], 1)
        self.web_conn.commit()

        resp = self.client.post(f"/builds/{build_id}/guard/commit", follow_redirects=True)
        self.assertIn("已提交", resp.get_data(as_text=True))
        with self.web_conn.cursor() as cur:
            cur.execute("SELECT state FROM guard_events WHERE build_id = %s ORDER BY id DESC",
                        (build_id,))
            self.assertEqual(cur.fetchone()[0], "committed")
            cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s", (build_id,))
            self.assertEqual(cur.fetchone()[0], 3)
        self.web_conn.commit()


if __name__ == "__main__":
    unittest.main(verbosity=2)
