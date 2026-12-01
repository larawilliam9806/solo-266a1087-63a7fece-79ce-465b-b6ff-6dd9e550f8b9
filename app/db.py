"""数据库连接、Schema 初始化与清理批次互斥锁。"""
from __future__ import annotations

import os
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

import psycopg
from flask import current_app, g
from psycopg import Connection

SCHEMA_PATH = Path(__file__).with_name("schema.sql")

# 清理批次互斥：同一时刻只允许一个批次在跑，避免批次上限被并发批次放大。
CLEANUP_MUTEX_LOCK = 0x5A_F2
SCHEMA_INIT_LOCK = 0x5A_F3
# 每个批次一条会话级租约锁（key 由批次号确定）。批次正常结束会释放；进程崩溃
# 时 PostgreSQL 会随会话关闭自动释放。启动时据此判断未结束批次是"仍在执行"
# （锁被活动会话持有）还是"已中断"（无人持有）。
CLEANUP_RUN_LEASE_PREFIX = "cleanup-run-lease:"


def get_conn() -> Connection:
    """每个 Flask 请求复用一条连接，请求结束由 teardown 关闭。"""
    if "db" not in g:
        g.db = psycopg.connect(current_app.config["DATABASE_URL"], autocommit=False)
    return g.db


def close_conn(exc: BaseException | None = None) -> None:
    conn: Connection | None = g.pop("db", None)
    if conn is None:
        return
    try:
        if not conn.closed:
            if exc is not None:
                conn.rollback()
            conn.close()
    except Exception:  # 关闭阶段的错误不应覆盖原始异常
        pass


def wait_for_db(database_url: str, timeout_s: float = 40.0) -> None:
    deadline = time.monotonic() + timeout_s
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with psycopg.connect(database_url, connect_timeout=3):
                return
        except psycopg.OperationalError as exc:  # 数据库容器尚未就绪
            last_error = exc
            time.sleep(0.75)
    raise RuntimeError(f"数据库在 {timeout_s:.0f}s 内不可用: {last_error}")


def init_schema(conn: Connection) -> None:
    """幂等建表。调用方应持有 seed_bootstrap_lock，多 worker 启动时才不会互相打架。

    逐条执行：schema 中没有函数体/美元引号，按分号切分安全，也兼容不支持一次
    执行多语句的驱动配置。
    """
    statements = [s.strip() for s in SCHEMA_PATH.read_text(encoding="utf-8").split(";")]
    with conn.cursor() as cur:
        for statement in statements:
            if statement:
                cur.execute(statement)
    conn.commit()


def database_url_from_env() -> str:
    return os.environ.get(
        "DATABASE_URL",
        "postgresql://cleanup:cleanup_pw@localhost:5432/cleanup",
    )


@contextmanager
def seed_bootstrap_lock(conn: Connection) -> Iterator[None]:
    """启动期串行锁：建表 / 建账号 / 灌演示数据在多 worker 下只做一遍。

    advisory lock 需要一张已存在的表？不需要——它是会话级的，先加锁再建表。
    """
    conn.commit()
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(%s)", (SCHEMA_INIT_LOCK,))
    conn.commit()
    try:
        yield
    finally:
        conn.rollback()
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_unlock(%s)", (SCHEMA_INIT_LOCK,))
        conn.commit()


def _acquire_mutex(conn: Connection) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s)", (CLEANUP_MUTEX_LOCK,))
        got = bool(cur.fetchone()[0])
    conn.commit()
    return got


def begin_snapshot(conn: Connection) -> None:
    """页面只读查询前固定一个快照。

    同页要展示批次合计与逐组明细；两者分别在不同语句读取，若期间有新的组提交，
    READ COMMITTED 会看到不同版本。用 REPEATABLE READ 保证同一页的合计、明细、
    状态来自同一快照（清理过程中刷新也不会自相矛盾）。
    若连接已处于事务中，退化为 READ COMMITTED；不影响一致性，因为每组明细与
    计数本身就是同一事务写入的。
    """
    try:
        with conn.cursor() as cur:
            cur.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
    except psycopg.Error:
        # 已在事务中：无法再提升隔离级别，沿用当前事务即可。
        try:
            conn.rollback()
        except psycopg.Error:
            pass


def _lease_key_sql(param: str) -> str:
    """由批次号派生的 64 位 advisory lock key，保证持有/释放用同一把锁。"""
    return f"hashtextextended('{CLEANUP_RUN_LEASE_PREFIX}' || {param}::text, 0)"


def _lease_objid_sql() -> str:
    return f"(({_lease_key_sql('%s')})::bigint & 4294967295)"


def _lease_classid_sql() -> str:
    return f"((({_lease_key_sql('%s')})::bigint >> 32) & 4294967295)"


def acquire_run_lease(conn: Connection, run_id: int) -> bool:
    """尝试持有某个清理批次的租约（会话级，不阻塞）。"""
    with conn.cursor() as cur:
        cur.execute(f"SELECT pg_try_advisory_lock({_lease_key_sql('%s')})", (run_id,))
        return bool(cur.fetchone()[0])


def run_lease_is_free(conn: Connection, run_id: int) -> bool:
    """批次租约是否无人持有（即执行该批次的会话已不存在）。

    这里不是"抢锁"：在一段时间内反复观察 ``pg_locks``，确认这把锁从未被任何
    会话持有。不能用 try_advisory_lock 判断，因为刚释放的锁会被本会话重新拿到，
    无法区分"会话已断"与"仍在执行"。
    """
    checks = 3
    interval_s = 0.15
    for i in range(checks):
        with conn.cursor() as cur:
            # pg_advisory_lock(bigint) 在 pg_locks 中拆为 classid(高 32 位) /
            # objid(低 32 位)，objsubid 固定为 1。
            cur.execute(
                "SELECT count(*) FROM pg_locks l "
                "JOIN pg_stat_activity a ON a.pid = l.pid "
                "WHERE l.locktype = 'advisory' "
                f"AND l.objsubid = 1 AND l.objid = {_lease_objid_sql()} "
                f"AND l.classid = {_lease_classid_sql()} "
                "AND a.datname = current_database()",
                (run_id, run_id),
            )
            holders = int(cur.fetchone()[0])
        conn.commit()
        if holders:
            return False
        if i < checks - 1:
            time.sleep(interval_s)
    return True


def release_run_lease(conn: Connection, run_id: int) -> None:
    """尽力释放批次租约；连接已断开时由 PostgreSQL 自动回收。"""
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT pg_advisory_unlock({_lease_key_sql('%s')})", (run_id,))
        conn.commit()
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass


@contextmanager
def try_cleanup_mutex(conn: Connection) -> Iterator[bool]:
    """会话级 advisory lock：拿不到立即返回 False，由调用方提示稍后再试。"""
    try:
        got = _acquire_mutex(conn)
    except Exception:
        conn.rollback()
        got = False
    try:
        yield got
    finally:
        if got:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_unlock(%s)", (CLEANUP_MUTEX_LOCK,))
            conn.commit()
