"""领域逻辑：保全事务与整组清理。

并发语义（同一构建维度）：

* 开启保全：事务内 ``SELECT ... FOR KEY SHARE`` 锁定构建行（与 DELETE 的排他行锁
  互斥），写入 ``state='open'`` 的 guard_events；open 记录即"保全事务锁"，对所有
  worker 可见。
* 清理单组构建：事务内 ``SELECT ... FOR UPDATE NOWAIT``：
  - 拿不到行锁（保全开启/提交事务正在处理该行）-> locked，跳过，继续下一个；
  - 拿到锁后复核 guard：open -> locked，committed -> preserved（整组保留）；
  - 都没有 -> 同一事务 DELETE 构建，日志随外键级联整组删除。
  提交先后即竞争裁决；被跳过的构建留在候选集合里，下一批仍会检查。
* 提交保全：事务内 ``FOR UPDATE`` 锁构建行后把 open 改为 committed。若构建已不存在
  （清理先提交），返回 ``logs_cleaned``，提示"该构建的日志已清理"，不会伪成功。
* 清理批次互斥：同一时刻只允许一个批次，避免批次上限被并发批次放大。
* 批次进度落库：每处理完一组（删除/跳过/失败）就在**同一事务**里写入
  ``cleanup_run_items`` 明细并累计 ``cleanup_runs`` 计数；进程中途退出时，
  已提交的删除与明细、计数保持一致，不会出现"整组已删、批次显示 0 组"。
* 中断识别：每个批次持有会话级 advisory lock（租约）。正常结束时释放；
  进程崩溃后 PostgreSQL 随会话断开自动释放。服务启动时对仍为 ``running``
  的批次尝试取租约：取到 = 无人执行 -> 标记 ``interrupted``；取不到 =
  仍有活动会话在执行 -> 继续显示"进行中"。

"整组"语义：``builds`` 是一条构建记录，``build_logs`` 是它的多条日志，外键
``ON DELETE CASCADE``，删构建即整组删日志；``expires_at`` 取组内最早到期时间。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional

from psycopg import Connection
from psycopg.errors import LockNotAvailable, UniqueViolation

from .db import acquire_run_lease, release_run_lease, run_lease_is_free, try_cleanup_mutex


class DomainError(Exception):
    """可直接展示给值班员的业务错误。"""


@dataclass
class GuardInfo:
    id: int
    state: str
    reason: str
    actor: str
    opened_at: Any
    resolved_at: Any = None
    resolved_by: Optional[str] = None

    @property
    def is_open(self) -> bool:
        return self.state == "open"

    @property
    def is_committed(self) -> bool:
        return self.state == "committed"

    def label(self) -> str:
        return {
            "open": "保全事务进行中",
            "committed": "已保全",
            "rolled_back": "已回滚",
        }.get(self.state, self.state)


@dataclass
class BuildRow:
    id: int
    name: str
    project: str
    branch: Optional[str]
    status: str
    expires_at: Any
    created_at: Any
    log_count: int
    total_bytes: int
    guard: Optional[GuardInfo] = None
    expired: bool = False

    @property
    def guard_state(self) -> str:
        return self.guard.state if self.guard else "none"

    @property
    def superlocked(self) -> bool:
        """整组不能清理：保全进行中或已保全。"""
        return bool(self.guard and self.guard.state in ("open", "committed"))


@dataclass
class DeleteOutcome:
    run_id: Optional[int]
    batch_limit: int
    deleted: list[dict] = field(default_factory=list)
    skipped: list[dict] = field(default_factory=list)
    skipped_locked: list[dict] = field(default_factory=list)
    skipped_preserved: list[dict] = field(default_factory=list)
    failed: list[dict] = field(default_factory=list)
    remaining_eligible: int = 0
    total_deleted_logs: int = 0
    mutex_busy: bool = False
    elapsed_ms: int = 0
    status: str = "finished"
    error: Optional[str] = None

    @property
    def interrupted(self) -> bool:
        return self.status == "interrupted"

    @property
    def reached_limit(self) -> bool:
        return len(self.deleted) >= self.batch_limit


_GUARD_COLUMNS = "g.id, g.state, g.reason, g.actor, g.opened_at, g.resolved_at, g.resolved_by"

_BUILD_SELECT = f"""
    SELECT b.id, b.name, b.project, b.branch, b.status, b.expires_at, b.created_at,
           COALESCE(l.log_count, 0), COALESCE(l.total_bytes, 0),
           {_GUARD_COLUMNS}
      FROM builds b
      LEFT JOIN (
          SELECT build_id, count(*) AS log_count, sum(bytes) AS total_bytes
            FROM build_logs GROUP BY build_id
      ) l ON l.build_id = b.id
      LEFT JOIN LATERAL (
          SELECT g.* FROM guard_events g
           WHERE g.build_id = b.id AND g.state IN ('open', 'committed')
           ORDER BY (g.state = 'open') DESC, g.id DESC
           LIMIT 1
      ) g ON TRUE
"""


def _guard_from_row(row: Optional[tuple]) -> Optional[GuardInfo]:
    if not row:
        return None
    return GuardInfo(
        id=row[0], state=row[1], reason=row[2] or "", actor=row[3],
        opened_at=row[4], resolved_at=row[5], resolved_by=row[6],
    )


def _build_from_row(row: tuple, now: datetime) -> BuildRow:
    build = BuildRow(
        id=row[0], name=row[1], project=row[2], branch=row[3], status=row[4],
        expires_at=row[5], created_at=row[6], log_count=row[7], total_bytes=row[8],
        guard=_guard_from_row(row[9:16]),
    )
    build.expired = build.expires_at <= now
    return build


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def load_builds(conn: Connection, *, expired_only: bool = False,
                limit: Optional[int] = None, now: Optional[datetime] = None) -> list[BuildRow]:
    now = now or _utcnow()
    sql = _BUILD_SELECT
    params: list[Any] = []
    if expired_only:
        sql += " WHERE b.expires_at <= %s"
        params.append(now)
    sql += " ORDER BY b.expires_at ASC, b.id ASC"
    if limit is not None:
        sql += " LIMIT %s"
        params.append(limit)
    with conn.cursor() as cur:
        cur.execute(sql, params)
        rows = cur.fetchall()
    return [_build_from_row(r, now) for r in rows]


def fetch_build(conn: Connection, build_id: int) -> Optional[BuildRow]:
    with conn.cursor() as cur:
        cur.execute(_BUILD_SELECT + " WHERE b.id = %s", (build_id,))
        row = cur.fetchone()
    return _build_from_row(row, _utcnow()) if row else None


def fetch_logs(conn: Connection, build_id: int) -> list[dict]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT seq, content, bytes, expires_at FROM build_logs "
            "WHERE build_id = %s ORDER BY seq",
            (build_id,),
        )
        return [
            {"seq": r[0], "content": r[1], "bytes": r[2], "expires_at": r[3]}
            for r in cur.fetchall()
        ]


def build_exists(conn: Connection, build_id: int) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM builds WHERE id = %s", (build_id,))
        return cur.fetchone() is not None


def count_logs(conn: Connection, build_id: int) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s", (build_id,))
        return int(cur.fetchone()[0])


# ---------------------------------------------------------------- 保全事务

def begin_guard(conn: Connection, build_id: int, actor: str, reason: str = "") -> GuardInfo:
    """开启保全事务（open 记录即锁）。构建已被清理时立即提示。"""
    reason = reason.strip()
    try:
        with conn.cursor() as cur:
            # FOR KEY SHARE 与 DELETE 的排他行锁互斥：要么拿到构建，要么得知已被删除。
            cur.execute("SELECT 1 FROM builds WHERE id = %s FOR KEY SHARE", (build_id,))
            if cur.fetchone() is None:
                conn.rollback()
                raise DomainError("该构建不存在，可能已被清理。")

            cur.execute(
                f"SELECT {_GUARD_COLUMNS} FROM guard_events g "
                "WHERE g.build_id = %s AND g.state = 'open'",
                (build_id,),
            )
            existing = _guard_from_row(cur.fetchone())
            if existing is not None:
                conn.rollback()
                raise DomainError(
                    f"该构建已有进行中的保全事务（{existing.actor} 开启），"
                    "请先提交或回滚。"
                )

            cur.execute(
                "INSERT INTO guard_events (build_id, state, reason, actor) "
                "VALUES (%s, 'open', %s, %s) "
                "RETURNING id, state, reason, actor, opened_at, resolved_at, resolved_by",
                (build_id, reason, actor),
            )
            guard = _guard_from_row(cur.fetchone())
        conn.commit()
        return guard
    except UniqueViolation:
        conn.rollback()
        raise DomainError("该构建已有进行中的保全事务，请刷新后重试。") from None
    except DomainError:
        raise
    except Exception:
        conn.rollback()
        raise


def commit_guard(conn: Connection, build_id: int, actor: str) -> dict:
    """提交保全：保留整组日志。若清理先提交，则提示该构建的日志已清理。"""
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT id FROM builds WHERE id = %s FOR UPDATE", (build_id,))
            if cur.fetchone() is None:
                conn.rollback()
                return {
                    "status": "logs_cleaned",
                    "message": "提交失败：该构建的日志已被清理，无法再保全。",
                }

            cur.execute(
                "SELECT id, actor FROM guard_events "
                "WHERE build_id = %s AND state = 'open' FOR UPDATE",
                (build_id,),
            )
            row = cur.fetchone()
            if row is None:
                conn.rollback()
                raise DomainError("没有可提交的保全事务（可能已回滚）。")
            if row[1] != actor:
                conn.rollback()
                raise DomainError(f"该保全事务由 {row[1]} 开启，不能由你提交。")

            cur.execute(
                "UPDATE guard_events SET state = 'committed', resolved_at = now(), "
                "resolved_by = %s WHERE id = %s RETURNING id, resolved_at",
                (actor, row[0]),
            )
            event_id, resolved_at = cur.fetchone()
        conn.commit()
        return {
            "status": "committed",
            "message": "保全已提交，该构建整组日志将被保留，不再参与清理。",
            "guard_id": event_id,
            "resolved_at": resolved_at,
        }
    except Exception:
        conn.rollback()
        raise


def force_rollback_guard(conn: Connection, build_id: int, actor: str, *,
                         forced: bool = False) -> dict:
    """回滚保全。forced=True 仅允许管理员，用于回收他人遗留的 open 事务。"""
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, actor FROM guard_events "
                "WHERE build_id = %s AND state = 'open' FOR UPDATE",
                (build_id,),
            )
            row = cur.fetchone()
            if row is None:
                conn.rollback()
                raise DomainError("没有可回滚的保全事务。")
            if row[1] != actor and not forced:
                conn.rollback()
                raise DomainError(f"该保全事务由 {row[1]} 开启，不能由你回滚。")
            cur.execute(
                "UPDATE guard_events SET state = 'rolled_back', resolved_at = now(), "
                "resolved_by = %s WHERE id = %s",
                (f"{actor}:force" if forced else actor, row[0]),
            )
        conn.commit()
        return {"status": "rolled_back", "message": "保全已回滚，该构建恢复为可清理状态。"}
    except Exception:
        conn.rollback()
        raise


def rollback_guard(conn: Connection, build_id: int, actor: str) -> dict:
    return force_rollback_guard(conn, build_id, actor, forced=False)


def release_stale_open_guards(conn: Connection, max_age_hours: int = 12) -> int:
    """回收超龄未处理的 open 保全。

    本实现的 open 记录跨请求存活，不依赖某条数据库会话，因此进程重启不会遗留
    不可回滚的锁；但值班员忘记提交/回滚时会一直挡住清理，故按超龄回滚。
    管理员也可在操作台手动强制回滚。
    """
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE guard_events SET state = 'rolled_back', resolved_at = now(), "
            "resolved_by = 'system:stale-timeout' "
            "WHERE state = 'open' AND opened_at < now() - make_interval(secs => %s)",
            (max_age_hours * 3600,),
        )
        count = cur.rowcount
    conn.commit()
    return count


def list_open_guards(conn: Connection) -> list[dict]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT g.id, g.build_id, b.name, b.project, g.reason, g.actor, g.opened_at, "
            "b.expires_at "
            "FROM guard_events g JOIN builds b ON b.id = g.build_id "
            "WHERE g.state = 'open' ORDER BY g.opened_at ASC"
        )
        return [
            {"guard_id": r[0], "build_id": r[1], "build_name": r[2], "project": r[3],
             "reason": r[4] or "", "actor": r[5], "opened_at": r[6], "expires_at": r[7]}
            for r in cur.fetchall()
        ]


# ---------------------------------------------------------------- 清理批次

def _record_item(conn: Connection, run_id: int, item: dict, kind: str) -> None:
    """写入一条批次明细。调用方与删除/计数在同一事务内，一起提交。"""
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO cleanup_run_items (run_id, build_id, build_name, "
            "project, log_count, expires_at, outcome, error) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
            (run_id, item["build_id"], item["build_name"],
             item.get("project"), item.get("log_count", 0),
             item["expires_at"], kind, item.get("error")),
        )


def _bump_run(conn: Connection, run_id: int, *, deleted_builds: int = 0,
              deleted_logs: int = 0, skipped_locked: int = 0,
              skipped_preserved: int = 0, failed_builds: int = 0) -> None:
    """累计批次计数。与明细同事务，保证同一页的合计和明细永远对得上。"""
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE cleanup_runs SET deleted_builds = deleted_builds + %s, "
            "deleted_logs = deleted_logs + %s, skipped_locked = skipped_locked + %s, "
            "skipped_preserved = skipped_preserved + %s, failed_builds = failed_builds + %s "
            "WHERE id = %s",
            (deleted_builds, deleted_logs, skipped_locked, skipped_preserved,
             failed_builds, run_id),
        )


def _delete_build(conn: Connection, build_id: int, run_id: Optional[int] = None,
                  item: Optional[dict] = None) -> tuple[str, int]:
    """删除一组构建、写明细并累计批次计数，全部在同一个事务里提交。

    返回 outcome：deleted / locked / preserved / gone / failed。
    任一环节（删除或明细/计数写入）失败都整体回滚：该组构建及其全部日志原样
    保留，不会出现"日志删了但明细没留下"。
    """
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM builds WHERE id = %s FOR UPDATE NOWAIT", (build_id,)
            )
            if cur.fetchone() is None:
                conn.rollback()
                return "gone", 0

            # 拿到行锁后复核：覆盖"扫描时无保全、随后才写入保全"的窗口。
            cur.execute(
                "SELECT state FROM guard_events WHERE build_id = %s "
                "AND state IN ('open', 'committed') "
                "ORDER BY (state = 'open') DESC, id DESC LIMIT 1",
                (build_id,),
            )
            guard = cur.fetchone()
            if guard is not None:
                conn.rollback()
                return ("preserved" if guard[0] == "committed" else "locked"), 0

            # 复核到期：不让"扫描之后才到期"的构建被提前删除。
            cur.execute(
                "SELECT b.expires_at <= now() FROM builds b WHERE b.id = %s", (build_id,)
            )
            if not cur.fetchone()[0]:
                conn.rollback()
                return "gone", 0

            cur.execute("SELECT count(*) FROM build_logs WHERE build_id = %s", (build_id,))
            log_count = int(cur.fetchone()[0])
            cur.execute("DELETE FROM builds WHERE id = %s", (build_id,))
            if cur.rowcount != 1:
                conn.rollback()
                return "gone", 0

            if run_id is not None and item is not None:
                item["log_count"] = log_count
                _record_item(conn, run_id, item, "deleted")
                _bump_run(conn, run_id, deleted_builds=1, deleted_logs=log_count)
        conn.commit()
        return "deleted", log_count
    except LockNotAvailable:
        conn.rollback()
        return "locked", 0
    except Exception:
        conn.rollback()
        raise


def _record_outcome(conn: Connection, run_id: int, item: dict, kind: str) -> None:
    """非删除结果（locked / preserved / failed）的明细与计数落库。"""
    with conn.cursor() as cur:
        _record_item(conn, run_id, item, kind)
        if kind == "locked":
            _bump_run(conn, run_id, skipped_locked=1)
        elif kind == "preserved":
            _bump_run(conn, run_id, skipped_preserved=1)
        else:
            _bump_run(conn, run_id, failed_builds=1)
    conn.commit()


def run_cleanup(conn: Connection, actor: str, limit: int) -> DeleteOutcome:
    """按到期先后整组删除未保全的过期日志及其构建记录，最多 limit 组。

    被保全锁住的构建只跳过、不消耗上限，继续处理其他构建；它们仍留在可清理
    集合中，下一批会再次被检查。每处理完一组就落库明细与计数，进程中途退出
    也能保留已删除的实际结果；正常结束时把批次标记为 finished。
    """
    if limit < 1:
        raise DomainError("每批构建数上限必须大于 0。")

    outcome = DeleteOutcome(run_id=None, batch_limit=limit)

    with try_cleanup_mutex(conn) as got:
        if not got:
            outcome.mutex_busy = True
            outcome.remaining_eligible = count_eligible(conn)
            return outcome

        started = _utcnow()
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO cleanup_runs (actor, batch_limit, status, started_at) "
                "VALUES (%s, %s, 'running', %s) RETURNING id",
                (actor, limit, started),
            )
            outcome.run_id = int(cur.fetchone()[0])
            # 在提交批次行之前先持有租约：任何能看到 running 行的会话，都能看到
            # 这把锁已被本会话持有，启动恢复不会误判为"已中断"。
            leased = acquire_run_lease(conn, outcome.run_id)
        conn.commit()

        candidates = load_builds(conn, expired_only=True, now=_utcnow())
        conn.commit()

        try:
            for build in candidates:
                if len(outcome.deleted) >= limit:
                    break
                item = {
                    "build_id": build.id,
                    "build_name": build.name,
                    "project": build.project,
                    "branch": build.branch,
                    "expires_at": build.expires_at,
                    "log_count": build.log_count,
                }
                try:
                    result, log_count = _delete_build(
                        conn, build.id, outcome.run_id, dict(item)
                    )
                except Exception as exc:  # 单个构建失败不拖垮整批
                    error = str(exc)[:200]
                    failed = dict(item, error=error)
                    outcome.failed.append(failed)
                    try:
                        _record_outcome(conn, outcome.run_id, failed, "failed")
                    except Exception:  # 连明细都写不进去时，本组构建仍完好保留
                        conn.rollback()
                        failed["error"] = f"{error}（明细记录失败）"
                        outcome.failed[-1] = failed
                    continue

                if result == "deleted":
                    item["log_count"] = log_count
                    outcome.deleted.append(item)
                    outcome.total_deleted_logs += log_count
                elif result in ("locked", "preserved"):
                    # 被跳过/保留的构建也落明细，便于核对合计与明细。
                    outcome.skipped.append(item)
                    if result == "locked":
                        outcome.skipped_locked.append(item)
                    else:
                        outcome.skipped_preserved.append(item)
                    try:
                        _record_outcome(conn, outcome.run_id, item, result)
                    except Exception:
                        conn.rollback()
                # gone：扫描后被其他批次删除，不记录

            outcome.remaining_eligible = count_eligible(conn)
            _finish_run(conn, outcome, status="finished")
        except BaseException as exc:
            conn.rollback()
            outcome.status = "interrupted"
            outcome.error = str(exc)[:200]
            try:
                outcome.remaining_eligible = count_eligible(conn)
            except Exception:
                conn.rollback()
            try:
                _finish_run(conn, outcome, status="interrupted", error=outcome.error)
            except Exception:
                conn.rollback()
            raise
        finally:
            outcome.elapsed_ms = int((_utcnow() - started).total_seconds() * 1000)
            if leased:
                release_run_lease(conn, outcome.run_id)
    return outcome


def _finish_run(conn: Connection, outcome: DeleteOutcome, *, status: str,
                error: Optional[str] = None) -> None:
    """把批次收尾（正常结束或异常中断）落库。

    计数由每组的实时累加得来，这里只补收尾字段；明细已逐组写入。
    """
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE cleanup_runs SET status = %s, remaining_eligible = %s, "
            "finished_at = now(), error = COALESCE(%s, error) WHERE id = %s",
            (status, outcome.remaining_eligible, error, outcome.run_id),
        )
    conn.commit()


def post_cleanup_summary(outcome: DeleteOutcome) -> str:
    """把一次批次结果压缩成值班员可读的一句话。"""
    if outcome.mutex_busy:
        return "另一个清理批次正在执行，请稍后再试。"
    if not outcome.deleted and not outcome.skipped and not outcome.failed:
        return "没有可清理的过期构建。"
    msg = (
        f"批次 #{outcome.run_id} 完成：整组删除 {len(outcome.deleted)} 个构建、"
        f"{outcome.total_deleted_logs} 条日志。"
    )
    if outcome.skipped_locked:
        msg += f" 跳过 {len(outcome.skipped_locked)} 个被保全事务锁住的构建（下一批仍会检查）。"
    if outcome.skipped_preserved:
        msg += f" 保留 {len(outcome.skipped_preserved)} 个已保全构建。"
    if outcome.failed:
        msg += f" {len(outcome.failed)} 个构建删除失败，详见批次记录。"
    if outcome.remaining_eligible:
        msg += f" 仍有 {outcome.remaining_eligible} 个过期构建待处理。"
    return msg


def recover_interrupted_runs(conn: Connection) -> int:
    """服务启动时收尾上次进程遗留的 running 批次。

    每个批次在执行期间持有会话级租约锁；进程正常结束会释放，崩溃退出后 PostgreSQL
    会随会话断开自动释放。因此：

    * 能取到租约 -> 已没有活动会话在跑，标记 ``interrupted``，已落库的明细与计数
      保持原样，值班员可打开原批次链接看到实际删掉的构建与各组日志条数；
    * 取不到租约 -> 仍有 worker 正在执行，保持 ``running``（页面显示进行中）。

    网络级故障（数据库连接被掐断）时无法确认租约状态，批次保持 running，
    等待下次启动或租约自然释放，不做误判。
    """
    interrupted = 0
    with conn.cursor() as cur:
        cur.execute(
            "SELECT id FROM cleanup_runs WHERE status = 'running' "
            "AND finished_at IS NULL ORDER BY id"
        )
        pending = [row[0] for row in cur.fetchall()]
    conn.commit()

    for run_id in pending:
        if not run_lease_is_free(conn, run_id):
            # 有活动会话持锁：批次仍在执行。
            continue
        try:
            with conn.cursor() as cur:
                # 重启前已删掉的构建不会出现在 running 批次明细里（每组与删除
                # 同事务写入），因此这里只补状态与收尾字段，不重算计数。
                cur.execute(_COUNT_ELIGIBLE_SQL)
                remaining = int(cur.fetchone()[0])
                cur.execute(
                    "UPDATE cleanup_runs SET status = 'interrupted', finished_at = now(), "
                    "remaining_eligible = %s, error = COALESCE(error, %s) "
                    "WHERE id = %s AND status = 'running'",
                    (remaining,
                     "清理进程在批次执行中途退出，已保留中断前实际删除的构建与日志条数。",
                     run_id),
                )
            conn.commit()
            interrupted += 1
        except Exception:
            conn.rollback()
            raise
    return interrupted


def count_eligible(conn: Connection) -> int:
    """剩余可清理的过期构建数：排除保全进行中/已保全的构建。"""
    with conn.cursor() as cur:
        cur.execute(_COUNT_ELIGIBLE_SQL)
        count = int(cur.fetchone()[0])
    conn.commit()
    return count


# 可清理的过期构建：排除保全进行中/已保全的构建。批次收尾和中断恢复共用。
_COUNT_ELIGIBLE_SQL = (
    "SELECT count(*) FROM builds b WHERE b.expires_at <= now() "
    "AND NOT EXISTS (SELECT 1 FROM guard_events g WHERE g.build_id = b.id "
    "                AND g.state IN ('open', 'committed'))"
)


def _run_from_row(r: tuple) -> dict:
    return {
        "id": r[0], "actor": r[1], "batch_limit": r[2], "status": r[3],
        "deleted_builds": r[4], "deleted_logs": r[5], "skipped_locked": r[6],
        "skipped_preserved": r[7], "failed_builds": r[8], "remaining_eligible": r[9],
        "error": r[10], "started_at": r[11], "finished_at": r[12],
        "running": r[3] == "running",
        "interrupted": r[3] == "interrupted",
    }


_RUN_SELECT = (
    "SELECT id, actor, batch_limit, status, deleted_builds, deleted_logs, "
    "skipped_locked, skipped_preserved, failed_builds, remaining_eligible, error, "
    "started_at, finished_at FROM cleanup_runs"
)


def fetch_run(conn: Connection, run_id: int) -> Optional[dict]:
    with conn.cursor() as cur:
        cur.execute(_RUN_SELECT + " WHERE id = %s", (run_id,))
        r = cur.fetchone()
    return _run_from_row(r) if r is not None else None


def fetch_runs(conn: Connection, limit: int = 20) -> list[dict]:
    with conn.cursor() as cur:
        cur.execute(_RUN_SELECT + " ORDER BY id DESC LIMIT %s", (limit,))
        rows = cur.fetchall()
    return [_run_from_row(r) for r in rows]


def fetch_run_items(conn: Connection, run_ids: list[int]) -> dict[int, list[dict]]:
    if not run_ids:
        return {}
    with conn.cursor() as cur:
        cur.execute(
            "SELECT run_id, build_id, build_name, project, log_count, expires_at, outcome, "
            "error FROM cleanup_run_items WHERE run_id = ANY(%s) "
            "ORDER BY expires_at, build_id",
            (run_ids,),
        )
        out: dict[int, list[dict]] = {}
        for r in cur.fetchall():
            out.setdefault(r[0], []).append(
                {"build_id": r[1], "build_name": r[2], "project": r[3],
                 "log_count": r[4], "expires_at": r[5], "outcome": r[6],
                 "error": r[7]}
            )
        return out


def fetch_stats(conn: Connection) -> dict:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
              (SELECT count(*) FROM builds),
              (SELECT count(*) FROM builds WHERE expires_at <= now()),
              (SELECT count(*) FROM build_logs),
              (SELECT count(*) FROM guard_events WHERE state = 'open'),
              (SELECT count(*) FROM guard_events WHERE state = 'committed'),
              (SELECT count(*) FROM builds b WHERE b.expires_at <= now()
                 AND EXISTS (SELECT 1 FROM guard_events g
                              WHERE g.build_id = b.id
                                AND g.state IN ('open', 'committed')))
            """
        )
        row = cur.fetchone()
    conn.commit()
    return {
        "builds": int(row[0]),
        "expired_builds": int(row[1]),
        "logs": int(row[2]),
        "open_guards": int(row[3]),
        "committed_guards": int(row[4]),
        "protected_expired": int(row[5]),
    }
