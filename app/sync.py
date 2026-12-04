"""增量同步 + 换订原子切换。

一致性与失败语义
----------------
1. 源库每条告警写操作与 source_changes 出箱行在同一事务提交；
   同步线程按 change id 水位分批消费，把当前状态 upsert 进下游，
   或在告警已不属于当前订阅范围时从下游清单删除。
2. 换订分两个阶段：
   a. 在源库开启 REPEATABLE READ 事务，一次性读取新站点集合的完整告警
      快照与变更水位 max(change id) —— 切换前已提交的改派/撤销全部在快照内；
   b. 在下游单个事务内 DELETE 全表 -> 批量插入快照 -> 更新 subscription
      （新站点/新代次/新水位）-> 写换订审计。事务提交后新订阅一次性生效，
      其他读者在提交前后看到的都是完整的旧清单或完整的新清单。
3. 任一阶段失败：源快照失败则不碰下游；下游事务失败由数据库回滚，
   subscription 仍是旧行、alerts 仍是旧清单，旧订阅继续由后台循环同步。
4. ops_lock 让“后台同步 / 手动同步 / 换订 / 重置”串行，避免切换与同步交叉。
"""

from __future__ import annotations

import json
import logging
import threading
import time
from datetime import datetime, timezone
from typing import Any

import psycopg

from . import downstream_store, seed
from .config import settings
from .db import db_connect
from .errors import DutyError, SourceUnavailable, SwitchFailed

logger = logging.getLogger("duty.sync")

#: 跨线程串行化所有写下游/读源水位的关键操作
ops_lock = threading.RLock()

#: 最近一次同步状态（供网页轮询）
_last_sync_lock = threading.Lock()
LAST_SYNC: dict[str, Any] = {
    "running": False,
    "ok": None,
    "at": None,
    "processed_changes": 0,
    "upserted": 0,
    "deleted": 0,
    "cursor": None,
    "batches": 0,
    "error": None,
    "interval_seconds": settings.sync_interval,
}

SNAPSHOT_SQL = """
    SELECT id, alert_no, site_code, title, severity, status, version,
           created_at, updated_at, revoked_at
      FROM alerts
     WHERE site_code = ANY(%s)
     ORDER BY alert_no
"""

REPLICA_INSERT_SQL = """
    INSERT INTO alerts
        (id, alert_no, site_code, title, severity, status, version,
         source_updated_at, synced_at)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, now())
"""

REPLICA_UPSERT_SQL = """
    INSERT INTO alerts
        (id, alert_no, site_code, title, severity, status, version,
         source_updated_at, synced_at)
    VALUES (%(id)s, %(alert_no)s, %(site_code)s, %(title)s, %(severity)s,
            %(status)s, %(version)s, %(updated_at)s, now())
    ON CONFLICT (id) DO UPDATE SET
        alert_no = EXCLUDED.alert_no,
        site_code = EXCLUDED.site_code,
        title = EXCLUDED.title,
        severity = EXCLUDED.severity,
        status = EXCLUDED.status,
        version = EXCLUDED.version,
        source_updated_at = EXCLUDED.source_updated_at,
        synced_at = now()
"""

#: 探测源库上是否有“正在写 source_changes”的其他事务。
#: 变更 id 由 identity 序列在 INSERT 时分配，而表级 RowExclusiveLock 在
#: INSERT 语句开始时就持有、直到事务提交/回滚。探测到该锁即意味着可能存在
#: “已分配较小 id、但尚未提交”的变更（提交顺序可能晚于 id 更大的事务），
#: 此时同步/换订水位不得越过本批最大 id。
SOURCE_CHANGES_WRITERS_SQL = """
    SELECT EXISTS (
        SELECT 1
          FROM pg_locks
         WHERE relation = %s::regclass
           AND mode = 'RowExclusiveLock'
           AND granted
           AND pid <> pg_backend_pid()
    ) AS active
"""


def _source_changes_writers_active(src: psycopg.Connection) -> bool:
    """源库 source_changes 上是否存在其他未结束的写事务。"""
    row = src.execute(SOURCE_CHANGES_WRITERS_SQL, ("source_changes",)).fetchone()
    return bool(row and row["active"])


def _set_status(**patch: Any) -> None:
    with _last_sync_lock:
        LAST_SYNC.update(patch)


def get_sync_status() -> dict[str, Any]:
    with _last_sync_lock:
        return dict(LAST_SYNC)


def normalize_sites(raw: Any) -> list[str]:
    """校验并规范化订阅站点列表：去空白、去空项、保序去重。"""
    if not isinstance(raw, list):
        raise DutyError("site_codes 必须是站点编码数组")
    sites: list[str] = []
    seen: set[str] = set()
    for item in raw:
        if not isinstance(item, str):
            raise DutyError("站点编码必须是字符串")
        code = item.strip()
        if not code:
            raise DutyError("站点编码不能为空")
        if len(code) > 64:
            raise DutyError(f"站点编码过长（最多 64 字符）：{code[:20]}...")
        if code not in seen:
            seen.add(code)
            sites.append(code)
    if not sites:
        raise DutyError("订阅至少需要一个站点")
    if len(sites) > 20:
        raise DutyError("一次最多订阅 20 个站点")
    return sites


def sync_once(inject_failure: str | None = None) -> dict[str, Any]:
    """执行一轮增量同步（加锁）。供后台线程与 /api/sync/run 调用。

    ``inject_failure="downstream_batch"`` 仅用于故障演练：在下游批事务内
    提交前主动失败，验证整批回滚与重试不丢变更。
    """
    with ops_lock:
        return _sync_once_locked(inject_failure)


def _sync_once_locked(inject_failure: str | None = None) -> dict[str, Any]:
    _set_status(running=True, error=None)
    started = time.monotonic()
    try:
        with db_connect(settings.downstream_dsn) as ds:
            sub = downstream_store.get_subscription(ds)
            ds.commit()  # 结束上面的只读隐式事务，后续写事务更干净
            if sub is None:
                result = {"ok": True, "skipped": "no_subscription",
                          "processed_changes": 0, "upserted": 0, "deleted": 0,
                          "cursor": 0, "batches": 0}
                _set_status(running=False, at=_now_iso(), **result)
                return result

            sites = list(sub["site_codes"])
            #: 已持久化的安全水位；只有整批应用成功且允许推进时才前移。
            durable_cursor = int(sub["cursor_change_id"])
            processed = upserted = deleted = batches = 0
            conservative_rounds = 0

            while True:
                # 1) 从源库读出本批已提交变更及其当前状态（源库不可达显式转义）
                try:
                    with db_connect(settings.source_dsn) as src:
                        changes = src.execute(
                            """
                            SELECT id, alert_id, alert_no, kind, version, created_at
                              FROM source_changes
                             WHERE id > %s
                             ORDER BY id ASC
                             LIMIT %s
                            """,
                            (durable_cursor, settings.batch_size),
                        ).fetchall()
                        if not changes:
                            break
                        ids = [c["alert_id"] for c in changes]
                        alert_rows = src.execute(
                            """
                            SELECT id, alert_no, site_code, title, severity, status,
                                   version, created_at, updated_at, revoked_at
                              FROM alerts
                             WHERE id = ANY(%s)
                            """,
                            (ids,),
                        ).fetchall()
                        # 读取时刻源库是否还有“已写出箱记录但未提交”的事务。
                        writers_active = _source_changes_writers_active(src)
                except psycopg.OperationalError as exc:
                    raise SourceUnavailable(
                        "源库不可达，本轮增量同步中止；下游继续保留此前已收到的告警。"
                        f"原因：{exc}"
                    ) from exc

                state = {a["id"]: a for a in alert_rows}
                batch_max = int(changes[-1]["id"])

                # 2) 下游单事务应用整批，并推进水位
                with ds.transaction():
                    for change in changes:
                        alert = state.get(change["alert_id"])
                        if alert is None:
                            # 源端已不存在（本项目不做硬删除，这里仅作防御）
                            cur = ds.execute(
                                "DELETE FROM alerts WHERE id = %s",
                                (change["alert_id"],),
                            )
                            deleted += cur.rowcount or 0
                            continue
                        if alert["site_code"] in sites:
                            ds.execute(REPLICA_UPSERT_SQL, alert)
                            upserted += 1
                        else:
                            # 改派后越出当前订阅范围：从物化清单移除
                            cur = ds.execute(
                                "DELETE FROM alerts WHERE id = %s",
                                (alert["id"],),
                            )
                            deleted += cur.rowcount or 0

                    if inject_failure == "downstream_batch":
                        raise RuntimeError(
                            "inject_failure=downstream_batch："
                            "模拟下游一批写入在提交前失败（整事务回滚）"
                        )

                    # 水位推进规则（修复“先写记录、后提交”导致的漏同步）：
                    # 有在途写者时，batch_max 之前可能存在更小的未提交 id；
                    # 若水位跳到 batch_max，那笔变更提交后将永远不满足
                    # id > cursor。此时水位保持在本批之前的安全水位；本批
                    # 镜像结果已随事务落库（应用幂等），下轮从同一水位重扫。
                    # 无在途写者时，编号空缺只可能来自回滚（序列空洞），
                    # 可安全越过，水位推进到 batch_max。
                    new_cursor = durable_cursor if writers_active else batch_max
                    ds.execute(
                        """
                        UPDATE subscription
                           SET cursor_change_id = %s, updated_at = now()
                         WHERE id = 1
                        """,
                        (new_cursor,),
                    )
                    ds.execute(
                        """
                        INSERT INTO sync_log (direction, action, detail)
                        VALUES ('sync', 'batch', %s)
                        """,
                        (json.dumps(
                            {
                                "from_cursor": durable_cursor,
                                "to_cursor": new_cursor,
                                "batch_max_id": batch_max,
                                "changes": len(changes),
                                "scope_sites": sites,
                                "source_writers_active": writers_active,
                                "mode": (
                                    "hold_safe_cursor"
                                    if writers_active else "advance"
                                ),
                            },
                            ensure_ascii=False,
                        ),),
                    )

                durable_cursor = new_cursor
                processed += len(changes)
                batches += 1

                if writers_active:
                    conservative_rounds += 1
                    logger.info(
                        "sync holds cursor #%s (batch max #%s, %s changes) while "
                        "source_changes has in-flight writers; next round replays",
                        durable_cursor, batch_max, len(changes),
                    )
                    # 水位未越过在途区间，结束本轮；下一轮从同一安全水位重扫。
                    break
                if len(changes) < settings.batch_size:
                    break

            result = {
                "ok": True,
                "processed_changes": processed,
                "upserted": upserted,
                "deleted": deleted,
                "cursor": durable_cursor,
                "batches": batches,
                "conservative_rounds": conservative_rounds,
                "scope_sites": sites,
                "duration_ms": int((time.monotonic() - started) * 1000),
            }
            _set_status(running=False, at=_now_iso(), error=None, **result)
            logger.info("sync round done: %s", result)
            return result
    except Exception as exc:
        _set_status(
            running=False,
            ok=False,
            at=_now_iso(),
            error=f"{type(exc).__name__}: {exc}",
        )
        logger.warning("sync round failed: %s", exc)
        raise


def _record_failed_switch(
    ds: psycopg.Connection,
    *,
    generation: int,
    old_sites: list[str],
    new_sites: list[str],
    alert_count: int,
    error: str,
) -> None:
    """换订失败也留审计；审计写入本身失败（如下游宕机）则静默放弃。"""
    try:
        with ds.transaction():
            ds.execute(
                """
                INSERT INTO switch_history
                    (generation, old_sites, new_sites, snapshot_cursor,
                     alert_count, result, stage, error)
                VALUES (%s, %s, %s, 0, %s, 'failed', 'switch', %s)
                """,
                (generation, old_sites, new_sites, alert_count, error[:1000]),
            )
    except Exception:  # noqa: BLE001 - 审计失败不能掩盖原始换订错误
        logger.exception("failed to record switch failure history")


def switch_subscription(
    new_sites_raw: Any,
    *,
    inject_failure: str | None = None,
) -> dict[str, Any]:
    """把下游订阅整体切换到新站点集合。失败时旧订阅与旧清单原样保留。"""
    sites = normalize_sites(new_sites_raw)
    if inject_failure not in (None, "downstream_commit"):
        raise DutyError(f"不支持的故障注入类型：{inject_failure!r}")

    with ops_lock:
        with db_connect(settings.downstream_dsn) as ds:
            sub = downstream_store.get_subscription(ds)
            ds.commit()
            if sub is None:
                raise DutyError(
                    "下游还没有订阅行，请先完成启动播种或调用 /api/admin/reset"
                )

            old_sites = list(sub["site_codes"])
            old_cursor = int(sub["cursor_change_id"])
            new_generation = int(sub["generation"]) + 1

            # ---- 阶段 1：源库一致性快照（REPEATABLE READ）----
            try:
                with db_connect(settings.source_dsn) as src:
                    src.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
                    with src.transaction():
                        snapshot = src.execute(SNAPSHOT_SQL, (sites,)).fetchall()
                        max_cursor = int(
                            src.execute(
                                "SELECT COALESCE(MAX(id), 0) AS m FROM source_changes"
                            ).fetchone()["m"]
                        )
                        # 快照视图看不到在途未提交行；再探测是否存在在途写者，
                        # 以决定新订阅水位能否直接取快照最大 id。
                        writers_active = _source_changes_writers_active(src)
            except SourceUnavailable:
                raise
            except Exception as exc:  # noqa: BLE001 - 统一转成“换订中止”
                _record_failed_switch(
                    ds,
                    generation=new_generation,
                    old_sites=old_sites,
                    new_sites=sites,
                    alert_count=0,
                    error=f"source_snapshot {type(exc).__name__}: {exc}",
                )
                raise SourceUnavailable(
                    "读取源库新辖区完整清单失败，换订已中止，"
                    f"旧订阅 {old_sites} 保持不变。原因：{type(exc).__name__}: {exc}"
                ) from exc

            # 快照时刻有在途出箱写事务时，max_cursor 之前可能藏着“已写记录、
            # 未提交”的更小 id（正是快照没看到的那笔变更）。新订阅水位回退到
            # 换订前的安全水位：该变更提交后会被换订后的增量按新辖区重扫，
            # 不会被快照水位永久跨过。无在途写者时取快照最大 id（空缺仅为
            # 回滚空洞，不影响）。
            if writers_active:
                stored_cursor = old_cursor
                cursor_mode = "hold_previous_safe_cursor"
            else:
                stored_cursor = max_cursor
                cursor_mode = "snapshot_max"

            # ---- 阶段 2：下游单事务原子整体替换 ----
            try:
                with ds.transaction():
                    # 2.1 旧清单整体清空（事务内，提交前其他会话仍看到旧数据）
                    ds.execute("DELETE FROM alerts")
                    # 2.2 写入新辖区完整清单（含已撤销状态的告警）
                    for alert in snapshot:
                        ds.execute(
                            REPLICA_INSERT_SQL,
                            (
                                alert["id"],
                                alert["alert_no"],
                                alert["site_code"],
                                alert["title"],
                                alert["severity"],
                                alert["status"],
                                int(alert["version"]),
                                alert["updated_at"],
                            ),
                        )
                    # 2.3 故障注入演练：在提交前主动失败，验证整事务回滚
                    if inject_failure == "downstream_commit":
                        raise RuntimeError(
                            "inject_failure=downstream_commit："
                            "模拟下游换订事务在提交前失败"
                        )
                    # 2.4 切换订阅指针：新站点 + 新代次 + 持久水位
                    #     （无在途写者时=快照最大 id；有则=换订前安全水位，
                    #      保证快照未看到的在途变更提交后仍按新辖区增量同步）
                    ds.execute(
                        """
                        UPDATE subscription
                           SET site_codes = %s,
                               generation = %s,
                               cursor_change_id = %s,
                               status = 'active',
                               switched_at = now(),
                               updated_at = now(),
                               note = %s
                         WHERE id = 1
                        """,
                        (
                            sites,
                            new_generation,
                            stored_cursor,
                            f"换订：{old_sites} -> {sites}",
                        ),
                    )
                    ds.execute(
                        """
                        INSERT INTO switch_history
                            (generation, old_sites, new_sites, snapshot_cursor,
                             alert_count, result, stage)
                        VALUES (%s, %s, %s, %s, %s, 'committed', 'atomic_swap')
                        """,
                        (new_generation, old_sites, sites, max_cursor, len(snapshot)),
                    )
                    ds.execute(
                        """
                        INSERT INTO sync_log (direction, action, detail)
                        VALUES ('switch', 'commit', %s)
                        """,
                        (json.dumps(
                            {
                                "generation": new_generation,
                                "old_sites": old_sites,
                                "new_sites": sites,
                                "snapshot_cursor": max_cursor,
                                "stored_cursor": stored_cursor,
                                "cursor_mode": cursor_mode,
                                "source_writers_active": writers_active,
                                "alert_count": len(snapshot),
                                "injected_failure": inject_failure,
                            },
                            ensure_ascii=False,
                        ),),
                    )
            except Exception as exc:  # noqa: BLE001 - 回滚已由事务上下文完成
                _record_failed_switch(
                    ds,
                    generation=new_generation,
                    old_sites=old_sites,
                    new_sites=sites,
                    alert_count=len(snapshot),
                    error=f"downstream_swap {type(exc).__name__}: {exc}",
                )
                if inject_failure == "downstream_commit":
                    raise SwitchFailed(
                        "换订事务已回滚（故障注入演练），下游仍维持旧订阅 "
                        f"{old_sites} 与旧清单。原始错误：{type(exc).__name__}: {exc}"
                    ) from exc
                raise SwitchFailed(
                    "下游换订失败并已回滚，旧订阅 "
                    f"{old_sites} 与旧清单保持不变。原因：{type(exc).__name__}: {exc}"
                ) from exc

            logger.info(
                "switch committed gen=%s %s -> %s alerts=%s snapshot_cursor=%s "
                "stored_cursor=%s mode=%s writers_active=%s",
                new_generation, old_sites, sites, len(snapshot), max_cursor,
                stored_cursor, cursor_mode, writers_active,
            )
            return {
                "ok": True,
                "generation": new_generation,
                "old_sites": old_sites,
                "new_sites": sites,
                "alert_count": len(snapshot),
                "snapshot_cursor": max_cursor,
                "cursor": stored_cursor,
                "cursor_mode": cursor_mode,
                "source_writers_active": writers_active,
                "injected_failure": inject_failure,
                "alerts": snapshot,
                "message": (
                    f"换订生效：下游已在一个事务内替换为新辖区 {sites} 的 "
                    f"{len(snapshot)} 条告警完整清单（代次 {new_generation}）"
                    + ("；检测到源库在途变更，水位保持换订前安全值，"
                       "在途变更提交后将按新辖区增量补齐"
                       if writers_active else "")
                ),
            }


def reset_demo_and_sync() -> dict[str, Any]:
    """清空两库并重新播种样例，然后立即完成首轮旧辖区同步。"""
    with ops_lock:
        wiped = True
        seed.wipe_all_demo_data()
        seed_info = seed.seed_all()
        sync_result = _sync_once_locked()
        return {"wiped": wiped, "seed": seed_info, "sync": sync_result}


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# ---------------- 后台同步线程 ----------------

_stop_event: threading.Event | None = None
_loop_thread: threading.Thread | None = None


def _sync_loop(stop_event: threading.Event) -> None:
    # 启动后立即跑一轮，之后按间隔轮询
    while not stop_event.is_set():
        try:
            sync_once()
        except Exception:  # noqa: BLE001 - 后台循环绝不能因单轮失败退出
            logger.exception("background sync iteration failed")
        stop_event.wait(max(0.5, settings.sync_interval))


def start_background_sync() -> None:
    global _stop_event, _loop_thread
    if _loop_thread is not None and _loop_thread.is_alive():
        return
    _stop_event = threading.Event()
    _loop_thread = threading.Thread(
        target=_sync_loop,
        args=(_stop_event,),
        name="downstream-sync-loop",
        daemon=True,
    )
    _loop_thread.start()
    logger.info("background sync loop started (interval=%ss)", settings.sync_interval)


def stop_background_sync() -> None:
    if _stop_event is not None:
        _stop_event.set()
