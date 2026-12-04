#!/usr/bin/env python3
"""并发交错 / 失败重试可复跑校验脚本（通过 HTTP 驱动网页，并用直连源/下游库
构造“写变更记录先于提交”的确定性交错）。

覆盖任务要求的四类场景
----------------------
阶段 1 提交交错（核心漏同步）：
    直连源库开启事务 T1：先 UPDATE 告警并写入 source_changes（拿到较小 id），
    但暂不提交；随后经网页 API 改派另一告警（T2 拿到更大 id 并立即提交）。
    手动同步一轮后：T2 的改派已到下游，T1 仍在途；此时旧水位协议会把
    cursor 直接跳到 T2 的 id，T1 提交后其较小 id 永远被 ``id > cursor`` 跳过。
    本脚本断言修复后的行为：在途写者存在时水位不越过未决 id；T1 提交后
    下一轮同步必须把这笔晚提交的改派补齐。

阶段 2 换订快照 vs 尚未提交的变更：
    同样构造“低 id 在途 + 高 id 已提交”的交错后执行正式换订
    [RIVERSIDE, WEST]。快照看不到在途变更（该告警仍在旧站点 EAST），
    换订后断言：快照清单不含该告警；在途事务提交后，增量同步必须按
    **新辖区**把它拉入下游（EAST -> WEST）。

阶段 3 回滚编号空缺：
    直连源库插入一行 source_changes 后 ROLLBACK（identity 序列留下编号空缺），
    再经 API 登记新告警；断言同步不被空缺卡住、水位越过空缺继续推进，
    且后续轮次 processed_changes=0（不重复刷历史）。

阶段 4 下游一批写入失败 + 重试：
    在下游 alerts 上临时安装“对所有写入抛错”的触发器制造整批失败；
    断言手动同步返回 500、sync status 标记失败、订阅水位不前进、
    失败批次的变更一条都不落库；删除触发器后重试同步，全部变更补齐。

阶段 5 网页并发改派风暴：
    8 个线程同时经网页“改派”接口改派 8 条不同告警，断言全部 200 且
    收敛到正确站点（两个值班员同时改派不同告警的真实 HTTP 路径）。

用法（Docker Compose 起栈后，在仓库根目录）：
    pip install httpx "psycopg[binary]"
    python3 scripts/concurrency_check.py --reset
    # 只跑某个阶段：
    python3 scripts/concurrency_check.py --reset --only 1,2
    # 裸机双 PG 实验室：
    python3 scripts/concurrency_check.py --reset \
      --base http://127.0.0.1:8000 \
      --source-dsn "postgresql://duty@127.0.0.1:55432/source" \
      --downstream-dsn "postgresql://duty@127.0.0.1:55433/downstream"

退出码 0 表示全部断言通过。
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Callable

import httpx
import psycopg

REPO_ROOT = Path(__file__).resolve().parents[1]

OLD_SITES = ["EAST", "RIVERSIDE"]
NEW_SITES = ["RIVERSIDE", "WEST"]


class Report:
    def __init__(self) -> None:
        self.checks: list[dict[str, Any]] = []
        self.passed = 0
        self.failed = 0

    def check(self, name: str, cond: bool, detail: str = "") -> bool:
        self.checks.append({"name": name, "ok": bool(cond), "detail": detail})
        if cond:
            self.passed += 1
            print(f"  [PASS] {name}" + (f" —— {detail}" if detail else ""))
        else:
            self.failed += 1
            print(f"  [FAIL] {name}" + (f" —— {detail}" if detail else ""))
        return bool(cond)

    def section(self, title: str) -> None:
        print(f"\n{'=' * 72}\n{title}\n{'=' * 72}")

    def summary(self) -> int:
        print(f"\n{'#' * 72}\n并发校验结果：{self.passed} 通过 / {self.failed} 失败")
        if self.failed:
            print("失败项：")
            for c in self.checks:
                if not c["ok"]:
                    print(f"  - {c['name']}: {c['detail']}")
        return 1 if self.failed else 0


def wait_until(
    predicate: Callable[[], Any],
    *,
    timeout: float = 40.0,
    interval: float = 0.5,
    label: str = "condition",
) -> Any:
    deadline = time.monotonic() + timeout
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            result = predicate()
            if result:
                return result
        except Exception as exc:  # noqa: BLE001
            last_err = exc
        time.sleep(interval)
    raise TimeoutError(f"等待条件超时：{label}（最后错误：{last_err}）")


def alert_map(items: list[dict[str, Any]]) -> dict[str, tuple[str, str]]:
    return {a["alert_no"]: (a["site_code"], a["status"]) for a in items}


class Lab:
    """HTTP 客户端 + 两库直连辅助。"""

    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.http = httpx.Client(base_url=args.base, timeout=30.0)
        self.source_dsn = args.source_dsn
        self.downstream_dsn = args.downstream_dsn
        self.rid = time.strftime("%m%d%H%M%S") + uuid.uuid4().hex[:4]

    def close(self) -> None:
        self.http.close()

    # ---- HTTP 辅助 ----
    def get_json(self, path: str, *, attempts: int = 5) -> Any:
        """GET 并解析 JSON；对故障注入后服务端可能关闭复用连接做重试。"""
        last_exc: Exception | None = None
        for attempt in range(attempts):
            try:
                r = self.http.get(path)
                r.raise_for_status()
                return r.json()
            except (httpx.TransportError, httpx.HTTPStatusError) as exc:
                last_exc = exc
                time.sleep(0.4 * (attempt + 1))
        assert last_exc is not None
        raise last_exc

    def downstream_map(self) -> dict[str, tuple[str, str]]:
        return alert_map(self.get_json("/api/downstream/alerts?limit=5000")["items"])

    def source_map(self) -> dict[str, tuple[str, str]]:
        return alert_map(self.get_json("/api/source/alerts?limit=5000")["items"])

    def subscription(self) -> dict[str, Any]:
        return self.get_json("/api/downstream/subscription")["subscription"]

    def sync_status(self) -> dict[str, Any]:
        return self.get_json("/api/sync/status")

    def sync_run(self) -> httpx.Response:
        return self.http.post("/api/sync/run")

    def create_alert(self, no: str, site: str, title: str) -> httpx.Response:
        return self.http.post(
            "/api/source/alerts",
            json={"alert_no": no, "site_code": site, "title": title, "severity": "info"},
        )

    def reassign(self, no: str, site: str) -> httpx.Response:
        return self.http.post(
            f"/api/source/alerts/{no}/reassign", json={"site_code": site}
        )

    # ---- 直连源库辅助 ----
    def source_conn(self) -> psycopg.Connection:
        return psycopg.connect(self.source_dsn, row_factory=psycopg.rows.dict_row)

    def change_id_for(self, alert_no: str, kind: str | None = None) -> int:
        with self.source_conn() as conn:
            sql = "SELECT id FROM source_changes WHERE alert_no = %s"
            params: list[Any] = [alert_no]
            if kind:
                sql += " AND kind = %s"
                params.append(kind)
            sql += " ORDER BY id DESC LIMIT 1"
            row = conn.execute(sql, params).fetchone()
        if row is None:
            raise RuntimeError(f"source_changes 中找不到 {alert_no} 的变更")
        return int(row["id"])

    def max_change_id(self) -> int:
        with self.source_conn() as conn:
            return int(
                conn.execute("SELECT COALESCE(MAX(id), 0) AS m FROM source_changes")
                .fetchone()["m"]
            )


# ---------------- 各阶段 ----------------


def phase1_commit_interleave(lab: Lab, rep: Report) -> None:
    rep.section("阶段 1：提交交错 —— 先写变更记录的事务后提交，晚提交的改派不得丢失")
    a_no = f"ALM-CONC-{lab.rid}-A"
    b_no = f"ALM-CONC-{lab.rid}-B"

    r = lab.create_alert(a_no, "EAST", "并发校验 A（慢提交事务）")
    rep.check(f"登记 {a_no} @EAST", r.status_code == 201, f"HTTP {r.status_code}")
    r = lab.create_alert(b_no, "RIVERSIDE", "并发校验 B（快提交事务）")
    rep.check(f"登记 {b_no} @RIVERSIDE", r.status_code == 201, f"HTTP {r.status_code}")

    try:
        wait_until(
            lambda: (lambda m: m if a_no in m and b_no in m else None)(lab.downstream_map()),
            timeout=30, label="A/B 登记同步到下游",
        )
        rep.check("A/B 登记后均已同步下游", True)
    except Exception as exc:  # noqa: BLE001
        rep.check("A/B 登记后均已同步下游", False, str(exc))
        return

    cursor_before = int(lab.subscription()["cursor_change_id"])

    # T1：先写 alerts + source_changes（拿到较小 id），事务保持打开、暂不提交。
    t1 = lab.source_conn()
    try:
        row = t1.execute(
            """
            UPDATE alerts
               SET site_code = 'RIVERSIDE', version = version + 1, updated_at = now()
             WHERE alert_no = %s
            RETURNING id, version
            """,
            (a_no,),
        ).fetchone()
        change = t1.execute(
            """
            INSERT INTO source_changes (alert_id, alert_no, kind, version)
            VALUES (%s, %s, 'updated', %s)
            RETURNING id
            """,
            (row["id"], a_no, int(row["version"])),
        ).fetchone()
        id_a = int(change["id"])
        rep.check("T1 已写入变更记录（低 id）且事务未提交", True, f"change id={id_a}")

        # T2：经网页 API 改派 B（RIVERSIDE -> EAST），其变更 id 更大且立即提交。
        r = lab.reassign(b_no, "EAST")
        rep.check("T2 经网页改派 B -> EAST 返回 200", r.status_code == 200,
                  f"HTTP {r.status_code} {r.text[:160]}")
        id_b = lab.change_id_for(b_no, "updated")
        rep.check("交错构造成立：T2 变更 id 大于 T1", id_b > id_a,
                  f"id_a={id_a} id_b={id_b}")

        # 立即手动同步一轮（T1 仍在途）。
        r = lab.sync_run()
        rep.check("交错期间手动同步返回 200", r.status_code == 200,
                  f"HTTP {r.status_code} {r.text[:200]}")

        dm = lab.downstream_map()
        rep.check("已提交的 T2 改派（B->EAST）本轮已同步",
                  dm.get(b_no) == ("EAST", "active"), str(dm.get(b_no)))
        rep.check("在途 T1 的效果（A->RIVERSIDE）对下游不可见，A 仍是 EAST",
                  dm.get(a_no) == ("EAST", "active"), str(dm.get(a_no)))

        sub = lab.subscription()
        cursor_mid = int(sub["cursor_change_id"])
        rep.check(
            "在途写者未决时水位不越过 T1 的低 id（修复后的保守水位）",
            cursor_mid < id_a,
            f"cursor={cursor_mid} id_a={id_a}（旧协议会跳到 {id_b} 从而永久漏掉 T1）",
        )

        # T1 现在才提交 —— 这正是“先写记录、后提交”的值班员。
        t1.commit()
        rep.check("T1 延迟提交完成", True)

        final_map = wait_until(
            lambda: (lambda m: m if m.get(a_no) == ("RIVERSIDE", "active")
                     and m.get(b_no) == ("EAST", "active") else None)(lab.downstream_map()),
            timeout=40, label="T1 晚提交后 A/B 最终状态收敛",
        )
        rep.check("【核心】T1 晚提交的改派 A->RIVERSIDE 未被漏同步",
                  final_map.get(a_no) == ("RIVERSIDE", "active"),
                  str(final_map.get(a_no)))
        rep.check("T2 的改派 B->EAST 保持正确（无重复/回退）",
                  final_map.get(b_no) == ("EAST", "active"),
                  str(final_map.get(b_no)))

        sub_final = lab.subscription()
        rep.check("T1 提交后水位已越过两笔变更",
                  int(sub_final["cursor_change_id"]) >= id_b,
                  f"cursor={sub_final['cursor_change_id']} id_b={id_b}")

        sm = lab.source_map()
        rep.check("源库最终状态与下游一致（A=RIVERSIDE, B=EAST）",
                  sm.get(a_no) == ("RIVERSIDE", "active")
                  and sm.get(b_no) == ("EAST", "active"),
                  f"source A={sm.get(a_no)} B={sm.get(b_no)}")
    finally:
        t1.close()


def phase2_switch_inflight(lab: Lab, rep: Report) -> None:
    rep.section("阶段 2：换订快照未看到在途变更，提交后必须按新辖区同步")
    sw1 = f"ALM-CONC-{lab.rid}-SW1"  # EAST ->(在途)-> WEST（新辖区）
    sw2 = f"ALM-CONC-{lab.rid}-SW2"  # RIVERSIDE ->(已提交)-> WEST（构造高 id）

    r = lab.create_alert(sw1, "EAST", "换订竞态 SW1（快照时仍在 EAST）")
    rep.check(f"登记 {sw1} @EAST", r.status_code == 201, f"HTTP {r.status_code}")
    r = lab.create_alert(sw2, "RIVERSIDE", "换订竞态 SW2")
    rep.check(f"登记 {sw2} @RIVERSIDE", r.status_code == 201, f"HTTP {r.status_code}")

    try:
        wait_until(
            lambda: (lambda m: m if sw1 in m and sw2 in m else None)(lab.downstream_map()),
            timeout=30, label="SW1/SW2 基线同步",
        )
        # 强制一轮干净同步，拿到确定的安全水位 cur_before。
        r = lab.sync_run()
        rep.check("换订前干净同步 200", r.status_code == 200, f"HTTP {r.status_code}")
        cur_before = int(lab.subscription()["cursor_change_id"])

        # T1：SW1 EAST->WEST，变更低 id，保持在途。
        ts = lab.source_conn()
        try:
            row = ts.execute(
                """
                UPDATE alerts SET site_code = 'WEST', version = version + 1, updated_at = now()
                 WHERE alert_no = %s RETURNING id, version
                """,
                (sw1,),
            ).fetchone()
            low = ts.execute(
                """
                INSERT INTO source_changes (alert_id, alert_no, kind, version)
                VALUES (%s, %s, 'updated', %s) RETURNING id
                """,
                (row["id"], sw1, int(row["version"])),
            ).fetchone()
            sw_low = int(low["id"])

            # T2：SW2 RIVERSIDE->WEST，高 id 已提交。
            r = lab.reassign(sw2, "WEST")
            rep.check("SW2 经网页改派 ->WEST 返回 200", r.status_code == 200,
                      f"HTTP {r.status_code}")
            sw_high = lab.change_id_for(sw2, "updated")
            rep.check("换订交错构造成立：在途 SW1 变更 id 更低", sw_low < sw_high,
                      f"sw_low={sw_low} sw_high={sw_high} cur_before={cur_before}")

            # 正式换订到新辖区 [RIVERSIDE, WEST]（T1 仍未提交）。
            r = lab.http.post(
                "/api/subscription/switch",
                json={"site_codes": NEW_SITES},
            )
            rep.check("换订请求返回 200", r.status_code == 200,
                      f"HTTP {r.status_code} {r.text[:240]}")
            if r.status_code != 200:
                return

            sub_new = lab.subscription()
            rep.check("订阅已切换为新辖区 RIVERSIDE+WEST",
                      list(sub_new["site_codes"]) == NEW_SITES,
                      f"sites={sub_new['site_codes']}")
            rep.check(
                "快照水位为已提交最大 id，但持久化水位回退到换订前安全水位"
                "（在途低 id 提交后可被增量重扫）",
                int(sub_new["cursor_change_id"]) == cur_before,
                f"stored_cursor={sub_new['cursor_change_id']} "
                f"cur_before={cur_before} snapshot_max={sw_high}",
            )

            dm = lab.downstream_map()
            rep.check("快照包含已提交的 SW2=WEST",
                      dm.get(sw2) == ("WEST", "active"), str(dm.get(sw2)))
            rep.check("快照未看到在途 SW1（仍 EAST），新清单不含 SW1",
                      sw1 not in dm, f"SW1={dm.get(sw1)}")

            # 在途变更现在提交。
            ts.commit()
            rep.check("SW1 的在途改派已提交", True)

            final_map = wait_until(
                lambda: (lambda m: m if m.get(sw1) == ("WEST", "active")
                         and m.get(sw2) == ("WEST", "active") else None)(lab.downstream_map()),
                timeout=40, label="换订后在途变更按新辖区收敛",
            )
            rep.check("【核心】换订时未入快照的 SW1，提交后按新辖区 WEST 同步入库",
                      final_map.get(sw1) == ("WEST", "active"),
                      str(final_map.get(sw1)))
            rep.check("SW2 在新辖区清单中保持 WEST",
                      final_map.get(sw2) == ("WEST", "active"),
                      str(final_map.get(sw2)))

            sub_final = lab.subscription()
            rep.check("换订后增量把水位推进到交错后的最大 id",
                      int(sub_final["cursor_change_id"]) >= sw_high,
                      f"cursor={sub_final['cursor_change_id']} sw_high={sw_high}")
            rep.check("增量同步没有篡改订阅范围（仍为新辖区）",
                      list(sub_final["site_codes"]) == NEW_SITES,
                      f"sites={sub_final['site_codes']}")
        finally:
            ts.close()
    except Exception as exc:  # noqa: BLE001
        rep.check("阶段 2 执行异常", False, f"{type(exc).__name__}: {exc}")


def phase3_rollback_gap(lab: Lab, rep: Report) -> None:
    rep.section("阶段 3：回滚留下的编号空缺不能卡住后续同步")
    gap_no = f"ALM-CONC-{lab.rid}-GAP"
    ok_no = f"ALM-CONC-{lab.rid}-GOK"

    conn = lab.source_conn()
    gap_id: int | None = None
    try:
        row = conn.execute(
            """
            INSERT INTO source_changes (alert_id, alert_no, kind, version)
            VALUES (gen_random_uuid(), %s, 'created', 1)
            RETURNING id
            """,
            (gap_no,),
        ).fetchone()
        gap_id = int(row["id"])
        conn.rollback()  # 插入撤销：identity 序列的这个编号永久空缺
        rep.check(f"已制造回滚编号空缺 id={gap_id}", gap_id is not None)
    finally:
        conn.close()

    r = lab.create_alert(ok_no, "RIVERSIDE", "空缺之后的正常登记")
    rep.check(f"空缺后登记 {ok_no} @RIVERSIDE", r.status_code == 201,
              f"HTTP {r.status_code}")

    r = lab.sync_run()
    rep.check("含编号空缺的一轮同步返回 200", r.status_code == 200,
              f"HTTP {r.status_code} {r.text[:200]}")

    try:
        m = wait_until(
            lambda: lab.downstream_map().get(ok_no),
            timeout=30, label="空缺后新告警同步",
        )
        rep.check("空缺之后的变更正常同步（未被空缺卡住）",
                  m == ("RIVERSIDE", "active"), str(m))
    except Exception as exc:  # noqa: BLE001
        rep.check("空缺之后的变更正常同步", False, str(exc))

    cursor = int(lab.subscription()["cursor_change_id"])
    rep.check("水位已越过回滚空缺继续推进", gap_id is not None and cursor > gap_id,
              f"cursor={cursor} gap_id={gap_id}")

    r = lab.sync_run()
    body = r.json() if r.content else {}
    rep.check("再跑一轮无新变更时 processed_changes=0（不重刷历史）",
              r.status_code == 200 and int(body.get("processed_changes", -1)) == 0,
              f"HTTP {r.status_code} processed={body.get('processed_changes')}")


def phase4_batch_failure_retry(lab: Lab, rep: Report) -> None:
    rep.section("阶段 4：下游一批写入失败，重试不得跳过尚未落库的变更")
    f1 = f"ALM-CONC-{lab.rid}-F1"
    f2 = f"ALM-CONC-{lab.rid}-F2"
    f3 = f"ALM-CONC-{lab.rid}-F3"
    f4 = f"ALM-CONC-{lab.rid}-F4"
    f5 = f"ALM-CONC-{lab.rid}-F5"

    for no in (f1, f2, f3):
        r = lab.create_alert(no, "RIVERSIDE", f"批失败重试 {no}")
        rep.check(f"登记 {no}", r.status_code == 201, f"HTTP {r.status_code}")
    try:
        wait_until(
            lambda: (lambda m: m if all(n in m for n in (f1, f2, f3)) else None)(
                lab.downstream_map()),
            timeout=30, label="F1-F3 基线",
        )
    except Exception as exc:  # noqa: BLE001
        rep.check("F1-F3 基线同步", False, str(exc))
        return

    cursor_before = int(lab.subscription()["cursor_change_id"])

    dconn = psycopg.connect(lab.downstream_dsn, autocommit=True)
    try:
        dconn.execute("DROP TRIGGER IF EXISTS trg_conc_inject_batch_fail ON alerts")
        dconn.execute(
            """
            CREATE OR REPLACE FUNCTION conc_conc_inject_batch_fail()
            RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION 'injected downstream batch failure (concurrency_check)';
            END $$
            """
        )
        dconn.execute(
            """
            CREATE TRIGGER trg_conc_inject_batch_fail
                BEFORE INSERT OR UPDATE ON alerts
                FOR EACH ROW EXECUTE FUNCTION conc_conc_inject_batch_fail()
            """
        )
        rep.check("已在下游 alerts 安装“整批写入必失败”触发器", True)

        # 触发器在位时再写两条：它们的变更会攒进失败批次。
        for no in (f4, f5):
            r = lab.create_alert(no, "RIVERSIDE", f"失败批次中的 {no}")
            rep.check(f"故障期间登记 {no}（源库成功）", r.status_code == 201,
                      f"HTTP {r.status_code}")

        r = lab.sync_run()
        rep.check("故障批次手动同步返回 500", r.status_code == 500,
                  f"HTTP {r.status_code}（期望 500）{r.text[:160]}")

        st = lab.sync_status()
        rep.check("同步状态标记 ok=false 且记录错误",
                  st.get("ok") is False and bool(st.get("error")),
                  f"ok={st.get('ok')} error={st.get('error')}")

        cursor_failed = int(lab.subscription()["cursor_change_id"])
        rep.check("失败批次回滚后订阅水位不前进",
                  cursor_failed == cursor_before,
                  f"cursor_before={cursor_before} cursor_after_fail={cursor_failed}")

        dm = lab.downstream_map()
        rep.check("失败批次的 F4/F5 均未落库（整事务回滚）",
                  f4 not in dm and f5 not in dm,
                  f"F4={dm.get(f4)} F5={dm.get(f5)}")
    finally:
        # 无论断言如何都拆除故障触发器，恢复下游写入。
        try:
            dconn.execute("DROP TRIGGER IF EXISTS trg_conc_inject_batch_fail ON alerts")
            dconn.execute("DROP FUNCTION IF EXISTS conc_conc_inject_batch_fail()")
            rep.check("故障触发器与函数已拆除", True)
        except Exception as exc:  # noqa: BLE001
            rep.check("拆除故障触发器", False, str(exc))
        dconn.close()

    # 重试：同一批变更必须全部补上。
    r = lab.sync_run()
    rep.check("拆除故障后重试同步返回 200", r.status_code == 200,
              f"HTTP {r.status_code} {r.text[:200]}")
    try:
        final_map = wait_until(
            lambda: (lambda m: m if all(m.get(n) == ("RIVERSIDE", "active")
                                        for n in (f1, f2, f3, f4, f5)) else None)(
                lab.downstream_map()),
            timeout=40, label="失败重试后 F1-F5 全部落库",
        )
        rep.check("【核心】重试后失败批次中尚未落库的 F4/F5 全部补齐，F1-F3 无丢失",
                  all(final_map.get(n) == ("RIVERSIDE", "active")
                      for n in (f1, f2, f3, f4, f5)),
                  json.dumps({n: final_map.get(n) for n in (f1, f2, f3, f4, f5)},
                             ensure_ascii=False))
    except Exception as exc:  # noqa: BLE001
        rep.check("失败重试补齐", False, str(exc))

    st = lab.sync_status()
    rep.check("重试后最近同步状态恢复 ok=true", st.get("ok") is True,
              f"ok={st.get('ok')} error={st.get('error')}")


def phase5_http_storm(lab: Lab, rep: Report) -> None:
    rep.section("阶段 5：8 个线程并发改派 8 条不同告警（网页真实路径）")
    nums = [f"H{i}" for i in range(8)]
    nos = [f"ALM-CONC-{lab.rid}-{n}" for n in nums]
    for no in nos:
        r = lab.create_alert(no, "RIVERSIDE", f"并发风暴 {no}")
        if r.status_code != 201:
            rep.check(f"登记 {no}", False, f"HTTP {r.status_code} {r.text[:120]}")
            return
    rep.check("8 条风暴告警全部登记", True)

    try:
        wait_until(
            lambda: (lambda m: m if all(n in m for n in nos) else None)(lab.downstream_map()),
            timeout=40, label="风暴告警基线同步",
        )
    except Exception as exc:  # noqa: BLE001
        rep.check("风暴告警基线同步", False, str(exc))
        return

    def one_reassign(no: str) -> tuple[str, int, str]:
        r = lab.reassign(no, "WEST")
        return no, r.status_code, r.text[:120]

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(one_reassign, nos))
    bad = [(no, code) for no, code, _ in results if code != 200]
    rep.check("8 个并发改派请求全部 HTTP 200", not bad,
              f"非 200：{bad}" if bad else "8/8 200")

    try:
        final_map = wait_until(
            lambda: (lambda m: m if all(m.get(n) == ("WEST", "active") for n in nos)
                     else None)(lab.downstream_map()),
            timeout=50, label="并发改派全部收敛到 WEST",
        )
        missing = {n: final_map.get(n) for n in nos if final_map.get(n) != ("WEST", "active")}
        rep.check("【核心】并发改派的 8 笔不同告警全部按 WEST 收敛，无一漏同步",
                  not missing, f"未收敛：{json.dumps(missing, ensure_ascii=False)}")
    except Exception as exc:  # noqa: BLE001
        rep.check("并发改派收敛", False, str(exc))

    sm = lab.source_map()
    src_bad = {n: sm.get(n) for n in nos if sm.get(n) != ("WEST", "active")}
    rep.check("源库侧 8 笔改派也全部为 WEST", not src_bad,
              json.dumps(src_bad, ensure_ascii=False))


def main() -> int:
    parser = argparse.ArgumentParser(description="并发交错与失败重试可复跑校验")
    parser.add_argument("--base", default="http://127.0.0.1:8000", help="网页地址")
    parser.add_argument(
        "--source-dsn",
        default="postgresql://duty:duty@127.0.0.1:15432/source?connect_timeout=5",
        help="源库直连 DSN（Compose 发布端口 15432）",
    )
    parser.add_argument(
        "--downstream-dsn",
        default="postgresql://duty:duty@127.0.0.1:15433/downstream?connect_timeout=5",
        help="下游库直连 DSN（Compose 发布端口 15433）",
    )
    parser.add_argument("--reset", action="store_true", default=True,
                        help="开始前调用 /api/admin/reset（默认开启）")
    parser.add_argument("--no-reset", dest="reset", action="store_false",
                        help="不重置，在当前栈数据上直接跑")
    parser.add_argument("--only", default="", help="只跑指定阶段，逗号分隔，如 1,2")
    parser.add_argument("--json-out", default=None, help="结构化结果输出路径")
    args = parser.parse_args()

    rep = Report()
    lab = Lab(args)
    try:
        rep.section("阶段 0：等待网页与两库就绪")
        try:
            health = wait_until(
                lambda: lab.http.get("/api/health").json(),
                timeout=60, label="GET /api/health",
            )
            rep.check("网页 /api/health 可访问", True, f"status={health.get('status')}")
            rep.check("两库均连通",
                      bool(health.get("source_db", {}).get("ok"))
                      and bool(health.get("downstream_db", {}).get("ok")),
                      f"source={health.get('source_db', {}).get('ok')} "
                      f"downstream={health.get('downstream_db', {}).get('ok')}")
        except Exception as exc:  # noqa: BLE001
            rep.check("网页/健康检查", False, str(exc))
            return rep.summary()

        if args.reset:
            r = lab.http.post("/api/admin/reset")
            rep.check("调用 /api/admin/reset 重置两库样例", r.status_code == 200,
                      f"HTTP {r.status_code} {r.text[:200]}")
            if r.status_code != 200:
                return rep.summary()
            time.sleep(2.0)
            try:
                wait_until(
                    lambda: len(lab.downstream_map()) >= 7,
                    timeout=30, label="重置后基线同步",
                )
                rep.check("重置后旧辖区基线 7 条种子已同步", True,
                          f"count={len(lab.downstream_map())}")
            except Exception as exc:  # noqa: BLE001
                rep.check("重置后基线同步", False, str(exc))

        phases = [
            ("1", phase1_commit_interleave),
            ("2", phase2_switch_inflight),
            ("3", phase3_rollback_gap),
            ("4", phase4_batch_failure_retry),
            ("5", phase5_http_storm),
        ]
        wanted = {p.strip() for p in args.only.split(",") if p.strip()}
        for pid, fn in phases:
            if wanted and pid not in wanted:
                print(f"\n[跳过] 阶段 {pid}（--only 过滤）")
                continue
            try:
                fn(lab, rep)
            except Exception as exc:  # noqa: BLE001 - 阶段级兜底，保证后续阶段仍执行
                rep.check(f"阶段 {pid} 未捕获异常", False,
                          f"{type(exc).__name__}: {exc}")
    finally:
        lab.close()

    rc = rep.summary()
    if args.json_out:
        Path(args.json_out).write_text(
            json.dumps({"rid": lab.rid, "passed": rep.passed, "failed": rep.failed,
                        "checks": rep.checks}, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        print(f"\n结构化结果已写入 {args.json_out}")
    return rc


if __name__ == "__main__":
    sys.exit(main())
