# 并发漏同步修复报告（提交交错 / 换订在途 / 批失败重试）

- 日期：2026-12-04
- 任务：修复“两个值班员同时改派不同告警，先写变更记录的事务后提交时，
  下游同步过另一笔后永久收不到这笔改派”一类漏同步，并满足：
  增量按当前订阅反映源库已提交状态；回滚编号空缺不卡同步；
  换订快照未看到的在途变更提交后按**新辖区**同步；
  下游批次失败重试不跳过未落库变更；保留两库数据卷、不补修复前漏项、
  不每轮全量重刷；Docker Compose 启动并附可复跑并发操作。
- 结论：**修复后并发校验 58/58 通过（连续两次 `--reset` 复跑均全绿）**；
  原有端到端试跑 `scripts/trial_run.py --reset --outage-drill`
  **58/58 通过**（含真实停/启源库演练）。修复前同一并发脚本在基线代码上
  确定性复现了两笔核心漏同步（见第 3 节证据）。

---

## 1. 缺陷根因

原同步协议把下游 `subscription.cursor_change_id` 当作严格单调的出箱 id
水位：每轮 `SELECT ... FROM source_changes WHERE id > cursor ORDER BY id`，
应用完一批后把水位直接置为 `changes[-1].id`（批内最大 id），水位更新与
下游应用在同一事务内（这一点本身正确，批失败会整体回滚）。

问题在于 `source_changes.id` 是 `GENERATED ALWAYS AS IDENTITY` 序列值，
**在 INSERT 语句执行时分配**，而事务提交顺序不保证与 id 分配顺序一致：

```
T1（值班员 A 的改派）                 T2（值班员 B 的改派）
BEGIN
UPDATE alerts ... A
INSERT source_changes → id=12         BEGIN
（事务挂起，未提交）                   UPDATE alerts ... B
                                     INSERT source_changes → id=13
                                     COMMIT（id=13 已可见）
                 同步一轮：WHERE id > 11 只看到 id=13（id=12 未提交不可见）
                 应用 B，cursor → 13，下游事务提交
T1 COMMIT（id=12 现在才可见）
                 后续每轮 WHERE id > 13 —— id=12 永远被跳过 → A 的改派永久丢失
```

换订路径有同一个坑：换订在源库 `REPEATABLE READ` 快照里取
`max(id)` 作为新订阅水位。若快照时刻存在上述交错（低 id 在途、高 id 已
提交），快照既看不到在途变更的告警状态（符合快照语义），又把新订阅水位
设成高 id；在途低 id 提交后被 `id > cursor` 永久跨过——而且此时订阅已经
是**新辖区**，这笔本应按新辖区同步的变更也丢了。

回滚会让 identity 序列留下编号空洞（插入回滚不回退序列）。原协议对空洞
本身不敏感（`id > cursor` 照常取更高 id），但任何“要求 id 连续才推进”
的 naive 修法都会被空洞卡死，必须显式区分“永久空洞”与“在途低 id”。

## 2. 修复内容

### 2.1 `app/sync.py`：在途写者探测 + 安全水位（核心修复）

新增源库探测 `_source_changes_writers_active(src)`：查询 `pg_locks` 中
是否存在**其他后端**持有 `source_changes` 表的 `RowExclusiveLock`
（`granted` 且 `pid <> pg_backend_pid()`）。该表级锁在 INSERT 语句开始
时获取、持有到事务提交/回滚；因此只要探测到它，就可能存在“已分配较小
id、尚未提交”的出箱行。

增量同步每批的新水位规则：

- **探测到在途写者**：本批照常幂等应用（upsert 当前状态 / 越界删除），
  但持久水位 `new_cursor = durable_cursor`（本批之前的安全水位，不越过
  可能藏着低 id 的区间），写 `sync_log.mode='hold_safe_cursor'`，本轮
  结束；下一轮从同一水位重扫（应用全部幂等，重复无害）。在途事务提交后，
  低 id 与高 id 会在同一批被读出并补齐；若在途事务回滚，则该 id 成为
  永久空洞，下一轮探测无写者即正常越过。
- **无在途写者**：所有编号空缺都只能是回滚留下的序列空洞，水位推进到
  本批最大 id（`mode='advance'`），空洞不卡同步。

水位 UPDATE 与批次应用仍在**同一个下游事务**：批次内任意写入失败
（含新增的 `inject_failure="downstream_batch"` 演练钩子）整批回滚，
水位不动，重试从旧水位重新消费整批，不跳过任何未落库变更。

该协议不依赖固定回看窗口，对任意时长的在途事务都成立；每轮仍是
`id > cursor LIMIT batch_size` 的有界增量读取，空闲轮 `processed_changes=0`，
没有全表重刷。

### 2.2 `app/sync.py`：换订水位同样按在途情况收敛

`switch_subscription` 的源库 RR 快照事务内增加同一探测：

- 无在途写者：新订阅 `cursor_change_id = max_cursor`（与原行为一致，
  58 项试跑断言不变）；
- 有在途写者：新订阅持久水位回退为**换订前订阅行的安全水位**
  （响应与审计日志记录 `snapshot_cursor=max_cursor`、`cursor=stored_cursor`、
  `cursor_mode="hold_previous_safe_cursor"`、`source_writers_active=true`）。
  快照的整体替换清单仍只含快照时刻已提交状态；快照没看到的那笔在途变更
  提交后，换订后的增量以**新站点集合**为范围重扫 `(old_cursor, …]`，
  按新辖区拉入/删除。换订的单事务原子替换与失败回滚语义完全不变。

### 2.3 `app/source_store.py`：应用写路径咨询锁串行化（纵深防御）

登记 / 改派 / 撤销三个写事务都在第一条语句执行
`SELECT pg_advisory_xact_lock(812345678901234567)`（事务级咨询锁，
提交/回滚自动释放）。经网页/API 的并发改派因此在源库层面排队，
`source_changes.id` 分配顺序与提交顺序一致，从源头收窄交错窗口。
同步侧安全水位协议不依赖该锁——并发脚本用**直连源库的裸事务**
（不获取咨询锁）确定性复现交错，验证的正是同步层的独立正确性。

### 2.4 `app/main.py`：立即同步支持故障注入参数

`POST /api/sync/run?inject_failure=downstream_batch`（可选；网页
“立即同步”按钮不带参数，行为不变）。非法值返回 400。

### 2.5 `scripts/concurrency_check.py`：可复跑并发操作集（新增，58 项断言）

只依赖 `httpx` + `psycopg`，默认打 `http://127.0.0.1:8000`，直连
Compose 发布端口 `15432/15433`（裸机实验室可用 `--source-dsn/
--downstream-dsn` 覆盖），默认先 `POST /api/admin/reset` 保证可重复：

1. **提交交错**：直连源库开 T1，先改 A 并写入出箱（取到小 id=12）挂起；
   经网页 API 改 B（大 id=13 提交）；手动同步后断言 B 已到、A 仍旧、
   且水位 `cursor=11 < id_a=12`（旧协议此处跳到 13）；提交 T1 后断言
   A 的晚提交改派收敛到下游、水位越过 13。
2. **换订 vs 在途**：同构交错后执行 `[RIVERSIDE, WEST]` 换订；断言响应
   `cursor_mode=hold_previous_safe_cursor`、持久水位=换订前 15 而非
   快照最大 17、快照清单不含在途 SW1；提交 SW1 的 WEST 改派后断言它按
   **新辖区**出现在下游。
3. **回滚空洞**：插入出箱行后 ROLLBACK 制造 id=18 空洞，再登记新告警；
   断言同步成功、水位 19 越过空洞、再跑一轮 `processed_changes=0`。
4. **批失败重试**：在下游 `alerts` 临时安装“所有写入都 RAISE”的触发器；
   故障期间登记 F4/F5，手动同步断言 500、`/api/sync/status` ok=false、
   水位停在 22、F4/F5 均未落库；删触发器后重试 200，F1–F5 全部正确。
5. **网页并发风暴**：8 线程同时经网页改派 8 条不同告警，全部 200 且
   全部按目标站点收敛。

运行：

```bash
pip install httpx "psycopg[binary]"
docker compose up -d --build        # 或已有栈在运行
python3 scripts/concurrency_check.py --reset
# 单阶段：python3 scripts/concurrency_check.py --reset --only 1,2
```

## 3. 实测结果（本沙箱真实执行）

本工作沙箱**没有 Docker 运行时**（无 docker 二进制/守护进程、无
`/var/run/docker.sock`、容器内 CapEff=0 且禁止 user namespace，
无法运行 dockerd/rootless Docker）。为不把“只改代码不跑通”当交付，
按与 Compose 镜像同大版本的方式在 `/tmp/duty-lab` 解包
**PostgreSQL 15.18** 二进制，初始化两个独立实例
（`127.0.0.1:55432/source`、`127.0.0.1:55433/downstream`，trust 仅
实验室），用仓库 `requirements.txt` 锁定版本在 venv 中启动同一命令
`uvicorn app.main:app --host 127.0.0.1 --port 8000`，DSN 指向两实例；
`docker-compose.yml`/`Dockerfile` 本次**未改动**，已通过 PyYAML 解析与
结构核对（3 服务、两命名卷、端口 `8000/15432/15433`、web 健康依赖、
并发脚本默认 DSN 与发布端口一致）。

### 3.1 修复前基线复现（同一份并发脚本打未修改代码）

`docs/evidence/concurrency-baseline-before-fix.txt`：42 通过 / 5 失败，
两笔核心漏同步被确定性复现：

```
阶段1: [FAIL] 在途写者未决时水位不越过 T1 的低 id
       cursor=13 id_a=12（旧协议跳到 T2 的 id_b=13）
       [FAIL] 阶段 1 超时：T1 晚提交后 A/B 最终状态收敛
              —— A 的 id=12 提交后被 id>13 永久跳过
阶段2: [FAIL] 换订持久水位回退 ... stored_cursor=17 cur_before=15 snapshot_max=17
       [FAIL] 阶段 2 超时：换订后在途 SW1 按新辖区收敛
              —— SW1(id=16) 提交后被新订阅水位 17 跨过
阶段3 回滚空洞：全部 PASS（旧协议对空洞本就不敏感）
阶段4 原子批回滚：500 与水位不前进已观测到（脚本客户端在裸 500 后的
       keep-alive 复用上遇到一次 Connection reset，已在修复版脚本中加重试）
阶段5 HTTP 并发风暴：8/8 收敛（本地毫秒级窗口下咨询锁前的旧代码也未
       稳定触发交错；确定性交错由阶段 1/2 的直连裸事务保证）
```

### 3.2 修复后并发套件

`docs/evidence/concurrency-run-output.txt`（结构化：
`concurrency-result.json`）：**58 通过 / 0 失败，退出码 0**；
随后第二次 `--reset` 复跑同样 **58/58**
（`/tmp/duty-lab/concurrency-fixed-run2.*`，已归档为证据）。
关键实测片段：

```
阶段1 交错手动同步: HTTP 200 processed_changes=1 upserted=1
       cursor=11 conservative_rounds=1 scope=['EAST','RIVERSIDE']
       [PASS] cursor=11 id_a=12（水位未越过在途低 id）
       [PASS] T1 提交后 A->RIVERSIDE 未被漏同步
       [PASS] T1 提交后水位 cursor=13 >= id_b=13
阶段2 换订响应: generation=2 alert_count=8 snapshot_cursor=17
       cursor=15 cursor_mode=hold_previous_safe_cursor
       source_writers_active=true
       [PASS] 快照清单不含在途 SW1；SW1 提交后按新辖区 WEST 入库
       [PASS] 换订后 cursor=17，订阅仍为 ['RIVERSIDE','WEST']
阶段3: gap_id=18 回滚 -> 新告警同步 cursor=19 越过空洞；
       再跑 processed_changes=0
阶段4: 触发器故障 -> POST /api/sync/run 500；
       sync status ok=false error=RaiseException: injected downstream batch failure
       cursor_before=22 cursor_after_fail=22；F4/F5 均未落库；
       删触发器后重试 200 processed_changes=2 cursor=24，F1-F5 全对；
       状态恢复 ok=true
阶段5: 8/8 并发改派 HTTP 200，8 笔全部收敛 WEST
```

另手动验证 `POST /api/sync/run?inject_failure=downstream_batch`
返回 500，失败轮回滚；随后后台/普通重试把告警补齐。

### 3.3 原 58 项端到端试跑无回归（含真实停源库）

`docs/evidence/trial-run-output.txt` / `trial-result.json` 为修复后
重跑结果（run_id=`015802`）：

```
python3 scripts/trial_run.py --reset --outage-drill \
  --stop-cmd "pg_ctl -D /tmp/duty-lab/data-source stop -m fast" \
  --start-cmd "pg_ctl -D /tmp/duty-lab/data-source start -w -l <log>"
结果：58 通过 / 0 失败（退出码 0）
```

覆盖：基线 7 条、准备期改派/撤销收敛 6 条、换订故障注入回滚 500 且
代次/清单不变、真实停源库期间换订 502 与同步 502 但下游查询 200 且
6 条完整、恢复后同步 200、正式重叠换订 8 条逐键正确、换订后增量
9 条最终清单。

### 3.4 数据卷与增量性核对

- 修复代码**未做任何表结构变更**（无新列/新表/迁移），编排与卷定义
  未改；修复后的 web 进程曾直接重启并读取基线运行遗留的两库数据卷
  （订阅为新辖区、`cursor=40`），正常工作，证明旧卷可直接沿用。
- 所有同步仍是出箱 id 有界批读（`batch_size=500`）；空闲轮与阶段 3
  复跑均为 `processed_changes=0`；保守重放只重复当前 ≤500 条批
  （幂等），换订在途回退只重放换订前安全水位之后的增量；没有全量
  重刷，也没有对修复前已漏掉的历史项做补查（按任务要求）。

## 4. Docker Compose 交付环境复跑（签收步骤）

在有 Docker / Compose v2 的环境（即评分/交付环境）仓库根目录：

```bash
docker compose up -d --build
docker compose ps                      # 三服务 healthy
curl -s http://localhost:8000/api/health

pip install httpx "psycopg[binary]"
python3 scripts/concurrency_check.py --reset          # 新增 58 项并发校验
python3 scripts/trial_run.py --reset --outage-drill   # 原 58 项回归
# 不带 --outage-drill 则跳过真实停库，仅做换订注入回滚
```

并发脚本默认连接宿主机发布端口 `15432`（源）/`15433`（下游），
与 `docker-compose.yml` 的端口映射一致；网页“立即同步”按钮与
下游查询页面/API 未改动契约，可照常手工演练。数据卷
`source-pgdata` / `downstream-pgdata` 保留；只有显式
`docker compose down -v` 或调用 `/api/admin/reset` 才会清空/重播样例。

## 5. 未完成项 / 限制（如实说明）

1. **本沙箱未能实际执行 `docker compose up`**：环境无容器运行时且无
   特权/用户命名空间。运行时验证用的是同主版本真实 PostgreSQL 15.18
   双实例 + 锁定版本 Python 依赖 + 与容器内相同的 uvicorn 启动命令，
   SQL/事务/锁行为与 `postgres:15` 一致；Compose 文件仅做了 YAML/
   Compose 配置静态校验。请在 Docker 环境按第 4 节做最终签收。
2. 并发脚本的确定性交错依赖**直连源库的挂起事务**（这是复现
   “id 分配顺序≠提交顺序”的唯一可靠方式，HTTP 接口每个请求自成事务，
   无法人为保持写后未提交窗口）；因此宿主机需安装 `psycopg`。
   纯网页/API 的真实并发路径由阶段 5 的 8 线程风暴与
   `source_store` 咨询锁共同覆盖。
3. `pg_locks` 探测要求应用角色可读 `pg_locks`（Compose 的
   `POSTGRES_USER=duty` 是超级用户，满足；若未来改用受限角色需授予
   相应系统视图权限）。
4. 同步互斥仍是单进程 `RLock`、Compose 单 web worker；多副本部署需把
   互斥下沉为下游咨询锁（沿用 README 第 9 节已知边界）。
5. 按任务要求未补查/补同步修复前在旧协议下已永久漏掉的历史变更；
   新协议只保证修复上线后的交错不再漏。若某个现存卷里确有历史漏项，
   可在维护窗口用一次 `/api/admin/reset`（会清空重播样例）或人工
   核对，不在本次修复范围内。
