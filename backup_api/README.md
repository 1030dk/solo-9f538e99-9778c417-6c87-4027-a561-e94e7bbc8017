# 发布单 PostgreSQL 备份 / 换版查询 API

两段式服务：

1. **备份**：一次备份从 **同一个 PostgreSQL 快照**并行导出
   `publish_orders`（发布单）与 `publish_order_details`（关联明细）两份 CSV；
   单表断线后 **30 秒补读窗口**内可单独重试失败表，已导好的表不重读；
   两份 CSV 齐备才开放 ZIP 下载。全程业务写入照常，快照保证数据一致性。
2. **换版查询**：从 `/docs` 选一个 **已完成（SUCCEEDED）** 的备份作业，
   把 ZIP 中两份 CSV 导入 **独立的 PostgreSQL 查询表**；两表都导入并通过
   **与原表等价的约束校验**后，单事务原子换版。装载期间查询照常走原版，
   失败报明确原因并保留原版；按发布单号查单头与明细（明细按 ID 分页），
   响应返回所用备份的作业号；续页凭据自首页起 **2 分钟**有效，换版后仍从
   原备份续读，过期须重新查；退役且无有效凭据引用的查询数据自动清理。

## 一、架构与关键设计

### 备份链路

```
POST /backups
     │
     ▼
┌──────────────────────────────────────────────────────────────┐
│ holder 连接：BEGIN REPEATABLE READ; SELECT pg_export_snapshot()│
│ 事务整单生命周期内保持打开 → 快照 id 不被回收                   │
└──────────────────────────────┬───────────────────────────────┘
                               │ 同一 snapshot_id
            ┌──────────────────┴──────────────────┐
            ▼                                      ▼
  导出连接 A（orders）                     导出连接 B（details）
 BEGIN REPEATABLE READ                   BEGIN REPEATABLE READ
 SET TRANSACTION SNAPSHOT '<id>'         SET TRANSACTION SNAPSHOT '<id>'
 COPY ... TO STDOUT (CSV, HEADER)        COPY ... TO STDOUT (CSV, HEADER)
 → orders.csv.partial → orders.csv       → details.csv.partial → details.csv
            │                                      │
            └──────────────┬───────────────────────┘
                           ▼
              两表都 DONE → 释放快照 → 打包 ZIP → 开放下载
```

### 换版查询链路

```
POST /restore/jobs/{已完成作业号}
     │
     ▼
ZIP 安全解包（独立空目录，只放行 orders.csv/details.csv，拒路径穿越/符号链接）
     │
     ▼
建独立暂存表：CREATE TABLE bkp_<job>_xxx_stg (LIKE 原表 INCLUDING ALL)
   ├─ 继承列类型/NOT NULL/CHECK/PRIMARY KEY/UNIQUE（与原表等价约束）
   └─ DROP 继承来的跨表外键（换版后引用关系不成立）→ 改为显式 NOT EXISTS 校验
     │
     ├─ COPY orders.csv  → orders 暂存表（违约即报错回滚）
     ├─ COPY details.csv → details 暂存表（违约即报错回滚）
     └─ 包内参照完整性：details.order_id 必须能在本包 orders 中找到
     │  任一环节失败 → DROP 暂存表、记 FAILED+原因、原版原封不动
     ▼
单事务原子换版（只动本作业的表，绝不 RENAME/DROP 业务原表）：
   暂存表 RENAME → bkp_<job>_orders/details 独立正式表；
   目录表 bkp_restore_catalog 同事务翻转 ACTIVE 指针、旧版本转 RETIRED。
   原业务表 publish_* 名称与数据始终不变，备份导出/业务写入继续可用。
     │
     ▼
GET /query/orders/{order_no} → 单头 + 明细首页（keyset 分页，带备份作业号）
POST /query/next-page        → 续页凭据钉死版本，换版后仍读原备份
     │
     ▼
巡检/手动 GC：退役的备份版本（ORIGINAL 除外）在无有效凭据引用后 DROP 物理表
```

### 需求点如何落地

| 需求 | 实现 |
| --- | --- |
| 从 `/docs` 选已完成备份作业装载 | `POST /restore/jobs/{job_id}`，仅接受 `SUCCEEDED` 且 ZIP 就绪的作业 |
| 两份 CSV 导入**独立** PG 查询表 | 每作业一组 `bkp_<job>_orders/details` 暂存表，与业务表物理隔离 |
| 通过**原表约束**校验后才用这份备份 | `LIKE ... INCLUDING ALL` 继承 PK/UNIQUE/NOT NULL/CHECK，COPY 违约直接失败；跨表外键用 `NOT EXISTS` 显式校验包内自洽 |
| 装载期间照常查原版，失败报原因、保留原版 | 换版只翻转目录表 ACTIVE 指针、不碰业务原表；任何失败回滚并 DROP 暂存，错误信息随 422 返回 |
| 原业务表不受换版影响 | 原表 `publish_orders/publish_order_details` 永不改名/删除，后续备份导出与业务写入照常；ORIGINAL 版本即使退役也不参与 GC |
| 按单号查单头+明细、明细按 ID 分页、返回作业号 | 首页 `/query/orders/{order_no}`、续页 `/query/next-page`；`detail_id > last_id ORDER BY detail_id LIMIT` keyset 分页，响应含 `backup_job_id` |
| 续页凭据自首页起 2 分钟有效 | 首页签发时固定 `expires_at = now + 120s`，翻页只推进 `last_detail_id` 不续期；过期返回 410 |
| 换版后仍从原备份续读 | 凭据记录 `version_id`，续页按该版本的（退役）物理表查询，不跟随活跃版本 |
| 过期后须重新查 | 过期凭据删除并返回 410，重新调首页拿新凭据 |
| 清理已换下且无有效凭据引用的查询数据 | 巡检协程 + `POST /restore/gc`：`RETIRED` 版本无存活凭据引用即 DROP 两表，状态转 `DROPPED` |
| 试装坏包验证 | `POST /demo/bad-package` 内置 6 类坏包：缺成员/表头不符/主键重复/CHECK 违约/外键孤儿/非 ZIP |
| 备份两条连接同一快照并行导出 | holder 事务取快照；两表各开独立连接 `SET TRANSACTION SNAPSHOT` 复用，协程并行 |
| 业务写入照常 | 快照事务只读、不持写锁；REPEATABLE READ 快照对新写入不可见 |
| 已导好的表不重读、30 秒补读窗口 | `TableState.DONE` 幂等；`failed_at` 记 monotonic，巡检+重试双重校验窗口 |
| 快照失效/窗口到期整单失败 | `kill-snapshot` 真实 `pg_terminate_backend`；到期巡检自动 FAILED 并释放快照 |

### 断线模拟的真实度

`simulate-disconnect` 不是打标记假装失败，而是在 `COPY` 流式读取的批次间隙
**直接关闭导出连接的 socket**（不发终止消息），等价于网络断开；
`.partial` 残文件由管理器清理，补读重新走完整 COPY 但复用原快照。
`kill-snapshot` 则真实执行 `SELECT pg_terminate_backend(<holder pid>)`。

### 目录结构

```
backup_api/
├── app/
│   ├── config.py              # 环境变量配置（含 CURSOR_TTL_SECONDS）
│   ├── models.py              # 备份作业/表状态机（纯标准库）
│   ├── manager.py             # 备份核心：快照生命周期、补读窗口、ZIP 门禁
│   ├── pg_backend.py          # 备份 PG 适配（快照事务 + COPY 导出）
│   ├── restore_models.py      # 换版版本/凭据/表规格模型（纯标准库）
│   ├── restore_backend.py     # 换版存储协议 + 内存假后端 + CSV 行级校验
│   ├── restore_package.py     # ZIP 安全解包 + 坏包构造
│   ├── restore_manager.py     # 换版状态机、keyset 分页、TTL 凭据、退役 GC
│   ├── pg_restore_backend.py  # 换版 PG 适配（暂存/COPY/原子 RENAME/目录表）
│   └── main.py                # FastAPI 路由（备份 + 换版查询）
├── sql/                       # 样例库结构 + 20 万行种子数据
├── tests/
│   ├── fake_backend.py        # 备份内存假后端
│   ├── test_core.py           # 备份核心 9 项离线自测
│   ├── test_restore_core.py   # 换版查询 12 项离线自测
│   ├── test_integration_pg.py # 真实 PG 集成测试（备份 + 换版）
│   └── smoke.sh               # /docs 等价 curl 端到端冒烟（含坏包/换版续页）
├── docker-compose.yml
├── Dockerfile
└── requirements.txt
```

## 二、启动

```bash
cd backup_api
docker compose up --build -d
# 数据库首次启动自动建表并灌入 2000 发布单 + 20 万明细
```

- API 文档（Swagger UI，可直接发起全部操作）：<http://localhost:8000/docs>
- 健康检查：`GET /health`

## 三、/docs 操作流程

### 流程 A：正常备份 + 业务并发写入

1. `POST /backups`，body 留空或 `{}` → 返回 `job_id`
2. 备份进行中调用 `POST /demo/business-write` 多次（模拟业务照常写入）
3. `GET /jobs/{job_id}` 轮询到 `SUCCEEDED`，观察两表 `rows_exported` 不含新写入
4. `GET /jobs/{job_id}/download` 下载 ZIP（内含 orders.csv、details.csv）

### 流程 B：断线 → 30 秒窗口内补读

1. `POST /backups`，body：`{"fail_tables": ["details"]}`
2. `GET /jobs/{job_id}` 看到 orders=DONE、details=FAILED，带补读倒计时
3. 此时下载返回 **409**（只有一份 CSV）
4. 30 秒内 `POST /jobs/{job_id}/retry`，body：`{"table": "details"}`
5. 轮询到 `SUCCEEDED` 后下载 ZIP；orders 的 attempts 始终为 1

### 流程 C：换版查询（本次新增）

1. 先用流程 A 得到一个 `SUCCEEDED` 作业 `J1` 并下载过 ZIP
2. `POST /restore/jobs/J1` → 两表 COPY + 约束校验 + 原子换版，返回 ACTIVE 版本
3. `GET /query/orders/{order_no}?page_size=50` 查首页：返回单头、明细首页、
   `backup_job_id=J1`、`next_cursor`、`cursor_expires_at`
4. `POST /query/next-page`，body 带 `cursor` 翻页；明细严格按 `detail_id` 递增
5. 再做一个备份 `J2` 并 `POST /restore/jobs/J2` 换版；**用第 3 步的旧 cursor 续页，
   返回的仍是 J1**（换版后从原备份续读）
6. 等 2 分钟（或调 `POST /demo/expire-cursors` 立即作废）后旧 cursor 返回 **410**，
   须重新查首页
7. `POST /restore/gc` 或等巡检：J1 退役表在无有效凭据引用后被 DROP，
   `GET /restore/versions` 可看全部版本与状态

### 流程 D：试装坏包（验证失败不影响原版）

`POST /demo/bad-package`，`kind` 取 `missing_csv` / `bad_header` / `pk_dup` /
`check_violation` / `fk_orphan` / `not_zip`：

- 每次返回 `rejected=true` + 明确 `reason`，且 `active_version_unchanged=true`
- `GET /restore/versions` 中对应记录为 `FAILED` 并带失败原因，活跃版本不变

### 流程 E：快照失效 / 窗口到期

- `POST /jobs/{job_id}/kill-snapshot` → 整单 `FAILED`，retry 返回 **409**
- 断线后等 30 秒不补读 → 巡检自动 `FAILED`，retry 返回 **410 Gone**

## 四、接口一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/backups` | 发起备份，可选 `fail_tables` 首跑断线 |
| GET | `/jobs` | 全部作业 |
| GET | `/jobs/{id}` | 作业与各表状态（含补读倒计时） |
| GET | `/tables` | 表清单与作业汇总 |
| POST | `/jobs/{id}/retry` | 窗口内补读指定表 |
| POST | `/jobs/{id}/simulate-disconnect` | 模拟某表读表断线 |
| POST | `/jobs/{id}/kill-snapshot` | 模拟快照 holder 失效 |
| GET | `/jobs/{id}/download` | 下载 ZIP（两份 CSV 齐备才 200） |
| POST | `/demo/business-write` | 模拟业务持续写入 |
| POST | `/restore/jobs/{job_id}` | 用已完成作业的 ZIP 装载并原子换版 |
| GET | `/restore/versions` | 版本登记、活跃版本、存活续页凭据 |
| POST | `/restore/gc` | 立即清理退役且无凭据引用的查询数据 |
| GET | `/query/orders/{order_no}` | 按发布单号查单头+明细首页（按 ID 分页） |
| POST | `/query/next-page` | 续页（2 分钟内、钉死原备份版本） |
| POST | `/demo/expire-cursors` | 演示：立即作废旧续页凭据 |
| POST | `/demo/bad-package` | 试装六类坏包，验证拒绝且原版不动 |
| GET | `/health` | 健康检查 |

## 五、测试

### 离线核心自测（Python 3.11，无需 Docker/PG/第三方库）

```bash
python3 -m unittest tests.test_core tests.test_restore_core -v
```

- `test_core` 9 项：同快照并行 + ZIP 门禁、断线补读不重读、窗口到期、
  快照失效、快照隔离、重试幂等、动态断线等
- `test_restore_core` 12 项：成功换版返回作业号、装载期读原版、六类坏包拒绝、
  重复装载冲突、keyset 分页、换版后旧凭据续读旧版本、TTL 过期重查、
  末页凭据注销、退役 GC 的凭据引用保护、换版事务失败原子回滚、
  失败后同作业重试成功、**原业务表换版/GC 后始终不改名不删除**

### 真实 PostgreSQL 集成测试

```bash
docker compose --profile test run --rm api-test
```

或服务启动后：

```bash
docker compose exec api sh tests/smoke.sh
```

## 六、实测与待补说明（如实记录）

**已在当前环境实测通过（离线，纯标准库）：**

- 备份 9 项 + 换版 12 项核心自测全部通过（共 21 项，含 `python -I` 隔离模式）
- ZIP 安全解包实测：路径穿越成员、未授权成员被拒，六类坏包均可构造并被拒
- 用复刻 `COPY CSV HEADER` 形态的真实 CSV 验证端到端：换版、keyset 分页、作业号正确
- 重启恢复实测：新 manager 从持久化目录重建版本登记，内存凭据按预期清空
- 全部模块 `py_compile` 通过；路由/manager/PG 适配方法用 AST 静态核对一致；
  SQL 模板占位符静态核对通过

**当前环境限制（无 docker、无 PostgreSQL 服务端、无 pip、无外网），
以下只能在有 Docker 的验收环境补测，代码与脚本已就绪：**

- 真实 PG 的 `LIKE ... INCLUDING ALL` 暂存约束、`COPY FROM STDIN` 违约报错、
  单事务 `RENAME` 原子换版、`bkp_restore_catalog` 持久化（`test_integration_pg.py`）
- psycopg3 真实连接下的 FastAPI 全链路 HTTP 状态码（`tests/smoke.sh`）
- 容器镜像构建与 compose 编排（compose 已加 `CURSOR_TTL_SECONDS` 等新变量）

**已知取舍 / 后续可增强：**

- 续页凭据保存在 API 进程内存（monotonic 时钟防时钟回拨），API 重启后旧凭据失效、
  需重新查首页；版本登记在 PG 目录表中持久化，重启不丢
- 暂存表不建跨表外键而用显式 `NOT EXISTS` 校验：因为换版后表名变化，跨版本外键
  指向无法保持；行级 PK/UNIQUE/NOT NULL/CHECK 仍由数据库约束强制
- 作业与版本状态分属内存（备份作业）与 PG 目录表（查询版本）；生产化可把备份作业
  元数据也落库
- 换版通过目录表指针翻转 + 暂存表转正实现，**不重命名业务原表**；每个备份版本保留
  一份独立 `bkp_<job>_*` 表，代价是存储多份副本（退役且无凭据引用后自动 DROP）
