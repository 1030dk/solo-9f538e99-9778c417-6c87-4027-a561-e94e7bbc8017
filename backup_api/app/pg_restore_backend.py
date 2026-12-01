"""换版查询的 PostgreSQL 适配层（psycopg3 async）。

设计要点：
  - 暂存表 `CREATE TABLE ... (LIKE 原表 INCLUDING ALL)`：完整继承原表的列类型、
    NOT NULL、CHECK、PRIMARY KEY、UNIQUE；跨表外键继承后立即 DROP——换版后表名会变，
    外键指向关系无法跨版本成立，等价的参照完整性改由 count_orphan_details 显式校验。
  - 两份 CSV 各自 COPY 进独立暂存表，任何违约都在装载阶段报错，原表完全不受影响。
  - 换版在单事务里只把本作业暂存表 RENAME 成独立正式表 bkp_<job>_*，并翻转
    bkp_restore_catalog 的 ACTIVE 指针、旧版本转 RETIRED；**绝不 RENAME/DROP
    业务原表**。事务提交前查询读到的始终是旧指针；失败 ROLLBACK 后 DROP 暂存表。
  - 换版目录表 bkp_restore_catalog 随事务持久化，API 重启后能恢复版本登记。
"""
from __future__ import annotations

import logging
from typing import Optional

import psycopg
from psycopg import sql

from .restore_backend import (
    RestoreLoadError,
    stage_table_names,
)
from .restore_models import (
    DETAILS_SPEC,
    ORDERS_SPEC,
    ORIGINAL_VERSION,
    RestoreStatus,
    TableSpec,
    VersionRecord,
)

logger = logging.getLogger("backup.pg_restore")

CATALOG_TABLE = "bkp_restore_catalog"


class PgRestoreBackend:
    def __init__(self, dsn: str) -> None:
        self.dsn = dsn

    async def _connect(self) -> psycopg.AsyncConnection:
        return await psycopg.AsyncConnection.connect(
            self.dsn,
            connect_timeout=5,
            tcp_keepalives_idle=10,
            tcp_keepalives_interval=5,
            tcp_keepalives_count=3,
            autocommit=False,
        )

    # ---------------- 结构与目录 ----------------

    async def ensure_schema(self) -> None:
        conn = await self._connect()
        try:
            async with conn.cursor() as cur:
                await cur.execute(
                    sql.SQL(
                        """
                        CREATE TABLE IF NOT EXISTS {catalog} (
                            version_id     TEXT PRIMARY KEY,
                            status         TEXT NOT NULL,
                            orders_table   TEXT NOT NULL,
                            details_table  TEXT NOT NULL,
                            source_zip     TEXT,
                            rows_orders    INTEGER NOT NULL DEFAULT 0,
                            rows_details   INTEGER NOT NULL DEFAULT 0,
                            fail_reason    TEXT,
                            created_at     DOUBLE PRECISION NOT NULL,
                            activated_at   DOUBLE PRECISION,
                            retired_at     DOUBLE PRECISION
                        )
                        """
                    ).format(catalog=sql.Identifier(CATALOG_TABLE))
                )
                # 首次启动：登记合成 ORIGINAL 版本，指向现有业务表
                await cur.execute(
                    sql.SQL("SELECT count(*) FROM {catalog}").format(
                        catalog=sql.Identifier(CATALOG_TABLE)
                    )
                )
                if (await cur.fetchone())[0] == 0:
                    await cur.execute(
                        sql.SQL(
                            """
                            INSERT INTO {catalog}
                                (version_id, status, orders_table, details_table,
                                 rows_orders, rows_details, created_at, activated_at)
                            VALUES (%s, %s, %s, %s,
                                    (SELECT count(*) FROM {orders}),
                                    (SELECT count(*) FROM {details}),
                                    EXTRACT(EPOCH FROM now()), EXTRACT(EPOCH FROM now()))
                            """
                        ).format(
                            catalog=sql.Identifier(CATALOG_TABLE),
                            orders=sql.Identifier(ORDERS_SPEC.physical),
                            details=sql.Identifier(DETAILS_SPEC.physical),
                        ),
                        (
                            ORIGINAL_VERSION,
                            RestoreStatus.ACTIVE.value,
                            ORDERS_SPEC.physical,
                            DETAILS_SPEC.physical,
                        ),
                    )
            await conn.commit()
        except Exception:
            await conn.rollback()
            raise
        finally:
            await conn.close()

    async def load_catalog(self) -> list[VersionRecord]:
        conn = await self._connect()
        try:
            async with conn.cursor() as cur:
                await cur.execute(
                    sql.SQL(
                        """
                        SELECT version_id, status, orders_table, details_table,
                               source_zip, rows_orders, rows_details, fail_reason,
                               created_at, activated_at, retired_at
                        FROM {catalog} ORDER BY created_at
                        """
                    ).format(catalog=sql.Identifier(CATALOG_TABLE))
                )
                rows = await cur.fetchall()
            return [
                VersionRecord(
                    version_id=r[0],
                    status=RestoreStatus(r[1]),
                    orders_table=r[2],
                    details_table=r[3],
                    source_zip=r[4],
                    rows_orders=r[5],
                    rows_details=r[6],
                    fail_reason=r[7],
                    created_at=float(r[8]),
                    activated_at=r[9],
                    retired_at=r[10],
                )
                for r in rows
            ]
        finally:
            await conn.close()

    async def upsert_version(self, version: VersionRecord) -> None:
        conn = await self._connect()
        try:
            async with conn.cursor() as cur:
                await cur.execute(
                    sql.SQL(
                        """
                        INSERT INTO {catalog}
                            (version_id, status, orders_table, details_table, source_zip,
                             rows_orders, rows_details, fail_reason,
                             created_at, activated_at, retired_at)
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                        ON CONFLICT (version_id) DO UPDATE SET
                            status=EXCLUDED.status,
                            orders_table=EXCLUDED.orders_table,
                            details_table=EXCLUDED.details_table,
                            source_zip=EXCLUDED.source_zip,
                            rows_orders=EXCLUDED.rows_orders,
                            rows_details=EXCLUDED.rows_details,
                            fail_reason=EXCLUDED.fail_reason,
                            activated_at=EXCLUDED.activated_at,
                            retired_at=EXCLUDED.retired_at
                        """
                    ).format(catalog=sql.Identifier(CATALOG_TABLE)),
                    (
                        version.version_id, version.status.value,
                        version.orders_table, version.details_table,
                        version.source_zip, version.rows_orders,
                        version.rows_details, version.fail_reason,
                        version.created_at, version.activated_at,
                        version.retired_at,
                    ),
                )
            await conn.commit()
        except Exception:
            await conn.rollback()
            raise
        finally:
            await conn.close()

    # ---------------- 暂存 + 装载 + 校验 ----------------

    async def create_stage_tables(self, version_id: str) -> dict[str, str]:
        names = stage_table_names(version_id)
        conn = await self._connect()
        try:
            async with conn.cursor() as cur:
                for logical, stage in names.items():
                    spec = ORDERS_SPEC if logical == "orders" else DETAILS_SPEC
                    await cur.execute(
                        sql.SQL(
                            "CREATE TABLE {stage} (LIKE {origin} INCLUDING ALL)"
                        ).format(
                            stage=sql.Identifier(stage),
                            origin=sql.Identifier(spec.physical),
                        )
                    )
                # details 暂存表：删掉继承来的跨表外键（换版后引用关系不成立），
                # 等价参照完整性在两表都装载后显式校验
                await cur.execute(
                    """
                    SELECT conname FROM pg_constraint
                    WHERE conrelid = %s::regclass AND contype = 'f'
                    """,
                    (names["details"],),
                )
                for (conname,) in await cur.fetchall():
                    await cur.execute(
                        sql.SQL("ALTER TABLE {stage} DROP CONSTRAINT {con}").format(
                            stage=sql.Identifier(names["details"]),
                            con=sql.Identifier(conname),
                        )
                    )
            await conn.commit()
            return dict(names)
        except psycopg.Error as exc:
            await conn.rollback()
            raise RestoreLoadError(
                f"创建暂存表失败（SQLSTATE {exc.sqlstate}）："
                f"{exc.diag.message_primary or exc}"
            ) from exc
        finally:
            await conn.close()

    async def load_csv(self, spec: TableSpec, stage_table: str, csv_path: str) -> int:
        """单表单事务 COPY；约束违约直接报错，事务回滚后暂存表仍是空表。"""
        conn = await self._connect()
        try:
            async with conn.cursor() as cur:
                cols = sql.SQL(", ").join(sql.Identifier(c) for c in spec.columns)
                copy_sql = sql.SQL(
                    "COPY {table} ({cols}) FROM STDIN (FORMAT CSV, HEADER true)"
                ).format(table=sql.Identifier(stage_table), cols=cols)
                with open(csv_path, "rb") as fp:
                    async with cur.copy(copy_sql) as copy:
                        # 分块流式写入，避免整文件读进内存
                        while True:
                            chunk = fp.read(1024 * 1024)
                            if not chunk:
                                break
                            await copy.write(chunk)
                await cur.execute(
                    sql.SQL("SELECT count(*) FROM {table}").format(
                        table=sql.Identifier(stage_table)
                    )
                )
                rows = (await cur.fetchone())[0]
            await conn.commit()
            return int(rows)
        except psycopg.Error as exc:
            await conn.rollback()
            raise RestoreLoadError(
                f"{spec.csv_member} 装载违反原表约束（SQLSTATE {exc.sqlstate}）："
                f"{exc.diag.message_primary or exc}"
            ) from exc
        except OSError as exc:
            await conn.rollback()
            raise RestoreLoadError(f"{spec.csv_member} 读取失败：{exc}") from exc
        finally:
            await conn.close()

    async def count_orphan_details(
        self, orders_stage: str, details_stage: str
    ) -> int:
        conn = await self._connect()
        try:
            async with conn.cursor() as cur:
                await cur.execute(
                    sql.SQL(
                        """
                        SELECT count(*) FROM {details} d
                        WHERE NOT EXISTS (
                            SELECT 1 FROM {orders} o
                            WHERE o.order_id = d.order_id
                        )
                        """
                    ).format(
                        details=sql.Identifier(details_stage),
                        orders=sql.Identifier(orders_stage),
                    )
                )
                return int((await cur.fetchone())[0])
        finally:
            await conn.close()

    # ---------------- 原子换版 ----------------

    async def swap_to_version(
        self,
        new_version: VersionRecord,
        stage_names: dict[str, str],
        final_names: dict[str, str],
        previous_active: Optional[VersionRecord],
    ) -> None:
        """原子换版：只把本作业的暂存表 RENAME 成独立正式表，并翻转目录表指针。

        关键：**绝不 RENAME/DROP 原业务表**。原表 publish_orders /
        publish_order_details 始终保留，备份导出与业务写入不受影响；
        查询走哪个版本完全由 bkp_restore_catalog 的 ACTIVE 指针决定。
        旧版本表名保持不变（仍是它自己的 bkp_<job>_* 或原表名），仅状态转 RETIRED。
        """
        conn = await self._connect()
        try:
            async with conn.cursor() as cur:
                # 单事务：暂存表转正 + 目录指针翻转，任一失败整体 ROLLBACK
                await cur.execute(
                    sql.SQL("ALTER TABLE {stage} RENAME TO {final}").format(
                        stage=sql.Identifier(stage_names["orders"]),
                        final=sql.Identifier(final_names["orders"]),
                    )
                )
                await cur.execute(
                    sql.SQL("ALTER TABLE {stage} RENAME TO {final}").format(
                        stage=sql.Identifier(stage_names["details"]),
                        final=sql.Identifier(final_names["details"]),
                    )
                )

                now = "EXTRACT(EPOCH FROM now())"
                if previous_active is not None:
                    # 旧版本只改状态，物理表名原样保留（ORIGINAL 指向的就是业务原表）
                    await cur.execute(
                        sql.SQL(
                            """
                            UPDATE {catalog} SET status=%s, retired_at={now}
                            WHERE version_id=%s
                            """
                        ).format(
                            catalog=sql.Identifier(CATALOG_TABLE), now=sql.SQL(now)
                        ),
                        (
                            RestoreStatus.RETIRED.value,
                            previous_active.version_id,
                        ),
                    )
                await cur.execute(
                    sql.SQL(
                        """
                        INSERT INTO {catalog}
                            (version_id, status, orders_table, details_table, source_zip,
                             rows_orders, rows_details, created_at, activated_at)
                        VALUES (%s,%s,%s,%s,%s,%s,%s,{now},{now})
                        ON CONFLICT (version_id) DO UPDATE SET
                            status=EXCLUDED.status,
                            orders_table=EXCLUDED.orders_table,
                            details_table=EXCLUDED.details_table,
                            source_zip=EXCLUDED.source_zip,
                            rows_orders=EXCLUDED.rows_orders,
                            rows_details=EXCLUDED.rows_details,
                            activated_at=EXCLUDED.activated_at,
                            retired_at=NULL,
                            fail_reason=NULL
                        """
                    ).format(catalog=sql.Identifier(CATALOG_TABLE), now=sql.SQL(now)),
                    (
                        new_version.version_id, RestoreStatus.ACTIVE.value,
                        final_names["orders"], final_names["details"],
                        new_version.source_zip,
                        new_version.rows_orders, new_version.rows_details,
                    ),
                )
            await conn.commit()
            new_version.orders_table = final_names["orders"]
            new_version.details_table = final_names["details"]
            new_version.status = RestoreStatus.ACTIVE
            if previous_active is not None:
                previous_active.status = RestoreStatus.RETIRED
                # 旧版本物理表名保持不变，等无凭据引用后由 GC 清理
        except psycopg.Error as exc:
            await conn.rollback()
            raise RestoreLoadError(
                f"原子换版失败已回滚（SQLSTATE {exc.sqlstate}）："
                f"{exc.diag.message_primary or exc}"
            ) from exc
        finally:
            await conn.close()

    async def drop_table(self, table: str) -> None:
        conn = await self._connect()
        try:
            async with conn.cursor() as cur:
                await cur.execute(
                    sql.SQL("DROP TABLE IF EXISTS {table}").format(
                        table=sql.Identifier(table)
                    )
                )
            await conn.commit()
        except psycopg.Error as exc:
            await conn.rollback()
            raise RestoreLoadError(f"清理表 {table} 失败：{exc}") from exc
        finally:
            await conn.close()

    async def drop_version_tables(self, version: VersionRecord) -> None:
        for table in (version.orders_table, version.details_table):
            await self.drop_table(table)

    # ---------------- 查询面 ----------------

    async def fetch_order(self, table: str, order_no: str) -> Optional[dict]:
        conn = await self._connect()
        try:
            async with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
                await cur.execute(
                    sql.SQL(
                        "SELECT * FROM {table} WHERE order_no = %s LIMIT 1"
                    ).format(table=sql.Identifier(table)),
                    (order_no,),
                )
                return await cur.fetchone()
        finally:
            await conn.close()

    async def fetch_details_page(
        self, table: str, order_id: int, after_detail_id: int, limit: int
    ) -> list[dict]:
        conn = await self._connect()
        try:
            async with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
                await cur.execute(
                    sql.SQL(
                        """
                        SELECT * FROM {table}
                        WHERE order_id = %s AND detail_id > %s
                        ORDER BY detail_id ASC
                        LIMIT %s
                        """
                    ).format(table=sql.Identifier(table)),
                    (order_id, after_detail_id, limit),
                )
                return list(await cur.fetchall())
        finally:
            await conn.close()
