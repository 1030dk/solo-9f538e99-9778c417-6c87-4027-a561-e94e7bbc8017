"""换版查询的存储协议与内存假后端（纯标准库，离线自测用）。

协议由 PgRestoreBackend（psycopg3）实现；FakeRestoreBackend 在没有 PostgreSQL 的
环境下复刻同样的语义：暂存表约束、CSV 装载校验、包内外键校验、原子换版、
按版本物理表名查询、退役版本物理表清理，以及换版目录表的持久化。
"""
from __future__ import annotations

import csv
import decimal
import time
from typing import Optional, Protocol

from .restore_models import (
    DETAILS_SPEC,
    ORDERS_SPEC,
    ORIGINAL_VERSION,
    RestoreStatus,
    TableSpec,
    VersionRecord,
)


class RestorePackageError(Exception):
    """ZIP 包本身不合法（成员缺失/越权路径等）。"""


class RestoreLoadError(Exception):
    """CSV 装载或约束校验失败；message 即要报给值班员的明确原因。"""


def stage_table_names(version_id: str) -> dict[str, str]:
    tag = _tag(version_id)
    return {
        "orders": f"bkp_{tag}_orders_stg",
        "details": f"bkp_{tag}_details_stg",
    }


def final_table_names(version_id: str) -> dict[str, str]:
    tag = _tag(version_id)
    return {
        "orders": f"bkp_{tag}_orders",
        "details": f"bkp_{tag}_details",
    }


def _tag(version_id: str) -> str:
    keep = "".join(ch for ch in version_id if ch.isalnum() or ch == "_")[:16]
    return keep or "x"


class RestoreBackend(Protocol):
    """PG 适配层实现契约。所有方法失败时抛 RestoreLoadError/RestorePackageError。"""

    async def ensure_schema(self) -> None: ...

    async def load_catalog(self) -> list[VersionRecord]: ...

    async def create_stage_tables(self, version_id: str) -> dict[str, str]: ...

    async def load_csv(self, spec: TableSpec, stage_table: str, csv_path: str) -> int: ...

    async def count_orphan_details(
        self, orders_stage: str, details_stage: str
    ) -> int: ...

    async def swap_to_version(
        self,
        new_version: VersionRecord,
        stage_names: dict[str, str],
        final_names: dict[str, str],
        previous_active: Optional[VersionRecord],
    ) -> None: ...

    async def drop_table(self, table: str) -> None: ...

    async def drop_version_tables(self, version: VersionRecord) -> None: ...

    async def fetch_order(self, table: str, order_no: str) -> Optional[dict]: ...

    async def fetch_details_page(
        self, table: str, order_id: int, after_detail_id: int, limit: int
    ) -> list[dict]: ...


# ---------------- 离线共享的 CSV 校验（PG 侧约束由数据库本身兜底） ----------------

def parse_and_validate_csv(spec: TableSpec, csv_path: str) -> list[dict]:
    """按表规格解析 CSV 并执行与原表等价的行级校验，返回类型转换后的行。

    覆盖：表头列序、列数、NOT NULL、CHECK、主键重复、UNIQUE 重复、类型转换。
    参照完整性（跨表 FK）由 count_orphan_details 单独校验。
    """
    try:
        fp = open(csv_path, newline="", encoding="utf-8")
    except OSError as exc:
        raise RestoreLoadError(f"{spec.csv_member} 无法读取：{exc}") from exc

    rows: list[dict] = []
    with fp:
        try:
            reader = csv.reader(fp)
            header = next(reader, None)
        except (UnicodeDecodeError, csv.Error) as exc:
            raise RestoreLoadError(f"{spec.csv_member} 不是合法 CSV：{exc}") from exc

        if header is None:
            raise RestoreLoadError(f"{spec.csv_member} 内容为空，缺少表头")
        if tuple(header) != spec.columns:
            raise RestoreLoadError(
                f"{spec.csv_member} 表头 {header} 与原表列 {list(spec.columns)} 不一致"
            )

        seen_pk: set = set()
        seen_unique: dict[tuple, set] = {cols: set() for cols in spec.unique}
        line_no = 1
        try:
            for raw in reader:
                line_no += 1
                if len(raw) != len(spec.columns):
                    raise RestoreLoadError(
                        f"{spec.csv_member} 第 {line_no} 行列数 {len(raw)}，"
                        f"应为 {len(spec.columns)}"
                    )
                row = dict(zip(spec.columns, raw))
                for col in spec.not_null:
                    if row[col] is None or row[col] == "":
                        raise RestoreLoadError(
                            f"{spec.csv_member} 第 {line_no} 行非空列 {col} 为空"
                        )
                try:
                    typed = _convert_row(spec, row)
                except RestoreLoadError as exc:
                    raise RestoreLoadError(
                        f"{spec.csv_member} 第 {line_no} 行：{exc}"
                    ) from exc
                if typed[spec.pk] in seen_pk:
                    raise RestoreLoadError(
                        f"{spec.csv_member} 第 {line_no} 行主键 {spec.pk}="
                        f"{typed[spec.pk]} 重复，违反原表 PRIMARY KEY"
                    )
                seen_pk.add(typed[spec.pk])
                for cols in spec.unique:
                    key = tuple(typed[c] for c in cols)
                    bucket = seen_unique.setdefault(cols, set())
                    if key in bucket:
                        raise RestoreLoadError(
                            f"{spec.csv_member} 第 {line_no} 行唯一列 "
                            f"{'/'.join(cols)}={key} 重复，违反原表 UNIQUE 约束"
                        )
                    bucket.add(key)
                rows.append(typed)
        except csv.Error as exc:
            raise RestoreLoadError(
                f"{spec.csv_member} 第 {line_no} 行 CSV 解析失败：{exc}"
            ) from exc
    return rows


def _convert_row(spec: TableSpec, row: dict) -> dict:
    typed = dict(row)
    for col in spec.columns:
        value = row[col]
        if value == "":
            continue
        try:
            if col in ("order_id", "detail_id", "quantity"):
                typed[col] = int(value)
            elif col == "unit_price":
                typed[col] = decimal.Decimal(value)
        except (ValueError, decimal.InvalidOperation) as exc:
            raise RestoreLoadError(f"列 {col} 值 {value!r} 类型转换失败：{exc}") from exc
    if "quantity" in typed and isinstance(typed["quantity"], int):
        # 对应原表 CHECK (quantity > 0)
        if typed["quantity"] <= 0:
            raise RestoreLoadError(
                f"quantity={typed['quantity']} 违反 CHECK (quantity > 0)"
            )
    return typed


# ---------------- 内存假后端 ----------------

class FakeRestoreBackend:
    """复刻 PgRestoreBackend 的可观察行为，供离线测试。

    tables: 物理表名 -> {"spec": logical, "rows": [dict,...]}
    catalog: version_id -> VersionRecord（模拟持久化换版目录表）
    """

    def __init__(
        self,
        original_orders: Optional[list[dict]] = None,
        original_details: Optional[list[dict]] = None,
    ) -> None:
        self.tables: dict[str, dict] = {}
        self.catalog: dict[str, VersionRecord] = {}
        self.swap_fail_next = False
        self.dropped_tables: list[str] = []
        if original_orders is not None:
            self.tables[ORDERS_SPEC.physical] = {
                "spec": "orders", "rows": [dict(r) for r in original_orders],
            }
        if original_details is not None:
            self.tables[DETAILS_SPEC.physical] = {
                "spec": "details", "rows": [dict(r) for r in original_details],
            }

    async def ensure_schema(self) -> None:
        if ORIGINAL_VERSION not in self.catalog:
            self.catalog[ORIGINAL_VERSION] = VersionRecord(
                version_id=ORIGINAL_VERSION,
                status=RestoreStatus.ACTIVE,
                orders_table=ORDERS_SPEC.physical,
                details_table=DETAILS_SPEC.physical,
                rows_orders=len(self.tables.get(ORDERS_SPEC.physical, {}).get("rows", [])),
                rows_details=len(self.tables.get(DETAILS_SPEC.physical, {}).get("rows", [])),
                activated_at=time.time(),
            )

    async def load_catalog(self) -> list[VersionRecord]:
        return list(self.catalog.values())

    async def upsert_version(self, version: VersionRecord) -> None:
        self.catalog[version.version_id] = version

    async def create_stage_tables(self, version_id: str) -> dict[str, str]:
        names = stage_table_names(version_id)
        for logical, table in names.items():
            if table in self.tables:
                raise RestoreLoadError(f"暂存表 {table} 已存在，疑似并发换版冲突")
            self.tables[table] = {"spec": logical, "rows": []}
        return dict(names)

    async def load_csv(self, spec: TableSpec, stage_table: str, csv_path: str) -> int:
        if stage_table not in self.tables:
            raise RestoreLoadError(f"暂存表 {stage_table} 不存在")
        rows = parse_and_validate_csv(spec, csv_path)
        self.tables[stage_table]["rows"] = rows
        return len(rows)

    async def count_orphan_details(
        self, orders_stage: str, details_stage: str
    ) -> int:
        order_ids = {r["order_id"] for r in self.tables[orders_stage]["rows"]}
        orphans = [
            r for r in self.tables[details_stage]["rows"]
            if r["order_id"] not in order_ids
        ]
        return len(orphans)

    async def swap_to_version(
        self,
        new_version: VersionRecord,
        stage_names: dict[str, str],
        final_names: dict[str, str],
        previous_active: Optional[VersionRecord],
    ) -> None:
        # 模拟单事务原子换版：任何前置条件不满足都不改任何已提交状态
        for logical, stage in stage_names.items():
            if stage not in self.tables:
                raise RestoreLoadError(f"暂存表 {stage} 缺失，无法换版")
        for table in final_names.values():
            if table in self.tables:
                raise RestoreLoadError(f"目标表名 {table} 已存在，换版中止")
        if self.swap_fail_next:
            self.swap_fail_next = False
            raise RestoreLoadError("模拟换版事务失败（注入故障）")

        snapshot = {name: dict(payload) for name, payload in self.tables.items()}
        try:
            # 只把本作业暂存表转正；旧版本表（含 ORIGINAL 业务原表）一律不动，
            # 查询走哪个版本由 catalog 的 ACTIVE 指针决定
            for logical in ("orders", "details"):
                stage = stage_names[logical]
                final = final_names[logical]
                self.tables[final] = self.tables.pop(stage)
                if logical == "orders":
                    new_version.orders_table = final
                else:
                    new_version.details_table = final
            if previous_active is not None:
                # 旧版本仅状态转 RETIRED，物理表名保持不变（等无凭据引用后 GC）
                previous_active.status = RestoreStatus.RETIRED
                previous_active.retired_at = time.time()
            new_version.status = RestoreStatus.ACTIVE
            new_version.activated_at = time.time()
            self.catalog[new_version.version_id] = new_version
            if previous_active is not None:
                self.catalog[previous_active.version_id] = previous_active
        except Exception:
            # 原子性：回滚到换版前快照
            self.tables.clear()
            self.tables.update(snapshot)
            raise

    async def drop_table(self, table: str) -> None:
        self.tables.pop(table, None)
        self.dropped_tables.append(table)

    async def drop_version_tables(self, version: VersionRecord) -> None:
        for table in (version.orders_table, version.details_table):
            await self.drop_table(table)

    async def fetch_order(self, table: str, order_no: str) -> Optional[dict]:
        for row in self.tables.get(table, {}).get("rows", []):
            if row["order_no"] == order_no:
                return dict(row)
        return None

    async def fetch_details_page(
        self, table: str, order_id: int, after_detail_id: int, limit: int
    ) -> list[dict]:
        rows = [
            dict(r) for r in self.tables.get(table, {}).get("rows", [])
            if r["order_id"] == order_id and r["detail_id"] > after_detail_id
        ]
        rows.sort(key=lambda r: r["detail_id"])
        return rows[:limit]
