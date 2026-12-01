"""备份换版查询的数据模型与表结构规格（纯标准库，可离线测试）。

版本（VersionRecord）：一份成功装载的备份对应一个查询版本，version_id 即备份作业号；
系统首次启动时登记一个合成版本 ORIGINAL，代表未换版前的原版业务表。

续页凭据（CursorRecord）：首页查询时签发，绑定发布单与备份版本，
自首页起 2 分钟有效；换版后凭据仍指向旧版本的查询表，过期必须重新查首页。
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional

# 原版（未导入任何备份前）的合成版本号
ORIGINAL_VERSION = "ORIGINAL"

# 备份 ZIP 内两份 CSV 的固定成员名（与导出侧逻辑表名一致）
ORDERS_CSV = "orders.csv"
DETAILS_CSV = "details.csv"
ZIP_MEMBERS = (ORDERS_CSV, DETAILS_CSV)


class RestoreStatus(str, Enum):
    LOADING = "LOADING"      # 正在建暂存表 / COPY 装载
    ACTIVE = "ACTIVE"        # 当前查询版本
    RETIRED = "RETIRED"      # 已被换下，等待无凭据引用后清理
    FAILED = "FAILED"        # 装载失败（暂存表已回滚清理，原版不动）
    DROPPED = "DROPPED"      # 退役版本物理表已清理，仅保留目录记录


@dataclass(frozen=True)
class TableSpec:
    """一张查询表的结构规格，PG 适配层与内存假后端共用。"""

    logical: str                       # orders / details
    physical: str                      # 原版物理表名
    csv_member: str                    # ZIP 内 CSV 成员名
    columns: tuple[str, ...]           # CSV 列顺序，也是 COPY 列顺序
    pk: str
    unique: tuple[tuple[str, ...], ...] = ()
    not_null: tuple[str, ...] = ()
    check_sql: tuple[str, ...] = ()    # 原样可执行的 CHECK 表达式（PG 方言）
    # (本表列, 引用逻辑表, 引用列)：换版包内自洽性校验，对暂存 orders 表检查
    fk: Optional[tuple[str, str, str]] = None


TABLE_SPECS: dict[str, TableSpec] = {
    "orders": TableSpec(
        logical="orders",
        physical="publish_orders",
        csv_member=ORDERS_CSV,
        columns=("order_id", "order_no", "channel", "status", "created_at"),
        pk="order_id",
        unique=(("order_no",),),
        not_null=("order_id", "order_no", "channel", "status", "created_at"),
    ),
    "details": TableSpec(
        logical="details",
        physical="publish_order_details",
        csv_member=DETAILS_CSV,
        columns=(
            "detail_id", "order_id", "sku", "quantity", "unit_price", "created_at",
        ),
        pk="detail_id",
        not_null=(
            "detail_id", "order_id", "sku", "quantity", "unit_price", "created_at",
        ),
        check_sql=("quantity > 0",),
        fk=("order_id", "orders", "order_id"),
    ),
}

ORDERS_SPEC = TABLE_SPECS["orders"]
DETAILS_SPEC = TABLE_SPECS["details"]


@dataclass
class VersionRecord:
    """一个查询版本的登记信息。"""

    version_id: str                          # 备份作业号；ORIGINAL 表示原版
    status: RestoreStatus
    orders_table: str                        # 该版本单头表的物理表名
    details_table: str                       # 该版本明细表的物理表名
    source_zip: Optional[str] = None
    rows_orders: int = 0
    rows_details: int = 0
    fail_reason: Optional[str] = None
    created_at: float = field(default_factory=time.time)
    activated_at: Optional[float] = None
    retired_at: Optional[float] = None

    @property
    def is_backup(self) -> bool:
        return self.version_id != ORIGINAL_VERSION

    def to_dict(self) -> dict:
        return {
            "version_id": self.version_id,
            "backup_job_id": self.version_id if self.is_backup else None,
            "status": self.status.value,
            "orders_table": self.orders_table,
            "details_table": self.details_table,
            "source_zip": self.source_zip,
            "rows_orders": self.rows_orders,
            "rows_details": self.rows_details,
            "fail_reason": self.fail_reason,
            "created_at": self.created_at,
            "activated_at": self.activated_at,
            "retired_at": self.retired_at,
        }


@dataclass
class CursorRecord:
    """续页凭据：首页签发，固定过期时刻，翻页只推进 last_detail_id。"""

    token: str
    version_id: str
    order_no: str
    order_id: int
    last_detail_id: int
    expires_at: float                # monotonic 时钟，驱动有效性判断
    expires_at_wall: float           # 墙钟，仅用于响应展示
    created_at: float = field(default_factory=time.time)

    def alive(self, now_mono: float) -> bool:
        return now_mono < self.expires_at


@dataclass
class PageResult:
    """按发布单号查询的一页结果。"""

    order: Optional[dict]
    details: list[dict]
    version_id: str
    page_size: int
    has_more: bool
    cursor: Optional[CursorRecord] = None

    def to_dict(self) -> dict:
        return {
            "order": self.order,
            "details": self.details,
            "backup_job_id": self.version_id if self.version_id != ORIGINAL_VERSION else None,
            "source": (
                f"BACKUP:{self.version_id}"
                if self.version_id != ORIGINAL_VERSION
                else ORIGINAL_VERSION
            ),
            "page": {
                "page_size": self.page_size,
                "has_more": self.has_more,
                "next_cursor": self.cursor.token if (self.has_more and self.cursor) else None,
                "cursor_expires_at": (
                    self.cursor.expires_at_wall if self.cursor else None
                ),
            },
        }
