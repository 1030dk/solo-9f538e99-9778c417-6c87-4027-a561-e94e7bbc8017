"""换版查询管理器（核心业务逻辑，仅依赖标准库）。

装载规则：
  - 从已 SUCCEEDED 备份作业的 ZIP 取两份 CSV，各自导入独立暂存表；
  - 两表都装载并通过"原表等价约束"校验（PK/UNIQUE/NOT NULL/CHECK + 包内外键）后，
    单事务原子换版；此前所有查询继续读原版，失败时清暂存、报原因、原版不动。

查询规则：
  - 按发布单号查单头 + 明细，明细按 detail_id 升序 keyset 分页；
  - 首页签发续页凭据，自首页起 ttl_seconds 有效；凭据钉死备份版本，
    换版后仍从原备份续读；凭据过期必须重新查首页。

清理规则：
  - 被换下的版本物理表保留到没有任何有效凭据引用为止，随后由巡检协程 DROP。
"""
from __future__ import annotations

import asyncio
import logging
import os
import time
import uuid
from typing import Optional

from .restore_backend import (
    RestoreBackend,
    RestoreLoadError,
    RestorePackageError,
    final_table_names,
    stage_table_names,
)
from .restore_models import (
    ORIGINAL_VERSION,
    TABLE_SPECS,
    CursorRecord,
    PageResult,
    RestoreStatus,
    TableSpec,
    VersionRecord,
)
from .restore_package import (
    cleanup_extract_dir,
    safe_extract_backup_zip,
)

logger = logging.getLogger("backup.restore")


class CursorExpiredError(Exception):
    """续页凭据已过 2 分钟有效期。"""


class CursorInvalidError(Exception):
    """续页凭据无法识别（重启丢失/版本已清理/伪造）。"""


class RestoreConflictError(Exception):
    """已有换版正在进行，或同一作业重复装载。"""


class RestoreManager:
    def __init__(
        self,
        backend: RestoreBackend,
        backup_dir: str,
        ttl_seconds: float = 120.0,
        sweep_interval: float = 5.0,
        clock=time.monotonic,
        wall_clock=time.time,
    ) -> None:
        self.backend = backend
        self.backup_dir = backup_dir
        self.ttl = ttl_seconds
        self.sweep_interval = sweep_interval
        self._clock = clock
        self._wall = wall_clock
        self.restore_root = os.path.join(backup_dir, "restores")
        os.makedirs(self.restore_root, exist_ok=True)

        self._versions: dict[str, VersionRecord] = {}
        self._cursors: dict[str, CursorRecord] = {}
        self._restore_lock = asyncio.Lock()
        self._sweeper: Optional[asyncio.Task] = None

    # ---------------- 生命周期 ----------------

    async def start(self) -> None:
        await self.backend.ensure_schema()
        for version in await self.backend.load_catalog():
            self._versions[version.version_id] = version
        logger.info(
            "restore manager started, active=%s versions=%d",
            self.active_version_id(), len(self._versions),
        )
        if self._sweeper is None:
            self._sweeper = asyncio.create_task(self._sweep_loop())

    async def stop(self) -> None:
        if self._sweeper is not None:
            self._sweeper.cancel()
            self._sweeper = None

    # ---------------- 查询面 ----------------

    def active_version(self) -> VersionRecord:
        for version in self._versions.values():
            if version.status is RestoreStatus.ACTIVE:
                break
        else:  # pragma: no cover - ensure_schema 保证 ORIGINAL 存在
            raise RuntimeError("没有 ACTIVE 查询版本")
        return version

    def active_version_id(self) -> str:
        return self.active_version().version_id

    def list_versions(self) -> list[VersionRecord]:
        return sorted(self._versions.values(), key=lambda v: v.created_at)

    def get_version(self, version_id: str) -> VersionRecord:
        if version_id not in self._versions:
            raise KeyError(version_id)
        return self._versions[version_id]

    def list_cursors(self) -> list[CursorRecord]:
        now = self._clock()
        return [c for c in self._cursors.values() if c.alive(now)]

    def expire_all_cursors(self) -> int:
        """演示/测试用：立刻作废旧凭据（TTL 场景验证），返回作废数量。"""
        n = len(self._cursors)
        self._cursors.clear()
        return n

    # ---------------- 换版装载 ----------------

    async def restore_from_job(
        self, backup_job, zip_path: str
    ) -> VersionRecord:
        """backup_job 为 models.BackupJob；zip_path 为该作业就绪的 ZIP。"""
        version_id = backup_job.job_id
        async with self._restore_lock:
            existing = self._versions.get(version_id)
            if existing is not None and existing.status in (
                RestoreStatus.ACTIVE, RestoreStatus.LOADING,
            ):
                raise RestoreConflictError(
                    f"备份作业 {version_id} 已装载（状态 {existing.status.value}），"
                    "同一作业不能重复换版"
                )
            if not getattr(backup_job, "zip_path", None):
                raise RestorePackageError(
                    f"作业 {version_id} 的两份 CSV 未齐备，ZIP 不可用，拒绝装载"
                )
            if not os.path.isfile(zip_path):
                raise RestorePackageError(f"ZIP 文件丢失：{zip_path}")

            record = VersionRecord(
                version_id=version_id,
                status=RestoreStatus.LOADING,
                orders_table="",
                details_table="",
                source_zip=zip_path,
            )
            self._versions[version_id] = record
            upsert = getattr(self.backend, "upsert_version", None)

            try:
                await self._load_and_swap(record, zip_path)
            except (RestorePackageError, RestoreLoadError) as exc:
                record.status = RestoreStatus.FAILED
                record.fail_reason = str(exc)
                if upsert is not None:
                    await upsert(record)
                logger.error("restore %s FAILED: %s", version_id, exc)
                raise
            logger.info(
                "restore %s ACTIVE（orders=%d 行 details=%d 行）",
                version_id, record.rows_orders, record.rows_details,
            )
            return record

    async def _load_and_swap(
        self, record: VersionRecord, zip_path: str
    ) -> None:
        version_id = record.version_id
        stage_names = stage_table_names(version_id)
        final_names = final_table_names(version_id)
        extracted: dict[str, str] = {}

        try:
            # 不可信 ZIP：解到独立空目录，只放行两份约定 CSV
            extracted = safe_extract_backup_zip(zip_path, self.restore_root)

            await self.backend.create_stage_tables(version_id)
            try:
                # 两份 CSV 各自独立装载；任一表违约即整体失败、原版不动
                rows_by_table: dict[str, int] = {}
                for logical in ("orders", "details"):
                    spec: TableSpec = TABLE_SPECS[logical]
                    rows = await self.backend.load_csv(
                        spec, stage_names[logical], extracted[spec.csv_member]
                    )
                    rows_by_table[logical] = rows
                    logger.info(
                        "restore %s 暂存 %s 装载 %d 行", version_id, logical, rows
                    )

                # 原表外键 publish_order_details.order_id -> publish_orders.order_id
                # 暂存表之间不建跨表 FK（换版后约束指向会变化），等价校验显式执行：
                orphans = await self.backend.count_orphan_details(
                    stage_names["orders"], stage_names["details"]
                )
                if orphans:
                    raise RestoreLoadError(
                        f"参照完整性校验失败：{orphans} 条明细的 order_id "
                        "在本备份单头中不存在（违反原表外键）"
                    )

                record.rows_orders = rows_by_table["orders"]
                record.rows_details = rows_by_table["details"]
                previous = self.active_version()

                # 单事务原子换版：本作业暂存表转正，目录表翻转 ACTIVE 指针，
                # 旧版本转 RETIRED（物理表名不变），业务原表完全不触碰
                await self.backend.swap_to_version(
                    record, stage_names, final_names, previous
                )
            except Exception:
                # 装载/校验/换版失败：清掉本次暂存表，已发布版本与原版完全不动
                for stage in stage_names.values():
                    await self._drop_quietly(stage)
                raise
        finally:
            cleanup_extract_dir(extracted)

    async def _drop_quietly(self, table: str) -> None:
        try:
            await self.backend.drop_table(table)
        except Exception:
            logger.debug("drop stage %s failed", exc_info=True)

    # ---------------- 按发布单号查询 ----------------

    async def query_first_page(
        self, order_no: str, page_size: int = 50
    ) -> PageResult:
        if not isinstance(order_no, str) or not order_no.strip():
            raise ValueError("order_no 不能为空")
        page_size = self._normalize_page_size(page_size)

        version = self.active_version()
        order = await self.backend.fetch_order(version.orders_table, order_no)
        if order is None:
            raise KeyError(order_no)

        details = await self.backend.fetch_details_page(
            version.details_table,
            order_id=int(order["order_id"]),
            after_detail_id=0,
            limit=page_size + 1,
        )
        has_more = len(details) > page_size
        if has_more:
            details = details[:page_size]

        cursor: Optional[CursorRecord] = None
        if has_more:
            cursor = self._issue_cursor(
                version, order_no, int(order["order_id"]),
                last_detail_id=int(details[-1]["detail_id"]),
            )
        return PageResult(
            order=order,
            details=details,
            version_id=version.version_id,
            page_size=page_size,
            has_more=has_more,
            cursor=cursor,
        )

    async def query_next_page(
        self, token: str, page_size: Optional[int] = None
    ) -> PageResult:
        cursor = self._consume_cursor(token)
        page_size = self._normalize_page_size(page_size or 50)
        try:
            version = self._versions[cursor.version_id]
        except KeyError as exc:
            raise CursorInvalidError(
                "凭据所指备份版本已被清理，请重新按发布单号查询"
            ) from exc

        order = await self.backend.fetch_order(
            version.orders_table, cursor.order_no
        )
        if order is None:
            raise CursorInvalidError("凭据所指订单在该备份中不存在")

        details = await self.backend.fetch_details_page(
            version.details_table,
            order_id=cursor.order_id,
            after_detail_id=cursor.last_detail_id,
            limit=page_size + 1,
        )
        has_more = len(details) > page_size
        if has_more:
            details = details[:page_size]
            cursor.last_detail_id = details[-1]["detail_id"]
        else:
            # 末页：凭据使命结束
            self._cursors.pop(token, None)
        return PageResult(
            order=order,
            details=details,
            version_id=version.version_id,
            page_size=page_size,
            has_more=has_more,
            cursor=cursor if has_more else None,
        )

    def _issue_cursor(
        self,
        version: VersionRecord,
        order_no: str,
        order_id: int,
        last_detail_id: int = 0,
    ) -> CursorRecord:
        now = self._clock()
        cursor = CursorRecord(
            token=uuid.uuid4().hex,
            version_id=version.version_id,
            order_no=order_no,
            order_id=order_id,
            last_detail_id=last_detail_id,
            expires_at=now + self.ttl,
            expires_at_wall=self._wall() + self.ttl,
        )
        self._cursors[cursor.token] = cursor
        return cursor

    def _consume_cursor(self, token: str) -> CursorRecord:
        cursor = self._cursors.get(token)
        if cursor is None:
            raise CursorInvalidError("续页凭据无法识别，可能已过期或已到末页")
        now = self._clock()
        if not cursor.alive(now):
            self._cursors.pop(token, None)
            raise CursorExpiredError(
                f"续页凭据已超过 {self.ttl:.0f} 秒有效期，请重新按发布单号查询"
            )
        return cursor

    @staticmethod
    def _normalize_page_size(page_size: int) -> int:
        if not isinstance(page_size, int) or page_size <= 0:
            raise ValueError("page_size 必须为正整数")
        return min(page_size, 500)

    # ---------------- 退役版本清理 ----------------

    def _live_cursor_versions(self) -> set[str]:
        now = self._clock()
        alive = set()
        expired_tokens = []
        for token, cursor in self._cursors.items():
            if cursor.alive(now):
                alive.add(cursor.version_id)
            else:
                expired_tokens.append(token)
        for token in expired_tokens:
            self._cursors.pop(token, None)
        return alive

    async def gc_retired_versions(self) -> list[str]:
        """清理已换下且没有任何有效续页凭据引用的版本物理表。

        ORIGINAL 版本指向业务原表，即使退役也永不 DROP（原表要继续承载
        备份导出与业务写入）；只清理备份作业产生的独立 bkp_<job>_* 查询表。
        """
        referenced = self._live_cursor_versions()
        dropped: list[str] = []
        for version in list(self._versions.values()):
            if version.status is not RestoreStatus.RETIRED:
                continue
            if version.version_id == ORIGINAL_VERSION:
                continue
            if version.version_id in referenced:
                continue
            await self.backend.drop_version_tables(version)
            version.status = RestoreStatus.DROPPED  # 终态标记，避免重复 DROP
            version.fail_reason = "退役且无有效续页凭据引用，查询数据已清理"
            upsert = getattr(self.backend, "upsert_version", None)
            if upsert is not None:
                await upsert(version)
            dropped.append(version.version_id)
            logger.info("retired version %s 物理表已清理", version.version_id)
        return dropped

    async def _sweep_loop(self) -> None:
        while True:
            try:
                await asyncio.sleep(self.sweep_interval)
                await self.gc_retired_versions()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("restore sweep error")
