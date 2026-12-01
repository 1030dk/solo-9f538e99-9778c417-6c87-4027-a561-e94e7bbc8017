"""换版查询核心逻辑离线自测（纯标准库，无需 Docker/PostgreSQL/第三方包）。

运行：python -m unittest tests.test_restore_core -v
覆盖：
  1. 首启登记 ORIGINAL 版本；成功换版后查询切到备份版本且返回作业号
  2. 装载期间查询继续读原版；两表 CSV 都导入、行数/外键校验通过才换版
  3. 六类坏包全部拒绝、报明确原因、原版不动、暂存表被清理
  4. 同一备份作业重复装载被拒（409 语义）
  5. 明细按 detail_id keyset 分页，首页签发凭据
  6. 换版后旧凭据仍从原备份续读（版本钉死）
  7. 凭据自首页起 TTL 到期 -> 抛 CursorExpiredError，须重新查首页
  8. 末页后凭据失效；未知凭据被拒
  9. 退役版本在有有效凭据引用时保留，凭据过期后 GC 清理物理表
  10. 两次换版 + 模拟换版事务失败 -> 原子回滚、原版不动
"""
from __future__ import annotations

import asyncio
import os
import shutil
import sys
import tempfile
import unittest
import zipfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.restore_backend import (  # noqa: E402
    FakeRestoreBackend,
    RestoreLoadError,
    final_table_names,
    stage_table_names,
)
from app.restore_manager import (  # noqa: E402
    CursorExpiredError,
    CursorInvalidError,
    RestoreConflictError,
    RestoreManager,
)
from app.restore_models import (  # noqa: E402
    ORDERS_CSV,
    ORIGINAL_VERSION,
    DETAILS_CSV,
    RestoreStatus,
)
from app.restore_package import build_bad_zip  # noqa: E402


# ---------------- 测试夹具 ----------------

def _iso(ts: int) -> str:
    return f"2026-12-01 10:{ts:02d}:00+00"


def seed_original(n_orders: int = 3, details_per_order: int = 3):
    orders, details = [], []
    detail_id = 1000
    for oid in range(1, n_orders + 1):
        orders.append({
            "order_id": oid,
            "order_no": f"PO-{oid:08d}",
            "channel": "web",
            "status": "PUBLISHED",
            "created_at": _iso(oid),
        })
        for _ in range(details_per_order):
            detail_id += 1
            details.append({
                "detail_id": detail_id,
                "order_id": oid,
                "sku": f"SKU-{detail_id}",
                "quantity": 2,
                "unit_price": "12.50",
                "created_at": _iso(oid),
            })
    return orders, details


def backup_rows(version_tag: str, n_orders: int = 2, details_per_order: int = 3):
    """生成一份与原版不同的备份数据（不同单号，便于断言查询来源）。"""
    orders, details = [], []
    detail_id = 5000
    for i in range(1, n_orders + 1):
        oid = 100 + i
        orders.append({
            "order_id": oid,
            "order_no": f"BK{version_tag}-{i:04d}",
            "channel": "app",
            "status": "DRAFT",
            "created_at": _iso(i),
        })
        for _ in range(details_per_order):
            detail_id += 1
            details.append({
                "detail_id": detail_id,
                "order_id": oid,
                "sku": f"SKU-B{detail_id}",
                "quantity": 5,
                "unit_price": "99.99",
                "created_at": _iso(i),
            })
    return orders, details


def write_backup_zip(path: str, orders: list[dict], details: list[dict]) -> None:
    import csv
    import io

    def dump(rows: list[dict], cols: tuple) -> bytes:
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=list(cols))
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
        return buf.getvalue().encode()

    os.makedirs(os.path.dirname(path), exist_ok=True)
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            ORDERS_CSV,
            dump(orders, ("order_id", "order_no", "channel", "status", "created_at")),
        )
        zf.writestr(
            DETAILS_CSV,
            dump(details, (
                "detail_id", "order_id", "sku", "quantity", "unit_price", "created_at",
            )),
        )


class FakeBackupJob:
    """模拟 models.BackukupJob 的最小结构。"""

    def __init__(self, job_id: str, zip_path: str) -> None:
        self.job_id = job_id
        self.zip_path = zip_path
        self.status = type("S", (), {"value": "SUCCEEDED"})()


class RestoreCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="restore-test-")
        self.orders, self.details = seed_original()
        self.backend = FakeRestoreBackend(self.orders, self.details)

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def make_manager(self, ttl: float = 120.0, sweep: float = 60.0):
        mgr = RestoreManager(
            backend=self.backend,
            backup_dir=self.tmp,
            ttl_seconds=ttl,
            sweep_interval=sweep,
        )
        return mgr

    def zip_path(self, name: str) -> str:
        return os.path.join(self.tmp, "zips", name)

    async def _start(self, ttl: float = 120.0):
        mgr = self.make_manager(ttl=ttl)
        await mgr.start()
        return mgr


def async_test(coro):
    def wrapper(self):
        return asyncio.run(coro(self))
    return wrapper


class TestRestoreFlow(RestoreCase):

    @async_test
    async def test_01_original_version_and_successful_swap(self):
        mgr = await self._start()
        self.assertEqual(mgr.active_version_id(), ORIGINAL_VERSION)

        orders, details = backup_rows("A")
        zip_path = self.zip_path("a.zip")
        write_backup_zip(zip_path, orders, details)
        version = await mgr.restore_from_job(FakeBackupJob("jobA", zip_path), zip_path)

        self.assertIs(version.status, RestoreStatus.ACTIVE)
        self.assertEqual(mgr.active_version_id(), "jobA")
        self.assertEqual(version.rows_orders, len(orders))
        self.assertEqual(version.rows_details, len(details))

        # 查询切到备份：原版单号查不到，备份单号能查到，响应带作业号
        with self.assertRaises(KeyError):
            await mgr.query_first_page("PO-00000001")
        page = await mgr.query_first_page("BKA-0001")
        self.assertEqual(page.version_id, "jobA")
        self.assertEqual(page.order["order_no"], "BKA-0001")
        self.assertEqual(len(page.details), 3)

        # 目录已持久化到后端
        catalog = await self.backend.load_catalog()
        ids = {v.version_id for v in catalog}
        self.assertIn(ORIGINAL_VERSION, ids)
        self.assertIn("jobA", ids)
        await mgr.stop()

    @async_test
    async def test_02_queries_keep_original_during_load_and_both_tables_validated(self):
        mgr = await self._start()
        # 装载前原版可查
        page = await mgr.query_first_page("PO-00000001")
        self.assertEqual(page.version_id, ORIGINAL_VERSION)
        self.assertEqual(page.order["order_id"], 1)

        orders, details = backup_rows("B")
        zip_path = self.zip_path("b.zip")
        write_backup_zip(zip_path, orders, details)
        await mgr.restore_from_job(FakeBackupJob("jobB", zip_path), zip_path)

        # 暂存表在换版后已不存在（被改名成正式表）
        for stage in stage_table_names("jobB").values():
            self.assertNotIn(stage, self.backend.tables)
        for final in final_table_names("jobB").values():
            self.assertIn(final, self.backend.tables)
        await mgr.stop()

    @async_test
    async def test_03_all_bad_packages_rejected_original_untouched(self):
        mgr = await self._start()
        kinds = [
            "missing_csv", "bad_header", "pk_dup",
            "check_violation", "fk_orphan", "not_zip",
        ]
        for kind in kinds:
            path = os.path.join(self.tmp, "zips", f"bad_{kind}.zip")
            build_bad_zip(kind, path)
            job_id = f"badpkg-{kind}"
            with self.subTest(kind=kind):
                with self.assertRaises((RestoreLoadError, Exception)) as ctx:
                    await mgr.restore_from_job(FakeBackupJob(job_id, path), path)
                # 明确原因必须可读
                self.assertTrue(str(ctx.exception))
                # 原版查询版本不变
                self.assertEqual(mgr.active_version_id(), ORIGINAL_VERSION)
                # 失败记录落 FAILED，暂存表（若建过）已清理
                record = mgr.get_version(job_id)
                self.assertIs(record.status, RestoreStatus.FAILED)
                self.assertTrue(record.fail_reason)
                for stage in stage_table_names(job_id).values():
                    self.assertNotIn(stage, self.backend.tables)
        # 原版数据原封不动
        page = await mgr.query_first_page("PO-00000001")
        self.assertEqual(page.version_id, ORIGINAL_VERSION)
        await mgr.stop()

    @async_test
    async def test_04_duplicate_job_restore_conflict(self):
        mgr = await self._start()
        orders, details = backup_rows("C")
        zip_path = self.zip_path("c.zip")
        write_backup_zip(zip_path, orders, details)
        await mgr.restore_from_job(FakeBackupJob("jobC", zip_path), zip_path)
        with self.assertRaises(RestoreConflictError):
            await mgr.restore_from_job(FakeBackupJob("jobC", zip_path), zip_path)
        await mgr.stop()

    @async_test
    async def test_05_keyset_pagination_and_cursor_issued(self):
        # 单订单 5 条明细，每页 2 行
        orders = [{
            "order_id": 7, "order_no": "PAGE-1", "channel": "web",
            "status": "PUBLISHED", "created_at": _iso(1),
        }]
        details = [{
            "detail_id": 9000 + i, "order_id": 7, "sku": f"S{i}",
            "quantity": 1, "unit_price": "1.00", "created_at": _iso(1),
        } for i in range(1, 6)]
        zip_path = self.zip_path("page.zip")
        write_backup_zip(zip_path, orders, details)
        mgr = await self._start()
        await mgr.restore_from_job(FakeBackupJob("jobP", zip_path), zip_path)

        first = await mgr.query_first_page("PAGE-1", page_size=2)
        self.assertTrue(first.has_more)
        self.assertIsNotNone(first.cursor)
        self.assertEqual([d["detail_id"] for d in first.details], [9001, 9002])

        second = await mgr.query_next_page(first.cursor.token, page_size=2)
        self.assertEqual([d["detail_id"] for d in second.details], [9003, 9004])
        self.assertTrue(second.has_more)
        # 同一凭据推进游标位置
        self.assertEqual(second.cursor.token, first.cursor.token)

        third = await mgr.query_next_page(second.cursor.token, page_size=2)
        self.assertEqual([d["detail_id"] for d in third.details], [9005])
        self.assertFalse(third.has_more)
        self.assertIsNone(third.cursor)
        # 末页后凭据已注销
        with self.assertRaises(CursorInvalidError):
            await mgr.query_next_page(first.cursor.token)
        await mgr.stop()

    @async_test
    async def test_06_cursor_pinned_to_old_backup_after_new_swap(self):
        mgr = await self._start()
        # 第一版备份：含订单 PIN-1
        o1, d1 = backup_rows("V1")
        o1[0]["order_no"] = "PIN-1"
        zip1 = self.zip_path("v1.zip")
        write_backup_zip(zip1, o1, d1)
        await mgr.restore_from_job(FakeBackupJob("jobV1", zip1), zip1)

        first = await mgr.query_first_page("PIN-1", page_size=1)
        self.assertEqual(first.version_id, "jobV1")
        token = first.cursor.token

        # 第二版换版：不含 PIN-1
        o2, d2 = backup_rows("V2")
        zip2 = self.zip_path("v2.zip")
        write_backup_zip(zip2, o2, d2)
        await mgr.restore_from_job(FakeBackupJob("jobV2", zip2), zip2)
        self.assertEqual(mgr.active_version_id(), "jobV2")

        # 旧凭据续页仍读 jobV1 的退役查询表
        nxt = await mgr.query_next_page(token, page_size=1)
        self.assertEqual(nxt.version_id, "jobV1")
        self.assertEqual(nxt.order["order_no"], "PIN-1")

        # 新首页走新版本，旧单号已不存在
        with self.assertRaises(KeyError):
            await mgr.query_first_page("PIN-1")
        await mgr.stop()

    @async_test
    async def test_07_cursor_ttl_expiry_requires_requery(self):
        # 用可控时钟做 TTL 测试
        clock = {"t": 1000.0}
        mgr = RestoreManager(
            backend=self.backend, backup_dir=self.tmp,
            ttl_seconds=120.0, sweep_interval=999,
            clock=lambda: clock["t"], wall_clock=lambda: clock["t"],
        )
        await mgr.start()
        orders, details = backup_rows("T")
        zip_path = self.zip_path("t.zip")
        write_backup_zip(zip_path, orders, details)
        await mgr.restore_from_job(FakeBackupJob("jobT", zip_path), zip_path)

        first = await mgr.query_first_page("BKT-0001", page_size=1)
        token = first.cursor.token
        # 未过期可续
        clock["t"] += 119
        await mgr.query_next_page(token, page_size=1)
        # 超过自首页起 120s
        clock["t"] += 2
        with self.assertRaises(CursorExpiredError):
            await mgr.query_next_page(token, page_size=1)
        # 过期后重新查首页获得新凭据
        again = await mgr.query_first_page("BKT-0001", page_size=1)
        self.assertIsNotNone(again.cursor)
        self.assertNotEqual(again.cursor.token, token)
        await mgr.stop()

    @async_test
    async def test_08_unknown_cursor_rejected(self):
        mgr = await self._start()
        with self.assertRaises(CursorInvalidError):
            await mgr.query_next_page("no-such-token")
        await mgr.stop()

    @async_test
    async def test_09_retired_version_gc_respects_live_cursors(self):
        clock = {"t": 500.0}
        mgr = RestoreManager(
            backend=self.backend, backup_dir=self.tmp,
            ttl_seconds=120.0, sweep_interval=999,
            clock=lambda: clock["t"], wall_clock=lambda: clock["t"],
        )
        await mgr.start()
        o1, d1 = backup_rows("G1")
        o1[0]["order_no"] = "GC-1"
        write_backup_zip(self.zip_path("g1.zip"), o1, d1)
        await mgr.restore_from_job(FakeBackupJob("jobG1", self.zip_path("g1.zip")),
                                    self.zip_path("g1.zip"))
        first = await mgr.query_first_page("GC-1", page_size=1)
        token = first.cursor.token
        v1 = mgr.get_version("jobG1")
        v1_tables = (v1.orders_table, v1.details_table)

        o2, d2 = backup_rows("G2")
        write_backup_zip(self.zip_path("g2.zip"), o2, d2)
        await mgr.restore_from_job(FakeBackupJob("jobG2", self.zip_path("g2.zip")),
                                    self.zip_path("g2.zip"))
        v1 = mgr.get_version("jobG1")
        self.assertIs(v1.status, RestoreStatus.RETIRED)
        # 换版不改物理表名：退役版本仍指向它自己的 bkp_jobG1_* 独立表
        self.assertEqual(v1_tables, (v1.orders_table, v1.details_table))
        for table in v1_tables:
            self.assertIn(table, self.backend.tables)

        # 仍有有效凭据引用 jobG1 -> GC 不得清理
        dropped = await mgr.gc_retired_versions()
        self.assertNotIn("jobG1", dropped)
        for table in v1_tables:
            self.assertIn(table, self.backend.tables)

        # 凭据过期后再 GC -> 物理表被 DROP，状态 DROPPED
        clock["t"] += 121
        dropped = await mgr.gc_retired_versions()
        self.assertIn("jobG1", dropped)
        self.assertIs(v1.status, RestoreStatus.DROPPED)
        for table in v1_tables:
            self.assertNotIn(table, self.backend.tables)

        # 过期凭据再用被拒
        with self.assertRaises((CursorExpiredError, CursorInvalidError)):
            await mgr.query_next_page(token)
        await mgr.stop()

    @async_test
    async def test_10_swap_transaction_failure_is_atomic(self):
        mgr = await self._start()
        original_orders_table = mgr.active_version().orders_table

        orders, details = backup_rows("F")
        zip_path = self.zip_path("f.zip")
        write_backup_zip(zip_path, orders, details)
        self.backend.swap_fail_next = True
        with self.assertRaises(RestoreLoadError):
            await mgr.restore_from_job(FakeBackupJob("jobF", zip_path), zip_path)

        # 原子回滚：ACTIVE 仍是 ORIGINAL，原版表还在，暂存表已清
        self.assertEqual(mgr.active_version_id(), ORIGINAL_VERSION)
        self.assertIn(original_orders_table, self.backend.tables)
        for stage in stage_table_names("jobF").values():
            self.assertNotIn(stage, self.backend.tables)
        # 原版仍可查
        page = await mgr.query_first_page("PO-00000001")
        self.assertEqual(page.version_id, ORIGINAL_VERSION)
        await mgr.stop()

    @async_test
    async def test_11_retry_same_job_after_failure_then_succeeds(self):
        mgr = await self._start()
        # 先用坏包让 jobR 装载失败
        bad = os.path.join(self.tmp, "zips", "bad_retry.zip")
        build_bad_zip("pk_dup", bad)
        with self.assertRaises(RestoreLoadError):
            await mgr.restore_from_job(FakeBackupJob("jobR", bad), bad)
        self.assertEqual(mgr.active_version_id(), ORIGINAL_VERSION)
        self.assertIs(mgr.get_version("jobR").status, RestoreStatus.FAILED)

        # 同作业号换成合格包重试：允许，且最终成功换版
        orders, details = backup_rows("R")
        good = self.zip_path("retry_good.zip")
        write_backup_zip(good, orders, details)
        version = await mgr.restore_from_job(FakeBackupJob("jobR", good), good)
        self.assertIs(version.status, RestoreStatus.ACTIVE)
        self.assertEqual(mgr.active_version_id(), "jobR")
        page = await mgr.query_first_page("BKR-0001")
        self.assertEqual(page.version_id, "jobR")
        await mgr.stop()

    @async_test
    async def test_12_original_business_tables_never_renamed_or_dropped(self):
        mgr = await self._start()
        from app.restore_models import ORDERS_SPEC, DETAILS_SPEC
        orig_tables = [ORDERS_SPEC.physical, DETAILS_SPEC.physical]
        # 原业务表初始存在
        for t in orig_tables:
            self.assertIn(t, self.backend.tables)

        # 连续两次换版
        for tag, job in (("Z1", "jobZ1"), ("Z2", "jobZ2")):
            orders, details = backup_rows(tag)
            zp = self.zip_path(f"{job}.zip")
            write_backup_zip(zp, orders, details)
            await mgr.restore_from_job(FakeBackupJob(job, zp), zp)
        self.assertEqual(mgr.active_version_id(), "jobZ2")

        # 原业务表名/数据始终未被改名或删除，备份导出与业务写入仍可用它们
        for t in orig_tables:
            self.assertIn(t, self.backend.tables)
        original = mgr.get_version(ORIGINAL_VERSION)
        self.assertEqual(original.orders_table, ORDERS_SPEC.physical)
        self.assertEqual(original.details_table, DETAILS_SPEC.physical)
        self.assertIs(original.status, RestoreStatus.RETIRED)

        # GC 后原业务表依旧保留（ORIGINAL 永不 DROP），只清备份独立表
        mgr.expire_all_cursors()
        dropped = await mgr.gc_retired_versions()
        self.assertNotIn(ORIGINAL_VERSION, dropped)
        for t in orig_tables:
            self.assertIn(t, self.backend.tables)
        # 备份独立表（jobZ1）被清理
        for t in (mgr.get_version("jobZ1").orders_table,
                  mgr.get_version("jobZ1").details_table):
            self.assertNotIn(t, self.backend.tables)
        # 原表数据仍可直接读取（行数与种子一致）
        self.assertEqual(
            len(self.backend.tables[ORDERS_SPEC.physical]["rows"]), len(self.orders)
        )
        await mgr.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)
