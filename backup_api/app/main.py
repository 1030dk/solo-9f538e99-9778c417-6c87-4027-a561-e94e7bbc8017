"""FastAPI 路由：在 /docs 即可完成发起备份、模拟断线、补读、下载、换版装载与按单号查询。"""
from __future__ import annotations

import datetime
import decimal
import logging
import os
from typing import Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from .config import settings
from .manager import (
    BackupManager,
    SnapshotInvalidError,
)
from .models import EXPORT_TABLES, JobStatus
from .pg_backend import PgBackend
from .pg_restore_backend import PgRestoreBackend
from .restore_backend import RestoreLoadError, RestorePackageError
from .restore_manager import (
    CursorExpiredError,
    CursorInvalidError,
    RestoreConflictError,
    RestoreManager,
)
from .restore_package import build_bad_zip

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("backup.api")

app = FastAPI(
    title="发布单备份/换版查询 API",
    description=(
        "从同一 PostgreSQL 快照并行导出发布单与关联明细 CSV。\n\n"
        "- 两张表各走独立连接、复用同一快照，业务写入照常不受影响；\n"
        "- 单表断线后 30 秒补读窗口内可单独重试，已导好的表不重读；\n"
        "- 快照失效或窗口到期 -> 整单失败并释放快照；\n"
        "- 两份 CSV 齐备才开放 ZIP 下载；\n"
        "- 从已完成作业的 ZIP 装载独立查询表，约束校验通过才原子换版，"
        "装载期间照常查原版、失败报原因且原版不动；\n"
        "- 按发布单号查单头与明细（按 ID 分页），续页凭据自首页起 2 分钟有效，"
        "换版后仍从原备份续读，过期须重新查。"
    ),
    version="2.0.0",
)

manager: Optional[BackupManager] = None
backend: Optional[PgBackend] = None
restore_manager: Optional[RestoreManager] = None


def _json_safe(value):
    """把 PG 行里的 datetime/Decimal 转成 JSON 可序列化类型。"""
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, dict):
        return {k: _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    return value


@app.on_event("startup")
async def _startup() -> None:
    global manager, backend, restore_manager
    backend = PgBackend(settings.pg_dsn, copy_itersize=settings.copy_itersize)
    manager = BackupManager(
        backend=backend,
        backup_dir=settings.backup_dir,
        retry_window_seconds=settings.retry_window_seconds,
    )
    await manager.start()
    restore_backend = PgRestoreBackend(settings.pg_dsn)
    restore_manager = RestoreManager(
        backend=restore_backend,
        backup_dir=settings.backup_dir,
        ttl_seconds=settings.cursor_ttl_seconds,
        sweep_interval=settings.restore_sweep_interval,
    )
    await restore_manager.start()
    logger.info(
        "backup/restore managers started, backup_dir=%s active_version=%s",
        settings.backup_dir, restore_manager.active_version_id(),
    )


@app.on_event("shutdown")
async def _shutdown() -> None:
    if restore_manager is not None:
        await restore_manager.stop()
    if manager is not None:
        await manager.stop()


# ---------------- 请求/响应模型 ----------------

class CreateBackupRequest(BaseModel):
    # 建单时直接指定首跑就要断线的表，方便一键演示
    fail_tables: list[str] = Field(
        default_factory=list,
        description="首跑即模拟读表断线的逻辑表名，可选 orders / details",
    )


class RetryRequest(BaseModel):
    table: str = Field(..., description="逻辑表名：orders / details")
    fail_again: bool = Field(False, description="本次补读是否再次模拟断线")


class DisconnectRequest(BaseModel):
    table: str = Field(..., description="逻辑表名：orders / details")


class BusinessWriteRequest(BaseModel):
    orders: int = Field(5, ge=1, le=1000, description="新增发布单数")
    details_per_order: int = Field(20, ge=1, le=500, description="每单明细数")


class RestoreRequest(BaseModel):
    job_id: str = Field(..., description="已 SUCCEEDED 的备份作业号（从 /jobs 选择）")


class BadPackageRequest(BaseModel):
    kind: str = Field(
        ...,
        description=(
            "坏包类型：missing_csv（缺成员）/ bad_header（表头不符）/ "
            "pk_dup（主键重复）/ check_violation（CHECK 违约）/ "
            "fk_orphan（外键孤儿明细）/ not_zip（根本不是 ZIP）"
        ),
    )


class NextPageRequest(BaseModel):
    cursor: str = Field(..., description="上一页返回的 next_cursor")
    page_size: Optional[int] = Field(
        None, ge=1, le=500, description="每页明细数，默认沿用 50，上限 500"
    )


def _require_manager() -> BackupManager:
    assert manager is not None
    return manager


def _http_error(exc: Exception, status_code: int = 400) -> HTTPException:
    return HTTPException(status_code=status_code, detail=str(exc))


# ---------------- 业务与表信息 ----------------

@app.get("/tables", tags=["查询"], summary="两张导出表的实时状态汇总")
async def get_tables():
    mgr = _require_manager()
    jobs = mgr.list_jobs()
    return {
        "export_tables": EXPORT_TABLES,
        "retry_window_seconds": mgr.retry_window,
        "active_jobs": [j.job_id for j in jobs if j.status is JobStatus.RUNNING],
        "jobs": [j.to_dict() for j in jobs],
    }


@app.get("/jobs", tags=["查询"], summary="列出全部备份作业")
async def list_jobs():
    return [j.to_dict() for j in _require_manager().list_jobs()]


@app.get("/jobs/{job_id}", tags=["查询"], summary="查询单个作业及各表状态")
async def get_job(job_id: str):
    try:
        job = _require_manager().get_job(job_id)
    except KeyError:
        raise HTTPException(404, "job 不存在")
    payload = job.to_dict()
    # 附带每个失败表的补读窗口剩余秒数
    for name, table in job.tables.items():
        if table.failed_at is not None:
            payload["tables"][name]["retry_window_left_seconds"] = (
                _require_manager().seconds_left_in_window(job, table)
            )
    return payload


# ---------------- 备份主流程 ----------------

@app.post("/backups", status_code=202, tags=["备份"], summary="发起备份（同快照并行导出两表）")
async def create_backup(req: CreateBackupRequest):
    mgr = _require_manager()
    try:
        job = await mgr.create_job(fail_tables=req.fail_tables or None)
    except ValueError as exc:
        raise _http_error(exc, 422)
    except Exception as exc:
        raise _http_error(exc, 500)
    return {"job_id": job.job_id, "status": job.status.value, "detail": job.to_dict()}


@app.post("/jobs/{job_id}/retry", tags=["备份"], summary="补读失败表（30 秒窗口内、沿用原快照）")
async def retry_table(job_id: str, req: RetryRequest):
    mgr = _require_manager()
    try:
        job = await mgr.retry_table(job_id, req.table, fail_again=req.fail_again)
    except KeyError:
        raise HTTPException(404, "job 不存在")
    except SnapshotInvalidError as exc:
        raise _http_error(exc, 409)
    except TimeoutError as exc:
        raise _http_error(exc, 410)
    except (ValueError, RuntimeError) as exc:
        raise _http_error(exc, 400)
    return {"job_id": job_id, "status": job.status.value, "detail": job.to_dict()}


# ---------------- 故障注入 ----------------

@app.post("/jobs/{job_id}/simulate-disconnect", tags=["故障注入"],
          summary="模拟某张表读表断线（导出进行中也可触发）")
async def simulate_disconnect(job_id: str, req: DisconnectRequest):
    mgr = _require_manager()
    try:
        mgr.arm_disconnect(job_id, req.table)
    except KeyError:
        raise HTTPException(404, "job 不存在")
    except (ValueError, RuntimeError) as exc:
        raise _http_error(exc, 400)
    return {"job_id": job_id, "armed": req.table, "detail": "下一次导出批次将断开该表连接"}


@app.post("/jobs/{job_id}/kill-snapshot", tags=["故障注入"],
          summary="模拟快照失效（终止 holder 连接，整单应失败并释放快照）")
async def kill_snapshot(job_id: str):
    mgr = _require_manager()
    try:
        job = await mgr.kill_snapshot(job_id)
    except KeyError:
        raise HTTPException(404, "job 不存在")
    return {"job_id": job_id, "status": job.status.value, "detail": job.to_dict()}


# ---------------- 下载 ----------------

@app.get("/jobs/{job_id}/download", tags=["下载"],
         summary="下载 ZIP（两份 CSV 齐备才开放）")
async def download_zip(job_id: str):
    mgr = _require_manager()
    try:
        job = mgr.get_job(job_id)
    except KeyError:
        raise HTTPException(404, "job 不存在")
    try:
        path = mgr.zip_path_if_ready(job_id)
    except RuntimeError as exc:
        raise HTTPException(409, f"ZIP 不可用：{exc}")
    return FileResponse(
        path,
        media_type="application/zip",
        filename=f"backup_{job.job_id}.zip",
    )


# ---------------- 业务写入演示 ----------------

@app.post("/demo/business-write", tags=["演示"],
          summary="模拟业务持续写入（备份期间调用，验证快照不受影响）")
async def demo_business_write(req: BusinessWriteRequest):
    assert backend is not None
    conn = await backend._connect()
    try:
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT demo_business_write(%s, %s)",
                (req.orders, req.details_per_order),
            )
            rows = (await cur.fetchone())[0]
        await conn.commit()
        return {"inserted_detail_rows": rows}
    except Exception as exc:
        await conn.rollback()
        raise _http_error(exc, 500)
    finally:
        await conn.close()


# ---------------- 换版装载（备份 ZIP -> 独立查询表） ----------------

@app.post("/restore/jobs/{job_id}", tags=["换版查询"],
          summary="从已完成备份作业的 ZIP 装载查询表（两表校验通过才原子换版）")
async def restore_backup_job(job_id: str):
    mgr = _require_manager()
    rm = _require_restore_manager()
    try:
        job = mgr.get_job(job_id)
    except KeyError:
        raise HTTPException(404, f"备份作业 {job_id} 不存在")
    if job.status is not JobStatus.SUCCEEDED:
        raise HTTPException(
            409,
            f"作业 {job_id} 状态为 {job.status.value}，仅 SUCCEEDED 作业可装载",
        )
    zip_path = mgr.zip_path_if_ready(job_id)
    try:
        version = await rm.restore_from_job(job, zip_path)
    except RestoreConflictError as exc:
        raise HTTPException(409, str(exc))
    except RestorePackageError as exc:
        raise HTTPException(422, f"备份包不合格，已拒绝装载：{exc}")
    except RestoreLoadError as exc:
        # 装载失败：暂存表已清理，原版查询不受影响
        raise HTTPException(422, f"装载失败，原版保持不变：{exc}")
    return {
        "restored_job_id": job_id,
        "status": version.status.value,
        "detail": version.to_dict(),
    }


@app.get("/restore/versions", tags=["换版查询"],
         summary="查询版本登记（ORIGINAL 原版 + 各备份版本状态）")
async def list_restore_versions():
    rm = _require_restore_manager()
    return {
        "active_version_id": rm.active_version_id(),
        "cursor_ttl_seconds": rm.ttl,
        "versions": [v.to_dict() for v in rm.list_versions()],
        "live_cursors": [
            {
                "token": c.token,
                "version_id": c.version_id,
                "order_no": c.order_no,
                "last_detail_id": c.last_detail_id,
                "expires_at_wall": c.expires_at_wall,
            }
            for c in rm.list_cursors()
        ],
    }


@app.post("/restore/gc", tags=["换版查询"],
          summary="立即清理已换下且无有效续页凭据引用的查询数据")
async def restore_gc():
    rm = _require_restore_manager()
    dropped = await rm.gc_retired_versions()
    return {"dropped_versions": dropped}


# ---------------- 按发布单号查询（明细按 ID 分页） ----------------

@app.get("/query/orders/{order_no}", tags=["换版查询"],
         summary="按发布单号查单头与明细首页（明细按 detail_id 升序分页）")
async def query_order_first_page(
    order_no: str,
    page_size: int = Query(50, ge=1, le=500, description="每页明细行数，上限 500"),
):
    rm = _require_restore_manager()
    try:
        page = await rm.query_first_page(order_no, page_size=page_size)
    except KeyError:
        raise HTTPException(
            404,
            f"发布单号 {order_no} 在当前查询版本（{rm.active_version_id()}）中不存在",
        )
    except ValueError as exc:
        raise HTTPException(422, str(exc))
    return _json_safe(page.to_dict())


@app.post("/query/next-page", tags=["换版查询"],
          summary="用续页凭据翻页（2 分钟内、换版后仍读原备份；过期须重新查首页）")
async def query_order_next_page(req: NextPageRequest):
    rm = _require_restore_manager()
    try:
        page = await rm.query_next_page(req.cursor, page_size=req.page_size)
    except CursorExpiredError as exc:
        raise HTTPException(410, str(exc))
    except CursorInvalidError as exc:
        raise HTTPException(409, str(exc))
    except ValueError as exc:
        raise HTTPException(422, str(exc))
    return _json_safe(page.to_dict())


@app.post("/demo/expire-cursors", tags=["演示"],
          summary="演示用：立刻作废旧续页凭据，便于验证过期须重新查")
async def demo_expire_cursors():
    rm = _require_restore_manager()
    count = rm.expire_all_cursors()
    return {"expired": count}


@app.post("/demo/bad-package", tags=["演示"],
          summary="试装坏包：构造一份损坏 ZIP 并尝试装载，应失败且原版不动")
async def demo_bad_package(req: BadPackageRequest):
    rm = _require_restore_manager()
    bad_dir = os.path.join(settings.backup_dir, "bad_packages")
    zip_path = os.path.join(bad_dir, f"bad_{req.kind}.zip")
    try:
        build_bad_zip(req.kind, zip_path)
    except RestorePackageError as exc:
        raise HTTPException(422, str(exc))

    # 用一个最小的内存作业对象承载坏包路径，复用同一条装载链路
    class _BadJob:
        job_id = f"badpkg-{req.kind}"
        zip_path = zip_path

    before = rm.active_version_id()
    try:
        await rm.restore_from_job(_BadJob(), zip_path)
    except (RestorePackageError, RestoreLoadError) as exc:
        after = rm.active_version_id()
        assert after == before, "坏包装载期间查询版本被意外切换"
        return {
            "kind": req.kind,
            "rejected": True,
            "reason": str(exc),
            "active_version_unchanged": after == before,
        }
    raise HTTPException(500, "坏包竟然装载成功，约束校验存在缺陷")


def _require_restore_manager() -> RestoreManager:
    assert restore_manager is not None
    return restore_manager


@app.get("/health", tags=["查询"], summary="健康检查")
async def health():
    assert backend is not None
    try:
        conn = await backend._connect()
        try:
            async with conn.cursor() as cur:
                await cur.execute("SELECT 1")
        finally:
            await conn.close()
        return {"status": "ok", "db": "reachable"}
    except Exception as exc:
        raise HTTPException(503, f"db unreachable: {exc}")
