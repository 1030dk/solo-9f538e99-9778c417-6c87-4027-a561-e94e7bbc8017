"""备份 ZIP 的安全解包与演示用坏包构造。

ZIP 属于不可信数据：每个包解到独立新建的空目录，成员名做路径穿越校验，
成员数量/大小设上限，拒绝符号链接与目录成员，只放行两份约定 CSV。
"""
from __future__ import annotations

import csv
import io
import os
import shutil
import tempfile
import zipfile

from .restore_backend import RestorePackageError
from .restore_models import DETAILS_CSV, ORDERS_CSV, ZIP_MEMBERS

MAX_MEMBERS = 16
MAX_MEMBER_BYTES = 512 * 1024 * 1024  # 单成员 512 MiB 上限
MAX_TOTAL_BYTES = 2 * MAX_MEMBER_BYTES


def safe_extract_backup_zip(zip_path: str, work_root: str) -> dict[str, str]:
    """把备份 ZIP 解到 work_root 下一个全新空目录，返回 {逻辑 csv 名: 绝对路径}。

    任何校验失败都抛 RestorePackageError，并清理已解出的目录。
    """
    if not os.path.isfile(zip_path):
        raise RestorePackageError(f"ZIP 不存在：{zip_path}")

    extract_dir = tempfile.mkdtemp(prefix="restore_", dir=work_root)
    try:
        with zipfile.ZipFile(zip_path) as zf:
            infos = zf.infolist()
            if len(infos) > MAX_MEMBERS:
                raise RestorePackageError(f"ZIP 成员数 {len(infos)} 超过上限 {MAX_MEMBERS}")
            total = 0
            for info in infos:
                total += info.file_size
                if total > MAX_TOTAL_BYTES or info.file_size > MAX_MEMBER_BYTES:
                    raise RestorePackageError("ZIP 解压后体积超过安全上限")
                if info.is_dir():
                    raise RestorePackageError(f"ZIP 不允许目录成员：{info.filename}")
                # 拒绝符号链接等非常规类型
                mode = info.external_attr >> 16
                if mode and (mode & 0o170000) == 0o120000:
                    raise RestorePackageError(f"ZIP 不允许符号链接：{info.filename}")
                base = os.path.basename(info.filename)
                if base != info.filename or base in ("", ".", ".."):
                    raise RestorePackageError(f"ZIP 成员名非法（禁止路径穿越）：{info.filename}")
                if base not in ZIP_MEMBERS:
                    raise RestorePackageError(
                        f"ZIP 含未授权成员 {info.filename}，只允许 {list(ZIP_MEMBERS)}"
                    )

            names = {os.path.basename(i.filename) for i in infos}
            missing = set(ZIP_MEMBERS) - names
            if missing:
                raise RestorePackageError(f"ZIP 缺少必需 CSV：{sorted(missing)}")

            for info in infos:
                # 重新拼绝对路径并确认落在隔离目录内，双重防穿越
                target = os.path.join(extract_dir, os.path.basename(info.filename))
                if os.path.commonpath([os.path.realpath(extract_dir), os.path.realpath(target)]) \
                        != os.path.realpath(extract_dir):
                    raise RestorePackageError("ZIP 成员路径越界")
                with zf.open(info) as src, open(target, "wb") as dst:
                    shutil.copyfileobj(src, dst, length=1024 * 1024)
        return {
            ORDERS_CSV: os.path.join(extract_dir, ORDERS_CSV),
            DETAILS_CSV: os.path.join(extract_dir, DETAILS_CSV),
        }
    except RestorePackageError:
        shutil.rmtree(extract_dir, ignore_errors=True)
        raise
    except zipfile.BadZipFile as exc:
        shutil.rmtree(extract_dir, ignore_errors=True)
        raise RestorePackageError(f"不是合法 ZIP 文件：{exc}") from exc
    except Exception as exc:
        shutil.rmtree(extract_dir, ignore_errors=True)
        raise RestorePackageError(f"ZIP 解包失败：{exc!r}") from exc


def cleanup_extract_dir(paths: dict[str, str]) -> None:
    if not paths:
        return
    directory = os.path.dirname(next(iter(paths.values())))
    shutil.rmtree(directory, ignore_errors=True)


# ---------------- 坏包构造（仅用于"试装坏包"演示/测试） ----------------

GOOD_ORDERS_HEADER = ["order_id", "order_no", "channel", "status", "created_at"]
GOOD_DETAILS_HEADER = [
    "detail_id", "order_id", "sku", "quantity", "unit_price", "created_at",
]


def _good_order_row(order_id: int) -> list:
    return [order_id, f"PO-{order_id:08d}", "web", "PUBLISHED", "2026-12-01 10:00:00+00"]


def _good_detail_row(detail_id: int, order_id: int) -> list:
    return [detail_id, order_id, "SKU-1001", 3, "12.50", "2026-12-01 10:00:00+00"]


def build_bad_zip(kind: str, dest_path: str) -> str:
    """在隔离目录生成用于验证失败语义的坏包。kind 见 /docs 接口描述。"""
    os.makedirs(os.path.dirname(dest_path), exist_ok=True)
    orders = [_good_order_row(1), _good_order_row(2)]
    details = [_good_detail_row(101, 1), _good_detail_row(102, 2)]

    if kind == "missing_csv":
        members = {ORDERS_CSV: _csv_bytes(GOOD_ORDERS_HEADER, orders)}
    elif kind == "bad_header":
        bad_header = ["id", "order_no", "channel", "status", "created_at"]
        members = {
            ORDERS_CSV: _csv_bytes(bad_header, orders),
            DETAILS_CSV: _csv_bytes(GOOD_DETAILS_HEADER, details),
        }
    elif kind == "pk_dup":
        orders.append(_good_order_row(2))  # order_id 主键重复
        members = {
            ORDERS_CSV: _csv_bytes(GOOD_ORDERS_HEADER, orders),
            DETAILS_CSV: _csv_bytes(GOOD_DETAILS_HEADER, details),
        }
    elif kind == "check_violation":
        bad = _good_detail_row(103, 1)
        bad[3] = -5  # quantity > 0 约束
        details.append(bad)
        members = {
            ORDERS_CSV: _csv_bytes(GOOD_ORDERS_HEADER, orders),
            DETAILS_CSV: _csv_bytes(GOOD_DETAILS_HEADER, details),
        }
    elif kind == "fk_orphan":
        orphan = _good_detail_row(104, 999)  # 包内不存在 order_id=999
        details.append(orphan)
        members = {
            ORDERS_CSV: _csv_bytes(GOOD_ORDERS_HEADER, orders),
            DETAILS_CSV: _csv_bytes(GOOD_DETAILS_HEADER, details),
        }
    elif kind == "not_zip":
        with open(dest_path, "wb") as fp:
            fp.write(b"this is not a zip archive at all\n")
        return dest_path
    else:
        raise RestorePackageError(
            f"未知坏包类型 {kind!r}，可选 missing_csv/bad_header/pk_dup/"
            "check_violation/fk_orphan/not_zip"
        )

    with zipfile.ZipFile(dest_path, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, payload in members.items():
            zf.writestr(name, payload)
    return dest_path


def _csv_bytes(header: list, rows: list) -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(header)
    for row in rows:
        writer.writerow(row)
    return buf.getvalue().encode("utf-8")
