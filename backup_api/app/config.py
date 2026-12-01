"""运行期配置，全部来自环境变量，带默认值。"""
from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    pg_dsn: str
    backup_dir: str
    retry_window_seconds: float
    copy_itersize: int
    cursor_ttl_seconds: float
    restore_sweep_interval: float

    @staticmethod
    def from_env() -> "Settings":
        return Settings(
            pg_dsn=os.environ.get(
                "PG_DSN", "postgresql://backup:backup@localhost:5432/appdb"
            ),
            backup_dir=os.environ.get("BACKUP_DIR", "/data/backups"),
            retry_window_seconds=float(os.environ.get("RETRY_WINDOW_SECONDS", "30")),
            copy_itersize=int(os.environ.get("COPY_ITERSIZE", "2000")),
            # 续页凭据自首页起的有效期（需求固定 2 分钟）
            cursor_ttl_seconds=float(os.environ.get("CURSOR_TTL_SECONDS", "120")),
            # 退役查询表的巡检间隔
            restore_sweep_interval=float(
                os.environ.get("RESTORE_SWEEP_INTERVAL", "5")
            ),
        )


settings = Settings.from_env()
