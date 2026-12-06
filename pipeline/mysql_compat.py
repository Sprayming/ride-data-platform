"""MySQL 兼容层：连接、占位符转换、SQLite DDL 转 MySQL。

目标：让现有按 sqlite3 API 写的跑批代码可以在 MySQL 上运行，
同时保留 SQLite 作为本地演示后端（通过 RIDE_DB_URL / RIDE_DB_BACKEND 切换）。
"""

from __future__ import annotations

import os
import re
from urllib.parse import unquote, urlparse

try:
    import pymysql
    from pymysql.cursors import DictCursor
except ImportError:  # pragma: no cover
    pymysql = None
    DictCursor = None


def mysql_config_from_env() -> dict | None:
    """RIDE_DB_URL=mysql://user:pass@host:3306/db 或 MYSQL_HOST 系列变量。"""
    url = os.getenv("RIDE_DB_URL") or os.getenv("MYSQL_URL")
    if url:
        u = urlparse(url)
        if u.scheme not in ("mysql", "mysql+pymysql"):
            return None
        return {
            "host": u.hostname or "127.0.0.1",
            "port": u.port or 3306,
            "user": unquote(u.username or "root"),
            "password": unquote(u.password or ""),
            "database": (u.path or "/ride_platform").lstrip("/"),
        }

    backend = os.getenv("RIDE_DB_BACKEND", "").strip().lower()
    if backend == "mysql" or os.getenv("MYSQL_HOST"):
        return {
            "host": os.getenv("MYSQL_HOST", "127.0.0.1"),
            "port": int(os.getenv("MYSQL_PORT", "3306")),
            "user": os.getenv("MYSQL_USER", "root"),
            "password": os.getenv("MYSQL_PASSWORD", ""),
            "database": os.getenv("MYSQL_DATABASE", "ride_platform"),
        }
    return None


def is_mysql(conn) -> bool:
    return isinstance(conn, MySQLConn)


def _require_driver() -> None:
    if pymysql is None:
        raise RuntimeError("未安装 pymysql，请先执行 pip install pymysql")


def _connect_raw(cfg: dict, database: str | None = None):
    _require_driver()
    return pymysql.connect(
        host=cfg["host"], port=cfg["port"], user=cfg["user"],
        password=cfg["password"], database=database,
        charset="utf8mb4", autocommit=False,
        cursorclass=DictCursor, connect_timeout=5,
    )


def ensure_database(cfg: dict) -> None:
    _require_driver()
    conn = _connect_raw(cfg, database=None)
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"CREATE DATABASE IF NOT EXISTS `{cfg['database']}` "
                "DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
            )
        conn.commit()
    finally:
        conn.close()


class _Row(dict):
    """兼容 sqlite3.Row：既支持 row['col']，也支持 row[0]。"""

    def __getitem__(self, key):
        if isinstance(key, int):
            return list(self.values())[key]
        return super().__getitem__(key)


class _Result:
    def __init__(self, cursor):
        self._cursor = cursor

    def fetchone(self):
        row = self._cursor.fetchone()
        return _Row(row) if isinstance(row, dict) else row

    def fetchall(self):
        rows = self._cursor.fetchall()
        return [_Row(r) if isinstance(r, dict) else r for r in rows]

    def __iter__(self):
        for row in self._cursor:
            yield _Row(row) if isinstance(row, dict) else row

    @property
    def rowcount(self) -> int:
        return self._cursor.rowcount


class MySQLConn:
    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.conn = _connect_raw(cfg, database=cfg["database"])

    def execute(self, sql: str, params=()):
        cur = self.conn.cursor()
        cur.execute(translate_sql(sql), params or ())
        return _Result(cur)

    def executemany(self, sql: str, seq):
        cur = self.conn.cursor()
        cur.executemany(translate_sql(sql), seq)
        return cur.rowcount

    def commit(self) -> None:
        self.conn.commit()

    def rollback(self) -> None:
        self.conn.rollback()

    def close(self) -> None:
        self.conn.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        if exc_type:
            self.conn.rollback()
        else:
            self.conn.commit()
        return False


def connect_mysql(cfg: dict | None = None) -> MySQLConn:
    cfg = cfg or mysql_config_from_env()
    if not cfg:
        raise RuntimeError("未配置 MySQL 连接")
    ensure_database(cfg)
    return MySQLConn(cfg)


def translate_sql(sql: str) -> str:
    """sqlite3 占位符 → pymysql；兼容少量 SQLite 写法。"""
    # pymysql 会把 % 当格式符，先转义 SQL 里原有的 %（如 LIKE 'dwd_%'）
    sql = sql.replace("%", "%%")
    sql = sql.replace("?", "%s")
    sql = re.sub(r"\bINSERT\s+OR\s+REPLACE\s+INTO\b", "REPLACE INTO", sql, flags=re.I)
    sql = re.sub(r"\bINSERT\s+OR\s+IGNORE\s+INTO\b", "INSERT IGNORE INTO", sql, flags=re.I)
    return sql


def _convert_text_types(stmt: str) -> str:
    lines = []
    for line in stmt.splitlines():
        lower = line.lower()
        if " text" in lower or lower.strip().startswith("text"):
            if any(k in lower for k in ("raw_json", "raw_line", "payload", "detail", "table_name")):
                line = re.sub(r"\bTEXT\b", "LONGTEXT", line, flags=re.I)
            else:
                line = re.sub(r"\bTEXT\b", "VARCHAR(128)", line, flags=re.I)
        lines.append(line)
    return "\n".join(lines)


def to_mysql_ddl(stmt: str) -> str:
    """把本项目用到的 SQLite DDL 子集转成 MySQL 8 DDL。"""
    s = stmt.strip()
    if not s:
        return s

    # 索引：MySQL 不支持 CREATE INDEX IF NOT EXISTS
    if re.match(r"CREATE\s+INDEX\s+IF\s+NOT\s+EXISTS", s, re.I):
        return re.sub(r"IF\s+NOT\s+EXISTS\s+", "", s, count=1, flags=re.I)

    if not re.match(r"CREATE\s+TABLE", s, re.I):
        return s

    s = re.sub(
        r"INTEGER\s+PRIMARY\s+KEY\s+AUTOINCREMENT",
        "BIGINT PRIMARY KEY AUTO_INCREMENT",
        s, flags=re.I,
    )
    s = re.sub(r"\bREAL\b", "DOUBLE", s, flags=re.I)
    s = _convert_text_types(s)

    # 去掉 SQLite 特有的尾部 STRICT / WITHOUT ROWID（本项目目前没用到，防御）
    s = re.sub(r"\)\s*STRICT\s*$", ")", s, flags=re.I)
    s = re.sub(r"\)\s*WITHOUT\s+ROWID\s*$", ")", s, flags=re.I)

    if "ENGINE=" not in s.upper():
        s = re.sub(r"\)\s*$", ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci", s)
    return s
