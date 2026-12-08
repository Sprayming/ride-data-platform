"""MySQL 兼容层：连接、占位符转换、SQLite DDL 转 MySQL。

目标：让现有按 sqlite3 API 写的跑批代码可以在 MySQL 上运行，
同时保留 SQLite 作为本地演示后端（通过 RIDE_DB_URL / RIDE_DB_BACKEND 切换）。
"""

from __future__ import annotations

import os
import re
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from urllib.parse import unquote, urlparse

try:
    import pymysql
    from pymysql.cursors import DictCursor
except ImportError:  # pragma: no cover
    pymysql = None
    DictCursor = None

ROOT = Path(__file__).resolve().parent.parent


def _load_dotenv() -> None:
    """读取项目根 .env，把未设置的变量写入环境（零依赖）。

    只做 setdefault，不覆盖已存在的环境变量，因此命令行/export 始终优先。
    这样数据中台启动即自动连 .env 里配置的库，无需每次手动带参数。
    """
    path = ROOT / ".env"
    if not path.is_file():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        if key:
            os.environ.setdefault(key, value.strip().strip('"').strip("'"))


def mysql_config_from_env() -> dict | None:
    """RIDE_DB_URL=mysql://user:pass@host:3306/db 或 MYSQL_HOST 系列变量。"""
    _load_dotenv()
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
    conn = pymysql.connect(
        host=cfg["host"], port=cfg["port"], user=cfg["user"],
        password=cfg["password"], database=database,
        charset="utf8mb4", autocommit=False,
        cursorclass=DictCursor, connect_timeout=5,
    )
    # 去掉 ONLY_FULL_GROUP_BY：SQLite 允许 SELECT 非聚合/非分组列（取任意行），
    # MySQL 默认拒绝。本项目代码按 SQLite 语义写，在 session 级关闭该严格模式保持一致。
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SET SESSION sql_mode = "
                "(SELECT REPLACE(@@sql_mode, 'ONLY_FULL_GROUP_BY', ''))"
            )
        conn.commit()
    except Exception:
        pass  # 不阻断连接，让真正执行时报错
    return conn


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


def _to_native(value):
    """把 MySQL 特有类型换回 SQLite 风格的原生类型，保证下游 json 可序列化。

    - DECIMAL (SUM/AVG 等聚合结果) → float（SQLite 聚合返回 float/int）
    - date / datetime → ISO 字符串（SQLite 存 TEXT，读出就是字符串）
    - 递归处理 dict / list；bytes 尝试按 utf-8 解码
    """
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, dict):
        return {k: _to_native(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_to_native(v) for v in value]
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError:
            return value
    return value


class _Row(dict):
    """兼容 sqlite3.Row：既支持 row['col']，也支持 row[0]；值已转成原生类型。"""

    def __init__(self, mapping=None, **kwargs):
        data = dict(mapping or {})
        super().__init__({k: _to_native(v) for k, v in data.items()})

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


def _translate_date_funcs(sql: str) -> str:
    """SQLite 日期函数 → MySQL（在 % 转义之前处理，保留格式串）。

    注意语义差异：
    - SQLite strftime('%w', x) = 0(周日)~6(周六)；
      MySQL DAYOFWEEK(x) = 1(周日)~7(周六)，故减 1 对齐。
      不能直接走 DATE_FORMAT(x,'%w')——MySQL 的 %w 是 0(周一)~6(周日)，会偏。
    - 其余 strftime(fmt, x) 通用格式（%Y-%m-%d 等）MySQL DATE_FORMAT 兼容。
    """
    # 1) %w 特例先转，避免被通用规则吃掉
    sql = re.sub(
        r"strftime\(\s*'%w'\s*,\s*([^()]+?)\s*\)",
        r"(DAYOFWEEK(\1) - 1)",
        sql,
        flags=re.I,
    )
    # 2) 通用 strftime(fmt, arg) → DATE_FORMAT(arg, fmt)
    sql = re.sub(
        r"strftime\(\s*('[^']*')\s*,\s*([^()]+?)\s*\)",
        r"DATE_FORMAT(\2, \1)",
        sql,
        flags=re.I,
    )
    # 3) date('now') / datetime('now')
    sql = re.sub(r"\bdate\(\s*'now'\s*\)", "CURDATE()", sql, flags=re.I)
    sql = re.sub(r"\bdatetime\(\s*'now'\s*\)", "NOW()", sql, flags=re.I)
    return sql


# 这些关键字出现在派生表右括号之后时，说明后面没有别名（是下一条子句的开头）
_NOT_ALIAS = {
    "WHERE", "GROUP", "ORDER", "LIMIT", "UNION", "ON", "AND", "OR", "HAVING",
    "LEFT", "RIGHT", "INNER", "OUTER", "CROSS", "FULL", "JOIN", "FROM",
    "SELECT", "INTO", "VALUES", "WITH", "WINDOW", "USING", "NATURAL",
}


def _alias_derived_tables(sql: str) -> str:
    """MySQL 强制派生表必须有别名，SQLite 不要求；给缺失的补上 AS _sqN。

    已有别名（紧跟 AS 或标识符且非关键字）的不改动。只处理 FROM ( / JOIN ( 形式，
    不碰 IN ( / EXISTS ( 等非派生表子查询。
    """
    edits: list[tuple[int, str]] = []
    counter = 0
    for m in re.finditer(r"\b(?:FROM|JOIN)\s*\(", sql, re.IGNORECASE):
        open_paren = m.end() - 1  # '(' 的位置
        depth = 0
        j = open_paren
        while j < len(sql):
            ch = sql[j]
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    break
            j += 1
        if j >= len(sql):
            continue  # 括号不匹配，跳过让真正执行时报错
        close_paren = j
        # 跳过右括号后的空白
        k = close_paren + 1
        while k < len(sql) and sql[k] in " \t\r\n":
            k += 1
        rest = sql[k:]
        mm = re.match(r"(AS\b|[A-Za-z_][A-Za-z0-9_]*)", rest)
        if mm:
            tok = mm.group(1).upper()
            if tok == "AS" or tok not in _NOT_ALIAS:
                continue  # 已有别名
        edits.append((close_paren + 1, f" AS _sq{counter}"))
        counter += 1
    for pos, txt in sorted(edits, reverse=True):
        sql = sql[:pos] + txt + sql[pos:]
    return sql


def translate_sql(sql: str) -> str:
    """sqlite3 占位符 → pymysql；兼容少量 SQLite 写法。"""
    # 先转日期函数（此时 SQL 里的 % 还未被转义，格式串保持原样）
    sql = _translate_date_funcs(sql)
    # 给未起别名的派生表补别名（MySQL 强制要求）
    sql = _alias_derived_tables(sql)
    # pymysql 会把 % 当格式符，再转义 SQL 里原有的 %（如 LIKE 'dwd_%'、DATE_FORMAT 的 %Y）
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
