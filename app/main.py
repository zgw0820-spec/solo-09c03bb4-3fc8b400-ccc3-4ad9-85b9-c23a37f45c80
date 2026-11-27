"""网关日志分区运维台（FastAPI + PostgreSQL 16）

核心机制：
- 摘除旧月用 ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY（两阶段）：
  第一阶段只拿父表 SHARE UPDATE EXCLUSIVE 锁，把分区标记为“待完成”
  (pg_inherits.inhdetachpending=true) 并提交——此后新查询即不再路由到该分区，
  但目录上仍挂接；第二阶段等待引用旧分区的老快照消失后，才真正删除目录行。
  父表锁不冲突读写，因此长查询拖住第二阶段时，本月日志照常写入。
- 待完成状态下重试走 DETACH ... FINALIZE（单事务原子完成第二阶段）；
  已摘下则直接返回，不再执行任何 SQL（幂等）。
- 本应用不保存任何分区状态，页面展示的 挂接中/待完成/已摘下 完全来自数据库
  系统目录，操作中断或服务重启后依然准确。

实测踩过的坑（本代码已规避，详见 README）：
1. 杀掉发起 DETACH CONCURRENTLY 的客户端（如重启服务）不会取消服务端
   第二阶段等待（PG 默认 client_connection_check_interval=0），快照条件
   满足后摘除仍会在服务端完成——所以重启后必须以目录状态为准。
2. FINALIZE 期间会对被摘分区持 ACCESS EXCLUSIVE 锁并等待老快照；任何
   “先持快照、再请求该分区锁”的事务（哪怕只是 pg_get_expr(relpartbound)
   或 count(*) 查该分区）都会与它形成死锁，且 FINALIZE 会自我了断。
   因此轮询接口一律不打开分区表：边界取自注册表；行数统计改为后台异步、
   每实例最多 2 条并发，每条在独立事务里把 statement_timeout 与
   lock_timeout 都限制在 800ms（含等锁，小于 deadlock_timeout=1s），
   拿不到锁就退让显示「—」，保证退让的永远是我们。
"""
import os
import re
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import psycopg
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from psycopg import sql
from psycopg.rows import dict_row
from pydantic import BaseModel

DB_DSN = os.environ.get("DATABASE_URL", "postgresql://ops:ops@localhost:5432/gateway")
PARENT = "gateway_logs"
REGISTRY = "partition_registry"
MONTH_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
# 轮询/查询连接的锁等待上限：必须小于 deadlock_timeout(默认1s)，
# 保证与 FINALIZE 竞争时永远是我们退让，摘除作业绝不当死锁牺牲品。
POLL_LOCK_TIMEOUT_MS = 800
# 异步行数统计：每个服务实例最多两条并发，每条（含等锁）最多 800ms。
# 同样必须小于 deadlock_timeout，避免拖住 FINALIZE 摘除。
ROW_COUNT_TIMEOUT_MS = int(os.environ.get("ROW_COUNT_TIMEOUT_MS", "800"))
ROW_COUNT_MAX_CONCURRENCY = int(os.environ.get("ROW_COUNT_MAX_CONCURRENCY", "2"))
# 成功结果在这个窗口内视为新鲜，不必重复统计；过期后仍可先展示旧值，
# 同时后台重算。失败/超时/表被锁则立即置空，页面显示“—”。
ROW_COUNT_TTL_S = float(os.environ.get("ROW_COUNT_TTL_S", "2.0"))
ROW_COUNT_APP_NAME = "row_count_job"


# ---------------------------------------------------------------- 基础工具

def connect(autocommit: bool = True):
    """默认 autocommit：每条语句独立事务，避免持快照跨语句带来死锁风险。"""
    return psycopg.connect(DB_DSN, autocommit=autocommit, row_factory=dict_row)


def connect_txn():
    """需要显式多语句事务的场景（模拟长查询）。"""
    return psycopg.connect(DB_DSN, autocommit=False, row_factory=dict_row)


def check_month(month: str) -> str:
    if not MONTH_RE.match(month or ""):
        raise HTTPException(400, f"月份格式非法: {month!r}，应为 YYYY-MM")
    return month


def part_name(month: str) -> str:
    return f"{PARENT}_{month.replace('-', '_')}"


def month_of(part: str) -> str:
    return part[len(PARENT) + 1:].replace("_", "-")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ---------------------------------------------------------------- 目录状态（唯一事实来源）

def partition_state(c, month: str) -> str:
    """attached / pending / detached / missing，完全由系统目录推导。"""
    name = part_name(month)
    row = c.execute(
        """
        SELECT i.inhdetachpending AS pending
        FROM pg_inherits i
        JOIN pg_class c  ON c.oid = i.inhrelid
        JOIN pg_class p  ON p.oid = i.inhparent
        JOIN pg_namespace n ON n.oid = p.relnamespace
        WHERE p.relname = %s AND c.relname = %s AND n.nspname = 'public'
        """,
        (PARENT, name),
    ).fetchone()
    if row:
        return "pending" if row["pending"] else "attached"
    exists = c.execute("SELECT to_regclass(%s) AS t", (f"public.{name}",)).fetchone()["t"]
    return "detached" if exists else "missing"


# 查询目录时顺带判断“是否被 ACCESS EXCLUSIVE 锁住”：行数统计只需要
# ACCESS SHARE 锁，只与 ACCESS EXCLUSIVE 冲突；排队中的 ACCESS EXCLUSIVE
# 请求也会把后来的 ACCESS SHARE 顶在队列后面。提前识别可让页面立刻显示
# “—”，并把宝贵的统计名额留给其他月份。pg_locks 同样是系统目录，不碰月表。
# 已授予和正在排队的 ACCESS EXCLUSIVE 都算：后者同样会让新统计排队。
_BLOCKED_JOIN = """
    LEFT JOIN (
        SELECT relation
        FROM pg_locks
        WHERE locktype = 'relation' AND mode = 'AccessExclusiveLock'
          AND relation IS NOT NULL
          AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
        GROUP BY relation
    ) ax ON ax.relation = c.oid
"""


def fetch_partitions(c):
    """仍挂接在父表上的分区（含待完成）。只读系统目录，绝不打开分区表。

    注意：不要用 pg_get_expr(relpartbound) 取边界——它会打开分区关系
    （AccessShareLock），与摘除操作的 ACCESS EXCLUSIVE 锁形成死锁。
    边界改从注册表取。
    """
    return c.execute(
        f"""
        SELECT c.relname AS name, c.oid, c.relfilenode,
               i.inhdetachpending AS pending,
               (ax.relation IS NOT NULL) AS blocked
        FROM pg_inherits i
        JOIN pg_class c  ON c.oid = i.inhrelid
        JOIN pg_class p  ON p.oid = i.inhparent
        JOIN pg_namespace n ON n.oid = p.relnamespace
        {_BLOCKED_JOIN}
        WHERE p.relname = %s AND n.nspname = 'public'
        ORDER BY c.relname
        """,
        (PARENT,),
    ).fetchall()


def fetch_archives(c):
    """已摘下、仍以独立表存在的月表（只读目录）。"""
    like = PARENT.replace("_", "\\_") + "\\_%"
    return c.execute(
        f"""
        SELECT c.relname AS name, c.oid, c.relfilenode,
               (ax.relation IS NOT NULL) AS blocked
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        {_BLOCKED_JOIN}
        WHERE n.nspname = 'public' AND c.relkind = 'r'
          AND c.relname LIKE %s
          AND NOT EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhrelid = c.oid)
        ORDER BY c.relname
        """,
        (like,),
    ).fetchall()


def fetch_registry(c) -> dict:
    """注册表：month -> 边界字符串（用于展示和复位）。"""
    rows = c.execute(
        f"SELECT month, lower_bound, upper_bound FROM {REGISTRY}"
    ).fetchall()
    return {
        r["month"]: {
            "bounds": f"FOR VALUES FROM ('{r['lower_bound'].isoformat()}') "
                      f"TO ('{r['upper_bound'].isoformat()}')",
            "lower": r["lower_bound"], "upper": r["upper_bound"],
        }
        for r in rows
    }


# ---------------------------------------------------------------- 异步行数统计
#
# 页面状态只读系统目录，绝不等待行数。行数由后台线程池补算：
# - 每个服务实例最多 ROW_COUNT_MAX_CONCURRENCY(=2) 条并发；
# - 每条语句 statement_timeout/lock_timeout 均为 800ms（等锁时间也计入），
#   小于 deadlock_timeout(1s)，与 FINALIZE 竞争时永远是我们退让；
# - 同一张表在查或排队时只保留一个任务（按 (表名, 表身份) 去重）；
# - 缓存键带上 (oid, relfilenode)：月表被删、按同名补建后，旧表结果不会
#   回填到新表；
# - 某月超时/失败只影响它自己，其他月份照常计算。

class _RowCountEntry:
    __slots__ = ("ident", "rows", "status", "captured_at")

    def __init__(self, ident, rows, status, captured_at):
        self.ident = ident
        self.rows = rows
        self.status = status          # ok / blocked / timeout / error / missing
        self.captured_at = captured_at


_ROW_COUNT_LOCK = threading.Lock()
_ROW_COUNT_CACHE: dict[str, _RowCountEntry] = {}
# 正在查/排队的任务：表名 -> 发起时的表身份 (oid, relfilenode)
_ROW_COUNT_INFLIGHT: dict[str, tuple[int, int]] = {}
# 目录中当前认到的表身份：旧任务回写前比对，防止其覆盖同名新表的结果
_ROW_COUNT_LIVE: dict[str, tuple[int, int]] = {}
_ROW_COUNT_POOL = ThreadPoolExecutor(
    max_workers=max(1, ROW_COUNT_MAX_CONCURRENCY),
    thread_name_prefix="row-count",
)


def _set_budget(c, deadline: float):
    """把本事务剩余时间设为 statement_timeout 与 lock_timeout（单次往返）。

    两者都限制在 800ms 以内且不断缩短，保证一条行数查询（含等锁）不会
    超过 ROW_COUNT_TIMEOUT_MS，也远小于 deadlock_timeout(1s)。
    """
    budget_ms = max(1, int((deadline - time.monotonic()) * 1000))
    c.execute("SELECT set_config('statement_timeout', %s, true),"
              "       set_config('lock_timeout', %s, true)",
              (f"{budget_ms}ms", f"{budget_ms}ms"))


def _lookup_ident(c, name: str):
    row = c.execute(
        """
        SELECT c.oid, c.relfilenode
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'public' AND c.relname = %s AND c.relkind = 'r'
        """,
        (name,),
    ).fetchone()
    return None if not row else (row["oid"], row["relfilenode"])


def _row_count_worker(name: str, ident: tuple[int, int]):
    """在独立连接上统计一张表的行数，任何失败都只影响本表。

    单条查询总时限 = ROW_COUNT_TIMEOUT_MS(=800ms)，含等锁时间：每个语句前
    按剩余预算重设 statement_timeout/lock_timeout。统计前后各核对一次
    (oid, relfilenode)，月表被删除并按原名补建时旧任务的结果直接作废。
    """
    rows, status = None, "error"
    c = None
    try:
        deadline = time.monotonic() + ROW_COUNT_TIMEOUT_MS / 1000.0
        c = psycopg.connect(
            DB_DSN, autocommit=False, row_factory=dict_row,
            application_name=ROW_COUNT_APP_NAME, connect_timeout=1,
        )
        _set_budget(c, deadline)
        pre = _lookup_ident(c, name)
        if pre != ident:
            status = "stale"       # 排队期间表已消失/重建，不统计、不写缓存
        else:
            _set_budget(c, deadline)
            row = c.execute(
                sql.SQL("SELECT count(*) AS n FROM {}").format(sql.Identifier(name))
            ).fetchone()
            _set_budget(c, deadline)
            if _lookup_ident(c, name) != ident:
                status = "stale"   # 统计期间表被删除/同名重建，丢弃结果
            else:
                rows, status = row["n"], "ok"
        c.rollback()
    except psycopg.errors.LockNotAvailable:
        status = "blocked"
    except psycopg.errors.QueryCanceled:
        status = "timeout"
    except psycopg.errors.UndefinedTable:
        status = "missing"
    except Exception:
        status = "error"
    finally:
        if c is not None:
            try:
                c.close()
            except Exception:
                pass
        with _ROW_COUNT_LOCK:
            if _ROW_COUNT_INFLIGHT.get(name) == ident:
                del _ROW_COUNT_INFLIGHT[name]
            # 仅当结果对应目录中当前的这张表时才写入缓存：
            # 旧任务晚到时不覆盖同名新表，目录尚未认到的身份也不写。
            if status != "stale" and _ROW_COUNT_LIVE.get(name) == ident:
                _ROW_COUNT_CACHE[name] = _RowCountEntry(
                    ident, rows, status, time.monotonic()
                )


def _submit_locked(name: str, ident: tuple[int, int]):
    """调用方须持有 _ROW_COUNT_LOCK。同一张表（同一身份）只保留一个任务。

    以 (表名, 身份) 去重：同表重复刷新不会叠加；而删表后同名补建属于
    另一张表，可以立刻为新表安排统计（旧任务的结果会因身份不符被丢弃）。
    """
    if _ROW_COUNT_INFLIGHT.get(name) == ident:
        return
    _ROW_COUNT_INFLIGHT[name] = ident
    try:
        _ROW_COUNT_POOL.submit(_row_count_worker, name, ident)
    except Exception:
        _ROW_COUNT_INFLIGHT.pop(name, None)


def row_counts_for(targets):
    """非阻塞地取得行数。

    targets: [(表名, (oid, relfilenode), blocked)]，blocked 表示系统目录显示
    该表正被 ACCESS EXCLUSIVE 锁占用（统计必然等锁），此时显示「—」且不浪费
    并发名额去排队。缓存结果新鲜就直接用；过期则先展示旧值并在后台重算。
    """
    now = time.monotonic()
    live = {name: ident for name, ident, _ in targets}
    out = {}
    with _ROW_COUNT_LOCK:
        # 记录目录当前认到的表身份，供后台任务回写前比对
        _ROW_COUNT_LIVE.clear()
        _ROW_COUNT_LIVE.update(live)
        # 删除已不存在或身份已变的缓存（删表/同名重建后绝不回填旧值）
        for name in list(_ROW_COUNT_CACHE):
            if name not in live or _ROW_COUNT_CACHE[name].ident != live[name]:
                del _ROW_COUNT_CACHE[name]
        for name, ident, blocked in targets:
            e = _ROW_COUNT_CACHE.get(name)
            if blocked:
                out[name] = None
                if e is not None:
                    # 锁期间数据可能变化，标记过期：锁释放后的刷新立即重算
                    e.captured_at = 0.0
                continue
            out[name] = e.rows if (e is not None and e.status == "ok") else None
            need = e is None or e.status != "ok" or (now - e.captured_at) > ROW_COUNT_TTL_S
            if need:
                _submit_locked(name, ident)
    return out


def ensure_current_partition(c):
    """保证本月分区存在（跨月重启/长跑时兜底）。autocommit 连接上逐条提交。"""
    row = c.execute(
        "SELECT date_trunc('month', now()) AS s, "
        "(date_trunc('month', now()) + interval '1 month')::timestamptz AS u"
    ).fetchone()
    s, u = row["s"], row["u"]
    name = "gateway_logs_" + s.strftime("%Y_%m")
    c.execute(
        f'CREATE TABLE IF NOT EXISTS "{name}" PARTITION OF {PARENT} '
        f"FOR VALUES FROM ('{s.isoformat()}') TO ('{u.isoformat()}')"
    )
    c.execute(
        f"INSERT INTO {REGISTRY} (month, lower_bound, upper_bound, seeded) "
        f"VALUES ('{s.strftime('%Y-%m')}', '{s.isoformat()}', '{u.isoformat()}', false) "
        "ON CONFLICT (month) DO NOTHING"
    )


# ---------------------------------------------------------------- 作业登记（仅内存，重启即清；状态以数据库为准）

JOBS: dict = {}
JOBS_LOCK = threading.Lock()


def new_job(kind: str, title: str) -> str:
    jid = uuid.uuid4().hex[:8]
    with JOBS_LOCK:
        JOBS[jid] = {
            "id": jid, "kind": kind, "title": title,
            "status": "queued", "detail": "", "pid": None,
            "started_at": now_iso(), "finished_at": None,
        }
    return jid


def set_job(jid: str, **fields):
    with JOBS_LOCK:
        if jid in JOBS:
            JOBS[jid].update(fields)
            if fields.get("status") in ("done", "error", "cancelled"):
                JOBS[jid]["finished_at"] = now_iso()


def job_list():
    with JOBS_LOCK:
        return sorted(JOBS.values(), key=lambda j: j["started_at"], reverse=True)[:20]


def running_job(kind: str):
    with JOBS_LOCK:
        return [j for j in JOBS.values() if j["kind"] == kind and j["status"] in ("queued", "running")]


# ---------------------------------------------------------------- 后台：摘除 / 长查询

def detach_worker(jid: str, month: str):
    name = part_name(month)
    try:
        c = psycopg.connect(DB_DSN, autocommit=True, row_factory=dict_row)
        c.execute("SET application_name = 'detach_job'")
        st = partition_state(c, month)
        if st == "detached":
            set_job(jid, status="done", detail="已摘下，重复请求未执行任何 SQL")
            return
        if st == "pending":
            sql = f'ALTER TABLE {PARENT} DETACH PARTITION "{name}" FINALIZE'
        elif st == "attached":
            sql = f'ALTER TABLE {PARENT} DETACH PARTITION "{name}" CONCURRENTLY'
        else:
            set_job(jid, status="error", detail=f"分区不存在: {name}")
            return
        set_job(jid, status="running", detail=f"执行: {sql}")
        c.execute(sql)  # 第二阶段会等待旧快照；期间父表读写不受阻
        set_job(jid, status="done", detail=f"{sql} → 当前状态 {partition_state(c, month)}")
        c.close()
    except Exception as e:  # 连接被杀/取消/死锁退让等：目录状态保持 pending，可重试
        set_job(jid, status="error", detail=str(e).strip())


def long_query_worker(jid: str, seconds: int):
    """模拟旧月长查询：REPEATABLE READ 快照 + pg_sleep，持有快照期间会拖住摘除的第二阶段。"""
    c = None
    try:
        c = connect_txn()
        c.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        c.execute("SET application_name = 'long_query_sim'")
        row = c.execute(f"SELECT count(*) AS n FROM {PARENT}").fetchone()
        set_job(jid, status="running", pid=c.info.backend_pid,
                detail=f"快照已建立（父表可见 {row['n']} 行），pg_sleep({seconds}) 中")
        c.execute("SELECT pg_sleep(%s)", (seconds,))
        c.commit()
        set_job(jid, status="done", detail="长查询正常结束")
    except Exception as e:
        msg = str(e).strip()
        status = "cancelled" if "cancel" in msg.lower() else "error"
        set_job(jid, status=status, detail=msg)
    finally:
        if c is not None:
            c.close()


# ---------------------------------------------------------------- 应用生命周期

def wait_for_db():
    deadline = time.time() + 90
    while True:
        try:
            with connect() as c:
                if c.execute("SELECT to_regclass('public.gateway_logs') AS t").fetchone()["t"]:
                    return
        except Exception:
            pass
        if time.time() > deadline:
            raise RuntimeError("等待数据库就绪超时")
        time.sleep(1)


@asynccontextmanager
async def lifespan(app: FastAPI):
    wait_for_db()
    with connect() as c:
        ensure_current_partition(c)
    try:
        yield
    finally:
        # 退出时不再接收新统计；在跑的（≤800ms）自行结束，不阻塞关停
        _ROW_COUNT_POOL.shutdown(wait=False, cancel_futures=True)


app = FastAPI(title="网关日志分区运维台", lifespan=lifespan)


# ---------------------------------------------------------------- API

@app.get("/", response_class=FileResponse)
def index():
    return FileResponse(os.path.join(BASE_DIR, "static", "index.html"))


@app.get("/api/health")
def health():
    with connect() as c:
        c.execute("SELECT 1")
    return {"ok": True}


@app.get("/api/state")
def state():
    # 目录与注册表：普通连接（只读目录，不碰分区表，绝不会与摘除死锁）
    with connect() as c:
        registry = fetch_registry(c)
        parts = fetch_partitions(c)
        archives = fetch_archives(c)
        activity = c.execute(
            """
            SELECT pid, application_name AS app, state,
                   wait_event_type AS wait_type, wait_event AS wait,
                   EXTRACT(EPOCH FROM now() - xact_start)::int AS xact_age_s,
                   left(query, 72) AS query
            FROM pg_stat_activity
            WHERE application_name IN ('long_query_sim', 'detach_job', 'lock_demo')
            ORDER BY application_name
            """
        ).fetchall()
    # 行数：后台补算，接口绝不等待；被 ACCESS EXCLUSIVE 锁住的表直接显示「—」
    targets = [
        (p["name"], (p["oid"], p["relfilenode"]), bool(p["blocked"]))
        for p in parts
    ] + [
        (a["name"], (a["oid"], a["relfilenode"]), bool(a["blocked"]))
        for a in archives
    ]
    counts = row_counts_for(targets)
    return {
        "now": now_iso(), "parent": PARENT,
        "partitions": [{
            "name": p["name"], "month": month_of(p["name"]),
            "bounds": registry.get(month_of(p["name"]), {}).get("bounds", ""),
            "state": "pending" if p["pending"] else "attached",
            "rows": counts.get(p["name"]),
            "blocked": bool(p["blocked"]),
        } for p in parts],
        "archives": [{
            "name": a["name"], "month": month_of(a["name"]),
            "state": "detached", "rows": counts.get(a["name"]),
            "blocked": bool(a["blocked"]),
        } for a in archives],
        "jobs": job_list(), "activity": activity,
    }


@app.post("/api/detach/{month}")
def detach(month: str):
    check_month(month)
    with connect() as c:
        st = partition_state(c, month)
    if st == "missing":
        raise HTTPException(404, f"分区 {part_name(month)} 不存在")
    if st == "detached":
        return {"executed": False, "state": st,
                "message": f"{part_name(month)} 已摘下，不再执行"}
    if running_job("detach"):
        raise HTTPException(409, "已有摘除作业进行中，稍后再试")
    jid = new_job("detach", f"摘除 {part_name(month)}（当前 {st}）")
    threading.Thread(target=detach_worker, args=(jid, month), daemon=True).start()
    return {"executed": True, "job_id": jid, "state": st,
            "message": "已发起摘除，轮询 /api/state 查看进度"}


class GenReq(BaseModel):
    count: int = 200


@app.post("/api/logs/generate")
def generate(req: GenReq):
    count = max(1, min(req.count, 100000))
    t0 = time.time()
    with connect() as c:
        ensure_current_partition(c)
        c.execute(
            """
            INSERT INTO gateway_logs (ts, gateway, level, message)
            SELECT now() - (random() * interval '10 minutes'),
                   'gw-' || (i %% 4),
                   (ARRAY['INFO','WARN','ERROR'])[1 + i %% 3],
                   'live log ' || i
            FROM generate_series(1, %s) AS i
            """,
            (count,),
        )
    return {"inserted": count, "elapsed_ms": round((time.time() - t0) * 1000, 1)}


@app.get("/api/logs/online")
def online(limit: int = 20):
    """在线查询：只查父表（规划器只展开仍挂接的分区，待完成/已摘下的不含）。"""
    limit = max(1, min(limit, 200))
    with connect() as c:
        total = c.execute(f"SELECT count(*) AS n FROM {PARENT}").fetchone()["n"]
        rows = c.execute(
            f"SELECT id, ts, gateway, level, message FROM {PARENT} "
            "ORDER BY ts DESC LIMIT %s", (limit,),
        ).fetchall()
    return {"table": PARENT, "total": total, "rows": rows}


@app.get("/api/logs/archive/{month}")
def archive(month: str, limit: int = 20):
    """归档查询：直接查某个月的物理表（无论挂接、待完成还是已摘下）。"""
    check_month(month)
    limit = max(1, min(limit, 200))
    name = part_name(month)
    try:
        with connect() as c:
            c.execute(f"SET lock_timeout = '{POLL_LOCK_TIMEOUT_MS}ms'")
            st = partition_state(c, month)
            if st == "missing":
                raise HTTPException(404, f"月表 {name} 不存在")
            total = c.execute(f'SELECT count(*) AS n FROM "{name}"').fetchone()["n"]
            rows = c.execute(
                f'SELECT id, ts, gateway, level, message FROM "{name}" '
                "ORDER BY ts DESC LIMIT %s", (limit,),
            ).fetchall()
    except psycopg.errors.LockNotAvailable:
        raise HTTPException(409, f"月表 {name} 正被其他操作锁定（如摘除/演练锁），请稍后重试")
    return {"table": name, "state": st, "total": total, "rows": rows}


class LongQueryReq(BaseModel):
    seconds: int = 120


@app.post("/api/simulate/long-query")
def long_query(req: LongQueryReq):
    seconds = max(1, min(req.seconds, 3600))
    if running_job("long_query"):
        raise HTTPException(409, "已有模拟长查询在跑")
    jid = new_job("long_query", f"模拟旧月长查询 {seconds}s")
    threading.Thread(target=long_query_worker, args=(jid, seconds), daemon=True).start()
    return {"job_id": jid, "seconds": seconds}


@app.post("/api/simulate/long-query/cancel")
def cancel_long_query():
    """按 application_name 取消长查询后端。

    服务重启后内存作业记录丢失，但被杀客户端的服务端后端可能仍作为
    “僵尸会话”在跑（PG 默认 client_connection_check_interval=0），
    因此直接以 pg_stat_activity 为准查找并取消。
    """
    with connect() as c:
        rows = c.execute(
            "SELECT pid, pg_cancel_backend(pid) AS ok FROM pg_stat_activity "
            "WHERE application_name = 'long_query_sim' AND pid <> pg_backend_pid()"
        ).fetchall()
    return {"cancelled": sum(1 for r in rows if r["ok"])}


class LockDemoReq(BaseModel):
    seconds: int = 30
    month: str | None = None


def lock_demo_worker(jid: str, month: str, seconds: int):
    """演示：像在线维护那样对旧月表持 ACCESS EXCLUSIVE 锁。

    仅用于在本机演示“锁住旧月表时刷新页面”：行数统计需要 ACCESS SHARE，
    与它冲突；页面应立刻显示「—」并保持目录状态可见，而不是卡住。
    """
    name = part_name(month)
    c = None
    try:
        c = connect_txn()
        c.execute("SET application_name = 'lock_demo'")
        c.execute(
            sql.SQL("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE").format(
                sql.Identifier(name))
        )
        set_job(jid, status="running", pid=c.info.backend_pid,
                detail=f"已锁住 {name}（ACCESS EXCLUSIVE）{seconds}s")
        c.execute("SELECT pg_sleep(%s)", (seconds,))
        c.commit()
        set_job(jid, status="done", detail=f"{name} 锁已释放")
    except Exception as e:
        msg = str(e).strip()
        status = "cancelled" if "cancel" in msg.lower() else "error"
        set_job(jid, status=status, detail=msg)
    finally:
        if c is not None:
            c.close()


@app.post("/api/simulate/table-lock")
def simulate_table_lock(req: LockDemoReq):
    check_month(req.month or "")
    seconds = max(1, min(req.seconds, 3600))
    month = req.month
    if partition_state_with_new_conn(month) == "missing":
        raise HTTPException(404, f"月表 {part_name(month)} 不存在")
    if running_job("lock_demo"):
        raise HTTPException(409, "已有锁定演练进行中")
    jid = new_job("lock_demo", f"锁住 {part_name(month)} {seconds}s")
    threading.Thread(target=lock_demo_worker, args=(jid, month, seconds), daemon=True).start()
    return {"job_id": jid, "month": month, "seconds": seconds}


def partition_state_with_new_conn(month: str) -> str:
    with connect() as c:
        return partition_state(c, month)


@app.post("/api/simulate/table-lock/cancel")
def cancel_table_lock():
    with connect() as c:
        rows = c.execute(
            "SELECT pid, pg_cancel_backend(pid) AS ok FROM pg_stat_activity "
            "WHERE application_name = 'lock_demo' AND pid <> pg_backend_pid()"
        ).fetchall()
    return {"cancelled": sum(1 for r in rows if r["ok"])}


@app.post("/api/simulate/recreate/{month}")
def simulate_recreate(month: str):
    """演示“月表被删并按原名补建”：删掉已摘下的物理月表，再建一张同名的空表。

    仅允许对已摘下（归档）月份执行，避免误删仍挂接的数据。补建后的新表
    (oid, relfilenode) 与旧表不同，行数统计会重新计算，绝不回填旧值。
    """
    check_month(month)
    name = part_name(month)
    with connect() as c:
        st = partition_state(c, month)
        if st != "detached":
            raise HTTPException(409, f"仅支持已摘下的月表（当前 {st}），请先摘除")
        c.execute(sql.SQL("DROP TABLE {}").format(sql.Identifier(name)))
        c.execute(
            sql.SQL(
                "CREATE TABLE {} ("
                "id bigint GENERATED ALWAYS AS IDENTITY, "
                "ts timestamptz NOT NULL, gateway text NOT NULL, "
                "level text NOT NULL, message text NOT NULL, "
                "PRIMARY KEY (ts, id))"
            ).format(sql.Identifier(name))
        )
    return {"recreated": name, "rows_expected": 0}


@app.post("/api/reset")
def reset():
    """把注册表中已摘下的月份重新挂接回去（演示复位用）。有待完成摘除时拒绝。"""
    with connect() as c:
        pend = [p["name"] for p in fetch_partitions(c) if p["pending"]]
        if pend:
            raise HTTPException(409, "存在待完成摘除: " + ", ".join(pend) +
                                "，请先重试完成（FINALIZE）再复位")
        registry = fetch_registry(c)
        reattached, recreated = [], []
        for month in sorted(registry):
            name, st = part_name(month), partition_state(c, month)
            lo = registry[month]["lower"].isoformat()
            up = registry[month]["upper"].isoformat()
            if st == "detached":
                c.execute(f'ALTER TABLE {PARENT} ATTACH PARTITION "{name}" '
                          f"FOR VALUES FROM ('{lo}') TO ('{up}')")
                reattached.append(name)
            elif st == "missing":
                c.execute(f'CREATE TABLE "{name}" PARTITION OF {PARENT} '
                          f"FOR VALUES FROM ('{lo}') TO ('{up}')")
                recreated.append(name)
    return {"reattached": reattached, "recreated": recreated}
