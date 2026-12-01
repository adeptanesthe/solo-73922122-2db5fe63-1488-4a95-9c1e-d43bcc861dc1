"""代币金库离线演练 —— 账务核心（仅依赖 Python 标准库）。

设计约定
========
1. 金额、份额全部使用各自的最小单位，全程整数；不使用浮点。
2. 封批价格不是存成一个数，而是以「封批前净资产 / 封批前总份额」的分数
   (price_nav / price_shares) 原样保存，任何应付额都按
   floor(累计份额 * 净资产 / 总份额) 现场重算，避免小数误差。
3. 全局只维护一个已兑付份额游标 redeem_global（账务状态单行）。订单按 FIFO
   排队，登记顺序即队首顺序；订单不单独记账，账务数据量与批内申请笔数无关：
   每封一批只新增 1 行 batch 记录、更新 1 行 vault_state；领取/复投时新增
   1 行 claim 流水（领取/复投是批后动作，不属于封批账务）。
4. 任一订单在某批中的应付额 = 办理该单之后的累计应付 − 办理该单之前的累计应付。
   累计应付只在“本批累计兑付份额”这一条序列（零点为批起点）上 floor 一次，
   单内不二次 floor；故各单应付之和恒等于整批应付，floor 零头归本批最后触达单。
   全局兑付游标停在末单中间时，该单未兑份额自然继续排在队首。

复投（reinvest）
================
「已划出而尚未领走」的待领款可以直接转回净资产申购金库份额，运营员在订单页
填写复投金额与最低份额（均为最小单位正整数）。入账前账面为
(nav_before, shares_before)，铸得份额按需求口径：

    minted = floor(shares_before * 复投金额 / nav_before)

账务效果：待领款余额 -= 金额；净资产 += 金额；总份额 += minted。
新份额通过**追加一条 source='reinvest' 的订单**排到原登记入口的队尾
（位置 = max(兑付游标, 现有订单最大末端)），之后照常参与封批赎回；
该新单初始待领金额为 0（新份额尚未被赎回，没有应付）。

失败（净资产/总份额为零、待领款不足、铸得为 0 或低于最低份额、单号冲突）
一律抛 LedgerError 并回滚，待领款、订单待领、净资产、总份额全部原样退回。

并发：复投需要跨批扫描各订单的待领款（旧批按各自批内锁价重算），
这一“核算”在 WAL 只读快照里完成，不持有写锁；只有最后入账才用
BEGIN IMMEDIATE 短事务，并在事务内用版本号复核快照。因此核算期间
其他窗口仍可封批和领款；若期间账面变化，复投自动重算重试。
"""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Iterator


class LedgerError(Exception):
    """业务校验失败（调用方应当原样把消息展示给操作员）。"""


class _ReinvestRetry(Exception):
    """内部信号：复投快照已被其他写事务更新，需要重算。"""


SCHEMA = """
CREATE TABLE IF NOT EXISTS vault_state (
    id                INTEGER PRIMARY KEY CHECK (id = 1),
    init_nav          INTEGER NOT NULL,   -- 期初净资产（金额最小单位）
    init_shares       INTEGER NOT NULL,   -- 期初总份额（份额最小单位）
    nav               INTEGER NOT NULL,   -- 当前净资产
    total_shares      INTEGER NOT NULL,   -- 当前有效总份额（已兑份额已注销）
    redeem_global     INTEGER NOT NULL,   -- 全局累计已兑付份额游标
    payable_balance   INTEGER NOT NULL    -- 已划出但尚未被领取的应付款
);

CREATE TABLE IF NOT EXISTS redemption_orders (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    order_no      TEXT NOT NULL UNIQUE,
    locked_shares INTEGER NOT NULL,           -- 登记的已锁份额（复投新单为铸得份额）
    start_share   INTEGER NOT NULL,           -- 队列起始全局份额位置
    end_share     INTEGER NOT NULL,           -- 队列结束全局份额位置（不含）
    source        TEXT NOT NULL DEFAULT 'register',  -- register | reinvest
    reinvest_of   INTEGER REFERENCES redemption_orders(id),  -- 复投扣款来源单
    created_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sealed_batches (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_no        TEXT NOT NULL UNIQUE,
    seq             INTEGER NOT NULL,
    cash_cap        INTEGER NOT NULL,         -- 本批现金上限
    price_nav       INTEGER NOT NULL,         -- 锁价分子：封批前净资产
    price_shares    INTEGER NOT NULL,         -- 锁价分母：封批前总份额
    start_global    INTEGER NOT NULL,         -- 本批兑付前的全局游标
    end_global      INTEGER NOT NULL,         -- 本批兑付后的全局游标
    payable         INTEGER NOT NULL,         -- 本批整批应付（向下取整结果）
    nav_after       INTEGER NOT NULL,         -- 划款后的净资产
    shares_after    INTEGER NOT NULL,         -- 注销后的总份额
    created_at      TEXT NOT NULL
);

-- 领取与复投共用一张流水表，按 id 即入账顺序：kind='claim' 表示领走现金，
-- kind='reinvest' 表示转回净资产申购份额。表名沿用 claims 以兼容旧账。
CREATE TABLE IF NOT EXISTS claims (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id     INTEGER NOT NULL REFERENCES redemption_orders(id),
    amount       INTEGER NOT NULL,
    kind         TEXT NOT NULL DEFAULT 'claim',
    minted       INTEGER NOT NULL DEFAULT 0,   -- 复投铸得份额（领取为 0）
    new_order_id INTEGER REFERENCES redemption_orders(id),
    price_nav    INTEGER NOT NULL DEFAULT 0,   -- 复投入账前净资产（领取为 0）
    price_shares INTEGER NOT NULL DEFAULT 0,   -- 复投入账前总份额（领取为 0）
    created_at   TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_orders_queue
    ON redemption_orders(start_share);
CREATE INDEX IF NOT EXISTS idx_claims_order
    ON claims(order_id);
"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _add_column_if_missing(conn: sqlite3.Connection, table: str, name: str,
                           ddl: str) -> None:
    have = {r["name"] for r in conn.execute(f"PRAGMA table_info({table})")}
    if name in have:
        return
    try:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {ddl}")
    except sqlite3.OperationalError as e:
        # 另一个连接可能刚刚补过同一列；确认已存在即视为成功。
        if name not in {r["name"] for r in conn.execute(f"PRAGMA table_info({table})")}:
            raise e


def _ensure_columns(conn: sqlite3.Connection) -> None:
    """兼容旧库：为已存在的表补上复投新增的列（CREATE IF NOT EXISTS 不补列）。"""
    for name, ddl in (
        ("source", "TEXT NOT NULL DEFAULT 'register'"),
        ("reinvest_of", "INTEGER REFERENCES redemption_orders(id)"),
    ):
        _add_column_if_missing(conn, "redemption_orders", name, ddl)
    for name, ddl in (
        ("kind", "TEXT NOT NULL DEFAULT 'claim'"),
        ("minted", "INTEGER NOT NULL DEFAULT 0"),
        ("new_order_id", "INTEGER REFERENCES redemption_orders(id)"),
        ("price_nav", "INTEGER NOT NULL DEFAULT 0"),
        ("price_shares", "INTEGER NOT NULL DEFAULT 0"),
    ):
        _add_column_if_missing(conn, "claims", name, ddl)


def connect(db_path: str) -> sqlite3.Connection:
    # timeout：单 worker 多线程下写锁等待，避免演练操作偶发 database is locked。
    # isolation_level=None 关闭 sqlite3 模块的隐式事务，事务边界全部显式管理；
    # WAL 让复投核算读取跨批待领款时，其他窗口仍可封批/领款（读写不互相阻塞）。
    conn = sqlite3.connect(db_path, timeout=30, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 30000")
    try:
        conn.execute("PRAGMA journal_mode = WAL")
    except sqlite3.OperationalError:
        # 网络卷/只读挂载不支持 WAL，或建连瞬间库被其他写事务锁住：
        # 沿用当前日志模式即可（功能一致；极端情况下复投核算的读写会短暂互等）。
        pass
    conn.executescript(SCHEMA)
    _ensure_columns(conn)
    return conn


@contextmanager
def transaction(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """显式写事务：BEGIN IMMEDIATE 先拿写锁再读，避免读后升级写锁的竞态。

    嵌套调用（例如样例载入内部调用订单登记）不会重复开事务；
    顶层异常一律 ROLLBACK，保证业务失败时账面完全照旧。
    """
    if conn.in_transaction:
        yield conn
        return
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise


@contextmanager
def read_snapshot(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """WAL 只读快照：多条 SELECT 看到同一时点，且不阻塞其他写事务。"""
    if conn.in_transaction:
        yield conn
        return
    conn.execute("BEGIN")
    try:
        yield conn
    except Exception:
        conn.execute("ROLLBACK")
        raise
    else:
        conn.execute("COMMIT")


def _state(conn: sqlite3.Connection) -> sqlite3.Row | None:
    return conn.execute("SELECT * FROM vault_state WHERE id = 1").fetchone()


def require_state(conn: sqlite3.Connection) -> sqlite3.Row:
    row = _state(conn)
    if row is None:
        raise LedgerError("金库尚未初始化，请先填写期初净资产和总份额。")
    return row


def _minted_total(conn: sqlite3.Connection) -> int:
    return conn.execute(
        "SELECT COALESCE(SUM(minted), 0) AS s FROM claims WHERE kind = 'reinvest'"
    ).fetchone()["s"]


def _version(conn: sqlite3.Connection) -> tuple:
    """账务版本：任何可能影响待领款/复投价格的变化都会改变此元组。"""
    st = require_state(conn)
    b = conn.execute(
        "SELECT COALESCE(MAX(id), 0) AS m, COUNT(*) AS n FROM sealed_batches"
    ).fetchone()
    c = conn.execute(
        "SELECT COALESCE(MAX(id), 0) AS m, COUNT(*) AS n FROM claims"
    ).fetchone()
    o = conn.execute(
        "SELECT COALESCE(MAX(id), 0) AS m, COUNT(*) AS n FROM redemption_orders"
    ).fetchone()
    return (st["nav"], st["total_shares"], st["redeem_global"], st["payable_balance"],
            b["m"], b["n"], c["m"], c["n"], o["m"], o["n"])


# ---------------------------------------------------------------------------
# 初始化 / 重置 / 演练样例
# ---------------------------------------------------------------------------

def reset(conn: sqlite3.Connection, init_nav: int, init_shares: int) -> None:
    """清空全部账册并以期初数据重新建账。"""
    if not isinstance(init_nav, int) or not isinstance(init_shares, int):
        raise LedgerError("净资产和份额必须是最小单位整数。")
    if init_nav < 0 or init_shares <= 0:
        raise LedgerError("期初净资产须为非负整数，总份额须为正整数。")
    with transaction(conn):
        conn.execute("DELETE FROM claims")
        conn.execute("DELETE FROM sealed_batches")
        conn.execute("DELETE FROM redemption_orders")
        conn.execute("DELETE FROM vault_state")
        conn.execute(
            "INSERT INTO vault_state "
            "(id, init_nav, init_shares, nav, total_shares, redeem_global, payable_balance) "
            "VALUES (1, ?, ?, ?, ?, 0, 0)",
            (init_nav, init_shares, init_nav, init_shares),
        )


def seed_sample(conn: sqlite3.Connection) -> None:
    """内置演练样例：净资产 1,000,003 / 份额 100,000，三单锁满全部份额。

    取这组数字是为了让单价不是整数（10.00003），
    从而能演练 floor 取整在跨批次时的差异。
    """
    reset(conn, init_nav=1_000_003, init_shares=100_000)
    with transaction(conn):
        for order_no, shares in (("A001", 30_000), ("A002", 50_000), ("A003", 20_000)):
            register_order(conn, order_no, shares)


# ---------------------------------------------------------------------------
# 订单登记
# ---------------------------------------------------------------------------

def _queue_tail(conn: sqlite3.Connection) -> int:
    """队尾位置 = max(兑付游标, 现存订单最大末端)。"""
    st = require_state(conn)
    row = conn.execute(
        "SELECT COALESCE(MAX(end_share), 0) AS e FROM redemption_orders"
    ).fetchone()
    return max(st["redeem_global"], row["e"])


def _insert_order(conn: sqlite3.Connection, order_no: str, locked_shares: int,
                  start_share: int, source: str = "register",
                  reinvest_of: int | None = None) -> dict[str, Any]:
    end_share = start_share + locked_shares
    cur = conn.execute(
        "INSERT INTO redemption_orders "
        "(order_no, locked_shares, start_share, end_share, source, reinvest_of, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        (order_no, locked_shares, start_share, end_share, source, reinvest_of, _now()),
    )
    return {"order_id": cur.lastrowid, "start_share": start_share, "end_share": end_share}


def register_order(conn: sqlite3.Connection, order_no: str, locked_shares: int) -> dict[str, Any]:
    order_no = (order_no or "").strip()
    if not order_no:
        raise LedgerError("单号不能为空。")
    if not isinstance(locked_shares, int) or locked_shares <= 0:
        raise LedgerError("已锁份额必须是正整数（最小单位）。")
    with transaction(conn):
        st = require_state(conn)
        capacity = st["init_shares"] + _minted_total(conn)
        start_share = _queue_tail(conn)
        if start_share + locked_shares > capacity:
            raise LedgerError(
                f"登记后队列总份额 {start_share + locked_shares} 超过金库总份额 "
                f"上限 {capacity}（期初 {st['init_shares']} + 复投增发），拒绝登记。"
            )
        try:
            return _insert_order(conn, order_no, locked_shares, start_share)
        except sqlite3.IntegrityError:
            raise LedgerError(f"单号 {order_no} 已存在。")


# ---------------------------------------------------------------------------
# 封批
# ---------------------------------------------------------------------------

def cumulative_payable(redeemed: int, price_nav: int, price_shares: int) -> int:
    """累计应付额 = floor(本批累计兑付份额 * 批价)。

    批价以分数 price_nav / price_shares 保存，分子分母一次整除，杜绝浮点误差。
    """
    if redeemed <= 0:
        return 0
    return redeemed * price_nav // price_shares


def batch_positions(order_start: int, order_end: int,
                    batch_start: int, batch_end: int) -> tuple[int, int]:
    """订单边界在“本批累计兑付份额序列”（零点=批起点）上的前后位置。

    位置 = clamp(订单区间, 批次边界) − 批起点。订单与批次不相交时前后位置相等，
    下游 floor 之差自然为 0；相交时 floor 只在本批全局序列上发生一次，
    各单应付之和恒等于整批应付，floor 残值归本批最后一个触达单。
    """
    before = max(0, min(order_end, max(order_start, batch_start)) - batch_start)
    after = max(0, min(order_end, max(order_start, batch_end)) - batch_start)
    return before, after


def seal_batch(conn: sqlite3.Connection, cash_cap: int, batch_no: str | None = None) -> dict[str, Any]:
    """封批：从队首开始在现金上限内尽量多兑整数份额，并完成账务划转。

    旧批（已封批）按各自批内锁价查账；新批按本批入账前的账面（nav / shares）锁价。
    失败（含整批应付为 0）时抛 LedgerError，事务回滚，账面照旧。
    成功时只写 1 行 sealed_batches、更新 1 行 vault_state，
    写入量与批内涉及的申请笔数无关。
    """
    if not isinstance(cash_cap, int) or cash_cap < 0:
        raise LedgerError("现金上限必须是非负整数（金额最小单位）。")

    with transaction(conn):
        st = require_state(conn)

        # 订单行兑付后保留（供按单查询），队列末端位置取最大 end_share；
        # 队列内尚未兑付的份额 = 末端 − 当前游标。未登记份额不在队列内，不能兑付。
        queue_end_row = conn.execute(
            "SELECT COALESCE(MAX(end_share), 0) AS e FROM redemption_orders"
        ).fetchone()
        redeemable = queue_end_row["e"] - st["redeem_global"]
        if redeemable <= 0:
            raise LedgerError("队列中没有可兑付的已锁份额，封批失败，账面照旧。")
        # 复投会扩大份额坐标空间（期初 + 增发），故用容量而非期初份额做异常校验。
        capacity = st["init_shares"] + _minted_total(conn)
        if st["redeem_global"] + redeemable > capacity:
            raise LedgerError("队列长度超过未兑份额，数据异常，封批失败，账面照旧。")

        # 本批锁价 = 入账前账面（复投后则已反映增发后的净资产与总份额）。
        price_nav, price_shares = st["nav"], st["total_shares"]
        if price_shares <= 0:
            raise LedgerError("有效份额已为零，无法锁价，封批失败，账面照旧。")

        # 现金上限约束：floor(s * nav / shares) <= cash_cap，求最大整数 s。
        # 先用 s0 = ceil(cash_cap * shares / nav) 取边界候选
        #   （ceil(a/b) = (a + b − 1) // b，全程整数代数，无浮点）；
        # floor 是阶梯函数，边界候选偶尔落在上一级台阶（实测 800003/80000、
        # 上限 350000 时 s0=35000 的应付为 350003，超限 1），故再向下回退到
        # floor 不超限为止——台阶宽度至少 1，回退至多 1 次即得最大可行份额。
        # nav = 0 时任何份额的应付都是 0，现金上限不构成约束。
        if price_nav > 0:
            s = min(redeemable,
                    (cash_cap * price_shares + price_nav - 1) // price_nav)
            while s > 0 and cumulative_payable(s, price_nav, price_shares) > cash_cap:
                s -= 1
        else:
            s = redeemable
        payable = cumulative_payable(s, price_nav, price_shares)

        # 防御性校验：算超了就整体拒绝，绝不划过头寸。
        if payable > cash_cap:
            raise LedgerError("计算出的应付额超过现金上限，封批失败，账面照旧。")
        if payable <= 0:
            raise LedgerError("整批应付为零，封批失败，账面照旧。")
        if payable > st["nav"]:
            raise LedgerError("应付额超过金库净资产，封批失败，账面照旧。")

        start_global = st["redeem_global"]
        end_global = start_global + s

        # 受影响的队列订单（仅用于回显，不产生逐单账务写入）。
        # 严格按需求定义：累计应付只在“本批累计兑付份额”的全局口径上 floor；
        # 单应付 = 办理该单后的全局累计应付 − 办理前的全局累计应付。
        # 这样各单应付之和恒等于整批应付，floor 残值落在本批最后一个触达单上。
        touched = conn.execute(
            "SELECT * FROM redemption_orders WHERE start_share < ? AND end_share > ? "
            "ORDER BY start_share, id",
            (end_global, start_global),
        ).fetchall()
        order_results = []
        for o in touched:
            pos_before, pos_after = batch_positions(
                o["start_share"], o["end_share"], start_global, end_global)
            pay_before = cumulative_payable(pos_before, price_nav, price_shares)
            pay_after = cumulative_payable(pos_after, price_nav, price_shares)
            shares_before = max(0, min(o["end_share"], start_global) -
                                max(o["start_share"], start_global))
            shares_after = max(0, min(o["end_share"], end_global) -
                               max(o["start_share"], start_global))
            order_results.append({
                "order_no": o["order_no"],
                "shares_before": shares_before,
                "shares_redeemed": shares_after - shares_before,
                "pay_before": pay_before,
                "pay_after": pay_after,
                "payable": pay_after - pay_before,
            })

        seq = conn.execute(
            "SELECT COALESCE(MAX(seq), 0) + 1 AS n FROM sealed_batches"
        ).fetchone()["n"]
        if not batch_no:
            batch_no = f"B{seq:04d}"
        if conn.execute("SELECT 1 FROM sealed_batches WHERE batch_no = ?", (batch_no,)).fetchone():
            raise LedgerError(f"批次号 {batch_no} 已存在，封批失败，账面照旧。")

        nav_after = st["nav"] - payable
        shares_after = st["total_shares"] - s
        if nav_after < 0 or shares_after < 0:
            raise LedgerError("划转后账面为负，封批失败，账面照旧。")

        conn.execute(
            "INSERT INTO sealed_batches "
            "(batch_no, seq, cash_cap, price_nav, price_shares, start_global, end_global, "
            " payable, nav_after, shares_after, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (batch_no, seq, cash_cap, price_nav, price_shares, start_global, end_global,
             payable, nav_after, shares_after, _now()),
        )
        conn.execute(
            "UPDATE vault_state SET nav = ?, total_shares = ?, redeem_global = ?, "
            "payable_balance = payable_balance + ? WHERE id = 1",
            (nav_after, shares_after, end_global, payable),
        )

    return {
        "batch_no": batch_no,
        "seq": seq,
        "shares_redeemed": s,
        "payable": payable,
        "price_nav": price_nav,
        "price_shares": price_shares,
        "start_global": start_global,
        "end_global": end_global,
        "nav_after": nav_after,
        "shares_after": shares_after,
        "orders": order_results,
    }


# ---------------------------------------------------------------------------
# 查询
# ---------------------------------------------------------------------------

def order_metrics(conn: sqlite3.Connection, order: sqlite3.Row) -> dict[str, Any]:
    """按单汇总：未兑份额、待领金额、已领现金、已复投金额、已兑份额与应付。

    旧批按各自批内锁价（sealed_batches 里的分数快照）查账；
    领取与复投共用同一待领余额，余款 = 累计应付 − 已领现金 − 已复投金额。
    """
    st = require_state(conn)
    g = st["redeem_global"]
    redeemed_shares = max(0, min(g, order["end_share"]) - order["start_share"])
    unredeemed_shares = order["locked_shares"] - redeemed_shares

    payable_total = 0
    # 全批次扫描也无妨：不相交批次由 batch_positions 得到相同前后位置，差额为 0。
    batches = conn.execute("SELECT * FROM sealed_batches ORDER BY seq").fetchall()
    for b in batches:
        # 与封批同一口径：本批累计序列上订单边界点的 floor 之差，单内不二次 floor。
        pos_before, pos_after = batch_positions(
            order["start_share"], order["end_share"],
            b["start_global"], b["end_global"])
        pay_before = cumulative_payable(pos_before, b["price_nav"], b["price_shares"])
        pay_after = cumulative_payable(pos_after, b["price_nav"], b["price_shares"])
        payable_total += pay_after - pay_before

    claimed = conn.execute(
        "SELECT COALESCE(SUM(amount), 0) AS s FROM claims "
        "WHERE order_id = ? AND kind = 'claim'",
        (order["id"],),
    ).fetchone()["s"]
    reinvested = conn.execute(
        "SELECT COALESCE(SUM(amount), 0) AS s FROM claims "
        "WHERE order_id = ? AND kind = 'reinvest'",
        (order["id"],),
    ).fetchone()["s"]
    pending = payable_total - claimed - reinvested
    return {
        "order_no": order["order_no"],
        "locked_shares": order["locked_shares"],
        "redeemed_shares": redeemed_shares,
        "unredeemed_shares": unredeemed_shares,
        "payable_total": payable_total,
        "claimed_total": claimed,
        "reinvested_total": reinvested,
        "pending_total": pending,
        "source": order["source"] if "source" in order.keys() else "register",
        "is_head": order["start_share"] < g < order["end_share"]
                  or (g == order["start_share"] and unredeemed_shares > 0),
    }


def get_order(conn: sqlite3.Connection, order_no: str) -> sqlite3.Row:
    row = conn.execute(
        "SELECT * FROM redemption_orders WHERE order_no = ?", (order_no,)
    ).fetchone()
    if row is None:
        raise LedgerError(f"找不到单号 {order_no}。")
    return row


def list_orders(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = conn.execute("SELECT * FROM redemption_orders ORDER BY start_share, id").fetchall()
    return [order_metrics(conn, r) for r in rows]


def list_batches(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return conn.execute("SELECT * FROM sealed_batches ORDER BY seq").fetchall()


def list_claims(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    """现金领取流水（不含复投；复投见 list_reinvestments / list_flows）。"""
    return conn.execute(
        "SELECT c.*, o.order_no FROM claims c "
        "JOIN redemption_orders o ON o.id = c.order_id "
        "WHERE c.kind = 'claim' ORDER BY c.id"
    ).fetchall()


def list_reinvestments(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT c.*, o.order_no AS source_order_no, n.order_no AS new_order_no "
        "FROM claims c "
        "JOIN redemption_orders o ON o.id = c.order_id "
        "LEFT JOIN redemption_orders n ON n.id = c.new_order_id "
        "WHERE c.kind = 'reinvest' ORDER BY c.id"
    ).fetchall()


def list_flows(conn: sqlite3.Connection, order_id: int | None = None) -> list[sqlite3.Row]:
    """按入账顺序返回领取/复投流水（可选按订单过滤）。"""
    sql = (
        "SELECT c.*, o.order_no, n.order_no AS new_order_no "
        "FROM claims c "
        "JOIN redemption_orders o ON o.id = c.order_id "
        "LEFT JOIN redemption_orders n ON n.id = c.new_order_id "
    )
    args: tuple = ()
    if order_id is not None:
        sql += "WHERE c.order_id = ? "
        args = (order_id,)
    sql += "ORDER BY c.id"
    return conn.execute(sql, args).fetchall()


# ---------------------------------------------------------------------------
# 领取
# ---------------------------------------------------------------------------

def claim(conn: sqlite3.Connection, order_no: str, amount: int) -> dict[str, Any]:
    """领取：只付已划出（已封批）而尚未领取的款。"""
    if not isinstance(amount, int) or amount <= 0:
        raise LedgerError("领取金额必须是正整数（最小单位）。")
    with transaction(conn):
        order = get_order(conn, order_no)
        m = order_metrics(conn, order)
        if amount > m["pending_total"]:
            raise LedgerError(
                f"领取金额 {amount} 超过该单待领金额 {m['pending_total']}，拒绝领取。"
            )
        st = require_state(conn)
        if amount > st["payable_balance"]:
            raise LedgerError("金库待领款余额不足，拒绝领取。")
        cur = conn.execute(
            "INSERT INTO claims (order_id, amount, kind, created_at) "
            "VALUES (?, ?, 'claim', ?)",
            (order["id"], amount, _now()),
        )
        conn.execute(
            "UPDATE vault_state SET payable_balance = payable_balance - ? WHERE id = 1",
            (amount,),
        )
    return {"claim_id": cur.lastrowid, "order_no": order_no, "amount": amount,
            "pending_after": m["pending_total"] - amount}


# ---------------------------------------------------------------------------
# 复投
# ---------------------------------------------------------------------------

def _reinvest_calculate(conn: sqlite3.Connection, order_no: str, amount: int,
                        min_shares: int) -> dict[str, Any]:
    """复投核算：跨批汇总待领款、按入账前账面折算铸得份额（只读，不落账）。"""
    st = require_state(conn)
    if st["nav"] <= 0:
        raise LedgerError("金库净资产为零，无法确定份额单价，复投整笔退回。")
    if st["total_shares"] <= 0:
        raise LedgerError("金库总份额为零，无法确定份额单价，复投整笔退回。")

    order = get_order(conn, order_no)
    m = order_metrics(conn, order)
    if amount > m["pending_total"]:
        raise LedgerError(
            f"复投金额 {amount} 超过该单待领余款 {m['pending_total']}，整笔退回。"
        )
    if amount > st["payable_balance"]:
        raise LedgerError(
            f"待领款余额 {st['payable_balance']} 不足复投金额 {amount}，整笔退回。"
        )

    nav_before = st["nav"]
    shares_before = st["total_shares"]
    minted = (shares_before * amount) // nav_before
    if minted <= 0:
        raise LedgerError(
            f"复投金额 {amount} 按锁价 {nav_before}/{shares_before} "
            f"折算份额为 0，整笔退回。"
        )
    if minted >= 2**63 or nav_before + amount >= 2**63 \
            or shares_before + minted >= 2**63:
        raise LedgerError("复投后账面超出 SQLite 整数范围，整笔退回。")
    if minted < min_shares:
        raise LedgerError(
            f"复投所得份额 {minted} 低于最低份额 {min_shares}，整笔退回。"
        )

    return {
        "order_id": order["id"],
        "order_no": order["order_no"],
        "amount": amount,
        "min_shares": min_shares,
        "minted": minted,
        "nav_before": nav_before,
        "shares_before": shares_before,
        "pending_before": m["pending_total"],
        "payable_before": st["payable_balance"],
        "version": _version(conn),
    }


def _unique_reinvest_order_no(conn: sqlite3.Connection, claim_id: int) -> str:
    """自动新单号 R{序号}：本笔流水已入库，序号 = 复投流水笔数（首笔即 R0001）。

    用流水笔数而非 claim_id，保证重置账册后编号从 R0001 重新开始；
    claim_id 只在极端单号冲突时作为兜底后缀。
    """
    seq = conn.execute(
        "SELECT COUNT(*) AS n FROM claims WHERE kind = 'reinvest'"
    ).fetchone()["n"]
    base = f"R{seq:04d}"
    candidate = base
    n = 1
    while conn.execute(
        "SELECT 1 FROM redemption_orders WHERE order_no = ?", (candidate,)
    ).fetchone():
        candidate = f"{base}-{claim_id}-{n}"
        n += 1
    return candidate


def _reinvest_apply(conn: sqlite3.Connection, calc: dict[str, Any],
                    new_order_no: str | None) -> dict[str, Any]:
    """在已持有写锁的事务内落账：流水 + 队尾新单 + 单行账面更新。"""
    st = require_state(conn)
    start_share = _queue_tail(conn)
    capacity = st["init_shares"] + _minted_total(conn)
    if start_share > capacity:
        raise LedgerError("队列位置超出账面容量，复投整笔退回。")

    minted = calc["minted"]
    nav_after = st["nav"] + calc["amount"]
    shares_after = st["total_shares"] + minted
    payable_after = st["payable_balance"] - calc["amount"]
    if payable_after < 0:
        raise LedgerError("待领款余额不足，复投整笔退回。")

    cur = conn.execute(
        "INSERT INTO claims (order_id, amount, kind, minted, price_nav, price_shares, created_at) "
        "VALUES (?, ?, 'reinvest', ?, ?, ?, ?)",
        (calc["order_id"], calc["amount"], minted,
         calc["nav_before"], calc["shares_before"], _now()),
    )
    claim_id = cur.lastrowid
    if new_order_no:
        order_no = new_order_no
    else:
        order_no = _unique_reinvest_order_no(conn, claim_id)
    if conn.execute(
        "SELECT 1 FROM redemption_orders WHERE order_no = ?", (order_no,)
    ).fetchone():
        raise LedgerError(f"单号 {order_no} 已存在，复投整笔退回。")
    new_order = _insert_order(
        conn, order_no, minted, start_share, source="reinvest",
        reinvest_of=calc["order_id"],
    )
    conn.execute(
        "UPDATE claims SET new_order_id = ? WHERE id = ?",
        (new_order["order_id"], claim_id),
    )
    conn.execute(
        "UPDATE vault_state SET nav = ?, total_shares = ?, payable_balance = ? WHERE id = 1",
        (nav_after, shares_after, payable_after),
    )
    return {
        "claim_id": claim_id,
        "order_no": calc["order_no"],
        "amount": calc["amount"],
        "minted": minted,
        "min_shares": calc["min_shares"],
        "price_nav": calc["nav_before"],
        "price_shares": calc["shares_before"],
        "new_order_no": order_no,
        "new_start_share": start_share,
        "new_end_share": start_share + minted,
        "nav_after": nav_after,
        "shares_after": shares_after,
        "payable_after": payable_after,
        "pending_after": calc["pending_before"] - calc["amount"],
    }


def reinvest(conn: sqlite3.Connection, order_no: str, amount: int,
             min_shares: int, new_order_no: str | None = None) -> dict[str, Any]:
    """把「已划出而尚未领走」的待领款转回净资产，同时增发份额。

    金额、最低份额均为最小单位正整数；铸得份额 =
    floor(入账前总份额 × 复投金额 / 入账前净资产)。任何校验失败整笔退回。

    「复投核算跨批待领款」在 WAL 只读快照中完成，不占写锁；入账用短写事务，
    并以版本号复核。若核算期间其他窗口封批/领款改变了账面，自动重算重试。
    """
    if not isinstance(amount, int) or isinstance(amount, bool) or amount <= 0:
        raise LedgerError("复投金额必须是正整数（最小单位）。")
    if not isinstance(min_shares, int) or isinstance(min_shares, bool) or min_shares <= 0:
        raise LedgerError("最低份额必须是正整数（最小单位）。")
    order_no = (order_no or "").strip()
    if not order_no:
        raise LedgerError("单号不能为空。")
    new_order_no = (new_order_no or "").strip() or None

    for _ in range(3):
        with read_snapshot(conn):
            calc = _reinvest_calculate(conn, order_no, amount, min_shares)
        try:
            with transaction(conn):
                if _version(conn) != calc["version"]:
                    raise _ReinvestRetry
                return _reinvest_apply(conn, calc, new_order_no)
        except _ReinvestRetry:
            continue

    # 高并发下连续被改写：退化为在写事务内现算现记（锁内扫描，结果同样精确）。
    with transaction(conn):
        calc = _reinvest_calculate(conn, order_no, amount, min_shares)
        return _reinvest_apply(conn, calc, new_order_no)
