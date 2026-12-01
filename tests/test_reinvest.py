#!/usr/bin/env python3
"""复投专项测试：口径、整笔退回、领款/复投交错、跨批待领、并发与随机账务。

直接调用账务核心（不依赖 Flask），用独立临时 SQLite 文件。
可用 `python3 -I tests/test_reinvest.py` 运行。
"""

from __future__ import annotations

import os
import random
import sqlite3
import sys
import tempfile
import threading
import time
import traceback
import unittest.mock as mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import ledger  # noqa: E402
from app.ledger import LedgerError, cumulative_payable  # noqa: E402

PASS = 0
FAIL = 0


def check(name: str, got, want) -> None:
    global PASS, FAIL
    if got == want:
        PASS += 1
        print(f"  [PASS] {name}: {got}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name}: got={got!r}, want={want!r}")


def check_true(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [PASS] {name} {detail}".rstrip())
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}".rstrip())


def expect_error(name: str, fn, *args, **kw) -> None:
    global PASS, FAIL
    try:
        fn(*args, **kw)
    except LedgerError as e:
        PASS += 1
        print(f"  [PASS] {name}: 按预期拒绝（{e}）")
        return
    FAIL += 1
    print(f"  [FAIL] {name}: 应当拒绝但成功了")


def table_counts(conn: sqlite3.Connection) -> dict[str, int]:
    return {
        t: conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        for t in ("vault_state", "redemption_orders", "sealed_batches", "claims")
    }


def full_snapshot(conn: sqlite3.Connection) -> dict:
    st = conn.execute("SELECT * FROM vault_state WHERE id = 1").fetchone()
    return {
        "state": dict(st) if st else None,
        "counts": table_counts(conn),
        "orders": [dict(r) for r in conn.execute(
            "SELECT id, order_no, locked_shares, start_share, end_share, source "
            "FROM redemption_orders ORDER BY id")],
        "pending": {o["order_no"]: o["pending_total"] for o in ledger.list_orders(conn)},
        "flows": [tuple(r) for r in conn.execute(
            "SELECT id, order_id, amount, kind, minted FROM claims ORDER BY id")],
    }


def failed_and_unchanged(name: str, fn, conn: sqlite3.Connection, *args, **kw) -> None:
    global PASS, FAIL
    before = full_snapshot(conn)
    try:
        fn(conn, *args, **kw)
    except LedgerError:
        pass
    else:
        FAIL += 1
        print(f"  [FAIL] {name}: 应当拒绝但成功了")
        return
    after = full_snapshot(conn)
    if before == after:
        PASS += 1
        print(f"  [PASS] {name}: 被拒且账面/流水/等待全量不变")
    else:
        FAIL += 1
        print(f"  [FAIL] {name}: 被拒但账面发生变化\nbefore={before}\nafter ={after}")


def assert_invariants(conn: sqlite3.Connection, tag: str = "") -> None:
    global PASS, FAIL
    st = ledger.require_state(conn)
    orders = ledger.list_orders(conn)
    batches = ledger.list_batches(conn)
    minted_all = conn.execute(
        "SELECT COALESCE(SUM(minted), 0) AS s FROM claims WHERE kind = 'reinvest'"
    ).fetchone()["s"]
    checks = []
    checks.append(("净资产非负", st["nav"] >= 0))
    checks.append(("总份额非负", st["total_shares"] >= 0))
    checks.append(("待领余额非负", st["payable_balance"] >= 0))
    checks.append((
        "总份额 = 期初 + 累计增发 − 兑付游标",
        st["total_shares"] == st["init_shares"] + minted_all - st["redeem_global"],
    ))
    checks.append(("各单余款非负", all(o["pending_total"] >= 0 for o in orders)))
    checks.append((
        "全局待领余额 = 各单余款之和",
        st["payable_balance"] == sum(o["pending_total"] for o in orders),
    ))
    checks.append((
        "已领+余款 = 期初净资产 − 当前净资产",
        sum(o["claimed_total"] + o["pending_total"] for o in orders)
        == st["init_nav"] - st["nav"],
    ))
    checks.append((
        "各单应付之和 = 各批整批应付之和",
        sum(o["payable_total"] for o in orders)
        == sum(b["payable"] for b in batches),
    ))
    checks.append((
        "每单应付 = 已领 + 已复投 + 余款",
        all(o["payable_total"] == o["claimed_total"] + o["reinvested_total"]
            + o["pending_total"] for o in orders),
    ))
    room = st["init_shares"] + minted_all
    queue_end = conn.execute(
        "SELECT COALESCE(MAX(end_share), 0) AS e FROM redemption_orders"
    ).fetchone()["e"]
    checks.append(("队列末端不超过容量", queue_end <= room))
    checks.append(("兑付游标不超过队列末端", st["redeem_global"] <= queue_end))
    max_end = 0
    queue_ok = True
    for r in conn.execute(
        "SELECT start_share, end_share, locked_shares FROM redemption_orders "
        "ORDER BY start_share, id"
    ):
        if not (r["end_share"] > r["start_share"] and r["start_share"] >= max_end
                and r["locked_shares"] == r["end_share"] - r["start_share"]):
            queue_ok = False
        max_end = max(max_end, r["end_share"])
    checks.append(("队列区间连续、互不重叠、长度等于锁定份额", queue_ok))
    for name, ok in checks:
        if not ok:
            FAIL += 1
            print(f"  [FAIL] 不变量（{tag}）：{name}")
            print(f"         state={dict(st)} minted={minted_all}")
            return
    PASS += 1
    print(f"  [PASS] 不变量（{tag}）全部成立")


# ---------------------------------------------------------------------------
# 1. 基本口径：铸得份额、账面、新单入队、再赎回
# ---------------------------------------------------------------------------

def test_basic() -> None:
    print("== 1. 基本复投：入账前总份额 × 金额 ÷ 净资产 向下取整 ==")
    conn = ledger.connect(os.path.join(tempfile.mkdtemp(prefix="rv-basic-"), "b.db"))
    ledger.seed_sample(conn)
    ledger.seal_batch(conn, 200_000)
    st = ledger.require_state(conn)
    check("复投前净资产", st["nav"], 800_003)
    check("复投前总份额", st["total_shares"], 80_000)
    check("复投前待领余额", st["payable_balance"], 200_000)
    m = ledger.order_metrics(conn, ledger.get_order(conn, "A001"))
    check("A001 余款", m["pending_total"], 200_000)
    check("A001 未兑份额（仍有未兑也能对已划出款复投）", m["unredeemed_shares"], 10_000)

    r = ledger.reinvest(conn, "A001", 100_000, 1)
    check("铸得份额 = floor(80000×100000÷800003)", r["minted"], 9_999)
    check("回执锁价分子", r["price_nav"], 800_003)
    check("回执锁价分母", r["price_shares"], 80_000)
    check("回执来源单", r["order_no"], "A001")
    check("回执余款", r["pending_after"], 100_000)
    st = ledger.require_state(conn)
    check("净资产 += 复投金额", st["nav"], 900_003)
    check("总份额 += 铸得份额", st["total_shares"], 89_999)
    check("待领余额 -= 复投金额", st["payable_balance"], 100_000)
    m = ledger.order_metrics(conn, ledger.get_order(conn, "A001"))
    check("A001 已领现金", m["claimed_total"], 0)
    check("A001 已复投金额", m["reinvested_total"], 100_000)
    check("A001 余款", m["pending_total"], 100_000)
    check("A001 累计应付不变（旧批照原锁价）", m["payable_total"], 200_000)

    new = ledger.get_order(conn, r["new_order_no"])
    check("新单来源", new["source"], "reinvest")
    check("新单锁定份额=铸得份额", new["locked_shares"], 9_999)
    check("新单排到原登记队尾", (new["start_share"], new["end_share"]), (100_000, 109_999))
    nm = ledger.order_metrics(conn, new)
    check("新单初始余款为 0", nm["pending_total"], 0)
    check("新单待兑份额", nm["unredeemed_shares"], 9_999)
    check("新单是队尾（非队首）", nm["is_head"], False)
    check("流水类型", [f["kind"] for f in ledger.list_flows(conn, new["id"])], [])
    flows = ledger.list_flows(conn, ledger.get_order(conn, "A001")["id"])
    check("来源单流水", [(f["kind"], f["amount"], f["minted"]) for f in flows],
          [("reinvest", 100_000, 9_999)])

    # 新份额照常参与后续赎回，并按该批入账前账面锁价
    st = ledger.require_state(conn)
    nav_before, shares_before = st["nav"], st["total_shares"]
    r2 = ledger.seal_batch(conn, 10**12)
    check("第二批锁价=复投后账面", (r2["price_nav"], r2["price_shares"]),
          (nav_before, shares_before))
    check("第二批兑清全部有效份额", r2["shares_redeemed"], shares_before)
    check("第二批应付=入账前净资产", r2["payable"], nav_before)
    check("第二批触达复投新单", r["new_order_no"] in [o["order_no"] for o in r2["orders"]], True)
    nm = ledger.order_metrics(conn, ledger.get_order(conn, r["new_order_no"]))
    check("新单已被赎回并产生待领", (nm["redeemed_shares"], nm["unredeemed_shares"]), (9_999, 0))
    check_true("新单待领 > 0", nm["pending_total"] > 0, f"= {nm['pending_total']}")
    st = ledger.require_state(conn)
    check("净资产归零", (st["nav"], st["total_shares"]), (0, 0))
    assert_invariants(conn, "基本复投兑清")
    conn.close()


def test_formula_random() -> None:
    print("== 2. 铸得份额公式随机核对（整数乘除，无浮点） ==")
    rng = random.Random(20261201)
    conn = ledger.connect(os.path.join(tempfile.mkdtemp(prefix="rv-formula-"), "f.db"))
    for i in range(40):
        nav = rng.randint(1, 10**7)
        shares = rng.randint(1, 10**6)
        ledger.reset(conn, nav, shares)
        ledger.register_order(conn, "O1", shares)
        ledger.seal_batch(conn, nav // 2 or 1)
        st = ledger.require_state(conn)
        if st["nav"] <= 0 or st["total_shares"] <= 0:
            continue
        m = ledger.order_metrics(conn, ledger.get_order(conn, "O1"))
        if m["pending_total"] <= 0:
            continue
        amount = rng.randint(1, m["pending_total"])
        want = (st["total_shares"] * amount) // st["nav"]
        if want <= 0:
            continue
        r = ledger.reinvest(conn, "O1", amount, 1)
        check(f"随机#{i} minted=floor({st['total_shares']}×{amount}÷{st['nav']})",
              r["minted"], want)
        check(f"随机#{i} 余款刷新", r["pending_after"], m["pending_total"] - amount)
        assert_invariants(conn, f"公式随机#{i}")
    conn.close()


# ---------------------------------------------------------------------------
# 3. 跨批待领 + 旧批锁价不被改写
# ---------------------------------------------------------------------------

def test_cross_batch() -> None:
    print("== 3. 跨批待领款复投 + 旧批照原锁价查账 ==")
    conn = ledger.connect(os.path.join(tempfile.mkdtemp(prefix="rv-cross-"), "c.db"))
    ledger.seed_sample(conn)
    b1 = ledger.seal_batch(conn, 200_000)
    b2 = ledger.seal_batch(conn, 350_000)
    m = ledger.order_metrics(conn, ledger.get_order(conn, "A001"))
    check("A001 已兑清", m["unredeemed_shares"], 0)
    check("A001 待领来自两批", m["pending_total"], 300_000)
    check("A001 累计应付", m["payable_total"], 300_000)
    st = ledger.require_state(conn)
    check("复投前净资产", st["nav"], 450_012)
    check("复投前总份额", st["total_shares"], 45_001)
    check("复投前待领余额", st["payable_balance"], 549_991)

    r = ledger.reinvest(conn, "A001", 300_000, 1)
    check("跨批复投铸得份额", r["minted"], 29_999)
    check("跨批复投锁价=入账前账面", (r["price_nav"], r["price_shares"]),
          (450_012, 45_001))
    check("新单位置", (r["new_start_share"], r["new_end_share"]),
          (100_000, 129_999))
    check("A001 余款清零", r["pending_after"], 0)
    check("金库待领余额", r["payable_after"], 249_991)
    st = ledger.require_state(conn)
    check("复投后净资产", st["nav"], 750_012)
    check("复投后总份额", st["total_shares"], 75_000)

    # 旧批快照不因复投改写：B1 用 1000003/100000，B2 用 800003/80000
    batches = ledger.list_batches(conn)
    check("B1 锁价未被复投改写", (batches[0]["price_nav"], batches[0]["price_shares"]),
          (1_000_003, 100_000))
    check("B2 锁价未被复投改写", (batches[1]["price_nav"], batches[1]["price_shares"]),
          (800_003, 80_000))
    m = ledger.order_metrics(conn, ledger.get_order(conn, "A001"))
    check("A001 跨批累计应付不变", m["payable_total"], 300_000)
    check("A001 已复投", m["reinvested_total"], 300_000)
    check("A001 余款", m["pending_total"], 0)

    # 下一批按入账前账面锁价，且复投新份额可兑
    st = ledger.require_state(conn)
    nav_before, shares_before = st["nav"], st["total_shares"]
    b3 = ledger.seal_batch(conn, 10**12)
    check("B3 锁价=复投后账面", (b3["price_nav"], b3["price_shares"]),
          (nav_before, shares_before))
    check("B3 触达复投新单", r["new_order_no"] in [o["order_no"] for o in b3["orders"]], True)
    check("B3 应付=入账前净资产", b3["payable"], nav_before)
    nm = ledger.order_metrics(conn, ledger.get_order(conn, r["new_order_no"]))
    check("复投新单兑清", nm["unredeemed_shares"], 0)
    check_true("复投新单可领余款>0", nm["pending_total"] > 0, f"= {nm['pending_total']}")
    assert_invariants(conn, "跨批复投")
    conn.close()


# ---------------------------------------------------------------------------
# 4. 领取与复投交错，共用同一待领余额，按入账顺序
# ---------------------------------------------------------------------------

def test_interleave() -> None:
    print("== 4. 领款与复投交错：共用同一待领余额、按入账顺序 ==")
    conn = ledger.connect(os.path.join(tempfile.mkdtemp(prefix="rv-inter-"), "i.db"))
    ledger.seed_sample(conn)
    ledger.seal_batch(conn, 200_000)          # A001 待领 200000, nav 800003/80000
    check("初始余款", ledger.order_metrics(conn, ledger.get_order(conn, "A001"))["pending_total"],
          200_000)

    c1 = ledger.claim(conn, "A001", 50_000)
    check("先领 50000", c1["pending_after"], 150_000)
    r = ledger.reinvest(conn, "A001", 60_000, 1)
    check("再复投 60000 铸得", r["minted"], 5_999)
    check("复投后余款", r["pending_after"], 90_000)
    c2 = ledger.claim(conn, "A001", 90_000)
    check("再领 90000 清零", c2["pending_after"], 0)
    st = ledger.require_state(conn)
    check("金库待领余额清零", st["payable_balance"], 0)
    check("净资产 = 初始划出后 + 复投", st["nav"], 860_003)
    check("总份额 = 80000 + 5999", st["total_shares"], 85_999)
    failed_and_unchanged("余款为 0 再领", ledger.claim, conn, "A001", 1)
    failed_and_unchanged("余款为 0 再复投", ledger.reinvest, conn, "A001", 1, 1)

    flows = ledger.list_flows(conn, ledger.get_order(conn, "A001")["id"])
    check("流水按入账顺序",
          [(f["kind"], f["amount"]) for f in flows],
          [("claim", 50_000), ("reinvest", 60_000), ("claim", 90_000)])
    check("流水 id 递增", [f["id"] for f in flows], sorted(f["id"] for f in flows))
    check("复投流水记录铸得份额", flows[1]["minted"], 5_999)
    check("复投流水记录入账前锁价",
          (flows[1]["price_nav"], flows[1]["price_shares"]), (800_003, 80_000))

    # 交错后账面仍守恒
    assert_invariants(conn, "领取复投交错")
    m = ledger.order_metrics(conn, ledger.get_order(conn, "A001"))
    check("A001 应付 = 已领 + 已复投 + 余款",
          m["payable_total"], m["claimed_total"] + m["reinvested_total"] + m["pending_total"])
    check("A001 已领", m["claimed_total"], 140_000)
    check("A001 已复投", m["reinvested_total"], 60_000)
    conn.close()


# ---------------------------------------------------------------------------
# 5. 整笔退回与参数校验
# ---------------------------------------------------------------------------

def test_rejections() -> None:
    print("== 5. 整笔退回：参数、余款、最低份额、净资产/总份额为零、单号冲突 ==")
    conn = ledger.connect(os.path.join(tempfile.mkdtemp(prefix="rv-rej-"), "r.db"))
    ledger.seed_sample(conn)
    ledger.seal_batch(conn, 200_000)

    failed_and_unchanged("金额 0", ledger.reinvest, conn, "A001", 0, 1)
    failed_and_unchanged("金额负数", ledger.reinvest, conn, "A001", -1, 1)
    failed_and_unchanged("金额非整数", ledger.reinvest, conn, "A001", 1.5, 1)  # type: ignore[arg-type]
    failed_and_unchanged("最低份额 0", ledger.reinvest, conn, "A001", 1000, 0)
    failed_and_unchanged("最低份额负数", ledger.reinvest, conn, "A001", 1000, -5)
    failed_and_unchanged("最低份额非整数", ledger.reinvest, conn, "A001", 1000, 2.5)  # type: ignore[arg-type]
    failed_and_unchanged("未知单号", ledger.reinvest, conn, "NOPE", 1000, 1)
    failed_and_unchanged("空单号", ledger.reinvest, conn, " ", 1000, 1)
    failed_and_unchanged("超过该单余款", ledger.reinvest, conn, "A001", 200_001, 1)
    # 所得 9999，下限 10000 → 整笔退回
    failed_and_unchanged("低于最低份额", ledger.reinvest, conn, "A001", 100_000, 10_000)
    # 新单号冲突：即使传入的铸得份额足够，也必须整笔退回
    failed_and_unchanged("新单号冲突", ledger.reinvest, conn, "A001", 100_000, 1, "A002")

    # 下限恰好等于铸得份额 → 成功
    r = ledger.reinvest(conn, "A001", 100_000, 9_999)
    check("下限恰等于铸得份额可成功", r["minted"], 9_999)

    # 最低份额过大：9999+1
    failed_and_unchanged("下限高一份即退回", ledger.reinvest, conn, "A001", 1_000, 10_000)

    # 净资产为零：直接构造账面，验证整笔退回
    conn.execute("UPDATE vault_state SET nav = 0 WHERE id = 1")
    failed_and_unchanged("净资产为零整笔退回", ledger.reinvest, conn, "A001", 1000, 1)
    conn.execute("UPDATE vault_state SET nav = 500 WHERE id = 1")
    # 总份额为零：直接构造账面
    conn.execute("UPDATE vault_state SET total_shares = 0 WHERE id = 1")
    failed_and_unchanged("总份额为零整笔退回", ledger.reinvest, conn, "A001", 1000, 1)

    print("== 6. 铸得份额为 0 也整笔退回 ==")
    conn2 = ledger.connect(os.path.join(tempfile.mkdtemp(prefix="rv-zero-"), "z.db"))
    ledger.reset(conn2, 10**9, 5)             # 单价极高
    ledger.register_order(conn2, "Z1", 5)
    ledger.seal_batch(conn2, 10**9)           # 兑清，nav=0 之后无法复投
    expect_error("兑清后复投（净资产/份额为零）", ledger.reinvest, conn2, "Z1", 1, 1)

    # 单价高但未兑清：小金额折算为 0
    ledger.reset(conn2, 1_000_000, 10)
    ledger.register_order(conn2, "Z2", 2)
    ledger.seal_batch(conn2, 100_000)         # 兑 1 份，付 100000；nav 900000 / shares 9
    failed_and_unchanged("金额过小折算份额为 0", ledger.reinvest, conn2, "Z2", 1, 1)
    conn.close()
    conn2.close()


# ---------------------------------------------------------------------------
# 7. 界面上报字段：已领现金 / 已复投金额 / 余款
# ---------------------------------------------------------------------------

def test_view_fields() -> None:
    print("== 7. 按单字段：已领现金、已复投金额、余款 ==")
    conn = ledger.connect(os.path.join(tempfile.mkdtemp(prefix="rv-view-"), "v.db"))
    ledger.seed_sample(conn)
    ledger.seal_batch(conn, 200_000)
    ledger.claim(conn, "A001", 30_000)
    ledger.reinvest(conn, "A001", 70_000, 1)
    m = ledger.order_metrics(conn, ledger.get_order(conn, "A001"))
    check("累计应付", m["payable_total"], 200_000)
    check("已领现金", m["claimed_total"], 30_000)
    check("已复投金额", m["reinvested_total"], 70_000)
    check("余款", m["pending_total"], 100_000)
    check("三者在汇总中自洽",
          m["claimed_total"] + m["reinvested_total"] + m["pending_total"],
          m["payable_total"])
    check("金库待领余额等于各单余款之和", ledger.require_state(conn)["payable_balance"],
          sum(o["pending_total"] for o in ledger.list_orders(conn)))
    conn.close()


# ---------------------------------------------------------------------------
# 8. 封批写入量仍与单数无关
# ---------------------------------------------------------------------------

def test_write_volume() -> None:
    print("== 8. 复投之后封批写入量仍与单数无关 ==")
    conn = ledger.connect(os.path.join(tempfile.mkdtemp(prefix="rv-write-"), "w.db"))
    ledger.reset(conn, 100_000, 1_000)
    for i in range(12):
        ledger.register_order(conn, f"Q{i:02d}", 50)
    ledger.seal_batch(conn, 10_000)           # 兑 100 份，跨 2 单
    ledger.reinvest(conn, "Q00", 4_000, 1)    # 增发新单到队尾
    before = table_counts(conn)
    st_before = ledger.require_state(conn)
    # 一批横跨其余 10 单 + 复投新单
    r = ledger.seal_batch(conn, 10**9)
    after = table_counts(conn)
    check("一批横跨多单+复投单：批次数只 +1",
          after["sealed_batches"] - before["sealed_batches"], 1)
    check("订单表行数不变", after["redemption_orders"], before["redemption_orders"])
    check("vault_state 恒为单行", after["vault_state"], 1)
    check("封批不写领取/复投流水", after["claims"], before["claims"])
    check("本批触达订单数 > 5", len(r["orders"]) > 5, True)
    # 队列内仅剩 540 份（400 份从未登记、不可兑），按入账前 94000/940 锁价：
    check("本批兑付份额", r["shares_redeemed"], 540)
    check("本批应付 = floor(540×94000÷940)", r["payable"], 54_000)
    check("本批锁价 = 复投后入账前账面", (r["price_nav"], r["price_shares"]), (94_000, 940))
    assert_invariants(conn, "写入量")
    conn.close()


# ---------------------------------------------------------------------------
# 9. 旧库升级：补列后历史领取仍算已领
# ---------------------------------------------------------------------------

OLD_SCHEMA = """
CREATE TABLE vault_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    init_nav INTEGER NOT NULL, init_shares INTEGER NOT NULL,
    nav INTEGER NOT NULL, total_shares INTEGER NOT NULL,
    redeem_global INTEGER NOT NULL, payable_balance INTEGER NOT NULL
);
CREATE TABLE redemption_orders (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_no TEXT NOT NULL UNIQUE, locked_shares INTEGER NOT NULL,
    start_share INTEGER NOT NULL, end_share INTEGER NOT NULL, created_at TEXT NOT NULL
);
CREATE TABLE sealed_batches (
    id INTEGER PRIMARY KEY AUTOINCREMENT, batch_no TEXT NOT NULL UNIQUE,
    seq INTEGER NOT NULL, cash_cap INTEGER NOT NULL,
    price_nav INTEGER NOT NULL, price_shares INTEGER NOT NULL,
    start_global INTEGER NOT NULL, end_global INTEGER NOT NULL,
    payable INTEGER NOT NULL, nav_after INTEGER NOT NULL,
    shares_after INTEGER NOT NULL, created_at TEXT NOT NULL
);
CREATE TABLE claims (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id INTEGER NOT NULL, amount INTEGER NOT NULL, created_at TEXT NOT NULL
);
"""


def test_legacy_upgrade() -> None:
    print("== 9. 旧库升级：自动补列，历史领取仍计入已领 ==")
    path = os.path.join(tempfile.mkdtemp(prefix="rv-legacy-"), "old.db")
    raw = sqlite3.connect(path)
    raw.executescript(OLD_SCHEMA)
    raw.execute("INSERT INTO vault_state VALUES (1, 1000, 100, 600, 60, 40, 300)")
    raw.execute("INSERT INTO redemption_orders VALUES "
                "(1, 'O1', 40, 0, 40, '2026-01-01T00:00:00+00:00')")
    raw.execute("INSERT INTO redemption_orders VALUES "
                "(2, 'O2', 60, 40, 100, '2026-01-01T00:00:01+00:00')")
    raw.execute("INSERT INTO sealed_batches VALUES "
                "(1, 'B0001', 1, 999999, 1000, 100, 0, 40, 400, 600, 60, "
                "'2026-01-01T00:00:02+00:00')")
    raw.execute("INSERT INTO claims VALUES (1, 1, 100, '2026-01-01T00:00:03+00:00')")
    raw.commit()
    raw.close()

    conn = ledger.connect(path)
    cols = {r["name"] for r in conn.execute("PRAGMA table_info(claims)")}
    check("claims 已补 kind", "kind" in cols, True)
    check("claims 已补 minted", "minted" in cols, True)
    check("claims 已补 price_nav", "price_nav" in cols, True)
    ocols = {r["name"] for r in conn.execute("PRAGMA table_info(redemption_orders)")}
    check("订单表已补 source", "source" in ocols, True)
    m1 = ledger.order_metrics(conn, ledger.get_order(conn, "O1"))
    check("旧领取仍算已领现金", m1["claimed_total"], 100)
    check("旧领取扣减后余款", m1["pending_total"], 300)
    check("历史流水归为领取", ledger.list_claims(conn)[0]["kind"], "claim")
    check("历史订单来源为登记", m1["source"], "register")

    r = ledger.reinvest(conn, "O1", 100, 1)
    check("升级后复投铸得份额", r["minted"], (60 * 100) // 600)
    check("升级后新单队尾", (r["new_start_share"], r["new_end_share"]), (100, 110))
    check("升级后余款", r["pending_after"], 200)
    st = ledger.require_state(conn)
    check("升级后净资产", st["nav"], 700)
    check("升级后总份额", st["total_shares"], 70)
    assert_invariants(conn, "旧库升级")
    conn.close()


# ---------------------------------------------------------------------------
# 10. 并发：核算快照不阻塞封批/领款；版本校验与重试；多线程交错
# ---------------------------------------------------------------------------

def test_read_snapshot_nonblocking() -> None:
    print("== 10. 复投核算持只读快照时，其他窗口仍可封批和领款 ==")
    db = os.path.join(tempfile.mkdtemp(prefix="rv-conc-"), "c.db")
    ledger.seed_sample(ledger.connect(db))
    writer = ledger.connect(db)
    reader = ledger.connect(db)
    ledger.seal_batch(writer, 200_000)        # A001 待领 200000, nav 800003/80000
    with ledger.read_snapshot(reader):
        # 建立快照
        cur = reader.execute("SELECT nav, total_shares FROM vault_state WHERE id = 1").fetchone()
        check("快照内读到旧账面", (cur["nav"], cur["total_shares"]), (800_003, 80_000))
        t0 = time.monotonic()
        r_claim = ledger.claim(writer, "A001", 1_000)
        dt_claim = time.monotonic() - t0
        t0 = time.monotonic()
        # 另一连接封批（会改变 nav/shares/游标），不应被只读快照阻塞
        r_seal = ledger.seal_batch(writer, 10**9)
        dt_seal = time.monotonic() - t0
        check_true("只读快照期间领取成功且未阻塞", dt_claim < 2.0,
                   f"耗时 {dt_claim:.3f}s")
        check_true("只读快照期间封批成功且未阻塞", dt_seal < 2.0,
                   f"耗时 {dt_seal:.3f}s")
        check("封批成功", r_seal["shares_redeemed"], 80_000)
        # 快照仍然稳定（看到旧账面，不受并发写影响）
        cur2 = reader.execute("SELECT nav FROM vault_state WHERE id = 1").fetchone()
        check("快照内账面保持一致性", cur2["nav"], 800_003)
    check("快照结束后读到新账面", writer.execute(
        "SELECT nav FROM vault_state WHERE id = 1").fetchone()["nav"], 0)
    check("领取已入账", r_claim["amount"], 1_000)
    writer.close()
    reader.close()


def test_version_detects_concurrent_write() -> None:
    print("== 11. 核算后账面被并发改写：版本校验识别并要求重算 ==")
    db = os.path.join(tempfile.mkdtemp(prefix="rv-ver-"), "v.db")
    c1 = ledger.connect(db)
    c2 = ledger.connect(db)
    ledger.seed_sample(c1)
    ledger.seal_batch(c1, 200_000)
    with ledger.read_snapshot(c1):
        calc = ledger._reinvest_calculate(c1, "A001", 100_000, 1)
        # 另一个窗口在快照期间领取，改变待领余额与流水
        ledger.claim(c2, "A001", 50_000)
        calc2 = ledger._reinvest_calculate(c1, "A001", 100_000, 1)
        check("快照内核算仍用旧余款", calc2["pending_before"], 200_000)
    with ledger.transaction(c1):
        stale = ledger._version(c1) != calc["version"]
    check("版本号识别到并发写入", stale, True)
    # 正常调用会重新核算，使用最新余款 150000
    r = ledger.reinvest(c1, "A001", 100_000, 1)
    check("重算后余款=150000-100000", r["pending_after"], 50_000)
    check("铸得份额按未变账面", r["minted"], 9_999)
    check("并发领取仍计入已领",
          ledger.order_metrics(c1, ledger.get_order(c1, "A001"))["claimed_total"], 50_000)
    assert_invariants(c1, "版本校验")
    c1.close()
    c2.close()


def test_retry_loop() -> None:
    print("== 12. 版本冲突时自动重试，成功后账务只入账一次 ==")
    conn = ledger.connect(os.path.join(tempfile.mkdtemp(prefix="rv-retry-"), "t.db"))
    ledger.seed_sample(conn)
    ledger.seal_batch(conn, 200_000)
    original = ledger._reinvest_apply
    calls = {"n": 0}

    def flaky(c, calc, new_no):
        calls["n"] += 1
        if calls["n"] == 1:
            raise ledger._ReinvestRetry
        return original(c, calc, new_no)

    with mock.patch.object(ledger, "_reinvest_apply", side_effect=flaky):
        r = ledger.reinvest(conn, "A001", 100_000, 1)
    check("重试后成功", r["minted"], 9_999)
    check("重试次数", calls["n"], 2)
    check("流水只入账一次", table_counts(conn)["claims"], 1)
    check("新单只入队一次",
          conn.execute("SELECT COUNT(*) FROM redemption_orders WHERE source='reinvest'")
          .fetchone()[0], 1)
    assert_invariants(conn, "重试")
    conn.close()


def test_threaded_interleave() -> None:
    print("== 13. 多线程交错：复投核算与封批/领款并发，账务仍守恒 ==")
    db = os.path.join(tempfile.mkdtemp(prefix="rv-thread-"), "mt.db")
    setup = ledger.connect(db)
    ledger.seed_sample(setup)
    ledger.seal_batch(setup, 200_000)
    setup.close()

    errors: list[BaseException] = []
    ledger_errors: list[LedgerError] = []
    stop = threading.Event()

    def worker_claim() -> None:
        c = ledger.connect(db)
        try:
            for _ in range(30):
                if stop.is_set():
                    break
                try:
                    ledger.claim(c, "A001", 1_000)
                except LedgerError as e:
                    ledger_errors.append(e)
                time.sleep(0.002)
        except BaseException as e:  # noqa: BLE001
            errors.append(e)
        finally:
            c.close()

    def worker_reinvest() -> None:
        c = ledger.connect(db)
        try:
            for _ in range(30):
                if stop.is_set():
                    break
                try:
                    ledger.reinvest(c, "A001", 3_000, 1)
                except LedgerError as e:
                    ledger_errors.append(e)
                time.sleep(0.002)
        except BaseException as e:  # noqa: BLE001
            errors.append(e)
        finally:
            c.close()

    def worker_seal() -> None:
        c = ledger.connect(db)
        try:
            for i in range(10):
                if stop.is_set():
                    break
                try:
                    ledger.seal_batch(c, 50_000 + (i % 3) * 40_000)
                except LedgerError as e:
                    ledger_errors.append(e)
                time.sleep(0.003)
        except BaseException as e:  # noqa: BLE001
            errors.append(e)
        finally:
            c.close()

    threads = [threading.Thread(target=worker_claim),
               threading.Thread(target=worker_reinvest),
               threading.Thread(target=worker_seal)]
    t0 = time.monotonic()
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)
    elapsed = time.monotonic() - t0
    stop.set()
    check_true("并发线程全部结束", all(not t.is_alive() for t in threads), f"{elapsed:.2f}s")
    check("无非业务异常（无 database is locked 等）", errors, [])
    print(f"        业务拒绝（额度不足/已兑清等）{len(ledger_errors)} 次，属正常")
    c = ledger.connect(db)
    assert_invariants(c, "多线程交错")
    c.close()


# ---------------------------------------------------------------------------
# 14. 随机账务流水属性测试
# ---------------------------------------------------------------------------

def test_randomized() -> None:
    print("== 14. 随机账务流水（领取/复投/封批交错）不变量 ==")
    rng = random.Random(7)
    conn = ledger.connect(os.path.join(tempfile.mkdtemp(prefix="rv-rand-"), "r.db"))
    ledger.reset(conn, rng.randint(1_000, 1_000_000), rng.randint(100, 10_000))
    next_no = 0
    caps = [0, 1, 7, 100, 1_000, 10_000, 100_000, 10**9]
    for step in range(250):
        action = rng.choices(
            ["register", "seal", "claim", "reinvest"], weights=[2, 4, 3, 4])[0]
        try:
            if action == "register":
                next_no += 1
                ledger.register_order(conn, f"T{next_no:03d}", rng.randint(1, 300))
            elif action == "seal":
                ledger.seal_batch(conn, rng.choice(caps))
            else:
                orders = ledger.list_orders(conn)
                candidates = [o for o in orders if o["pending_total"] > 0]
                if not candidates:
                    continue
                target = rng.choice(candidates)["order_no"]
                if action == "claim":
                    ledger.claim(conn, target, rng.randint(1, 5_000))
                else:
                    ledger.reinvest(conn, target, rng.randint(1, 5_000),
                                    rng.randint(1, 50))
        except LedgerError:
            pass
        assert_invariants(conn, f"随机第{step}步 {action}")
    conn.close()


def main() -> int:
    test_basic()
    test_formula_random()
    test_cross_batch()
    test_interleave()
    test_rejections()
    test_view_fields()
    test_write_volume()
    test_legacy_upgrade()
    test_read_snapshot_nonblocking()
    test_version_detects_concurrent_write()
    test_retry_loop()
    test_threaded_interleave()
    test_randomized()
    print(f"\n复投专项：{PASS} 通过 / {FAIL} 失败")
    return 1 if FAIL else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:  # noqa: BLE001
        traceback.print_exc()
        sys.exit(2)
