#!/usr/bin/env python3
"""复投演练（走真实网页）：待领款申购份额 → 新份额入队 → 后续封批赎回。

对已启动的网页跑一遍 README 第四节的复投步骤，用标准库发 HTTP 请求，
不直接访问数据库。默认目标 http://localhost:8000（Docker Compose 默认端口）。

    python3 -I tests/reinvest_drill.py [http://localhost:8000]

脚本开头会用「重置」按钮清空账册（页面有二次确认，HTTP 直接提交即可），
随后载入内置样例。请只在演练环境运行。
"""

from __future__ import annotations

import http.cookiejar
import re
import sys
import urllib.parse
import urllib.request

BASE = sys.argv[1].rstrip("/") if len(sys.argv) > 1 else "http://localhost:8000"

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [PASS] {name} {detail}".rstrip())
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}".rstrip())


def text(html: str) -> str:
    """把 HTML 粗略转成可搜索的纯文本（flash 里是换行分隔的多行消息）。"""
    html = re.sub(r"<[^>]+>", "\n", html)
    html = html.replace("&lt;", "<").replace("&gt;", ">").replace("&amp;", "&")
    return re.sub(r"\n{2,}", "\n", html)


class Client:
    def __init__(self, base: str) -> None:
        self.base = base
        self.jar = http.cookiejar.CookieJar()
        self.opener = urllib.request.build_opener(
            urllib.request.HTTPCookieProcessor(self.jar))

    def request(self, path: str, data: dict | None = None) -> str:
        body = urllib.parse.urlencode(data).encode() if data is not None else None
        req = urllib.request.Request(self.base + path, data=body)
        with self.opener.open(req, timeout=30) as resp:
            if resp.status != 200:
                raise RuntimeError(f"{path} 返回 {resp.status}")
            return resp.read().decode("utf-8")

    def get(self, path: str) -> str:
        return self.request(path)

    def post(self, path: str, data: dict) -> str:
        return text(self.request(path, data))


def kv(html: str, label: str) -> int | None:
    m = re.search(label + r"</dt><dd>(?:<strong>)?(-?\d+)", html)
    return int(m.group(1)) if m else None


def main() -> int:
    c = Client(BASE)
    try:
        c.get("/healthz")
    except Exception as e:  # noqa: BLE001
        print(f"无法连接 {BASE}：{e}")
        print("请先 docker compose up --build，再运行本脚本。")
        return 2

    print(f"目标：{BASE}")
    print("== 0. 重置为内置样例 ==")
    t = c.post("/init", {"init_nav": "1000003", "init_shares": "100000"})
    check("重置建账", "建账成功" in t)
    t = c.post("/sample", {})
    check("载入样例", "A001" in t)

    print("== 1. 封批 200000：A001 剩 10000 份，划出 200000 待领 ==")
    t = c.post("/seal", {"cash_cap": "200000"})
    check("封批成功", "封批 B0001 成功" in t)
    check("兑 20000 份", "兑付份额 20000" in t)
    check("应付 200000", "整批应付 200000" in t)

    print("== 2. 最低份额过高：整笔退回、账面照旧 ==")
    t = c.post("/reinvest", {"order_no": "A001", "amount": "100000", "min_shares": "10000"})
    check("提示低于最低份额", "低于最低份额 10000" in t)
    detail = c.get("/orders/A001")
    check("余款仍 200000", kv(detail, "待领余款") == 200_000)
    check("已复投仍 0", kv(detail, "已复投金额") == 0)

    print("== 3. 复投 100000（最低 9999）：铸 9999 份，新单入队尾 ==")
    t = c.post("/reinvest", {"order_no": "A001", "amount": "100000", "min_shares": "9999"})
    check("回执成功", "复投成功（回执）" in t)
    check("回执铸得份额 9999", "铸得份额 9999" in t)
    check("回执新单 R0001", "新单 R0001" in t)
    check("回执入账前锁价 800003/80000", "800003 / 80000" in t)
    check("回执余款 100000", "余款 100000" in t)
    detail = c.get("/orders/A001")
    check("订单页已复投 100000", kv(detail, "已复投金额") == 100_000)
    check("订单页待领余款 100000", kv(detail, "待领余款") == 100_000)
    index = c.get("/")
    check("首页净资产 900003", kv(index, "当前净资产") == 900_003)
    check("首页有效份额 89999", kv(index, "当前有效份额") == 89_999)
    check("首页复投增发标记", "复投增发" in index)
    check("首页复投记录含 R0001", "复投记录" in index and "R0001" in index)

    print("== 4. 领取 50000：与复投共用待领余额 ==")
    t = c.post("/claim", {"order_no": "A001", "amount": "50000"})
    check("领取成功", "领取成功" in t)
    detail = c.get("/orders/A001")
    check("已领现金 50000", kv(detail, "已领现金") == 50_000)
    check("已复投 100000", kv(detail, "已复投金额") == 100_000)
    check("余款 50000", kv(detail, "待领余款") == 50_000)
    check("累计应付仍 200000（旧批锁价未变）", kv(detail, "累计应付（已划出）") == 200_000)

    print("== 5. 超大上限封批：按 900003/89999 锁价，兑清含复投新单 ==")
    t = c.post("/seal", {"cash_cap": "99999999"})
    check("封批成功", "封批 B0002 成功" in t)
    check("锁价 900003/89999", "锁价 = 900003 / 89999" in t)
    check("回执触达复投新单 R0001", "R0001" in t)
    check("兑清 89999 份", "兑付份额 89999" in t)
    r_detail = c.get("/orders/R0001")
    check("复投新单已兑清", kv(r_detail, "未兑份额") == 0)
    check("复投新单产生待领 99992", kv(r_detail, "待领余款") == 99_992)

    print("== 6. 全局守恒：净资产 + 已领现金 + 待领余额 = 期初净资产 ==")
    index = c.get("/")
    nav = kv(index, "当前净资产")
    payable = kv(index, "已划出待领款余额")
    claimed = 0
    for order_no in ("A001", "A002", "A003", "R0001"):
        claimed += kv(c.get(f"/orders/{order_no}"), "已领现金") or 0
    check("净资产 0", nav == 0)
    check("已领现金合计 50000", claimed == 50_000)
    check("待领余额 950003", payable == 950_003)
    check("净资产 + 已领现金 + 待领 = 1000003",
          (nav or 0) + claimed + (payable or 0) == 1_000_003)

    print(f"\n网页复投演练：{PASS} 通过 / {FAIL} 失败")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
