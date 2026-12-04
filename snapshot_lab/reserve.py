# -*- coding: utf-8 -*-
"""
教具预约/分窗领取领域模型（与消息协议无关的纯函数部分）。

对象：
  - 物品项：[(item, qty), ...]，item 为非空字符串，qty 为正整数；
  - 窗口库存：{window: {item: qty}}，只登记本机可见的可用余量；
  - 预约申请：一份后台已登记交卷申请对应一份物品需求。

本模块只做确定性计算与校验，不持有任何运行期状态，便于后台、窗口与
第三方审计器各自独立复核同一份结果。
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple

from engine import canonical, sha256_text


# ------------------------------------------------------------- 物品项校验
def normalize_items(items: Any) -> List[List[Any]]:
    """把 dict / 成对列表统一成排序后的 [[item, qty], ...]，并逐项校验。

    每项申领件数必须是正整数；物品编号为非空字符串。
    """
    if isinstance(items, dict):
        pairs = list(items.items())
    elif isinstance(items, (list, tuple)):
        pairs = []
        for pair in items:
            if not isinstance(pair, (list, tuple)) or len(pair) != 2:
                raise ValueError("物品项必须是 (item, qty) 成对出现")
            pairs.append(tuple(pair))
    else:
        raise ValueError("物品项必须是 dict 或 (item, qty) 列表")
    out: List[List[Any]] = []
    seen = set()
    for item, qty in pairs:
        if not isinstance(item, str) or not item:
            raise ValueError(f"物品编号必须是非空字符串: {item!r}")
        if item in seen:
            raise ValueError(f"物品 {item} 重复出现，请合并为一项")
        # bool 是 int 的子类，显式排除
        if not isinstance(qty, int) or isinstance(qty, bool) or qty <= 0:
            raise ValueError(f"物品 {item} 的件数必须是正整数: {qty!r}")
        seen.add(item)
        out.append([item, qty])
    if not out:
        raise ValueError("申领物品不能为空")
    out.sort(key=lambda x: x[0])
    return out


def items_dict(items: Any) -> Dict[str, int]:
    return {item: qty for item, qty in normalize_items(items)}


def items_fingerprint(items: Any) -> str:
    """物品需求内容指纹：同内容同指纹，与书写顺序无关。"""
    return sha256_text(canonical({"items": normalize_items(items)}))


def reservation_fingerprint(app_id: str, items: Any) -> str:
    return sha256_text(canonical({
        "app_id": app_id, "items": normalize_items(items)}))


def claim_fingerprint(res_id: str, item: str, qty: int) -> str:
    return sha256_text(canonical({
        "res_id": res_id, "item": item, "qty": qty}))


# ------------------------------------------------------------- 库存算术
def copy_stock(stock: Dict[str, Dict[str, int]]) -> Dict[str, Dict[str, int]]:
    return {w: dict(stock.get(w, {})) for w in stock}


def total_available(available: Dict[str, Dict[str, int]],
                    item: str) -> int:
    return sum(int(pool.get(item, 0)) for pool in available.values())


def check_sufficient(available: Dict[str, Dict[str, int]],
                     requested: Dict[str, int]
                     ) -> Dict[str, int]:
    """返回缺口表 {item: missing}；空 dict 表示整套库存都留得足。"""
    shortage: Dict[str, int] = {}
    for item, need in sorted(requested.items()):
        gap = need - total_available(available, item)
        if gap > 0:
            shortage[item] = gap
    return shortage


def plan_allocation(available: Dict[str, Dict[str, int]],
                    requested: Dict[str, int],
                    window_order: List[str]
                    ) -> Tuple[Dict[str, Dict[str, int]], Dict[str, int]]:
    """按固定窗口顺序做确定性贪心分配。

    只有在整套需求都能满足时才返回完整分配；任一物品不足则返回缺口表，
    调用方必须整单拒绝、不得按部分结果留库存。

    返回 (allocation, shortage)：
      allocation = {window: {item: qty}}（不含零分配窗口）
      shortage   = {item: missing}（非空即代表拒绝）
    纯函数：不修改入参 available。
    """
    alloc: Dict[str, Dict[str, int]] = {w: {} for w in window_order}
    shortage: Dict[str, int] = {}
    for item, need0 in sorted(requested.items()):
        need = need0
        for w in window_order:
            if need == 0:
                break
            free = int(available.get(w, {}).get(item, 0))
            if free <= 0:
                continue
            take = min(free, need)
            alloc[w][item] = take
            need -= take
        if need > 0:
            shortage[item] = need
    if shortage:
        # 不足时不允许留下任何部分预留
        return {}, shortage
    return {w: d for w, d in alloc.items() if d}, {}


def allocation_totals(allocation: Dict[str, Dict[str, int]]
                      ) -> Dict[str, int]:
    """把分窗口分配汇总成物品总件数（应与申请逐项相等）。"""
    totals: Dict[str, int] = {}
    for pool in allocation.values():
        for item, qty in pool.items():
            totals[item] = totals.get(item, 0) + qty
    return dict(sorted(totals.items()))


def deduct_hold(available: Dict[str, Dict[str, int]],
                allocation: Dict[str, Dict[str, int]]) -> None:
    """确认预约时原子扣减各窗口可用余量（原地修改）。"""
    for w, pool in allocation.items():
        bucket = available.setdefault(w, {})
        for item, qty in pool.items():
            cur = int(bucket.get(item, 0))
            if cur < qty:
                # 由 plan_allocation 保证不会发生；保留断言式防御
                raise RuntimeError(
                    f"窗口 {w} 物品 {item} 可用 {cur} 不足以留 {qty}")
            bucket[item] = cur - qty


def add_back(available: Dict[str, Dict[str, int]], window: str,
             released: Dict[str, int]) -> None:
    """窗口确认收回未领部分后，把库存加回该窗口可用池（原地修改）。"""
    bucket = available.setdefault(window, {})
    for item, qty in released.items():
        bucket[item] = int(bucket.get(item, 0)) + int(qty)


def remaining_of(reservation_items: Dict[str, int],
                 issued: Dict[str, int], item: str) -> int:
    """某窗口预约中某物品尚未领取的件数。"""
    return int(reservation_items.get(item, 0)) - int(issued.get(item, 0))


def released_on_revoke(allocation: Dict[str, int],
                       issued: Dict[str, int]) -> Dict[str, int]:
    """取消预约时窗口应收回的未领部分：预留件数 − 已发出件数。"""
    out: Dict[str, int] = {}
    for item, qty in allocation.items():
        left = qty - int(issued.get(item, 0))
        if left > 0:
            out[item] = left
    return dict(sorted(out.items()))
