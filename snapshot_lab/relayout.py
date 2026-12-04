# -*- coding: utf-8 -*-
"""
安全换版领域模型（与消息协议无关的纯函数部分）。

基本概念：
  - 讲解卡：带唯一编号的正整数；空格用 EMPTY(=0) 表示。
  - 一张卡只属于一个主题；同一主题可以有多张不同的卡。
  - 布局：某台终端一屏的格子序列 list[int]，长度为该屏格数。
  - 组布局：{terminal_id: 布局}，描述一组终端在某一物理瞬间的实际上屏内容。

全组两条安全不变量（换版期间每一个中间布局都必须满足）：
  I1 全组同一张卡最多出现一次（跨屏、屏内都不许重复）；
  I2 每个必讲主题至少有一张该主题的卡正在某屏可见。

换版动作约束：每台终端一次只能整屏替换（一个原子动作），中间允许使用的卡
仅限「原布局上的卡 ∪ 目标布局上的卡 ∪ 本单备用卡」，也可以留空。

本模块给出：
  - 登记/目标/备用卡的合法性校验；
  - 组布局合法性判定 joint_legal；
  - plan_path：在上述约束下做宽度优先搜索，求一条从原布局到目标布局的
    合法切换路径（每步只改一屏，路径上每个组布局都满足 I1/I2），
    并可把若干终端固定为占屏冻结状态；
  - 无占屏也不存在路径时给出原因，供协调器明确拒绝。
"""
from __future__ import annotations

import itertools
from typing import Dict, List, Optional, Tuple

EMPTY = 0

# BFS 保护上限：测试规模内远不会触及，仅作防御性边界
MAX_PLAN_STATES = 2_000_000


# ============================================================ 基础校验
def is_card(x) -> bool:
    return isinstance(x, int) and not isinstance(x, bool) and x >= 1


def validate_registration(members: List[str], cell_sizes: Dict[str, int],
                          card_topics: Dict[int, str],
                          required_topics: List[str],
                          current_layout: Dict[str, List[int]]
                          ) -> Optional[str]:
    """校验一组终端的换版登记。返回 None 表示通过，否则给出拒绝原因。"""
    if not members:
        return "empty_members"
    if set(members) != set(cell_sizes) or set(members) != set(current_layout):
        return "member_layout_mismatch"
    if not card_topics:
        return "empty_card_registry"
    for cid, topic in card_topics.items():
        if not is_card(cid):
            return "bad_card_id"
        if not isinstance(topic, str) or not topic:
            return "bad_topic"
    for t in members:
        n = cell_sizes[t]
        if not isinstance(n, int) or n <= 0:
            return "bad_cell_size"
        lay = current_layout[t]
        if len(lay) != n:
            return "layout_length_mismatch"
        for c in lay:
            if c != EMPTY and not is_card(c):
                return "bad_cell_value"
            if c != EMPTY and c not in card_topics:
                return "card_not_registered"
    if any(tp not in set(card_topics.values()) for tp in required_topics):
        # 必讲主题在本场连一张卡都没有，永远无法满足 I2
        return "required_topic_has_no_card"
    if not joint_legal(current_layout, card_topics, required_topics):
        return "current_layout_illegal"
    return None


def validate_order_input(members: List[str], cell_sizes: Dict[str, int],
                         card_topics: Dict[int, str],
                         required_topics: List[str],
                         current_layout: Dict[str, List[int]],
                         target: Dict[str, List[int]],
                         spares: List[int]) -> Optional[str]:
    """校验换版单的目标布局与备用卡（登记本身应已先通过校验）。"""
    if set(members) != set(target):
        return "target_member_mismatch"
    for t in members:
        if len(target[t]) != cell_sizes[t]:
            return "target_length_mismatch"
        for c in target[t]:
            if c != EMPTY and not is_card(c):
                return "bad_cell_value"
            if c != EMPTY and c not in card_topics:
                return "card_not_registered"
    if len(set(spares)) != len(spares):
        return "duplicate_spare"
    for c in spares:
        if not is_card(c) or c not in card_topics:
            return "spare_not_registered"
    # 目标布局自身必须满足两条安全不变量（办结态必须合法）
    if not joint_legal(target, card_topics, required_topics):
        return "target_layout_illegal"
    return None


# ============================================================ 合法性判定
def joint_legal(layouts: Dict[str, List[int]], card_topics: Dict[int, str],
                required_topics: List[str]) -> bool:
    """一个组布局是否满足 I1（全组卡唯一）与 I2（必讲主题均可见）。"""
    seen = set()
    visible_topics = set()
    for lay in layouts.values():
        for c in lay:
            if c == EMPTY:
                continue
            if c in seen:
                return False
            seen.add(c)
            visible_topics.add(card_topics[c])
    return all(tp in visible_topics for tp in required_topics)


def collect_pool(current_layout: Dict[str, List[int]],
                 target: Dict[str, List[int]],
                 spares: List[int]) -> set:
    """本单期间允许上屏的全部卡：原布局 ∪ 目标布局 ∪ 备用卡。"""
    pool = set(spares)
    for lay in current_layout.values():
        pool.update(c for c in lay if c != EMPTY)
    for lay in target.values():
        pool.update(c for c in lay if c != EMPTY)
    return pool


# ============================================================ 路径规划
def _terminal_cards(layout: Tuple[int, ...]) -> Tuple[int, ...]:
    return tuple(sorted(c for c in layout if c != EMPTY))


def _exact_bfs(members, cell_sizes, card_topics, required_topics,
               origin, target, relevant, spares, held):
    """完备的宽度优先搜索：每步整屏替换一屏，增量维护 I1/I2。

    状态为各屏"持卡集合"元组（屏内位置与中间安全性无关）。只允许本单相关卡
    （原/目标布局 ∪ 备用卡），并通过全局卡位置与主题计数增量剪枝：
      - 新放入的卡当前不得在其它屏上（I1）；
      - 替换后每个必讲主题仍至少一张可见（I2）。
    目标导向剪枝：空闲卡中只考虑"尚未就位的目标卡 + 备用卡"——其它卡永远
    不需要被搬动，纳入它们只会膨胀状态空间，不影响可行性（已用穷举对照验证）。
    屏容量很小（货架图模拟器每屏个位数格子），实际访问状态随本单搬动的卡数
    增长，与全库卡总数解耦。
    """
    start_key = tuple(_terminal_cards(origin[t]) for t in members)
    goal_key = tuple(_terminal_cards(target[t]) for t in members)
    goal_cards = {t: set(_terminal_cards(target[t])) for t in members}
    spare_set = set(spares)
    parent: Dict[tuple, Optional[tuple]] = {start_key: None}
    queue = [start_key]
    head = 0
    while head < len(queue):
        cur = queue[head]
        head += 1
        if len(parent) > MAX_PLAN_STATES:
            return None, "search_space_exhausted"
        # 重建全局卡位置与主题计数
        loc: Dict[int, Optional[str]] = {c: None for c in relevant}
        cnt: Dict[str, int] = {}
        for i, t in enumerate(members):
            for c in cur[i]:
                loc[c] = t
                cnt[card_topics[c]] = cnt.get(card_topics[c], 0) + 1
        # 尚未就位的目标卡：只有这些卡（与备用卡）值得被搬上某屏
        misplaced = set()
        for i, t in enumerate(members):
            misplaced |= (goal_cards[t] - set(cur[i]))
        useful = misplaced | spare_set
        for i, t in enumerate(members):
            if t in held:
                continue
            n = cell_sizes[t]
            old = set(cur[i])
            free = [c for c in relevant if loc.get(c) is None and c in useful]
            old_sorted = sorted(old)
            for keep_mask in range(1 << len(old_sorted)):
                kept = tuple(old_sorted[j] for j in range(len(old_sorted))
                             if keep_mask & (1 << j))
                cap = n - len(kept)
                for k in range(0, min(cap, len(free)) + 1):
                    for add in itertools.combinations(free, k):
                        new_cards = tuple(sorted(set(kept) | set(add)))
                        if new_cards == cur[i]:
                            continue
                        removed = old - set(kept)
                        added = set(add)
                        for c in removed:
                            tp = card_topics[c]
                            cnt[tp] -= 1
                        for c in added:
                            tp = card_topics[c]
                            cnt[tp] = cnt.get(tp, 0) + 1
                        ok = all(cnt.get(tp, 0) >= 1
                                 for tp in required_topics)
                        for c in removed:
                            tp = card_topics[c]
                            cnt[tp] += 1
                        for c in added:
                            tp = card_topics[c]
                            cnt[tp] -= 1
                        if not ok:
                            continue
                        nxt = list(cur)
                        nxt[i] = new_cards
                        nxt = tuple(nxt)
                        if nxt in parent:
                            continue
                        parent[nxt] = cur
                        if nxt == goal_key:
                            return parent, None
                        queue.append(nxt)
    if goal_key not in parent:
        return None, "no_feasible_path"
    return parent, None


def plan_path(members: List[str], cell_sizes: Dict[str, int],
              card_topics: Dict[int, str], required_topics: List[str],
              origin: Dict[str, List[int]], target: Dict[str, List[int]],
              spares: List[int],
              held: Optional[Dict[str, List[int]]] = None
              ) -> Tuple[Optional[List[Dict[str, Tuple[int, ...]]]], Optional[str]]:
    """求从 origin 到 target 的合法换版路径。

    held 给出当前被占屏冻结的终端及其固定布局；这些终端在路径中不可改变。
    返回 (path, None)：path 是组布局序列，path[0]==origin，末项==target，
    相邻两项恰好一屏不同，且每项都通过 joint_legal。
    无路径时返回 (None, 原因)。
    """
    held = held or {}
    origin = {t: tuple(origin[t]) for t in members}
    target = {t: tuple(target[t]) for t in members}
    held = {t: tuple(lay) for t, lay in held.items()}

    for t, lay in held.items():
        if t not in members:
            return None, "unknown_held_terminal"
        if lay != origin[t]:
            return None, "held_layout_drift"
        if lay != target[t]:
            return None, "held_terminal_not_at_target"

    relevant = sorted(collect_pool(
        {t: list(origin[t]) for t in members},
        {t: list(target[t]) for t in members}, spares))
    start_key = tuple(_terminal_cards(origin[t]) for t in members)
    goal_key = tuple(_terminal_cards(target[t]) for t in members)
    if start_key == goal_key:
        return [dict(origin)], None
    if not joint_legal(origin, card_topics, required_topics) or \
            not joint_legal(target, card_topics, required_topics):
        return None, "endpoint_illegal"

    parent, err = _exact_bfs(
        members, cell_sizes, card_topics, required_topics,
        origin, target, relevant, spares, held)
    if err is not None:
        return None, err

    rev = [goal_key]
    while parent[rev[-1]] is not None:
        rev.append(parent[rev[-1]])
    rev.reverse()

    # 物化：相邻持卡状态只有一屏的持卡集合变化，因此逐屏沿用上一布局，
    # 仅重排发生变化的那一屏，保证物化后相邻组布局也恰好一屏不同。
    path = [dict(origin)]
    for idx in range(1, len(rev)):
        prev_layout = path[-1]
        cur_key = rev[idx]
        prev_key = rev[idx - 1]
        nxt_layout = dict(prev_layout)
        for idx_t, t in enumerate(members):
            if cur_key[idx_t] == prev_key[idx_t]:
                continue  # 该屏持卡集合未变：精确沿用上一布局
            cards = list(cur_key[idx_t])
            n = cell_sizes[t]
            if idx == len(rev) - 1:
                nxt_layout[t] = tuple(target[t])          # 终点用精确目标
            elif tuple(sorted(cards)) == _terminal_cards(origin[t]):
                nxt_layout[t] = tuple(origin[t])          # 回到原集合用原摆放
            else:
                lay = [EMPTY] * n                          # 中间态左对齐
                for j, c in enumerate(cards[:n]):
                    lay[j] = c
                nxt_layout[t] = tuple(lay)
        path.append(nxt_layout)
    # 防御性复核：每步只动一屏且全程满足 I1/I2
    for a, b in zip(path, path[1:]):
        if sum(1 for t in members if a[t] != b[t]) != 1:
            return None, "path_reconstruction_error"
    for stt in path:
        if not joint_legal(stt, card_topics, required_topics):
            return None, "path_invariant_violation"
    return path, None


def explain_blockage(members, cell_sizes, card_topics, required_topics,
                     origin, target, spares, held) -> str:
    """区分「占屏一时挡住」与「根本没有合法路径」。

    占屏约束下无路、但解除全部占屏后有路 -> blocked_by_hold（原单等待）；
    即使无占屏也无路 -> no_feasible_path（明确拒绝）。
    """
    _, reason_held = plan_path(
        members, cell_sizes, card_topics, required_topics,
        origin, target, spares, held=held)
    if reason_held is None:
        return ""
    free_path, reason_free = plan_path(
        members, cell_sizes, card_topics, required_topics,
        origin, target, spares, held=None)
    if free_path is not None:
        return "blocked_by_hold"
    return reason_free or "no_feasible_path"
