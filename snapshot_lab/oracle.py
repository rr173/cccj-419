# -*- coding: utf-8 -*-
"""
全局真值记录器（仅测试基础设施，协议参与者不使用它）。

它订阅每次显示变更，维护每台终端"版本 -> 真实上屏时间区间"的权威数据，
从而可以枚举哪些跨屏组合确实曾在某个物理瞬间同时上屏。
第三方校验器只依赖各终端自己的持久日志重建同一套事实，不依赖本模块。
"""
from __future__ import annotations

from typing import Dict, List, Optional, Tuple


class GroundTruth:
    def __init__(self, members: List[str]):
        self.members = list(members)
        # terminal -> version -> [start, end(None 表示仍在显示)]
        self.intervals: Dict[str, Dict[int, list]] = {
            t: {1: [0.0, None]} for t in members
        }
        self.current_version: Dict[str, int] = {t: 1 for t in members}
        # 观察到的全部同时上屏组合（有序元组），含首次观察时间
        self.coexistent: Dict[Tuple[int, ...], float] = {}

    def record_change(self, now: float, term: str, new_version: int) -> None:
        old = self.current_version[term]
        self.intervals[term][old][1] = now
        self.intervals[term].setdefault(new_version, [now, None])
        self.current_version[term] = new_version
        self._sample(now)

    def _sample(self, now: float) -> None:
        combo = tuple(self.current_version[t] for t in self.members)
        self.coexistent.setdefault(combo, now)

    def finalize(self, now: float) -> None:
        # 闭合并补采
        for t in self.members:
            v = self.current_version[t]
            if self.intervals[t][v][1] is None:
                self.intervals[t][v][1] = now
        self._sample(now)

    def version_at(self, term: str, t: float) -> Optional[int]:
        for v, (a, b) in self.intervals[term].items():
            if a <= t <= b:
                return v
        return None

    def tuple_was_coexistent(self, versions: Dict[str, int]) -> bool:
        """逐区间求交：各终端对应版本的显示区间是否存在公共物理时刻。"""
        lo, hi = 0.0, float("inf")
        for t in self.members:
            v = versions[t]
            iv = self.intervals[t].get(v)
            if iv is None:
                return False
            lo = max(lo, iv[0])
            hi = min(hi, float("inf") if iv[1] is None else iv[1])
        return lo <= hi + 1e-9

    def intersection_point(self, versions: Dict[str, int]) -> Optional[float]:
        lo, hi = 0.0, float("inf")
        for t in self.members:
            iv = self.intervals[t].get(versions[t])
            if iv is None:
                return None
            lo = max(lo, iv[0])
            hi = min(hi, float("inf") if iv[1] is None else iv[1])
        return round(lo, 4) if lo <= hi + 1e-9 else None
