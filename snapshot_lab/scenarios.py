# -*- coding: utf-8 -*-
"""
测试场景定义。

场景一 torn（题面反例，两屏）：
  起初 (1,1)，朴素读取器先读左屏得 1；随后左变 2、右变 2；再读右屏得 2。
  组合 (1,2) 从未同时上屏，朴素结果必须被校验器拒绝；
  同一时点让正式协议截图，入册组合必须真实同时存在。
  另测"每次读后都更改一个区域"的交错节奏。

场景二 churn（三屏，管理端持续改图）：
  后台以高频、错峰节奏不停改三个区域，期间多次请求截图。
  协议不等待静止、不锁屏，每次入册组合都要通过逐区间求交验证。

场景三 stress（三屏，通信中断与终端重启）：
  制造两段有限时间的网络分区和一次终端重启，验证有限通信恢复后完成。
"""
from __future__ import annotations

from typing import Dict, List

from engine import Actor
from oracle import GroundTruth


class NaiveReader(Actor):
    """朴素逐屏读取器：只做独立 RPC 读，不做任何一致性协调。

    它代表被题面反例否定的做法：读到的两个版本可能从未同时上屏。
    """

    def __init__(self, sim, members: List[str], ground: GroundTruth):
        super().__init__(sim, "naive_reader")
        self.members = list(members)
        self.ground = ground
        self.records = []

    def read_one(self, term: str, tag: str):
        def _reply(reply):
            rec = {
                "tag": tag,
                "terminal": term,
                "version": reply["proof"]["version"],
                "grid": reply["proof"]["grid"],
                "read_at": round(self.sim.now, 4),
            }
            self.log("naive_single_read", rec)
            self.records.append(rec)

        self.rpc_send(term, {"type": "STATE_QUERY"}, timeout=6.0, on_reply=_reply)

    def assemble_from_single_reads(self, req_id: str, tags: List[str]):
        """把此前若干次独立单读拼成一条"截图"（题面反例做法）。

        两次读取之间屏幕可以变化，因此拼出的组合可能从未同时上屏。
        """
        by_tag = {r["tag"]: r for r in self.records if "tag" in r}
        reads = [by_tag[tag] for tag in tags]
        tuple_versions = {r["terminal"]: r["version"] for r in reads}
        record = {
            "req_id": req_id,
            "finished_at": round(self.sim.now, 4),
            "reads": reads,
            "tuple_versions": tuple_versions,
            "coexistent_in_truth": self.ground.tuple_was_coexistent(tuple_versions),
        }
        self.log("naive_snapshot_assembled", record)
        self.records.append({"naive_snapshot": record})

    def naive_snapshot(self, req_id: str) -> None:
        """顺序逐屏读取，拼成一条"截图"（可能是撕裂的）。"""
        reads: Dict[str, dict] = {}
        state = {"done": False}

        def _step(i: int):
            if i >= len(self.members):
                state["done"] = True
                tuple_versions = {t: reads[t]["version"] for t in self.members}
                record = {
                    "req_id": req_id,
                    "finished_at": round(self.sim.now, 4),
                    "reads": [reads[t] for t in self.members],
                    "tuple_versions": tuple_versions,
                    "coexistent_in_truth": self.ground.tuple_was_coexistent(
                        tuple_versions),
                }
                self.log("naive_snapshot_assembled", record)
                self.records.append({"naive_snapshot": record})
                return
            term = self.members[i]
            self.rpc_send(term, {"type": "STATE_QUERY"}, timeout=6.0,
                          on_reply=lambda reply, idx=i: _got(reply, idx))

        def _got(reply, idx):
            term = self.members[idx]
            reads[term] = {
                "terminal": term,
                "version": reply["proof"]["version"],
                "grid": reply["proof"]["grid"],
                "read_at": round(self.sim.now, 4),
            }
            self.log("naive_snapshot_read", reads[term] | {"req_id": req_id})
            _step(idx + 1)

        _step(0)


def make_writer(sim, terminals, ground: GroundTruth, members: List[str],
                rng, until: float, gap_range=(1.0, 2.2),
                max_changes: int = 10_000):
    """后台改图驱动器：持续、错峰地改各屏（绝不因截图暂停）。"""
    counters = {t: 1 for t in members}

    def _loop(n_left=None):
        if sim.now >= until:
            return
        term = rng.choice(members)
        counters[term] += 1
        v = counters[term]
        new_grid = [v] * terminals[term].grid_size
        terminals[term].change_display(new_grid, reason="backend_change")
        ground.record_change(sim.now, term, terminals[term].version)
        gap = rng.uniform(*gap_range)
        sim.schedule(gap, _loop)

    return _loop


def change_one(sim, term, terminals, ground: GroundTruth, value: int):
    """确定性单次改图（用于反例编排）。"""
    new_grid = [value] * terminals[term].grid_size
    terminals[term].change_display(new_grid, reason="scripted_change")
    ground.record_change(sim.now, term, terminals[term].version)
