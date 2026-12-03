# -*- coding: utf-8 -*-
"""
协调器（教员端）：发起跨屏截图、维护每终端独立观察点、组装并冻结记录。

对称交会协议（无枢轴、无全局锁）：
  1) 向各终端发 BEGIN(g)，终端原子登记观察点（候选版本 + 时刻 t0）。
  2) 向各终端发 CONFIRM(g)：
     READY ⇒ 该终端自 t0 起未变屏，候选版本在 [t0, confirmed_at] 持续显示；
     STALE ⇒ 只对该终端把代次 g+1 重新 BEGIN 再 CONFIRM，其它终端不受影响。
  3) 全部 READY 后，对所有观察区间 [t0, confirmed_at] 与各版本真实上屏
     区间做求交，得到公共物理时刻，即组合同时上屏的证据，然后冻结。
  4) COMMIT 写入每台终端的持久元数据，显示刷新永不影响冻结内容。

全程不等待系统静止、不暂停改图、不要求共享数据库；通信有限恢复后，
RPC 重传保证协议最终完成（每终端有尝试上限，超出则请求失败并如实记录）。
"""
from __future__ import annotations

from typing import Dict, List

from engine import Actor, canonical, sha256_text


class Coordinator(Actor):
    RPC_TIMEOUT = 1.2
    MAX_GENERATIONS = 120          # 单终端最大重采样代次
    MAX_TOTAL_STEPS = 400         # 单请求最大协议步数（有界，不无限重试）

    def __init__(self, sim, members: List[str]):
        super().__init__(sim, "coordinator")
        self.members = list(members)
        self.snapshots: Dict[str, dict] = {}
        self.requests: Dict[str, dict] = {}

    # -------------------------------------------------------------- 入口
    def request_snapshot(self, snap_id: str, label: str = "") -> None:
        req = {
            "snap_id": snap_id,
            "label": label,
            "state": "running",
            "steps": 0,
            # 每终端独立的观察状态
            "term": {
                t: {"generation": 0, "stage": "new",
                    "proof": None, "t0": None, "confirmed_at": None}
                for t in self.members
            },
            "frozen": None,
            "history": [],
        }
        self.requests[snap_id] = req
        self.log("snapshot_requested", {"snap_id": snap_id, "label": label})
        for t in self.members:
            self._begin(snap_id, t)

    def _tick(self, req: dict) -> bool:
        req["steps"] += 1
        if req["steps"] > self.MAX_TOTAL_STEPS:
            req["state"] = "exhausted"
            self.log("snapshot_steps_exhausted", {"snap_id": req["snap_id"]})
            return False
        return True

    # --------------------------------------------------------- BEGIN 阶段
    def _begin(self, snap_id: str, term: str) -> None:
        req = self.requests[snap_id]
        if req["state"] != "running":
            return
        if not self._tick(req):
            return
        st = req["term"][term]
        st["generation"] += 1
        gen = st["generation"]
        if gen > self.MAX_GENERATIONS:
            req["state"] = "exhausted"
            self.log("snapshot_generations_exhausted",
                     {"snap_id": snap_id, "terminal": term})
            return
        st["stage"] = "begin"
        self.log("begin_sent", {
            "snap_id": snap_id, "terminal": term, "generation": gen,
        })
        self.rpc_send(term, {
            "type": "BEGIN", "snap_id": snap_id, "generation": gen,
        }, timeout=self.RPC_TIMEOUT,
           on_reply=lambda reply, s=snap_id, x=term: self._on_begin_ack(s, x, reply))

    def _on_begin_ack(self, snap_id: str, term: str, reply: dict) -> None:
        req = self.requests.get(snap_id)
        if req is None or req["state"] != "running":
            return
        st = req["term"][term]
        if reply["generation"] != st["generation"]:
            return  # 过期代次的迟到应答
        st["stage"] = "observed"
        st["proof"] = reply["proof"]
        st["t0"] = reply["observed_at"]
        self.log("observation_collected", {
            "snap_id": snap_id, "terminal": term,
            "generation": reply["generation"],
            "version": reply["proof"]["version"],
            "observed_at": reply["observed_at"],
        })
        self._confirm(snap_id, term)

    # ------------------------------------------------------- CONFIRM 阶段
    def _confirm(self, snap_id: str, term: str) -> None:
        req = self.requests.get(snap_id)
        if req is None or req["state"] != "running":
            return
        if not self._tick(req):
            return
        st = req["term"][term]
        st["stage"] = "confirm"
        self.rpc_send(term, {
            "type": "CONFIRM",
            "snap_id": snap_id,
            "generation": st["generation"],
        }, timeout=self.RPC_TIMEOUT,
           on_reply=lambda reply, s=snap_id, x=term: self._on_confirm_reply(s, x, reply))

    def _on_confirm_reply(self, snap_id: str, term: str, reply: dict) -> None:
        req = self.requests.get(snap_id)
        if req is None or req["state"] != "running":
            return
        st = req["term"][term]
        if reply.get("generation") != st["generation"]:
            return  # 过期代次
        if reply["type"] == "STALE":
            # 仅该终端候选失效：精准重采样，其他终端的观察点保留
            self.log("member_stale_resample", {
                "snap_id": snap_id, "terminal": term,
                "generation": st["generation"],
                "reason": reply.get("reason"),
            })
            req["history"].append({
                "terminal": term, "failed_generation": st["generation"],
                "reason": reply.get("reason"),
            })
            self._begin(snap_id, term)
            return

        # READY：该终端观察区间内持续显示候选版本
        st["stage"] = "ready"
        st["proof"] = reply["proof"]
        st["t0"] = reply["observed_at"]
        st["confirmed_at"] = reply["confirmed_at"]
        self.log("member_ready", {
            "snap_id": snap_id, "terminal": term,
            "generation": st["generation"],
            "version": reply["proof"]["version"],
            "observed_at": reply["observed_at"],
            "confirmed_at": reply["confirmed_at"],
        })
        if all(req["term"][t]["stage"] == "ready" for t in self.members):
            self._assemble(snap_id)

    # ----------------------------------------------------------- 组装冻结
    def _assemble(self, snap_id: str) -> None:
        req = self.requests[snap_id]
        # 协调器侧独立校验：
        # 1) 每个成员 READY 应答中的版本与其观察区间自洽
        # 2) 所有观察区间 [t0, confirmed_at] 存在公共交集
        lo = 0.0
        hi = float("inf")
        tuple_rec = {}
        witnesses = {}
        for t in self.members:
            st = req["term"][t]
            proof = st["proof"]
            if proof["version"] != st["proof"]["version"]:
                self._reject(snap_id, t, "version_mismatch")
                return
            # 观察区间必须落在该版本真实上屏区间内
            if proof["shown_from"] > st["t0"] + 1e-9:
                self._reject(snap_id, t, "t0_before_version_start")
                return
            if proof["shown_to"] is not None and st["confirmed_at"] > proof["shown_to"] + 1e-9:
                self._reject(snap_id, t, "confirm_after_version_end")
                return
            lo = max(lo, st["t0"])
            hi = min(hi, st["confirmed_at"])
            tuple_rec[t] = proof
            witnesses[t] = {
                "observed_at": st["t0"],
                "confirmed_at": st["confirmed_at"],
                "generation": st["generation"],
                "shown_from": proof["shown_from"],
                "shown_to_open": proof["shown_to"],
            }
        if lo > hi + 1e-9:
            self.log("coordinator_empty_intersection", {"snap_id": snap_id})
            # 理论上不该发生（READY 已保证各区间覆盖到各自 confirm 时刻），
            # 保守处理：全部重采
            for t in self.members:
                self._begin(snap_id, t)
            return

        common_instant = round(lo, 4)
        record = {
            "snap_id": snap_id,
            "label": req["label"],
            "frozen_at": round(self.sim.now, 4),
            "members": list(self.members),
            "common_instant": common_instant,
            "intersection": {"from": round(lo, 4), "until": round(hi, 4)},
            "tuple": tuple_rec,
            "witnesses": witnesses,
            "steps_used": req["steps"],
            "resample_history": req["history"],
        }
        record["frozen_hash"] = sha256_text(canonical({
            k: v for k, v in record.items() if k != "frozen_hash"
        }))
        req["frozen"] = record
        req["state"] = "frozen"
        self.snapshots[snap_id] = record
        self.log("snapshot_frozen", {
            "snap_id": snap_id,
            "frozen_hash": record["frozen_hash"],
            "common_instant": common_instant,
            "versions": {t: p["version"] for t, p in tuple_rec.items()},
            "steps_used": req["steps"],
            "resamples": len(req["history"]),
        })
        self._commit(snap_id)

    def _reject(self, snap_id: str, term: str, reason: str) -> None:
        self.log("coordinator_rejected_member", {
            "snap_id": snap_id, "terminal": term, "reason": reason,
        })
        self._begin(snap_id, term)

    def dispatch(self, payload: dict) -> dict:
        # 终端主动消息在本协议中不存在；保留接口以符合引擎约定
        raise ValueError(f"coordinator 未知消息 {payload.get('type')}")

    def _commit(self, snap_id: str) -> None:
        record = self.requests[snap_id]["frozen"]
        pending = set(self.members)

        def _ack(reply, s=snap_id, p=pending):
            term = reply.get("terminal")
            p.discard(term)
            self.log("commit_ack", {"snap_id": s, "terminal": term})
            if not p:
                self.log("snapshot_durable_everywhere", {"snap_id": s})

        for term in self.members:
            self.rpc_send(term, {
                "type": "COMMIT", "snap_id": snap_id, "record": record,
            }, timeout=self.RPC_TIMEOUT, on_reply=_ack)
