# -*- coding: utf-8 -*-
"""
培训室终端：每台终端独立保存一块显示区（小型整数格子）的显示状态。

参与的跨屏快照协议（无枢轴对称交会 / decentralized rendezvous）：
  1) 协调器广播 BEGIN：终端在收到的同一原子时刻登记观察点——
     记录当前版本（候选）与观察时刻 t0，写入持久日志。
  2) 协调器对每个终端单独做 CONFIRM 交会：
     - 终端自 t0 以来若未变过屏，则应答 READY：候选版本在 [t0, now]
       整个区间一直显示（本地持久历史可核验）；
     - 期间若变过屏，应答 STALE：协调器只对该终端重发一次 BEGIN
       重新采样（其它终端的观察点不受影响）。
  3) 全部成员 READY 的瞬间，协调器取各观察区间的交集：
     每个成员的候选版本在公共区间内持续显示 ⇒ 该组合曾同时上屏。
  4) 冻结记录 COMMIT 到各终端持久保存，之后显示刷新永不改变它。

特点：不锁屏、不暂停改图、无共享数据库；单成员变动只触发单点重采样，
不需要全盘重启；通信有限恢复后由重传保证完成。
"""
from __future__ import annotations

from typing import Dict, List, Optional

from engine import Actor


class Terminal(Actor):
    RPC_TIMEOUT = 1.2

    def __init__(self, sim, aid: str, grid_size: int):
        super().__init__(sim, aid)
        self.grid_size = grid_size
        self.grid: List[int] = [1] * grid_size
        self.version = 0
        self.vclock: Dict[str, int] = {aid: 0}
        # 版本历史：version -> {grid, vclock, start, end, start_event, end_event}
        self.history: Dict[int, dict] = {}
        # 已冻结并持久保存的快照
        self.local_snapshots: Dict[str, dict] = {}
        # 进行中的观察点：snap_id -> {version, t0, stale, generation}
        self.observing: Dict[str, dict] = {}
        self._open_version(start_time=0.0, start_event="INIT")

    # ============================================================ 版本管理
    def _open_version(self, start_time: float, start_event: str) -> None:
        v = self.version + 1
        self.version = v
        self.vclock = dict(self.vclock)
        self.vclock[self.aid] = self.vclock.get(self.aid, 0) + 1
        self.history[v] = {
            "version": v,
            "grid": list(self.grid),
            "vclock": dict(self.vclock),
            "start": round(start_time, 4),
            "end": None,
            "start_event": start_event,
            "end_event": None,
        }

    def _close_version(self, end_time: float, end_event: str) -> None:
        rec = self.history.get(self.version)
        if rec is not None and rec["end"] is None:
            rec["end"] = round(end_time, 4)
            rec["end_event"] = end_event

    def change_display(self, new_grid: List[int], reason: str) -> None:
        """后台改图落地：立即生效，不因任何截图请求而暂停或锁定。"""
        if not self.alive:
            return
        if new_grid == self.grid:
            return
        change_id = self.sim.next_id("chg")
        self.log("display_change", {
            "change_id": change_id,
            "old_version": self.version,
            "old_grid": list(self.grid),
            "new_grid": list(new_grid),
            "reason": reason,
        })
        self._close_version(self.sim.now, change_id)
        self.grid = list(new_grid)
        self._open_version(self.sim.now, change_id)

        # 所有观察点：本地一变屏即标记过期（不锁显示，仅登记事实）
        for snap_id, obs in list(self.observing.items()):
            if not obs["stale"]:
                obs["stale"] = True
                obs["stale_at"] = round(self.sim.now, 4)
                self.log("observation_stale", {
                    "snap_id": snap_id, "change_id": change_id,
                    "observed_version": obs["version"],
                })

    def version_at(self, t: float) -> Optional[int]:
        candidates = [
            v for v, rec in self.history.items()
            if rec["start"] <= t and (rec["end"] is None or t <= rec["end"])
        ]
        return max(candidates) if candidates else None

    def proof_of(self, version: int) -> dict:
        rec = self.history[version]
        return {
            "terminal": self.aid,
            "version": version,
            "grid": list(rec["grid"]),
            "vclock": dict(rec["vclock"]),
            "shown_from": rec["start"],
            "shown_to": rec["end"],
            "start_event": rec["start_event"],
            "end_event": rec["end_event"],
        }

    def current_proof(self) -> dict:
        return self.proof_of(self.version)

    # ============================================================ 消息分发
    def dispatch(self, payload: dict) -> dict:
        ptype = payload["type"]
        if ptype == "BEGIN":
            return self._on_begin(payload)
        if ptype == "CONFIRM":
            return self._on_confirm(payload)
        if ptype == "COMMIT":
            return self._on_commit(payload)
        if ptype == "STATE_QUERY":
            return {"type": "STATE_REPLY", "proof": self.current_proof()}
        raise ValueError(f"{self.aid} 未知消息类型 {ptype}")

    # ------------------------------------------------- 观察点登记（原子）
    def _on_begin(self, payload: dict) -> dict:
        snap_id = payload["snap_id"]
        gen = payload.get("generation", 1)
        now = round(self.sim.now, 4)
        # 同一代次的重传必须幂等：保留最早观察点
        existing = self.observing.get(snap_id)
        if existing is not None and existing["generation"] == gen:
            proof = self.proof_of(existing["version"])
            self.log("begin_dedup", {
                "snap_id": snap_id, "generation": gen,
                "version": existing["version"],
            })
            return {"type": "BEGIN_ACK", "terminal": self.aid,
                    "snap_id": snap_id, "generation": gen,
                    "proof": proof, "observed_at": existing["t0"]}

        # 新代次：在收到消息的同一原子时刻采样当前显示版本
        proof = self.current_proof()
        self.observing[snap_id] = {
            "generation": gen,
            "version": self.version,
            "t0": now,
            "stale": False,
            "stale_at": None,
        }
        self.log("observation_registered", {
            "snap_id": snap_id, "generation": gen,
            "proof": proof, "observed_at": now,
            "vclock": dict(self.vclock),
        })
        return {"type": "BEGIN_ACK", "terminal": self.aid,
                "snap_id": snap_id, "generation": gen,
                "proof": proof, "observed_at": now}

    # ------------------------------------------------- 交会确认（单轮）
    def _on_confirm(self, payload: dict) -> dict:
        snap_id = payload["snap_id"]
        gen = payload.get("generation", 1)
        obs = self.observing.get(snap_id)
        now = round(self.sim.now, 4)
        if obs is None or obs["generation"] != gen:
            return {"type": "STALE", "terminal": self.aid,
                    "snap_id": snap_id, "generation": gen,
                    "reason": "no_observation"}
        if obs["stale"]:
            # 自观察点以来变过屏：候选失效，协调器将只重采样本终端
            self.log("confirm_stale", {
                "snap_id": snap_id, "generation": gen,
                "stale_at": obs["stale_at"],
            })
            return {"type": "STALE", "terminal": self.aid,
                    "snap_id": snap_id, "generation": gen,
                    "reason": "display_changed",
                    "stale_at": obs["stale_at"]}

        # 未变过屏：候选版本在 [t0, now] 持续显示。
        # 用持久历史再核验一次，不信任内存标志位。
        rec = self.history[obs["version"]]
        if not (rec["start"] <= obs["t0"] and
                (rec["end"] is None or now <= rec["end"] + 1e-9)):
            return {"type": "STALE", "terminal": self.aid,
                    "snap_id": snap_id, "generation": gen,
                    "reason": "history_mismatch"}
        proof = self.proof_of(obs["version"])
        self.log("confirm_ready", {
            "snap_id": snap_id, "generation": gen,
            "version": obs["version"], "t0": obs["t0"],
            "confirmed_at": now,
        })
        return {
            "type": "READY",
            "terminal": self.aid,
            "snap_id": snap_id,
            "generation": gen,
            "proof": proof,
            "observed_at": obs["t0"],
            "confirmed_at": now,
        }

    # ---------------------------------------------------------- 冻结提交
    def _on_commit(self, payload: dict) -> dict:
        snap_id = payload["snap_id"]
        if snap_id in self.local_snapshots:
            return {"type": "COMMIT_ACK", "terminal": self.aid, "snap_id": snap_id}
        record = payload["record"]
        # 本地持久化：之后本终端如何变屏，这份内容都不再改变
        self.local_snapshots[snap_id] = record
        self.log("snapshot_frozen_locally", {
            "snap_id": snap_id,
            "frozen_hash": record["frozen_hash"],
            "local_version": record["tuple"][self.aid]["version"],
        })
        self.observing.pop(snap_id, None)
        return {"type": "COMMIT_ACK", "terminal": self.aid, "snap_id": snap_id}

    # -------------------------------------------------------------- 重启
    def reboot(self) -> None:
        """模拟终端重启：进程死亡再拉起，磁盘日志保留，内存态由日志重建。"""
        self.log("terminal_reboot_start", {"alive_before": self.alive})
        self.alive = False
        self.sim.schedule(2.0, self._recover)

    def _recover(self) -> None:
        # 从持久日志重建显示状态与版本历史；观察点是易失协议态，重启后作废，
        # 协调器的 CONFIRM 会收到 STALE 并仅对本终端重新 BEGIN。
        self.grid = [1] * self.grid_size
        self.version = 0
        self.vclock = {self.aid: 0}
        self.history = {}
        self.observing = {}
        self.outstanding = {}
        self.reply_cache = {}
        self._timers = {}
        self._open_version(0.0, "INIT")
        for entry in self.journal:
            if entry["type"] == "display_change":
                d = entry["detail"]
                self.version = d["old_version"]
                self.grid = list(d["old_grid"])
                self.history[d["old_version"]]["end"] = entry["time"]
                self.grid = list(d["new_grid"])
                self._open_version(entry["time"], d["change_id"])
        self.alive = True
        self.log("terminal_reboot_done", {
            "restored_version": self.version,
            "history_versions": sorted(self.history.keys()),
        })
