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
from exercise import apply_swap, grade, replay_answer, same_term, verify_handoff_state
from relayout import EMPTY, is_card, joint_legal
import reserve as resv


class Terminal(Actor):
    RPC_TIMEOUT = 1.2
    # 断联期间本地操作向后台复制的重试与兜底节拍
    SYNC_TIMEOUT = 2.0
    SYNC_TICK = 3.0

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
        # ============================================================
        # 整理练习状态（本终端本地持久，不共享数据库）
        # exercises[ex_id] = {
        #   header, term:{id,number}, answer, ops:{op_id:{op,result,synced}},
        #   op_order, submission|None, role: owner|former, handing_order|None
        # }
        self.exercises: Dict[str, dict] = {}
        # ============================================================
        # 安全换版状态（本终端本地持久，不共享数据库）
        # hold = None 未占屏；否则为本地确认时刻固定的整屏内容（含确认信息）
        self.hold: Optional[dict] = None
        # relayout_orders[order_id] = {
        #   group, step, layout, status: active|cleared, applied: bool,
        #   last_applied_layout
        # }
        self.relayout_orders: Dict[str, dict] = {}
        # ============================================================
        # 教具窗口状态（本窗口本地持久，不共享数据库）
        # stock_reg = {item: qty}：教员登记的起始库存（登记后不可改内容）
        self.stock_reg: Optional[dict] = None
        # reservations[res_id] = {
        #   app_id, items:{item:qty}（本窗口预留）, status: confirmed|revoked,
        #   issued:{item:qty}, claims:{op_id: record}, claim_order:[op_id],
        #   revoke_confirmed: bool, fingerprint
        # }
        self.reservations: Dict[str, dict] = {}
        # 窗口内全局领取操作号 -> (res_id, 内容指纹)，同号改内容拒绝
        self.claim_index: Dict[str, dict] = {}
        self._resv_sync_on = False
        self._open_version(start_time=0.0, start_event="INIT")
        self._sync_timer_on = False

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
        if self.hold is not None:
            # 本机已占屏：从本地确认起整屏内容固定，任何上屏写入一律拒绝，
            # 直到本机解除；重启也不解除（hold 由持久日志重建）。
            self.log("display_write_blocked_by_hold", {
                "reason": reason, "attempted_grid": list(new_grid),
                "hold": self.hold,
            })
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

    # ============================================================ 本地占屏
    #
    # 占屏/解除是本机本地操作：与后台断联时也能办理，先写本机持久哈希链
    # 日志再生效。占屏从本机确认起固定当时的整屏内容，直到本机解除，
    # 重启不能解除（hold 从日志重建）。若占屏与切换相遇，以本机先确认的
    # 操作为准：先占屏则之后的整屏写入全部被闸门挡住。
    def local_hold(self) -> dict:
        if not self.alive:
            return {"accepted": False, "reason": "terminal_down"}
        if self.hold is not None:
            # 重复占屏幂等：固定的仍是同一份内容
            return {"accepted": True, "idempotent": True,
                    "hold": dict(self.hold)}
        self.hold = {
            "held_at": round(self.sim.now, 4),
            "version": self.version,
            "grid": list(self.grid),
        }
        self.log("screen_hold_confirmed", dict(self.hold))
        return {"accepted": True, "idempotent": False,
                "hold": dict(self.hold)}

    def local_release(self) -> dict:
        if not self.alive:
            return {"accepted": False, "reason": "terminal_down"}
        if self.hold is None:
            return {"accepted": True, "idempotent": True, "hold": None}
        fixed = dict(self.hold)
        self.hold = None
        self.log("screen_hold_released", {
            "held_at": fixed["held_at"], "released_at": round(self.sim.now, 4),
            "grid": list(fixed["grid"]),
        })
        return {"accepted": True, "idempotent": False, "released": fixed}

    def hold_status(self) -> dict:
        return {"terminal": self.aid, "held": self.hold is not None,
                "hold": (None if self.hold is None else dict(self.hold)),
                "grid": list(self.grid), "version": self.version}

    # ====================================================== 安全换版：消息
    def _on_relayout_write(self, payload: dict) -> dict:
        order_id = payload["order_id"]
        group = payload["group"]
        step = payload["step"]
        layout = list(payload["layout"])
        rec = self.relayout_orders.get(order_id)
        if rec is not None and rec["status"] == "cleared":
            # 单子已办结并清理：迟到的旧消息幂等确认，不允许再改动屏幕
            return {"type": "RELAYOUT_WRITE_ACK", "terminal": self.aid,
                    "order_id": order_id, "step": step, "applied": True,
                    "idempotent": True, "grid": list(self.grid)}
        if rec is not None and step < rec["step"]:
            # 过期消息（重传乱序/迟到）：不能让屏幕退回已过去的中间布局
            self.log("relayout_stale_write_ignored", {
                "order_id": order_id, "step": step,
                "current_step": rec["step"]})
            return {"type": "RELAYOUT_WRITE_ACK", "terminal": self.aid,
                    "order_id": order_id, "step": step, "applied": True,
                    "idempotent": True, "grid": list(self.grid),
                    "stale": True}
        if len(layout) != self.grid_size or any(
                c != EMPTY and not is_card(c) for c in layout):
            return {"type": "RELAYOUT_WRITE_NACK", "terminal": self.aid,
                    "order_id": order_id, "step": step,
                    "reason": "bad_layout"}
        # 占屏闸门：本机先确认的占屏优先于任何切换写入
        if self.hold is not None:
            self.log("relayout_write_held", {
                "order_id": order_id, "step": step,
                "attempted_grid": layout, "hold": self.hold})
            return {"type": "RELAYOUT_WRITE_NACK", "terminal": self.aid,
                    "order_id": order_id, "step": step,
                    "reason": "screen_held", "held": True,
                    "grid": list(self.grid), "version": self.version}
        if rec is None:
            rec = {"group": group, "step": step, "status": "active",
                   "last_applied_layout": None}
            self.relayout_orders[order_id] = rec
        if step == rec["step"] and rec["last_applied_layout"] is not None \
                and tuple(rec["last_applied_layout"]) == tuple(layout):
            # 同一步的重传：幂等返回，不重复上屏
            return {"type": "RELAYOUT_WRITE_ACK", "terminal": self.aid,
                    "order_id": order_id, "step": step, "applied": True,
                    "idempotent": True, "grid": list(self.grid)}
        # 整屏原子替换：一次换完整屏，沿用现有版本历史与消息模拟
        self.change_display(layout, reason=f"relayout:{order_id}#s{step}")
        rec["step"] = step
        rec["status"] = "active"
        rec["last_applied_layout"] = list(layout)
        self.log("relayout_layout_applied", {
            "order_id": order_id, "group": group, "step": step,
            "grid": list(self.grid), "version": self.version,
        })
        return {"type": "RELAYOUT_WRITE_ACK", "terminal": self.aid,
                "order_id": order_id, "step": step, "applied": True,
                "grid": list(self.grid), "version": self.version}

    def _on_relayout_query(self, payload: dict) -> dict:
        order_id = payload["order_id"]
        rec = self.relayout_orders.get(order_id)
        return {
            "type": "RELAYOUT_QUERY_REPLY", "terminal": self.aid,
            "order_id": order_id,
            "grid": list(self.grid), "version": self.version,
            "held": self.hold is not None,
            "hold": (None if self.hold is None else dict(self.hold)),
            "known_order": rec is not None,
            "order_status": (None if rec is None else rec["status"]),
            "applied_step": (None if rec is None else rec["step"]),
        }

    def _on_relayout_clear(self, payload: dict) -> dict:
        order_id = payload["order_id"]
        rec = self.relayout_orders.get(order_id)
        if rec is not None:
            rec["status"] = "cleared"
            self.log("relayout_order_cleared_locally", {
                "order_id": order_id, "final_grid": list(self.grid)})
        return {"type": "RELAYOUT_CLEAR_ACK", "terminal": self.aid,
                "order_id": order_id}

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
        # --------------------------------------------- 安全换版协议
        if ptype == "RELAYOUT_WRITE":
            return self._on_relayout_write(payload)
        if ptype == "RELAYOUT_QUERY":
            return self._on_relayout_query(payload)
        if ptype == "RELAYOUT_CLEAR":
            return self._on_relayout_clear(payload)
        # --------------------------------------------- 整理练习 / 换机协议
        if ptype == "EX_OPEN":
            return self._on_ex_open(payload)
        if ptype == "OP_RECORD":
            return self._on_op_record(payload)
        if ptype == "SUBMIT_RECORD":
            return self._on_submit_record(payload)
        if ptype == "EX_STATUS":
            return self._on_ex_status(payload)
        if ptype == "MIGRATE_BEGIN":
            return self._on_migrate_begin(payload)
        if ptype == "MIGRATE_INSTALL":
            return self._on_migrate_install(payload)
        if ptype == "MIGRATE_FINALIZE":
            return self._on_migrate_finalize(payload)
        if ptype == "MIGRATE_ABORT":
            return self._on_migrate_abort(payload)
        # --------------------------------------------- 教具预约/分窗领取协议
        if ptype == "WIN_STOCK_REG":
            return self._on_win_stock_reg(payload)
        if ptype == "RESV_CONFIRM":
            return self._on_resv_confirm(payload)
        if ptype == "RESV_REVOKE":
            return self._on_resv_revoke(payload)
        if ptype == "CLAIM_RECORD":
            return self._on_claim_record(payload)
        if ptype == "RESV_WINDOW_QUERY":
            return self._on_resv_window_query(payload)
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

    # ==================================================== 整理练习：本地办理
    #
    # 设计要点：
    # - 本机负责（role=owner）的练习，交换/交卷在本地**立即确认**，先写持久
    #   哈希链日志，再异步幂等复制给后台；与后台断联期间照常可交换、可交卷。
    # - 每个操作带操作编号 op_id：同编号重放返回原结果，同编号改内容拒绝。
    # - 已交出的练习 role=former：重启或迟到消息都不能让它重新接受新操作。
    # - term（换机代次）是负责权栅栏：旧代次消息一律拒绝，旧换机单在练习
    #   换回后也不会再次生效。
    def _new_exercise(self, header: dict, term: dict) -> dict:
        st = {
            "header": header,
            "term": dict(term),
            "answer": list(header["initial_answer"]),
            "ops": {},          # op_id -> {op, result, synced}
            "op_order": [],     # 确认顺序
            "submission": None,
            "role": "owner",
            "handing_order": None,
        }
        self.exercises[header["ex_id"]] = st
        return st

    def local_swap(self, ex_id: str, op_id: str, i: int, j: int) -> dict:
        """学员在终端上交换两个答题格（本地确认，断联亦可办）。"""
        st = self.exercises.get(ex_id)
        if st is None:
            return {"accepted": False, "reason": "unknown_exercise"}
        if st["role"] != "owner":
            # 已交出的终端不得因重启或迟到消息重新接受新操作
            return {"accepted": False, "reason": "not_owner",
                    "term": st["term"]}
        if st["handing_order"] is not None:
            # 已进入换机交接：新操作须等交接办结或撤销后在负责终端办理
            return {"accepted": False, "reason": "handing_off",
                    "order_id": st["handing_order"]}
        if st["submission"] is not None:
            return {"accepted": False, "reason": "already_submitted"}
        n = st["header"]["cell_count"]
        if not (0 <= i < n and 0 <= j < n):
            return {"accepted": False, "reason": "cell_out_of_range"}
        return self._confirm_swap(st, op_id, i, j)

    def _confirm_swap(self, st: dict, op_id: str, i: int, j: int) -> dict:
        # 同编号：幂等返回原结果；改内容拒绝
        if op_id in st["ops"]:
            old = st["ops"][op_id]["op"]
            if old["kind"] == "swap" and old["i"] == i and old["j"] == j:
                return {"accepted": True, "idempotent": True,
                        "op_id": op_id, "result": st["ops"][op_id]["result"]}
            return {"accepted": False, "reason": "op_id_content_conflict",
                    "existing": old}
        new_answer = apply_swap(st["answer"], i, j)
        op = {"kind": "swap", "op_id": op_id, "i": i, "j": j}
        result = {"answer": list(new_answer)}
        st["answer"] = new_answer
        st["ops"][op_id] = {"op": op, "result": result, "synced": False}
        st["op_order"].append(op_id)
        self.log("exercise_swap_confirmed", {
            "ex_id": st["header"]["ex_id"], "op_id": op_id,
            "term": st["term"], "i": i, "j": j,
            "answer": list(new_answer),
        })
        self._arm_sync()
        return {"accepted": True, "idempotent": False,
                "op_id": op_id, "result": result}

    def local_submit(self, ex_id: str, op_id: str) -> dict:
        """学员交卷：按开题截图判正确格数与错格位置，结果一经确认便固定。"""
        st = self.exercises.get(ex_id)
        if st is None:
            return {"accepted": False, "reason": "unknown_exercise"}
        if st["role"] != "owner":
            return {"accepted": False, "reason": "not_owner",
                    "term": st["term"]}
        if st["handing_order"] is not None:
            return {"accepted": False, "reason": "handing_off",
                    "order_id": st["handing_order"]}
        if op_id in st["ops"]:
            old = st["ops"][op_id]["op"]
            if old["kind"] == "submit":
                return {"accepted": True, "idempotent": True,
                        "op_id": op_id, "result": st["ops"][op_id]["result"]}
            return {"accepted": False, "reason": "op_id_content_conflict",
                    "existing": old}
        if st["submission"] is not None:
            # 交卷只能成功一次：新编号的再次交卷拒绝，原结果固定不变
            return {"accepted": False, "reason": "already_submitted",
                    "fixed_op_id": st["submission"]["op_id"]}
        result = grade(st["answer"], st["header"]["originals"])
        op = {"kind": "submit", "op_id": op_id}
        record = {"op_id": op_id, "answer": list(st["answer"]),
                  "result": result, "confirmed_at": round(self.sim.now, 4),
                  "term": st["term"]}
        st["submission"] = record
        st["ops"][op_id] = {"op": op, "result": result, "synced": False}
        st["op_order"].append(op_id)
        self.log("exercise_submitted", {
            "ex_id": st["header"]["ex_id"], "op_id": op_id,
            "term": st["term"], "submission": record,
        })
        self._arm_sync()
        return {"accepted": True, "idempotent": False,
                "op_id": op_id, "result": result, "submission": record}

    def local_status(self, ex_id: str) -> dict:
        st = self.exercises.get(ex_id)
        if st is None:
            return {"ex_id": ex_id, "known": False}
        return {
            "ex_id": ex_id, "known": True, "role": st["role"],
            "term": st["term"], "answer": list(st["answer"]),
            "confirmed_op_count": len(st["op_order"]),
            "unsynced_count": sum(1 for r in st["ops"].values()
                                  if not r["synced"]),
            "submission": (None if st["submission"] is None
                           else dict(st["submission"])),
            "handing_order": st["handing_order"],
        }

    # ----------------------------------------------- 本地确认 → 后台幂等复制
    def _arm_sync(self) -> None:
        if self._sync_timer_on:
            return
        self._sync_timer_on = True
        self.set_timer("ex-sync", self.SYNC_TICK, self._sync_flush)

    def _sync_flush(self) -> None:
        self._sync_timer_on = False
        if not self.alive:
            return
        any_pending = False
        for ex_id, st in self.exercises.items():
            if st["role"] != "owner":
                continue
            for op_id in st["op_order"]:
                rec = st["ops"][op_id]
                if rec["synced"]:
                    continue
                any_pending = True
                self._send_op_record(st, rec)
        if any_pending:
            # 兜底节拍：RPC 自身也有超时重传，双保险保证断联恢复后送达
            self._arm_sync()

    def _send_op_record(self, st: dict, rec: dict) -> None:
        op = rec["op"]
        if op["kind"] == "swap":
            payload = {
                "type": "OP_RECORD", "ex_id": st["header"]["ex_id"],
                "term": st["term"], "op_id": op["op_id"],
                "i": op["i"], "j": op["j"],
            }
        else:
            payload = {
                "type": "SUBMIT_RECORD", "ex_id": st["header"]["ex_id"],
                "term": st["term"], "op_id": op["op_id"],
                "answer": list(st["answer"]),
                "result": rec["result"],
            }

        def _reply(reply, s=st, oid=op["op_id"]):
            cur = s["ops"].get(oid)
            if cur is None:
                return
            if reply.get("accepted"):
                cur["synced"] = True
                self.log("exercise_op_synced", {
                    "ex_id": s["header"]["ex_id"], "op_id": oid})
            else:
                # 后台拒绝（如已换机、已交卷）：记录分歧，由换机协议统一裁决
                self.log("exercise_op_sync_rejected", {
                    "ex_id": s["header"]["ex_id"], "op_id": oid,
                    "reason": reply.get("reason")})

        self.rpc_send("coordinator", payload, timeout=self.SYNC_TIMEOUT,
                      on_reply=_reply, max_retries=10_000)

    # ------------------------------------------------------- 后台消息处理
    def _on_ex_open(self, payload: dict) -> dict:
        ex_id = payload["ex_id"]
        header = payload["header"]
        term = payload["term"]
        existing = self.exercises.get(ex_id)
        if existing is not None:
            # 重传幂等：同题面同代次直接确认
            if (existing["header"]["header_hash"] == header["header_hash"]
                    and existing["term"] == term):
                return {"type": "EX_OPEN_ACK", "ex_id": ex_id,
                        "terminal": self.aid, "term": term}
            return {"type": "EX_OPEN_ACK", "ex_id": ex_id,
                    "terminal": self.aid, "term": term,
                    "accepted": False, "reason": "ex_id_redefined"}
        if header["ex_id"] != ex_id:
            return {"type": "EX_OPEN_ACK", "ex_id": ex_id,
                    "terminal": self.aid, "accepted": False,
                    "reason": "ex_id_mismatch"}
        st = self._new_exercise(header, term)
        self.log("exercise_opened", {
            "ex_id": ex_id, "term": term,
            "header": header,
            "cell_count": header["cell_count"],
        })
        return {"type": "EX_OPEN_ACK", "ex_id": ex_id,
                "terminal": self.aid, "term": term, "accepted": True}

    def _on_op_record(self, payload: dict) -> dict:
        # 终端通常是操作的产生方；这里处理后台/换机相关的幂等核对。
        ex_id = payload["ex_id"]
        st = self.exercises.get(ex_id)
        if st is None:
            return {"accepted": False, "reason": "unknown_exercise"}
        op_id = payload["op_id"]
        if not same_term(payload["term"], st["term"]):
            return {"accepted": False, "reason": "stale_term",
                    "current_term": st["term"]}
        if op_id in st["ops"]:
            old = st["ops"][op_id]["op"]
            if old["kind"] == "swap" and old["i"] == payload["i"] \
                    and old["j"] == payload["j"]:
                return {"accepted": True, "idempotent": True}
            return {"accepted": False, "reason": "op_id_content_conflict"}
        if st["role"] != "owner" or st["submission"] is not None:
            return {"accepted": False, "reason": "not_accepting"}
        res = self._confirm_swap(st, op_id, payload["i"], payload["j"])
        return {"accepted": res["accepted"], "idempotent": res.get(
            "idempotent", False), "reason": res.get("reason")}

    def _on_submit_record(self, payload: dict) -> dict:
        ex_id = payload["ex_id"]
        st = self.exercises.get(ex_id)
        if st is None:
            return {"accepted": False, "reason": "unknown_exercise"}
        if not same_term(payload["term"], st["term"]):
            return {"accepted": False, "reason": "stale_term",
                    "current_term": st["term"]}
        op_id = payload["op_id"]
        if op_id in st["ops"]:
            old = st["ops"][op_id]["op"]
            if old["kind"] == "submit":
                return {"accepted": True, "idempotent": True,
                        "submission": st["submission"]}
            return {"accepted": False, "reason": "op_id_content_conflict"}
        if st["role"] != "owner":
            return {"accepted": False, "reason": "not_owner"}
        res = self.local_submit(ex_id, op_id)
        return {"accepted": res["accepted"], "idempotent": res.get(
            "idempotent", False), "submission": st["submission"]}

    def _on_ex_status(self, payload: dict) -> dict:
        st = self.exercises.get(payload["ex_id"])
        if st is None:
            return {"type": "EX_STATUS_REPLY",
                    "ex_id": payload["ex_id"], "known": False,
                    "terminal": self.aid}
        return {"type": "EX_STATUS_REPLY", "ex_id": payload["ex_id"],
                "terminal": self.aid, "known": True, "role": st["role"],
                "term": st["term"], "answer": list(st["answer"]),
                "ops": self._compact_ops(st),
                "submission": (None if st["submission"] is None
                               else dict(st["submission"]))}

    def _compact_ops(self, st: dict) -> list:
        return [st["ops"][oid]["op"] | {"result": st["ops"][oid]["result"]}
                for oid in st["op_order"]]

    # ====================================================== 换机两阶段协议
    def _on_migrate_begin(self, payload: dict) -> dict:
        """阶段一：后台向当前负责终端索要冻结的完整状态。"""
        ex_id = payload["ex_id"]
        order_id = payload["order_id"]
        st = self.exercises.get(ex_id)
        if st is None:
            return {"type": "MIGRATE_BEGIN_ACK", "order_id": order_id,
                    "ex_id": ex_id, "terminal": self.aid,
                    "decision": "reject", "reason": "unknown_exercise"}
        if not same_term(payload["term"], st["term"]):
            # 旧换机单（练习已换回/再换机）不得再次生效
            return {"type": "MIGRATE_BEGIN_ACK", "order_id": order_id,
                    "ex_id": ex_id, "terminal": self.aid,
                    "decision": "reject", "reason": "stale_term",
                    "current_term": st["term"]}
        if st["role"] != "owner":
            return {"type": "MIGRATE_BEGIN_ACK", "order_id": order_id,
                    "ex_id": ex_id, "terminal": self.aid,
                    "decision": "reject", "reason": "not_owner"}
        # 原子地进入交接中：此后本机不再接受该练习的新操作
        st["handing_order"] = order_id
        handoff = {
            "ex_id": ex_id,
            "header_hash": st["header"]["header_hash"],
            "term": st["term"],
            "answer": list(st["answer"]),
            "ops": self._compact_ops(st),
            "submission": (None if st["submission"] is None
                           else dict(st["submission"])),
        }
        self.log("migrate_handoff_built", {
            "ex_id": ex_id, "order_id": order_id, "term": st["term"],
            "ops": len(st["op_order"]),
            "submitted": st["submission"] is not None,
        })
        return {"type": "MIGRATE_BEGIN_ACK", "order_id": order_id,
                "ex_id": ex_id, "terminal": self.aid,
                "decision": "handoff", "handoff": handoff,
                "header": st["header"]}

    def _on_migrate_install(self, payload: dict) -> dict:
        """阶段二：目标终端安装完整状态，成为新代次的负责终端。"""
        ex_id = payload["ex_id"]
        order_id = payload["order_id"]
        new_term = payload["new_term"]
        handoff = payload["handoff"]
        header = payload["header"]
        existing = self.exercises.get(ex_id)
        if existing is not None:
            # 幂等：同一换机单、同一新代次重传 → 返回同一结果
            if existing["term"] == new_term and \
                    existing.get("install_order") == order_id:
                return {"type": "MIGRATE_INSTALL_ACK", "order_id": order_id,
                        "ex_id": ex_id, "terminal": self.aid,
                        "decision": "installed", "term": new_term}
            # 代次栅栏：只接受比本地更新的代次（旧单不得生效）
            if not self._term_newer(new_term, existing["term"]):
                return {"type": "MIGRATE_INSTALL_ACK", "order_id": order_id,
                        "ex_id": ex_id, "terminal": self.aid,
                        "decision": "reject", "reason": "stale_term",
                        "current_term": existing["term"]}
        bad = verify_handoff_state(header, handoff)
        if bad is not None:
            self.log("migrate_install_rejected", {
                "ex_id": ex_id, "order_id": order_id, "reason": bad})
            return {"type": "MIGRATE_INSTALL_ACK", "order_id": order_id,
                    "ex_id": ex_id, "terminal": self.aid,
                    "decision": "reject", "reason": bad}
        st = self._new_exercise(header, new_term)
        st["answer"] = list(handoff["answer"])
        st["op_order"] = [o["op_id"] for o in handoff["ops"]]
        st["ops"] = {
            o["op_id"]: {"op": {k: v for k, v in o.items()
                                if k not in ("result",)},
                         "result": o["result"], "synced": True}
            for o in handoff["ops"]
        }
        st["submission"] = (None if handoff["submission"] is None
                            else dict(handoff["submission"]))
        st["install_order"] = order_id
        # 独立重放核验通过才安装：换机前已确认的交换全部带到目标端
        assert replay_answer(header, [
            {k: v for k, v in o.items() if k != "result"}
            for o in handoff["ops"]]) == st["answer"]
        self.log("migrate_installed", {
            "ex_id": ex_id, "order_id": order_id, "term": new_term,
            "header": header,
            "ops": self._compact_ops(st),
            "submitted": st["submission"] is not None,
            "answer": list(st["answer"]),
        })
        return {"type": "MIGRATE_INSTALL_ACK", "order_id": order_id,
                "ex_id": ex_id, "terminal": self.aid,
                "decision": "installed", "term": new_term}

    def _on_migrate_finalize(self, payload: dict) -> dict:
        """阶段三：源终端确认放弃负责权（保留只读副本，永不重新接单）。"""
        ex_id = payload["ex_id"]
        order_id = payload["order_id"]
        st = self.exercises.get(ex_id)
        if st is None:
            return {"type": "MIGRATE_FINALIZE_ACK", "order_id": order_id,
                    "ex_id": ex_id, "terminal": self.aid,
                    "decision": "finalized"}
        if not same_term(payload["term"], st["term"]):
            # 旧单迟到：练习已在更新代次上，旧 finalize 不得改变现状
            return {"type": "MIGRATE_FINALIZE_ACK", "order_id": order_id,
                    "ex_id": ex_id, "terminal": self.aid,
                    "decision": "stale_term_ignored",
                    "current_term": st["term"]}
        if st["role"] == "owner":
            st["role"] = "former"
            st["handing_order"] = None
            self.log("migrate_relinquished", {
                "ex_id": ex_id, "order_id": order_id, "term": st["term"]})
        return {"type": "MIGRATE_FINALIZE_ACK", "order_id": order_id,
                "ex_id": ex_id, "terminal": self.aid,
                "decision": "finalized"}

    def _on_migrate_abort(self, payload: dict) -> dict:
        """交接失败/拒绝：解除源终端的交接中状态，恢复可办理。"""
        ex_id = payload["ex_id"]
        order_id = payload["order_id"]
        st = self.exercises.get(ex_id)
        if st is not None and st.get("handing_order") == order_id:
            st["handing_order"] = None
            self.log("migrate_aborted_locally", {
                "ex_id": ex_id, "order_id": order_id})
        return {"type": "MIGRATE_ABORT_ACK", "order_id": order_id,
                "ex_id": ex_id, "terminal": self.aid}

    @staticmethod
    def _term_newer(a: dict, b: dict) -> bool:
        return a["number"] > b["number"]

    # =============================================== 教具窗口：起始库存登记
    #
    # 教员登记各终端窗口的起始库存。登记是窗口库存的权威来源，登记后内容
    # 固定：同内容重送幂等，改内容拒绝。库存的"预留/收回"都只由窗口本机
    # 先确认的预约/取消操作驱动，窗口不共享后台数据库。
    def _on_win_stock_reg(self, payload: dict) -> dict:
        reg = dict(payload["stock"])
        try:
            norm = resv.items_dict(reg)
        except ValueError as exc:
            return {"type": "WIN_STOCK_REG_ACK", "terminal": self.aid,
                    "accepted": False, "reason": "bad_stock",
                    "detail": str(exc)}
        fp = resv.items_fingerprint(norm)
        if self.stock_reg is not None:
            if self.stock_reg["fingerprint"] == fp:
                return {"type": "WIN_STOCK_REG_ACK", "terminal": self.aid,
                        "accepted": True, "idempotent": True,
                        "stock": dict(self.stock_reg["stock"])}
            self.log("window_stock_redefine_rejected", {
                "existing": dict(self.stock_reg["stock"]),
                "attempted": norm})
            return {"type": "WIN_STOCK_REG_ACK", "terminal": self.aid,
                    "accepted": False, "reason": "stock_redefined"}
        self.stock_reg = {"stock": norm, "fingerprint": fp,
                          "registered_at": round(self.sim.now, 4)}
        self.log("window_stock_registered", {"stock": norm,
                                             "fingerprint": fp})
        return {"type": "WIN_STOCK_REG_ACK", "terminal": self.aid,
                "accepted": True, "stock": norm}

    def window_stock_status(self) -> dict:
        """窗口本机库存视图：起始库存、已预留、已发出、当前可用。"""
        if self.stock_reg is None:
            return {"terminal": self.aid, "registered": False}
        held: Dict[str, int] = {}
        issued: Dict[str, int] = {}
        for rec in self.reservations.values():
            if rec["status"] == "revoked":
                # 已取消：未领部分已收回，只剩已发出仍记在原预约上
                for item, qty in rec["issued"].items():
                    issued[item] = issued.get(item, 0) + qty
                continue
            for item, qty in rec["items"].items():
                held[item] = held.get(item, 0) + qty
            for item, qty in rec["issued"].items():
                issued[item] = issued.get(item, 0) + qty
        available = {}
        for item, qty in self.stock_reg["stock"].items():
            available[item] = qty - held.get(item, 0)
        return {
            "terminal": self.aid, "registered": True,
            "initial": dict(self.stock_reg["stock"]),
            "held": dict(sorted(held.items())),
            "issued": dict(sorted(issued.items())),
            "available": dict(sorted(available.items())),
        }

    # ------------------------------------------------- 窗口侧预留/取消确认
    def _window_available(self) -> Dict[str, int]:
        if self.stock_reg is None:
            return {}
        held: Dict[str, int] = {}
        for rec in self.reservations.values():
            if rec["status"] == "revoked":
                continue
            for item, qty in rec["items"].items():
                held[item] = held.get(item, 0) + qty
        return {item: qty - held.get(item, 0)
                for item, qty in self.stock_reg["stock"].items()}

    def _on_resv_confirm(self, payload: dict) -> dict:
        """后台发放确认：窗口把本窗口那份物品原子预留下来（本机先确认）。

        断联期间只要这份确认曾在本机确认过，窗口就能凭它发放；重传幂等，
        迟到/重复确认不能多预留库存。
        """
        res_id = payload["res_id"]
        app_id = payload["app_id"]
        try:
            items = resv.items_dict(payload["items"])
        except ValueError as exc:
            return {"type": "RESV_CONFIRM_ACK", "terminal": self.aid,
                    "res_id": res_id, "decision": "nack",
                    "reason": "bad_items", "detail": str(exc)}
        fp = resv.reservation_fingerprint(app_id, items)
        existing = self.reservations.get(res_id)
        if existing is not None:
            if existing["fingerprint"] == fp and \
                    existing["status"] == "confirmed":
                return {"type": "RESV_CONFIRM_ACK", "terminal": self.aid,
                        "res_id": res_id, "decision": "confirmed",
                        "idempotent": True,
                        "items": dict(existing["items"])}
            if existing["fingerprint"] != fp:
                # 复用预约号但内容不同：拒绝，原单不动
                self.log("resv_id_content_conflict", {
                    "res_id": res_id, "existing_app": existing["app_id"]})
                return {"type": "RESV_CONFIRM_ACK", "terminal": self.aid,
                        "res_id": res_id, "decision": "nack",
                        "reason": "resv_id_content_conflict"}
            # 已取消的预约号不得被重复确认重新激活
            return {"type": "RESV_CONFIRM_ACK", "terminal": self.aid,
                    "res_id": res_id, "decision": "nack",
                    "reason": "reservation_revoked"}
        if self.stock_reg is None:
            return {"type": "RESV_CONFIRM_ACK", "terminal": self.aid,
                    "res_id": res_id, "decision": "nack",
                    "reason": "stock_not_registered"}
        # 只有本窗口整份都留得足才确认；不足则一件都不留
        avail = self._window_available()
        shortage = {item: qty - avail.get(item, 0)
                    for item, qty in items.items()
                    if qty > avail.get(item, 0)}
        if shortage:
            self.log("resv_confirm_insufficient", {
                "res_id": res_id, "shortage": shortage,
                "available": avail})
            return {"type": "RESV_CONFIRM_ACK", "terminal": self.aid,
                    "res_id": res_id, "decision": "nack",
                    "reason": "insufficient_stock", "shortage": shortage}
        rec = {
            "app_id": app_id, "items": items, "status": "confirmed",
            "issued": {}, "claims": {}, "claim_order": [],
            "revoke_confirmed": False, "fingerprint": fp,
        }
        self.reservations[res_id] = rec
        self.log("reservation_confirmed_locally", {
            "res_id": res_id, "app_id": app_id, "items": items,
            "available_after": self._window_available()})
        return {"type": "RESV_CONFIRM_ACK", "terminal": self.aid,
                "res_id": res_id, "decision": "confirmed",
                "items": items}

    def _on_resv_revoke(self, payload: dict) -> dict:
        """教员取消已确认预约：窗口收回该预约的未领部分并拒绝新领取。

        已发出的物品照常记在原预约上；本操作幂等，迟到/重复的取消不能
        多释放库存。一旦本机确认收回，该预约的新领取一律拒绝。
        """
        res_id = payload["res_id"]
        rec = self.reservations.get(res_id)
        if rec is None:
            return {"type": "RESV_REVOKE_ACK", "terminal": self.aid,
                    "res_id": res_id, "decision": "unknown",
                    "idempotent": True}
        if rec["revoke_confirmed"]:
            return {"type": "RESV_REVOKE_ACK", "terminal": self.aid,
                    "res_id": res_id, "decision": "revoked",
                    "idempotent": True,
                    "released": rec.get("last_released", {}),
                    "issued": dict(rec["issued"])}
        released = resv.released_on_revoke(rec["items"], rec["issued"])
        rec["status"] = "revoked"
        rec["revoke_confirmed"] = True
        rec["last_released"] = released
        self.log("reservation_revoked_locally", {
            "res_id": res_id, "app_id": rec["app_id"],
            "released": released, "issued": dict(rec["issued"]),
            "available_after": self._window_available()})
        return {"type": "RESV_REVOKE_ACK", "terminal": self.aid,
                "res_id": res_id, "decision": "revoked",
                "released": released, "issued": dict(rec["issued"])}

    # =============================================== 窗口侧：分窗领取（本地）
    #
    # 领取是窗口本机操作：即使与后台断联，只要预约的发放确认曾在本机确认，
    # 就能按预约发放。每次领取带窗口内唯一操作号，指定物品和件数；整次都
    # 能满足才确认，结果在本机确认时即固定，重启后仍有效。
    def local_claim(self, res_id: str, op_id: str, item: str,
                    qty: int) -> dict:
        rec = self.reservations.get(res_id)
        if rec is None:
            return {"accepted": False, "reason": "unknown_reservation"}
        fp = resv.claim_fingerprint(res_id, item, qty)
        # 窗口内操作号全局唯一：同号同内容返回原确认，改内容拒绝
        if op_id in self.claim_index:
            old = self.claim_index[op_id]
            if old["fingerprint"] == fp:
                old_rec = self.reservations.get(old["res_id"], {})
                cached = old_rec.get("claims", {}).get(op_id)
                if cached is not None:
                    result = dict(cached)
                    # 重送语义：返回的是同一份已固定确认结果
                    result["idempotent"] = True
                    return result
                return {"accepted": True, "idempotent": True, "op_id": op_id}
            return {"accepted": False, "reason": "op_id_content_conflict",
                    "existing_res": old["res_id"]}
        if not isinstance(qty, int) or isinstance(qty, bool) or qty <= 0:
            return {"accepted": False, "reason": "qty_must_be_positive_int"}
        if not isinstance(item, str) or not item:
            return {"accepted": False, "reason": "bad_item"}
        if rec["status"] == "revoked":
            # 窗口一旦确认收回未领部分，就拒绝这份预约的新领取
            return {"accepted": False, "reason": "reservation_revoked"}
        if item not in rec["items"]:
            return {"accepted": False, "reason": "item_not_in_reservation"}
        remain = resv.remaining_of(rec["items"], rec["issued"], item)
        if qty > remain:
            # 整次都能满足才确认：不足则整次拒绝，不发部分
            return {"accepted": False, "reason": "insufficient_remaining",
                    "remaining": remain, "requested": qty}
        rec["issued"][item] = rec["issued"].get(item, 0) + qty
        record = {
            "accepted": True, "idempotent": False, "op_id": op_id,
            "res_id": res_id, "item": item, "qty": qty,
            "issued_after": dict(rec["issued"]),
            "confirmed_at": round(self.sim.now, 4),
        }
        rec["claims"][op_id] = record
        rec["claim_order"].append(op_id)
        self.claim_index[op_id] = {"res_id": res_id, "fingerprint": fp,
                                   "synced": False}
        self.log("claim_confirmed_locally", {
            "res_id": res_id, "op_id": op_id, "item": item, "qty": qty,
            "issued": dict(rec["issued"])})
        self._arm_resv_sync()
        return dict(record)

    def local_reservation_view(self, res_id: str) -> dict:
        rec = self.reservations.get(res_id)
        if rec is None:
            return {"terminal": self.aid, "res_id": res_id, "known": False}
        return {
            "terminal": self.aid, "res_id": res_id, "known": True,
            "app_id": rec["app_id"], "status": rec["status"],
            "items": dict(rec["items"]), "issued": dict(rec["issued"]),
            "remaining": {item: resv.remaining_of(
                rec["items"], rec["issued"], item)
                for item in rec["items"]},
            "claims": [dict(rec["claims"][oid]) for oid in rec["claim_order"]],
            "revoke_confirmed": rec["revoke_confirmed"],
        }

    def _on_resv_window_query(self, payload: dict) -> dict:
        res_id = payload["res_id"]
        rec = self.reservations.get(res_id)
        if rec is None:
            return {"type": "RESV_WINDOW_QUERY_REPLY", "terminal": self.aid,
                    "res_id": res_id, "known": False,
                    "stock": self.window_stock_status()}
        return {"type": "RESV_WINDOW_QUERY_REPLY", "terminal": self.aid,
                "res_id": res_id, "known": True, "status": rec["status"],
                "items": dict(rec["items"]), "issued": dict(rec["issued"]),
                "revoke_confirmed": rec["revoke_confirmed"],
                "claims": [dict(rec["claims"][oid])
                           for oid in rec["claim_order"]],
                "stock": self.window_stock_status()}

    # ------------------------------------- 本地领取 → 后台幂等复制（断联可办）
    def _arm_resv_sync(self) -> None:
        if self._resv_sync_on:
            return
        self._resv_sync_on = True
        self.set_timer("resv-sync", self.SYNC_TICK, self._resv_sync_flush)

    def _resv_sync_flush(self) -> None:
        self._resv_sync_on = False
        if not self.alive:
            return
        pending = False
        for op_id, idx in self.claim_index.items():
            if idx["synced"]:
                continue
            res_id = idx["res_id"]
            rec = self.reservations.get(res_id)
            if rec is None or op_id not in rec.get("claims", {}):
                continue
            pending = True
            claim = rec["claims"][op_id]
            self._send_claim_record(claim, idx)
        if pending:
            self._arm_resv_sync()

    def _send_claim_record(self, claim: dict, idx: dict) -> None:
        payload = {
            "type": "CLAIM_RECORD", "terminal": self.aid,
            "res_id": claim["res_id"], "op_id": claim["op_id"],
            "item": claim["item"], "qty": claim["qty"],
            "confirmed_at": claim["confirmed_at"],
        }

        def _reply(reply, oid=claim["op_id"]):
            cur = self.claim_index.get(oid)
            if cur is None:
                return
            if reply.get("accepted"):
                cur["synced"] = True
                self.log("claim_synced", {"op_id": oid,
                                          "res_id": reply.get("res_id")})
            else:
                self.log("claim_sync_rejected", {
                    "op_id": oid, "reason": reply.get("reason")})

        self.rpc_send("coordinator", payload, timeout=self.SYNC_TIMEOUT,
                      on_reply=_reply, max_retries=10_000)

    def _on_claim_record(self, payload: dict) -> dict:
        """后台通常是领取结果的接收方；这里处理重传/核对的幂等应答。"""
        op_id = payload["op_id"]
        res_id = payload["res_id"]
        rec = self.reservations.get(res_id)
        if rec is None:
            return {"accepted": False, "reason": "unknown_reservation"}
        cached = rec["claims"].get(op_id)
        if cached is None:
            return {"accepted": False, "reason": "unknown_claim"}
        if cached["item"] == payload["item"] and \
                cached["qty"] == payload["qty"]:
            return {"accepted": True, "idempotent": True,
                    "res_id": res_id}
        return {"accepted": False, "reason": "op_id_content_conflict"}

    # ================================================================ 重启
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
        # 从同一条哈希链日志重建整理练习的全部持久状态
        self.exercises = {}
        self._sync_timer_on = False
        self._recover_exercises()
        # 占屏与换版进度同样由日志重建：重启不能解除占屏
        self.hold = None
        self.relayout_orders = {}
        self._recover_relayout()
        # 教具窗口：起始库存、预留、领取与收回全部事件溯源，重启后仍有效
        self.stock_reg = None
        self.reservations = {}
        self.claim_index = {}
        self._resv_sync_on = False
        self._recover_window()
        self.alive = True
        self.log("terminal_reboot_done", {
            "restored_version": self.version,
            "history_versions": sorted(self.history.keys()),
            "restored_exercises": sorted(self.exercises),
        })
        # 重启后若本机仍负责且有未复制操作，重新向后台同步
        if any(st["role"] == "owner" and
               any(not r["synced"] for r in st["ops"].values())
               for st in self.exercises.values()):
            self._arm_sync()
        # 重启后若有未复制的领取，重新向后台同步
        if any(not idx["synced"] for idx in self.claim_index.values()):
            self._arm_resv_sync()

    def _recover_exercises(self) -> None:
        """逐条重放练习事件，重建题面、答题格、操作结果、交卷与负责权。"""
        for entry in self.journal:
            etype = entry["type"]
            d = entry["detail"]
            if etype == "exercise_opened":
                st = self._new_exercise(d["header"], d["term"])
            elif etype == "exercise_swap_confirmed":
                st = self.exercises[d["ex_id"]]
                op = {"kind": "swap", "op_id": d["op_id"],
                      "i": d["i"], "j": d["j"]}
                result = {"answer": list(d["answer"])}
                st["answer"] = list(d["answer"])
                st["ops"][d["op_id"]] = {
                    "op": op, "result": result,
                    "synced": self._was_synced(d["op_id"])}
                st["op_order"].append(d["op_id"])
            elif etype == "exercise_submitted":
                st = self.exercises[d["ex_id"]]
                sub = dict(d["submission"])
                op = {"kind": "submit", "op_id": d["op_id"]}
                st["submission"] = sub
                st["answer"] = list(sub["answer"])
                st["ops"][d["op_id"]] = {
                    "op": op, "result": dict(sub["result"]),
                    "synced": self._was_synced(d["op_id"])}
                st["op_order"].append(d["op_id"])
            elif etype == "exercise_op_synced":
                st = self.exercises.get(d["ex_id"])
                if st is not None and d["op_id"] in st["ops"]:
                    st["ops"][d["op_id"]]["synced"] = True
            elif etype == "migrate_installed":
                st = self.exercises.get(d["ex_id"])
                if st is None:
                    # 目标终端此前没有该练习：以安装事件中的完整题面建状态
                    st = self._new_exercise(d["header"], d["term"])
                # 安装即权威快照：完整重建答题格、操作结果与交卷
                st["header"] = d["header"]
                st["term"] = dict(d["term"])
                st["role"] = "owner"
                st["handing_order"] = None
                st["install_order"] = d["order_id"]
                st["answer"] = list(d["answer"])
                st["op_order"] = [o["op_id"] for o in d["ops"]]
                st["ops"] = {
                    o["op_id"]: {
                        "op": {k: v for k, v in o.items() if k != "result"},
                        "result": o["result"], "synced": True}
                    for o in d["ops"]}
                st["submission"] = (None if d.get("submitted") is False
                                    else st.get("submission"))
            elif etype == "migrate_relinquished":
                st = self.exercises[d["ex_id"]]
                st["role"] = "former"
                st["handing_order"] = None
            elif etype == "migrate_handoff_built":
                st = self.exercises[d["ex_id"]]
                st["handing_order"] = d["order_id"]
            elif etype == "migrate_aborted_locally":
                st = self.exercises.get(d["ex_id"])
                if st is not None:
                    st["handing_order"] = None

    def _was_synced(self, op_id: str) -> bool:
        """某操作在宕机前是否已同步：看日志里是否存在对应的已同步事件。"""
        for e in self.journal:
            if e["type"] == "exercise_op_synced" \
                    and e["detail"]["op_id"] == op_id:
                return True
        return False

    def _recover_relayout(self) -> None:
        """从哈希链日志重建本地占屏与各换版单的上屏进度（事件溯源）。"""
        for entry in self.journal:
            etype = entry["type"]
            d = entry["detail"]
            if etype == "screen_hold_confirmed":
                self.hold = {
                    "held_at": d["held_at"], "version": d["version"],
                    "grid": list(d["grid"])}
            elif etype == "screen_hold_released":
                self.hold = None
            elif etype == "relayout_layout_applied":
                rec = self.relayout_orders.setdefault(d["order_id"], {
                    "group": d["group"], "step": d["step"],
                    "status": "active",
                    "last_applied_layout": list(d["grid"])})
                # 只采纳不早于当前进度的写入：过期消息的重建不能回退屏幕
                if d["step"] >= rec["step"]:
                    rec["step"] = d["step"]
                    rec["last_applied_layout"] = list(d["grid"])
                    rec["status"] = "active"
            elif etype == "relayout_order_cleared_locally":
                rec = self.relayout_orders.setdefault(d["order_id"], {
                    "group": None, "step": -1, "status": "cleared",
                    "last_applied_layout": None})
                rec["status"] = "cleared"

    def _recover_window(self) -> None:
        """从哈希链日志重建窗口库存、预约、领取与收回（事件溯源）。

        实际发放和领取结果在本机确认时即固定：重建后已发件数、已收回事实
        与操作号确认结果全部恢复，重启不改变任何已确认结论。
        """
        for entry in self.journal:
            etype = entry["type"]
            d = entry["detail"]
            if etype == "window_stock_registered":
                self.stock_reg = {
                    "stock": dict(d["stock"]),
                    "fingerprint": d["fingerprint"],
                    "registered_at": d.get("registered_at", entry["time"])}
            elif etype == "reservation_confirmed_locally":
                self.reservations[d["res_id"]] = {
                    "app_id": d["app_id"], "items": dict(d["items"]),
                    "status": "confirmed", "issued": {}, "claims": {},
                    "claim_order": [], "revoke_confirmed": False,
                    "fingerprint": resv.reservation_fingerprint(
                        d["app_id"], d["items"])}
            elif etype == "claim_confirmed_locally":
                rec = self.reservations[d["res_id"]]
                rec["issued"] = dict(d["issued"])
                record = {
                    "accepted": True, "idempotent": False,
                    "op_id": d["op_id"], "res_id": d["res_id"],
                    "item": d["item"], "qty": d["qty"],
                    "issued_after": dict(d["issued"]),
                    "confirmed_at": entry["time"]}
                rec["claims"][d["op_id"]] = record
                if d["op_id"] not in rec["claim_order"]:
                    rec["claim_order"].append(d["op_id"])
                # 操作号索引同样重建：重启后同号重送必须返回原确认结果
                self.claim_index[d["op_id"]] = {
                    "res_id": d["res_id"],
                    "fingerprint": resv.claim_fingerprint(
                        d["res_id"], d["item"], d["qty"]),
                    "synced": self._claim_was_synced(d["op_id"])}
            elif etype == "claim_synced":
                idx = self.claim_index.get(d["op_id"])
                if idx is not None:
                    idx["synced"] = True
            elif etype == "reservation_revoked_locally":
                rec = self.reservations[d["res_id"]]
                rec["status"] = "revoked"
                rec["revoke_confirmed"] = True
                rec["last_released"] = dict(d["released"])

    def _claim_was_synced(self, op_id: str) -> bool:
        for e in self.journal:
            if e["type"] == "claim_synced" \
                    and e["detail"]["op_id"] == op_id:
                return True
        return False
