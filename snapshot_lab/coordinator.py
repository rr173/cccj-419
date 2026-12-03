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

from typing import Dict, List, Optional

from engine import Actor, canonical, sha256_text
from exercise import apply_swap, grade, replay_answer, same_term, verify_handoff_state


class Coordinator(Actor):
    RPC_TIMEOUT = 1.2
    MAX_GENERATIONS = 120          # 单终端最大重采样代次
    MAX_TOTAL_STEPS = 400         # 单请求最大协议步数（有界，不无限重试）
    # 换机/复制 RPC 在长分区下的重试上限（有限恢复后必达）
    MIG_RETRIES = 10_000
    MIG_TIMEOUT = 2.0
    MAINT_TICK = 4.0
    # 拒绝单 ABORT 的维护节拍兜底次数（RPC 自身另有可靠重传）
    MAX_ABORT = 12

    def __init__(self, sim, members: List[str]):
        super().__init__(sim, "coordinator")
        self.members = list(members)
        self.snapshots: Dict[str, dict] = {}
        self.requests: Dict[str, dict] = {}
        # ============================================================
        # 整理练习后台状态
        # exercises[ex_id] = {
        #   header, current_term, owner, answer, ops:{op_id:op+result},
        #   op_order, submission|None, open_term_seen, open_acked,
        #   active_order|None
        # }
        self.exercises: Dict[str, dict] = {}
        # 换机单：order_id -> 工作流状态（waiting/done/rejected 全留痕）
        self.mig_orders: Dict[str, dict] = {}
        # 学员操作编号 -> (ex_id, 内容指纹)，同号改内容拒绝
        self.op_index: Dict[str, dict] = {}
        self._maint_on = False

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
        ptype = payload["type"]
        # --------------------------------------------- 整理练习 / 换机协议
        if ptype == "OP_RECORD":
            return self._on_op_record(payload)
        if ptype == "SUBMIT_RECORD":
            return self._on_submit_record(payload)
        if ptype == "EX_STATUS":
            return self._on_ex_status(payload)
        # 终端主动消息在截图协议中不存在
        raise ValueError(f"coordinator 未知消息 {ptype}")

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

    # ==================================================== 整理练习：开题
    def open_exercise(self, ex_id: str, header: dict, first_terminal: str,
                      on_done=None) -> None:
        """教员开题：把题面（冻结截图 + 同形初始答题格）装到首台终端。"""
        if ex_id in self.exercises:
            raise ValueError(f"练习 {ex_id} 已存在")
        if first_terminal not in self.members:
            raise ValueError(f"未知终端 {first_terminal}")
        term = {"id": f"{ex_id}#t1", "number": 1}
        rec = {
            "header": header,
            "current_term": term,
            "owner": first_terminal,
            "answer": list(header["initial_answer"]),
            "ops": {},
            "op_order": [],
            "submission": None,
            "open_acked": False,
            "active_order": None,
        }
        self.exercises[ex_id] = rec
        self.log("exercise_created", {
            "ex_id": ex_id, "first_terminal": first_terminal,
            "term": term, "header": header,
        })

        def _reply(reply, e=ex_id, cb=on_done):
            r = self.exercises.get(e)
            if r is None:
                return
            if reply.get("accepted", True):
                r["open_acked"] = True
                self.log("exercise_open_confirmed", {
                    "ex_id": e, "terminal": first_terminal, "term": term})
            if cb is not None:
                cb(reply)

        self.rpc_send(first_terminal, {
            "type": "EX_OPEN", "ex_id": ex_id,
            "header": header, "term": term,
        }, timeout=self.MIG_TIMEOUT, on_reply=_reply,
           max_retries=self.MIG_RETRIES)
        self._arm_maint()

    # ----------------------------------------------- 终端复制来的已确认操作
    def _on_op_record(self, payload: dict) -> dict:
        ex_id = payload["ex_id"]
        rec = self.exercises.get(ex_id)
        if rec is None:
            return {"accepted": False, "reason": "unknown_exercise"}
        op_id = payload["op_id"]
        fingerprint = canonical(
            {"kind": "swap", "i": payload["i"], "j": payload["j"]})
        key = (ex_id, op_id)
        # 同练习内同编号改内容拒绝
        if key in self.op_index:
            if self.op_index[key]["fingerprint"] != fingerprint:
                self.log("op_id_content_conflict", {
                    "op_id": op_id, "ex_id": ex_id})
                return {"accepted": False,
                        "reason": "op_id_content_conflict"}
            return {"accepted": True, "idempotent": True}
        # 代次栅栏：只有当前负责终端代次的操作才入账
        if not same_term(payload["term"], rec["current_term"]):
            return {"accepted": False, "reason": "stale_term",
                    "current_term": rec["current_term"]}
        if rec["submission"] is not None:
            return {"accepted": False, "reason": "already_submitted"}
        i, j = payload["i"], payload["j"]
        new_answer = apply_swap(rec["answer"], i, j)
        rec["answer"] = new_answer
        op = {"kind": "swap", "op_id": op_id, "i": i, "j": j}
        result = {"answer": list(new_answer)}
        rec["ops"][op_id] = {"op": op, "result": result}
        rec["op_order"].append(op_id)
        self.op_index[key] = {"ex_id": ex_id, "fingerprint": fingerprint}
        self.log("exercise_op_recorded", {
            "ex_id": ex_id, "op_id": op_id, "term": payload["term"],
            "i": i, "j": j, "answer": list(new_answer)})
        return {"accepted": True, "idempotent": False}

    def _on_submit_record(self, payload: dict) -> dict:
        ex_id = payload["ex_id"]
        rec = self.exercises.get(ex_id)
        if rec is None:
            return {"accepted": False, "reason": "unknown_exercise"}
        op_id = payload["op_id"]
        fingerprint = canonical({"kind": "submit"})
        key = (ex_id, op_id)
        if key in self.op_index:
            if self.op_index[key]["fingerprint"] != fingerprint:
                return {"accepted": False,
                        "reason": "op_id_content_conflict"}
            return {"accepted": True, "idempotent": True,
                    "submission": rec["submission"]}
        if not same_term(payload["term"], rec["current_term"]):
            return {"accepted": False, "reason": "stale_term",
                    "current_term": rec["current_term"]}
        if rec["submission"] is not None:
            # 交卷只能成功一次：后续提交一律幂等返回固定结果
            return {"accepted": True, "idempotent": True,
                    "submission": rec["submission"]}
        # 后台独立评分核对，不信任终端自报分数
        expect = grade(payload["answer"], rec["header"]["originals"])
        if payload["answer"] != rec["answer"] or payload["result"] != expect:
            self.log("submit_verify_failed", {"ex_id": ex_id, "op_id": op_id})
            return {"accepted": False, "reason": "submit_verify_failed"}
        submission = {
            "op_id": op_id, "answer": list(payload["answer"]),
            "result": expect,
            "confirmed_at": round(self.sim.now, 4),
            "term": rec["current_term"],
        }
        rec["submission"] = submission
        rec["answer"] = list(payload["answer"])
        op = {"kind": "submit", "op_id": op_id}
        rec["ops"][op_id] = {"op": op, "result": expect}
        rec["op_order"].append(op_id)
        self.op_index[key] = {"ex_id": ex_id, "fingerprint": fingerprint}
        self.log("exercise_submission_recorded", {
            "ex_id": ex_id, "op_id": op_id, "submission": submission})
        return {"accepted": True, "idempotent": False,
                "submission": submission}

    def _on_ex_status(self, payload: dict) -> dict:
        rec = self.exercises.get(payload["ex_id"])
        if rec is None:
            return {"type": "EX_STATUS_REPLY",
                    "ex_id": payload["ex_id"], "known": False}
        return {
            "type": "EX_STATUS_REPLY", "ex_id": payload["ex_id"],
            "known": True, "owner": rec["owner"],
            "term": rec["current_term"], "answer": list(rec["answer"]),
            "confirmed_ops": len(rec["op_order"]),
            "submission": (None if rec["submission"] is None
                           else dict(rec["submission"])),
            "active_order": rec["active_order"],
        }

    # ====================================================== 换机：教员入口
    def migrate(self, order_id: str, ex_id: str, target: str,
                on_update=None) -> dict:
        """教员按换机编号指定当前终端 -> 目标终端。

        返回即时判定：waiting（在途/等待通信）、rejected（同步拒绝）。
        办结结果通过 on_update 回调与持久日志通知，之后用 query_migration 查。
        """
        # 同号同内容重送：返回同一单（不新建）；同号改内容：拒绝
        if order_id in self.mig_orders:
            old = self.mig_orders[order_id]
            if old["ex_id"] == ex_id and old["target"] == target:
                if on_update is not None and old["state"] == "done":
                    on_update(old["result"])
                return {"state": old["state"], "order_id": order_id,
                        "idempotent": True, "detail": old}
            return {"state": "rejected", "order_id": order_id,
                    "reason": "order_id_content_conflict"}
        rec = self.exercises.get(ex_id)
        if rec is None:
            return self._reject_order(order_id, ex_id, None, target,
                                      "unknown_exercise", on_update)
        if target not in self.members:
            return self._reject_order(order_id, ex_id, rec["owner"], target,
                                      "unknown_target", on_update)
        if target == rec["owner"]:
            return self._reject_order(order_id, ex_id, rec["owner"], target,
                                      "target_is_current", on_update)
        # 同一练习一次只办一单
        if rec["active_order"] is not None:
            active = self.mig_orders[rec["active_order"]]
            return {"state": "rejected", "order_id": order_id,
                    "reason": "another_order_in_flight",
                    "blocking_order": active["order_id"]}
        order = {
            "order_id": order_id, "ex_id": ex_id,
            "source": rec["owner"], "target": target,
            "state": "waiting", "phase": "begin",
            "handoff": None, "new_term": None,
            "result": None, "reason": None, "began": False,
        }
        self.mig_orders[order_id] = order
        rec["active_order"] = order_id
        self.log("migration_requested", {
            "order_id": order_id, "ex_id": ex_id,
            "source": rec["owner"], "target": target,
            "current_term": rec["current_term"]})
        self._begin_migration(order)
        return {"state": "waiting", "order_id": order_id, "detail": order}

    def _reject_order(self, order_id, ex_id, source, target, reason,
                      on_update) -> dict:
        order = {"order_id": order_id, "ex_id": ex_id, "source": source,
                 "target": target, "state": "rejected", "phase": "rejected",
                 "handoff": None,
                 "new_term": None, "result": None, "reason": reason,
                 "began": False}
        self.mig_orders[order_id] = order
        self.log("migration_rejected", {
            "order_id": order_id, "ex_id": ex_id, "reason": reason})
        if on_update is not None:
            on_update({"state": "rejected", "reason": reason})
        return {"state": "rejected", "order_id": order_id, "reason": reason}

    # ------------------------------------------------- 阶段一：源端冻结状态
    def _begin_migration(self, order: dict) -> None:
        rec = self.exercises[order["ex_id"]]
        order["began"] = True
        self.rpc_send(order["source"], {
            "type": "MIGRATE_BEGIN", "order_id": order["order_id"],
            "ex_id": order["ex_id"], "term": rec["current_term"],
        }, timeout=self.MIG_TIMEOUT,
           on_reply=lambda reply, o=order: self._on_mig_begin_ack(o, reply),
           max_retries=self.MIG_RETRIES)
        self._arm_maint()

    def _on_mig_begin_ack(self, order: dict, reply: dict) -> None:
        # 迟到的旧单应答：订单已不在该练习的活跃位置则忽略
        rec = self.exercises.get(order["ex_id"])
        if rec is None or rec["active_order"] != order["order_id"]:
            return
        if reply.get("decision") != "handoff":
            self._fail_order(order, reply.get("reason", "begin_rejected"))
            return
        handoff = reply["handoff"]
        if not same_term(handoff["term"], rec["current_term"]):
            self._fail_order(order, "stale_term_in_handoff")
            return
        bad = verify_handoff_state(rec["header"], handoff)
        if bad is not None:
            self._fail_order(order, bad)
            return
        # 已交卷的练习不允许再换机（交卷先被接受则换机拒绝）
        if handoff.get("submission") is not None or rec["submission"] is not None:
            self._fail_order(order, "already_submitted")
            return
        order["handoff"] = handoff
        order["phase"] = "install"
        new_term = {"id": f"{order['ex_id']}#t{rec['current_term']['number'] + 1}",
                    "number": rec["current_term"]["number"] + 1}
        order["new_term"] = new_term
        # handoff 完整落盘：后台重启后凭日志直接续办，不必重发 BEGIN
        self.log("migration_handoff_received", {
            "order_id": order["order_id"], "ex_id": order["ex_id"],
            "handoff": handoff, "new_term": new_term})
        self._install_on_target(order)

    # --------------------------------------------- 阶段二：目标端安装完整状态
    def _install_on_target(self, order: dict) -> None:
        rec = self.exercises[order["ex_id"]]
        self.rpc_send(order["target"], {
            "type": "MIGRATE_INSTALL", "order_id": order["order_id"],
            "ex_id": order["ex_id"], "new_term": order["new_term"],
            "handoff": order["handoff"], "header": rec["header"],
        }, timeout=self.MIG_TIMEOUT,
           on_reply=lambda reply, o=order: self._on_mig_install_ack(o, reply),
           max_retries=self.MIG_RETRIES)

    def _on_mig_install_ack(self, order: dict, reply: dict) -> None:
        rec = self.exercises.get(order["ex_id"])
        if rec is None or rec["active_order"] != order["order_id"]:
            return
        if reply.get("decision") != "installed":
            self._fail_order(order, reply.get("reason", "install_rejected"))
            return
        # 后台切换负责权与影子状态（答题格 + 全部已确认操作整体接管）
        rec["owner"] = order["target"]
        rec["current_term"] = order["new_term"]
        rec["answer"] = list(order["handoff"]["answer"])
        rec["ops"] = {
            o["op_id"]: {"op": {k: v for k, v in o.items() if k != "result"},
                         "result": o["result"]}
            for o in order["handoff"]["ops"]}
        rec["op_order"] = [o["op_id"] for o in order["handoff"]["ops"]]
        # 负责权切换落盘：含完整答题格与已确认操作，供重启重建
        self.log("migration_owner_switched", {
            "order_id": order["order_id"], "ex_id": order["ex_id"],
            "new_owner": order["target"], "term": order["new_term"],
            "ops_list": order["handoff"]["ops"],
            "answer": list(rec["answer"])})
        order["phase"] = "finalize"
        self._finalize_source(order)

    # ----------------------------------------- 阶段三：源端放弃，订单办结
    def _finalize_source(self, order: dict) -> None:
        rec = self.exercises[order["ex_id"]]
        self.rpc_send(order["source"], {
            "type": "MIGRATE_FINALIZE", "order_id": order["order_id"],
            "ex_id": order["ex_id"], "term": order["handoff"]["term"],
        }, timeout=self.MIG_TIMEOUT,
           on_reply=lambda reply, o=order: self._on_mig_finalize_ack(o, reply),
           max_retries=self.MIG_RETRIES)

    def _on_mig_finalize_ack(self, order: dict, reply: dict) -> None:
        rec = self.exercises.get(order["ex_id"])
        if rec is None:
            return
        if rec["active_order"] != order["order_id"]:
            return  # 幂等：已办结过
        order["state"] = "done"
        order["phase"] = "done"
        order["result"] = {
            "state": "done", "order_id": order["order_id"],
            "ex_id": order["ex_id"], "owner": order["target"],
            "term": order["new_term"],
            "carried_ops": len(order["handoff"]["ops"]),
            "answer": list(order["handoff"]["answer"]),
        }
        rec["active_order"] = None
        self.log("migration_completed", {
            "order_id": order["order_id"], "ex_id": order["ex_id"],
            "source": order["source"], "target": order["target"],
            "term": order["new_term"]})

    def _fail_order(self, order: dict, reason: str) -> None:
        rec = self.exercises.get(order["ex_id"])
        order["state"] = "rejected"
        order["phase"] = "rejected"
        order["reason"] = reason
        if rec is not None and rec["active_order"] == order["order_id"]:
            rec["active_order"] = None
        self.log("migration_rejected", {
            "order_id": order["order_id"], "ex_id": order["ex_id"],
            "reason": reason})
        # 通知源端解除交接中状态（丢失也无妨：新操作会被拒，教员可重查/重发）
        if order.get("began") and rec is not None:
            self.rpc_send(order["source"], {
                "type": "MIGRATE_ABORT", "order_id": order["order_id"],
                "ex_id": order["ex_id"],
            }, timeout=self.MIG_TIMEOUT, max_retries=self.MIG_RETRIES)

    # --------------------------------------------------------------- 查询
    def query_migration(self, order_id: str) -> dict:
        order = self.mig_orders.get(order_id)
        if order is None:
            return {"order_id": order_id, "state": "unknown"}
        return {
            "order_id": order_id, "state": order["state"],
            "ex_id": order["ex_id"], "source": order["source"],
            "target": order["target"], "reason": order.get("reason"),
            "term": order.get("new_term"),
            "result": order.get("result"),
        }

    def query_exercise(self, ex_id: str) -> dict:
        rec = self.exercises.get(ex_id)
        if rec is None:
            return {"ex_id": ex_id, "known": False}
        return {
            "ex_id": ex_id, "known": True, "owner": rec["owner"],
            "term": rec["current_term"], "answer": list(rec["answer"]),
            "confirmed_ops": len(rec["op_order"]),
            "submission": (None if rec["submission"] is None
                           else dict(rec["submission"])),
            "active_order": rec["active_order"],
            "header_hash": rec["header"]["header_hash"],
        }

    # --------------------------------------------- 维护节拍：重启/分区后推进
    def _arm_maint(self) -> None:
        if self._maint_on:
            return
        self._maint_on = True
        self.set_timer("mig-maint", self.MAINT_TICK, self._maint)

    def _maint(self) -> None:
        self._maint_on = False
        if not self.alive:
            return
        busy = False
        # 开题未确认的，可靠 RPC 自身会重传；这里兜底重发在途换机阶段
        for ex_id, rec in self.exercises.items():
            oid = rec["active_order"]
            if oid is None:
                # 开题 ACK 未回（首台终端分区/重启）：重发 EX_OPEN
                if not rec["open_acked"]:
                    busy = True
                    self.rpc_send(rec["owner"], {
                        "type": "EX_OPEN", "ex_id": ex_id,
                        "header": rec["header"], "term": rec["current_term"],
                    }, timeout=self.MIG_TIMEOUT,
                       max_retries=self.MIG_RETRIES)
                continue
            order = self.mig_orders[oid]
            if order["state"] != "waiting":
                continue
            busy = True
            # 按订单已持久化的阶段精确续办（接收方全部幂等）
            if order["phase"] == "begin":
                self._begin_migration(order)
            elif order["phase"] == "install":
                self._install_on_target(order)
            elif order["phase"] == "finalize":
                self._finalize_source(order)
        # 已拒绝但曾进入交接的单子：有界兜底重发 ABORT，解除源端交接中状态
        for order in self.mig_orders.values():
            if order["state"] == "rejected" and order.get("began") \
                    and order.get("handoff") is None \
                    and order["phase"] == "rejected" \
                    and order.get("abort_attempts", 0) < self.MAX_ABORT:
                order["abort_attempts"] = order.get("abort_attempts", 0) + 1
                busy = True
                self.rpc_send(order["source"], {
                    "type": "MIGRATE_ABORT",
                    "order_id": order["order_id"],
                    "ex_id": order["ex_id"],
                }, timeout=self.MIG_TIMEOUT, max_retries=self.MIG_RETRIES)
        if busy:
            self._arm_maint()

    # --------------------------------------------------------- 后台重启恢复
    def reboot(self) -> None:
        self.log("coordinator_reboot_start", {"alive_before": self.alive})
        self.alive = False
        self.sim.schedule(2.0, self._recover)

    def _recover(self) -> None:
        self.requests = {}
        self.snapshots = {sid: r for sid, r in self.snapshots.items()}
        self.exercises = {}
        self.mig_orders = {}
        self.op_index = {}
        self.outstanding = {}
        self.reply_cache = {}
        self._timers = {}
        self._maint_on = False
        self._rebuild_from_journal()
        self.alive = True
        self.log("coordinator_reboot_done", {
            "restored_exercises": sorted(self.exercises),
            "restored_orders": sorted(self.mig_orders),
        })
        self._arm_maint()

    def _rebuild_from_journal(self) -> None:
        """从持久哈希链日志重建练习影子状态与换机单（事件溯源）。"""
        for entry in self.journal:
            t = entry["type"]
            d = entry["detail"]
            if t == "exercise_created":
                self.exercises[d["ex_id"]] = {
                    "header": d["header"], "current_term": d["term"],
                    "owner": d["first_terminal"],
                    "answer": list(d["header"]["initial_answer"]),
                    "ops": {}, "op_order": [], "submission": None,
                    "open_acked": False, "active_order": None,
                }
            elif t == "exercise_open_confirmed":
                self.exercises[d["ex_id"]]["open_acked"] = True
            elif t == "exercise_op_recorded":
                rec = self.exercises[d["ex_id"]]
                op = {"kind": "swap", "op_id": d["op_id"],
                      "i": d["i"], "j": d["j"]}
                rec["ops"][d["op_id"]] = {
                    "op": op, "result": {"answer": list(d["answer"])}}
                rec["op_order"].append(d["op_id"])
                rec["answer"] = list(d["answer"])
                self.op_index[(d["ex_id"], d["op_id"])] = {
                    "ex_id": d["ex_id"],
                    "fingerprint": canonical(
                        {"kind": "swap", "i": d["i"], "j": d["j"]})}
            elif t == "exercise_submission_recorded":
                rec = self.exercises[d["ex_id"]]
                sub = dict(d["submission"])
                rec["submission"] = sub
                rec["answer"] = list(sub["answer"])
                rec["ops"][sub["op_id"]] = {
                    "op": {"kind": "submit", "op_id": sub["op_id"]},
                    "result": dict(sub["result"])}
                rec["op_order"].append(sub["op_id"])
                self.op_index[(d["ex_id"], sub["op_id"])] = {
                    "ex_id": d["ex_id"], "fingerprint": canonical(
                        {"kind": "submit"})}
            elif t == "migration_requested":
                self.mig_orders[d["order_id"]] = {
                    "order_id": d["order_id"], "ex_id": d["ex_id"],
                    "source": d["source"], "target": d["target"],
                    "state": "waiting", "phase": "begin",
                    "handoff": None, "new_term": None,
                    "result": None, "reason": None, "began": True}
                self.exercises[d["ex_id"]]["active_order"] = d["order_id"]
            elif t == "migration_handoff_received":
                order = self.mig_orders[d["order_id"]]
                order["handoff"] = d["handoff"]
                order["new_term"] = d["new_term"]
                order["phase"] = "install"
            elif t == "migration_owner_switched":
                order = self.mig_orders[d["order_id"]]
                rec = self.exercises[d["ex_id"]]
                rec["owner"] = d["new_owner"]
                rec["current_term"] = d["term"]
                rec["answer"] = list(d["answer"])
                rec["op_order"] = [o["op_id"] for o in d["ops_list"]]
                rec["ops"] = {
                    o["op_id"]: {
                        "op": {k: v for k, v in o.items() if k != "result"},
                        "result": o["result"]}
                    for o in d["ops_list"]}
                order["new_term"] = d["term"]
                # handoff（含源端真实 term）已在 handoff_received 事件中重建，
                # 这里不覆盖；finalize 用它与源端逐代次核对
                order["phase"] = "finalize"
            elif t == "migration_completed":
                order = self.mig_orders[d["order_id"]]
                order["state"] = "done"
                order["phase"] = "done"
                order["result"] = {
                    "state": "done", "order_id": order["order_id"],
                    "ex_id": order["ex_id"], "owner": order["target"],
                    "term": order.get("new_term"),
                    "carried_ops": (len(order["handoff"]["ops"])
                                    if order.get("handoff") else 0),
                    "answer": (list(order["handoff"]["answer"])
                               if order.get("handoff") else None)}
                self.exercises[d["ex_id"]]["active_order"] = None
            elif t == "migration_rejected":
                if d["order_id"] in self.mig_orders:
                    order = self.mig_orders[d["order_id"]]
                    order["state"] = "rejected"
                    order["phase"] = "rejected"
                    order["reason"] = d["reason"]
                    ex = self.exercises.get(d["ex_id"])
                    if ex is not None and ex["active_order"] == d["order_id"]:
                        ex["active_order"] = None
                else:
                    # 开题前/未知练习的同步拒绝
                    self.mig_orders[d["order_id"]] = {
                        "order_id": d["order_id"], "ex_id": d["ex_id"],
                        "source": None, "target": None, "state": "rejected",
                        "phase": "rejected",
                        "handoff": None, "new_term": None, "result": None,
                        "reason": d["reason"], "began": False}
