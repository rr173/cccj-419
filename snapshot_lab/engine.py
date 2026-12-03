# -*- coding: utf-8 -*-
"""
离散事件模拟引擎。

组成：
- Sim        ：全局时钟、事件堆、随机数源
- Network    ：可注入分区（有限时间通信中断）的不可靠网络，消息可能丢失
- Actor      ：参与者基类，带哈希链追加日志（模拟持久化磁盘日志）
- 可靠 RPC   ：超时重传 + 接收方去重缓存，通信在有限恢复后一定能送达

关键约束在本引擎中的体现：
- 没有任何全局锁原语；终端之间不共享数据库，只通过消息通信。
- 消息丢失/分区只触发重传，不会让协议无限等待"系统静止"。
"""
from __future__ import annotations

import heapq
import hashlib
import json
import random
from typing import Any, Callable, Dict, List, Optional


def canonical(obj: Any) -> str:
    """确定性 JSON 序列化，用于哈希与内容寻址。"""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class Sim:
    def __init__(self, name: str, seed: int = 20261203):
        self.name = name
        self.events: List[tuple] = []
        self._seq = 0
        self.now = 0.0
        self._id_counter = 0
        self.rng = random.Random(seed)
        self.actors: Dict[str, "Actor"] = {}
        self.network = Network(self)
        self.stopped_at: Optional[float] = None

    def next_id(self, prefix: str) -> str:
        self._id_counter += 1
        return f"{prefix}-{self._id_counter:06d}"

    def schedule(self, delay: float, fn: Callable[[], None]) -> None:
        if delay < 0:
            delay = 0.0
        heapq.heappush(self.events, (self.now + delay, self._seq, fn))
        self._seq += 1

    def run(self, until: float) -> None:
        while self.events:
            t, _, fn = heapq.heappop(self.events)
            if t > until:
                break
            self.now = t
            fn()
        self.stopped_at = self.now


class Network:
    """带分区的网络。分区期间消息直接丢弃，由 RPC 重传兜底。"""

    def __init__(self, sim: Sim):
        self.sim = sim
        # 元素为 frozenset({a, b})，表示 a<->b 方向全部中断
        self.partitioned: set = set()
        self.sent = 0
        self.dropped = 0

    def is_partitioned(self, src: str, dst: str) -> bool:
        return frozenset((src, dst)) in self.partitioned

    def delay(self) -> float:
        # 单向时延 0.15~0.6 个时间单位（小型终端局域网）
        return self.sim.rng.uniform(0.15, 0.6)

    def send(self, src: str, dst: str, envelope: dict) -> None:
        self.sent += 1
        if self.is_partitioned(src, dst):
            self.dropped += 1
            return  # 丢弃：发送方超时后重传
        d = self.delay()
        self.sim.schedule(d, lambda: self._deliver(dst, envelope))

    def _deliver(self, dst: str, envelope: dict) -> None:
        actor = self.sim.actors.get(dst)
        if actor is None or not actor.alive:
            # 目标宕机期间消息丢失，对等端重传
            self.dropped += 1
            return
        actor.receive(envelope)


class Actor:
    def __init__(self, sim: Sim, aid: str):
        self.sim = sim
        self.aid = aid
        sim.actors[aid] = self
        # 持久追加日志（模拟终端磁盘；重启后保留）
        self.journal: List[dict] = []
        self._prev_hash = "GENESIS"
        self.alive = True
        # RPC 客户端状态：msg_id -> 状态
        self.outstanding: Dict[str, dict] = {}
        # RPC 服务端去重缓存：msg_id -> 已发过的应答
        self.reply_cache: Dict[str, dict] = {}
        # 本地定时器：key -> (代次, 回调)
        self._timers: Dict[str, tuple] = {}
        self._timer_gen = 0

    # ------------------------------------------------------------------ 日志
    def log(self, etype: str, detail: dict) -> dict:
        eid = self.sim.next_id("evt")
        body = {
            "event_id": eid,
            "actor": self.aid,
            "time": round(self.sim.now, 4),
            "type": etype,
            "detail": detail,
            "prev_hash": self._prev_hash,
        }
        body["entry_hash"] = sha256_text(canonical(body))
        self._prev_hash = body["entry_hash"]
        self.journal.append(body)
        return body

    # --------------------------------------------------------------- 定时器
    def set_timer(self, key: str, delay: float, fn: Callable[[], None]) -> None:
        self._timer_gen += 1
        gen = self._timer_gen
        self._timers[key] = (gen, fn)

        def _fire():
            cur = self._timers.get(key)
            if cur is not None and cur[0] == gen:
                self._timers.pop(key, None)
                fn()

        self.sim.schedule(delay, _fire)

    def cancel_timer(self, key: str) -> None:
        self._timers.pop(key, None)

    # ------------------------------------------------------------- 原始发送
    def _raw_send(self, dst: str, payload: dict, ref: Optional[str] = None) -> str:
        mid = self.sim.next_id("msg")
        envelope = {"msg_id": mid, "src": self.aid, "dst": dst, "payload": payload}
        if ref is not None:
            envelope["ref"] = ref
        self.log("message_sent", {
            "msg_id": mid, "dst": dst, "ref": ref,
            "payload_type": payload.get("type"),
            "payload_hash": sha256_text(canonical(payload)),
        })
        self.sim.network.send(self.aid, dst, envelope)
        return mid

    # --------------------------------------------------------------- 可靠 RPC
    def rpc_send(self, dst: str, payload: dict, timeout: float = 6.0,
                 on_reply: Optional[Callable[[dict], None]] = None,
                 on_giveup: Optional[Callable[[int], None]] = None,
                 max_retries: int = 200) -> str:
        """发送请求型消息，超时重传直到收到应答或超过最大次数。"""
        mid = self.sim.next_id("msg")
        env = {"msg_id": mid, "src": self.aid, "dst": dst, "payload": payload}
        state = {
            "env": env, "attempt": 0, "timeout": timeout,
            "on_reply": on_reply, "on_giveup": on_giveup,
            "max_retries": max_retries, "timer_key": f"rpc-{mid}",
        }
        self.outstanding[mid] = state
        self._transmit(mid)
        return mid

    def _transmit(self, mid: str) -> None:
        st = self.outstanding.get(mid)
        if st is None:
            return
        st["attempt"] += 1
        env = st["env"]
        self.log("message_sent", {
            "msg_id": env["msg_id"], "dst": env["dst"], "ref": None,
            "payload_type": env["payload"].get("type"),
            "payload_hash": sha256_text(canonical(env["payload"])),
            "attempt": st["attempt"],
        })
        self.sim.network.send(self.aid, env["dst"], env)
        self.set_timer(st["timer_key"], st["timeout"], lambda: self._rpc_timeout(mid))

    def _rpc_timeout(self, mid: str) -> None:
        st = self.outstanding.get(mid)
        if st is None:
            return
        if st["attempt"] > st["max_retries"]:
            self.outstanding.pop(mid, None)
            self.log("rpc_giveup", {"msg_id": mid, "dst": st["env"]["dst"]})
            if st["on_giveup"] is not None:
                st["on_giveup"](st["attempt"])
            return
        self.log("rpc_retransmit", {"msg_id": mid, "attempt": st["attempt"]})
        self._transmit(mid)

    # ------------------------------------------------------------- 接收入口
    def receive(self, envelope: dict) -> None:
        if not self.alive:
            return
        self.log("message_received", {
            "msg_id": envelope["msg_id"],
            "ref": envelope.get("ref"),
            "src": envelope["src"],
            "payload_type": envelope["payload"].get("type"),
            "payload_hash": sha256_text(canonical(envelope["payload"])),
        })
        if "ref" in envelope:
            # 这是某条 RPC 的应答
            st = self.outstanding.pop(envelope["ref"], None)
            if st is not None:
                self.cancel_timer(st["timer_key"])
                if st["on_reply"] is not None:
                    st["on_reply"](envelope["payload"])
            return
        # 请求型消息：去重，保证处理幂等
        cached = self.reply_cache.get(envelope["msg_id"])
        if cached is not None:
            self.log("duplicate_request_ignored", {"msg_id": envelope["msg_id"]})
            self._raw_send(envelope["src"], cached, ref=envelope["msg_id"])
            return
        reply = self.dispatch(envelope["payload"])
        if reply is None:
            reply = {"type": "ACK"}
        self.reply_cache[envelope["msg_id"]] = reply
        if len(self.reply_cache) > 800:
            # FIFO 截断，测试规模内不会影响重传去重
            oldest = next(iter(self.reply_cache))
            self.reply_cache.pop(oldest, None)
        self._raw_send(envelope["src"], reply, ref=envelope["msg_id"])

    def dispatch(self, payload: dict) -> dict:
        raise NotImplementedError
