# -*- coding: utf-8 -*-
"""
主运行脚本：构建三个场景并落盘可被第三方逐步核对的事件记录。

用法：
    python3 -I run.py [torn|churn|stress|all]

输出（默认 /workspace/snapshot_lab/runs/<场景>/）：
    journal_<actor>.jsonl  每个参与者的哈希链追加日志（持久元数据）
    frozen.json            协调器冻结的不可变快照
    ground_truth.json      测试真值（仅用于对照，协议不依赖）
    naive.json             朴素读取器的结果（含被拒绝的撕裂组合）
    summary.json           场景摘要
"""
from __future__ import annotations

import json
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from engine import Sim, canonical, sha256_text
from terminal import Terminal
from coordinator import Coordinator
from oracle import GroundTruth
from scenarios import NaiveReader, make_writer, change_one


OUT_ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "runs")


def _write_jsonl(path, entries):
    with open(path, "w", encoding="utf-8") as f:
        for e in entries:
            f.write(json.dumps(e, ensure_ascii=False, sort_keys=True) + "\n")


def _dump(path, obj):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2, sort_keys=True)


def _save_artifacts(out_dir, sim, coord, ground, extra=None):
    os.makedirs(out_dir, exist_ok=True)
    # 结束事件：为每个参与者的版本历史提供权威闭合时刻（写入哈希链）
    for actor in sim.actors.values():
        actor.log("simulation_end", {"end_time": round(sim.now, 4)})
    for actor in sim.actors.values():
        _write_jsonl(os.path.join(out_dir, f"journal_{actor.aid}.jsonl"),
                     actor.journal)
    frozen = {sid: rec for sid, rec in coord.snapshots.items()}
    _dump(os.path.join(out_dir, "frozen.json"), frozen)
    _dump(os.path.join(out_dir, "ground_truth.json"), {
        "members": ground.members,
        "intervals": ground.intervals,
        "coexistent_tuples": [
            {"tuple": list(k), "first_seen": v}
            for k, v in sorted(ground.coexistent.items())
        ],
    })
    summary = {
        "scenario": sim.name,
        "end_time": sim.stopped_at,
        "network_messages_sent": sim.network.sent,
        "network_messages_dropped": sim.network.dropped,
        "frozen_count": len(frozen),
        "frozen_snap_ids": sorted(frozen),
        "steps_used": {sid: rec["steps_used"] for sid, rec in frozen.items()},
        "resamples": {sid: len(rec["resample_history"])
                      for sid, rec in frozen.items()},
    }
    if extra:
        summary.update(extra)
    _dump(os.path.join(out_dir, "summary.json"), summary)
    return summary


# ====================================================================== 反例
def run_torn(out_dir: str):
    sim = Sim("torn", seed=11)
    members = ["L", "R"]
    terms = {t: Terminal(sim, t, grid_size=4) for t in members}
    coord = Coordinator(sim, members)
    ground = GroundTruth(members)
    naive = NaiveReader(sim, members, ground)

    # t=1: 朴素读取器先读左屏（此时两屏都是版本 1）
    sim.schedule(1.0, lambda: naive.read_one("L", "left_first"))
    # t=3: 左屏变 2
    sim.schedule(3.0, lambda: change_one(sim, "L", terms, ground, 2))
    # t=5: 右屏变 2
    sim.schedule(5.0, lambda: change_one(sim, "R", terms, ground, 2))
    # t=7: 朴素读取器再读右屏 -> 得到 (1,2)，该组合从未同时上屏
    sim.schedule(7.0, lambda: naive.read_one("R", "right_second"))
    # t=8: 朴素做法把两次独立单读拼成一张"截图"——撕裂组合 (1,2)
    sim.schedule(8.0, lambda: naive.assemble_from_single_reads(
        "N-torn-12", ["left_first", "right_second"]))

    # 正式协议在同一时间段截图，必须只入册真实共存的组合
    sim.schedule(1.5, lambda: coord.request_snapshot("S-torn-1", "early"))
    sim.schedule(6.5, lambda: coord.request_snapshot("S-torn-2", "late"))

    # "每次读后都更改一个区域"的交错节奏 + 朴素整屏拼接测试
    def _churn_read_loop():
        # 一轮：朴素拼接读取，读完立刻改一个区域；正式协议同时尝试截图
        naive.naive_snapshot("N-churn-1")
        sim.schedule(0.6, lambda: change_one(sim, "L", terms, ground, 3))
        sim.schedule(1.4, lambda: coord.request_snapshot("S-churn-a", "churn_a"))

    sim.schedule(10.0, _churn_read_loop)
    sim.schedule(12.5, lambda: change_one(sim, "R", terms, ground, 4))
    sim.schedule(13.2, lambda: naive.naive_snapshot("N-churn-2"))
    sim.schedule(14.0, lambda: change_one(sim, "L", terms, ground, 5))
    sim.schedule(14.5, lambda: coord.request_snapshot("S-churn-b", "churn_b"))
    sim.schedule(16.0, lambda: change_one(sim, "R", terms, ground, 6))

    sim.run(until=30.0)
    ground.finalize(sim.now)
    _dump(os.path.join(out_dir, "naive.json"), {
        "single_reads": [r for r in naive.records if "tag" in r],
        "naive_snapshots": [r["naive_snapshot"]
                            for r in naive.records if "naive_snapshot" in r],
    })
    return _save_artifacts(out_dir, sim, coord, ground,
                           extra={"note": "题面反例：(1,2) 从未同时上屏"})


# ================================================================ 持续改图
def run_churn(out_dir: str):
    sim = Sim("churn", seed=22)
    members = ["T1", "T2", "T3"]
    terms = {t: Terminal(sim, t, grid_size=9) for t in members}
    coord = Coordinator(sim, members)
    ground = GroundTruth(members)
    rng = random.Random(77)

    # 高频错峰改图，全程不暂停
    loop = make_writer(sim, terms, ground, members, rng, until=55.0,
                       gap_range=(0.9, 2.0))
    sim.schedule(0.8, loop)

    # 管理端一直有更改的同时，连续发起多次截图
    for i, t in enumerate([4.0, 12.0, 20.0, 28.0, 36.0, 44.0, 50.0]):
        sim.schedule(t, lambda i=i: coord.request_snapshot(f"S-churn-{i+1}",
                                                           f"churn_{i+1}"))

    sim.run(until=58.0)
    ground.finalize(sim.now)
    return _save_artifacts(out_dir, sim, coord, ground,
                           extra={"note": "管理端持续改图，无静止等待"})


# ========================================================= 分区 + 重启压力
def run_stress(out_dir: str):
    sim = Sim("stress", seed=33)
    members = ["T1", "T2", "T3"]
    terms = {t: Terminal(sim, t, grid_size=6) for t in members}
    coord = Coordinator(sim, members)
    ground = GroundTruth(members)
    rng = random.Random(88)
    net = sim.network

    loop = make_writer(sim, terms, ground, members, rng, until=70.0,
                       gap_range=(1.2, 2.6))
    sim.schedule(1.0, loop)

    sim.schedule(3.0, lambda: coord.request_snapshot("S-str-1", "before_partition"))

    # t=8~14：协调器与 T3 之间有限时间中断，期间仍有截图请求与改图
    def _cut1():
        net.partitioned.add(frozenset(("coordinator", "T3")))
        sim.actors["coordinator"].log("network_partition_start",
                                      {"link": ["coordinator", "T3"]})

    def _heal1():
        net.partitioned.discard(frozenset(("coordinator", "T3")))
        sim.actors["coordinator"].log("network_partition_end",
                                      {"link": ["coordinator", "T3"]})

    sim.schedule(8.0, _cut1)
    sim.schedule(9.0, lambda: coord.request_snapshot("S-str-2", "during_partition"))
    sim.schedule(14.0, _heal1)

    # t=20~27：T1 与其余全员中断
    def _cut2():
        for other in ["T2", "T3", "coordinator"]:
            net.partitioned.add(frozenset(("T1", other)))
        sim.actors["coordinator"].log("network_partition_start",
                                      {"link": ["T1", "others"]})

    def _heal2():
        for other in ["T2", "T3", "coordinator"]:
            net.partitioned.discard(frozenset(("T1", other)))
        sim.actors["coordinator"].log("network_partition_end",
                                      {"link": ["T1", "others"]})

    sim.schedule(20.0, _cut2)
    sim.schedule(21.0, lambda: coord.request_snapshot("S-str-3", "partition_2"))
    sim.schedule(27.0, _heal2)

    # t=33：T2 重启（磁盘日志保留，内存态重建），期间改图继续
    sim.schedule(31.0, lambda: coord.request_snapshot("S-str-4", "around_reboot"))
    sim.schedule(33.0, lambda: terms["T2"].reboot())

    # 恢复后的多次截图
    for i, t in enumerate([40.0, 48.0, 56.0, 64.0]):
        sim.schedule(t, lambda i=i: coord.request_snapshot(f"S-str-{5+i}",
                                                            f"post_recovery_{i+1}"))

    sim.run(until=72.0)
    ground.finalize(sim.now)
    return _save_artifacts(out_dir, sim, coord, ground,
                           extra={"note": "两段有限分区 + 一次终端重启"})


SCENARIOS = {"torn": run_torn, "churn": run_churn, "stress": run_stress}


def main(argv):
    which = argv[1] if len(argv) > 1 else "all"
    names = list(SCENARIOS) if which == "all" else [which]
    summaries = []
    for name in names:
        out_dir = os.path.join(OUT_ROOT, name)
        os.makedirs(out_dir, exist_ok=True)
        summary = SCENARIOS[name](out_dir)
        summaries.append(summary)
        print(f"[OK] {name}: 冻结 {summary['frozen_count']} 张, "
              f"消息 {summary['network_messages_sent']} "
              f"(丢弃 {summary['network_messages_dropped']}), "
              f"结束于 t={summary['end_time']}")
    print("输出目录:", OUT_ROOT)


if __name__ == "__main__":
    main(sys.argv)
