# -*- coding: utf-8 -*-
"""
多种子稳健性测试：用不同随机种子重复跑三个场景的变体，
检查每张冻结截图都通过独立校验，且所有请求在有界步数内结束
（不依赖系统静止、不无限重试）。

用法：python3 -I soak_test.py [种子数]
"""
import os
import random
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from engine import Sim
from terminal import Terminal
from coordinator import Coordinator
from oracle import GroundTruth
from scenarios import NaiveReader, make_writer, change_one
import verify


def build_churn(seed: int):
    sim = Sim(f"soak-churn-{seed}", seed=seed)
    members = ["T1", "T2", "T3"]
    terms = {t: Terminal(sim, t, grid_size=9) for t in members}
    coord = Coordinator(sim, members)
    ground = GroundTruth(members)
    rng = random.Random(seed * 13 + 5)
    gap = rng.uniform(0.7, 1.6), rng.uniform(1.4, 2.6)
    loop = make_writer(sim, terms, ground, members, rng, until=80.0,
                       gap_range=gap)
    sim.schedule(0.8, loop)
    for i, t in enumerate([4, 14, 24, 34, 44, 54, 64, 74]):
        sim.schedule(t, lambda i=i: coord.request_snapshot(f"S-{i+1}", f"s{i+1}"))
    # 随机插入有限时间分区
    net = sim.network
    for k in range(rng.randint(1, 3)):
        a = rng.uniform(8, 60)
        dur = rng.uniform(1.5, 4.0)
        link = frozenset(("coordinator", rng.choice(members)))
        sim.schedule(a, lambda link=link: net.partitioned.add(link))
        sim.schedule(a + dur, lambda link=link: net.partitioned.discard(link))
    sim.run(until=84.0)
    ground.finalize(sim.now)
    return sim, coord, ground, members, terms


def build_torn(seed: int):
    sim = Sim(f"soak-torn-{seed}", seed=seed)
    members = ["L", "R"]
    terms = {t: Terminal(sim, t, grid_size=4) for t in members}
    coord = Coordinator(sim, members)
    ground = GroundTruth(members)
    naive = NaiveReader(sim, members, ground)
    sim.schedule(1.0, lambda: naive.read_one("L", "left_first"))
    sim.schedule(3.0, lambda: change_one(sim, "L", terms, ground, 2))
    sim.schedule(5.0, lambda: change_one(sim, "R", terms, ground, 2))
    sim.schedule(7.0, lambda: naive.read_one("R", "right_second"))
    sim.schedule(8.0, lambda: naive.assemble_from_single_reads(
        "N-torn-12", ["left_first", "right_second"]))
    sim.schedule(1.5, lambda: coord.request_snapshot("S-1", "early"))
    sim.schedule(6.5, lambda: coord.request_snapshot("S-2", "late"))
    sim.run(until=20.0)
    ground.finalize(sim.now)
    return sim, coord, ground, members, terms, naive


def main():
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 12
    failures = []
    total_frozen = 0
    total_requests = 0
    for seed in range(1, n + 1):
        sim, coord, ground, members, terms = build_churn(seed)
        total_requests += 8
        with tempfile.TemporaryDirectory() as tmp:
            for actor in sim.actors.values():
                actor.log("simulation_end", {"end_time": round(sim.now, 4)})
                with open(os.path.join(tmp, f"journal_{actor.aid}.jsonl"),
                          "w", encoding="utf-8") as f:
                    import json
                    for e in actor.journal:
                        f.write(json.dumps(e, sort_keys=True,
                                           ensure_ascii=False) + "\n")
            import json
            with open(os.path.join(tmp, "frozen.json"), "w",
                      encoding="utf-8") as f:
                json.dump(coord.snapshots, f, ensure_ascii=False)
            with open(os.path.join(tmp, "ground_truth.json"), "w",
                      encoding="utf-8") as f:
                json.dump({
                    "members": ground.members,
                    "intervals": ground.intervals,
                    "coexistent_tuples": [],
                }, f, ensure_ascii=False)
            try:
                report = verify.verify_scenario(tmp)
            except verify.CheckError as exc:
                failures.append((seed, str(exc)))
                continue
            total_frozen += len(report["frozen_verified"])
            # 有界性：每个请求的步数不得超过协调器上限
            for sid, rec in coord.snapshots.items():
                if rec["steps_used"] > Coordinator.MAX_TOTAL_STEPS:
                    failures.append((seed, f"{sid} 步数超界 {rec['steps_used']}"))
            # 没有请求应被饿死（churn 节拍下 8 个请求都应完成）
            if len(coord.snapshots) != 8:
                exhausted = [s for s, r in coord.requests.items()
                             if r["state"] != "frozen"]
                failures.append((seed, f"未全部完成: {exhausted}"))

        # 反例场景：(1,2) 必须永不入册
        sim2, coord2, ground2, _, _, naive2 = build_torn(seed * 100 + 7)
        torn_tuple = {"L": 1, "R": 2}
        if ground2.tuple_was_coexistent(torn_tuple):
            failures.append((seed, "反例 (1,2) 被真值误判为共存"))
        for sid, rec in coord2.snapshots.items():
            if {t: p["version"] for t, p in rec["tuple"].items()} == torn_tuple:
                failures.append((seed, f"{sid} 入册了从未共存的 (1,2)"))

    print(f"种子数 {n}: churn 冻结 {total_frozen}/{total_requests} 张请求")
    if failures:
        print("失败:")
        for seed, msg in failures:
            print(f"  seed={seed}: {msg}")
        return 1
    print("全部种子通过：有界完成、全部入册组合经独立校验确认真实同时上屏。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
