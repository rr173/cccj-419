# -*- coding: utf-8 -*-
"""
负向测试：证明第三方校验器确实能识别违规，而不是永远放行。

注入三类篡改，每一类都必须被 verify.CheckError 捕获：
  1. 篡改终端日志中的一次 display_change 内容（哈希链应断裂）；
  2. 伪造一张 frozen 记录，其版本组合从未同时上屏；
  3. 篡改已冻结记录中的格子图案但保留原 frozen_hash（内容哈希应不符）；
  4. 重排日志条目（prev_hash 绑定应断裂）。
"""
import json
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import verify


def _load_dir(src):
    data = {}
    for name in os.listdir(src):
        p = os.path.join(src, name)
        if name.endswith(".jsonl"):
            data[name] = [json.loads(l) for l in open(p, encoding="utf-8")]
        elif name.endswith(".json"):
            data[name] = json.load(open(p, encoding="utf-8"))
    return data


def _write_dir(dst, data):
    os.makedirs(dst, exist_ok=True)
    for name, obj in data.items():
        p = os.path.join(dst, name)
        if name.endswith(".jsonl"):
            with open(p, "w", encoding="utf-8") as f:
                for e in obj:
                    f.write(json.dumps(e, sort_keys=True, ensure_ascii=False) + "\n")
        else:
            with open(p, "w", encoding="utf-8") as f:
                json.dump(obj, f, ensure_ascii=False, indent=2, sort_keys=True)


def main():
    src = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                       "runs", "churn")
    if not os.path.isdir(src):
        print("请先运行 run.py 生成 runs/churn")
        return 2

    cases = []

    # 1. 哈希链篡改
    def tamper_chain(data):
        for e in data["journal_T1.jsonl"]:
            if e["type"] == "display_change":
                e["detail"]["new_grid"][0] += 999
                return
    cases.append(("篡改日志内容（哈希链）", tamper_chain))

    # 2. 重排日志
    def reorder(data):
        js = data["journal_T2.jsonl"]
        # 交换两条非相邻事件的位置，prev_hash 绑定随即失效
        js[3], js[5] = js[5], js[3]
    cases.append(("重排日志条目", reorder))

    # 3. 伪造从未共存的冻结组合
    def forge_never_coexistent(data):
        frozen = data["frozen.json"]
        sid = next(iter(frozen))
        rec = frozen[sid]
        # 把 T1 的证据版本改成一个与其他成员区间不相交的极端版本号
        fake_v = 9999
        rec["tuple"]["T1"]["version"] = fake_v
        rec["tuple"]["T1"]["grid"] = [fake_v] * 9
        # 重算哈希使记录"自洽"，但版本在终端历史中根本不存在
        body = {k: v for k, v in rec.items() if k != "frozen_hash"}
        rec["frozen_hash"] = verify.sha256_text(verify.canonical(body))
    cases.append(("伪造从未共存的组合", forge_never_coexistent))

    # 4. 篡改冻结图案但不更新哈希
    def tamper_frozen_body(data):
        frozen = data["frozen.json"]
        sid = next(iter(frozen))
        frozen[sid]["tuple"]["T2"]["grid"][0] += 7
    cases.append(("篡改冻结图案（frozen_hash 不符）", tamper_frozen_body))

    # 5. 伪造观察区间越出真实上屏区间
    def forge_window(data):
        frozen = data["frozen.json"]
        sid = next(iter(frozen))
        rec = frozen[sid]
        t = "T3"
        rec["witnesses"][t]["observed_at"] = 0.0001  # 早于该版本上屏起点
        body = {k: v for k, v in rec.items() if k != "frozen_hash"}
        rec["frozen_hash"] = verify.sha256_text(verify.canonical(body))
    cases.append(("伪造观察时刻越界", forge_window))

    failures = []
    for label, mutate in cases:
        data = _load_dir(src)
        mutate(data)
        with tempfile.TemporaryDirectory() as tmp:
            _write_dir(tmp, data)
            try:
                verify.verify_scenario(tmp)
            except verify.CheckError as exc:
                print(f"[拦截] {label}: {exc}")
                continue
            failures.append(label)
            print(f"[漏检] {label}: 校验器未发现篡改！")

    # 对照：未篡改的原始数据必须通过
    try:
        verify.verify_scenario(src)
        print("[对照] 原始未篡改数据正常通过")
    except verify.CheckError as exc:
        failures.append("原始数据被误判")
        print(f"[误判] 原始数据: {exc}")

    if failures:
        print("负向测试失败:", failures)
        return 1
    print("全部篡改均被拦截，校验器有效。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
