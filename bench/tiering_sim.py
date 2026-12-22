#!/usr/bin/env python3
"""Simulate the automatic storage class: how much disk does it save, and what does it cost?

    python bench/tiering_sim.py            compare policies on 90 days of synthetic traffic
    python bench/tiering_sim.py --json F   also save the numbers
    python bench/tiering_sim.py --replay   check the simulator: play a small trace on the running cluster, with
                                           a day shortened to 4 seconds, and compare every class change

The rules are those of the controller (db.cold_objects, db.hot_objects, db.add_reads):
  - an object that nobody read for COLD_AFTER days is erasure coded, if it is at least MIN_SIZE
  - each read adds 1 to its heat, which halves every HOT_WINDOW; at HOT_READS it is replicated again

The traffic is made up, because no real trace was available. It has the three properties that
matter here and that measured object stores have in common: a few objects get most of the reads,
interest fades with age, and some old objects become popular again. --seed gives another sample.
"""
import argparse
import json
import math
import os
import random
import time
from dataclasses import dataclass, replace

DAYS = 90
MB = 1024 * 1024


@dataclass(frozen=True)
class Policy:
    name: str
    copies: int = 2
    start: str = "replicated"
    adaptive: bool = False
    cold_after: float = 7.0  # days
    hot_reads: float = 3.0
    hot_window: float = 1.0  # days
    min_size: int = MB
    data: int = 3
    parity: int = 2


@dataclass
class Obj:
    size: int
    born: float
    reads: list[float]


def traffic(rng: random.Random, objects: int, skew: float, fade: float, revive: float) -> list[Obj]:
    """Objects uploaded evenly over 120 days, the first 30 of them only to fill the store."""
    out = []
    ranks = list(range(1, objects + 1))
    rng.shuffle(ranks)
    scale = 40 * objects / sum(r ** -skew for r in ranks)  # about 40 reads per object, very uneven
    for rank in ranks:
        born = rng.uniform(-30, DAYS)
        size = int(min(512 * MB, max(4096, rng.lognormvariate(math.log(4 * MB), 1.8))))
        reads = burst(rng, born, scale * rank ** -skew, fade)
        if rng.random() < revive:  # somebody finds an old object again
            reads += burst(rng, rng.uniform(born, DAYS), rng.uniform(5, 50), 1.5)
        out.append(Obj(size, born, sorted(t for t in reads if t < DAYS)))
    return out


def burst(rng: random.Random, start: float, mean: float, fade: float) -> list[float]:
    """Poisson number of reads whose rate falls as 1 / (1 + age) ** fade, over at most 120 days."""
    n = poisson(rng, mean)
    top = 1 - 121 ** (1 - fade)
    return [start + (1 - rng.random() * top) ** (1 / (1 - fade)) - 1 for _ in range(n)]


def poisson(rng: random.Random, mean: float) -> int:
    if mean > 50:
        return max(0, round(rng.gauss(mean, math.sqrt(mean))))
    n, p, limit = 0, rng.random(), math.exp(-mean)
    while p > limit:
        n, p = n + 1, p * rng.random()
    return n


def parity_bytes(size: int, p: Policy) -> int:
    """Each stripe has `parity` blocks as large as its largest data chunk."""
    full, rest = divmod(size, p.data * MB)
    return p.parity * (full * MB + min(rest, MB))


def history(o: Obj, p: Policy) -> list[tuple[float, str]]:
    """(time, storage class) from upload to the end of the study."""
    if not p.adaptive:
        return [(o.born, p.start)]
    out, state, heat, last = [(o.born, "replicated")], "replicated", 0.0, o.born
    for t in [*o.reads, float("inf")]:
        cold = last + p.cold_after
        if state == "replicated" and t > cold and cold < DAYS and o.size >= p.min_size:
            state = "erasure"
            out.append((cold, state))
        if t == float("inf"):
            break
        heat = heat * 0.5 ** ((t - last) / p.hot_window) + 1
        last = t
        if state == "erasure" and heat >= p.hot_reads - 0.5:
            state = "replicated"
            out.append((t, state))
    return out


def simulate(objects: list[Obj], p: Policy) -> dict:
    logical = disk = coded = lost_repair = 0.0  # byte-days within the 90 days
    moved = uploaded = 0
    changes = reads = coded_reads = 0
    for o in objects:
        parity = parity_bytes(o.size, p)
        steps = history(o, p)
        if o.born >= 0:
            uploaded += o.size
        for i, (begin, state) in enumerate(steps):
            end = steps[i + 1][0] if i + 1 < len(steps) else DAYS
            days = max(0.0, end - max(0.0, begin))
            stored = o.size + parity if state == "erasure" else o.size * p.copies
            blocks = min(p.data, math.ceil(o.size / MB))  # an incomplete stripe needs fewer blocks
            logical += o.size * days
            disk += stored * days
            coded += o.size * days if state == "erasure" else 0
            lost_repair += stored * days * (blocks if state == "erasure" else 1)
            if i and begin >= 0:
                changes += 1
                # what is read plus what is written: parity one way, the missing copies the other way
                moved += o.size + (parity if state == "erasure" else o.size * (p.copies - 1))
            inside = sum(1 for t in o.reads if max(0.0, begin) <= t < end or (t == begin and begin >= 0))
            reads += inside
            coded_reads += inside if state == "erasure" else 0
    return {"policy": p.name, "disk_per_byte": round(disk / logical, 2), "coded_share": round(coded / logical, 2),
            "reads_coded": round(coded_reads / max(1, reads), 3), "changes_per_100_objects": round(100 * changes / len(objects), 1),
            "moved_per_uploaded_byte": round(moved / uploaded, 2), "repair_reads_per_byte": round(lost_repair / logical, 2)}


DAY = 4.0  # seconds, in the replay
REPLAY = Policy("replay", adaptive=True, cold_after=3.0)


def replay(rng: random.Random) -> None:
    """Upload 40 objects, read them for 15 short days, and compare the cluster's events with history()."""
    import bench  # the helpers that talk to the cluster

    settings = {"COLD_AFTER_HOURS": REPLAY.cold_after * DAY / 3600, "HOT_WINDOW_HOURS": REPLAY.hot_window * DAY / 3600, "TIER_INTERVAL": 0.25}
    os.environ.update({k: str(v) for k, v in settings.items()})
    bench.compose("up", "-d", "--wait", "controller")
    try:
        bench.login()
        bench.wait(bench.all_well)
        start = time.time()
        now = lambda: (time.time() - start) / DAY
        objects = {}
        for i in range(40):
            o = bench.upload(os.urandom(rng.choice([MB // 2, MB, 3 * MB, 5 * MB])), "auto")
            objects[o["id"]] = Obj(o["size"], now(), [])
        plan = []
        for oid in objects:
            for _ in range(rng.choice([0, 0, 1, 2])):  # single reads and short bursts, at random moments
                t = rng.uniform(1, 14)
                plan += [(t + k * 0.05, oid) for k in range(rng.choice([1, 2, 5]))]
        for t, oid in sorted(plan):
            time.sleep(max(0.0, (t - now()) * DAY))
            bench.download(oid, objects[oid].size)
            objects[oid].reads.append(now())
        time.sleep(max(0.0, (15 - now()) * DAY))
        global DAYS
        DAYS = now()
        time.sleep(1.5)
        events = bench.http.get(f"{bench.API}/cluster/events", params={"limit": 1000}).json()["events"][::-1]  # oldest first
        same = expected = 0
        for oid, o in objects.items():
            want = [state for t, state in history(o, REPLAY)[1:] if t < DAYS - 0.3]
            got = ["erasure" if "now erasure" in e["message"] else "replicated" for e in events
                   if e["type"] == "storage_class_changed" and oid in e["message"]][:len(want) + 1]
            expected += len(want)
            if got[:len(want)] == want and (len(got) == len(want) or history(o, REPLAY)[-1][0] >= DAYS - 0.6):
                same += 1
            else:
                print(f"differs: {o.size} bytes, read at {[round(t, 2) for t in o.reads]}: expected {want}, got {got}")
        print(f"{same} of {len(objects)} objects changed class exactly as simulated ({expected} changes, {len(plan)} reads)")
    finally:
        bench.cleanup()
        for k in settings:
            del os.environ[k]
        bench.compose("up", "-d", "--wait", "controller")


def show(title: str, rows: list[dict]) -> None:
    print(f"\n**{title}**\n\n| Policy | Disk per byte | Data erasure coded | Reads served from coded data | Changes per 100 objects "
          "| Moved per byte uploaded | Read to rebuild everything, per byte |\n|---|---|---|---|---|---|---|")
    for r in rows:
        print(f"| {r['policy']} | {r['disk_per_byte']:.2f} | {r['coded_share']:.0%} | {r['reads_coded']:.1%} | {r['changes_per_100_objects']} "
              f"| {r['moved_per_uploaded_byte']} | {r['repair_reads_per_byte']} |")


def main() -> None:
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--objects", type=int, default=6000)
    a.add_argument("--seed", type=int, default=1)
    a.add_argument("--json")
    a.add_argument("--replay", action="store_true")
    args = a.parse_args()
    if args.replay:
        return replay(random.Random(args.seed))
    workload = traffic(random.Random(args.seed), args.objects, skew=0.9, fade=1.6, revive=0.05)
    n = sum(len(o.reads) for o in workload)
    print(f"{len(workload)} objects, {sum(o.size for o in workload) / MB / 1024:.0f} GB, {n} reads, seed {args.seed}")
    auto = Policy("automatic", adaptive=True)
    fixed = [Policy("always 2 copies"), Policy("always 3 copies", copies=3), Policy("always 3+2 coding", start="erasure")]
    sweep = {
        "Fixed classes and the default policy": [*fixed, replace(auto, name="automatic, from 2 copies"), replace(auto, name="automatic, from 3 copies", copies=3)],
        "How long to wait before coding (from 3 copies)": [replace(auto, name=f"{d:g} days", cold_after=d, copies=3) for d in (0.5, 1, 3, 7, 14, 30)],
        "How many reads make it hot (from 3 copies)": [replace(auto, name=f"{h:g} reads", hot_reads=h, copies=3) for h in (1, 2, 3, 5, 10)],
        "Smallest object to code (from 3 copies)": [replace(auto, name=f"{s // 1024} KB", min_size=s, copies=3) for s in (0, MB, 3 * MB, 16 * MB)],
    }
    results = {}
    for title, policies in sweep.items():
        results[title] = [simulate(workload, p) for p in policies]
        show(title, results[title])
    if args.json:
        with open(args.json, "w") as f:
            json.dump({"objects": len(workload), "reads": n, "seed": args.seed, "days": DAYS, "results": results}, f, indent=1)


if __name__ == "__main__":
    main()
