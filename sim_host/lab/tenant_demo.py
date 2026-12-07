#!/usr/bin/env python3
"""
Lab 22: Capacity, cost and tenants  (LOCAL Docker Kafka only)

Two tenants share one cluster:
  tenant A = rides team   (client.id tenant-a-rides):    steady driver pings, needs low latency
  tenant B = analytics    (client.id tenant-b-backfill): a backfill that writes as fast as it can

Phases
  1. Noisy neighbour: A alone, then A while B floods (no quota). A's write latency.
  2. Quota on B (producer_byte_rate per broker, set with kafka-configs.sh). A's latency,
     B's real speed, B's throttle time, messages lost.
  3. Storage cost: bytes written vs bytes on disk (kafka-log-dirs.sh), then the formula.
  4. Chargeback: writes, reads (fan-out) and storage x retention per tenant.

Run:  ./local/lab.sh tenant_demo.py            (needs ./local/up.sh; simulator NOT needed)
      ./local/lab.sh tenant_demo.py --from 3   (rerun from phase 3)
Each phase: you predict (A-D), it runs on fresh topics, then shows the result and WHY.
Correct answers are computed from the measured numbers.
Note: the quota is on client.id because the local cluster has no login (every client is
user ANONYMOUS). In production you put quotas on the authenticated user.
"""
import json
import multiprocessing as mp
import os
import random
import subprocess
import sys
import time

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = "localhost:9092,localhost:9192,localhost:9292"
INTERNAL_BS = "kafka1:19092"
RUN_ID = time.strftime("%H%M%S")
PARTS = 6
BROKERS = 3

A_CLIENT = "tenant-a-rides"
B_CLIENT = "tenant-b-backfill"
A_RATE = 500              # rides pings/s during phases 1-2
A_SECONDS = 10            # measured window
B_PROCS = 3               # backfill producer processes
B_MSG = 10 * 1024         # 10 KB backfill records
B_WARMUP = 2              # B starts this many seconds before A is measured
Q_WARMUP = 15             # with a quota: let B's start-up burst be paid back first
                          # (the broker averages over ~11 one-second samples)
QUOTA_MB = 2              # producer_byte_rate for B, PER BROKER
FLOOD_LIMITS = {"retention.bytes": str(150 * 1024 * 1024),   # keep the laptop disk safe
                "segment.bytes": str(50 * 1024 * 1024)}

RESULTS = {}
SCORE = []


# ---------------------------------------------------------------- helpers
def line(ch="-"):
    print(ch * 72)


def ask(qid, question, options):
    line("=")
    print(f"PREDICT ({qid}): {question}")
    for k, v in options.items():
        print(f"   {k}) {v}")
    while True:
        a = input("Your answer [" + "/".join(options) + "]: ").strip().upper()
        if a in options:
            return a
        print("   Please type one of:", "/".join(options))


def settle(qid, mine, correct, why):
    ok = mine == correct
    SCORE.append((qid, mine, correct, ok))
    print(f"\nYour answer: {mine}   Correct (from measured result): {correct}   "
          f"-> {'RIGHT' if ok else 'WRONG'}")
    print("WHY:", why)


def ui_hint(text):
    print(f"(Optional) Kafka UI: http://localhost:8080 -> {text}")


def pause():
    input("\nPress Enter for the next phase...")


def admin():
    return AdminClient({"bootstrap.servers": BOOTSTRAP})


def create_topic(name, parts=PARTS, config=None):
    a = admin()
    for f in a.create_topics([NewTopic(name, num_partitions=parts, replication_factor=3,
                                       config=config or {})]).values():
        f.result(30)
    for _ in range(100):
        t = a.list_topics(timeout=5).topics.get(name)
        if t and not t.error and len(t.partitions) == parts and \
                all(p.leader >= 0 for p in t.partitions.values()):
            time.sleep(0.5)       # Lab 19 lesson: NOT_LEADER right after create
            return name
        time.sleep(0.2)
    raise RuntimeError(f"topic {name} not ready")


def delete_topics(names):
    try:
        for f in admin().delete_topics(list(names)).values():
            f.result(30)
    except Exception:
        pass                      # cleanup only


def pct(values, p):
    if not values:
        return 0.0
    s = sorted(values)
    return s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))]


def kafka_tool(args):
    """Run a Kafka CLI tool inside the kafka1 container (same way as Lab 19)."""
    cmd = ["/opt/kafka/bin/" + args[0], "--bootstrap-server", INTERNAL_BS] + args[1:]
    for base in (["docker", "exec", "-i", "kafka1"],
                 ["docker", "compose", "-f",
                  os.path.join(os.path.dirname(os.path.abspath(__file__)),
                               "..", "..", "local", "docker-compose.yml"),
                  "exec", "-T", "kafka1"]):
        try:
            out = subprocess.run(base + cmd, text=True, capture_output=True, timeout=90)
            if out.returncode == 0:
                return out.stdout
        except Exception:
            continue
    raise RuntimeError("could not run " + args[0] + " in kafka1 (is ./local/up.sh running?)")


def set_quota(client, bytes_per_s):
    kafka_tool(["kafka-configs.sh", "--alter", "--add-config",
                f"producer_byte_rate={bytes_per_s}",
                "--entity-type", "clients", "--entity-name", client])


def clear_quota(client):
    try:
        kafka_tool(["kafka-configs.sh", "--alter", "--delete-config", "producer_byte_rate",
                    "--entity-type", "clients", "--entity-name", client])
    except RuntimeError:
        pass                      # nothing to delete


def show_quota(client):
    out = kafka_tool(["kafka-configs.sh", "--describe",
                      "--entity-type", "clients", "--entity-name", client])
    return " ".join(out.split()) or "(none)"


def disk_bytes(topics):
    """Bytes on disk per topic, summed over ALL replicas on all brokers, plus max follower lag."""
    out = kafka_tool(["kafka-log-dirs.sh", "--describe", "--topic-list", ",".join(topics)])
    js = next(json.loads(l) for l in out.splitlines() if l.strip().startswith("{"))
    size = {t: 0 for t in topics}
    lag = 0
    for b in js["brokers"]:
        for d in b.get("logDirs", []):
            for p in d.get("partitions", []):
                t = p["partition"].rsplit("-", 1)[0]
                if t in size:
                    size[t] += p.get("size", 0)
                    lag = max(lag, p.get("offsetLag", 0))
    return size, lag


def disk_after_sync(topics):
    for _ in range(30):
        size, lag = disk_bytes(topics)
        if lag == 0:
            return size
        time.sleep(1)
    return size


def end_count(topic):
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "count_" + topic, "log_level": 2})
    md = c.list_topics(topic, timeout=10).topics[topic]
    n = 0
    for p in md.partitions:
        lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        n += hi - lo
    c.close()
    return n


def make_pings(n, drivers=1000, seed=7):
    rnd = random.Random(seed)
    out = []
    for i in range(n):
        d = i % drivers
        out.append((f"d-{d:04d}".encode(), json.dumps({
            "driver_id": f"d-{d:04d}", "ts": 1_764_700_000_000 + i * 4,
            "lat": round(18.52 + rnd.uniform(-0.15, 0.15), 6),
            "lon": round(73.85 + rnd.uniform(-0.15, 0.15), 6),
            "speed_kmh": round(rnd.uniform(0, 60), 1), "heading": rnd.randint(0, 359),
            "status": rnd.choice(["available", "on_trip", "en_route"]),
            "city": "pune", "app_version": "5.12.0"}).encode()))
    return out


# ---------------------------------------------------------------- tenant B (separate processes)
def backfill_worker(topic, t_from, t_to, stop_at, q):
    """Write 10 KB records as fast as possible until stop_at. Counts bytes confirmed
    inside [t_from, t_to] so B's speed is measured over the same window as A."""
    st = {"all_bytes": 0, "win_bytes": 0, "ok": 0, "err": 0, "thr_max": 0, "thr_avg": []}

    def dr(err, msg):
        if err:
            st["err"] += 1
            return
        st["ok"] += 1
        st["all_bytes"] += len(msg.value())
        if t_from <= time.time() <= t_to:
            st["win_bytes"] += len(msg.value())

    def stats(s):
        for b in json.loads(s).get("brokers", {}).values():
            th = b.get("throttle", {})
            st["thr_max"] = max(st["thr_max"], th.get("max", 0))
            if th.get("cnt", 0):
                st["thr_avg"].append(th.get("avg", 0))

    p = Producer({"bootstrap.servers": BOOTSTRAP, "client.id": B_CLIENT, "acks": "all",
                  "linger.ms": 20, "batch.size": 262_144, "compression.type": "none",
                  "queue.buffering.max.kbytes": 8192, "log_level": 2,
                  "statistics.interval.ms": 500, "stats_cb": stats})
    val = os.urandom(B_MSG)
    i = 0
    while time.time() < stop_at:
        try:
            p.produce(topic, val, key=str(i).encode(), on_delivery=dr)
            i += 1
        except BufferError:
            p.poll(0.02)
            continue
        if i % 100 == 0:
            p.poll(0)
    p.flush(120)
    end = time.time() + 0.6
    while time.time() < end:
        p.poll(0.1)
    st["sent"] = i
    st["thr_avg"] = round(sum(st["thr_avg"]) / len(st["thr_avg"]), 1) if st["thr_avg"] else 0
    q.put(st)


# ---------------------------------------------------------------- tenant A (main process)
def rides_run(topic, pings):
    lat, errs, thr = [], [0], [0]

    def dr(err, msg):
        if err:
            errs[0] += 1
        else:
            lat.append((msg.latency() or 0) * 1000)

    def stats(s):
        for b in json.loads(s).get("brokers", {}).values():
            thr[0] = max(thr[0], b.get("throttle", {}).get("max", 0))

    p = Producer({"bootstrap.servers": BOOTSTRAP, "client.id": A_CLIENT, "acks": "all",
                  "linger.ms": 5, "log_level": 2,
                  "statistics.interval.ms": 500, "stats_cb": stats})
    n = A_RATE * A_SECONDS
    t0 = time.time()
    for i in range(n):
        wait = t0 + i / A_RATE - time.time()
        if wait > 0:
            time.sleep(wait)
        k, v = pings[i % len(pings)]
        p.produce(topic, v, key=k, on_delivery=dr)
        p.poll(0)
    p.flush(120)
    end = time.time() + 0.6
    while time.time() < end:
        p.poll(0.1)
    return {"p50": round(pct(lat, 50), 1), "p99": round(pct(lat, 99), 1),
            "errors": errs[0], "throttle_max": thr[0]}


def run_shared(tag, with_b, warmup=B_WARMUP):
    """A for A_SECONDS; if with_b, B floods from B_WARMUP s before A until A ends."""
    pings = make_pings(A_RATE * A_SECONDS)
    a_topic = create_topic(f"lab22_rides_{tag}_{RUN_ID}")
    b_topic = create_topic(f"lab22_backfill_{tag}_{RUN_ID}", config=FLOOD_LIMITS) if with_b else None
    procs, q = [], None
    if with_b:
        ctx = mp.get_context("spawn")
        q = ctx.Queue()
        now = time.time()
        t_from = now + warmup
        t_to = t_from + A_SECONDS
        for _ in range(B_PROCS):
            pr = ctx.Process(target=backfill_worker, args=(b_topic, t_from, t_to, t_to + 0.5, q))
            pr.start()
            procs.append(pr)
        time.sleep(max(0, t_from - time.time()))
        print(f"   backfill ran {warmup} s first; now measuring rides for {A_SECONDS} s...")
    else:
        print(f"   rides alone, {A_RATE} pings/s for {A_SECONDS} s...")
    a = rides_run(a_topic, pings)
    out = {"A": a}
    if with_b:
        parts = [q.get(timeout=300) for _ in procs]
        for pr in procs:
            pr.join(30)
        win = sum(x["win_bytes"] for x in parts)
        out["B"] = {"mb_s": round(win / A_SECONDS / 1e6, 1),
                    "total_mb": round(sum(x["all_bytes"] for x in parts) / 1e6, 1),
                    "sent": sum(x["sent"] for x in parts),
                    "ok": sum(x["ok"] for x in parts),
                    "err": sum(x["err"] for x in parts),
                    "thr_max": max(x["thr_max"] for x in parts),
                    "thr_avg": round(sum(x["thr_avg"] for x in parts) / len(parts), 1),
                    "in_topic": end_count(b_topic)}
    delete_topics([t for t in (a_topic, b_topic) if t])
    return out


# ---------------------------------------------------------------- phases
def phase1():
    print("\nPHASE 1: NOISY NEIGHBOUR (no quota)")
    print(f"Rides (A) writes {A_RATE} pings/s, acks=all. We measure A's write latency")
    print(f"(produce() to broker confirmation) alone, then while analytics (B) floods the")
    print(f"cluster with 10 KB records from {B_PROCS} processes, no quota.")
    clear_quota(B_CLIENT)
    mine = ask("P1", "While B floods, A's p99 write latency compared with A alone is...", {
        "A": "About the same (less than 1.5x)",
        "B": "1.5x to 5x higher",
        "C": "5x to 50x higher",
        "D": "More than 50x higher"})
    base = run_shared("alone", False)
    flood = run_shared("flood", True)
    a0, a1, b = base["A"], flood["A"], flood["B"]
    ratio = a1["p99"] / max(a0["p99"], 0.1)
    correct = "A" if ratio < 1.5 else "B" if ratio < 5 else "C" if ratio < 50 else "D"
    RESULTS["P1"] = {"alone": a0, "flood": a1, "B": b, "ratio": round(ratio, 1)}
    print(f"\n   A alone      : p50 {a0['p50']} ms, p99 {a0['p99']} ms, errors {a0['errors']}")
    print(f"   A + B flood  : p50 {a1['p50']} ms, p99 {a1['p99']} ms, errors {a1['errors']}"
          f"   -> p99 x{ratio:.1f}")
    print(f"   B (backfill) : {b['mb_s']} MB/s, {b['ok']:,} records confirmed, errors {b['err']}")
    why = (f"A's own traffic did not change ({A_RATE}/s). Its p99 went from {a0['p99']} to "
           f"{a1['p99']} ms (x{ratio:.1f}) only because B was writing {b['mb_s']} MB/s into the "
           "same brokers: same network threads, request queues, disks and replication. "
           "Kafka does not protect one client from another unless you add quotas. ")
    if ratio < 1.5:
        why += ("Here the effect was small: the laptop brokers had spare room. On a busy "
                "cluster the same flood hurts much more. ")
    why += ("(D) On a laptop part of the slowdown is shared CPU, not only the brokers; "
            "on real hardware it is mostly broker network, disk and replication.")
    settle("P1", mine, correct, why)
    pause()


def phase2():
    print(f"\nPHASE 2: QUOTA ON B")
    rate = QUOTA_MB * 1024 * 1024
    set_quota(B_CLIENT, rate)
    time.sleep(3)                 # dynamic config reaches all brokers
    print(f"   [kafka-configs.sh] quota now: {show_quota(B_CLIENT)}")
    print(f"   That is producer_byte_rate = {QUOTA_MB} MB/s. Each of the {BROKERS} brokers checks it")
    print(f"   on its own. B writes to {PARTS} partitions whose leaders are spread over all brokers.")
    unthrottled = RESULTS.get("P1", {}).get("B", {}).get("mb_s")
    m2 = ask("P2", "With the quota on B, A's p99 write latency is...", {
        "A": "Back near A-alone (within 2x of it)",
        "B": "Better than Phase 1 but still more than 2x A-alone",
        "C": "As bad as Phase 1 or worse (quota does not help A)"})
    m3 = ask("P3", f"B's total write speed with a {QUOTA_MB} MB/s quota is about...", {
        "A": f"{QUOTA_MB} MB/s (the quota number)",
        "B": f"{QUOTA_MB * BROKERS} MB/s (quota x {BROKERS} brokers)",
        "C": "Unchanged from Phase 1" + (f" (~{unthrottled} MB/s)" if unthrottled else ""),
        "D": "Near 0: the broker rejects B's writes"})
    m4 = ask("P4", "How many of B's records are LOST because of the quota?", {
        "A": "None", "B": "A few percent", "C": "Most of them"})

    base = RESULTS.get("P1", {}).get("alone") or run_shared("alone2", False)["A"]
    print(f"   B starts {Q_WARMUP} s before A is measured, so the measured window is B's steady speed.")
    q = run_shared("quota", True, warmup=Q_WARMUP)
    clear_quota(B_CLIENT)
    a, b = q["A"], q["B"]
    flood_p99 = RESULTS.get("P1", {}).get("flood", {}).get("p99")
    r_base = a["p99"] / max(base["p99"], 0.1)
    if r_base <= 2:
        c2 = "A"
    elif flood_p99 is not None and a["p99"] >= 0.8 * flood_p99:
        c2 = "C"
    else:
        c2 = "B"
    lost = b["sent"] - b["in_topic"]
    lost_pct = 100 * lost / max(b["sent"], 1)
    if b["ok"] == 0 or b["mb_s"] < 0.3:
        c3 = "D"
    else:
        cands = {"A": QUOTA_MB * 1.048576, "B": QUOTA_MB * BROKERS * 1.048576}
        if unthrottled:
            cands["C"] = unthrottled
        c3 = min(cands, key=lambda k: abs(b["mb_s"] - cands[k]) / cands[k])
    c4 = "A" if lost <= 0 else "B" if lost_pct < 50 else "C"
    RESULTS["P2"] = {"A": a, "B": b, "base_p99": base["p99"], "lost": lost}

    print(f"\n   A with quota on B : p50 {a['p50']} ms, p99 {a['p99']} ms (A alone p99 "
          f"{base['p99']}, Phase 1 flood p99 {flood_p99}); A throttle max {a['throttle_max']} ms")
    print(f"   B with quota      : {b['mb_s']} MB/s (quota {QUOTA_MB} MB/s per broker); "
          f"throttle max {b['thr_max']} ms, avg {b['thr_avg']} ms; {b['total_mb']} MB over the whole run")
    print(f"   B records         : sent {b['sent']:,}, confirmed {b['ok']:,}, errors {b['err']}, "
          f"in topic {b['in_topic']:,}, lost {max(lost, 0)}")
    print("   [kafka-configs.sh] quota removed again.")

    why2 = (f"A's p99 is {a['p99']} ms vs {base['p99']} ms alone. The broker slowed only "
            f"client {B_CLIENT}; A has its own client.id, so A's throttle stayed "
            f"{a['throttle_max']} ms. ")
    if c2 != "A":
        why2 += ("A did not fully recover: the quota capped B's bytes, but on a laptop the "
                 "brokers and B's processes still share CPU (D). In production the next step "
                 "is a lower quota for B or separate brokers for rides. ")
    settle("P2", m2, c2, why2)
    settle("P3", m3, c3,
           f"B reached {b['mb_s']} MB/s. The quota is checked PER BROKER: each broker lets B in "
           f"at about {QUOTA_MB} MB/s, and B writes to leaders on all {BROKERS} brokers, so the "
           f"ceiling is about {QUOTA_MB} x {BROKERS} = {QUOTA_MB * BROKERS} MB/s (1 MB = 1,048,576 "
           f"bytes here). The limit is shared by ALL {B_PROCS} B processes (same client.id), so adding "
           f"instances does not escape it. Plan quotas as (team budget / brokers the team writes to).")
    settle("P4", m4, c4,
           f"Lost {max(lost, 0)} of {b['sent']:,}. The broker does NOT reject over-quota writes: it "
           f"answers with a delay (throttle time, here up to {b['thr_max']} ms) and the client "
           "pauses that connection. B is slower, not lossy. Errors would only come if records "
           "waited longer than message.timeout.ms in B's own queue.")
    ui_hint("Brokers -> Configs (quotas are not shown there; use kafka-configs.sh --describe)")
    pause()


def phase3():
    print("\nPHASE 3: STORAGE COST")
    n, size = 5000, B_MSG
    print(f"   Writing {n:,} x {size // 1024} KB random records = {n * size / 1e6:.1f} MB of "
          "payload, no compression, RF 3.")
    mine = ask("P5", "Total disk used by this topic across all brokers is about...", {
        "A": "1x the bytes written", "B": "3x", "C": "6x", "D": "9x"})
    t = create_topic(f"lab22_storage_{RUN_ID}")
    p = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all", "linger.ms": 20,
                  "compression.type": "none", "log_level": 2})
    val = os.urandom(size)
    for i in range(n):
        while True:
            try:
                p.produce(t, val, key=str(i).encode())
                break
            except BufferError:
                p.poll(0.05)
        p.poll(0)
    p.flush(120)
    written = n * size
    disk = disk_after_sync([t])[t]
    ratio = disk / written
    correct = min({"A": 1, "B": 3, "C": 6, "D": 9}.items(), key=lambda kv: abs(ratio - kv[1]))[0]
    RESULTS["P3"] = {"written_mb": round(written / 1e6, 1), "disk_mb": round(disk / 1e6, 1),
                     "ratio": round(ratio, 2)}
    print(f"\n   Payload written : {written / 1e6:.1f} MB")
    print(f"   On disk (all replicas, kafka-log-dirs.sh): {disk / 1e6:.1f} MB  -> x{ratio:.2f}")
    settle("P5", mine, correct,
           f"Every byte is stored once per replica: RF 3 means 3 copies, so x{ratio:.2f}. "
           f"The small extra above 3.00 is record and batch headers plus keys. "
           "Storage = write rate x retention x RF. Retention and RF MULTIPLY the bill.")
    # (D) projection: inputs are assumptions, printed so they can be challenged
    ping_b = len(make_pings(1)[0][1])
    online, every_s, days = 1_000_000, 4, 7
    rate = online / every_s * ping_b
    print("\n   Projection for the 5M-driver roadmap (D = assumptions, not measured):")
    print(f"   (D) 1M of 5M drivers online at peak, 1 ping every {every_s} s, {days} days retention,")
    print(f"       ping size {ping_b} bytes (measured from our JSON), no compression.")
    print(f"   Write rate = {online:,}/{every_s} x {ping_b} B = {rate / 1e6:.1f} MB/s")
    print(f"   Disk       = {rate / 1e6:.1f} MB/s x {days * 86400:,} s x 3 = "
          f"{rate * days * 86400 * 3 / 1e12:.1f} TB")
    print("   Lab 20 showed zstd cut ping bytes about 6.9x, so compression is the first lever.")
    RESULTS["P3"]["proj_tb"] = round(rate * days * 86400 * 3 / 1e12, 1)
    RESULTS["P3"]["proj_mb_s"] = round(rate / 1e6, 1)
    delete_topics([t])
    pause()


def read_all(topic, group):
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": group,
                  "enable.auto.commit": False, "log_level": 2})
    md = c.list_topics(topic, timeout=10).topics[topic]
    ends = {}
    tps = []
    for pnum in md.partitions:
        lo, hi = c.get_watermark_offsets(TopicPartition(topic, pnum), timeout=10)
        if hi > lo:
            ends[pnum] = hi
            tps.append(TopicPartition(topic, pnum, lo))
    c.assign(tps)
    got = 0
    deadline = time.time() + 180
    while ends and time.time() < deadline:
        for m in c.consume(1000, 2.0):
            if m.error():
                continue
            got += len(m.value())
            if m.offset() + 1 >= ends.get(m.partition(), 1 << 62):
                ends.pop(m.partition(), None)
    c.close()
    return got


def phase4():
    print("\nPHASE 4: CHARGEBACK")
    a_n = 150_000
    b_n = 5000
    a_readers = ["surge", "eta", "fraud", "maps", "lakehouse"]
    b_readers = ["warehouse-load"]
    a_ret, b_ret = 7, 1
    print(f"   Rides (A)    : writes {a_n:,} small pings; read by {len(a_readers)} services "
          f"({', '.join(a_readers)}); retention {a_ret} days")
    print(f"   Analytics (B): writes {b_n:,} x 10 KB records; read by {len(b_readers)} job; "
          f"retention {b_ret} day")
    print("   Cost share = average of three shares: bytes written, bytes read, "
          "disk x retention days. (D) equal weights; real weights come from your bill.")
    mine = ask("P6", "Who pays the LARGER share in total?", {
        "A": "Analytics (B): it writes more bytes",
        "B": "Rides (A)",
        "C": "About 50/50 (each between 45% and 55%)"})
    ta = create_topic(f"lab22_rides_bill_{RUN_ID}", config={"retention.ms": str(a_ret * 86_400_000)})
    tb = create_topic(f"lab22_backfill_bill_{RUN_ID}", config={"retention.ms": str(b_ret * 86_400_000)})
    p = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all", "linger.ms": 20,
                  "compression.type": "none", "log_level": 2})
    w = {"A": 0, "B": 0}
    for k, v in make_pings(a_n):
        while True:
            try:
                p.produce(ta, v, key=k)
                break
            except BufferError:
                p.poll(0.05)
        w["A"] += len(v)
        p.poll(0)
    val = os.urandom(B_MSG)
    for i in range(b_n):
        while True:
            try:
                p.produce(tb, val, key=str(i).encode())
                break
            except BufferError:
                p.poll(0.05)
        w["B"] += len(val)
        p.poll(0)
    p.flush(120)
    print("   written; now each reader reads its topic from the start...")
    r = {"A": sum(read_all(ta, f"{g}_{RUN_ID}") for g in a_readers),
         "B": sum(read_all(tb, f"{g}_{RUN_ID}") for g in b_readers)}
    disk = disk_after_sync([ta, tb])
    s = {"A": disk[ta] * a_ret, "B": disk[tb] * b_ret}

    def share(d):
        tot = d["A"] + d["B"]
        return {k: 100 * v / tot for k, v in d.items()} if tot else {"A": 50, "B": 50}

    sw, sr, ss = share(w), share(r), share(s)
    total = {k: (sw[k] + sr[k] + ss[k]) / 3 for k in ("A", "B")}
    correct = "C" if 45 <= total["A"] <= 55 else ("B" if total["A"] > 55 else "A")
    RESULTS["P4"] = {"w": sw, "r": sr, "s": ss, "t": total,
                     "w_mb": {k: round(v / 1e6, 1) for k, v in w.items()},
                     "r_mb": {k: round(v / 1e6, 1) for k, v in r.items()}}
    print(f"\n   {'':16}{'Rides A':>14}{'Analytics B':>14}")
    print(f"   {'written MB':16}{w['A'] / 1e6:>14.1f}{w['B'] / 1e6:>14.1f}   share A {sw['A']:.0f}%")
    print(f"   {'read MB':16}{r['A'] / 1e6:>14.1f}{r['B'] / 1e6:>14.1f}   share A {sr['A']:.0f}%")
    print(f"   {'disk MB x days':16}{s['A'] / 1e6:>14.1f}{s['B'] / 1e6:>14.1f}   share A {ss['A']:.0f}%")
    print(f"   {'TOTAL share':16}{total['A']:>13.0f}%{total['B']:>13.0f}%")
    settle("P6", mine, correct,
           f"Charging by bytes written alone, rides would pay {sw['A']:.0f}%. But rides is read by "
           f"{len(a_readers)} services (fan-out: every read is network, and cross-AZ on AWS) and "
           f"keeps data {a_ret}x longer, so its total is {total['A']:.0f}%. A fair chargeback "
           "counts writes, reads AND storage x retention; otherwise the team with many readers "
           "and long retention is subsidised and never shrinks either.")
    ui_hint(f"Topics -> {ta} -> Consumers (the {len(a_readers)} readers are not committed groups, "
            "so they will not show)")
    delete_topics([ta, tb])


# ---------------------------------------------------------------- main
def main():
    if os.environ.get("KAFKA_MODE", "local") != "local":
        sys.exit("Lab 22 is LOCAL only. Run with ./local/lab.sh tenant_demo.py")
    try:
        admin().list_topics(timeout=10)
    except Exception:
        sys.exit("Cannot reach local Kafka. Run ./local/up.sh first.")
    start = 1
    if "--from" in sys.argv:
        start = int(sys.argv[sys.argv.index("--from") + 1])
    line("=")
    print("LAB 22: CAPACITY, COST AND TENANTS   (4 phases, 6 predictions, about 3-5 minutes)")
    for n, fn in enumerate([phase1, phase2, phase3, phase4], 1):
        if start <= n:
            fn()

    right = sum(1 for x in SCORE if x[3])
    line("=")
    print("=== LAB 22 SUMMARY (paste this in chat) ===")
    p1 = RESULTS.get("P1")
    if p1:
        print(f"P1 noisy  : A alone p50/p99 {p1['alone']['p50']}/{p1['alone']['p99']} ms; "
              f"with B flood {p1['flood']['p50']}/{p1['flood']['p99']} ms (x{p1['ratio']}); "
              f"B {p1['B']['mb_s']} MB/s, err {p1['B']['err']}")
    p2 = RESULTS.get("P2")
    if p2:
        print(f"P2 quota  : {QUOTA_MB} MB/s/broker on B. A p50/p99 {p2['A']['p50']}/{p2['A']['p99']} "
              f"ms (alone p99 {p2['base_p99']}); B {p2['B']['mb_s']} MB/s, throttle max "
              f"{p2['B']['thr_max']} avg {p2['B']['thr_avg']} ms; sent {p2['B']['sent']}, "
              f"in topic {p2['B']['in_topic']}, lost {max(p2['lost'], 0)}; A throttle "
              f"{p2['A']['throttle_max']} ms")
    p3 = RESULTS.get("P3")
    if p3:
        print(f"P3 storage: wrote {p3['written_mb']} MB, disk {p3['disk_mb']} MB (x{p3['ratio']}); "
              f"(D) projection {p3['proj_mb_s']} MB/s -> {p3['proj_tb']} TB for 7 days RF 3")
    p4 = RESULTS.get("P4")
    if p4:
        print(f"P4 charge : A share write {p4['w']['A']:.0f}% read {p4['r']['A']:.0f}% "
              f"storage {p4['s']['A']:.0f}% total {p4['t']['A']:.0f}% (B {p4['t']['B']:.0f}%); "
              f"written MB {p4['w_mb']}, read MB {p4['r_mb']}")
    print(f"Predictions: {right}/{len(SCORE)}  " +
          " ".join(f"{q}:{m}/{c}" for q, m, c, _ in SCORE))
    line("=")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nStopped.")
    finally:
        try:
            clear_quota(B_CLIENT)     # never leave the quota behind
        except Exception:
            pass
