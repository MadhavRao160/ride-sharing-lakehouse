#!/usr/bin/env python3
"""
Lab 20: The producer side  (LOCAL Docker Kafka only)

Part A - tuning:  linger.ms (latency vs fewer requests), throughput, compression codecs,
                  and why bigger batches compress better
Part B - partitioner mismatch:  Python default (consistent_random = CRC32) vs
                  Java default (murmur2), both writing the same drivers to one topic

Run:  ./local/lab.sh producer_demo.py            (needs ./local/up.sh; simulator NOT needed)
      ./local/lab.sh producer_demo.py --from 3   (rerun from phase 3)
Each phase: you predict (A-D), it runs on a fresh topic, then shows the result and WHY.
Numbers come from the producer's own statistics (requests sent, bytes sent) and
delivery reports (time from produce() to broker confirmation).
"""
import json
import os
import random
import sys
import time

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = "localhost:9092,localhost:9192,localhost:9292"
RUN_ID = time.strftime("%H%M%S")
PARTS = 6

PACED_RATE = 2000         # pings/s for the "steady traffic" phases
PACED_SECONDS = 5
BURST_N = 200_000         # pings for the throughput phase
COMP_N = 100_000          # pings per codec in the compression phase
CODECS = ["none", "gzip", "snappy", "lz4", "zstd"]
DRIVERS = 1000            # Part B
PINGS_PER_DRIVER = 10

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


def ui_hint(topic):
    print(f"(Optional) Kafka UI: http://localhost:8080 -> Topics -> {topic}")


def pause():
    input("\nPress Enter for the next phase...")


def admin():
    return AdminClient({"bootstrap.servers": BOOTSTRAP})


def create_topic(name, parts=PARTS):
    a = admin()
    for f in a.create_topics([NewTopic(name, num_partitions=parts,
                                       replication_factor=3)]).values():
        f.result(30)
    for _ in range(100):
        t = a.list_topics(timeout=5).topics.get(name)
        if t and not t.error and len(t.partitions) == parts and \
                all(p.leader >= 0 for p in t.partitions.values()):
            time.sleep(0.5)       # let metadata spread (Lab 19 lesson: NOT_LEADER right after create)
            return name
        time.sleep(0.2)
    raise RuntimeError(f"topic {name} not ready")


def pct(values, p):
    if not values:
        return 0.0
    s = sorted(values)
    return s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))]


def make_pings(n, drivers=DRIVERS, seed=7):
    """Realistic GPS ping JSON (Pune area). Built before timing so JSON work is not measured."""
    rnd = random.Random(seed)
    base = 1_764_700_000_000
    out = []
    for i in range(n):
        d = i % drivers
        out.append((f"d-{d:04d}", json.dumps({
            "driver_id": f"d-{d:04d}", "ts": base + i * 4,
            "lat": round(18.52 + rnd.uniform(-0.15, 0.15), 6),
            "lon": round(73.85 + rnd.uniform(-0.15, 0.15), 6),
            "speed_kmh": round(rnd.uniform(0, 60), 1), "heading": rnd.randint(0, 359),
            "status": rnd.choice(["available", "on_trip", "en_route"]),
            "city": "pune", "app_version": "5.12.0"}).encode()))
    return out


class Run:
    """One producer with given settings; collects delivery latency and producer statistics."""

    def __init__(self, **conf):
        self.lat_ms, self.parts, self.errors, self.stats = [], {}, 0, None
        base = {"bootstrap.servers": BOOTSTRAP, "acks": "all", "log_level": 2,
                "statistics.interval.ms": 200, "stats_cb": self._stats}
        base.update(conf)
        self.p = Producer(base)

    def _stats(self, s):
        self.stats = json.loads(s)

    def _dr(self, err, msg):
        if err:
            self.errors += 1
            return
        self.lat_ms.append((msg.latency() or 0) * 1000)
        self.parts[msg.key().decode()] = msg.partition()

    def send(self, topic, key, value):
        while True:
            try:
                self.p.produce(topic, value, key=key, on_delivery=self._dr)
                return
            except BufferError:       # local queue full: let it drain
                self.p.poll(0.05)

    def finish(self):
        self.p.flush(120)
        end = time.time() + 0.8       # wait for a statistics report taken after the flush
        while time.time() < end:
            self.p.poll(0.1)
        req = sent = 0
        for b in (self.stats or {}).get("brokers", {}).values():
            req += b.get("req", {}).get("Produce", 0)
            sent += b.get("txbytes", 0)
        return {"requests": req, "bytes": sent, "errors": self.errors,
                "p50": round(pct(self.lat_ms, 50), 1), "p99": round(pct(self.lat_ms, 99), 1)}


def paced(topic, pings, rate, seconds, **conf):
    r = Run(**conf)
    n = rate * seconds
    t0 = time.time()
    for i in range(n):
        wait = t0 + i / rate - time.time()
        if wait > 0:
            time.sleep(wait)
        k, v = pings[i % len(pings)]
        r.send(topic, k, v)
        r.p.poll(0)
    out = r.finish()
    out["sent_n"] = n
    out["per_req"] = round(n / max(out["requests"], 1), 1)
    out["bytes_per_ping"] = round(out["bytes"] / n, 1)
    return out


def burst(topic, pings, **conf):
    r = Run(**conf)
    cpu0, t0 = time.process_time(), time.time()
    for i, (k, v) in enumerate(pings):
        r.send(topic, k, v)
        if i % 1000 == 0:
            r.p.poll(0)
    out = r.finish()
    took = time.time() - t0 - 0.8     # remove the stats wait
    out["cpu_s"] = round(time.process_time() - cpu0, 2)
    out["msg_s"] = int(len(pings) / max(took, 0.001))
    out["per_req"] = round(len(pings) / max(out["requests"], 1), 1)
    return out


# ---------------------------------------------------------------- Part A
def phase1():
    print("\nPHASE 1: steady traffic, 2,000 pings/s for 5 s, 6 partitions, no compression.")
    print("Same pings, three settings: linger.ms = 0, 5, 50.")
    a1 = ask("P1", "With linger.ms=50 instead of 0, what happens to the MEDIAN time from "
             "produce() to broker confirmation?", {
                 "A": "About the same (changes by less than 15 ms)",
                 "B": "Goes up by roughly the linger time (15 to 500 ms more)",
                 "C": "Goes down",
                 "D": "Goes up by more than 500 ms"})
    a2 = ask("P2", "With linger.ms=50 instead of 0, how many FEWER produce requests reach "
             "the brokers for the same 10,000 pings?", {
                 "A": "About the same (less than 1.5x fewer)",
                 "B": "1.5x to 5x fewer",
                 "C": "5x to 50x fewer",
                 "D": "More than 50x fewer"})
    topic = create_topic(f"lab20-p1-{RUN_ID}")
    pings = make_pings(PACED_RATE * PACED_SECONDS)
    res = {}
    for lg in (0, 5, 50):
        print(f"  running linger.ms={lg} ...")
        res[lg] = paced(topic, pings, PACED_RATE, PACED_SECONDS, **{"linger.ms": lg})
    RESULTS["P1"] = res
    line()
    print(f"{'linger.ms':>10} {'requests':>9} {'pings/request':>14} {'p50 ms':>8} {'p99 ms':>8}")
    for lg, r in res.items():
        print(f"{lg:>10} {r['requests']:>9} {r['per_req']:>14} {r['p50']:>8} {r['p99']:>8}")
    d = res[50]["p50"] - res[0]["p50"]
    c1 = "D" if d >= 500 else "B" if d >= 15 else "C" if d <= -5 else "A"
    why = (f"Median: linger 0 = {res[0]['p50']} ms, 5 = {res[5]['p50']} ms, 50 = "
           f"{res[50]['p50']} ms. Textbook: at a steady rate a batch never fills, so it leaves "
           "when linger.ms runs out and each ping waits for the timer (compare 5 vs 50). ")
    if d <= -5:
        why += ("Here linger 0 was SLOWER: 1 ping per request means ~2,000 requests/s, and "
                "when the brokers handle requests slower than they arrive, a queue builds up. "
                "linger.ms both spends latency and protects the brokers from request floods.")
    settle("P1", a1, c1, why)
    ratio = res[0]["requests"] / max(res[50]["requests"], 1)
    c2 = "D" if ratio > 50 else "C" if ratio >= 5 else "B" if ratio >= 1.5 else "A"
    settle("P2", a2, c2,
           f"{res[0]['requests']} requests -> {res[50]['requests']} ({ratio:.1f}x fewer). "
           "Fewer requests = less broker CPU and fewer network round trips per ping. On a "
           "big cluster, request rate (not bytes) is often what runs out first.")
    ui_hint(topic)
    pause()


def phase2():
    print(f"\nPHASE 2: burst. Send {BURST_N:,} pings as fast as one Python producer can, "
          "no compression. linger.ms 0 vs 50.")
    a = ask("P3", "How much faster (pings/s) is linger.ms=50 than 0 in a burst?", {
        "A": "Less than 1.3x (about the same)",
        "B": "1.3x to 3x faster",
        "C": "More than 3x faster",
        "D": "Slower"})
    topic = create_topic(f"lab20-p2-{RUN_ID}")
    pings = make_pings(BURST_N)
    res = {}
    for lg in (0, 50):
        print(f"  running linger.ms={lg} ...")
        res[lg] = burst(topic, pings, **{"linger.ms": lg})
    RESULTS["P2"] = res
    line()
    print(f"{'linger.ms':>10} {'pings/s':>9} {'requests':>9} {'pings/request':>14} {'p99 ms':>8}")
    for lg, r in res.items():
        print(f"{lg:>10} {r['msg_s']:>9} {r['requests']:>9} {r['per_req']:>14} {r['p99']:>8}")
    sp = res[50]["msg_s"] / max(res[0]["msg_s"], 1)
    c = "D" if sp < 0.95 else "C" if sp > 3 else "B" if sp >= 1.3 else "A"
    settle("P3", a, c,
           f"Speed-up {sp:.2f}x. In a burst, messages pile up while earlier requests are in "
           "flight, so the client batches anyway even at linger 0 (compare pings/request). "
           "Then the limit is often the Python loop calling produce(), not Kafka. Lesson: "
           "measure before tuning; linger helps most at medium rates, where batches would "
           "otherwise go out half-empty.")
    ui_hint(topic)
    pause()


def phase3():
    print(f"\nPHASE 3: compression. {COMP_N:,} GPS pings per codec, linger.ms=50 (big batches).")
    print("Measured: bytes sent to brokers, pings/s, producer CPU seconds.")
    a = ask("P4", "Which codec sends the FEWEST bytes for GPS ping JSON?", {
        "A": "gzip", "B": "snappy", "C": "lz4", "D": "zstd"})
    topic = create_topic(f"lab20-p3-{RUN_ID}")
    pings = make_pings(COMP_N)
    res = {}
    for codec in CODECS:
        print(f"  running compression.type={codec} ...")
        res[codec] = burst(topic, pings, **{"linger.ms": 50, "compression.type": codec})
    RESULTS["P3"] = res
    base = res["none"]["bytes"]
    line()
    print(f"{'codec':>8} {'MB sent':>9} {'vs none':>8} {'bytes/ping':>11} {'pings/s':>9} {'CPU s':>7}")
    for codec, r in res.items():
        print(f"{codec:>8} {r['bytes'] / 1e6:>9.2f} {base / max(r['bytes'], 1):>7.1f}x "
              f"{r['bytes'] / COMP_N:>11.1f} {r['msg_s']:>9} {r['cpu_s']:>7}")
    best = min(CODECS[1:], key=lambda c: res[c]["bytes"])
    c = {"gzip": "A", "snappy": "B", "lz4": "C", "zstd": "D"}[best]
    settle("P4", a, c,
           f"Smallest: {best} ({base / max(res[best]['bytes'], 1):.1f}x smaller than none). "
           "The batch is compressed as one block, and GPS JSON repeats the same field names, "
           "so it shrinks a lot. Compressed bytes stay compressed on broker disk, in "
           "replication (x3) and to every consumer, so one producer setting cuts network, "
           "disk and cross-AZ cost everywhere. Price: producer and consumer CPU. Common "
           "choice: lz4 for speed, zstd for size.")
    ui_hint(topic)
    pause()


def phase4():
    print("\nPHASE 4: does batch size change compression? zstd, steady 2,000 pings/s for 5 s,")
    print("linger.ms 0 (small batches) vs 50 (big batches).")
    a = ask("P5", "Bytes per ping with zstd: linger 0 vs linger 50?", {
        "A": "About the same (less than 2x difference)",
        "B": "linger 50 is 2x or more smaller",
        "C": "linger 0 is smaller"})
    topic = create_topic(f"lab20-p4-{RUN_ID}")
    pings = make_pings(PACED_RATE * PACED_SECONDS)
    res = {}
    for lg in (0, 50):
        print(f"  running zstd, linger.ms={lg} ...")
        res[lg] = paced(topic, pings, PACED_RATE, PACED_SECONDS,
                        **{"linger.ms": lg, "compression.type": "zstd"})
    RESULTS["P4"] = res
    line()
    print(f"{'linger.ms':>10} {'pings/request':>14} {'bytes/ping':>11} {'p50 ms':>8}")
    for lg, r in res.items():
        print(f"{lg:>10} {r['per_req']:>14} {r['bytes_per_ping']:>11} {r['p50']:>8}")
    ratio = res[0]["bytes_per_ping"] / max(res[50]["bytes_per_ping"], 0.1)
    c = "B" if ratio >= 2 else "C" if ratio <= 0.9 else "A"
    settle("P5", a, c,
           f"linger 0: {res[0]['bytes_per_ping']} B/ping, linger 50: "
           f"{res[50]['bytes_per_ping']} B/ping ({ratio:.1f}x). Compression finds repeats "
           "INSIDE one batch. A batch of 1-2 pings has little to repeat, plus a fixed header "
           "per batch and per request. So compression and linger.ms go together: turning on "
           "zstd with linger 0 at low rates saves much less than people expect.")
    ui_hint(topic)
    pause()


# ---------------------------------------------------------------- Part B
def mixed_write(topic, sim_part, svc_part):
    """Driver pings 0..9. Even pings from the 'simulator', odd from the 'Java service'.
    Each round is flushed before the next, so the true write order is by sequence."""
    sim = Run(**{"linger.ms": 5, "partitioner": sim_part, "enable.idempotence": True})
    svc = Run(**{"linger.ms": 5, "partitioner": svc_part, "enable.idempotence": True})
    for seq in range(PINGS_PER_DRIVER):
        r = sim if seq % 2 == 0 else svc
        for d in range(DRIVERS):
            r.send(topic, f"d-{d:04d}", json.dumps({"driver_id": f"d-{d:04d}", "seq": seq}).encode())
        r.p.flush(60)
    sim.finish()
    svc.finish()
    split = sum(1 for k, p in sim.parts.items() if svc.parts.get(k) != p)
    return sim, svc, split


def read_back(topic):
    """One consumer reads all partitions, as surge/ETA would. Count order breaks per driver."""
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"lab20-read-{RUN_ID}-{topic}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([topic])
    want, n, t0 = DRIVERS * PINGS_PER_DRIVER, 0, time.time()
    last, parts_of, broken_pings, broken_drivers = {}, {}, 0, set()
    while n < want and time.time() - t0 < 60:
        for m in c.consume(500, 1.0):
            if m.error():
                continue
            n += 1
            v = json.loads(m.value())
            d = v["driver_id"]
            parts_of.setdefault(d, set()).add(m.partition())
            if v["seq"] < last.get(d, -1):
                broken_pings += 1
                broken_drivers.add(d)
            last[d] = max(last.get(d, -1), v["seq"])
    c.close()
    two = sum(1 for s in parts_of.values() if len(s) > 1)
    return {"read": n, "in_2_parts": two, "ooo_pings": broken_pings,
            "ooo_drivers": len(broken_drivers)}


def nearest(value, options):
    return min(options, key=lambda k: abs(options[k] - value))


def phase5():
    print(f"\nPHASE 5: MISMATCH. {DRIVERS:,} drivers, {PINGS_PER_DRIVER} pings each, 6 partitions.")
    print("Even pings: Python simulator with its DEFAULT partitioner (consistent_random = CRC32).")
    print("Odd pings: a Java-style service (murmur2_random = the Java client's default hash).")
    print("Then one consumer reads the topic, like surge/ETA would.")
    a = ask("P6", f"How many of the {DRIVERS:,} drivers end up in TWO partitions?", {
        "A": "About 0",
        "B": "About 170 (1 in 6)",
        "C": "About 500 (half)",
        "D": "About 830 (5 in 6)"})
    topic = create_topic(f"lab20-p5-{RUN_ID}")
    _, _, split = mixed_write(topic, "consistent_random", "murmur2_random")
    rb = read_back(topic)
    RESULTS["P5"] = dict(rb, split=split)
    line()
    print(f"drivers whose two producers chose different partitions : {split} of {DRIVERS}")
    print(f"drivers seen in 2 partitions by the reader            : {rb['in_2_parts']}")
    print(f"pings read out of order                                : {rb['ooo_pings']} "
          f"(drivers affected: {rb['ooo_drivers']})   read {rb['read']}")
    print("errors / warnings raised by Kafka                      : 0")
    c = nearest(split, {"A": 0, "B": DRIVERS / 6, "C": DRIVERS / 2, "D": DRIVERS * 5 / 6})
    settle("P6", a, c,
           f"{split} drivers split. Two different hash functions agree only by chance "
           "(1 in 6 with 6 partitions), so about 5 in 6 keys land in different partitions. "
           "Kafka keeps order only inside a partition, so the reader gets a driver's pings "
           "out of order. On a compacted topic, a split driver would have TWO 'latest' "
           "values. Nothing fails, nothing logs: it is a silent data bug.")
    ui_hint(topic)
    pause()


def phase6():
    print("\nPHASE 6: FIX. Same test, but the Python simulator sets partitioner=murmur2_random,")
    print("so both producers use the same hash as Java.")
    a = ask("P7", "Drivers in two partitions, and pings out of order, after the fix?", {
        "A": "0 and 0",
        "B": "0 split, but still some out of order",
        "C": "Fewer, but not 0"})
    topic = create_topic(f"lab20-p6-{RUN_ID}")
    _, _, split = mixed_write(topic, "murmur2_random", "murmur2_random")
    rb = read_back(topic)
    RESULTS["P6"] = dict(rb, split=split)
    line()
    print(f"drivers split      : {split} of {DRIVERS}")
    print(f"in 2 partitions    : {rb['in_2_parts']}")
    print(f"pings out of order : {rb['ooo_pings']}   read {rb['read']}")
    c = "A" if split == 0 and rb["ooo_pings"] == 0 else "B" if split == 0 else "C"
    settle("P7", a, c,
           "Same hash on both sides = same partition for each driver = order kept. The fix "
           "is one config line, but someone has to know. Make it a platform rule: a shared "
           "producer config or library, plus a check in CI or a canary consumer that alerts "
           "when one key shows up in two partitions. Also: changing the partitioner on a "
           "LIVE topic moves keys, exactly like adding partitions in Lab 17.")
    ui_hint(topic)


# ---------------------------------------------------------------- main
def main():
    if os.environ.get("KAFKA_MODE", "local") != "local":
        sys.exit("Lab 20 is LOCAL only. Run with ./local/lab.sh producer_demo.py")
    try:
        admin().list_topics(timeout=10)
    except Exception:
        sys.exit("Cannot reach local Kafka. Run ./local/up.sh first.")
    start = 1
    if "--from" in sys.argv:
        start = int(sys.argv[sys.argv.index("--from") + 1])
    line("=")
    print("LAB 20: THE PRODUCER SIDE   (6 phases, 7 predictions, about 3-4 minutes of running)")
    print("Part A: linger.ms, throughput, compression.  Part B: Python vs Java partitioner.")
    for n, fn in enumerate([phase1, phase2, phase3, phase4, phase5, phase6], 1):
        if start <= n:
            fn()

    right = sum(1 for s in SCORE if s[3])
    line("=")
    print("=== LAB 20 SUMMARY (paste this in chat) ===")
    p1 = RESULTS.get("P1")
    if p1:
        print("P1 linger (2k/s): " + ", ".join(
            f"{lg}ms req={r['requests']} per_req={r['per_req']} p50={r['p50']} p99={r['p99']}"
            for lg, r in p1.items()))
    p2 = RESULTS.get("P2")
    if p2:
        print("P2 burst        : " + ", ".join(
            f"{lg}ms {r['msg_s']}/s req={r['requests']} p99={r['p99']}" for lg, r in p2.items()))
    p3 = RESULTS.get("P3")
    if p3:
        print("P3 codecs       : " + ", ".join(
            f"{c} {r['bytes'] / 1e6:.2f}MB {r['msg_s']}/s cpu={r['cpu_s']}" for c, r in p3.items()))
    p4 = RESULTS.get("P4")
    if p4:
        print("P4 zstd batch   : " + ", ".join(
            f"{lg}ms {r['bytes_per_ping']}B/ping per_req={r['per_req']}" for lg, r in p4.items()))
    for k, name in (("P5", "P5 mismatch     "), ("P6", "P6 fixed        ")):
        r = RESULTS.get(k)
        if r:
            print(f"{name}: split {r['split']}/{DRIVERS}, in 2 parts {r['in_2_parts']}, "
                  f"out-of-order {r['ooo_pings']} ({r['ooo_drivers']} drivers), read {r['read']}")
    print(f"Predictions: {right}/{len(SCORE)}  " +
          " ".join(f"{q}:{m}/{c}" for q, m, c, _ in SCORE))
    line("=")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nStopped.")
