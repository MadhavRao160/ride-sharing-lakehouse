#!/usr/bin/env python3
"""
Lab 19: When consumers fail  (LOCAL Docker Kafka only)

Part A - poison message:   retry forever  vs  skip  vs  DLQ + retries
Part B - slow consumer vs retention:  auto.offset.reset = earliest / latest / error
         (Python 'error' = Java 'none')

Run:  ./local/lab.sh consumer_fail_demo.py      (needs ./local/up.sh; simulator NOT needed)
Each phase: you predict (A-D), it runs on a fresh topic, then shows the result and WHY.
"""
import json
import os
import random
import subprocess
import sys
import threading
import time
from pathlib import Path

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = "localhost:9092,localhost:9192,localhost:9292"
REPO = Path(__file__).resolve().parents[2]
RUN_ID = time.strftime("%H%M%S")

# Part A settings
A_SECONDS = 15            # each Part A phase runs this long
A_RATE_PER_PART = 100     # msg/s per partition (3 partitions = 300 msg/s)
POISON_AT = 5.0           # second at which the bad ping is written (partition 0)
POISON_DRIVER = "d-0000"
FLAKY_TIMES = [1.0, 1.3, 1.6, 1.9, 2.2]   # 5 good pings that hit a short "DB timeout"
FLAKY_FAILS = 2           # each flaky ping fails 2 times, works on the 3rd try
MAX_TRIES = 3             # DLQ mode: tries for transient errors before DLQ

# Part B settings
B_SECONDS = 20
B_RATE = 300              # msg/s written
B_DELAY = 0.01            # consumer work per message -> ~100 msg/s read (3x too slow)
DELETE_AT = 10.0          # second at which "retention" removes old data
KEEP = 1500               # retention keeps only the newest ~1,500 messages (~5 s)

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
        a = input("Your answer [A/B/C/D]: ").strip().upper()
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


def create_topic(name, parts):
    a = admin()
    for f in a.create_topics([NewTopic(name, num_partitions=parts,
                                       replication_factor=3)]).values():
        f.result(30)
    for _ in range(100):
        t = a.list_topics(timeout=5).topics.get(name)
        if t and not t.error and len(t.partitions) == parts and \
                all(p.leader >= 0 for p in t.partitions.values()):
            return
        time.sleep(0.2)
    raise RuntimeError(f"topic {name} not ready")


def producer():
    return Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all",
                     "enable.idempotence": True, "linger.ms": 5, "log_level": 2})


class TransientError(Exception):
    pass


def wm(c, tp, tries=40):
    """Watermarks, retried: right after topic creation a broker can briefly say
    'not leader' while metadata spreads."""
    for i in range(tries):
        try:
            return c.get_watermark_offsets(tp, timeout=5, cached=False)
        except Exception:
            if i == tries - 1:
                raise
            time.sleep(0.25)


class PingProducer(threading.Thread):
    """Writes driver pings at a steady rate. Driver i always goes to partition i % parts."""

    def __init__(self, topic, parts, rate_per_part, inject):
        super().__init__(daemon=True)
        self.topic, self.parts, self.rate, self.inject = topic, parts, rate_per_part, inject
        self.stop_evt = threading.Event()
        self.t0 = None
        self.sent = 0
        self.drivers = {p: [f"d-{i:04d}" for i in range(30) if i % parts == p]
                        for p in range(parts)}

    def run(self):
        p = producer()
        sent_part = {i: 0 for i in range(self.parts)}
        flaky = list(FLAKY_TIMES) if self.inject else []
        poison_done = not self.inject
        seq = 0
        self.t0 = time.time()
        while not self.stop_evt.is_set():
            el = time.time() - self.t0
            for part in range(self.parts):
                while sent_part[part] < int(el * self.rate):
                    d = random.choice(self.drivers[part])
                    v = {"driver": d, "seq": seq, "lat": 18.52, "lon": 73.85,
                         "ts": time.time()}
                    p.produce(self.topic, key=d, value=json.dumps(v).encode(),
                              partition=part)
                    sent_part[part] += 1
                    seq += 1
            while flaky and el >= flaky[0]:
                flaky.pop(0)
                part = 1 + (len(flaky) % (self.parts - 1))
                d = random.choice(self.drivers[part])
                v = {"driver": d, "seq": seq, "lat": 18.52, "lon": 73.85,
                     "ts": time.time(), "flaky": True}
                p.produce(self.topic, key=d, value=json.dumps(v).encode(), partition=part)
                seq += 1
            if not poison_done and el >= POISON_AT:
                # broken JSON from a buggy app version: can never be parsed
                p.produce(self.topic, key=POISON_DRIVER,
                          value=b'{"driver": "d-0000", "lat": 18.5', partition=0)
                poison_done = True
            p.poll(0)
            time.sleep(0.005)
        p.flush(30)
        self.sent = sum(sent_part.values())


def start_producer(topic, parts, rate, inject):
    pr = PingProducer(topic, parts, rate, inject)
    pr.start()
    while pr.t0 is None:
        time.sleep(0.01)
    return pr


# ---------------------------------------------------------------- Part A
def process(msg, attempts):
    data = json.loads(msg.value())            # poison -> ValueError (permanent)
    if data.get("flaky"):
        k = (msg.partition(), msg.offset())
        attempts[k] = attempts.get(k, 0) + 1
        if attempts[k] <= FLAKY_FAILS:
            raise TransientError("DB timeout")  # transient: works if retried
    time.sleep(0.001)                          # the real work


def run_part_a(mode):
    topic = f"lab19_a_{mode}_{RUN_ID}"
    create_topic(topic, 3)
    dlq = topic + ".dlq"
    dlq_prod = None
    if mode == "dlq":
        create_topic(dlq, 1)
        dlq_prod = producer()

    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": topic + "_g",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False,
                  "log_level": 2})
    assigned = []
    c.subscribe([topic], on_assign=lambda cons, parts: assigned.append(len(parts)))
    print("Joining consumer group (a few seconds)...")
    t_end = time.time() + 30
    while not assigned and time.time() < t_end:
        c.poll(0.5)

    pr = start_producer(topic, 3, A_RATE_PER_PART, inject=True)
    print(f"Running {A_SECONDS} s: 300 pings/s into 3 partitions; 5 pings hit a short "
          f"DB timeout at ~1-2 s; 1 bad ping in partition 0 at {POISON_AT:.0f} s ...")
    deadline = time.time() + A_SECONDS
    attempts, done = {}, {}
    r = dict(processed=0, lost=0, lost_good=0, dlq=0, retries=0, poison_seen=None,
             poison_cleared=None, poison_off=None, same_driver_after=0,
             after_poison={0: 0, 1: 0, 2: 0}, stuck=False)

    def now():
        return time.time() - pr.t0

    def mark_poison(msg):
        if r["poison_seen"] is None:
            r["poison_seen"], r["poison_off"] = now(), msg.offset()

    def send_dlq(msg, err):
        delivered = []
        dlq_prod.produce(dlq, key=msg.key(), value=msg.value(), headers=[
            ("orig.topic", topic), ("orig.partition", str(msg.partition())),
            ("orig.offset", str(msg.offset())), ("error", str(err)[:200])],
            on_delivery=lambda e, m: delivered.append(e is None))
        dlq_prod.flush(10)
        if delivered and delivered[0]:
            r["dlq"] += 1
            c.commit(message=msg, asynchronous=False)   # commit ONLY after DLQ confirmed
        else:
            raise RuntimeError("DLQ write not confirmed")

    while time.time() < deadline and not r["stuck"]:
        msg = c.poll(0.2)
        if msg is None or msg.error():
            continue
        ok = False
        if mode == "retry":                          # retry forever, in place
            while True:
                try:
                    process(msg, attempts)
                    ok = True
                    break
                except Exception as e:
                    r["retries"] += 1
                    if isinstance(e, ValueError):
                        mark_poison(msg)
                    if time.time() >= deadline:
                        r["stuck"] = True
                        break
                    time.sleep(0.2)
        elif mode == "skip":                         # skip on ANY error
            try:
                process(msg, attempts)
                ok = True
            except Exception as e:
                r["lost"] += 1
                if isinstance(e, ValueError):
                    mark_poison(msg)
                    r["poison_cleared"] = now()
                else:
                    r["lost_good"] += 1
        else:                                        # DLQ + retries for transient
            for attempt in range(1, MAX_TRIES + 1):
                try:
                    process(msg, attempts)
                    ok = True
                    break
                except ValueError as e:              # permanent -> DLQ at once
                    mark_poison(msg)
                    send_dlq(msg, e)
                    r["poison_cleared"] = now()
                    break
                except TransientError as e:
                    r["retries"] += 1
                    if attempt == MAX_TRIES:
                        send_dlq(msg, e)
                    else:
                        time.sleep(0.2 * attempt)
        if r["stuck"]:
            break
        done[msg.partition()] = msg.offset()
        if ok:
            r["processed"] += 1
            if r["poison_seen"] is not None and msg.offset() != r["poison_off"]:
                r["after_poison"][msg.partition()] += 1
            if (msg.partition() == 0 and r["poison_off"] is not None
                    and msg.offset() > r["poison_off"]
                    and msg.key() == POISON_DRIVER.encode()):
                r["same_driver_after"] += 1
            if r["processed"] % 200 == 0:
                try:
                    c.commit(asynchronous=True)
                except Exception:
                    pass

    stuck_until = now()
    pr.stop_evt.set()
    pr.join()
    r["lag"] = {}
    for p in range(3):
        lo, hi = wm(c, TopicPartition(topic, p))
        r["lag"][p] = hi - (done.get(p, -1) + 1)
    if r["poison_seen"] is not None:
        end = r["poison_cleared"] if r["poison_cleared"] is not None else stuck_until
        r["stuck_s"] = round(end - r["poison_seen"], 2)
    c.close()

    if mode == "dlq" and r["dlq"]:
        dc = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": dlq + "_reader",
                       "enable.auto.commit": False, "log_level": 2})
        dc.assign([TopicPartition(dlq, 0, 0)])
        t_end = time.time() + 10
        while time.time() < t_end:
            m = dc.poll(0.5)
            if m is not None and not m.error():
                r["dlq_headers"] = {k: v.decode() for k, v in (m.headers() or [])}
                r["dlq_value"] = m.value().decode(errors="replace")
                break
        dc.close()
    r["topic"] = topic
    return r


def show_a(r):
    line()
    print(f"RESULT  topic {r['topic']}")
    print(f"  processed OK            : {r['processed']}")
    print(f"  lost (skipped)          : {r['lost']}  (of which good pings: {r['lost_good']})")
    print(f"  sent to DLQ             : {r['dlq']}")
    print(f"  retries                 : {r['retries']}")
    print(f"  bad ping blocked for    : {r.get('stuck_s', 'n/a')} s"
          f"{'  (STILL STUCK when the phase ended)' if r['stuck'] else ''}")
    print(f"  processed after bad ping: p0={r['after_poison'][0]} "
          f"p1={r['after_poison'][1]} p2={r['after_poison'][2]}")
    print(f"  lag at end (msgs)       : p0={r['lag'][0]} p1={r['lag'][1]} p2={r['lag'][2]}")


# ---------------------------------------------------------------- Part B
def delete_before(topic, offset):
    """Same effect as retention: move the log start offset forward."""
    a = admin()
    if hasattr(a, "delete_records"):
        try:
            for f in a.delete_records([TopicPartition(topic, 0, offset)]).values():
                f.result(30)
            return "AdminClient.delete_records"
        except Exception:
            pass
    js = json.dumps({"partitions": [{"topic": topic, "partition": 0, "offset": offset}],
                     "version": 1})
    cmd = ("cat > /tmp/lab19_del.json && /opt/kafka/bin/kafka-delete-records.sh "
           "--bootstrap-server kafka1:19092 --offset-json-file /tmp/lab19_del.json")
    for base in (["docker", "exec", "-i", "kafka1"],
                 ["docker", "compose", "-f", str(REPO / "local/docker-compose.yml"),
                  "exec", "-T", "kafka1"]):
        try:
            out = subprocess.run(base + ["sh", "-c", cmd], input=js, text=True,
                                 capture_output=True, timeout=60)
            if out.returncode == 0:
                return "kafka-delete-records.sh"
        except Exception:
            continue
    raise RuntimeError("could not delete records (check ./local/up.sh is running)")


def run_part_b(reset):
    topic = f"lab19_b_{reset}_{RUN_ID}"
    create_topic(topic, 1)
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": topic + "_g",
                  "auto.offset.reset": reset, "enable.auto.commit": False,
                  # small fetches so the consumer does not pre-load the whole backlog
                  "fetch.message.max.bytes": 2048, "fetch.max.bytes": 4096,
                  "message.max.bytes": 4096, "queued.max.messages.kbytes": 1,
                  "queued.min.messages": 1, "log_level": 2})
    c.assign([TopicPartition(topic, 0, 0)])   # start at offset 0 (reset policy used only on out-of-range)
    wm(c, TopicPartition(topic, 0))           # wait until the leader answers
    pr = start_producer(topic, 1, B_RATE, inject=False)
    print(f"Running {B_SECONDS} s: writing {B_RATE}/s, consumer reads ~{int(1 / B_DELAY)}/s. "
          f"At {DELETE_AT:.0f} s retention removes old data ...")
    tp = TopicPartition(topic, 0)
    deadline = time.time() + B_SECONDS
    processed, last, r = set(), -1, dict(error=None, jump=None, deleted=False)
    lag_samples = []
    next_sample = 0.0

    def now():
        return time.time() - pr.t0

    while time.time() < deadline:
        t = now()
        if t >= next_sample:
            lo, hi = wm(c, tp)
            lag_samples.append((round(t), hi - (last + 1)))
            next_sample += 1.0
        if not r["deleted"] and t >= DELETE_AT:
            lo, hi = wm(c, tp)
            target = min(hi, max(hi - KEEP, last + 1 + 300))
            r["lag_before"] = hi - (last + 1)
            r["pos_at_delete"] = last + 1
            r["method"] = delete_before(topic, target)
            r["target"] = target
            r["deleted"] = True
            r["delete_t"] = round(now(), 1)
        msg = c.poll(0.2)
        if msg is None:
            continue
        if msg.error():
            if reset == "error":
                r["error"] = str(msg.error())
                r["error_t"] = round(now(), 1)
                break
            continue
        off = msg.offset()
        if off > last + 1 and last >= 0 and r["jump"] is None:
            lo, hi = wm(c, tp)
            r["jump"] = (last, off)
            r["lag_after"] = hi - off
            r["jump_t"] = round(now(), 1)
        processed.add(off)
        last = off
        time.sleep(B_DELAY)

    pr.stop_evt.set()
    pr.join()
    lo, hi = wm(c, tp)
    c.close()
    tgt = r.get("target", 0)
    r["deleted_unread"] = tgt - sum(1 for o in processed if o < tgt)
    r["skipped"] = (last + 1) - len(processed) if last >= 0 else 0
    r["skipped_kept"] = max(0, r["skipped"] - r["deleted_unread"]) if r["jump"] else 0
    r["written"], r["read"], r["log_start"], r["topic"] = hi, len(processed), lo, topic
    r["lag_samples"] = lag_samples
    return r


def show_b(r):
    line()
    print(f"RESULT  topic {r['topic']}")
    print(f"  written                     : {r['written']}")
    print(f"  consumer position at delete : {r.get('pos_at_delete')}   (t={r.get('delete_t')} s)")
    print(f"  retention removed offsets   : 0 .. {r.get('target', 0) - 1}  "
          f"(log start now {r['log_start']}; via {r.get('method')})")
    print(f"  deleted BEFORE being read   : {r['deleted_unread']}")
    if r["jump"]:
        print(f"  consumer jumped             : offset {r['jump'][0]} -> {r['jump'][1]} "
              f"at t={r['jump_t']} s, NO error raised")
        print(f"  extra skipped (still kept)  : {r['skipped_kept']}")
        print(f"  total never processed       : {r['skipped']}")
        print(f"  lag just before / after     : {r.get('lag_before')} -> {r.get('lag_after')} msgs")
    if r["error"]:
        print(f"  consumer STOPPED with error : t={r['error_t']} s")
        print(f"  error text                  : {r['error'][:110]}")
        print(f"  skipped silently            : {r['skipped']}")
    print("  lag over time (s:msgs)      : " +
          " ".join(f"{s}:{l}" for s, l in r["lag_samples"][::2]))


# ---------------------------------------------------------------- phases
def main():
    if os.environ.get("KAFKA_MODE", "local") != "local":
        sys.exit("Lab 19 is LOCAL only. Run with ./local/lab.sh consumer_fail_demo.py")
    try:
        admin().list_topics(timeout=10)
    except Exception:
        sys.exit("Cannot reach local Kafka. Run ./local/up.sh first.")

    start = 1
    if "--from" in sys.argv:
        start = int(sys.argv[sys.argv.index("--from") + 1])
    line("=")
    print("LAB 19: WHEN CONSUMERS FAIL   (6 phases, about 3 minutes of running)")
    print("Part A: one bad ping in partition 0. 3 ways to handle it.")
    print("Part B: consumer 3x too slow + short retention. 3 auto.offset.reset settings.")

    # Phase 1
    if start <= 1:
        a = ask("P1", "RETRY FOREVER. One consumer owns all 3 partitions. The bad ping arrives "
                "in p0. What happens?", {
                    "A": "Only p0 stops; p1 and p2 keep flowing",
                    "B": "All 3 partitions stop: the one loop is stuck on the bad ping",
                    "C": "Kafka skips the bad ping by itself after a few tries",
                    "D": "Kafka moves the bad ping to a dead-letter topic by itself"})
        r = run_part_a("retry")
        RESULTS["P1"] = r
        show_a(r)
        other = r["after_poison"][1] + r["after_poison"][2]
        settle("P1", a, "B" if other == 0 else "A",
               "A partition is a queue, and this consumer handles one message at a time. "
               "Retrying in place means the loop never moves on, so all partitions this "
               "consumer owns stop and lag grows on every one. Kafka has no built-in DLQ "
               "and never skips by itself. Not measured here: in production, once the retry "
               "runs longer than max.poll.interval.ms (Lab 18), the consumer is thrown out, "
               "another consumer gets p0, hits the same bad ping, and the group keeps "
               "rebalancing.")
        ui_hint(r["topic"])
        pause()

    # Phase 2
    if start <= 2:
        a = ask("P2", "SKIP ON ANY ERROR. 5 good pings hit a short DB timeout, 1 ping is "
                "broken. How many are lost?", {
                    "A": "0",
                    "B": "1 (just the broken ping)",
                    "C": "More than 1: the broken ping AND the good pings that hit the timeout",
                    "D": "0 lost, but some duplicates"})
        r = run_part_a("skip")
        RESULTS["P2"] = r
        show_a(r)
        settle("P2", a, "C" if r["lost"] > 1 else ("B" if r["lost"] == 1 else "A"),
               "Skip keeps the line moving, but it cannot tell a broken ping (permanent) "
               "from a DB timeout (transient). Good data that only needed a retry is "
               "dropped too, and nothing records what was lost.")
        ui_hint(r["topic"])
        pause()

    # Phase 3
    if start <= 3:
        a = ask("P3", f"DLQ + up to {MAX_TRIES} tries for transient errors. What happens?", {
            "A": "0 lost, 1 in DLQ, no partition stuck",
            "B": "0 lost, 6 in DLQ (broken ping + all timeouts)",
            "C": "1 lost",
            "D": "p0 stays stuck until someone fixes the broken ping"})
        r = run_part_a("dlq")
        RESULTS["P3"] = r
        show_a(r)
        if r.get("dlq_headers"):
            print(f"  DLQ message headers     : {r['dlq_headers']}")
        print(f"  later pings from {POISON_DRIVER} processed while its bad ping sits in the DLQ: "
              f"{r['same_driver_after']}")
        if r["lost"] == 0 and r["dlq"] == 1 and not r["stuck"]:
            corr = "A"
        elif r["dlq"] > 1:
            corr = "B"
        elif r["lost"] > 0:
            corr = "C"
        else:
            corr = "D"
        settle("P3", a, corr,
               "Errors are sorted by type. Timeouts are retried with a short, growing wait "
               "and then succeed. The broken ping can never succeed, so it goes to the DLQ at "
               "once, with headers saying where it came from and why. The offset is committed "
               "only AFTER the DLQ write is confirmed, so nothing is lost and nothing gets "
               "stuck. The cost is order: that driver's later pings were processed before the "
               "bad one. Replaying from the DLQ must handle that.")
        ui_hint(r["topic"] + ".dlq")
        pause()

    # Phase 4
    if start <= 4:
        a = ask("P4", "SLOW CONSUMER, auto.offset.reset=earliest. Retention deletes data the "
                "consumer has not read yet. What happens?", {
                    "A": "The consumer crashes with an error",
                    "B": "It jumps to the oldest message still kept. Deleted ones are lost, no error",
                    "C": "Kafka keeps the data because the consumer has not read it",
                    "D": "It goes back to offset 0 and reads everything again"})
        r = run_part_b("earliest")
        RESULTS["P4"] = r
        show_b(r)
        if r["error"]:
            corr = "A"
        elif r["jump"] and r["deleted_unread"] > 0:
            corr = "B"
        else:
            corr = "C"
        settle("P4", a, corr,
               "Retention is about time or size only. Kafka does not check whether anyone has "
               "read the data. The consumer's next position no longer exists (offset out of "
               "range), so it follows auto.offset.reset=earliest, jumps to the new log start, "
               "and carries on. No exception, no crash. Lag even DROPS, so a dashboard looks "
               "better at the moment of loss.")
        pause()

    # Phase 5
    if start <= 5:
        a = ask("P5", "Same, but auto.offset.reset=latest. What happens?", {
            "A": "Same loss as earliest",
            "B": "Jumps to the newest message: loses the deleted data AND the kept-but-unread "
                 "backlog; lag falls to about 0",
            "C": "The consumer stops with an error",
            "D": "No loss"})
        r = run_part_b("latest")
        RESULTS["P5"] = r
        show_b(r)
        if r["error"]:
            corr = "C"
        elif r["skipped"] > r["deleted_unread"] + 50:
            corr = "B"
        elif r["skipped"] > 0:
            corr = "A"
        else:
            corr = "D"
        settle("P5", a, corr,
               "latest jumps to the end of the log, so it skips everything not yet read, "
               "including data Kafka still had. That is the most loss of the three, and lag "
               "falls to about 0, so this looks the healthiest on a dashboard. (Java's default "
               "is latest, see Lab 17.)")
        pause()

    # Phase 6
    if start <= 6:
        a = ask("P6", "Same, but auto.offset.reset=error (Python name for Java 'none'). "
                "What happens?", {
                    "A": "Skips silently like earliest",
                    "B": "Stops with an error. The deleted data is still gone from Kafka, but "
                         "you know at once",
                    "C": "Kafka restores the deleted data",
                    "D": "Waits quietly forever, no error"})
        r = run_part_b("error")
        RESULTS["P6"] = r
        show_b(r)
        if r["error"]:
            corr = "B"
        elif r["skipped"] > 0:
            corr = "A"
        else:
            corr = "D"
        settle("P6", a, corr,
               "'error'/'none' turns silent loss into a loud failure. It does NOT bring the "
               "data back, because Kafka already deleted it. Recovery must come from the "
               "source, a lakehouse copy, or a replay. The real fix is upstream: alert when "
               "lag in seconds nears retention (Lab 9), long before deletion.")

    # Summary
    right = sum(1 for s in SCORE if s[3])
    line("=")
    print("=== LAB 19 SUMMARY (paste this in chat) ===")
    p1, p2, p3 = RESULTS.get("P1"), RESULTS.get("P2"), RESULTS.get("P3")
    if p1:
        print(f"P1 retry forever : stuck {p1.get('stuck_s')}s (still stuck={p1['stuck']}), "
              f"processed after bad ping p0/p1/p2={p1['after_poison'][0]}/"
              f"{p1['after_poison'][1]}/{p1['after_poison'][2]}, end lag "
              f"{p1['lag'][0]}/{p1['lag'][1]}/{p1['lag'][2]}, retries {p1['retries']}")
    if p2:
        print(f"P2 skip          : lost {p2['lost']} (good {p2['lost_good']}), "
              f"end lag {p2['lag'][0]}/{p2['lag'][1]}/{p2['lag'][2]}")
    if p3:
        print(f"P3 DLQ+retries   : lost {p3['lost']}, DLQ {p3['dlq']}, retries {p3['retries']}, "
              f"blocked {p3.get('stuck_s')}s, same-driver later pings first "
              f"{p3['same_driver_after']}, end lag {p3['lag'][0]}/{p3['lag'][1]}/{p3['lag'][2]}")
    for name, key in (("P4 earliest", "P4"), ("P5 latest  ", "P5"), ("P6 error   ", "P6")):
        rr = RESULTS.get(key)
        if not rr:
            continue
        print(f"{name}      : written {rr['written']}, deleted unread {rr['deleted_unread']}, "
              f"never processed {rr['skipped']}, jump {rr['jump']}, "
              f"lag {rr.get('lag_before')}->{rr.get('lag_after')}, "
              f"error={'yes' if rr['error'] else 'no'}")
    print(f"Predictions: {right}/{len(SCORE)}  " +
          " ".join(f"{q}:{m}/{c}" for q, m, c, _ in SCORE))
    line("=")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nStopped.")
