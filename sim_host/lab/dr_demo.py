#!/usr/bin/env python3
"""
Lab 24: Disaster recovery with MirrorMaker 2  (LOCAL Docker Kafka only)

Primary = the 3-broker local cluster.  DR "region" = 1 broker (dr1, localhost:9392)
plus MirrorMaker 2 copying primary -> dr (active-passive). The script starts both.
(D) MM2's writes into DR are capped at 2 MB/s to stand in for a cross-region link.

Rides: 1 KB each, acks=all, idempotent. A reader on DR records when each ride arrives.
RPO now = time between the newest ride the primary confirmed and the newest ride on DR.

Phases
  1. Steady 1,000 rides/s: RPO on a normal day.
  2. Burst 5,000 rides/s for 10 s: how far does RPO stretch?
  3. Hard kill of ALL primary brokers under load: rides stuck, RTO (switch writes to DR).
  4. Consumer failover: billing group restarts on DR with MM2-translated offsets.
  5. Failback: primary returns; stuck rides; copy DR-only rides back; the loop trap.

Run:  ./local/lab.sh dr_demo.py            (needs ./local/up.sh; simulator NOT needed)
      ./local/lab.sh dr_demo.py --from 2   (rerun from phase 2)
      ./local/lab.sh dr_demo.py --from 3   (rerun phases 3-5; they are one chain)
Correct answers and WHY text are computed from the measured numbers.
"""
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "simulator"))
from kafka_common import MODE, kafka_conf  # noqa: E402

from confluent_kafka import (OFFSET_BEGINNING, Consumer, Producer,  # noqa: E402
                             TopicPartition)
from confluent_kafka.admin import AdminClient, NewTopic  # noqa: E402

RUN_ID = time.strftime("%H%M%S")
HERE = os.path.dirname(os.path.abspath(__file__))
DR_COMPOSE = os.path.join(HERE, "..", "..", "local", "dr", "docker-compose.yml")
BROKERS = ["kafka1", "kafka2", "kafka3"]
DR_BS = "localhost:9392"
PARTS = 3
MSG = 1024
PAD = b"x" * (MSG - 23)
STEADY = 1000              # rides/s
BURST = 5000               # rides/s
BURST_S = 10
MEASURE_S = 30
WAN_MB = 2                 # (D) MM2 -> DR cap, MB/s (stands in for a cross-region link)
DETECT_S = 5               # (D) policy: declare disaster after 5 s of primary unreachable
OUTAGE_WRITE_S = 20        # rides written to DR during the outage before failback
DR_ID_BASE = 50_000_000    # ids written on DR start here
STATE_FILE = os.path.join(tempfile.gettempdir(), "lab24_results.json")

RESULTS = {}
SCORE = []


# ---------------------------------------------------------------- helpers
def line(ch="-"):
    print(ch * 72, flush=True)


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


def pause():
    input("\nPress Enter for the next phase...")


def say(msg):
    print("   " + msg, flush=True)


def conf(d=None, dr=False):
    base = {"log_level": 0, "error_cb": lambda e: None}   # keep the screen clean
    if dr:
        base["bootstrap.servers"] = DR_BS
    base.update(d or {})
    return kafka_conf(**base)


def admin(dr=False):
    return AdminClient(conf(dr=dr))


def pct(values, p):
    if not values:
        return 0.0
    s = sorted(values)
    return s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))]


def docker(*args, show=True, timeout=180, env=None):
    if show:
        print(f"   >>> docker {' '.join(args)}", flush=True)
    return subprocess.run(["docker"] + list(args), capture_output=True, text=True,
                          timeout=timeout, env=env)


def save():
    with open(STATE_FILE, "w") as f:
        json.dump(RESULTS, f)


def create_topic(name, dr=False):
    a = admin(dr)
    cfg = {} if dr else {"min.insync.replicas": "2"}
    for f in a.create_topics([NewTopic(name, num_partitions=PARTS,
                                       replication_factor=1 if dr else 3,
                                       config=cfg)]).values():
        f.result(30)
    for _ in range(100):
        t = a.list_topics(timeout=5).topics.get(name)
        if t and not t.error and len(t.partitions) == PARTS and \
                all(p.leader >= 0 for p in t.partitions.values()):
            time.sleep(0.5)       # NOT_LEADER right after create
            return name
        time.sleep(0.2)
    raise RuntimeError(f"topic {name} not ready")


def wait_leaders(topic, dr=False, timeout=120):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            t = admin(dr).list_topics(timeout=3).topics.get(topic)
            if t and not t.error and t.partitions and \
                    all(p.leader >= 0 for p in t.partitions.values()):
                return True
        except Exception:
            pass
        time.sleep(1)
    return False


def primary_up(timeout=1.0):
    try:
        md = admin().list_topics(timeout=timeout)
        return len(md.brokers) == 3
    except Exception:
        return False


def ensure_primary():
    for b in BROKERS:
        docker("start", b, show=False, timeout=60)
    t0 = time.time()
    while time.time() - t0 < 180:
        if primary_up(3):
            return
        time.sleep(1)
    sys.exit("Primary not healthy (need 3 brokers). Run ./local/up.sh and try again.")


def ensure_dr():
    """Start dr1 + mm2 (idempotent), wait for dr1, apply the WAN cap."""
    net = docker("inspect", "kafka1", "-f",
                 "{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}",
                 show=False).stdout.strip() or "local_default"
    env = dict(os.environ, PRIMARY_NET=net)
    print("Starting the DR region (dr1 + MirrorMaker 2)...", flush=True)
    out = docker("compose", "-p", "rs-dr", "-f", DR_COMPOSE, "up", "-d", env=env)
    if out.returncode != 0:
        sys.exit("Could not start DR cluster:\n" + out.stderr[-600:])
    t0 = time.time()
    while time.time() - t0 < 180:
        try:
            if len(admin(dr=True).list_topics(timeout=3).brokers) == 1:
                break
        except Exception:
            pass
        time.sleep(1)
    else:
        sys.exit("DR broker dr1 did not come up in 3 min (docker logs dr1).")
    for _ in range(10):
        r = docker("exec", "dr1", "/opt/kafka/bin/kafka-configs.sh", "--bootstrap-server",
                   "dr1:19092", "--alter", "--add-config",
                   f"producer_byte_rate={WAN_MB * 1024 * 1024}",
                   "--entity-type", "clients", "--entity-default", show=False, timeout=90)
        if r.returncode == 0:
            break
        time.sleep(2)
    st = docker("inspect", "mm2", "-f", "{{.State.Running}}", show=False).stdout.strip()
    if st != "true":
        sys.exit("MirrorMaker 2 container is not running (docker logs mm2).")
    say(f"DR up: dr1 on {DR_BS}, MM2 running, MM2 -> DR capped at {WAN_MB} MB/s (D).")


def parse(v):
    return int(v[:10]), int(v[10:23])


# ---------------------------------------------------------------- workload
class Rides:
    """Paced producer. confirmed: id -> send ms; failed: ids with an error (outcome unknown)."""

    def __init__(self, topic, rate, dr=False, id_base=0):
        self.topic, self.rate, self.next = topic, rate, id_base
        self.p = Producer(conf({"acks": "all", "enable.idempotence": True, "linger.ms": 5,
                                "delivery.timeout.ms": 10000, "request.timeout.ms": 5000},
                               dr=dr))
        self.confirmed, self.failed = {}, set()
        self.newest = 0
        self.first_ok = None
        self.stop_ev = threading.Event()
        self.th = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self.th.start()
        return self

    def stop(self, flush_s=15):
        self.stop_ev.set()
        self.th.join(flush_s + 5)

    def _send(self):
        i, ts = self.next, int(time.time() * 1000)
        self.next += 1

        def cb(err, _m, i=i, ts=ts):
            if err is None:
                self.confirmed[i] = ts
                if ts > self.newest:
                    self.newest = ts
                if self.first_ok is None:
                    self.first_ok = time.time()
            else:
                self.failed.add(i)
        try:
            self.p.produce(self.topic, key=str(i % 500), value=f"{i:010d}{ts:013d}".encode() + PAD,
                           on_delivery=cb)
        except BufferError:
            self.p.poll(0.05)

    def _run(self):
        allowance, last = 0.0, time.time()
        while not self.stop_ev.is_set():
            now = time.time()
            allowance += self.rate * (now - last)
            last = now
            n = int(allowance)
            allowance -= n
            for _ in range(n):
                self._send()
            self.p.poll(0)
            time.sleep(0.005)
        self.p.flush(15)


class DrReader:
    """Reads the mirrored topic on DR. ids: id -> arrival time; newest: newest send ms seen."""

    def __init__(self, topic):
        self.topic = topic
        self.ids, self.newest = {}, 0
        self.ready = threading.Event()
        self.stop_ev = threading.Event()
        self.th = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self.th.start()
        return self

    def stop(self):
        self.stop_ev.set()
        self.th.join(10)

    def _run(self):
        c = Consumer(conf({"group.id": f"lab24r_{uuid.uuid4().hex[:6]}",
                           "enable.auto.commit": False}, dr=True))
        a = admin(dr=True)
        while not self.stop_ev.is_set():
            try:
                t = a.list_topics(timeout=3).topics.get(self.topic)
                if t and not t.error and t.partitions:
                    break
            except Exception:
                pass
            time.sleep(1)
        else:
            c.close()
            return
        c.assign([TopicPartition(self.topic, p, OFFSET_BEGINNING) for p in t.partitions])
        while not self.stop_ev.is_set():
            for m in c.consume(2000, 0.2):
                if m.error():
                    continue
                i, ts = parse(m.value())
                if i not in self.ids:
                    self.ids[i] = time.time()
                if ts > self.newest:
                    self.newest = ts
                self.ready.set()
        c.close()


class Billing:
    """Consumer group on the primary; auto-commit every 1 s; records processed ids."""

    def __init__(self, topic, group):
        self.c = Consumer(conf({"group.id": group, "enable.auto.commit": True,
                                "auto.commit.interval.ms": 1000,
                                "auto.offset.reset": "earliest"}))
        self.c.subscribe([topic])
        self.done = set()
        self.stop_ev = threading.Event()
        self.th = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self.th.start()
        return self

    def _run(self):
        while not self.stop_ev.is_set():
            for m in self.c.consume(1000, 0.2):
                if not m.error():
                    self.done.add(parse(m.value())[0])


def sample_rpo(prod, reader):
    """(rpo seconds, backlog rides) right now."""
    conf_n, dr_n = len(prod.confirmed), len(reader.ids)
    if dr_n >= conf_n:
        return 0.0, 0
    return max(0.0, (prod.newest - reader.newest) / 1000), conf_n - dr_n


def measure(prod, reader, seconds, samples):
    t_end = time.time() + seconds
    while time.time() < t_end:
        samples.append(sample_rpo(prod, reader))
        time.sleep(0.5)


def wait_mirror(reader, what):
    say(f"waiting for MM2 to start copying {what} to DR (new topic is found within ~5-30 s)...")
    if not reader.ready.wait(180):
        sys.exit("MM2 copied nothing in 3 min. Check: docker logs mm2 | tail -30")
    say("MM2 is copying.")


def wait_drained(prod, reader, timeout):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if set(prod.confirmed) <= reader.ids.keys():
            return time.time() - t0
        time.sleep(0.5)
    return None


def read_all(topic, dr=False):
    """Read a whole topic once. Returns id -> value bytes, plus duplicate count."""
    c = Consumer(conf({"group.id": f"lab24r_{uuid.uuid4().hex[:6]}",
                       "enable.auto.commit": False}, dr=dr))
    md = c.list_topics(topic, timeout=10).topics[topic]
    parts = list(md.partitions)
    highs = {}
    for p in parts:
        for _ in range(20):
            try:
                highs[p] = c.get_watermark_offsets(TopicPartition(topic, p), timeout=5)[1]
                break
            except Exception:
                time.sleep(0.5)
    c.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in parts])
    out, dups = {}, 0
    done = {p for p in parts if highs.get(p, 0) == 0}
    t0 = time.time()
    while len(done) < len(parts) and time.time() - t0 < 120:
        for m in c.consume(2000, 0.5):
            if m.error():
                continue
            i = parse(m.value())[0]
            if i in out:
                dups += 1
            out[i] = m.value()
            if m.offset() + 1 >= highs.get(m.partition(), 0):
                done.add(m.partition())
    c.close()
    return out, dups


# ---------------------------------------------------------------- phases
def phase1():
    line("=")
    print("PHASE 1: steady day. 1,000 rides/s on the primary, MM2 copies to DR.")
    print("RPO now = newest ride confirmed on primary minus newest ride on DR, in seconds.")
    mine = ask("P1", "On a normal day, what is the typical (p50) RPO?",
               {"A": "Under 1 second", "B": "1 to 5 seconds", "C": "Over 5 seconds"})
    topic = create_topic(f"lab24_p1_rides_{RUN_ID}")
    prod = Rides(topic, STEADY).start()
    reader = DrReader("primary." + topic).start()
    wait_mirror(reader, topic)
    time.sleep(5)
    say(f"measuring for {MEASURE_S} s...")
    s = []
    measure(prod, reader, MEASURE_S, s)
    prod.stop()
    drain = wait_drained(prod, reader, 60)
    missing = len(set(prod.confirmed) - reader.ids.keys())
    reader.stop()
    rpos = [x[0] for x in s]
    r = {"p50": round(pct(rpos, 50), 2), "p99": round(pct(rpos, 99), 2),
         "max": round(max(rpos), 2), "backlog_max": max(x[1] for x in s),
         "confirmed": len(prod.confirmed), "missing": missing,
         "drain_s": round(drain, 1) if drain is not None else None}
    RESULTS["p1"] = r
    save()
    print(f"\nRESULT: RPO p50 {r['p50']} s, p99 {r['p99']} s, max {r['max']} s; "
          f"most rides at risk at any moment {r['backlog_max']}; "
          f"after drain {missing} of {r['confirmed']} confirmed missing on DR.")
    correct = "A" if r["p50"] < 1 else ("B" if r["p50"] <= 5 else "C")
    settle("P1", mine, correct,
           f"MM2 is a consumer plus a producer. Each ride waits for the primary to confirm, "
           f"then for MM2 to read it and write it to DR. Typical gap {r['p50']} s, so if the "
           f"primary died now you would lose (or strand) about {r['p50']} s of rides, roughly "
           f"{int(r['p50'] * STEADY)} rides at 1,000/s. RPO is not zero with async copy, ever. "
           f"(D) Real cross-region adds network latency, so production RPO is higher.")
    print("(Optional) Kafka UI http://localhost:8080 shows only the primary; "
          "the DR copy is topic primary." + topic + " on localhost:9392.")
    pause()


def phase2():
    line("=")
    print(f"PHASE 2: burst. 1,000 rides/s, then {BURST:,}/s for {BURST_S} s, then 1,000/s again.")
    print(f"MM2 can push at most {WAN_MB} MB/s into DR (about {WAN_MB * 1000} rides/s) (D).")
    mine = ask("P2", "What happens to RPO during and after the burst?",
               {"A": "Stays about the same (under ~3 s)",
                "B": "Grows to many seconds, then drains back down",
                "C": "MM2 drops rides to keep up"})
    topic = create_topic(f"lab24_p2_rides_{RUN_ID}")
    prod = Rides(topic, STEADY).start()
    reader = DrReader("primary." + topic).start()
    wait_mirror(reader, topic)
    time.sleep(5)
    before = []
    measure(prod, reader, 10, before)
    say(f"BURST: {BURST:,} rides/s for {BURST_S} s...")
    prod.rate = BURST
    during = []
    measure(prod, reader, BURST_S, during)
    prod.rate = STEADY
    t_burst_end = time.time()
    say("back to 1,000/s; watching RPO drain...")
    after, drain_s = [], None
    while time.time() - t_burst_end < 120:
        after.append(sample_rpo(prod, reader))
        if drain_s is None and len(after) > 2 and after[-1][0] < 1:
            drain_s = round(time.time() - t_burst_end, 1)
            break
        time.sleep(0.5)
    prod.stop()
    wait_drained(prod, reader, 120)
    missing = len(set(prod.confirmed) - reader.ids.keys())
    reader.stop()
    peak = max(during + after, key=lambda x: x[0])
    r = {"before_max": round(max(x[0] for x in before), 2), "peak_rpo": round(peak[0], 1),
         "peak_backlog": max(x[1] for x in during + after), "drain_s": drain_s,
         "missing": missing, "confirmed": len(prod.confirmed)}
    RESULTS["p2"] = r
    save()
    print(f"\nRESULT: RPO before burst max {r['before_max']} s; peak {r['peak_rpo']} s with "
          f"{r['peak_backlog']:,} rides not yet on DR; back under 1 s "
          f"{drain_s if drain_s is not None else '>120'} s after the burst ended; "
          f"{missing} of {r['confirmed']:,} missing after drain.")
    correct = "C" if missing else ("B" if r["peak_rpo"] >= 3 else "A")
    settle("P2", mine, correct,
           f"MM2 never drops rides (missing after drain: {missing}); it falls behind. "
           f"Incoming {BURST * MSG // 1_000_000} MB/s vs a {WAN_MB} MB/s link builds a backlog, "
           f"so RPO peaked at {r['peak_rpo']} s. If the primary had died at that moment, "
           f"{r['peak_backlog']:,} confirmed rides would be stranded. Your RPO is set by your "
           f"WORST burst vs link size, not by the normal day ({r['before_max']} s). "
           f"So alert on MM2 lag in seconds and size the link for peak, not average.")
    pause()


def phase3():
    line("=")
    print("PHASE 3: region loss. 1,000 rides/s; billing consumer group reads on the primary.")
    print("Then: docker KILL all 3 primary brokers (no clean shutdown).")
    print(f"Runbook (D): declare disaster after {DETECT_S} s unreachable, switch writes to DR.")
    mine = ask("P3", "Of the rides the primary CONFIRMED (acks=all), how many are missing on DR?",
               {"A": "0: acks=all plus MM2 means every confirmed ride is safe on DR",
                "B": "Some: roughly the MM2 lag at the kill moment x 1,000/s",
                "C": "Everything from the last minute"})
    topic = create_topic(f"lab24_p3_rides_{RUN_ID}")
    create_topic(topic, dr=True)            # DR's own topic for writes after failover
    group = f"lab24_billing_{RUN_ID}"
    prod = Rides(topic, STEADY).start()
    reader = DrReader("primary." + topic).start()
    billing = Billing(topic, group).start()
    wait_mirror(reader, topic)
    say("running 25 s so MM2 also learns the billing group and syncs its offsets...")
    time.sleep(25)
    rpo_at_kill, backlog_at_kill = sample_rpo(prod, reader)
    docker("update", "--restart", "no", *BROKERS, show=False)   # restored in finally
    t_kill = time.time()
    docker("kill", *BROKERS)
    billing.stop_ev.set()                    # the primary region's apps are gone too
    # detect
    t_fail = None
    while True:
        if primary_up(1.0):
            t_fail = None
        else:
            t_fail = t_fail or time.time()
            if time.time() - t_fail >= DETECT_S:
                break
        if time.time() - t_kill > 90:
            sys.exit("Primary came back by itself after the kill; cannot run the DR phases.")
        time.sleep(0.3)
    t_declared = time.time()
    say(f"primary unreachable for {DETECT_S} s -> DISASTER DECLARED. Writes now go to DR.")
    prod.stop_ev.set()                       # old producer: in-flight rides time out
    dr_prod = Rides(topic, STEADY, dr=True, id_base=DR_ID_BASE).start()
    while dr_prod.first_ok is None and time.time() - t_declared < 60:
        time.sleep(0.05)
    rto = round((dr_prod.first_ok or time.time()) - t_kill, 1)
    say(f"first ride confirmed on DR {rto} s after the kill.")
    prod.th.join(30)
    time.sleep(max(0.0, 15 - (time.time() - t_kill)))
    confirmed = set(prod.confirmed)
    stuck = sorted(confirmed - reader.ids.keys())
    r = {"rpo_at_kill": round(rpo_at_kill, 2), "backlog_at_kill": backlog_at_kill,
         "confirmed": len(confirmed), "stuck": len(stuck), "unknown": len(prod.failed),
         "detect_s": round(t_declared - t_kill, 1), "rto_s": rto,
         "stuck_rpo_s": round((max(prod.confirmed[i] for i in stuck) -
                               min(prod.confirmed[i] for i in stuck)) / 1000, 2) if stuck else 0}
    RESULTS["p3"] = r
    save()
    print(f"\nRESULT: MM2 lag at kill {r['rpo_at_kill']} s ({backlog_at_kill} rides). "
          f"Primary confirmed {r['confirmed']:,}; {r['stuck']} of them NOT on DR (stranded, "
          f"spanning {r['stuck_rpo_s']} s); {r['unknown']} more had unknown outcome (timed out). "
          f"Detect {r['detect_s']} s; first write on DR at {rto} s = write RTO.")
    correct = "A" if not stuck else "B"
    settle("P3", mine, correct,
           f"acks=all protects a ride INSIDE the primary region (3 copies there), not across "
           f"regions. MM2 copies after the confirm, so the {r['stuck']} rides confirmed in the "
           f"last ~{r['rpo_at_kill']} s were only on the dead primary. That is your real RPO. "
           f"They are stranded, not destroyed: the disks still exist (Phase 5). "
           f"RTO here was {rto} s, mostly the {DETECT_S} s detection rule. (D) In production "
           f"the human decision to fail over usually takes minutes, and DNS/client config "
           f"changes add more; a laptop understates RTO.")
    RESULTS["_chain"] = {"topic": topic, "group": group, "t_kill": t_kill, "stuck": stuck}
    return prod, dr_prod, reader, billing


def phase4(chain):
    prod, dr_prod, reader, billing = chain
    topic, group = RESULTS["_chain"]["topic"], RESULTS["_chain"]["group"]
    line("=")
    print(f"PHASE 4: billing consumer group '{group}' restarts on DR.")
    print("It reads primary." + topic + " starting from the offsets MM2 translated and synced.")
    mine = ask("P4", "Compared with what billing already processed on the primary, it will:",
               {"A": "Re-read some rides (duplicates), skip none",
                "B": "Skip some rides",
                "C": "Pick up exactly where it stopped: no duplicates, no skips"})
    mtopic = "primary." + topic
    t0 = time.time()
    c = Consumer(conf({"group.id": group, "enable.auto.commit": False}, dr=True))
    parts = list(c.list_topics(mtopic, timeout=10).topics[mtopic].partitions)
    committed = c.committed([TopicPartition(mtopic, p) for p in parts], timeout=10)
    translated = sum(1 for tp in committed if tp.offset >= 0)
    start = [TopicPartition(mtopic, tp.partition, tp.offset if tp.offset >= 0 else OFFSET_BEGINNING)
             for tp in committed]
    highs = {p: c.get_watermark_offsets(TopicPartition(mtopic, p), timeout=10)[1] for p in parts}
    c.assign(start)
    seen, first_read = set(), None
    done = {tp.partition for tp in start
            if highs[tp.partition] == 0 or (tp.offset >= 0 and tp.offset >= highs[tp.partition])}
    while len(done) < len(parts) and time.time() - t0 < 120:
        for m in c.consume(2000, 0.5):
            if m.error():
                continue
            first_read = first_read or time.time()
            seen.add(parse(m.value())[0])
            if m.offset() + 1 >= highs[m.partition()]:
                done.add(m.partition())
    c.close()
    on_dr = set(reader.ids)
    dups = len(seen & billing.done)
    skipped = len(on_dr - billing.done - seen)
    r = {"translated_parts": translated, "parts": len(parts), "dups": dups, "skipped": skipped,
         "billing_done_primary": len(billing.done), "read_on_dr": len(seen),
         "consumer_rto_s": round((first_read or time.time()) - RESULTS["_chain"]["t_kill"], 1)}
    RESULTS["p4"] = r
    save()
    print(f"\nRESULT: translated offsets found for {translated} of {len(parts)} partitions. "
          f"Billing had processed {len(billing.done):,} on the primary; on DR it read "
          f"{len(seen):,}: {dups} duplicates, {skipped} skipped.")
    correct = "B" if skipped else ("A" if dups else "C")
    if translated == 0:
        extra = ("No translated offsets reached DR, so it fell back to the earliest offset: "
                 "every mirrored ride was re-read. ")
    else:
        extra = ""
    settle("P4", mine, correct,
           extra + f"Offsets differ between clusters, so MM2 keeps a map (offset-syncs) and "
           f"writes checkpoints. The map is deliberately behind (only every ~100 messages, "
           f"plus the 1 s commit and 1 s sync gaps), so it errs toward re-reading: "
           f"{dups} duplicates, {skipped} skipped. Rule: every consumer that can fail over "
           f"must be idempotent (dedupe by ride id), e.g. billing must not charge twice.")
    pause()


def phase5(chain):
    prod, dr_prod, reader, billing = chain
    ch = RESULTS["_chain"]
    topic, stuck, t_kill = ch["topic"], set(ch["stuck"]), ch["t_kill"]
    line("=")
    print("PHASE 5: failback. DR has taken rides for a while; now the primary comes back.")
    left = OUTAGE_WRITE_S - (time.time() - t_kill)
    if left > 0:
        say(f"letting DR take writes for {left:.0f} s more...")
        time.sleep(left)
    a_mine = None
    if stuck:
        a_mine = ask("P5a", f"The {len(stuck)} stranded rides (confirmed on primary, never "
                            f"copied). When the primary restarts, they:",
                     {"A": "Are gone for good",
                      "B": "Are still on the primary's disk; MM2 resumes and copies them to DR, late",
                      "C": "Stay on the primary only; MM2 skips them because DR has moved on"})
    t_freeze = time.time()
    dr_prod.stop()
    say(f"write freeze: DR producer stopped ({len(dr_prod.confirmed):,} rides written on DR "
        f"during the outage).")
    for b in BROKERS:
        docker("start", b)
    t0 = time.time()
    while not primary_up(3) and time.time() - t0 < 180:
        time.sleep(1)
    wait_leaders(topic)
    try:
        billing.c.close()
    except Exception:
        pass
    primary_ids, _ = read_all(topic)
    on_primary = len(stuck & primary_ids.keys())
    say(f"primary back after {time.time() - t0:.0f} s; {on_primary} of {len(stuck)} stranded "
        f"rides are on its disk.")
    mm2_restart = False
    copied_s = None
    if stuck:
        say("waiting for MM2 to copy the stranded rides to DR (up to 90 s)...")
        t1 = time.time()
        while time.time() - t1 < 90 and not stuck <= reader.ids.keys():
            time.sleep(1)
        if not stuck <= reader.ids.keys():
            mm2_restart = True
            say("MM2 did not resume by itself: restarting it (a real runbook step).")
            docker("restart", "mm2")
            t1 = time.time()
            while time.time() - t1 < 120 and not stuck <= reader.ids.keys():
                time.sleep(1)
        got = [reader.ids[i] for i in stuck if i in reader.ids]
        copied_s = round(max(got) - t_kill, 1) if got else None
    recovered = len(stuck & reader.ids.keys())
    p5a_correct = None
    if stuck:
        print(f"\nRESULT: {on_primary}/{len(stuck)} stranded rides survived on the primary; "
              f"{recovered}/{len(stuck)} reached DR, the last one {copied_s} s after the kill"
              f"{' (needed an MM2 restart)' if mm2_restart else ''}.")
        p5a_correct = "A" if on_primary == 0 else ("B" if recovered == len(stuck) else "C")
        settle("P5a", a_mine, p5a_correct,
               f"A killed region is OFFLINE, not destroyed: the disks kept the {on_primary} rides. "
               f"MM2 stored its read position on DR, so it carried on from there and copied "
               f"them {copied_s} s after the kill. They arrive LATE and out of order: DR "
               f"consumers already moved on, so late rides need handling (e.g. billing re-run). "
               f"If the region were destroyed, they would be lost: that is the real RPO.")
    else:
        print("\nRESULT: no stranded rides this run (MM2 had caught up at the kill), so P5a "
              "is skipped.")
    # copy DR-only rides back to the primary
    b_mine = ask("P5b", "We copy the DR-only rides back into the primary topic. MM2 (primary -> DR) "
                        "is still running. What happens on DR?",
                 {"A": "Nothing: the rides already exist on DR",
                  "B": "MM2 copies them to DR again, so DR readers see them twice",
                  "C": "MM2 sees they came from DR and skips them"})
    dr_only, _ = read_all(topic, dr=True)
    p = Producer(conf({"acks": "all", "enable.idempotence": True, "linger.ms": 20}))
    for i, v in dr_only.items():
        while True:
            try:
                p.produce(topic, key=str(i % 500), value=v)
                break
            except BufferError:
                p.poll(0.1)
    p.flush(60)
    primary_ids, _ = read_all(topic)
    need = set(prod.confirmed) | set(dr_only)
    primary_missing = len(need - primary_ids.keys())
    freeze_s = round(time.time() - t_freeze, 1)
    say(f"copied {len(dr_only):,} DR-only rides back; primary now missing {primary_missing}; "
        f"write freeze so far {freeze_s} s. Watching DR for 45 s...")
    t1 = time.time()
    loop = 0
    while time.time() - t1 < 45:
        loop = len(dr_only.keys() & reader.ids.keys())
        if loop >= len(dr_only):
            break
        time.sleep(1)
    reader.stop()
    r = {"stuck": len(stuck), "stuck_on_primary": on_primary, "stuck_on_dr": recovered,
         "stuck_copied_s": copied_s, "mm2_restart": mm2_restart, "dr_only": len(dr_only),
         "primary_missing": primary_missing, "loop_dups": loop, "freeze_s": freeze_s}
    RESULTS["p5"] = r
    save()
    print(f"\nRESULT: {len(dr_only):,} DR-only rides copied back; primary missing after copy "
          f"{primary_missing}; {loop:,} of them came BACK to DR via MM2 as primary.{topic} "
          f"(duplicates for DR readers). Write freeze {freeze_s} s.")
    settle("P5b", b_mine, "B" if loop else "A",
           f"MM2 avoids loops only by topic NAME: it will not copy 'primary.*' back to the "
           f"primary. But we wrote into the primary's own topic, so to MM2 these are new primary "
           f"rides and it copied {loop:,} of them to DR again. Safe failback = freeze writes, "
           f"stop or filter primary->DR copy, copy DR back, verify counts, switch, restart MM2. "
           f"Dedupe by ride id is the safety net. Freeze here: {freeze_s} s (D, laptop).")


def final_summary():
    line("=")
    print("SUMMARY - paste this block in chat")
    line("=")
    p1, p2, p3, p4, p5 = (RESULTS.get(k) for k in ("p1", "p2", "p3", "p4", "p5"))
    if p1:
        print(f"P1 steady 1k/s: RPO p50 {p1['p50']} s, p99 {p1['p99']} s, max {p1['max']} s, "
              f"missing after drain {p1['missing']}")
    if p2:
        print(f"P2 burst {BURST}/s x {BURST_S}s, link {WAN_MB} MB/s: RPO before {p2['before_max']} s, "
              f"peak {p2['peak_rpo']} s, {p2['peak_backlog']} rides at risk, drain "
              f"{p2['drain_s']} s, missing {p2['missing']}")
    if p3:
        print(f"P3 kill primary: lag at kill {p3['rpo_at_kill']} s, confirmed {p3['confirmed']}, "
              f"stranded {p3['stuck']}, unknown {p3['unknown']}, detect {p3['detect_s']} s, "
              f"write RTO {p3['rto_s']} s")
    if p4:
        print(f"P4 consumer failover: translated {p4['translated_parts']}/{p4['parts']} partitions, "
              f"dups {p4['dups']}, skipped {p4['skipped']}, consumer RTO {p4['consumer_rto_s']} s")
    if p5:
        print(f"P5 failback: stranded {p5['stuck']}, on primary disk {p5['stuck_on_primary']}, "
              f"reached DR {p5['stuck_on_dr']} at {p5['stuck_copied_s']} s"
              f"{' (MM2 restart)' if p5['mm2_restart'] else ''}; DR-only {p5['dr_only']}, "
              f"primary missing after copy {p5['primary_missing']}, loop dups {p5['loop_dups']}, "
              f"freeze {p5['freeze_s']} s")
    print("Predictions:", " ".join(f"{q}:{m}/{c}{'+' if ok else '-'}" for q, m, c, ok in SCORE),
          f"=> {sum(1 for s in SCORE if s[3])}/{len(SCORE)}")
    line("=")
    print("Now answer the 4 questions in chat, one at a time:")
    print(" SDE2:       How does MM2 map consumer offsets to DR, and why duplicates, not skips?")
    print(" Principal:  Design DR for rides with RPO <= 5 s and RTO <= 15 min. Active-passive or")
    print("             active-active, and what must producers and consumers do?")
    print(" Chief Arch: The primary region is lost. Prevent, detect (metrics), contain,")
    print("             trade-offs, then a pick.")
    print(" Sr Director: Narrate the regional outage to the CTO in 5 parts, with your numbers.")


def stop_dr_prompt():
    a = input("\nStop the DR cluster now to free ~1 GB of memory? [Y/n]: ").strip().lower()
    if a in ("", "y", "yes"):
        net = docker("inspect", "kafka1", "-f",
                     "{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}",
                     show=False).stdout.strip() or "local_default"
        docker("compose", "-p", "rs-dr", "-f", DR_COMPOSE, "down", "-v",
               env=dict(os.environ, PRIMARY_NET=net))
        print("DR cluster stopped.")
    else:
        print("DR left running. Stop it later with ./local/dr/down.sh (before ./local/down.sh).")


def main():
    if MODE != "local":
        sys.exit("Lab 24 kills Docker brokers: run it only with ./local/lab.sh")
    start = 1
    if "--from" in sys.argv:
        start = int(sys.argv[sys.argv.index("--from") + 1])
        if start not in (1, 2, 3):
            sys.exit("--from must be 1, 2 or 3 (phases 3-5 run as one chain)")
        if start > 1 and os.path.exists(STATE_FILE):
            RESULTS.update(json.load(open(STATE_FILE)))
            for k in ("p2", "p3", "p4", "p5") if start == 2 else ("p3", "p4", "p5"):
                RESULTS.pop(k, None)
    print("Lab 24: Disaster recovery. Checking the primary cluster...", flush=True)
    ensure_primary()
    ensure_dr()
    try:
        if start <= 1:
            phase1()
        if start <= 2:
            phase2()
        chain = phase3()
        phase4(chain)
        phase5(chain)
    finally:
        for b in BROKERS:          # never leave the primary down; restore restart policy
            subprocess.run(["docker", "update", "--restart", "unless-stopped", b],
                           capture_output=True, timeout=60)
            subprocess.run(["docker", "start", b], capture_output=True, timeout=60)
    RESULTS.pop("_chain", None)
    save()
    final_summary()
    stop_dr_prompt()


if __name__ == "__main__":
    main()
