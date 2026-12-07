#!/usr/bin/env python3
"""
Lab 23: Running it in production  (LOCAL Docker Kafka only)

Each phase makes fresh topics and runs two workloads:
  rides  : 1,000 msg/s x 1 KB, acks=all, idempotent (counts confirmed / failed / lost)
  canary : 1 small message every 50 ms, read back; latency = write -> read (what users feel)
A monitor reads metadata every second: URP (under-replicated), under-min-ISR, offline.

Phases
  1. Observability: stop 1 broker for 25 s. What goes red? How long is catch-up?
  2. Safe rolling restart: restart each broker, wait for ISR = 3 before the next.
  3. Rushed rolling restart: next broker 2 s after the previous container starts.
  4. SLO + error budget: SLO 99.9% of canary messages read within 500 ms.

Run:  ./local/lab.sh ops_demo.py            (needs ./local/up.sh; simulator NOT needed)
      ./local/lab.sh ops_demo.py --from 3   (rerun from phase 3; phase 4 reuses saved results)
Correct answers and WHY text are computed from the measured numbers.
"""
import json
import os
import subprocess
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "simulator"))
from kafka_common import MODE, kafka_conf  # noqa: E402

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition  # noqa: E402
from confluent_kafka.admin import AdminClient, NewTopic  # noqa: E402

RUN_ID = time.strftime("%H%M%S")
BROKERS = ["kafka1", "kafka2", "kafka3"]
RESTART_ORDER = ["kafka3", "kafka2", "kafka1"]
INTERNAL_BS = "kafka1:19092"
PARTS = 3
CANARY_RATE = 20          # canary msg/s (one every 50 ms)
LOAD_RATE = 1000          # rides msg/s
LOAD_MSG = 1024           # 1 KB
SLO_MS = 500              # (D) canary target: read within 500 ms
SLO = 0.999               # (D) 99.9% good, over 30 days
BUDGET_S = 30 * 24 * 3600 * (1 - SLO)   # 2,592 s = 43.2 min per month
PAGE_BURN = 14.4          # Google SRE example: 14.4x over 1 h = 2% of a 30-day budget
DOWN_S = 25
RUSH_GAP = 2
STATE_FILE = os.path.join(tempfile.gettempdir(), "lab23_results.json")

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


def ui_hint(text):
    print(f"(Optional) Kafka UI: http://localhost:8080 -> {text}")


def pause():
    input("\nPress Enter for the next phase...")


def conf(**kw):
    base = {"log_level": 0, "error_cb": lambda e: None}   # keep the screen clean
    base.update(kw)
    return kafka_conf(**base)


def admin():
    return AdminClient(conf())


def pct(values, p):
    if not values:
        return 0.0
    s = sorted(values)
    return s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))]


def docker(*args):
    print(f"   >>> docker {' '.join(args)}", flush=True)
    subprocess.run(["docker"] + list(args), capture_output=True, timeout=120)


def kafka_tool(args):
    cmd = ["docker", "exec", "-i", "kafka1", "/opt/kafka/bin/" + args[0],
           "--bootstrap-server", INTERNAL_BS] + args[1:]
    out = subprocess.run(cmd, text=True, capture_output=True, timeout=90)
    if out.returncode != 0:
        raise RuntimeError(out.stderr.strip()[:200])
    return out.stdout


def create_topic(name):
    a = admin()
    for f in a.create_topics([NewTopic(name, num_partitions=PARTS, replication_factor=3,
                                       config={"min.insync.replicas": "2"})]).values():
        f.result(30)
    for _ in range(100):
        t = a.list_topics(timeout=5).topics.get(name)
        if t and not t.error and len(t.partitions) == PARTS and \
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
        pass


def health(a, topics):
    """URP / under-min-ISR / offline partitions for our topics, from metadata. None = no answer."""
    try:
        md = a.list_topics(timeout=3)
    except Exception:
        return None
    h = {"urp": 0, "umin": 0, "off": 0, "brokers": len(md.brokers)}
    for t in topics:
        tm = md.topics.get(t)
        if tm is None or tm.error:
            return None
        for p in tm.partitions.values():
            if p.leader < 0:
                h["off"] += 1
            if len(p.isrs) < len(p.replicas):
                h["urp"] += 1
            if len(p.isrs) < 2:
                h["umin"] += 1
    return h


def wait_healthy(a, topics, timeout):
    t0 = time.time()
    while time.time() - t0 < timeout:
        h = health(a, topics)
        if h and h["brokers"] == 3 and h["urp"] == 0 and h["off"] == 0:
            return time.time() - t0
        time.sleep(0.5)
    return None


def ensure_cluster():
    for b in BROKERS:
        subprocess.run(["docker", "start", b], capture_output=True, timeout=60)
    a = admin()
    t0 = time.time()
    while time.time() - t0 < 180:
        try:
            if len(a.list_topics(timeout=3).brokers) == 3:
                return
        except Exception:
            pass
        time.sleep(1)
    sys.exit("Cluster not healthy (need 3 brokers). Run ./local/up.sh and try again.")


def save():
    with open(STATE_FILE, "w") as f:
        json.dump(RESULTS, f)


# ---------------------------------------------------------------- workload
class Workload:
    def __init__(self, tag):
        self.canary = create_topic(f"lab23_{tag}_canary_{RUN_ID}")
        self.rides = create_topic(f"lab23_{tag}_rides_{RUN_ID}")
        self.topics = [self.canary, self.rides]
        self.stop_ev = threading.Event()
        self.cons_stop = threading.Event()
        self.sent, self.cfail, self.read = {}, set(), {}
        self.lok, self.lfail, self.lsent, self.lerrs = set(), 0, 0, {}
        self.hmax = {"urp": 0, "umin": 0, "off": 0}
        self.h_unavail = 0
        self.t0 = time.time()

    def start(self):
        self.t0 = time.time()
        self.threads = [threading.Thread(target=f, daemon=True)
                        for f in (self._canary_prod, self._load, self._monitor)]
        self.cons = threading.Thread(target=self._canary_cons, daemon=True)
        self.cons.start()
        time.sleep(1)
        for t in self.threads:
            t.start()

    def stop(self):
        self.stop_ev.set()
        for t in self.threads:
            t.join(60)
        time.sleep(5)             # let the canary reader drain
        self.cons_stop.set()
        self.cons.join(15)

    def _canary_prod(self):
        p = Producer(conf(**{"acks": "all", "enable.idempotence": True, "linger.ms": 0,
                             "message.timeout.ms": 10000, "client.id": "lab23-canary"}))
        i, t0 = 0, time.time()
        while not self.stop_ev.is_set():
            due = int((time.time() - t0) * CANARY_RATE)
            while i < due:
                ts = time.time()
                self.sent[i] = ts

                def cb(err, _msg, i=i):
                    if err is not None:
                        self.cfail.add(i)
                try:
                    p.produce(self.canary, json.dumps({"i": i, "ts": ts}).encode(),
                              partition=i % PARTS, on_delivery=cb)
                except BufferError:
                    self.cfail.add(i)
                i += 1
            p.poll(0.02)
        p.flush(15)

    def _canary_cons(self):
        c = Consumer(conf(**{"group.id": f"lab23-{self.canary}", "enable.auto.commit": False,
                             "fetch.wait.max.ms": 50}))
        c.assign([TopicPartition(self.canary, p, 0) for p in range(PARTS)])
        while not self.cons_stop.is_set():
            m = c.poll(0.1)
            if m is None or m.error():
                continue
            d = json.loads(m.value())
            self.read[d["i"]] = (time.time() - d["ts"]) * 1000
        c.close()

    def _load(self):
        p = Producer(conf(**{"acks": "all", "enable.idempotence": True, "linger.ms": 5,
                             "message.timeout.ms": 30000, "client.id": "lab23-rides"}))
        pad = b"x" * LOAD_MSG

        def cb(err, msg):
            if err is None:
                self.lok.add(int(msg.key()))
            else:
                self.lfail += 1
                self.lerrs[err.name()] = self.lerrs.get(err.name(), 0) + 1
        i, t0 = 0, time.time()
        while not self.stop_ev.is_set():
            due = int((time.time() - t0) * LOAD_RATE)
            while i < due:
                try:
                    p.produce(self.rides, pad, key=str(i).encode(), on_delivery=cb)
                    i += 1
                except BufferError:
                    break
            p.poll(0.01)
        self.lsent = i
        p.flush(40)

    def _monitor(self):
        a = admin()
        nxt = time.time() + 5
        while not self.stop_ev.is_set():
            h = health(a, self.topics)
            if h is None:
                self.h_unavail += 1
            else:
                for k in self.hmax:
                    self.hmax[k] = max(self.hmax[k], h[k])
            now = time.time()
            if now >= nxt:
                late = sum(1 for v in list(self.read.values()) if v > SLO_MS)
                hs = (f"URP {h['urp']}  underMinISR {h['umin']}  offline {h['off']}"
                      if h else "metadata: NO ANSWER")
                print(f"   [t+{now - self.t0:4.0f}s] {hs} | rides ok {len(self.lok):>6,} "
                      f"failed {self.lfail:>5,} | canary failed {len(self.cfail)} slow {late}",
                      flush=True)
                nxt += 5
            time.sleep(1)

    def canary_stats(self, t_from=0.0, t_to=1e18):
        bad, lats, n = 0, [], 0
        for i, ts in list(self.sent.items()):
            if not (t_from <= ts < t_to):
                continue
            n += 1
            if i in self.cfail or i not in self.read:
                bad += 1
                continue
            lats.append(self.read[i])
            if self.read[i] > SLO_MS:
                bad += 1
        return {"n": n, "bad": bad, "p99": round(pct(lats, 99), 1),
                "max": round(max(lats or [0]), 1)}

    def lost_confirmed(self):
        c = Consumer(conf(**{"group.id": f"lab23-rb-{self.rides}", "enable.partition.eof": True}))
        c.assign([TopicPartition(self.rides, p, 0) for p in range(PARTS)])
        seen, eof, deadline = set(), set(), time.time() + 120
        while len(eof) < PARTS and time.time() < deadline:
            for m in c.consume(1000, 1.0):
                if m.error():
                    if m.error().code() == KafkaError._PARTITION_EOF:
                        eof.add(m.partition())
                    continue
                seen.add(int(m.key()))
        c.close()
        return len(self.lok - seen)

    def summary(self, cs):
        return {"canary_n": cs["n"], "canary_bad": cs["bad"], "canary_p99": cs["p99"],
                "canary_max": cs["max"], "rides_ok": len(self.lok), "rides_failed": self.lfail,
                "rides_errors": self.lerrs, "urp_max": self.hmax["urp"],
                "umin_max": self.hmax["umin"], "offline_max": self.hmax["off"],
                "metadata_no_answer_s": self.h_unavail}


# ---------------------------------------------------------------- phases
def phase1():
    line("#")
    print("PHASE 1  Observability: one broker stopped for 25 s (like a patch)")
    mine = ask("P1", "kafka2 is stopped cleanly for 25 s while rides and the canary run. "
               "What goes red?", {
                   "A": "URP goes up; under-min-ISR stays 0; rides writes OK; canary almost all good",
                   "B": "URP goes up AND the canary is bad for most of the 25 s",
                   "C": "Under-min-ISR goes up and rides writes fail",
                   "D": "Nothing changes: Kafka hides a stopped broker completely"})
    a = admin()
    w = Workload("p1")
    w.start()
    time.sleep(10)
    t_stop = time.time()
    docker("stop", "-t", "30", "kafka2")
    time.sleep(DOWN_S)
    t_start = time.time()
    docker("start", "kafka2")
    catch = wait_healthy(a, w.topics, 180)
    time.sleep(5)
    w.stop()
    lost = w.lost_confirmed()
    down = w.canary_stats(t_stop, t_start)
    r = w.summary(w.canary_stats())
    r.update({"down_n": down["n"], "down_bad": down["bad"], "down_p99": down["p99"],
              "down_max": down["max"], "catchup_s": round(catch, 1) if catch else None,
              "lost": lost})
    RESULTS["p1"] = r
    save()
    delete_topics(w.topics)

    bad_pct = 100 * down["bad"] / max(1, down["n"])
    if r["urp_max"] == 0:
        correct = "D"
    elif r["umin_max"] > 0 or r["rides_failed"] > 0:
        correct = "C"
    elif bad_pct > 50:
        correct = "B"
    else:
        correct = "A"
    why = (f"While kafka2 was down: URP max {r['urp_max']} of 6 partitions, under-min-ISR max "
           f"{r['umin_max']}, rides failed {r['rides_failed']}, lost {lost}. Canary: "
           f"{down['bad']} of {down['n']} bad ({bad_pct:.1f}%), p99 {down['p99']} ms, worst "
           f"{down['max']} ms. 2 copies are still >= min.insync 2, so acks=all writes keep "
           f"working; the only user pain is the short pause while leaders move. After the "
           f"restart, ISR 3 came back in {r['catchup_s']} s (start-up + catch-up). LESSON: URP "
           f"alone = ticket. Page on what users feel (canary / SLO), or on under-min-ISR/offline.")
    settle("P1", mine, correct, why)
    ui_hint("Brokers (kafka2 shown offline while stopped); Topics -> lab23_p1_* -> Partitions")
    pause()


def restart_phase(tag, rushed):
    a = admin()
    w = Workload(tag)
    w.start()
    time.sleep(5)
    t0 = time.time()
    per = {}
    for b in RESTART_ORDER:
        tb = time.time()
        docker("restart", "-t", "30", b)
        if rushed:
            time.sleep(RUSH_GAP)
        else:
            s = wait_healthy(a, w.topics, 180)
            per[b] = round(time.time() - tb, 1)
            print(f"   {b}: back in ISR after {per[b]} s (restart + catch-up)" if s is not None
                  else f"   {b}: NOT healthy after 180 s", flush=True)
    s = wait_healthy(a, w.topics, 300)
    total = round(time.time() - t0, 1)
    print(f"   all brokers healthy (ISR 3 everywhere) {total} s after the first restart", flush=True)
    time.sleep(5)
    w.stop()
    lost = w.lost_confirmed()
    r = w.summary(w.canary_stats())
    r.update({"total_s": total, "per_broker_s": per, "lost": lost, "healthy": s is not None})
    delete_topics(w.topics)
    return r


def phase2():
    line("#")
    print("PHASE 2  Safe rolling restart: one broker at a time, wait for ISR 3 between")
    try:
        out = kafka_tool(["kafka-features.sh", "describe"])
        mv = [ln.strip() for ln in out.splitlines() if "metadata.version" in ln]
        print("   Upgrade Step B (feature level), read-only:", mv[0] if mv else out.strip()[:160])
        print("   Raising it is ONE kafka-features.sh upgrade command, run days after the binaries,")
        print("   and may not be reversible. We do NOT change it here.")
    except Exception as e:
        print("   (could not read feature levels:", e, ")")
    mine = ask("P2", "Restart kafka3, kafka2, kafka1, waiting for ISR 3 between each. "
               "What happens to rides writes?", {
                   "A": "a few short pauses (some slow canary messages), 0 failed writes, 0 lost",
                   "B": "some writes fail during each restart",
                   "C": "some confirmed messages are lost",
                   "D": "no visible effect at all, not even one slow canary message"})
    r = restart_phase("p2", rushed=False)
    RESULTS["p2"] = r
    save()
    if r["lost"] > 0:
        correct = "C"
    elif r["rides_failed"] > 0 or r["umin_max"] > 0:
        correct = "B"
    elif r["canary_bad"] > 0:
        correct = "A"
    else:
        correct = "D"
    why = (f"Per broker (restart + catch-up): {r['per_broker_s']}; total {r['total_s']} s. URP max "
           f"{r['urp_max']}, under-min-ISR max {r['umin_max']}, rides failed {r['rides_failed']}, "
           f"lost {r['lost']}. Canary bad {r['canary_bad']} of {r['canary_n']}, worst "
           f"{r['canary_max']} ms. Only one broker is ever out of ISR, so every partition keeps "
           f">= 2 copies (= min.insync): acks=all keeps working. The go signal for the next broker "
           f"is URP = 0, not 'the container is up'.")
    settle("P2", mine, correct, why)
    ui_hint("Brokers page during the restart; Topics -> lab23_p2_* -> Partitions (ISR column)")
    pause()


def phase3():
    line("#")
    print(f"PHASE 3  Rushed rolling restart: next broker {RUSH_GAP} s after the previous "
          f"container starts (no ISR check)")
    mine = ask("P3", "Compared with the safe restart, what happens?", {
        "A": "same as safe, just faster",
        "B": "partitions drop below min.insync: writes fail or stall for a while, 0 confirmed lost",
        "C": "confirmed messages are lost",
        "D": "writes are fine; only reads stop"})
    r = restart_phase("p3", rushed=True)
    RESULTS["p3"] = r
    save()
    safe = RESULTS.get("p2", {})
    s_fail, s_bad = safe.get("rides_failed", 0), safe.get("canary_bad", 0)
    if r["lost"] > 0:
        correct = "C"
    elif r["umin_max"] > 0 or r["rides_failed"] > s_fail or r["canary_bad"] > max(5, 2 * s_bad):
        correct = "B"
    else:
        correct = "A"
    faster = ("rushed was NOT faster end to end" if safe.get("total_s") and
              r["total_s"] >= safe["total_s"] else "rushed finished sooner")
    why = (f"Rushed: under-min-ISR max {r['umin_max']}, offline max {r['offline_max']}, metadata "
           f"gave no answer for {r['metadata_no_answer_s']} s, rides failed {r['rides_failed']} "
           f"{r['rides_errors'] or ''}, lost {r['lost']}. Canary bad {r['canary_bad']} of "
           f"{r['canary_n']} (safe: {s_bad}), worst {r['canary_max']} ms. Healthy after "
           f"{r['total_s']} s vs safe {safe.get('total_s', '?')} s: {faster}. ")
    if correct == "B":
        why += ("'docker restart' returns when the container starts, but Kafka still needs seconds "
                "to start and catch up. The next broker went down while the first was still out "
                "of ISR, so partitions had 1 copy < min.insync 2: the broker REFUSES acks=all "
                "writes rather than risk loss (delay/fail, not loss). Each broker is also a KRaft "
                "controller, so 2 of 3 controllers out can also stall leader changes (D).")
    elif correct == "A":
        why += ("This time each broker was back in ISR within the gap, so no harm. That is luck, "
                "not design: on a busy cluster catch-up takes much longer.")
    else:
        why += "Confirmed loss should not happen with RF 3, min.insync 2, unclean off: investigate."
    settle("P3", mine, correct, why)
    ui_hint("Brokers page; rerun with --from 3 and watch Topics -> lab23_p3_* -> Partitions")
    pause()


def phase4():
    line("#")
    print(f"PHASE 4  SLO and error budget: {SLO * 100:.1f}% of canary messages read within "
          f"{SLO_MS} ms, over 30 days")
    print(f"   Monthly budget = 0.1% of 30 days = {BUDGET_S:.0f} s = {BUDGET_S / 60:.1f} min. "
          f"1 bad canary message = {1 / CANARY_RATE:.2f} s of bad time.")
    need = [k for k in ("p1", "p2", "p3") if k not in RESULTS]
    if need:
        print("   Missing results for", need, "- run the earlier phases first.")
        return
    mine = ask("P4", "How much MORE error budget did the rushed restart use than the safe one?", {
        "A": "about the same (less than 2x)",
        "B": "2x to 10x more",
        "C": "more than 10x more",
        "D": "neither used any budget"})
    rows = []
    for k, name in (("p1", "1 broker stopped 25 s"), ("p2", "safe rolling restart"),
                    ("p3", "rushed rolling restart")):
        bad_s = RESULTS[k]["canary_bad"] / CANARY_RATE
        burn = (bad_s / 3600) / (1 - SLO)
        rows.append((name, bad_s, 100 * bad_s / BUDGET_S, burn, burn >= PAGE_BURN))
    print(f"\n   {'event':<24}{'bad time':>10}{'% of month':>12}{'burn (1 h)':>12}{'page?':>7}")
    for name, bad_s, used, burn, page in rows:
        print(f"   {name:<24}{bad_s:>9.1f}s{used:>11.2f}%{burn:>11.1f}x{'YES' if page else 'no':>7}")
    safe_s, rush_s = rows[1][1], rows[2][1]
    if safe_s == 0 and rush_s == 0:
        correct = "D"
    elif safe_s == 0 or rush_s / safe_s > 10:
        correct = "C"
    elif rush_s / safe_s >= 2:
        correct = "B"
    else:
        correct = "A"
    ratio = "inf" if safe_s == 0 else f"{rush_s / safe_s:.1f}"
    RESULTS["p4"] = {"rows": [[n, round(b, 2), round(u, 3), round(bu, 2), p]
                              for n, b, u, bu, p in rows], "ratio": ratio}
    save()
    why = (f"Rushed used {rush_s:.1f} s of bad time vs safe {safe_s:.1f} s (ratio {ratio}). "
           f"Burn rate (1 h) = bad share of the hour / 0.1%. A page fires at >= {PAGE_BURN}x, i.e. "
           f"about {PAGE_BURN * 3.6:.0f} s of bad time inside one hour (D: we treat each event as "
           f"the only bad thing in that hour). Small blips (one broker, safe restart) are a ticket, "
           f"not a page. The budget turns 'was the rushed way OK?' into a number.")
    settle("P4", mine, correct, why)


def final_summary():
    line("=")
    print("SUMMARY - paste this block in chat")
    line("=")
    p1, p2, p3, p4 = (RESULTS.get(k) for k in ("p1", "p2", "p3", "p4"))
    if p1:
        print(f"P1 1 down 25s: URP max {p1['urp_max']}, underMinISR {p1['umin_max']}, rides failed "
              f"{p1['rides_failed']}, lost {p1['lost']}, canary bad {p1['down_bad']}/{p1['down_n']} "
              f"worst {p1['down_max']} ms, catch-up {p1['catchup_s']} s")
    for k, p in (("P2 safe", p2), ("P3 rushed", p3)):
        if p:
            print(f"{k}: total {p['total_s']} s, underMinISR {p['umin_max']}, offline "
                  f"{p['offline_max']}, rides failed {p['rides_failed']}, lost {p['lost']}, canary "
                  f"bad {p['canary_bad']}/{p['canary_n']} worst {p['canary_max']} ms")
    if p4:
        for n, b, u, bu, pg in p4["rows"]:
            print(f"P4 {n}: bad {b} s = {u}% of month, burn {bu}x, page {'YES' if pg else 'no'}")
        print(f"P4 rushed/safe budget ratio: {p4['ratio']}")
    print("Predictions:", " ".join(f"{q}:{m}/{c}{'+' if ok else '-'}" for q, m, c, ok in SCORE),
          f"=> {sum(1 for s in SCORE if s[3])}/{len(SCORE)}")
    line("=")
    print("Now answer the 4 questions in chat, one at a time:")
    print(" SDE2:      Name 3 broker metrics you would watch. Which one means 'page now', and why?")
    print(" Principal: Walk through a safe rolling upgrade of a 3-broker KRaft cluster: steps,")
    print("            the go-signal between brokers, and the point of no return.")
    print(" Chief Arch: An engineer rushed a rolling restart and rides writes failed. Design so it")
    print("            cannot recur: prevent, detect (metrics), contain, trade-offs, pick.")
    print(" Sr Director: Narrate the rushed-restart incident to the CTO in 5 parts, with your numbers.")


def main():
    if MODE != "local":
        sys.exit("Lab 23 restarts Docker brokers: run it only with ./local/lab.sh")
    start = 1
    if "--from" in sys.argv:
        start = int(sys.argv[sys.argv.index("--from") + 1])
        if start > 1 and os.path.exists(STATE_FILE):
            RESULTS.update(json.load(open(STATE_FILE)))
    print("Lab 23: Running it in production. Checking the cluster...", flush=True)
    ensure_cluster()
    try:
        for n, f in ((1, phase1), (2, phase2), (3, phase3), (4, phase4)):
            if n >= start:
                if n < 4:
                    ensure_cluster()
                f()
    finally:
        for b in BROKERS:          # never leave a broker stopped
            subprocess.run(["docker", "start", b], capture_output=True, timeout=60)
    final_summary()


if __name__ == "__main__":
    main()
