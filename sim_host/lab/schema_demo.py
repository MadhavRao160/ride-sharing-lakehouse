#!/usr/bin/env python3
"""
Lab 21: Schemas and data contracts  (LOCAL Docker Kafka + Schema Registry only)

Phase 1 - which schema changes does the registry accept in BACKWARD mode?
Phase 2 - the same changes under BACKWARD, FORWARD and FULL (accept/reject grid)
Phase 3 - the enum trap: add SCOOTER; an old consumer reads it (no enum default)
Phase 4 - the same trap, but the old schema has an enum default UNKNOWN
Phase 5 - bypass: a producer sends plain JSON to an Avro topic
Phase 6 - v2 topic: dual write WITHOUT a transaction, crash between the two writes
Phase 7 - v2 topic: dual write WITH a transaction, same crash

Run:  ./local/lab.sh schema_demo.py            (needs ./local/up.sh; simulator NOT needed)
      ./local/lab.sh schema_demo.py --from 3   (rerun from phase 3)
Each phase: you predict (A-D), it runs on fresh topics/subjects, then shows the measured
result and a WHY built from that result. Registry verdicts come from the real registry.
"""
import io
import json
import os
import random
import sys
import time
import urllib.error
import urllib.request

import fastavro
from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "simulator"))
from kafka_common import REGISTRY_URL, kafka_conf  # noqa: E402

RUN_ID = time.strftime("%H%M%S")
N_RIDES = 1000
SCOOTER_SHARE = 0.12
N_JSON = 50
BATCH = 100
CRASH_BATCH = 6          # crash happens between the v1 write and the v2 write of this batch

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
    shown = correct if correct != "-" else "none of the options matched the measured result"
    print(f"\nYour answer: {mine}   Correct (from measured result): {shown}   "
          f"-> {'RIGHT' if ok else 'WRONG'}")
    print("WHY:", why)


def ui_hint(what):
    print(f"(Optional) Kafka UI: http://localhost:8080 -> {what}")


def pause():
    input("\nPress Enter for the next phase...")


def admin():
    return AdminClient(kafka_conf())


def create_topic(name, parts=1):
    a = admin()
    for f in a.create_topics([NewTopic(name, num_partitions=parts,
                                       replication_factor=3)]).values():
        f.result(30)
    for _ in range(100):
        t = a.list_topics(timeout=5).topics.get(name)
        if t and not t.error and len(t.partitions) == parts and \
                all(p.leader >= 0 for p in t.partitions.values()):
            time.sleep(0.5)       # Lab 19 lesson: NOT_LEADER right after create
            return name
        time.sleep(0.2)
    raise RuntimeError(f"topic {name} not ready")


# ---------------------------------------------------------------- registry (REST)
def sr(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(REGISTRY_URL + path, data=data, method=method,
                                 headers={"Content-Type": "application/vnd.schemaregistry.v1+json"})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"{}")
        except ValueError:
            return e.code, {}


def set_mode(subject, mode):
    code, body = sr("PUT", f"/config/{subject}", {"compatibility": mode})
    if code != 200:
        raise RuntimeError(f"set compatibility {subject}={mode} failed: {code} {body}")


def register(subject, schema):
    """returns (accepted, schema_id_or_None, message)"""
    code, body = sr("POST", f"/subjects/{subject}/versions", {"schema": json.dumps(schema)})
    if code == 200:
        return True, body["id"], ""
    return False, None, f"HTTP {code}: {str(body.get('message', body))[:200]}"


def test_compat(subject, schema):
    """returns (compatible, message)"""
    code, body = sr("POST", f"/compatibility/subjects/{subject}/versions/latest?verbose=true",
                    {"schema": json.dumps(schema)})
    if code != 200:
        return False, f"HTTP {code}: {str(body.get('message', body))[:200]}"
    msgs = body.get("messages") or []
    return bool(body.get("is_compatible")), (str(msgs[0])[:200] if msgs else "")


_ID_CACHE = {}


def schema_by_id(sid):
    if sid not in _ID_CACHE:
        code, body = sr("GET", f"/schemas/ids/{sid}")
        if code != 200:
            raise KeyError(f"schema id {sid} not found ({code})")
        _ID_CACHE[sid] = fastavro.parse_schema(json.loads(body["schema"]), named_schemas={})
    return _ID_CACHE[sid]


# ---------------------------------------------------------------- Avro wire format
def encode(schema_id, parsed, record):
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, parsed, record)
    return b"\x00" + schema_id.to_bytes(4, "big") + buf.getvalue()


def decode(raw, reader_parsed):
    """Old-consumer style: writer schema from the registry (by ID in the message),
    resolved against the consumer's own (reader) schema. Raises on any problem."""
    if raw is None or len(raw) < 5 or raw[0] != 0:
        raise ValueError("not Confluent Avro (magic byte is not 0)")
    writer = schema_by_id(int.from_bytes(raw[1:5], "big"))
    return fastavro.schemaless_reader(io.BytesIO(raw[5:]), writer, reader_parsed)


# ---------------------------------------------------------------- schemas
def vehicle_enum(symbols, default=None):
    e = {"type": "enum", "name": "VehicleType", "symbols": symbols}
    if default:
        e["default"] = default
    return e


def ride_schema(fare_type="int", fare_name="fare", extra=(), drop=(), symbols=None,
                enum_default=None):
    symbols = symbols or ["CAR", "BIKE", "AUTO"]
    fields = [
        {"name": "ride_id", "type": "string"},
        {"name": "driver_id", "type": "string"},
        {"name": fare_name, "type": fare_type},
        {"name": "vehicle_type", "type": vehicle_enum(symbols, enum_default)},
        {"name": "event_time", "type": "long"},
    ]
    fields = [f for f in fields if f["name"] not in drop] + list(extra)
    return {"type": "record", "name": "RideEvent", "namespace": "lab21", "fields": fields}


V1 = ride_schema()

# change id -> (label, new schema, textbook result for new-reads-old, for old-reads-new,
#               reason new-reads-old, reason old-reads-new)
CHANGES = {
    "a": ("add tip (int, default 0)",
          ride_schema(extra=[{"name": "tip", "type": "int", "default": 0}]), True, True,
          "old data has no tip -> the default 0 is filled in",
          "old readers ignore the extra tip field"),
    "b": ("add city (string, NO default)",
          ride_schema(extra=[{"name": "city", "type": "string"}]), False, True,
          "old data has no city and there is no default to fill in",
          "old readers ignore the extra city field"),
    "c": ("rename fare -> fare_amount",
          ride_schema(fare_name="fare_amount"), False, False,
          "old data has no fare_amount and no default (a rename = delete + add)",
          "new data has no fare and the old schema has no default for it"),
    "d": ("fare int -> long",
          ride_schema(fare_type="long"), True, False,
          "Avro can widen an old int into a long",
          "an old int field cannot hold a long (no narrowing)"),
    "e": ("fare int -> string",
          ride_schema(fare_type="string"), False, False,
          "Avro cannot turn an int into a string",
          "Avro cannot turn a string into an int"),
    "f": ("delete driver_id (it has no default)",
          ride_schema(drop=("driver_id",)), True, False,
          "new readers simply ignore driver_id in old data",
          "new data has no driver_id and the old schema has no default for it"),
    "g": ("add enum symbol SCOOTER",
          ride_schema(symbols=["CAR", "BIKE", "AUTO", "SCOOTER"]), True, False,
          "every old value (CAR/BIKE/AUTO) is still known",
          "old readers do not know SCOOTER and the old enum has no default"),
}


def textbook(cid, mode):
    _, _, back, fwd, _, _ = CHANGES[cid]
    return {"BACKWARD": back, "FORWARD": fwd, "FULL": back and fwd}[mode]


def reason(cid, mode, accepted):
    _, _, back, fwd, r_back, r_fwd = CHANGES[cid]
    checks = {"BACKWARD": [("new schema reads old data", back, r_back)],
              "FORWARD": [("old schema reads new data", fwd, r_fwd)],
              "FULL": [("new reads old", back, r_back), ("old reads new", fwd, r_fwd)]}[mode]
    if accepted:
        return "; ".join(f"{d}: {r}" for d, _, r in checks)
    failing = [f"{d}: {r}" for d, ok, r in checks if not ok]
    return "; ".join(failing) if failing else "registry rejected it (see its message)"


def rides(n, seed, scooter_share=0.0):
    rnd = random.Random(seed)
    out = []
    for i in range(n):
        if rnd.random() < scooter_share:
            vt = "SCOOTER"
        else:
            vt = rnd.choices(["CAR", "BIKE", "AUTO"], weights=[55, 28, 17])[0]
        out.append({"ride_id": f"r{RUN_ID}-{i:05d}", "driver_id": f"d{i % 200:04d}",
                    "fare": rnd.randint(80, 900), "vehicle_type": vt,
                    "event_time": int(time.time() * 1000) + i})
    return out


# ---------------------------------------------------------------- Kafka helpers
class Sender:
    def __init__(self, **conf):
        self.p = Producer(kafka_conf(**conf))
        self.ok = 0
        self.failed = 0

    def _dr(self, err, _msg):
        if err:
            self.failed += 1
        else:
            self.ok += 1

    def send(self, topic, key, value):
        while True:
            try:
                self.p.produce(topic, key=key, value=value, on_delivery=self._dr)
                return
            except BufferError:
                self.p.poll(0.1)

    def flush(self):
        self.p.flush(30)


def read_all(topic, isolation="read_committed"):
    """every message in the topic: list of (partition, offset, key, value)"""
    md = admin().list_topics(topic, timeout=10).topics[topic]
    c = Consumer(kafka_conf(**{"group.id": f"lab21-read-{RUN_ID}-{random.random()}",
                               "enable.auto.commit": False, "enable.partition.eof": True,
                               "isolation.level": isolation}))
    c.assign([TopicPartition(topic, p, -2) for p in md.partitions])     # -2 = beginning
    eof, out, deadline = set(), [], time.time() + 60
    while len(eof) < len(md.partitions) and time.time() < deadline:
        m = c.poll(1.0)
        if m is None:
            continue
        if m.error():
            if m.error().code() == KafkaError._PARTITION_EOF:
                eof.add(m.partition())
            continue
        out.append((m.partition(), m.offset(), m.key(), m.value()))
    c.close()
    return out


# ---------------------------------------------------------------- phases
def phase1():
    line("=")
    print("PHASE 1: five schema changes, BACKWARD mode (the default)")
    print("v1 = ride_id, driver_id, fare (int), vehicle_type (CAR/BIKE/AUTO), event_time")
    for cid in "abcde":
        print(f"   {cid}) {CHANGES[cid][0]}")
    opts = {"A": {"a"}, "B": {"a", "d"}, "C": {"a", "b", "d"}, "D": {"a", "b", "c", "d"}}
    mine = ask("P1", "Which changes does the registry ACCEPT in BACKWARD mode?",
               {k: " + ".join(sorted(v)) for k, v in opts.items()})
    subject = f"lab21-p1-{RUN_ID}-value"
    set_mode(subject, "BACKWARD")
    ok, _, msg = register(subject, V1)
    if not ok:
        sys.exit(f"could not register v1: {msg}")
    results, lines_ = {}, []
    for cid in "abcde":
        acc, msg = test_compat(subject, CHANGES[cid][1])
        results[cid] = acc
        note = "" if acc == textbook(cid, "BACKWARD") else f"  [registry message: {msg}]"
        lines_.append(f"   {cid}) {CHANGES[cid][0]:<38} {'ACCEPTED' if acc else 'REJECTED'}"
                      f" - {reason(cid, 'BACKWARD', acc)}{note}")
    print("\nRESULT (each change tested against v1 by the registry):")
    print("\n".join(lines_))
    accepted = {c for c, a in results.items() if a}
    correct = next((k for k, v in opts.items() if v == accepted), "-")
    settle("P1", mine, correct,
           f"BACKWARD asks one question only: can a consumer on the NEW schema read data "
           f"written with the OLD one? Accepted: {', '.join(sorted(accepted)) or 'none'}. "
           f"Rejected: {', '.join(sorted(set('abcde') - accepted)) or 'none'}. A field "
           f"without a default and a rename both leave the new reader with a hole it "
           f"cannot fill. Lesson: 'add with a default' is the safe change.")
    RESULTS["P1"] = results
    ui_hint(f"Schema Registry -> {subject}")
    pause()


def phase2():
    line("=")
    print("PHASE 2: the same kind of changes under BACKWARD, FORWARD and FULL")
    cids = "abdfg"
    for cid in cids:
        print(f"   {cid}) {CHANGES[cid][0]}")
    mine = ask("P2", "Under FORWARD, which of (b) add city with NO default and "
                     "(f) delete driver_id is REJECTED?",
               {"A": "only (b) add city", "B": "only (f) delete driver_id",
                "C": "both", "D": "neither"})
    grid = {}
    for mode in ("BACKWARD", "FORWARD", "FULL"):
        subject = f"lab21-p2-{mode.lower()}-{RUN_ID}-value"
        set_mode(subject, mode)
        ok, _, msg = register(subject, V1)
        if not ok:
            sys.exit(f"could not register v1: {msg}")
        for cid in cids:
            grid[(cid, mode)] = test_compat(subject, CHANGES[cid][1])
    print(f"\nRESULT:  {'change':<38} BACKWARD  FORWARD   FULL")
    for cid in cids:
        cells = "".join(f"{'accept' if grid[(cid, m)][0] else 'REJECT':<10}"
                        for m in ("BACKWARD", "FORWARD", "FULL"))
        print(f"   {cid}) {CHANGES[cid][0]:<38} {cells}")
    print("\nWhy each FORWARD cell came out that way:")
    for cid in cids:
        acc, msg = grid[(cid, "FORWARD")]
        note = "" if acc == textbook(cid, "FORWARD") else f"  [registry message: {msg}]"
        print(f"   {cid}) {'accept' if acc else 'REJECT'} - {reason(cid, 'FORWARD', acc)}{note}")
    b_rej = not grid[("b", "FORWARD")][0]
    f_rej = not grid[("f", "FORWARD")][0]
    correct = {(True, False): "A", (False, True): "B", (True, True): "C",
               (False, False): "D"}[(b_rej, f_rej)]
    full_ok = [c for c in cids if grid[(c, "FULL")][0]]
    settle("P2", mine, correct,
           f"FORWARD flips the question: can a consumer on the OLD schema read data from "
           f"the NEW one? So (b) add city is {'rejected' if b_rej else 'accepted'} and "
           f"(f) delete driver_id is {'rejected' if f_rej else 'accepted'}. FULL needs both "
           f"directions, so it accepted only: {', '.join(full_ok) or 'nothing'}. "
           f"Mode = deploy order: BACKWARD -> upgrade consumers first; FORWARD -> producers "
           f"first; FULL -> any order, but only 'add/delete with a default' is allowed.")
    RESULTS["P2"] = {f"{c}/{m[:4]}": grid[(c, m)][0] for c in cids
                     for m in ("BACKWARD", "FORWARD", "FULL")}
    pause()


def enum_trap(tag, v1_schema, v2_schema):
    """register v1 then v2 (BACKWARD); write rides with v2; read them with v1 as the reader"""
    topic = create_topic(f"lab21_enum_{tag}_{RUN_ID}")
    subject = f"{topic}-value"
    set_mode(subject, "BACKWARD")
    ok, _, msg = register(subject, v1_schema)
    if not ok:
        sys.exit(f"could not register v1: {msg}")
    v2_ok, v2_id, v2_msg = register(subject, v2_schema)
    res = {"topic": topic, "v2_accepted": v2_ok, "v2_msg": v2_msg}
    if not v2_ok:
        return res
    writer = fastavro.parse_schema(v2_schema, named_schemas={})
    data = rides(N_RIDES, seed=21, scooter_share=SCOOTER_SHARE)
    s = Sender()
    for r in data:
        s.send(topic, r["ride_id"].encode(), encode(v2_id, writer, r))
    s.flush()
    reader = fastavro.parse_schema(v1_schema, named_schemas={})
    good, bad, first_bad, seen = 0, 0, None, {}
    for _, off, _, val in read_all(topic):
        try:
            rec = decode(val, reader)
            good += 1
            seen[rec["vehicle_type"]] = seen.get(rec["vehicle_type"], 0) + 1
        except Exception:
            bad += 1
            first_bad = off if first_bad is None else first_bad
    res.update(written=s.ok, scooters=sum(1 for r in data if r["vehicle_type"] == "SCOOTER"),
               good=good, bad=bad, first_bad=first_bad, seen=seen)
    return res


def phase3():
    line("=")
    print("PHASE 3: the enum trap (no enum default)")
    print("v1 vehicle_type = CAR/BIKE/AUTO, no default. Mode BACKWARD.")
    print(f"The producer team adds SCOOTER (v2) and ships first. {N_RIDES} rides are written "
          f"with v2 (~{int(SCOOTER_SHARE * 100)}% scooters).")
    print("Surge pricing has NOT upgraded: it still reads with v1.")
    mine = ask("P3", "What happens?",
               {"A": "The registry rejects v2, so nothing breaks",
                "B": "Registry accepts v2; the old consumer reads every message fine",
                "C": "Registry accepts v2; the old consumer fails on the SCOOTER messages only",
                "D": "Registry accepts v2; the old consumer fails on every message"})
    r = enum_trap("nodef", V1, CHANGES["g"][1])
    if not r["v2_accepted"]:
        print(f"\nRESULT: registry REJECTED v2 ({r['v2_msg']})")
        settle("P3", mine, "A", "This registry blocked adding an enum symbol even in "
               "BACKWARD mode, so no bad data was written. (Unexpected - most Confluent "
               "versions accept it; check the message above.)")
        RESULTS["P3"] = r
        pause()
        return
    print(f"\nRESULT: registry ACCEPTED v2. Written {r['written']} rides "
          f"({r['scooters']} SCOOTER).")
    print(f"        Old consumer (v1 reader): read OK {r['good']}, FAILED {r['bad']}"
          + (f", first failure at offset {r['first_bad']}" if r["bad"] else ""))
    if r["bad"] == 0:
        correct = "B"
        why = (f"The old reader decoded all {r['good']} messages, including "
               f"{r['scooters']} SCOOTER rides. Unexpected for a v1 enum with no default - "
               f"check the seen values: {r['seen']}.")
    elif r["bad"] >= r["written"]:
        correct = "D"
        why = "Every message failed, which means the failure was not only about SCOOTER."
    else:
        correct = "C"
        why = (f"BACKWARD only checks 'new reader, old data'. The broken direction is "
               f"'OLD reader, NEW data' - nobody checked it, because BACKWARD assumes the "
               f"consumers upgrade first. Here the producer shipped first. "
               f"{r['bad']} of {r['written']} messages (exactly the SCOOTER ones = "
               f"{r['scooters']}) failed to decode. A consumer that stops on error "
               f"(Lab 19) would stop at offset {r['first_bad']} and its lag would grow "
               f"from there: surge pricing frozen for every ride after that point.")
        if r["bad"] != r["scooters"]:
            why += f" (Note: failures {r['bad']} != scooters {r['scooters']}.)"
    settle("P3", mine, correct, why)
    RESULTS["P3"] = r
    ui_hint(f"Topics -> {r['topic']} (the SCOOTER messages look normal in the UI)")
    pause()


def phase4():
    line("=")
    print("PHASE 4: same trap, but v1 was designed with an enum default")
    print("v1 vehicle_type = UNKNOWN/CAR/BIKE/AUTO with default UNKNOWN. v2 adds SCOOTER.")
    mine = ask("P4", "What does the old (v1) consumer see now?",
               {"A": "It still fails on the SCOOTER messages",
                "B": "It reads everything; SCOOTER rides show up as UNKNOWN",
                "C": "It reads everything; SCOOTER rides show up as SCOOTER",
                "D": "The registry rejects v2"})
    syms = ["UNKNOWN", "CAR", "BIKE", "AUTO"]
    v1d = ride_schema(symbols=syms, enum_default="UNKNOWN")
    v2d = ride_schema(symbols=syms + ["SCOOTER"], enum_default="UNKNOWN")
    r = enum_trap("def", v1d, v2d)
    if not r["v2_accepted"]:
        print(f"\nRESULT: registry REJECTED v2 ({r['v2_msg']})")
        settle("P4", mine, "D", "The registry blocked v2, so nothing was written.")
        RESULTS["P4"] = r
        pause()
        return
    unknown = r["seen"].get("UNKNOWN", 0)
    scooter_seen = r["seen"].get("SCOOTER", 0)
    print(f"\nRESULT: written {r['written']} ({r['scooters']} SCOOTER). Old consumer: read OK "
          f"{r['good']}, FAILED {r['bad']}. It saw: {dict(sorted(r['seen'].items()))}")
    if r["bad"] > 0:
        correct, why = "A", (f"{r['bad']} still failed even with the default - "
                             f"check that the reader schema really has the default.")
    elif scooter_seen > 0:
        correct, why = "C", "The reader somehow knew SCOOTER - unexpected for a v1 reader."
    else:
        correct = "B"
        why = (f"0 failures: the old reader mapped every unknown symbol to its default. "
               f"All {unknown} UNKNOWN values are the {r['scooters']} scooters. No crash - "
               f"but surge pricing now prices {unknown} scooter rides as 'unknown vehicle'. "
               f"The default turns a crash into a quiet data-quality issue, so you still need "
               f"a metric: count of UNKNOWN per minute, alert when it rises. And the default "
               f"must be in the schema BEFORE the new symbol ships - you cannot add it later "
               f"to readers that are already deployed.")
    settle("P4", mine, correct, why)
    RESULTS["P4"] = r
    pause()


def phase5():
    line("=")
    print(f"PHASE 5: bypass - a rogue producer writes plain JSON to an Avro topic")
    print(f"{N_RIDES} good Avro rides, plus {N_JSON} JSON rides from a service that does "
          f"not use the registry at all (mixed in between).")
    mine = ask("P5", "What happens to the JSON messages?",
               {"A": "The broker rejects them (it knows the topic is Avro)",
                "B": "The broker stores them; the Avro consumer fails on each one",
                "C": "The registry converts them to Avro",
                "D": "The broker stores them; the Avro consumer quietly skips them"})
    topic = create_topic(f"lab21_bypass_{RUN_ID}")
    subject = f"{topic}-value"
    ok, sid, msg = register(subject, V1)
    if not ok:
        sys.exit(f"could not register v1: {msg}")
    parsed = fastavro.parse_schema(V1, named_schemas={})
    good_s, rogue_s = Sender(), Sender()
    every = max(1, N_RIDES // N_JSON)
    for i, r in enumerate(rides(N_RIDES, seed=5)):
        good_s.send(topic, r["ride_id"].encode(), encode(sid, parsed, r))
        if i % every == every - 1:
            j = {**r, "ride_id": r["ride_id"] + "-json"}
            rogue_s.send(topic, j["ride_id"].encode(), json.dumps(j).encode())
    good_s.flush()
    rogue_s.flush()
    good, bad, first_bad = 0, 0, None
    reader = fastavro.parse_schema(V1, named_schemas={})
    for _, off, _, val in read_all(topic):
        try:
            decode(val, reader)
            good += 1
        except Exception:
            bad += 1
            first_bad = off if first_bad is None else first_bad
    print(f"\nRESULT: broker accepted Avro {good_s.ok}/{good_s.ok + good_s.failed}, "
          f"JSON {rogue_s.ok}/{rogue_s.ok + rogue_s.failed}")
    print(f"        Avro consumer: decoded {good}, FAILED {bad}"
          + (f" (first failure at offset {first_bad})" if bad else ""))
    if rogue_s.ok == 0:
        correct = "A"
        why = "The broker refused the JSON - this cluster validates schemas on the broker."
    elif bad >= rogue_s.ok:
        correct = "B"
        why = (f"The broker accepted all {rogue_s.ok} JSON messages: an Apache Kafka broker "
               f"stores bytes and never looks inside. The registry is only asked by clients "
               f"that use the Avro serializer - the rogue service never asked. The consumer "
               f"failed on {bad} messages (magic byte is '{{' not 0), first at offset "
               f"{first_bad}. Defence: write access per topic (ACLs) only for the owning "
               f"service, plus a DLQ (Lab 19) so one bad message cannot stop the consumer.")
    else:
        correct = "D"
        why = f"Only {bad} of {rogue_s.ok} JSON messages failed - unexpected."
    settle("P5", mine, correct, why)
    RESULTS["P5"] = {"json_accepted": rogue_s.ok, "avro_ok": good, "failed": bad}
    ui_hint(f"Topics -> {topic} (JSON messages sit next to Avro ones)")
    pause()


V1_FIN = ride_schema()
V2_FIN = ride_schema(fare_type="long", fare_name="fare_paise")


def setup_v1_v2(tag):
    t1 = create_topic(f"lab21_{tag}_v1_{RUN_ID}")
    t2 = create_topic(f"lab21_{tag}_v2_{RUN_ID}")
    ok1, id1, m1 = register(f"{t1}-value", V1_FIN)
    ok2, id2, m2 = register(f"{t2}-value", V2_FIN)
    if not (ok1 and ok2):
        sys.exit(f"could not register schemas: {m1} {m2}")
    return t1, t2, id1, id2


def compare(t1, t2, isolation="read_committed"):
    r1 = fastavro.parse_schema(V1_FIN, named_schemas={})
    r2 = fastavro.parse_schema(V2_FIN, named_schemas={})
    m1 = [decode(v, r1) for _, _, _, v in read_all(t1, isolation)]
    m2 = [decode(v, r2) for _, _, _, v in read_all(t2, isolation)]
    f1 = {m["ride_id"]: m["fare"] for m in m1}
    f2 = {m["ride_id"]: m["fare_paise"] for m in m2}
    return {"v1_msgs": len(m1), "v2_msgs": len(m2),
            "v1_dups": len(m1) - len(f1), "v2_dups": len(m2) - len(f2),
            "missing_in_v2": len(set(f1) - set(f2)), "missing_in_v1": len(set(f2) - set(f1)),
            "wrong_value": sum(1 for k in set(f1) & set(f2) if f1[k] * 100 != f2[k])}


def phase6():
    line("=")
    print("PHASE 6: breaking change via a v2 topic - dual write WITHOUT a transaction")
    print("Finance wants fare (int rupees) -> fare_paise (long). New topic, new subject, so the")
    print(f"registry never compares v1 and v2. The producer writes {N_RIDES} rides in batches of "
          f"{BATCH}: batch -> v1 topic, then batch -> v2 topic, then saves its progress.")
    print(f"Batch {CRASH_BATCH}: it crashes AFTER writing v1 and BEFORE writing v2. On restart it "
          f"resumes from the progress it saved after the v1 write (a common bug).")
    mine = ask("P6", "After the restart finishes, how many rides are missing from v2?",
               {"A": "0", "B": "1", "C": f"about {BATCH} (one batch)",
                "D": f"all rides after batch {CRASH_BATCH}"})
    t1, t2, id1, id2 = setup_v1_v2("nontx")
    p1 = fastavro.parse_schema(V1_FIN, named_schemas={})
    p2 = fastavro.parse_schema(V2_FIN, named_schemas={})
    data = rides(N_RIDES, seed=9)
    s = Sender()
    for b in range(N_RIDES // BATCH):
        chunk = data[b * BATCH:(b + 1) * BATCH]
        for r in chunk:
            s.send(t1, r["ride_id"].encode(), encode(id1, p1, r))
        s.flush()
        if b + 1 == CRASH_BATCH:
            continue          # crash here; progress was saved after v1 -> resume at next batch
        for r in chunk:
            v2 = {k: v for k, v in r.items() if k != "fare"}
            v2["fare_paise"] = r["fare"] * 100
            s.send(t2, r["ride_id"].encode(), encode(id2, p2, v2))
        s.flush()
    res = compare(t1, t2)
    print(f"\nRESULT: v1 {res['v1_msgs']} msgs, v2 {res['v2_msgs']} msgs | missing in v2 "
          f"{res['missing_in_v2']}, missing in v1 {res['missing_in_v1']}, wrong fare "
          f"{res['wrong_value']}, dups v1/v2 {res['v1_dups']}/{res['v2_dups']}")
    miss = res["missing_in_v2"]
    correct = "A" if miss == 0 else "B" if miss == 1 else \
        "C" if miss <= BATCH * 1.5 else "D"
    settle("P6", mine, correct,
           f"{miss} rides are in v1 but not in v2. Two separate writes are not atomic: a "
           f"crash between them leaves the two topics disagreeing, and nothing in Kafka "
           f"tells you. If finance moved to v2 now, it would be short by {miss} rides "
           f"({res['v1_msgs'] - res['v2_msgs']} fewer messages). Fix options: one transaction "
           f"for both writes (next phase), or write v1 only and let a small converter job "
           f"build v2 from v1 - then v2 can always be rebuilt.")
    RESULTS["P6"] = res
    pause()


def phase7():
    line("=")
    print("PHASE 7: same dual write, but each batch is ONE transaction across both topics")
    print(f"Batch {CRASH_BATCH}: v1 written, then crash -> transaction aborted. Progress is only "
          f"saved after commit, so the restart redoes batch {CRASH_BATCH}.")
    mine = ask("P7", "A read_committed consumer counts v1 / v2 messages and missing rides:",
               {"A": f"{N_RIDES} / {N_RIDES}, 0 missing",
                "B": f"{N_RIDES + BATCH} / {N_RIDES}, 0 missing",
                "C": f"{N_RIDES} / {N_RIDES - BATCH}, {BATCH} missing",
                "D": f"{N_RIDES - BATCH} / {N_RIDES - BATCH}, {BATCH} missing"})
    t1, t2, id1, id2 = setup_v1_v2("tx")
    p1 = fastavro.parse_schema(V1_FIN, named_schemas={})
    p2 = fastavro.parse_schema(V2_FIN, named_schemas={})
    data = rides(N_RIDES, seed=9)
    tp = Producer(kafka_conf(**{"transactional.id": f"lab21-dual-{RUN_ID}",
                                "transaction.timeout.ms": 10000}))
    tp.init_transactions(30)
    crashed = False
    b = 0
    while b < N_RIDES // BATCH:
        chunk = data[b * BATCH:(b + 1) * BATCH]
        tp.begin_transaction()
        for r in chunk:
            tp.produce(t1, key=r["ride_id"].encode(), value=encode(id1, p1, r))
            tp.poll(0)
        if b + 1 == CRASH_BATCH and not crashed:
            tp.flush(30)                 # v1 batch really reached the brokers
            tp.abort_transaction(30)     # crash -> transaction aborted
            crashed = True
            continue                     # progress not saved -> redo the same batch
        for r in chunk:
            v2 = {k: v for k, v in r.items() if k != "fare"}
            v2["fare_paise"] = r["fare"] * 100
            tp.produce(t2, key=r["ride_id"].encode(), value=encode(id2, p2, v2))
            tp.poll(0)
        tp.commit_transaction(30)
        b += 1
    rc = compare(t1, t2, "read_committed")
    ru = compare(t1, t2, "read_uncommitted")
    print(f"\nRESULT read_committed  : v1 {rc['v1_msgs']}, v2 {rc['v2_msgs']}, missing in v2 "
          f"{rc['missing_in_v2']}, wrong fare {rc['wrong_value']}, dups v1 {rc['v1_dups']}")
    print(f"       read_uncommitted: v1 {ru['v1_msgs']}, v2 {ru['v2_msgs']}, dups v1 "
          f"{ru['v1_dups']}  (the aborted batch is still in the log)")
    exact = {"A": (N_RIDES, N_RIDES, 0), "B": (N_RIDES + BATCH, N_RIDES, 0),
             "C": (N_RIDES, N_RIDES - BATCH, BATCH),
             "D": (N_RIDES - BATCH, N_RIDES - BATCH, BATCH)}
    got = (rc["v1_msgs"], rc["v2_msgs"], rc["missing_in_v2"])
    correct = next((k for k, v in exact.items() if v == got), "-")
    settle("P7", mine, correct,
           f"read_committed: v1 {got[0]}, v2 {got[1]}, missing {got[2]}. The aborted batch "
           f"is physically in the v1 log (read_uncommitted sees {ru['v1_msgs']} with "
           f"{ru['v1_dups']} duplicates) but committed readers skip it - same as Lab 12. "
           f"Both topics move together or not at all. Cost: every v2 consumer must use "
           f"read_committed (Java default is read_uncommitted), and transactions add latency.")
    RESULTS["P7"] = {"rc": rc, "ru": ru}


# ---------------------------------------------------------------- main
def main():
    if os.environ.get("KAFKA_MODE", "local") != "local":
        sys.exit("Lab 21 is LOCAL only. Run with ./local/lab.sh schema_demo.py")
    try:
        admin().list_topics(timeout=10)
    except Exception:
        sys.exit("Cannot reach local Kafka. Run ./local/up.sh first.")
    code, _ = sr("GET", "/subjects")
    if code != 200:
        sys.exit(f"Cannot reach Schema Registry at {REGISTRY_URL}. Run ./local/up.sh first.")
    start = 1
    if "--from" in sys.argv:
        start = int(sys.argv[sys.argv.index("--from") + 1])
    line("=")
    print("LAB 21: SCHEMAS AND DATA CONTRACTS   (7 phases, 7 predictions, about 2 minutes)")
    phases = [phase1, phase2, phase3, phase4, phase5, phase6, phase7]
    for n, fn in enumerate(phases, 1):
        if start <= n:
            fn()

    right = sum(1 for s in SCORE if s[3])
    line("=")
    print("=== LAB 21 SUMMARY (paste this in chat) ===")
    if "P1" in RESULTS:
        print("P1 BACKWARD     : " + ", ".join(
            f"{c}={'acc' if a else 'REJ'}" for c, a in RESULTS["P1"].items()))
    if "P2" in RESULTS:
        print("P2 grid         : " + ", ".join(
            f"{k}={'acc' if a else 'REJ'}" for k, a in RESULTS["P2"].items()))
    for k in ("P3", "P4"):
        r = RESULTS.get(k)
        if r and r.get("v2_accepted"):
            print(f"{k} enum         : v2 accepted, written {r['written']} "
                  f"(scooter {r['scooters']}), ok {r['good']}, failed {r['bad']}, "
                  f"first_bad {r['first_bad']}, seen {dict(sorted(r['seen'].items()))}")
        elif r:
            print(f"{k} enum         : v2 REJECTED ({r['v2_msg']})")
    if "P5" in RESULTS:
        r = RESULTS["P5"]
        print(f"P5 bypass       : JSON accepted {r['json_accepted']}, avro ok {r['avro_ok']}, "
              f"failed {r['failed']}")
    if "P6" in RESULTS:
        print(f"P6 dual no-tx   : {RESULTS['P6']}")
    if "P7" in RESULTS:
        print(f"P7 dual tx (rc) : {RESULTS['P7']['rc']}")
        print(f"P7 dual tx (ru) : v1 {RESULTS['P7']['ru']['v1_msgs']} "
              f"dups {RESULTS['P7']['ru']['v1_dups']}")
    print(f"Predictions: {right}/{len(SCORE)}  " +
          " ".join(f"{q}:{m}/{c}" for q, m, c, _ in SCORE))
    line("=")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nStopped.")
