#!/usr/bin/env python3
"""test_mqtt.py — MQTT / Home Assistant: the feed's records, the publish-only helper and its discovery document.

No device: the helper (host build of src/merakiplus_mqtt.c) talks to sim/mqtt_broker.py on 127.0.0.1 and is fed the display's
own feed lines (the preview build's --feed-demo: a grind, a shot, steam, hot water, the tank taken out).

    python3 tests/test_mqtt.py            # after ./build.sh host (builds missing pieces itself with zig if needed)

Checks (docs/integrations.md §5-§7, §10): every topic of §6 with its QoS and retain flag; the shot against
docs/schema/merakiplus-shot-v1.schema.json; units in the key names and power_w, no pressure; the discovery document (no command
topic; a missing key becomes "unknown"); NO SUBSCRIBE; the password only inside CONNECT; "offline" + DISCONNECT at the end of the
feed; a PUBLISH from the broker ends the connection; three shots during an outage; public addresses refused; a refused login; the
search and the login test of the set-up on the display.
With mosquitto installed the same feed also goes through a real broker with a publish-only user (skipped without it), and with
jinja2 installed the templates are rendered.
"""
import json
import os
import pathlib
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import uuid

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "sim"))
sys.path.insert(0, str(ROOT / "tools"))
from mqtt_broker import MdnsResponder, MockBroker  # noqa: E402
import merakiplus as mp  # noqa: E402

BUILD = ROOT / "build"
HELPER = BUILD / "merakiplus_mqtt_host"
SELFTEST = BUILD / "merakiplus_mqtt_selftest"
PREVIEW = BUILD / "merakiplus_preview"
SCHEMA = ROOT / "docs" / "schema"
PW = "PWMARK-9f1c-s3cret"
ID = "t3st0001"
BASE = f"merakiplus/{ID}"
DISC = f"homeassistant/device/merakiplus_{ID}/config"
UI_VERSION = re.search(r'MERAKIPLUS_VERSION\s+"V([0-9.]+)"', (ROOT / "src/merakiplus.c").read_text()).group(1)
# §6: topic -> (QoS, retained); the closing live record is (1, True)
TOPICS = {"info": (1, True), "state": (0, True), "live": (0, False), "event": (1, False), "shot": (1, True), "shot/full": (1, True),
          "recipe": (1, True), "maintenance": (1, True)}
EVENTS = ["shot_start", "shot_end", "shot_finished", "grind_end", "steam_end", "water_end", "brew_ready", "steam_ready", "water_low",
          "water_ok", "fault", "fault_cleared"]

fails = []


def check(name, ok, detail=""):
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f"  ({detail})" if detail and not ok else ""))
    if not ok:
        fails.append(name)


def build_missing():
    zig = shutil.which("zig")
    jobs = [(SELFTEST, ["-DMQTT_SELFTEST", "src/merakiplus_mqtt.c"]), (HELPER, ["-DMQTT_TESTNET", "src/merakiplus_mqtt.c"]),
            (PREVIEW, ["-DMERAKIPLUS_PREVIEW", "src/merakiplus.c", "-lm"])]
    for out, args in jobs:
        if not out.exists():
            if not zig:
                sys.exit(f"{out} missing and no zig on PATH — run ./build.sh host first")
            BUILD.mkdir(exist_ok=True)
            subprocess.run([zig, "cc", "-O2", "-o", str(out)] + args, cwd=ROOT, check=True)


def feed_demo():
    out = subprocess.run([str(PREVIEW), "--feed-demo", str(ROOT / "sim/fixtures/config.json")], cwd=ROOT,
                         capture_output=True, text=True, check=True).stdout
    return [tuple(ln.split("\t", 1)) for ln in out.splitlines() if ln]


def of(lines, topic):
    return [js for t, js in lines if t == topic]


def conf(d, **kw):
    c = {"enabled": 1, "host": "127.0.0.1", "port": 1883, "user": "merakiplus", "pass": PW, "id": ID, "base": "merakiplus",
         "discovery": 1, "live": 1}
    c.update(kw)
    p = pathlib.Path(d) / "mqtt.conf"
    p.write_text("# test\n" + "".join(f"{k} = {v}\n" for k, v in c.items() if v is not None))
    os.chmod(p, 0o600)
    return p


class Helper:
    def __init__(self, d, confp):
        self.status, self.log = pathlib.Path(d) / "status", pathlib.Path(d) / "mqtt.log"
        self.p = subprocess.Popen([str(HELPER), str(confp), str(self.status), str(self.log)], stdin=subprocess.PIPE,
                                  stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)

    def send(self, lines, gap=0.0):
        for ch, js in lines:
            self.p.stdin.write(f"{ch}\t{js}\n".encode())
            self.p.stdin.flush()
            if gap:
                time.sleep(gap)

    def st(self):
        try:
            return self.status.read_text().split()
        except OSError:
            return []

    def wait(self, state, timeout=8):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if self.st()[1:2] == [state]:
                return True
            time.sleep(0.05)
        return False

    def close(self, timeout=8):
        try:
            self.p.stdin.close()
        except OSError:
            pass
        try:
            return self.p.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.p.kill()
            return None


# ---------------------------------------------------------------- the shot schema (the keywords it uses; standard library only)
JT = {"object": dict, "array": list, "string": str, "boolean": bool, "null": type(None)}


def js_type(v, t):
    if t == "integer":
        return isinstance(v, int) and not isinstance(v, bool)
    if t == "number":
        return isinstance(v, (int, float)) and not isinstance(v, bool)
    return isinstance(v, JT[t])


def js_errors(v, s, root, path="$"):
    known = {"$defs", "$ref", "$schema", "$id", "const", "dependentRequired", "description", "enum", "exclusiveMinimum", "format", "items",
             "maximum", "minItems", "minLength", "minimum", "oneOf", "pattern", "properties", "required", "title", "type"}
    e = [f"{path}: schema keyword {k} is not checked here" for k in s if k not in known]
    if "$ref" in s:
        node = root
        for part in s["$ref"].lstrip("#/").split("/"):
            node = node[part]
        e += js_errors(v, node, root, path)
    if "type" in s:
        ts = s["type"] if isinstance(s["type"], list) else [s["type"]]
        if not any(js_type(v, t) for t in ts):
            return e + [f"{path}: {json.dumps(v)[:40]} is not {ts}"]
    if "const" in s and v != s["const"] or "enum" in s and v not in s["enum"]:
        e.append(f"{path}: {v!r} is not allowed")
    if "oneOf" in s and sum(not js_errors(v, o, root, path) for o in s["oneOf"]) != 1:
        e.append(f"{path}: oneOf")
    if js_type(v, "number"):
        if v < s.get("minimum", v) or v > s.get("maximum", v) or "exclusiveMinimum" in s and v <= s["exclusiveMinimum"]:
            e.append(f"{path}: {v} is out of range")
    if isinstance(v, str):
        if len(v) < s.get("minLength", 0) or "pattern" in s and not re.search(s["pattern"], v):
            e.append(f"{path}: {v!r} does not match")
        try:
            if s.get("format") == "uuid":
                uuid.UUID(v)
            elif s.get("format") == "date-time":
                time.strptime(v, "%Y-%m-%dT%H:%M:%SZ")
        except ValueError:
            e.append(f"{path}: {v!r} is not a {s['format']}")
    if isinstance(v, list):
        if len(v) < s.get("minItems", 0):
            e.append(f"{path}: too few items")
        for i, x in enumerate(v):
            e += js_errors(x, s["items"], root, f"{path}[{i}]") if "items" in s else []
    if isinstance(v, dict):
        e += [f"{path}.{k} is missing" for k in s.get("required", []) if k not in v]
        e += [f"{path}.{k} needs {n}" for k, ns in s.get("dependentRequired", {}).items() if k in v for n in ns if n not in v]
        for k, sub in s.get("properties", {}).items():
            if k in v:
                e += js_errors(v[k], sub, root, f"{path}.{k}")
    return e


UNIT_SUFFIX = ("_c", "_g", "_s", "_ms", "_v", "_hz", "_w", "_raw", "_gs", "_total")
NUM_OK = {"seq", "feed_major", "e1", "e2", "e3", "ratio", "brew_heat_stage", "steam_heat_stage", "enabled", "pressure_choice",
          "grind_setting", "gear"}


def walk(obj, path=""):
    if isinstance(obj, dict):
        for k, v in obj.items():
            yield f"{path}.{k}", k, v
            if k != "curve":
                yield from walk(v, f"{path}.{k}")


def test_records(lines):
    print("== the feed's records (--feed-demo) ==")
    recs = {}
    for t, js in lines:
        recs.setdefault(t, []).append(json.loads(js))
    name = {"shot/full": "shot"}
    check("topics = §6 (info, state, live, event, shot, shot/full, recipe, maintenance); every record names its schema",
          set(recs) == set(TOPICS) and all(r["schema"] == f"merakiplus.{name.get(t, t)}/1" for t, rs in recs.items() for r in rs), str(set(recs)))
    allk = [(t + p, k, v) for t, rs in recs.items() for r in rs for p, k, v in walk(r)]
    bad = sorted({p for p, k, v in allk if isinstance(v, (int, float)) and not isinstance(v, bool)
                  and not k.endswith(UNIT_SUFFIX) and k not in NUM_OK})
    check("units are in the key names (counts, codes and the ratio excepted)", not bad, str(bad[:6]))
    keys = {k for _, k, _ in allk}
    check("power_w (word 51 / 10) in the live record; no pressure value anywhere (pressure_choice is the pre-infusion setting)",
          all("power_w" in r for r in recs["live"] if "t_s" in r) and not {k for k in keys if "pressure" in k or k.endswith("_bar")} - {"pressure_choice"}
          and all(abs(r["power_w"] - r["pump_raw"] / 10) < 0.051 for r in recs["live"] if "t_s" in r))
    end = [i for i, r in enumerate(recs["live"]) if "t_s" not in r]
    check("live: a closing record without samples at the start and after each activity, never two in a row, and it is the last one",
          len(end) == 5 and end[-1] == len(recs["live"]) - 1 and all(b - a > 1 for a, b in zip(end, end[1:]))
          and all(set(recs["live"][i]) == {"schema", "uptime_s", "activity"} and recs["live"][i]["activity"] == "idle" for i in end), str(end))
    ev = [r["event_type"] for r in recs["event"]]
    check("events in order", ev == ["grind_end", "shot_start", "shot_end", "shot_finished", "steam_end", "water_end", "fault", "fault_cleared"], str(ev))
    schema = json.loads((SCHEMA / "merakiplus-shot-v1.schema.json").read_text())
    ex = {p.name: js_errors(json.loads(p.read_text()), schema, schema) for p in sorted((SCHEMA / "examples").glob("shot-*.json"))}
    broken = dict(recs["shot"][0], start_utc="yesterday", kind="lungo", seq=0)
    check("this file's schema check accepts the reference shots and finds a broken record", len(ex) >= 3 and not any(ex.values())
          and {e.split(":")[0] for e in js_errors(broken, schema, schema)} == {"$.start_utc", "$.kind", "$.seq"}, str(ex))
    full, summ = recs["shot/full"][0], recs["shot"][0]
    err = js_errors(full, schema, schema) + js_errors(summ, schema, schema)
    check("shot and shot/full are valid against docs/schema/merakiplus-shot-v1.schema.json", not err, str(err[:4]))
    c = full["curve"]
    check("shot = shot/full without the curve; the four curve arrays have one length; the weight differences add up to the yield",
          "curve" not in summ and {k: v for k, v in full.items() if k != "curve"} == summ
          and len(c["t"]) == len(c["weight"]) == len(c["flow_raw"]) == len(c["pump_raw"]) > 100 and c["t"][0] == 0
          and abs(sum(c["weight"]) / 10 - full["settled_yield_g"]) < 0.05)
    fin = recs["event"][3]
    check("shot_finished has complete, yield_settled and yield_settle_reason, and the values of the shot it names",
          all(k in fin for k in ("complete", "yield_settled", "yield_settle_reason")) and all(fin[k] == summ[k] for k in fin if k in summ and k not in
                                                                                        ("schema", "start_utc", "uptime_s")))
    blob = "\n".join(js for _, js in lines).lower()
    check("no identifiers: no serial, no Wi-Fi name, no register dump", not any(w in blob for w in ("serial", "ssid", '"reg')))


def test_selftest():
    print("== helper self-test (address rule, packets, discovery, mqtt.conf) ==")
    r = subprocess.run([str(SELFTEST)], capture_output=True, text=True)
    check("merakiplus_mqtt self-test: ALL OK", r.returncode == 0 and "ALL OK" in r.stdout, r.stdout[-300:])


def disc_errors(doc):
    comps, s = doc.get("components", {}), json.dumps(doc)
    e = []
    if doc["device"]["identifiers"] != [f"merakiplus_{ID}"] or doc["availability_topic"] != f"{BASE}/availability":
        e.append("device")
    if not {c["platform"] for c in comps.values()} <= {"sensor", "binary_sensor", "event"} or "command_topic" in s or "cmd_t" in s:
        e.append("a platform that can control something")
    if "pressure" in s.lower():
        e.append("pressure")
    for k, c in comps.items():
        if c["state_topic"].removeprefix(BASE + "/") not in TOPICS or c["state_topic"].endswith("/full") or c["unique_id"] != f"merakiplus_{ID}_{'event' if k == 'machine_event' else k}":
            e.append(k)
        if c["platform"] != "event" and not re.search(r"default\(none\)|is not defined|else none", c["value_template"]):
            e.append(f"{k}: a missing key would keep the old value")
    if comps["machine_event"]["event_types"] != EVENTS or comps["last_shot"]["json_attributes_topic"] != f"{BASE}/shot":
        e.append("events / last shot")
    p = comps["power"]
    if (p["device_class"], p["unit_of_measurement"], p["enabled_by_default"]) != ("power", "W", False) or "power_w" not in p["value_template"]:
        e.append("power")
    return e


def test_discovery(lines):
    print("== the Home Assistant discovery document ==")
    d = tempfile.mkdtemp(prefix="mqtt_t_")
    try:
        r = subprocess.run([str(HELPER), "--discovery", str(conf(d)), of(lines, "info")[0]], capture_output=True, text=True)
        topic, doc = r.stdout.split("\n", 1)
        doc = json.loads(doc)
    finally:
        shutil.rmtree(d, ignore_errors=True)
    comps, err = doc["components"], disc_errors(doc)
    check("one document for the device; only sensors, binary sensors and an event entity, no command topic, no pressure; power in W; "
          "every template says what a missing key means", r.returncode == 0 and topic == DISC and not err, str(err))
    check("the live values (2 a second) are off by default, mains and raw values are diagnostics",
          all(c.get("enabled_by_default") is False for c in comps.values() if c["state_topic"].endswith("/live"))
          and all(comps[k].get("entity_category") == "diagnostic" for k in ("mains_v", "mains_hz", "controller_fw", "power", "pump_raw", "flow_raw")))
    dec = {}                                            # key -> the most decimals the display writes for it
    for _, js in lines:
        for k, v in re.findall(r'"(\w+)":-?\d+(?:\.(\d+))?', js):
            dec[k] = max(dec.get(k, 0), len(v))
    num = {k: c for k, c in comps.items() if "state_class" in c}
    bad = {k: c.get("suggested_display_precision") for k, c in num.items()
           if c.get("suggested_display_precision") != dec[re.search(r"value_json\.(\w+)", c["value_template"]).group(1)]}
    check("every number shows the decimals the display sends (a dose of 18.5 g is not 19 g), and nothing else has a precision",
          len(num) == 21 and not bad and not [k for k, c in comps.items() if k not in num and "suggested_display_precision" in c], str(bad))
    try:
        import jinja2
    except ImportError:
        print("  [skip] jinja2 is not installed: the templates are not rendered")
        return
    env = jinja2.Environment()

    def show(key, js):
        return env.from_string(comps[key]["value_template"]).render(value_json=json.loads(js))

    last = {t: of(lines, t)[-1] for t in TOPICS}
    closing, last["live"] = last["live"], [js for js in of(lines, "live") if '"cup_flow_gs"' in js][-1]
    ok = {k: show(k, last[c["state_topic"].removeprefix(BASE + "/")]) for k, c in comps.items() if c["platform"] != "event"}
    check("rendered with the demo's records every entity has a value", "None" not in ok.values(), str(ok))
    live = [k for k, c in comps.items() if c["state_topic"].endswith("/live")]
    check("after the closing live record all live values are unknown, not frozen", len(live) == 5 and {show(k, closing) for k in live} == {"None"})
    gone = {k: show(k, "{}") for k in ok}
    check("rendered with a record that lacks the key every entity is None, which Home Assistant shows as unknown", set(gone.values()) == {"None"}, str(gone))
    ex = {p.name: p.read_text() for p in sorted((SCHEMA / "examples").glob("shot-*.json"))}
    check("the reference shots have no ratio: after a complete reading the ratio becomes unknown, the yield follows",
          ok["shot_ratio"] == "1.97" and all(show("shot_ratio", js) == "None" and show("shot_yield", js) == str(json.loads(js)["settled_yield_g"]) for js in ex.values()))
    check("last_shot is unknown while the clock is not set", show("last_shot", '{"start_utc":"1970-01-01T00:00:00Z","clock_ok":false}') == "None"
          and show("last_shot", of(lines, "shot")[0]).endswith("Z"))


def test_e2e(lines):
    print("== helper and mock broker: connect, discovery, every topic, the end of the feed ==")
    d = tempfile.mkdtemp(prefix="mqtt_t_")
    b = MockBroker()
    h = Helper(d, conf(d, port=b.port))
    try:
        check("connects to the local broker and publishes availability 'online'", b.wait(lambda: b.pubs(f"{BASE}/availability"), 8))
        h.send(lines, gap=0.002)
        b.wait(lambda: len(b.pubs(f"{BASE}/event")) >= 8 and b.pubs(f"{BASE}/shot/full"), 10)
        time.sleep(0.5)
        con = [p for p in b.packets if p["type"] == "CONNECT"][0]
        check("CONNECT: MQTT 3.1.1, clean session, keep-alive 30 s, client id merakiplus-<id>, user and password; the last will is 'offline' (QoS 1, retained)",
              (con["proto"], con["level"], con["clean"], con["keepalive"], con["client_id"], con["user"], con.get("password")) == ("MQTT", 4, True, 30, f"merakiplus-{ID}", "merakiplus", PW)
              and (con.get("will_topic"), con.get("will_payload"), con.get("will_qos"), con.get("will_retain")) == (f"{BASE}/availability", "offline", 1, True))
        doc = json.loads(b.pubs(DISC)[-1]["payload"])
        check("discovery: retained, QoS 1, with the display's version and the controller's firmware", b.pubs(DISC)[-1]["retain"] and b.pubs(DISC)[-1]["qos"] == 1
              and not disc_errors(doc) and doc["device"]["sw_version"] == UI_VERSION and doc["device"]["hw_version"] == "controller V5.1.4")
        bad = [t for t, (q, r) in TOPICS.items() if not b.pubs(f"{BASE}/{t}") or any((p["qos"], p["retain"]) != ((1, True) if t == "live" and '"t_s"' not in p["payload"] else (q, r)) for p in b.pubs(f"{BASE}/{t}"))]
        check("every topic of §6 arrives with its QoS and retain flag (live: only the closing record is retained); no other topic is used", not bad
              and {p["topic"] for p in b.pubs()} == {f"{BASE}/{t}" for t in TOPICS} | {f"{BASE}/availability", DISC}, str(bad))
        same = [t for t in TOPICS if [p["payload"] for p in b.pubs(f"{BASE}/{t}")][-1] != of(lines, t)[-1]]
        check("payloads are the display's records byte for byte; all 8 events once and in order", not same
              and [p["payload"] for p in b.pubs(f"{BASE}/event")] == of(lines, "event"), str(same))
        types = set(b.types())
        check("packets from the helper: CONNECT, PUBLISH, PINGREQ, DISCONNECT and never SUBSCRIBE", types <= {"CONNECT", "PUBLISH", "PINGREQ", "DISCONNECT"}, str(types))
        b.wait(lambda: len(h.st()) > 2 and int(h.st()[2]) >= len(b.pubs()), 4)
        check("status file: 'mqtt1 connected <published> <dropped> <reconnects> <last publish> -'", h.st()[:2] == ["mqtt1", "connected"] and int(h.st()[2]) == len(b.pubs())
              and h.st()[3:5] == ["0", "0"], str(h.st()))
        rc = h.close()
        b.wait(lambda: b.disconnects >= 1, 5)
        av = [p["payload"] for p in b.pubs(f"{BASE}/availability")]
        check("the end of the feed (the display stopped, or MQTT was switched off): 'offline', then DISCONNECT; exit code 0",
              rc == 0 and av == ["online", "offline"] and b.disconnects == 1 and b.types()[-1] == "DISCONNECT" and h.st()[1] == "stopped", f"rc={rc} av={av}")
        blob = "".join(p.get("payload", "") for p in b.packets) + h.log.read_text() + h.status.read_text()
        check("the password is only inside CONNECT: not in a payload, the log or the status file; the log stays small", PW not in blob and h.log.stat().st_size < 8704)
    finally:
        h.close()
        b.close()
        shutil.rmtree(d, ignore_errors=True)


def three_shots(lines):
    """the demo's shot three times, as three different shots (seq 418..420, own ids)"""
    out, one = [], [(t, js) for t, js in lines if t in ("shot", "shot/full") or t == "event" and '"shot_' in js]
    sid = json.loads(of(lines, "shot")[0])["client_shot_id"]
    for k in range(3):
        out.append([(t, js.replace('"seq":418', f'"seq":{418 + k}').replace(sid, str(uuid.UUID(int=k + 1, version=4)))) for t, js in one])
    return out


def test_outage(lines):
    print("== a PUBLISH from the broker, an outage with three shots, the reconnect ==")
    d = tempfile.mkdtemp(prefix="mqtt_t_")
    b = MockBroker()
    h = Helper(d, conf(d, port=b.port))
    try:
        b.wait(lambda: b.pubs(f"{BASE}/availability"), 8)
        h.send([(t, of(lines, t)[0]) for t in ("info", "state", "recipe", "maintenance")])
        b.wait(lambda: b.pubs(f"{BASE}/maintenance"), 5)
        b.inject_publish("merakiplus/cmd", b"brew")
        ok = b.wait(lambda: b.closed >= 1, 5)
        check("a PUBLISH from the broker (a 'command', say) ends the connection: the helper takes no messages", ok and "PUBLISH" in h.log.read_text())
        ok = b.wait(lambda: len(b.pubs(f"{BASE}/maintenance")) >= 2, 10)
        check("then it reconnects and sends availability, discovery and the retained records again", ok and len(b.pubs(DISC)) >= 2
              and all(len(b.pubs(f"{BASE}/{t}")) >= 2 for t in ("availability", "info", "state", "recipe")))
        b.outage(True)
        gone = h.wait("waiting", 6)
        for shot in three_shots(lines):
            h.send(shot)
        closing = of(lines, "live")[-1]
        h.send([("live", js) for js in of(lines, "live")[1:20]] + [("live", closing)])     # the activity ends during the outage
        time.sleep(1.0)
        check("nothing reaches the broker during the outage; the status says waiting", gone and not b.pubs(f"{BASE}/event") and h.st()[1] in ("waiting", "connecting"), str(h.st()))
        b.outage(False)
        b.wait(lambda: len(b.pubs(f"{BASE}/event")) >= 9, 20)
        time.sleep(0.5)
        ev = [json.loads(p["payload"]) for p in b.pubs(f"{BASE}/event")]
        fin = [e for e in ev if e["event_type"] == "shot_finished"]
        check("three shots during the outage: all nine events arrive, in order and once", [(e["event_type"], e.get("seq")) for e in ev]
              == [x for s in (418, 419, 420) for x in (("shot_start", None), ("shot_end", s), ("shot_finished", s))], str([e["event_type"] for e in ev]))
        check("each shot_finished says on its own how good it is (complete, yield_settled, yield_settle_reason) and has its own shot id",
              all(e["complete"] is True and e["yield_settled"] is True and e["yield_settle_reason"] == "stable" for e in fin) and len({e["client_shot_id"] for e in fin}) == 3)
        for t in ("shot", "shot/full"):
            check(f"{t}: the latest of the three (420), the two before it are not sent later (catch-up is a later phase)",
                  [json.loads(p["payload"])["seq"] for p in b.pubs(f"{BASE}/{t}")] == [420])
        live = b.pubs(f"{BASE}/live")
        check("live samples of the outage are dropped; only the closing record is sent, retained, so no old value stays for a client that subscribes later",
              [p["payload"] for p in live] == [closing] and live[0]["retain"] and live[0]["qos"] == 1, str(live)[:200])
        h.send([("live", of(lines, "live")[1])])
        b.wait(lambda: len(b.pubs(f"{BASE}/live")) >= 2, 5)
        n = len(b.pubs(f"{BASE}/availability"))
        b.inject_publish("merakiplus/cmd", b"x")
        b.wait(lambda: len(b.pubs(f"{BASE}/availability")) > n, 10)
        time.sleep(0.5)
        check("a reconnect while something runs does not close the live values", len(b.pubs(f"{BASE}/live")) == 2)
        order = [p["topic"] for p in b.pubs() if p["topic"] in (f"{BASE}/shot", f"{BASE}/event")]
        check("the retained shot is there before its shot_finished", order[0] == f"{BASE}/shot")
    finally:
        h.close()
        b.close()
        shutil.rmtree(d, ignore_errors=True)


def test_refusals():
    print("== refused: a public broker, a login, a bad or disabled config ==")
    for host in ("8.8.8.8", "1.1.1.1", "2001:4860:4860::8888", "100.64.0.1"):
        d = tempfile.mkdtemp(prefix="mqtt_t_")
        h = Helper(d, conf(d, host=host))
        check(f"broker {host}: refused before any connection attempt", h.wait("not_local", 3) and "connected" not in h.log.read_text())
        h.close()
        shutil.rmtree(d, ignore_errors=True)
    d = tempfile.mkdtemp(prefix="mqtt_t_")
    b = MockBroker(connack_rc=5)
    h = Helper(d, conf(d, port=b.port))
    try:
        ok = h.wait("auth", 6)
        time.sleep(0.5)
        check("a refused login: status auth, nothing published, no fast retries", ok and not b.pubs() and b.connections == 1)
    finally:
        h.close()
        b.close()
        shutil.rmtree(d, ignore_errors=True)
    for kw, why in (({"enabled": 0}, "disabled"), ({"host": None}, "bad_host"), ({"id": "a/b"}, "bad_id"), ({"base": "x/#"}, "bad_base")):
        d = tempfile.mkdtemp(prefix="mqtt_t_")
        h = Helper(d, conf(d, **kw))
        ok, stt = h.wait("config", 3), h.st()
        check(f"config {kw}: not started ({why}); it reads the feed to its end and exits", h.close(4) == 3 and ok and stt[-1] == why, str(stt))
        shutil.rmtree(d, ignore_errors=True)


def one_shot(args, stdin="", **env):
    """a run of --find / --try: (exit code, the result file's lines)"""
    d = pathlib.Path(tempfile.mkdtemp(prefix="mqtt_t_"))
    try:
        r = subprocess.run([str(HELPER)] + args + [str(d / "result")], input=stdin, capture_output=True, text=True, timeout=20, env=dict(os.environ, **env))
        res = d / "result"
        ok = res.exists() and (res.stat().st_mode & 0o777) == 0o600 and [p.name for p in d.iterdir()] == ["result"]
        return r.returncode, res.read_text().splitlines() if ok else [], r.stdout + r.stderr
    finally:
        shutil.rmtree(d, ignore_errors=True)


SPW = " a#b = c "                                             # a password the display's keyboard can type


def disp_conf(port, pw=SPW, enabled=1, host="127.0.0.1"):
    """mqtt.conf as the display writes it"""
    return (f"# Meraki+ MQTT (docs/integrations.md §4.5) - set up on the display. Own file; never config.json.\nenabled = {enabled}\nhost = {host}\n"
            f"port = {port}\nid = {ID}\nuser = merakiplus\npass = {pw}\n")


def test_setup():
    print("== the set-up on the display: one search (--find), one login test (--try) ==")
    lo = "lo0" if sys.platform == "darwin" else "lo"
    a, b = MockBroker(auth=("merakiplus", SPW)), MockBroker()
    web, gone = socket.socket(), socket.socket()              # a device that accepts the connection and says nothing; a port that is closed
    for q in (web, gone):
        q.bind(("127.0.0.1", 0))
    web.listen(4)
    webp, gonep = web.getsockname()[1], gone.getsockname()[1]
    gone.close()
    hx = lambda s: s.encode().hex()

    def find(services, home=a.port):
        m = MdnsResponder(services)
        try:
            return one_shot(["--find", lo], MERAKIPLUS_TEST_MDNS=str(m.port), MERAKIPLUS_TEST_PORT=str(home))[:2], m.asked
        finally:
            m.close()

    try:
        (rc, r), asked = find([("ha", "Home", 8123), ("mqtt", "Broker", a.port), ("mqtt", "Workshop", b.port), ("mqtt", "Web", webp)])
        check("--find: Home Assistant and an announced broker at one address and port are one result; a second broker is another; a port that is no broker is left out",
              rc == 0 and r[0] == "find1 127.0.0.1/8 2" and sorted(r[1:]) == sorted([f"127.0.0.1 {a.port} auth ha {hx('Home')}", f"127.0.0.1 {b.port} ok - {hx('Workshop')}"]), str(r))
        check("--find asks for _mqtt._tcp and _home-assistant._tcp and nothing else", set(asked) == {"mqtt", "ha"} and len(asked) <= 6, str(asked))
        check("--find: its first contact has no login, no last will and publishes nothing; it hangs up by itself",
              a.wait(lambda: a.closed == a.connections, 3) and all(p["type"] in ("CONNECT", "DISCONNECT") and not p.get("has_password") and "user" not in p and "will_topic" not in p
                                                                 for p in a.packets + b.packets), str(a.types() + b.types()))
        (rc, r), _ = find([("ha", "Home", 8123)], home=gonep)
        check("--find: Home Assistant without a broker is kept, and says so", rc == 0 and r == ["find1 127.0.0.1/8 1", f"127.0.0.1 {gonep} refused ha {hx('Home')}"], str(r))
        n = a.connections + b.connections
        (rc, r), _ = find([])
        check("--find: nothing announced itself: no result and not one connection", rc == 0 and r == ["find1 127.0.0.1/8 0"] and a.connections + b.connections == n, str(r))
        check("--find without a network says so", one_shot(["--find", "nonet9"])[:2] == (0, ["find1 - 0"]))
        rc, r, out = one_shot(["--try"], disp_conf(a.port))
        p = [q for q in a.packets if q["type"] == "CONNECT"][-1]
        check("--try: a password with '#', '=' and spaces reaches the broker as typed; an own client id, no last will, nothing published",
              r == ["try1 ok"] and p["password"] == SPW and p["client_id"] == f"merakiplus-{ID}-try" and "will_topic" not in p and not a.pubs(), str(r))
        check("--try: a wrong password, a port without a broker and a public address are told apart; the password is in no output",
              one_shot(["--try"], disp_conf(a.port, "wrong"))[1] == ["try1 auth"] and one_shot(["--try"], disp_conf(gonep))[1] == ["try1 refused"]
              and one_shot(["--try"], disp_conf(1883, host="8.8.8.8"))[1] == ["try1 not_local"] and SPW not in out)
        off = mp.mqtt_text(dict(mp.mqtt_parse(disp_conf(a.port)), enabled="0"))        # what mqtt --disable writes, then TURN ON on the display
        d = tempfile.mkdtemp(prefix="mqtt_t_")
        (pathlib.Path(d) / "mqtt.conf").write_text(off.replace("enabled = 0", "enabled = 1"))
        h = Helper(d, pathlib.Path(d) / "mqtt.conf")
        check("a password typed on the display still works after mqtt --disable on the computer and TURN ON", "enabled = 0" in off and h.wait("connected"), str(h.st()))
        h.close()
        shutil.rmtree(d, ignore_errors=True)
    finally:
        a.close()
        b.close()
        web.close()


def test_mosquitto(lines):
    print("== a real broker (mosquitto) with a publish-only user ==")
    path = os.pathsep.join([os.environ.get("PATH", ""), "/usr/sbin", "/opt/homebrew/sbin", "/usr/local/sbin"])
    exe = {n: shutil.which(n, path=path) for n in ("mosquitto", "mosquitto_passwd", "mosquitto_sub")}
    if not all(exe.values()):
        print("  [skip] mosquitto is not installed")
        return
    d = pathlib.Path(tempfile.mkdtemp(prefix="mqtt_t_"))
    os.chmod(d, 0o755)
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    (d / "acl").write_text(f"user merakiplus\ntopic write merakiplus/#\ntopic write {DISC}\nuser reader\ntopic read #\n")
    for i, u in enumerate(("merakiplus", "reader")):
        subprocess.run([exe["mosquitto_passwd"], "-b"] + (["-c"] if not i else []) + [str(d / "pw"), u, PW], check=True, capture_output=True)
    (d / "m.conf").write_text(f"listener {port} 127.0.0.1\nallow_anonymous false\npassword_file {d}/pw\nacl_file {d}/acl\npersistence false\n")
    procs = []

    def broker():
        procs.append(subprocess.Popen([exe["mosquitto"], "-c", str(d / "m.conf")], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        time.sleep(0.7)

    def sub(*a, secs=2):
        r = subprocess.run([exe["mosquitto_sub"], "-h", "127.0.0.1", "-p", str(port), "-u", "reader", "-P", PW, "-v", "-W", str(secs)]
                           + [x for t in a for x in ("-t", t)], capture_output=True, text=True).stdout
        return dict(ln.split(" ", 1) for ln in r.splitlines())

    h = None
    try:
        broker()
        check("the display's login test: a publish-only user is accepted, a wrong password and no login are refused",
              [one_shot(["--try"], t)[1] for t in (disp_conf(port, PW), disp_conf(port, "wrong"), disp_conf(port).split("user =")[0])] == [["try1 ok"], ["try1 auth"], ["try1 auth"]])
        h = Helper(d, conf(d, port=port))
        ok = h.wait("connected")
        h.send(lines, gap=0.002)
        time.sleep(0.8)
        got = sub("merakiplus/#", "homeassistant/#")
        want = {f"{BASE}/{t}" for t, (_, r) in TOPICS.items() if r} | {f"{BASE}/availability", DISC, f"{BASE}/live"}
        check("a client that comes later finds every retained topic of §6 and the discovery document, byte for byte", ok and set(got) == want
              and got[f"{BASE}/shot"] == of(lines, "shot")[0] and got[f"{BASE}/shot/full"] == of(lines, "shot/full")[0] and got[f"{BASE}/availability"] == "online",
              str(set(got) ^ want))
        closing = of(lines, "live")[-1]
        check("live: what waits for that client is the closing record, no sample", got.get(f"{BASE}/live") == closing, str(got.get(f"{BASE}/live")))
        h.send([("live", of(lines, "live")[1])])                      # something runs when the broker goes, and has ended when it is back
        time.sleep(0.3)
        procs[-1].terminate()
        procs[-1].wait(5)
        gone = h.wait("waiting", 6)
        h.send([("live", closing)])
        for shot in three_shots(lines):
            h.send(shot)
        broker()
        ok = h.wait("connected", 25)
        time.sleep(0.8)
        got = sub("merakiplus/#", "homeassistant/#")
        check("the broker restarts and has lost everything: all retained topics are back, with the latest shot", gone and ok and set(got) == want
              and json.loads(got[f"{BASE}/shot"])["seq"] == 420, str(set(got) ^ want))
        check("an activity ended during that outage: a client that subscribes after the helper gets the closing live record", got.get(f"{BASE}/live") == closing)
        h.p.kill()
        h.p.wait()
        time.sleep(0.5)
        check("the helper dies (the machine is switched off): the broker sends the last will 'offline'", sub(f"{BASE}/availability").get(f"{BASE}/availability") == "offline")
    finally:
        if h:
            h.close()
        for p in procs:
            p.kill()
        shutil.rmtree(d, ignore_errors=True)


def test_static():
    print("== the sources: no SUBSCRIBE, no listening socket, no frame ==")
    code = re.sub(r"/\*.*?\*/", "", (ROOT / "src/merakiplus_mqtt.c").read_text(), flags=re.S)
    code = re.sub(r'"(?:\\.|[^"\\])*"', '""', code)
    defs = dict(re.findall(r"#define (P_[A-Z]+)\s+(0x[0-9A-Fa-f]+)", code))
    shipped = code[:code.rindex("#else")]                 # without the self-test, which probes every packet type on purpose
    outs = [o.strip() for o in re.findall(r"mq_out\([^,]+,\s*([^,]+),", shipped) if o.strip() != "uint8_t first"]
    check("the helper builds only CONNECT, PUBLISH, PINGREQ and DISCONNECT and never binds, listens or accepts",
          set(defs) == {"P_CONNECT", "P_CONNACK", "P_PUBLISH", "P_PUBACK", "P_PINGREQ", "P_PINGRESP", "P_DISCONNECT"} and outs
          and all(o in ("P_CONNECT", "P_PINGREQ", "P_DISCONNECT") or o.startswith("(uint8_t)(P_PUBLISH|") for o in outs)
          and not re.search(r"SUBSCRIBE|\bbind\s*\(|\blisten\s*\(|\baccept\s*\(", shipped), f"{defs} {outs}")
    ui = re.sub(r"/\*.*?\*/", "", (ROOT / "src/merakiplus.c").read_text(), flags=re.S)
    dev = BUILD / "merakiplus_mqtt"
    if dev.exists():                                      # after a full ./build.sh
        check("the device build has no test switches", b"MERAKIPLUS_TEST_" not in dev.read_bytes())
    feed = ui[ui.index("static char mq_path[256]"):ui.index("static void ui_touch(int ev")]
    check("the display's feed code queues no controller frame and opens no network socket",
          len(feed) > 20000 and not re.search(r"\bwq_push|\bact_push|\bframe_|\bconnect\s*\(|AF_INET\b", feed))


def main():
    build_missing()
    lines = feed_demo()
    test_selftest()
    test_records(lines)
    test_static()
    test_discovery(lines)
    test_e2e(lines)
    test_outage(lines)
    test_refusals()
    test_setup()
    test_mosquitto(lines)
    print(f"MQTT: {'ALL OK' if not fails else str(len(fails)) + ' FAILED'}")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
