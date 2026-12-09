import sys, re, csv, json, time, datetime, threading
import paho.mqtt.client as mqtt

HOST = sys.argv[1] if len(sys.argv) > 1 else "localhost"
BASE = "guard"
STAMP = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")


def now_str():
    return datetime.datetime.now().strftime("%H:%M:%S.%f")[:-3]


def opener(name, header):
    f = open(f"mqtt_{name}_{STAMP}.csv", "w", newline="")
    w = csv.writer(f)
    w.writerow(header)
    return f, w


STATE_COLS = ["pc_time", "pc_epoch", "t_ms", "zone", "z2450", "z2412", "zpir", "near_mm", "n2450",
              "t1_x", "t1_y", "t1_v", "t2_x", "t2_y", "t2_v", "t3_x", "t3_y", "t3_v",
              "ld2412_state", "ld2412_move_cm", "ld2412_still_cm", "ld2412_out", "pir", "lux",
              "warn_mm", "danger_mm", "muted", "marker", "f2450", "f2412", "rssi"]
f_state, w_state = opener("state", STATE_COLS)
f_event, w_event = opener("events", ["pc_time", "pc_epoch", "t_ms", "from", "to", "near_mm", "z2450", "z2412", "zpir"])
f_ping, w_ping = opener("pings", ["pc_time", "seq", "rtt_ms"])
f_note, w_note = opener("notes", ["pc_time", "pc_epoch", "note"])
f_stat, w_stat = opener("status", ["pc_time", "pc_epoch", "status"])

lock = threading.Lock()
counts = {"state": 0, "event": 0}
pending = {}
last_state = [0.0]


def on_connect(client, userdata, *args):
    client.subscribe(f"{BASE}/#")
    print(f"[{now_str()}] connected to broker {HOST}")


def on_message(client, userdata, msg):
    t = time.time()
    topic = msg.topic.split("/", 1)[-1]
    text = msg.payload.decode(errors="ignore")
    with lock:
        if topic == "state":
            try:
                d = json.loads(text)
            except ValueError:
                return
            tg = d.get("targets", []) + [{}] * 3
            l12 = d.get("ld2412", {})
            row = [now_str(), f"{t:.3f}", d.get("t"), d.get("zone"), d.get("z2450"), d.get("z2412"),
                   d.get("zpir"), d.get("near_mm"), d.get("n2450")]
            for i in range(3):
                row += [tg[i].get("x", ""), tg[i].get("y", ""), tg[i].get("v", "")]
            row += [l12.get("state"), l12.get("move_cm"), l12.get("still_cm"), l12.get("out"),
                    d.get("pir"), d.get("lux"), d.get("warn_mm"), d.get("danger_mm"),
                    int(bool(d.get("muted"))), d.get("marker"), d.get("f2450"), d.get("f2412"), d.get("rssi")]
            w_state.writerow(row)
            counts["state"] += 1
            last_state[0] = t
        elif topic == "event":
            try:
                d = json.loads(text)
            except ValueError:
                return
            w_event.writerow([now_str(), f"{t:.3f}", d.get("t"), d.get("from"), d.get("to"),
                              d.get("near_mm"), d.get("z2450"), d.get("z2412"), d.get("zpir")])
            f_event.flush()
            counts["event"] += 1
            names = ["CLEAR", "WARNING", "DANGER", "FAULT"]
            to = d.get("to", 0)
            print(f"[{now_str()}] zone -> {names[to] if 0 <= to < 4 else to}  (nearest {d.get('near_mm')} mm)")
        elif topic == "pong":
            parts = text.split()
            if len(parts) == 3 and parts[1] == "log":
                sent = pending.pop(parts[2], None)
                if sent is not None:
                    w_ping.writerow([now_str(), parts[2], f"{(time.perf_counter() - sent) * 1000:.1f}"])
        elif topic == "status":
            w_stat.writerow([now_str(), f"{t:.3f}", text])
            f_stat.flush()
            print(f"[{now_str()}] ESP32 is {text}")


try:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"guard-logger-{STAMP}")
except AttributeError:
    client = mqtt.Client(client_id=f"guard-logger-{STAMP}")
client.on_connect = on_connect
client.on_message = on_message
client.reconnect_delay_set(min_delay=1, max_delay=2)
client.connect(HOST, 1883, keepalive=10)
client.loop_start()


def typing():
    while True:
        try:
            text = input().strip()
        except EOFError:
            return
        if not text:
            continue
        if text in ("m", "b", "s") or re.fullmatch(r"[wd]\d+", text):
            client.publish(f"{BASE}/cmd", text)
            print(f"  -> sent command '{text}'")
        else:
            with lock:
                w_note.writerow([now_str(), f"{time.time():.3f}", text])
                f_note.flush()
            client.publish(f"{BASE}/cmd", "m")
            print(f"  -> NOTE saved + marker sent: {text}")


threading.Thread(target=typing, daemon=True).start()
print(f"Logging MQTT from {HOST} to mqtt_*_{STAMP}.csv   (Ctrl+C to stop)")

seq = 0
try:
    while True:
        time.sleep(2)
        seq += 1
        with lock:
            pending[str(seq)] = time.perf_counter()
            for k in [k for k in pending if int(k) < seq - 10]:
                pending.pop(k)
            for f in (f_state, f_ping):
                f.flush()
        client.publish(f"{BASE}/cmd", f"ping log {seq}")
        age = time.time() - last_state[0] if last_state[0] else None
        if seq % 5 == 0:
            gap = f"last state {age:.1f} s ago" if age is not None else "no state received yet"
            print(f"  {counts['state']} states, {counts['event']} zone changes | {gap}")
except KeyboardInterrupt:
    pass

client.loop_stop()
client.disconnect()
for f in (f_state, f_event, f_ping, f_note, f_stat):
    f.close()
print(f"Saved {counts['state']} states and {counts['event']} zone changes (files mqtt_*_{STAMP}.csv)")


