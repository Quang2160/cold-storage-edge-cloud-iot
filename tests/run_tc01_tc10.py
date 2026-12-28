"""Kiểm thử tự động 10 kịch bản (TC01 - TC10) cho toàn hệ thống Kho lạnh.

Phụ trách: Phạm Như Quốc (24139041) - Mục 4.2 (Kiểm thử tự động TC01-TC10, xuất CSV).

Lưu ý:
- Bộ kiểm thử cần chạy cùng Edge Gateway (`gateway_edge.py` từ nhánh `feat/quang-edge-gateway`).
- Tự khởi chạy Broker cục bộ + Edge Gateway + Cloud Server trên cổng riêng
  (MQTT_PORT=1885, HTTP_PORT=5055) để không xung đột với dịch vụ đang chạy.
"""

from __future__ import annotations

import csv
import json
import os
import random
import socket
import subprocess
import sys
import threading
import time
import uuid
from collections import deque
from pathlib import Path
from typing import Any

import paho.mqtt.client as mqtt
import requests

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

TEST_MQTT_PORT = 1885
TEST_HTTP_PORT = 5055
os.environ["MQTT_PORT"] = str(TEST_MQTT_PORT)
os.environ["HTTP_PORT"] = str(TEST_HTTP_PORT)

import config  # noqa: E402

HTTP_CONNECT_HOST = "127.0.0.1" if config.HTTP_HOST in ("0.0.0.0", "") else config.HTTP_HOST
MQTT_CONNECT_HOST = "127.0.0.1" if config.MQTT_HOST in ("0.0.0.0", "") else config.MQTT_HOST
BASE_URL = f"http://{HTTP_CONNECT_HOST}:{TEST_HTTP_PORT}"
ARTIFACTS_DIR = ROOT_DIR / "artifacts"
ARTIFACTS_DIR.mkdir(parents=True, exist_ok=True)
RESULTS_CSV = ARTIFACTS_DIR / "tc01_tc10_results.csv"


class VirtualNode:
    """Giả lập 1 Node ESP32 Wokwi với LWT, chống trùng 8 mã id và ACK."""

    def __init__(self, node_id: str, zone: str) -> None:
        self.node_id = node_id
        self.zone = zone
        self.seq = 0
        self.recent_cmd_ids: deque[str] = deque(maxlen=8)
        self.executed_cmds: list[dict[str, Any]] = []
        self.ignored_cmds: int = 0
        self.buzzer_on: bool = False
        self.connected_ev = threading.Event()
        self._lock = threading.Lock()
        self.client: mqtt.Client | None = None

    def connect(self) -> None:
        self.connected_ev.clear()
        cid = f"vnode_{self.node_id}_{uuid.uuid4().hex[:6]}"
        lwt = json.dumps({"node_id": self.node_id, "status": "offline"})
        c = config.create_mqtt_client(
            cid,
            lwt_topic=config.topic_node_status(self.node_id),
            lwt_payload=lwt,
            lwt_qos=1,
            lwt_retain=True,
        )

        def on_connect(client, userdata, flags, reason_code, properties):
            if not reason_code.is_failure:
                client.publish(
                    config.topic_node_status(self.node_id),
                    json.dumps({"node_id": self.node_id, "status": "online"}),
                    qos=1,
                    retain=True,
                )
                client.subscribe(config.topic_node_cmd(self.node_id), qos=1)
                self.connected_ev.set()

        def on_message(client, userdata, msg):
            self._handle_cmd(msg.payload.decode("utf-8", errors="replace"))

        c.on_connect = on_connect
        c.on_message = on_message
        c.connect(MQTT_CONNECT_HOST, TEST_MQTT_PORT, keepalive=config.MQTT_KEEPALIVE_S)
        c.loop_start()
        if not self.connected_ev.wait(timeout=5):
            raise RuntimeError(f"{self.node_id} kết nối MQTT timeout")
        self.client = c

    def _handle_cmd(self, raw_text: str) -> None:
        try:
            doc = json.loads(raw_text)
        except json.JSONDecodeError:
            with self._lock:
                self.ignored_cmds += 1
            return

        if not isinstance(doc, dict):
            with self._lock:
                self.ignored_cmds += 1
            return

        cmd_id = str(doc.get("id", "")).strip()
        target = str(doc.get("target", "")).strip()
        action = str(doc.get("action", "")).strip()
        node_id = str(doc.get("node_id", "")).strip()

        if node_id != self.node_id or not cmd_id or target not in ("BUZZER", "LED") or action not in ("ON", "OFF"):
            with self._lock:
                self.ignored_cmds += 1
            return

        with self._lock:
            if cmd_id in self.recent_cmd_ids:
                self.ignored_cmds += 1
                return
            self.recent_cmd_ids.append(cmd_id)
            if target == "BUZZER":
                self.buzzer_on = action == "ON"
            self.executed_cmds.append(doc)

        if self.client is not None:
            ack = {
                "node_id": self.node_id,
                "id": cmd_id,
                "target": target,
                "action": action,
                "ok": True,
            }
            self.client.publish(config.topic_node_ack(self.node_id), json.dumps(ack), qos=1)

    def publish_raw(self, temp_c: float, hum_pct: float = 65.0, door_open: bool | None = None) -> None:
        if self.client is None:
            return
        self.seq += 1
        pkt: dict[str, Any] = {
            "node_id": self.node_id,
            "zone": self.zone,
            "seq": self.seq,
            "temp_c": temp_c,
            "hum_pct": hum_pct,
        }
        if door_open is not None:
            pkt["door_open"] = door_open
        self.client.publish(config.topic_node_raw(self.node_id), json.dumps(pkt), qos=1)

    def abrupt_disconnect(self) -> None:
        """Ngắt đột ngột (không gửi DISCONNECT) để kích hoạt LWT / NODE_TIMEOUT."""
        if self.client is None:
            return
        try:
            sock = self.client.socket()
            if sock is not None:
                sock.close()
        except OSError:
            pass
        try:
            self.client.loop_stop()
        except Exception:
            pass
        self.client = None

    def clean_disconnect(self) -> None:
        if self.client is None:
            return
        try:
            self.client.loop_stop()
            self.client.disconnect()
        except Exception:
            pass
        self.client = None


def wait_for_tcp(host: str, port: int, timeout_s: float = 15.0) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1.0):
                return
        except OSError:
            time.sleep(0.2)
    raise TimeoutError(f"Cổng {host}:{port} không mở sau {timeout_s}s")


def wait_for_http(url: str, timeout_s: float = 15.0) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            r = requests.get(url, timeout=1.5)
            if r.status_code == 200:
                return
        except requests.RequestException:
            pass
        time.sleep(0.25)
    raise TimeoutError(f"HTTP {url} không sẵn sàng sau {timeout_s}s")


def run_suite() -> int:
    gw_path = ROOT_DIR / "gateway_edge.py"
    if not gw_path.exists():
        print(
            "[ERROR] Không tìm thấy gateway_edge.py ở thư mục gốc.\n"
            "Bộ kiểm thử TC01-TC10 cần chạy tích hợp cùng Edge Gateway (nhánh feat/quang-edge-gateway).\n"
            "Hãy merge hoặc lấy gateway_edge.py và edge_engine.py từ feat/quang-edge-gateway trước khi chạy."
        )
        return 2

    env = os.environ.copy()
    env["MQTT_PORT"] = str(TEST_MQTT_PORT)
    env["HTTP_PORT"] = str(TEST_HTTP_PORT)

    py = sys.executable
    procs: list[subprocess.Popen] = []
    nodes: dict[str, VirtualNode] = {}
    results: list[dict[str, Any]] = []

    def record(tc_id: str, desc: str, passed: bool, detail: str) -> None:
        status = "PASS" if passed else "FAIL"
        results.append({"tc_id": tc_id, "description": desc, "status": status, "detail": detail})
        print(f"[{status}] {tc_id}: {desc} -> {detail}")

    try:
        p_broker = subprocess.Popen(
            [py, str(ROOT_DIR / "broker" / "run_broker.py")],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        procs.append(p_broker)
        wait_for_tcp(MQTT_CONNECT_HOST, TEST_MQTT_PORT)

        p_gw = subprocess.Popen(
            [py, str(gw_path)],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        procs.append(p_gw)

        p_app = subprocess.Popen(
            [py, str(ROOT_DIR / "cloud_server" / "app.py")],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        procs.append(p_app)
        wait_for_http(f"{BASE_URL}/api/state")
        time.sleep(0.5)

        nodes = {nid: VirtualNode(nid, config.NODE_ZONES[nid]) for nid in config.NODES}
        for n in nodes.values():
            n.connect()

        # TC01: Đủ 3 node lên sóng và cập nhật /api/state <= 10s
        t0 = time.time()
        nodes["NODE_01"].publish_raw(-18.0, 70.0)
        nodes["NODE_02"].publish_raw(4.0, 65.0)
        nodes["NODE_03"].publish_raw(5.0, 60.0, door_open=False)

        ok_tc01 = False
        while time.time() - t0 <= 10.0:
            st = requests.get(f"{BASE_URL}/api/state", timeout=2).json()
            if all(st["nodes"][nid]["online"] and st["nodes"][nid]["latest"] for nid in config.NODES):
                ok_tc01 = True
                break
            time.sleep(0.2)
        record("TC01", "Đủ 3 node online <= 10s", ok_tc01, f"{time.time() - t0:.2f}s")

        # TC02: Kiểm tra cấu trúc JSON chuẩn trên /api/state & /api/telemetry
        st = requests.get(f"{BASE_URL}/api/state", timeout=2).json()
        tel = requests.get(f"{BASE_URL}/api/telemetry?limit=5", timeout=2).json()
        ok_tc02 = (
            st.get("mode") in ("EDGE", "SERVER")
            and isinstance(st.get("nodes"), dict)
            and len(tel.get("items", [])) >= 3
            and all(k in tel["items"][0] for k in ("node_id", "zone", "temp_c", "ts"))
        )
        record("TC02", "Đúng định dạng JSON chuẩn", ok_tc02, f"rows={len(tel.get('items', []))}")

        # TC03: Lệnh có mã id <= 2s & chống trùng khi gửi lại cùng id
        dup_id = f"tc03-{uuid.uuid4().hex[:8]}"
        before_exec = len(nodes["NODE_03"].executed_cmds)
        t_cmd = time.time()
        r_c1 = requests.post(
            f"{BASE_URL}/api/cmd",
            json={"node_id": "NODE_03", "target": "BUZZER", "action": "ON", "id": dup_id},
            timeout=2,
        )
        ok_first = False
        while time.time() - t_cmd <= 2.0:
            if len(nodes["NODE_03"].executed_cmds) == before_exec + 1:
                ok_first = True
                break
            time.sleep(0.05)
        lat_tc03 = (time.time() - t_cmd) * 1000.0
        requests.post(
            f"{BASE_URL}/api/cmd",
            json={"node_id": "NODE_03", "target": "BUZZER", "action": "ON", "id": dup_id},
            timeout=2,
        )
        time.sleep(0.3)
        ok_dedup = len(nodes["NODE_03"].executed_cmds) == before_exec + 1
        requests.post(f"{BASE_URL}/api/cmd", json={"node_id": "NODE_03", "target": "BUZZER", "action": "OFF"}, timeout=2)
        time.sleep(0.2)
        record("TC03", "Lệnh có id <= 2s & chống trùng", r_c1.status_code == 200 and ok_first and ok_dedup, f"{lat_tc03:.1f} ms")

        # TC04: Lệnh sai bị node bỏ qua & API sai trả HTTP 400
        ignored_before = nodes["NODE_03"].ignored_cmds
        exec_before = len(nodes["NODE_03"].executed_cmds)
        pub_bad = config.create_mqtt_client("tc04_bad_pub")
        pub_bad.connect(MQTT_CONNECT_HOST, TEST_MQTT_PORT, keepalive=5)
        pub_bad.loop_start()
        pub_bad.publish(config.topic_node_cmd("NODE_03"), "{not_json", qos=1)
        pub_bad.publish(config.topic_node_cmd("NODE_03"), json.dumps({"node_id": "NODE_03", "target": "BUZZER", "action": "BOOM"}), qos=1)
        time.sleep(0.4)
        pub_bad.loop_stop()
        pub_bad.disconnect()
        r_bad_api = requests.post(f"{BASE_URL}/api/cmd", json={"node_id": "NODE_99", "action": "ON"}, timeout=2)
        ok_tc04 = (
            nodes["NODE_03"].ignored_cmds >= ignored_before + 2
            and len(nodes["NODE_03"].executed_cmds) == exec_before
            and r_bad_api.status_code == 400
        )
        record("TC04", "Lệnh sai bị bỏ qua & API trả 400", ok_tc04, f"http={r_bad_api.status_code}")

        # TC05: Tiêm gai +48.5 °C & mẫu lẻ không báo giả
        nodes["NODE_01"].publish_raw(-18.0, 70.0)
        time.sleep(0.15)
        nodes["NODE_01"].publish_raw(48.5, 70.0)
        time.sleep(0.25)
        st5 = requests.get(f"{BASE_URL}/api/state", timeout=2).json()
        ok_tc05 = "FREEZER_OVERHEAT" not in st5.get("active_alerts", [])
        record("TC05", "Tiêm gai +48.5 °C không báo giả", ok_tc05, f"alerts={st5.get('active_alerts')}")

        # TC06: Mở cửa >= 10s + tăng nhiệt bật còi tại chỗ
        nodes["NODE_03"].buzzer_on = False
        door_temps = [5.0, 6.0, 7.2, 8.5, 9.5, 10.5, 11.5]
        for idx, dt_val in enumerate(door_temps):
            nodes["NODE_01"].publish_raw(-18.0, 70.0)
            nodes["NODE_02"].publish_raw(4.0, 65.0)
            nodes["NODE_03"].publish_raw(dt_val, 60.0, door_open=True)
            if idx < len(door_temps) - 1:
                time.sleep(2.1)
        time.sleep(0.5)
        st6 = requests.get(f"{BASE_URL}/api/state", timeout=2).json()
        ok_tc06 = nodes["NODE_03"].buzzer_on and ("DOOR_THERMAL_BREACH" in st6.get("active_alerts", []))
        for _ in range(2):
            nodes["NODE_03"].publish_raw(5.0, 60.0, door_open=False)
            time.sleep(0.2)
        record("TC06", "Mở cửa + tăng nhiệt bật còi", ok_tc06, f"buzzer={nodes['NODE_03'].buzzer_on}")

        # TC07: Dừng NODE_03 báo offline <= 15s
        t_off = time.time()
        nodes["NODE_03"].abrupt_disconnect()
        ok_tc07 = False
        while time.time() - t_off <= 15.0:
            st7 = requests.get(f"{BASE_URL}/api/state", timeout=2).json()
            if not st7["nodes"]["NODE_03"]["online"]:
                ok_tc07 = True
                break
            time.sleep(0.4)
        record("TC07", "Dừng NODE_03 báo offline <= 15s", ok_tc07, f"{time.time() - t_off:.2f}s")

        # TC08: Bật lại NODE_03 báo online <= 10s
        t_on = time.time()
        nodes["NODE_03"].connect()
        nodes["NODE_03"].publish_raw(5.0, 60.0, door_open=False)
        ok_tc08 = False
        while time.time() - t_on <= 10.0:
            st8 = requests.get(f"{BASE_URL}/api/state", timeout=2).json()
            if st8["nodes"]["NODE_03"]["online"]:
                ok_tc08 = True
                break
            time.sleep(0.25)
        record("TC08", "Bật lại NODE_03 báo online <= 10s", ok_tc08, f"{time.time() - t_on:.2f}s")

        # TC09: 20 lệnh trong điều kiện mạng yếu giả lập đạt >= 95%
        requests.post(f"{BASE_URL}/api/config", json={"rules_enabled": False}, timeout=2)
        time.sleep(0.2)
        rng = random.Random(42)
        ack_ok = 0
        for i in range(20):
            time.sleep(rng.uniform(0.02, 0.08))
            cmd_id = f"tc09-{i}"
            action = "ON" if i % 2 == 0 else "OFF"
            attempts = 2 if rng.random() < 0.15 else 1
            for _ in range(attempts):
                requests.post(
                    f"{BASE_URL}/api/cmd",
                    json={"node_id": "NODE_03", "target": "BUZZER", "action": action, "id": cmd_id},
                    timeout=2,
                )
            deadline = time.time() + 1.5
            while time.time() < deadline:
                if any(c.get("id") == cmd_id for c in nodes["NODE_03"].executed_cmds):
                    ack_ok += 1
                    break
                time.sleep(0.03)
        requests.post(f"{BASE_URL}/api/config", json={"rules_enabled": True}, timeout=2)
        rate = ack_ok / 20.0 * 100.0
        record("TC09", "20 lệnh mạng yếu đạt >= 95%", rate >= 95.0, f"{ack_ok}/20 ({rate:.1f}%)")

        # TC10: Ngắt Cloud + Zone A > -12 °C vẫn bật còi <= 5s & đồng bộ bù
        nodes["NODE_03"].buzzer_on = False
        requests.post(f"{BASE_URL}/api/config", json={"cloud_online": False}, timeout=2)
        time.sleep(0.4)
        t_emg = time.time()
        for _ in range(7):
            nodes["NODE_01"].publish_raw(-10.0, 70.0)
            time.sleep(0.2)

        ok_local_buzzer = False
        while time.time() - t_emg <= 5.0:
            if nodes["NODE_03"].buzzer_on:
                ok_local_buzzer = True
                break
            time.sleep(0.05)
        buz_time = time.time() - t_emg

        requests.post(f"{BASE_URL}/api/config", json={"cloud_online": True}, timeout=2)
        ok_sync = False
        deadline_sync = time.time() + 5.0
        while time.time() < deadline_sync:
            al = requests.get(f"{BASE_URL}/api/alerts?limit=10", timeout=2).json().get("items", [])
            if any(a.get("rule") == "FREEZER_OVERHEAT" and a.get("state") == "ACTIVE" for a in al):
                ok_sync = True
                break
            time.sleep(0.2)
        record("TC10", "Mất Cloud vẫn bật còi <= 5s & đồng bộ bù", ok_local_buzzer and ok_sync, f"buzzer={buz_time:.2f}s, sync={ok_sync}")

        with RESULTS_CSV.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=["tc_id", "description", "status", "detail"])
            writer.writeheader()
            writer.writerows(results)

        passed_cnt = sum(1 for r in results if r["status"] == "PASS")
        print(f"\nTỔNG KẾT: {passed_cnt}/{len(results)} PASS | CSV: {RESULTS_CSV}")
        return 0 if passed_cnt == len(results) else 1

    finally:
        for n in nodes.values():
            n.clean_disconnect()
        for p in reversed(procs):
            if p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    p.kill()


if __name__ == "__main__":
    raise SystemExit(run_suite())
