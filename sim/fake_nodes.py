"""Bộ giả lập 3 Node cảm biến (NODE_01, NODE_02, NODE_03) gửi dữ liệu qua MQTT.

Phụ trách: Phạm Như Quốc (24139041) - Hỗ trợ kiểm thử & demo cục bộ khi không mở Wokwi.
"""

from __future__ import annotations

import json
import logging
import random
import sys
import threading
import time
import uuid
from collections import deque
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import config  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("coldstorage.fake_nodes")

DEFAULT_TELEMETRY = {
    "NODE_01": (-18.0, 70.0),
    "NODE_02": (4.0, 65.0),
    "NODE_03": (5.0, 60.0),
}


class FakeNode:
    """Giả lập 1 Node ESP32 với LWT, chống trùng 8 mã id, bỏ qua lệnh sai và gửi ACK."""

    def __init__(self, node_id: str, zone: str) -> None:
        self.node_id = node_id
        self.zone = zone
        self.seq = 0
        self.recent_cmd_ids: deque[str] = deque(maxlen=8)
        self.buzzer_on = False
        self.led_on = False
        self._lock = threading.Lock()
        self._connected = threading.Event()

        lwt_payload = json.dumps({"node_id": self.node_id, "status": "offline"})
        self.client = config.create_mqtt_client(
            client_id=f"fake_{self.node_id}_{uuid.uuid4().hex[:6]}",
            lwt_topic=config.topic_node_status(self.node_id),
            lwt_payload=lwt_payload,
            lwt_qos=1,
            lwt_retain=True,
        )
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message

    def _on_connect(self, client, userdata, flags, reason_code, properties) -> None:
        if reason_code.is_failure:
            logger.error("%s kết nối Broker thất bại: %s", self.node_id, reason_code)
            return
        client.publish(
            config.topic_node_status(self.node_id),
            json.dumps({"node_id": self.node_id, "status": "online"}),
            qos=1,
            retain=True,
        )
        client.subscribe(config.topic_node_cmd(self.node_id), qos=1)
        self._connected.set()

    def _on_message(self, client, userdata, msg) -> None:
        raw_text = msg.payload.decode("utf-8", errors="replace")
        try:
            doc = json.loads(raw_text)
        except json.JSONDecodeError:
            return
        if not isinstance(doc, dict):
            return

        cmd_id = str(doc.get("id", "")).strip()
        target = str(doc.get("target", "")).strip().upper()
        action = str(doc.get("action", "")).strip().upper()
        node_id = str(doc.get("node_id", "")).strip()

        if node_id != self.node_id or not cmd_id or target not in ("BUZZER", "LED") or action not in ("ON", "OFF"):
            return

        with self._lock:
            if cmd_id in self.recent_cmd_ids:
                return
            self.recent_cmd_ids.append(cmd_id)
            if target == "BUZZER":
                self.buzzer_on = action == "ON"
            elif target == "LED":
                self.led_on = action == "ON"

        ack = {
            "node_id": self.node_id,
            "id": cmd_id,
            "target": target,
            "action": action,
            "ok": True,
        }
        client.publish(config.topic_node_ack(self.node_id), json.dumps(ack), qos=1)

    def start(self) -> None:
        host = "127.0.0.1" if config.MQTT_HOST in ("0.0.0.0", "") else config.MQTT_HOST
        self.client.connect(host, config.MQTT_PORT, keepalive=config.MQTT_KEEPALIVE_S)
        self.client.loop_start()
        if not self._connected.wait(timeout=10):
            raise RuntimeError(f"{self.node_id} kết nối MQTT timeout")

    def publish_sample(self, temp_c: float, hum_pct: float, door_open: bool | None = None) -> None:
        self.seq += 1
        pkt: dict[str, Any] = {
            "node_id": self.node_id,
            "zone": self.zone,
            "seq": self.seq,
            "temp_c": round(temp_c, 2),
            "hum_pct": round(hum_pct, 1),
        }
        if door_open is not None:
            pkt["door_open"] = door_open
        self.client.publish(config.topic_node_raw(self.node_id), json.dumps(pkt), qos=1)

    def stop(self) -> None:
        try:
            self.client.publish(
                config.topic_node_status(self.node_id),
                json.dumps({"node_id": self.node_id, "status": "offline"}),
                qos=1,
                retain=True,
            )
            self.client.loop_stop()
            self.client.disconnect()
        except Exception:
            pass


def main() -> int:
    rng = random.Random()
    nodes = [FakeNode(nid, config.NODE_ZONES[nid]) for nid in config.NODES]
    for n in nodes:
        n.start()
    logger.info("Đã khởi chạy %d Node giả lập (chu kỳ %.1fs)", len(nodes), config.TELEMETRY_PERIOD_S)

    try:
        while True:
            for n in nodes:
                base_t, base_h = DEFAULT_TELEMETRY[n.node_id]
                t_val = base_t + rng.uniform(-0.2, 0.2)
                h_val = base_h + rng.uniform(-1.0, 1.0)
                door = False if n.node_id == "NODE_03" else None
                n.publish_sample(t_val, h_val, door_open=door)
            time.sleep(config.TELEMETRY_PERIOD_S)
    except KeyboardInterrupt:
        logger.info("Đang dừng các Node giả lập...")
    finally:
        for n in nodes:
            n.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
