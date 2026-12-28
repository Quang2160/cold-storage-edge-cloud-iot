"""Dịch vụ nền Edge Gateway Python (EdgeGatewayService) - Nhóm 7.

Phân việc: Nguyễn Đức Quang (24139039) - Nhánh feat/quang-edge-gateway.
Chức năng:
  - Kết nối MQTT Broker (cục bộ aMQTT hoặc broker.emqx.io khi demo Wokwi).
  - Subscribe node/+/raw, node/+/status và config (QoS 1).
  - Gọi EdgeEngine.process_telemetry() dưới khóa threading.Lock().
  - Bật/tắt còi NODE_03 ngay tại chỗ kể cả khi cloud_online=False.
  - Chuyển nóng EDGE/SERVER, đổi Deadband, giả lập mất mạng Cloud & xả bù Ring Buffer.
  - Luồng Watchdog quét mỗi 1 s phát hiện mất node theo NODE_TIMEOUT_S = 12 s.

Chạy:
  python gateway_edge.py
"""
from __future__ import annotations

import json
import threading
import time
from typing import Any, Dict

import config
from edge_engine import EdgeEngine


class EdgeGatewayService:
    def __init__(self, mode: str = "EDGE") -> None:
        self.engine = EdgeEngine(mode=mode)
        self.lock = threading.Lock()
        self.last_seen: Dict[str, float] = {}
        self.node_online: Dict[str, bool] = {}
        self._stop = threading.Event()

        self.client = config.create_mqtt_client(
            client_id=f"nhom7-edge-gw-{int(time.time())}",
            lwt_topic=f"{config.MQTT_PREFIX}/gateway/status",
            lwt_payload="offline",
            lwt_qos=1,
            lwt_retain=True,
        )
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message

    def _on_connect(self, client, userdata, flags, rc, props=None) -> None:
        print(f"[EDGE-GW] Đã kết nối Broker {config.MQTT_HOST}:{config.MQTT_PORT} (rc={rc})")
        client.publish(f"{config.MQTT_PREFIX}/gateway/status", "online", qos=1, retain=True)
        client.subscribe(config.TOPIC_RAW_ALL, qos=1)
        client.subscribe(config.TOPIC_STATUS_ALL, qos=1)
        client.subscribe(config.TOPIC_CONFIG, qos=1)

    def _publish_json(self, topic: str, payload: Dict[str, Any], qos: int = 1, retain: bool = False) -> None:
        self.client.publish(topic, json.dumps(payload, ensure_ascii=False), qos=qos, retain=retain)

    def _handle_config(self, body: str) -> None:
        try:
            cfg = json.loads(body)
        except json.JSONDecodeError:
            print(f"[EDGE-GW] Bỏ qua gói config lỗi JSON: {body}")
            return

        with self.lock:
            flushed = self.engine.set_config(
                mode=cfg.get("mode"),
                deadband_c=cfg.get("deadband_c"),
                cloud_online=cfg.get("cloud_online"),
                rules_enabled=cfg.get("rules_enabled"),
            )
            state_str = (
                f"mode={self.engine.mode} deadband={self.engine.deadband_c} "
                f"cloud_online={self.engine.cloud_online} rules={self.engine.rules_enabled}"
            )
        print(f"[EDGE-GW] Cập nhật cấu hình nóng: {state_str}")
        if flushed:
            print(f"[EDGE-GW] Khôi phục Cloud -> đồng bộ bù {len(flushed)} gói từ Ring Buffer")
            for item in flushed:
                self._publish_json(item["topic"], item["payload"], qos=1)

    def _handle_raw(self, topic: str, body: str) -> None:
        try:
            data = json.loads(body)
        except json.JSONDecodeError:
            return

        now = time.time()
        node_id = data.get("node_id") or topic.split("/")[-2]
        data["node_id"] = node_id

        with self.lock:
            self.last_seen[node_id] = now
            was_online = self.node_online.get(node_id, False)
            self.node_online[node_id] = True
            res = self.engine.process_telemetry(data, now=now)

        if not was_online:
            self.client.publish(config.topic_node_status(node_id), "online", qos=1, retain=True)

        # Ưu tiên gửi ngay lệnh bật/tắt còi tại chỗ xuống NODE_03
        for cmd in res["local_cmds"]:
            self._publish_json(cmd["topic"], cmd["payload"], qos=1)
            print(f"[EDGE-LOCAL] Phát lệnh khẩn cấp: {cmd['payload']}")

        # Gửi các gói lên Cloud (nếu cloud_online=True; nếu False đã nằm trong Ring Buffer)
        for item in res["cloud_messages"]:
            self._publish_json(item["topic"], item["payload"], qos=1)

    def _on_message(self, client, userdata, msg) -> None:
        topic = msg.topic
        body = msg.payload.decode("utf-8", errors="ignore").strip()

        if topic == config.TOPIC_CONFIG:
            self._handle_config(body)
        elif topic.endswith("/raw"):
            self._handle_raw(topic, body)
        elif topic.endswith("/status"):
            node_id = topic.split("/")[-2]
            with self.lock:
                self.node_online[node_id] = (body.lower() == "online")
                if self.node_online[node_id]:
                    self.last_seen[node_id] = time.time()

    def _watchdog_loop(self) -> None:
        """Kiểm tra mỗi 1 giây: node im lặng > NODE_TIMEOUT_S (12s) -> phát offline (retained)."""
        while not self._stop.is_set():
            now = time.time()
            timed_out = []
            with self.lock:
                for node_id, ts in list(self.last_seen.items()):
                    if self.node_online.get(node_id) and (now - ts) > config.NODE_TIMEOUT_S:
                        self.node_online[node_id] = False
                        timed_out.append(node_id)
            for node_id in timed_out:
                self.client.publish(config.topic_node_status(node_id), "offline", qos=1, retain=True)
                print(f"[WATCHDOG] {node_id} im lặng > {config.NODE_TIMEOUT_S}s -> phát offline")
            self._stop.wait(1.0)

    def start(self) -> None:
        self.client.connect(config.MQTT_HOST, config.MQTT_PORT, keepalive=config.MQTT_KEEPALIVE_S)
        self.client.loop_start()
        self._wd_thread = threading.Thread(target=self._watchdog_loop, daemon=True)
        self._wd_thread.start()

    def stop(self) -> None:
        self._stop.set()
        self.client.loop_stop()
        self.client.disconnect()


if __name__ == "__main__":
    gw = EdgeGatewayService(mode="EDGE")
    gw.start()
    print("[EDGE-GW] Đang chạy Edge Gateway (Ctrl+C để dừng)...")
    try:
        while True:
            time.sleep(1.0)
    except KeyboardInterrupt:
        gw.stop()
        print("[EDGE-GW] Đã dừng.")
