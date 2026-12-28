"""Cloud Server Flask + luồng MQTT nền cho Hệ thống Giám sát Kho lạnh.

Phụ trách: Phạm Như Quốc (24139041) - Mục 2.3 (HTTP 400, tắt debug) & Mục 3.4 (Flask, API, CSV).
"""

from __future__ import annotations

import json
import logging
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from flask import Flask, Response, jsonify, render_template, request

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import config  # noqa: E402
from cloud_server.storage import ColdStorageDB  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("coldstorage.cloud_server")

NODE_NAMES = {
    "NODE_01": "Buồng cấp đông (Zone A)",
    "NODE_02": "Buồng mát (Zone B)",
    "NODE_03": "Khu vực cửa kho (Zone DOOR)",
}


def create_app(db_path: Path | None = None, enable_mqtt: bool = True) -> Flask:
    """Khởi tạo ứng dụng Flask cùng luồng MQTT nền (nếu bật)."""
    template_dir = Path(__file__).resolve().parent / "templates"
    app = Flask(__name__, template_folder=str(template_dir))
    db = ColdStorageDB(db_path=db_path or config.DB_PATH)

    state_lock = threading.Lock()
    runtime_state: dict[str, Any] = {
        "mode": "EDGE",
        "deadband_c": config.DEFAULT_DEADBAND_C,
        "rules_enabled": True,
        "cloud_online": True,
        "buzzer_on": False,
        "active_alerts": [],
        "node_online": {nid: False for nid in config.NODES},
        "pending_cmds": {},
    }

    mqtt_client = None

    def _handle_mqtt_message(topic: str, raw_bytes: bytes) -> None:
        raw_text = raw_bytes.decode("utf-8", errors="replace").strip()
        if not raw_text:
            return
        payload_bytes = len(raw_bytes)
        now = time.time()

        try:
            data = json.loads(raw_text)
        except json.JSONDecodeError:
            data = None

        if topic == config.TOPIC_EDGE_SUMMARY and isinstance(data, dict):
            db.insert_traffic(ts=now, mode="EDGE", topic=topic, payload_bytes=payload_bytes)
            zones = data.get("zones", {})
            with state_lock:
                runtime_state["buzzer_on"] = bool(data.get("buzzer_on", False))
                runtime_state["active_alerts"] = list(data.get("active_alerts", []))
            for zone_key, zinfo in zones.items():
                if not isinstance(zinfo, dict):
                    continue
                nid = str(zinfo.get("node_id", ""))
                if nid in config.NODES:
                    with state_lock:
                        runtime_state["node_online"][nid] = bool(zinfo.get("online", True))
                    db.insert_telemetry(
                        ts=float(data.get("ts", now)),
                        node_id=nid,
                        zone=zone_key,
                        temp_c=zinfo.get("temp_c"),
                        hum_pct=zinfo.get("hum_pct"),
                        door_open=zinfo.get("door_open"),
                        mode="EDGE",
                        source_topic=topic,
                    )

        elif topic == config.TOPIC_CLOUD_RAW and isinstance(data, dict):
            db.insert_traffic(ts=now, mode="SERVER", topic=topic, payload_bytes=payload_bytes)
            nid = str(data.get("node_id", ""))
            if nid in config.NODES:
                with state_lock:
                    runtime_state["node_online"][nid] = True
                db.insert_telemetry(
                    ts=float(data.get("ts", now)),
                    node_id=nid,
                    zone=str(data.get("zone", config.NODE_ZONES.get(nid, ""))),
                    temp_c=data.get("temp_c"),
                    hum_pct=data.get("hum_pct"),
                    door_open=data.get("door_open"),
                    mode="SERVER",
                    source_topic=topic,
                )

        elif topic == config.TOPIC_ALERT and isinstance(data, dict):
            rule = str(data.get("rule", "UNKNOWN"))
            state = str(data.get("state", "ACTIVE"))
            severity = str(data.get("severity", "WARNING"))
            source = str(data.get("source", "EDGE"))
            message = str(data.get("message", ""))
            db.insert_alert(
                ts=float(data.get("ts", now)),
                rule=rule,
                state=state,
                severity=severity,
                source=source,
                message=message,
            )
            with state_lock:
                alerts_set = set(runtime_state["active_alerts"])
                if state == "ACTIVE":
                    alerts_set.add(rule)
                elif state == "CLEARED":
                    alerts_set.discard(rule)
                runtime_state["active_alerts"] = sorted(alerts_set)

        elif topic.endswith("/status"):
            parts = topic.split("/")
            nid = str(data.get("node_id", parts[-2])) if isinstance(data, dict) else (parts[-2] if len(parts) >= 2 else "")
            if nid in config.NODES:
                status_str = str(data.get("status", "")).lower() if isinstance(data, dict) else raw_text.lower()
                with state_lock:
                    runtime_state["node_online"][nid] = status_str == "online"

        elif topic.endswith("/ack") and isinstance(data, dict):
            cmd_id = str(data.get("id", ""))
            if cmd_id:
                with state_lock:
                    pending = runtime_state["pending_cmds"].pop(cmd_id, None)
                if pending:
                    ts_sent, nid, action = pending
                    latency_ms = round((now - ts_sent) * 1000.0, 2)
                    db.insert_latency(
                        ts=now,
                        cmd_id=cmd_id,
                        node_id=nid,
                        action=action,
                        latency_ms=latency_ms,
                        status="ACK",
                    )

        elif topic == config.TOPIC_CONFIG and isinstance(data, dict):
            with state_lock:
                if "mode" in data and str(data["mode"]).upper() in ("EDGE", "SERVER"):
                    runtime_state["mode"] = str(data["mode"]).upper()
                if "deadband_c" in data:
                    runtime_state["deadband_c"] = float(data["deadband_c"])
                if "rules_enabled" in data:
                    runtime_state["rules_enabled"] = bool(data["rules_enabled"])
                if "cloud_online" in data:
                    runtime_state["cloud_online"] = bool(data["cloud_online"])

    if enable_mqtt:
        mqtt_client = config.create_mqtt_client("nhom7_cloud_server")

        def _on_connect(client, userdata, flags, reason_code, properties) -> None:
            if reason_code.is_failure:
                logger.error("Cloud Server kết nối Broker thất bại: %s", reason_code)
                return
            logger.info("Cloud Server đã kết nối Broker %s:%s", config.MQTT_HOST, config.MQTT_PORT)
            client.subscribe(
                [
                    (config.TOPIC_EDGE_SUMMARY, 1),
                    (config.TOPIC_CLOUD_RAW, 1),
                    (config.TOPIC_ALERT, 1),
                    (config.TOPIC_STATUS_ALL, 1),
                    (config.TOPIC_ACK_ALL, 1),
                    (config.TOPIC_CONFIG, 1),
                ]
            )

        def _on_message(client, userdata, msg) -> None:
            _handle_mqtt_message(msg.topic, msg.payload)

        mqtt_client.on_connect = _on_connect
        mqtt_client.on_message = _on_message
        mqtt_host = "127.0.0.1" if config.MQTT_HOST in ("0.0.0.0", "") else config.MQTT_HOST
        mqtt_client.connect(mqtt_host, config.MQTT_PORT, keepalive=config.MQTT_KEEPALIVE_S)
        mqtt_client.loop_start()

    @app.get("/")
    def index():
        if (template_dir / "index.html").exists():
            return render_template("index.html")
        return Response(
            "<h2>Cloud Server đang chạy</h2><p>Chưa có templates/index.html, hãy dùng /api/state.</p>",
            mimetype="text/html",
        )

    @app.get("/api/state")
    def api_state():
        latest = db.get_latest_telemetry()
        with state_lock:
            nodes_view = {}
            for nid in config.NODES:
                nodes_view[nid] = {
                    "zone": config.NODE_ZONES.get(nid, ""),
                    "name": NODE_NAMES.get(nid, nid),
                    "online": runtime_state["node_online"].get(nid, False),
                    "latest": latest.get(nid),
                }
            payload = {
                "mode": runtime_state["mode"],
                "deadband_c": runtime_state["deadband_c"],
                "rules_enabled": runtime_state["rules_enabled"],
                "cloud_online": runtime_state["cloud_online"],
                "buzzer_on": runtime_state["buzzer_on"],
                "active_alerts": list(runtime_state["active_alerts"]),
                "nodes": nodes_view,
            }
        return jsonify(payload)

    def _parse_limit(default: int, max_val: int) -> int | None:
        raw = request.args.get("limit")
        if raw is None:
            return default
        try:
            val = int(raw)
        except ValueError:
            return None
        if val < 1 or val > max_val:
            return None
        return val

    @app.get("/api/telemetry")
    def api_telemetry():
        limit = _parse_limit(100, 5000)
        if limit is None:
            return jsonify({"error": "Tham số limit phải là số nguyên trong khoảng 1..5000"}), 400
        return jsonify({"items": db.get_recent_telemetry(limit=limit)})

    @app.get("/api/alerts")
    def api_alerts():
        limit = _parse_limit(50, 1000)
        if limit is None:
            return jsonify({"error": "Tham số limit phải là số nguyên trong khoảng 1..1000"}), 400
        return jsonify({"items": db.get_recent_alerts(limit=limit)})

    @app.post("/api/cmd")
    def api_cmd():
        data = request.get_json(silent=True)
        if not isinstance(data, dict):
            return jsonify({"error": "Body phải là JSON hợp lệ"}), 400

        node_id = str(data.get("node_id", "")).strip()
        target = str(data.get("target", "BUZZER")).strip().upper()
        action = str(data.get("action", "")).strip().upper()

        if node_id not in config.NODES:
            return jsonify({"error": f"node_id không hợp lệ: {node_id!r}"}), 400
        if target not in ("BUZZER", "LED"):
            return jsonify({"error": f"target không hợp lệ: {target!r}"}), 400
        if action not in ("ON", "OFF"):
            return jsonify({"error": f"action không hợp lệ: {action!r} (chỉ nhận ON/OFF)"}), 400

        cmd_id = str(data.get("id") or f"web-{uuid.uuid4().hex[:10]}")
        cmd_payload = {
            "node_id": node_id,
            "target": target,
            "action": action,
            "id": cmd_id,
            "ts": time.time(),
            "source": "CLOUD_API",
        }
        with state_lock:
            runtime_state["pending_cmds"][cmd_id] = (time.time(), node_id, action)
            if target == "BUZZER" and node_id == "NODE_03":
                runtime_state["buzzer_on"] = action == "ON"

        if mqtt_client is not None:
            mqtt_client.publish(
                config.topic_node_cmd(node_id),
                json.dumps(cmd_payload, ensure_ascii=False),
                qos=1,
                retain=False,
            )

        return jsonify({"ok": True, "command": cmd_payload})

    @app.post("/api/config")
    def api_config():
        data = request.get_json(silent=True)
        if not isinstance(data, dict) or not data:
            return jsonify({"error": "Body phải là JSON khác rỗng"}), 400

        update_payload: dict[str, Any] = {}

        if "mode" in data:
            mode_val = str(data["mode"]).strip().upper()
            if mode_val not in ("EDGE", "SERVER"):
                return jsonify({"error": "mode chỉ hỗ trợ EDGE hoặc SERVER"}), 400
            update_payload["mode"] = mode_val

        if "deadband_c" in data:
            try:
                db_val = float(data["deadband_c"])
            except (TypeError, ValueError):
                return jsonify({"error": "deadband_c phải là số thực"}), 400
            if db_val < 0.0 or db_val > 10.0:
                return jsonify({"error": "deadband_c phải nằm trong khoảng 0..10 °C"}), 400
            update_payload["deadband_c"] = db_val

        if "rules_enabled" in data:
            if not isinstance(data["rules_enabled"], bool):
                return jsonify({"error": "rules_enabled phải là boolean"}), 400
            update_payload["rules_enabled"] = data["rules_enabled"]

        if "cloud_online" in data:
            if not isinstance(data["cloud_online"], bool):
                return jsonify({"error": "cloud_online phải là boolean"}), 400
            update_payload["cloud_online"] = data["cloud_online"]

        if not update_payload:
            return jsonify({"error": "Không có trường cấu hình hợp lệ nào được gửi"}), 400

        with state_lock:
            runtime_state.update(update_payload)
            snapshot = {
                "mode": runtime_state["mode"],
                "deadband_c": runtime_state["deadband_c"],
                "rules_enabled": runtime_state["rules_enabled"],
                "cloud_online": runtime_state["cloud_online"],
            }

        if mqtt_client is not None:
            mqtt_client.publish(
                config.TOPIC_CONFIG,
                json.dumps(snapshot, ensure_ascii=False),
                qos=1,
                retain=True,
            )

        return jsonify({"ok": True, "config": snapshot})

    @app.get("/api/stats")
    def api_stats():
        return jsonify(
            {
                "traffic": db.get_traffic_stats(),
                "latency": db.get_latency_stats(),
            }
        )

    @app.get("/api/export.csv")
    def api_export_csv():
        csv_data = db.export_telemetry_csv(limit=5000)
        return Response(
            csv_data,
            mimetype="text/csv; charset=utf-8",
            headers={"Content-Disposition": "attachment; filename=export.csv"},
        )

    app.extensions["coldstorage_db"] = db
    app.extensions["coldstorage_mqtt"] = mqtt_client
    return app


if __name__ == "__main__":
    flask_app = create_app(enable_mqtt=True)
    logger.info("Cloud Server đang lắng nghe tại http://%s:%s", config.HTTP_HOST, config.HTTP_PORT)
    # Tắt debug=False theo yêu cầu bảo mật cơ bản Mục 2.3
    flask_app.run(host=config.HTTP_HOST, port=config.HTTP_PORT, debug=False, use_reloader=False)
