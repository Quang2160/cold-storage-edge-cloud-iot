"""Cấu hình dùng chung cho toàn bộ hệ thống Giám sát Kho lạnh Đa vùng (Nhóm 7).

Mọi module (Broker cục bộ, Edge Gateway, Cloud Server, Bộ kiểm thử) đều đọc
thông số từ file này để đảm bảo thống nhất 100% Topic MQTT, thời gian chờ
và thông tin xác thực (không ghi cứng mật khẩu trong mã nguồn).
"""
from __future__ import annotations

import os
import secrets
from pathlib import Path
from typing import Any, Optional

# --- Thư mục dự án & lưu trữ cục bộ ---
BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
DATA_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = DATA_DIR / "cold_storage.db"
SECRET_FILE = DATA_DIR / ".mqtt_secret"
PASSWD_FILE = DATA_DIR / "broker_passwords"

# --- Tham số mạng & Broker ---
# Cục bộ: 127.0.0.1:1883 (aMQTT xác thực Argon2).
# Khi demo trực tiếp với Wokwi trên Internet: đặt biến môi trường MQTT_HOST=broker.emqx.io
MQTT_HOST = os.getenv("MQTT_HOST", "127.0.0.1")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
HTTP_HOST = os.getenv("HTTP_HOST", "0.0.0.0")
HTTP_PORT = int(os.getenv("HTTP_PORT", "5000"))


def get_mqtt_credentials() -> tuple[str, str]:
    """Đọc MQTT_USER / MQTT_PASS từ biến môi trường; nếu chưa có và đang dùng
    broker cục bộ thì tự sinh khóa bí mật cục bộ lưu vào data/.mqtt_secret."""
    user = os.getenv("MQTT_USER", "").strip()
    pwd = os.getenv("MQTT_PASS", "").strip()
    if user and pwd:
        return user, pwd

    if MQTT_HOST not in ("127.0.0.1", "localhost"):
        # Broker công cộng (broker.emqx.io) cho phép kết nối không mật khẩu khi demo Wokwi
        return user, pwd

    if SECRET_FILE.exists():
        lines = SECRET_FILE.read_text(encoding="utf-8").strip().splitlines()
        if len(lines) >= 2:
            return lines[0].strip(), lines[1].strip()

    gen_user = "nhom7_coldstorage"
    gen_pass = secrets.token_urlsafe(16)
    SECRET_FILE.write_text(f"{gen_user}\n{gen_pass}\n", encoding="utf-8")
    return gen_user, gen_pass


# --- Cây Topic MQTT chuẩn (Gốc: hcmute/iot/24139043/coldstorage) ---
MQTT_PREFIX = os.getenv("MQTT_PREFIX", "hcmute/iot/24139043/coldstorage")

NODES = ("NODE_01", "NODE_02", "NODE_03")
NODE_ZONES = {
    "NODE_01": "A",      # Buồng cấp đông (-20..-15 C, nguy hiểm > -12 C)
    "NODE_02": "B",      # Buồng mát (2..6 C)
    "NODE_03": "DOOR",   # Khu vực cửa kho (< 8 C) + Còi/LED
}


def topic_node_raw(node_id: str) -> str:
    return f"{MQTT_PREFIX}/node/{node_id}/raw"


def topic_node_status(node_id: str) -> str:
    return f"{MQTT_PREFIX}/node/{node_id}/status"


def topic_node_cmd(node_id: str) -> str:
    return f"{MQTT_PREFIX}/node/{node_id}/cmd"


def topic_node_ack(node_id: str) -> str:
    return f"{MQTT_PREFIX}/node/{node_id}/ack"


TOPIC_RAW_ALL = f"{MQTT_PREFIX}/node/+/raw"
TOPIC_STATUS_ALL = f"{MQTT_PREFIX}/node/+/status"
TOPIC_CMD_ALL = f"{MQTT_PREFIX}/node/+/cmd"
TOPIC_ACK_ALL = f"{MQTT_PREFIX}/node/+/ack"
TOPIC_EDGE_SUMMARY = f"{MQTT_PREFIX}/edge/summary"
TOPIC_ALERT = f"{MQTT_PREFIX}/alert"
TOPIC_CLOUD_RAW = f"{MQTT_PREFIX}/cloud/raw"
TOPIC_CONFIG = f"{MQTT_PREFIX}/config"

# --- Thông số thời gian & ngưỡng thuật toán ---
TELEMETRY_PERIOD_S = 2.0      # Chu kỳ gửi mẫu của 3 Node (giây)
MQTT_KEEPALIVE_S = 10         # Keepalive MQTT -> LWT tối đa 1,5 * 10 = 15 s
NODE_TIMEOUT_S = 12.0         # Watchdog tại Edge Gateway phát hiện mất node <= 12 s
HEARTBEAT_INTERVAL_S = 30.0   # Chu kỳ nhịp tim gửi tổng hợp khi nhiệt độ đứng yên
DEFAULT_DEADBAND_C = 0.5      # Ngưỡng Deadband mặc định (khớp sai số ±0,5 C DHT22)
MA_WINDOW_SIZE = 5            # Cửa sổ lọc trung bình trượt MA(5)
RING_BUFFER_MAX = 500         # Giới hạn hàng đợi vòng đệm Offline (tối đa 500 gói)

# --- Ngưỡng chặn nhiễu gai (Outlier Rejection) ---
TEMP_PHYS_MIN_C = -40.0
TEMP_PHYS_MAX_C = 60.0
SPIKE_DELTA_C = 12.0          # Nhảy đột ngột > 12 C trong 4 giây -> nhiễu gai
SPIKE_WINDOW_S = 4.0

# --- Ngưỡng 5 luật CEP có vùng trễ (Hysteresis) ---
# 1. DOOR_THERMAL_BREACH (Khẩn cấp, bật còi): mở >= 10s + (dT/dt >= 0.05 C/s hoặc T > 8 C), 2 mẫu; tắt khi đóng cửa 2 mẫu
DOOR_BREACH_OPEN_S = 10.0
DOOR_BREACH_RATE_CS = 0.05
DOOR_BREACH_TEMP_C = 8.0

# 2. FREEZER_OVERHEAT (Khẩn cấp, bật còi): Zone A > -12 C (3 mẫu); tắt khi <= -14 C (2 mẫu)
FREEZER_ON_C = -12.0
FREEZER_OFF_C = -14.0

# 3. DOOR_OPEN_LONG (Khẩn cấp, bật còi): mở liên tục >= 30s (2 mẫu); tắt ngay khi đóng cửa
DOOR_LONG_OPEN_S = 30.0

# 4. CHILLER_OUT_OF_RANGE (Cảnh báo): Zone B ngoài [2, 6] C (3 mẫu); tắt khi trong [2.5, 5.5] C (2 mẫu)
CHILLER_ON_LOW_C = 2.0
CHILLER_ON_HIGH_C = 6.0
CHILLER_OFF_LOW_C = 2.5
CHILLER_OFF_HIGH_C = 5.5

# 5. ZONE_DIFF_ABNORMAL (Cảnh báo): (Zone B - Zone A) ngoài [12, 30] C (3 mẫu); tắt trong [14, 28] C (2 mẫu)
DIFF_ON_LOW_C = 12.0
DIFF_ON_HIGH_C = 30.0
DIFF_OFF_LOW_C = 14.0
DIFF_OFF_HIGH_C = 28.0


def create_mqtt_client(
    client_id: str,
    lwt_topic: Optional[str] = None,
    lwt_payload: str = "offline",
    lwt_qos: int = 1,
    lwt_retain: bool = True,
) -> Any:
    """Khởi tạo Paho MQTT v2 client gắn sẵn tài khoản xác thực và LWT (nếu có)."""
    import paho.mqtt.client as mqtt

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=client_id,
        protocol=mqtt.MQTTv311,
    )
    user, pwd = get_mqtt_credentials()
    if user:
        client.username_pw_set(user, pwd)
    if lwt_topic:
        client.will_set(lwt_topic, payload=lwt_payload, qos=lwt_qos, retain=lwt_retain)
    return client
