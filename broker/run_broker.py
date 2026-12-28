"""MQTT Broker cục bộ có xác thực tài khoản/mật khẩu (aMQTT + Argon2).

Phụ trách: Phạm Như Quốc (24139041) - Mục 2.3 (Bảo mật cơ bản) & Mục 3.3 (Broker cục bộ).
"""

from __future__ import annotations

import asyncio
import logging
import sys
from pathlib import Path

from amqtt.broker import Broker
from argon2 import PasswordHasher

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import config  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("coldstorage.broker")


class _SnapshotSubscriptions(dict):
    """Duyệt bản sao keys để tránh lỗi khi client đăng ký/hủy đồng thời trên aMQTT 0.12."""

    def __iter__(self):
        return iter(list(super().keys()))


class LocalBroker(Broker):
    """Broker aMQTT cô lập phát lại retained message theo đúng client_id đích."""

    async def _publish_session_retained_messages(self, session):
        if not isinstance(self._subscriptions, _SnapshotSubscriptions):
            self._subscriptions = _SnapshotSubscriptions(self._subscriptions)
        return await super()._publish_session_retained_messages(session)

    async def _publish_retained_messages_for_subscription(self, subscription, session):
        topic = subscription[0]
        if not any(s.client_id == session.client_id for s, _ in self._subscriptions.get(topic, [])):
            return
        return await super()._publish_retained_messages_for_subscription(subscription, session)


def write_password_file() -> tuple[Path, str]:
    """Tạo file mật khẩu hash Argon2 tại config.PASSWD_FILE."""
    user, pwd = config.get_mqtt_credentials()
    pw_file = config.PASSWD_FILE
    pw_file.parent.mkdir(parents=True, exist_ok=True)
    pw_hash = PasswordHasher().hash(pwd)
    pw_file.write_text(f"{user}:{pw_hash}\n", encoding="utf-8")
    return pw_file, user


def build_broker_config(pw_file: Path) -> dict:
    """Tạo cấu hình aMQTT: TCP listener + bắt buộc xác thực FileAuthPlugin (Argon2)."""
    bind_host = "127.0.0.1" if config.MQTT_HOST in ("0.0.0.0", "") else config.MQTT_HOST
    return {
        "listeners": {
            "default": {
                "type": "tcp",
                "bind": f"{bind_host}:{config.MQTT_PORT}",
                "max_connections": 600,
            }
        },
        "plugins": {
            "amqtt.plugins.authentication.FileAuthPlugin": {
                "password_file": str(pw_file),
            }
        },
    }


async def run() -> None:
    """Khởi chạy MQTT Broker cục bộ và giữ tiến trình chạy cho tới khi dừng."""
    pw_file, user = write_password_file()
    broker_cfg = build_broker_config(pw_file)
    broker = LocalBroker(broker_cfg)

    await broker.start()
    logger.info(
        "MQTT Broker đang lắng nghe tại %s:%s (user=%s, Argon2 auth)",
        config.MQTT_HOST,
        config.MQTT_PORT,
        user,
    )

    try:
        while True:
            await asyncio.sleep(1)
    except (asyncio.CancelledError, KeyboardInterrupt):
        logger.info("Đang dừng MQTT Broker...")
    finally:
        await broker.shutdown()
        logger.info("MQTT Broker đã dừng an toàn.")


if __name__ == "__main__":
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass
