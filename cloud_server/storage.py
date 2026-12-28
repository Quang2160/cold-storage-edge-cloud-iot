"""Lớp lưu trữ SQLite an toàn đa luồng & xuất CSV cho Cloud Server.

Phụ trách: Phạm Như Quốc (24139041) - Mục 2.3 (chống SQL Injection) & Mục 3.4 (SQLite, xuất CSV).
"""

from __future__ import annotations

import csv
import io
import sqlite3
import sys
import threading
import time
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import config  # noqa: E402


class ColdStorageDB:
    """Quản lý cơ sở dữ liệu SQLite (4 bảng: telemetry, alerts, traffic_log, latency_log)."""

    def __init__(self, db_path: Path = config.DB_PATH) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        """Khởi tạo 4 bảng dữ liệu chuẩn theo Outline Mục 3.4."""
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("PRAGMA journal_mode=WAL;")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS telemetry (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL NOT NULL,
                    node_id TEXT NOT NULL,
                    zone TEXT NOT NULL,
                    temp_c REAL,
                    hum_pct REAL,
                    door_open INTEGER,
                    mode TEXT NOT NULL,
                    source_topic TEXT NOT NULL
                );
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS alerts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL NOT NULL,
                    rule TEXT NOT NULL,
                    state TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    source TEXT NOT NULL,
                    message TEXT NOT NULL
                );
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS traffic_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL NOT NULL,
                    mode TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    payload_bytes INTEGER NOT NULL
                );
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS latency_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL NOT NULL,
                    cmd_id TEXT NOT NULL,
                    node_id TEXT NOT NULL,
                    action TEXT NOT NULL,
                    latency_ms REAL,
                    status TEXT NOT NULL
                );
                """
            )
            cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_telemetry_node_ts ON telemetry(node_id, ts DESC);"
            )
            cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_alerts_ts ON alerts(ts DESC);"
            )
            self._conn.commit()

    def insert_telemetry(
        self,
        *,
        ts: float | None = None,
        node_id: str,
        zone: str,
        temp_c: float | None,
        hum_pct: float | None = None,
        door_open: bool | None = None,
        mode: str = "EDGE",
        source_topic: str = "",
    ) -> None:
        """Ghi 1 bản ghi nhiệt độ/độ ẩm/cửa (dùng tham số ? chống SQL Injection)."""
        now_ts = float(ts if ts is not None else time.time())
        door_val = None if door_open is None else (1 if door_open else 0)
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO telemetry (ts, node_id, zone, temp_c, hum_pct, door_open, mode, source_topic)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (now_ts, node_id, zone, temp_c, hum_pct, door_val, mode, source_topic),
            )
            self._conn.commit()

    def insert_alert(
        self,
        *,
        ts: float | None = None,
        rule: str,
        state: str,
        severity: str,
        source: str,
        message: str,
    ) -> None:
        """Ghi 1 sự kiện cảnh báo vào bảng alerts."""
        now_ts = float(ts if ts is not None else time.time())
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO alerts (ts, rule, state, severity, source, message)
                VALUES (?, ?, ?, ?, ?, ?);
                """,
                (now_ts, rule, state, severity, source, message),
            )
            self._conn.commit()

    def insert_traffic(
        self,
        *,
        ts: float | None = None,
        mode: str,
        topic: str,
        payload_bytes: int,
    ) -> None:
        """Ghi nhận số byte mỗi gói tin nhận được ở Cloud để so sánh EDGE vs SERVER."""
        now_ts = float(ts if ts is not None else time.time())
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO traffic_log (ts, mode, topic, payload_bytes)
                VALUES (?, ?, ?, ?);
                """,
                (now_ts, mode, topic, int(payload_bytes)),
            )
            self._conn.commit()

    def insert_latency(
        self,
        *,
        ts: float | None = None,
        cmd_id: str,
        node_id: str,
        action: str,
        latency_ms: float | None,
        status: str,
    ) -> None:
        """Ghi nhận độ trễ thực thi lệnh điều khiển (ms) và trạng thái ACK/TIMEOUT."""
        now_ts = float(ts if ts is not None else time.time())
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO latency_log (ts, cmd_id, node_id, action, latency_ms, status)
                VALUES (?, ?, ?, ?, ?, ?);
                """,
                (now_ts, cmd_id, node_id, action, latency_ms, status),
            )
            self._conn.commit()

    def get_latest_telemetry(self) -> dict[str, dict[str, Any]]:
        """Lấy bản ghi mới nhất cho từng Node trong danh sách config.NODES."""
        result: dict[str, dict[str, Any]] = {}
        with self._lock:
            for nid in config.NODES:
                row = self._conn.execute(
                    """
                    SELECT ts, node_id, zone, temp_c, hum_pct, door_open, mode, source_topic
                    FROM telemetry
                    WHERE node_id = ?
                    ORDER BY ts DESC, id DESC
                    LIMIT 1;
                    """,
                    (nid,),
                ).fetchone()
                if row is not None:
                    result[nid] = dict(row)
        return result

    def get_recent_telemetry(self, limit: int = 100) -> list[dict[str, Any]]:
        """Lấy danh sách các bản ghi telemetry gần nhất."""
        safe_limit = max(1, min(int(limit), 5000))
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT id, ts, node_id, zone, temp_c, hum_pct, door_open, mode, source_topic
                FROM telemetry
                ORDER BY ts DESC, id DESC
                LIMIT ?;
                """,
                (safe_limit,),
            ).fetchall()
        return [dict(r) for r in rows]

    def get_recent_alerts(self, limit: int = 50) -> list[dict[str, Any]]:
        """Lấy danh sách cảnh báo gần nhất."""
        safe_limit = max(1, min(int(limit), 1000))
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT id, ts, rule, state, severity, source, message
                FROM alerts
                ORDER BY ts DESC, id DESC
                LIMIT ?;
                """,
                (safe_limit,),
            ).fetchall()
        return [dict(r) for r in rows]

    def get_traffic_stats(self) -> dict[str, dict[str, Any]]:
        """Thống kê tổng số gói và tổng byte theo từng chế độ (EDGE / SERVER)."""
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT mode, COUNT(*) AS packet_count, COALESCE(SUM(payload_bytes), 0) AS total_bytes
                FROM traffic_log
                GROUP BY mode;
                """
            ).fetchall()
        return {
            r["mode"]: {
                "packet_count": int(r["packet_count"]),
                "total_bytes": int(r["total_bytes"]),
            }
            for r in rows
        }

    def get_latency_stats(self) -> dict[str, Any]:
        """Thống kê độ trễ lệnh trung bình, max và tỉ lệ thành công."""
        with self._lock:
            row = self._conn.execute(
                """
                SELECT
                    COUNT(*) AS total_cmds,
                    SUM(CASE WHEN status = 'ACK' THEN 1 ELSE 0 END) AS ack_count,
                    AVG(CASE WHEN status = 'ACK' THEN latency_ms END) AS avg_ms,
                    MAX(CASE WHEN status = 'ACK' THEN latency_ms END) AS max_ms
                FROM latency_log;
                """
            ).fetchone()
        return {
            "total_cmds": int(row["total_cmds"] or 0),
            "ack_count": int(row["ack_count"] or 0),
            "avg_ms": round(float(row["avg_ms"]), 2) if row["avg_ms"] is not None else None,
            "max_ms": round(float(row["max_ms"]), 2) if row["max_ms"] is not None else None,
        }

    def export_telemetry_csv(self, limit: int = 5000) -> str:
        """Xuất lịch sử telemetry ra chuỗi CSV chuẩn để tải về hoặc mở trên Excel."""
        rows = self.get_recent_telemetry(limit=limit)
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(
            ["id", "ts", "node_id", "zone", "temp_c", "hum_pct", "door_open", "mode", "source_topic"]
        )
        for r in rows:
            writer.writerow(
                [
                    r["id"],
                    r["ts"],
                    r["node_id"],
                    r["zone"],
                    r["temp_c"],
                    r["hum_pct"],
                    r["door_open"],
                    r["mode"],
                    r["source_topic"],
                ]
            )
        return buf.getvalue()

    def close(self) -> None:
        """Đóng kết nối SQLite an toàn."""
        with self._lock:
            self._conn.close()
