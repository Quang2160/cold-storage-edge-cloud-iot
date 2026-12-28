"""Lõi xử lý thuật toán tại Biên (EdgeEngine) - Nhóm 7.

Phân việc: Nguyễn Đức Quang (24139039) - Nhánh feat/quang-edge-gateway.
Thiết kế tách hoàn toàn khỏi lớp truyền thông MQTT để dùng chung 1 lõi duy nhất
cho cả chế độ EDGE và chế độ SERVER nhằm đối chứng công bằng.

Pipeline 4 bước:
  1. Tiền xử lý: khử trùng seq, đếm mất gói, chặn nhiễu gai [-40, 60]°C hoặc nhảy >12°C/4s,
     lọc trung bình trượt MA(5) cho nhiệt độ (giữ nguyên tín hiệu cửa door_open).
  2. Tính chỉ số dẫn xuất (T_B - T_A, dT/dt, t_open) & chạy 5 luật CEP có vùng trễ + đếm mẫu liên tiếp.
  3. Nén lưu lượng tách nhánh bằng Deadband (so với last_pub) + Heartbeat (30s) -> edge/summary.
  4. Bộ đệm vòng Offline (Ring Buffer, deque maxlen=500) khi cloud_online=False và xả bù FIFO.
"""
from __future__ import annotations

import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Deque, Dict, List, Optional

import config

CRITICAL_RULES = {
    "DOOR_THERMAL_BREACH",
    "FREEZER_OVERHEAT",
    "DOOR_OPEN_LONG",
}


@dataclass
class NodeRuntime:
    last_seq: Optional[int] = None
    last_ts: Optional[float] = None
    last_valid_temp: Optional[float] = None
    last_valid_ts: Optional[float] = None
    ma_window: Deque[float] = field(default_factory=lambda: deque(maxlen=config.MA_WINDOW_SIZE))
    temp_filt: Optional[float] = None
    hum_pct: Optional[float] = None
    door_open: bool = False
    door_opened_at: Optional[float] = None
    prev_filt_temp: Optional[float] = None
    prev_filt_ts: Optional[float] = None
    dt_rate_cs: float = 0.0
    dup_dropped: int = 0
    lost_packets: int = 0
    outlier_dropped: int = 0


@dataclass
class RuleState:
    active: bool = False
    on_streak: int = 0
    off_streak: int = 0


class EdgeEngine:
    """Lõi xử lý kho lạnh đa vùng theo kiến trúc Edge - Cloud."""

    def __init__(
        self,
        mode: str = "EDGE",
        deadband_c: float = config.DEFAULT_DEADBAND_C,
        heartbeat_s: float = config.HEARTBEAT_INTERVAL_S,
        ring_buffer_max: int = config.RING_BUFFER_MAX,
        rules_enabled: bool = True,
    ) -> None:
        self.mode = mode.upper()
        self.deadband_c = float(deadband_c)
        self.heartbeat_s = float(heartbeat_s)
        self.cloud_online = True
        self.rules_enabled = rules_enabled

        self.nodes: Dict[str, NodeRuntime] = {n: NodeRuntime() for n in config.NODES}
        self.rules: Dict[str, RuleState] = {
            "DOOR_THERMAL_BREACH": RuleState(),
            "FREEZER_OVERHEAT": RuleState(),
            "DOOR_OPEN_LONG": RuleState(),
            "CHILLER_OUT_OF_RANGE": RuleState(),
            "ZONE_DIFF_ABNORMAL": RuleState(),
        }

        # Lưu mốc lần GỬI trước (last_pub) cho thuật toán Deadband + Heartbeat
        self.last_pub_ts: Optional[float] = None
        self.last_pub_temps: Dict[str, Optional[float]] = {n: None for n in config.NODES}
        self.last_pub_door: Optional[bool] = None

        # Trạng thái còi tại chỗ NODE_03
        self.buzzer_active: bool = False

        # Bước 4: Hàng đợi vòng đệm Offline (tối đa 500 gói)
        self.ring_buffer: Deque[Dict[str, Any]] = deque(maxlen=ring_buffer_max)
        self.peak_buffer_size: int = 0

        # Thống kê vận hành
        self.total_raw_in: int = 0
        self.total_dup_dropped: int = 0
        self.total_outlier_dropped: int = 0
        self.total_lost_packets: int = 0

    def set_config(
        self,
        mode: Optional[str] = None,
        deadband_c: Optional[float] = None,
        cloud_online: Optional[bool] = None,
        rules_enabled: Optional[bool] = None,
    ) -> List[Dict[str, Any]]:
        """Cập nhật cấu hình động; nếu Cloud vừa khôi phục thì trả về danh sách gói xả bù."""
        if mode is not None and mode.upper() in ("EDGE", "SERVER"):
            self.mode = mode.upper()
        if deadband_c is not None and float(deadband_c) > 0:
            self.deadband_c = float(deadband_c)
        if rules_enabled is not None:
            self.rules_enabled = bool(rules_enabled)

        flushed: List[Dict[str, Any]] = []
        if cloud_online is not None:
            was_offline = not self.cloud_online
            self.cloud_online = bool(cloud_online)
            if was_offline and self.cloud_online:
                flushed = self.flush_ring_buffer()
        return flushed

    def flush_ring_buffer(self) -> List[Dict[str, Any]]:
        """Xả toàn bộ các gói đệm trong Ring Buffer theo đúng thứ tự FIFO."""
        flushed: List[Dict[str, Any]] = []
        while self.ring_buffer:
            flushed.append(self.ring_buffer.popleft())
        return flushed

    def _enqueue_or_emit(
        self,
        out_cloud: List[Dict[str, Any]],
        topic: str,
        payload: Dict[str, Any],
    ) -> None:
        item = {"topic": topic, "payload": payload}
        if self.cloud_online:
            out_cloud.append(item)
        else:
            self.ring_buffer.append(item)
            if len(self.ring_buffer) > self.peak_buffer_size:
                self.peak_buffer_size = len(self.ring_buffer)

    def _update_rule(
        self,
        rule_name: str,
        trigger_cond: bool,
        clear_cond: bool,
        on_need: int,
        off_need: int,
        severity: str,
        detail: str,
        now: float,
    ) -> Optional[Dict[str, Any]]:
        """Đánh giá 1 luật có vùng trễ (hysteresis) và đếm mẫu liên tiếp."""
        st = self.rules[rule_name]
        if not st.active:
            st.off_streak = 0
            st.on_streak = st.on_streak + 1 if trigger_cond else 0
            if st.on_streak >= on_need:
                st.active = True
                st.on_streak = 0
                return {
                    "rule": rule_name,
                    "state": "ACTIVE",
                    "severity": severity,
                    "source": "EDGE" if self.mode == "EDGE" else "SERVER",
                    "detail": detail,
                    "ts": round(now, 3),
                }
        else:
            st.on_streak = 0
            st.off_streak = st.off_streak + 1 if clear_cond else 0
            if st.off_streak >= off_need:
                st.active = False
                st.off_streak = 0
                return {
                    "rule": rule_name,
                    "state": "CLEARED",
                    "severity": "INFO",
                    "source": "EDGE" if self.mode == "EDGE" else "SERVER",
                    "detail": f"Đã khắc phục {rule_name}",
                    "ts": round(now, 3),
                }
        return None

    def _evaluate_rules(self, now: float) -> List[Dict[str, Any]]:
        """Bước 2: Tính chỉ số dẫn xuất và kiểm tra 5 luật CEP đa vùng."""
        if not self.rules_enabled:
            return []

        alerts: List[Dict[str, Any]] = []
        n1 = self.nodes["NODE_01"]
        n2 = self.nodes["NODE_02"]
        n3 = self.nodes["NODE_03"]

        t_a = n1.temp_filt
        t_b = n2.temp_filt
        t_d = n3.temp_filt
        door_open = n3.door_open
        t_open = (now - n3.door_opened_at) if (door_open and n3.door_opened_at is not None) else 0.0

        # 1. DOOR_THERMAL_BREACH: mở >= 10s + (dT/dt >= 0.05 C/s hoặc T_door > 8 C), 2 mẫu; tắt khi đóng cửa 2 mẫu
        if t_d is not None:
            breach_on = door_open and (t_open >= config.DOOR_BREACH_OPEN_S) and (
                n3.dt_rate_cs >= config.DOOR_BREACH_RATE_CS or t_d > config.DOOR_BREACH_TEMP_C
            )
            breach_off = not door_open
            ev = self._update_rule(
                "DOOR_THERMAL_BREACH",
                breach_on,
                breach_off,
                on_need=2,
                off_need=2,
                severity="CRITICAL",
                detail=f"Mở cửa {t_open:.1f}s kèm tăng nhiệt (T={t_d:.1f}°C, dT/dt={n3.dt_rate_cs:.3f}°C/s)",
                now=now,
            )
            if ev:
                alerts.append(ev)

        # 2. FREEZER_OVERHEAT: Zone A > -12 C (3 mẫu); tắt khi <= -14 C (2 mẫu)
        if t_a is not None:
            ev = self._update_rule(
                "FREEZER_OVERHEAT",
                trigger_cond=(t_a > config.FREEZER_ON_C),
                clear_cond=(t_a <= config.FREEZER_OFF_C),
                on_need=3,
                off_need=2,
                severity="CRITICAL",
                detail=f"Buồng cấp đông Zone A quá nhiệt: {t_a:.2f} °C (> {config.FREEZER_ON_C} °C)",
                now=now,
            )
            if ev:
                alerts.append(ev)

        # 3. DOOR_OPEN_LONG: mở liên tục >= 30s (2 mẫu); tắt ngay khi đóng cửa (1 mẫu)
        ev = self._update_rule(
            "DOOR_OPEN_LONG",
            trigger_cond=(door_open and t_open >= config.DOOR_LONG_OPEN_S),
            clear_cond=(not door_open),
            on_need=2,
            off_need=1,
            severity="CRITICAL",
            detail=f"Cửa kho mở liên tục {t_open:.1f}s (>= {config.DOOR_LONG_OPEN_S:.0f}s)",
            now=now,
        )
        if ev:
            alerts.append(ev)

        # 4. CHILLER_OUT_OF_RANGE: Zone B ngoài [2, 6] C (3 mẫu); tắt trong [2.5, 5.5] C (2 mẫu)
        if t_b is not None:
            ev = self._update_rule(
                "CHILLER_OUT_OF_RANGE",
                trigger_cond=(t_b < config.CHILLER_ON_LOW_C or t_b > config.CHILLER_ON_HIGH_C),
                clear_cond=(config.CHILLER_OFF_LOW_C <= t_b <= config.CHILLER_OFF_HIGH_C),
                on_need=3,
                off_need=2,
                severity="WARNING",
                detail=f"Buồng mát Zone B ngoài dải 2–6 °C: {t_b:.2f} °C",
                now=now,
            )
            if ev:
                alerts.append(ev)

        # 5. ZONE_DIFF_ABNORMAL: (Zone B - Zone A) ngoài [12, 30] C (3 mẫu); tắt trong [14, 28] C (2 mẫu)
        if t_a is not None and t_b is not None:
            diff_ba = t_b - t_a
            ev = self._update_rule(
                "ZONE_DIFF_ABNORMAL",
                trigger_cond=(diff_ba < config.DIFF_ON_LOW_C or diff_ba > config.DIFF_ON_HIGH_C),
                clear_cond=(config.DIFF_OFF_LOW_C <= diff_ba <= config.DIFF_OFF_HIGH_C),
                on_need=3,
                off_need=2,
                severity="WARNING",
                detail=f"Chênh lệch Zone B - Zone A bất thường: {diff_ba:.2f} °C",
                now=now,
            )
            if ev:
                alerts.append(ev)

        return alerts

    def _should_publish_summary(self, now: float) -> bool:
        """Bước 3: Kiểm tra Deadband (so với last_pub), đổi trạng thái cửa hoặc Heartbeat 30s."""
        if self.last_pub_ts is None:
            return True
        if now - self.last_pub_ts >= self.heartbeat_s:
            return True
        curr_door = self.nodes["NODE_03"].door_open
        if self.last_pub_door is None or curr_door != self.last_pub_door:
            return True
        for nid in config.NODES:
            t_cur = self.nodes[nid].temp_filt
            t_prev = self.last_pub_temps.get(nid)
            if t_cur is not None and (t_prev is None or abs(t_cur - t_prev) >= self.deadband_c):
                return True
        return False

    def _build_summary(self, now: float) -> Dict[str, Any]:
        n1, n2, n3 = self.nodes["NODE_01"], self.nodes["NODE_02"], self.nodes["NODE_03"]
        diff_ba = (
            round(n2.temp_filt - n1.temp_filt, 2)
            if (n1.temp_filt is not None and n2.temp_filt is not None)
            else None
        )
        t_open = (
            round(now - n3.door_opened_at, 1)
            if (n3.door_open and n3.door_opened_at is not None)
            else 0.0
        )
        return {
            "ts": round(now, 3),
            "mode": self.mode,
            "deadband_c": self.deadband_c,
            "zones": {
                "A": {
                    "node_id": "NODE_01",
                    "temp_c": round(n1.temp_filt, 2) if n1.temp_filt is not None else None,
                    "hum_pct": n1.hum_pct,
                },
                "B": {
                    "node_id": "NODE_02",
                    "temp_c": round(n2.temp_filt, 2) if n2.temp_filt is not None else None,
                    "hum_pct": n2.hum_pct,
                },
                "DOOR": {
                    "node_id": "NODE_03",
                    "temp_c": round(n3.temp_filt, 2) if n3.temp_filt is not None else None,
                    "hum_pct": n3.hum_pct,
                    "door_open": n3.door_open,
                    "open_s": t_open,
                    "dt_rate_cs": round(n3.dt_rate_cs, 4),
                },
            },
            "diff_b_a": diff_ba,
            "active_alerts": [k for k, v in self.rules.items() if v.active],
            "stats": {
                "dup_dropped": self.total_dup_dropped,
                "outlier_dropped": self.total_outlier_dropped,
                "lost_packets": self.total_lost_packets,
                "buffered": len(self.ring_buffer),
            },
        }

    def process_telemetry(
        self,
        msg: Dict[str, Any],
        now: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Xử lý 1 bản tin raw từ 1 trong 3 Node.

        Trả về dict gồm:
          - dropped: lý do bỏ qua ('duplicate' | 'outlier' | 'invalid' | None)
          - local_cmds: danh sách lệnh bật/tắt còi gửi ngay xuống NODE_03
          - cloud_messages: danh sách {topic, payload} cần gửi lên Cloud (khi online)
          - alerts: danh sách sự kiện cảnh báo phát sinh ở mẫu này
          - proc_ms: thời gian xử lý lõi tại Biên (ms)
        """
        t_start = time.perf_counter()
        now = time.time() if now is None else float(now)
        self.total_raw_in += 1

        node_id = msg.get("node_id")
        if node_id not in self.nodes:
            return {"dropped": "invalid", "local_cmds": [], "cloud_messages": [], "alerts": [], "proc_ms": 0.0}

        rt = self.nodes[node_id]
        seq = msg.get("seq")
        temp_raw = msg.get("temp_c")
        hum_raw = msg.get("hum_pct")

        if seq is None or temp_raw is None:
            return {"dropped": "invalid", "local_cmds": [], "cloud_messages": [], "alerts": [], "proc_ms": 0.0}

        seq = int(seq)
        temp_raw = float(temp_raw)

        # Chế độ SERVER: chuyển tiếp dữ liệu thô lên Cloud (khi online) để đối chứng
        if self.mode == "SERVER":
            cloud_msgs: List[Dict[str, Any]] = []
            raw_fwd = dict(msg)
            raw_fwd["ts"] = round(now, 3)
            raw_fwd["mode"] = "SERVER"
            if self.cloud_online:
                cloud_msgs.append({"topic": config.TOPIC_CLOUD_RAW, "payload": raw_fwd})
            proc_ms = (time.perf_counter() - t_start) * 1000.0
            return {
                "dropped": None,
                "local_cmds": [],
                "cloud_messages": cloud_msgs,
                "alerts": [],
                "proc_ms": proc_ms,
            }

        # --- BƯỚC 1: KHỬ TRÙNG LẶP & ĐẾM MẤT GÓI THEO SEQ ---
        if rt.last_seq is not None:
            if seq <= rt.last_seq:
                rt.dup_dropped += 1
                self.total_dup_dropped += 1
                return {
                    "dropped": "duplicate",
                    "local_cmds": [],
                    "cloud_messages": [],
                    "alerts": [],
                    "proc_ms": (time.perf_counter() - t_start) * 1000.0,
                }
            if seq > rt.last_seq + 1:
                lost = seq - rt.last_seq - 1
                rt.lost_packets += lost
                self.total_lost_packets += lost
        rt.last_seq = seq
        rt.last_ts = now

        # --- BƯỚC 1B: CHẶN NHIỄU GAI (OUTLIER REJECTION) ---
        if temp_raw < config.TEMP_PHYS_MIN_C or temp_raw > config.TEMP_PHYS_MAX_C:
            rt.outlier_dropped += 1
            self.total_outlier_dropped += 1
            return {
                "dropped": "outlier",
                "local_cmds": [],
                "cloud_messages": [],
                "alerts": [],
                "proc_ms": (time.perf_counter() - t_start) * 1000.0,
            }
        if (
            rt.last_valid_temp is not None
            and rt.last_valid_ts is not None
            and (now - rt.last_valid_ts) <= config.SPIKE_WINDOW_S
            and abs(temp_raw - rt.last_valid_temp) > config.SPIKE_DELTA_C
        ):
            rt.outlier_dropped += 1
            self.total_outlier_dropped += 1
            return {
                "dropped": "outlier",
                "local_cmds": [],
                "cloud_messages": [],
                "alerts": [],
                "proc_ms": (time.perf_counter() - t_start) * 1000.0,
            }

        rt.last_valid_temp = temp_raw
        rt.last_valid_ts = now
        if hum_raw is not None and 0.0 <= float(hum_raw) <= 100.0:
            rt.hum_pct = round(float(hum_raw), 1)

        # --- BƯỚC 1C: LỌC TRUNG BÌNH TRƯỢT MA(5) & GIỮ NGUYÊN CỬA ---
        rt.ma_window.append(temp_raw)
        new_filt = sum(rt.ma_window) / len(rt.ma_window)

        if rt.prev_filt_temp is not None and rt.prev_filt_ts is not None and now > rt.prev_filt_ts:
            rt.dt_rate_cs = (new_filt - rt.prev_filt_temp) / (now - rt.prev_filt_ts)
        else:
            rt.dt_rate_cs = 0.0

        rt.prev_filt_temp = rt.temp_filt if rt.temp_filt is not None else new_filt
        rt.prev_filt_ts = now - config.TELEMETRY_PERIOD_S if rt.prev_filt_ts is None else now
        rt.temp_filt = new_filt

        if node_id == "NODE_03" and "door_open" in msg:
            door_now = bool(msg["door_open"])
            if door_now and not rt.door_open:
                rt.door_opened_at = now
            elif not door_now:
                rt.door_opened_at = None
            rt.door_open = door_now

        # --- BƯỚC 2 (NHÁNH A): CHẠY 5 LUẬT CEP TRỰC TIẾP & BẬT CÒI TẠI CHỖ ---
        alerts = self._evaluate_rules(now)
        local_cmds: List[Dict[str, Any]] = []
        cloud_msgs = []

        for al in alerts:
            self._enqueue_or_emit(cloud_msgs, config.TOPIC_ALERT, al)

        need_buzzer = any(self.rules[r].active for r in CRITICAL_RULES)
        if need_buzzer != self.buzzer_active:
            self.buzzer_active = need_buzzer
            local_cmds.append(
                {
                    "topic": config.topic_node_cmd("NODE_03"),
                    "payload": {
                        "node_id": "NODE_03",
                        "target": "BUZZER",
                        "action": "ON" if need_buzzer else "OFF",
                        "id": f"edge-{uuid.uuid4().hex[:10]}",
                        "ts": round(now, 3),
                        "source": "EDGE_LOCAL",
                    },
                }
            )

        # --- BƯỚC 3 (NHÁNH B): NÉN LƯU LƯỢNG DEADBAND + HEARTBEAT ---
        if self._should_publish_summary(now):
            summary = self._build_summary(now)
            self._enqueue_or_emit(cloud_msgs, config.TOPIC_EDGE_SUMMARY, summary)
            self.last_pub_ts = now
            self.last_pub_door = self.nodes["NODE_03"].door_open
            for nid in config.NODES:
                self.last_pub_temps[nid] = self.nodes[nid].temp_filt

        proc_ms = (time.perf_counter() - t_start) * 1000.0
        return {
            "dropped": None,
            "local_cmds": local_cmds,
            "cloud_messages": cloud_msgs,
            "alerts": alerts,
            "proc_ms": proc_ms,
        }
