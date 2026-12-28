"""Unit tests kiểm chứng toàn bộ thuật toán lõi EdgeEngine (Nguyễn Đức Quang)."""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from edge_engine import EdgeEngine


class TestEdgeEngine(unittest.TestCase):
    def test_duplicate_and_packet_loss_detection(self) -> None:
        eng = EdgeEngine(mode="EDGE")
        eng.process_telemetry({"node_id": "NODE_02", "seq": 1, "temp_c": 4.0, "hum_pct": 65.0}, now=100.0)
        res_dup = eng.process_telemetry({"node_id": "NODE_02", "seq": 1, "temp_c": 4.0, "hum_pct": 65.0}, now=101.0)
        self.assertEqual(res_dup["dropped"], "duplicate")
        self.assertEqual(eng.total_dup_dropped, 1)

        eng.process_telemetry({"node_id": "NODE_02", "seq": 4, "temp_c": 4.1, "hum_pct": 65.0}, now=104.0)
        self.assertEqual(eng.total_lost_packets, 2)

    def test_outlier_spike_48_5c_rejected(self) -> None:
        eng = EdgeEngine(mode="EDGE")
        eng.process_telemetry({"node_id": "NODE_01", "seq": 1, "temp_c": -18.0, "hum_pct": 70.0}, now=100.0)
        res_spike = eng.process_telemetry({"node_id": "NODE_01", "seq": 2, "temp_c": 48.5, "hum_pct": 70.0}, now=102.0)
        self.assertEqual(res_spike["dropped"], "outlier")
        self.assertEqual(eng.total_outlier_dropped, 1)
        self.assertEqual(res_spike["alerts"], [])

    def test_freezer_overheat_hysteresis(self) -> None:
        eng = EdgeEngine(mode="EDGE")
        # Nạp 10 mẫu -10°C -> MA(5) vượt -12°C đủ 3 mẫu liên tiếp -> kích hoạt & bật còi
        activated = False
        for i in range(1, 10):
            res = eng.process_telemetry({"node_id": "NODE_01", "seq": i, "temp_c": -10.0, "hum_pct": 70.0}, now=100.0 + i * 2)
            if any(a["rule"] == "FREEZER_OVERHEAT" and a["state"] == "ACTIVE" for a in res["alerts"]):
                activated = True
        self.assertTrue(activated)
        self.assertTrue(eng.buzzer_active)

        # Hạ về -13°C (nằm trong vùng trễ -14..-12°C) -> vẫn giữ ACTIVE
        for i in range(10, 18):
            eng.process_telemetry({"node_id": "NODE_01", "seq": i, "temp_c": -13.0, "hum_pct": 70.0}, now=100.0 + i * 2)
        self.assertTrue(eng.rules["FREEZER_OVERHEAT"].active)

        # Hạ hẳn xuống -16°C (<= -14°C đủ 2 mẫu) -> CLEARED & tắt còi
        for i in range(18, 28):
            eng.process_telemetry({"node_id": "NODE_01", "seq": i, "temp_c": -16.0, "hum_pct": 70.0}, now=100.0 + i * 2)
        self.assertFalse(eng.rules["FREEZER_OVERHEAT"].active)
        self.assertFalse(eng.buzzer_active)

    def test_ring_buffer_offline_and_flush(self) -> None:
        eng = EdgeEngine(mode="EDGE", deadband_c=0.5, heartbeat_s=30.0)
        eng.set_config(cloud_online=False)
        for i in range(1, 8):
            res = eng.process_telemetry({"node_id": "NODE_01", "seq": i, "temp_c": -10.0, "hum_pct": 70.0}, now=100.0 + i * 2)
            self.assertEqual(res["cloud_messages"], [])
        self.assertGreater(len(eng.ring_buffer), 0)
        self.assertTrue(eng.buzzer_active)

        flushed = eng.set_config(cloud_online=True)
        self.assertGreater(len(flushed), 0)
        self.assertEqual(len(eng.ring_buffer), 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
