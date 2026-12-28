"""Thực nghiệm đối chứng EDGE vs SERVER 300 giây & Khảo sát 3 mức Deadband (Mục 4.4).

Phân việc: Nguyễn Đức Quang (24139039) - Nhánh feat/quang-edge-gateway.
Sử dụng chung 1 tập dữ liệu 300 giây (5 pha sự cố) và dùng chung lõi EdgeEngine
để so sánh công bằng chế độ SERVER với chế độ EDGE (Deadband 0.3 / 0.5 / 1.0 °C).

Chạy:
  python experiments/compare_edge_server.py
"""
from __future__ import annotations

import json
import math
import sys
from pathlib import Path
from typing import Any, Dict, List

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import config
from edge_engine import EdgeEngine


def build_scenario_300s() -> List[Dict[str, Any]]:
    """Tạo kịch bản chuẩn 300 giây (5 pha) gồm dữ liệu từ 3 node mỗi 2 giây:
      - Pha 1 (0-120s): Ổn định + tiêm gai +48.5 °C tại giây 70 & gửi trùng seq tại giây 90
      - Pha 2 (120-160s): Mở cửa kho 40s làm nhiệt độ cửa tăng nhanh (> 0.05 C/s)
      - Pha 3 (160-180s): Đóng cửa hồi phục
      - Pha 4 (180-220s): Mất kết nối Cloud kèm quá nhiệt Zone A lên -9.5 °C (> -12 °C)
      - Pha 5 (220-300s): Khôi phục mạng Cloud & làm lạnh ổn định lại
    """
    events: List[Dict[str, Any]] = []
    seqs = {"NODE_01": 0, "NODE_02": 0, "NODE_03": 0}
    t0 = 1798180000.0

    for sec in range(0, 300, 2):
        ts = t0 + sec
        cloud_online = not (180 <= sec < 220)

        # Zone A (-18 °C, tiêm gai +48.5 °C ở s=70, quá nhiệt -9.5 °C ở s=180..220)
        ta = -18.0 + 0.15 * math.sin(sec / 20.0)
        if sec == 70:
            ta = 48.5
        elif 180 <= sec < 220:
            ta = -9.5
        elif 220 <= sec < 236:
            ta = -15.5

        # Zone B (4.0 °C ổn định)
        tb = 4.0 + 0.12 * math.cos(sec / 25.0)

        # Zone DOOR (5.0 °C, mở cửa tăng nhiệt nhanh ở s=120..160)
        door_open = 120 <= sec < 160
        if door_open:
            td = 5.0 + 0.12 * (sec - 120)
        else:
            td = 5.0 + 0.08 * math.sin(sec / 30.0)

        for nid, zone, temp_c, hum_pct in (
            ("NODE_01", "A", ta, 70.0),
            ("NODE_02", "B", tb, 65.0),
            ("NODE_03", "DOOR", td, 60.0),
        ):
            seqs[nid] += 1
            pkt: Dict[str, Any] = {
                "node_id": nid,
                "zone": zone,
                "seq": seqs[nid],
                "temp_c": round(temp_c, 2),
                "hum_pct": hum_pct,
            }
            if nid == "NODE_03":
                pkt["door_open"] = door_open
            events.append({"ts": ts, "cloud_online": cloud_online, "pkt": pkt})

            # Tiêm gói trùng seq ở NODE_02 tại giây 90, 92, 94
            if nid == "NODE_02" and sec in (90, 92, 94):
                events.append({"ts": ts + 0.05, "cloud_online": cloud_online, "pkt": dict(pkt)})

    return events


def run_mode(events: List[Dict[str, Any]], mode: str, deadband_c: float = 0.5) -> Dict[str, Any]:
    eng = EdgeEngine(mode=mode, deadband_c=deadband_c, heartbeat_s=30.0)
    cloud_packets = 0
    payload_bytes = 0
    local_alerts_offline = 0
    proc_times_ms: List[float] = []

    for ev in events:
        flushed = eng.set_config(cloud_online=ev["cloud_online"])
        for item in flushed:
            cloud_packets += 1
            payload_bytes += len(json.dumps(item["payload"], ensure_ascii=False).encode("utf-8"))

        res = eng.process_telemetry(ev["pkt"], now=ev["ts"])
        proc_times_ms.append(res["proc_ms"])
        if not ev["cloud_online"] and res["alerts"]:
            local_alerts_offline += len(res["alerts"])

        for item in res["cloud_messages"]:
            cloud_packets += 1
            payload_bytes += len(json.dumps(item["payload"], ensure_ascii=False).encode("utf-8"))

    # Kết thúc kịch bản đảm bảo xả hết bộ đệm nếu còn
    for item in eng.set_config(cloud_online=True):
        cloud_packets += 1
        payload_bytes += len(json.dumps(item["payload"], ensure_ascii=False).encode("utf-8"))

    return {
        "mode": mode,
        "deadband_c": deadband_c,
        "raw_in": len(events),
        "cloud_packets": cloud_packets,
        "pkts_per_min": round(cloud_packets / 5.0, 2),
        "payload_kb": round(payload_bytes / 1024.0, 2),
        "avg_proc_ms": round(sum(proc_times_ms) / max(len(proc_times_ms), 1), 3),
        "dup_dropped": eng.total_dup_dropped,
        "outlier_dropped": eng.total_outlier_dropped,
        "peak_ring_buffer": eng.peak_buffer_size,
        "offline_local_alerts": local_alerts_offline,
    }


def main() -> None:
    events = build_scenario_300s()
    res_server = run_mode(events, mode="SERVER")
    print(f"=== ĐỐI CHỨNG EDGE vs SERVER (300 giây, {len(events)} gói đầu vào) ===")
    print(f"SERVER : {res_server['cloud_packets']} gói ({res_server['pkts_per_min']} gói/phút), "
          f"{res_server['payload_kb']} KB, offline_alerts={res_server['offline_local_alerts']}")

    print("\n=== KHẢO SÁT 3 MỨC DEADBAND (Heartbeat = 30s) ===")
    for db in (0.3, 0.5, 1.0):
        r = run_mode(events, mode="EDGE", deadband_c=db)
        pkt_save = (1 - r["cloud_packets"] / res_server["cloud_packets"]) * 100.0
        kb_save = (1 - r["payload_kb"] / res_server["payload_kb"]) * 100.0
        print(
            f"EDGE (DB={db:.1f}°C): {r['cloud_packets']:3d} gói ({r['pkts_per_min']:5.2f} gói/phút, "
            f"giảm {pkt_save:5.2f}%) | {r['payload_kb']:5.2f} KB (giảm {kb_save:5.2f}%) | "
            f"proc={r['avg_proc_ms']:.3f} ms | dup={r['dup_dropped']} | gai={r['outlier_dropped']} | "
            f"ring_peak={r['peak_ring_buffer']} | offline_alerts={r['offline_local_alerts']}"
        )


if __name__ == "__main__":
    main()
