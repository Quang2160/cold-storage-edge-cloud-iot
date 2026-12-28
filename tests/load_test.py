"""Kiểm thử chịu tải nhiều Node ảo (N = 5..300) trên Broker cục bộ aMQTT.

Phụ trách: Phạm Như Quốc (24139041) - Mục 4.5 (Bảng 4.6 & Hình 4.5).
"""

from __future__ import annotations

import csv
import json
import os
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

TEST_MQTT_PORT = 1886
os.environ["MQTT_PORT"] = str(TEST_MQTT_PORT)

import config  # noqa: E402

BROKER_CONNECT_HOST = "127.0.0.1" if config.MQTT_HOST in ("0.0.0.0", "") else config.MQTT_HOST
LOAD_TOPIC_PREFIX = f"{config.MQTT_PREFIX}/loadtest"
ARTIFACTS_DIR = ROOT_DIR / "artifacts"
ARTIFACTS_DIR.mkdir(parents=True, exist_ok=True)
CSV_PATH = ARTIFACTS_DIR / "load_test_results.csv"
FIG_PATH = ARTIFACTS_DIR / "fig_load_test_p95.png"


def percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(round((pct / 100.0) * (len(sorted_vals) - 1)))))
    return sorted_vals[idx]


def wait_for_tcp(host: str, port: int, timeout_s: float = 15.0) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1.0):
                return
        except OSError:
            time.sleep(0.2)
    raise TimeoutError(f"Broker {host}:{port} không mở sau {timeout_s}s")


def run_load_level(
    n_nodes: int,
    pubs: list,
    sub_state: dict[str, Any],
    packets_per_node: int = 3,
) -> dict[str, Any]:
    """Đo tải tại mức N node ảo (mỗi node gửi packets_per_node gói)."""
    total_expected = n_nodes * packets_per_node
    with sub_state["lock"]:
        sub_state["latencies"] = []
        sub_state["target"] = total_expected
        sub_state["done"].clear()

    pool_size = len(pubs)
    t_start = time.perf_counter()
    for node_idx in range(n_nodes):
        pub = pubs[node_idx % pool_size]
        topic = f"{LOAD_TOPIC_PREFIX}/VNODE_{node_idx:03d}"
        for seq in range(1, packets_per_node + 1):
            payload = json.dumps(
                {
                    "node_id": f"VNODE_{node_idx:03d}",
                    "seq": seq,
                    "temp_c": -18.0,
                    "sent_pc": time.perf_counter(),
                }
            )
            pub.publish(topic, payload, qos=0)

    sub_state["done"].wait(timeout=3.0)
    elapsed_s = max(0.001, time.perf_counter() - t_start)

    with sub_state["lock"]:
        recv_cnt = len(sub_state["latencies"])
        sorted_lat = sorted(sub_state["latencies"])

    loss_pct = max(0.0, (total_expected - recv_cnt) / total_expected * 100.0)
    throughput = recv_cnt / elapsed_s
    return {
        "n_nodes": n_nodes,
        "sent_packets": total_expected,
        "received_packets": recv_cnt,
        "loss_pct": round(loss_pct, 2),
        "throughput_pkt_s": round(throughput, 1),
        "p50_ms": round(percentile(sorted_lat, 50), 2),
        "p95_ms": round(percentile(sorted_lat, 95), 2),
        "max_ms": round(max(sorted_lat) if sorted_lat else 0.0, 2),
    }


def main() -> int:
    env = os.environ.copy()
    env["MQTT_PORT"] = str(TEST_MQTT_PORT)
    p_broker = subprocess.Popen(
        [sys.executable, str(ROOT_DIR / "broker" / "run_broker.py")],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    pubs = []
    sub = None
    try:
        wait_for_tcp(BROKER_CONNECT_HOST, TEST_MQTT_PORT)
        time.sleep(0.5)

        sub_state: dict[str, Any] = {
            "lock": threading.Lock(),
            "latencies": [],
            "target": 0,
            "done": threading.Event(),
        }
        sub_ready = threading.Event()
        sub = config.create_mqtt_client("load_sub_shared")

        def on_connect_sub(client, userdata, flags, rc, props):
            if not rc.is_failure:
                client.subscribe(f"{LOAD_TOPIC_PREFIX}/+", qos=0)

        def on_subscribe_sub(client, userdata, mid, rc_list, props):
            sub_ready.set()

        def on_message_sub(client, userdata, msg):
            recv_pc = time.perf_counter()
            try:
                data = json.loads(msg.payload.decode("utf-8"))
                sent_pc = float(data["sent_pc"])
            except Exception:
                return
            lat_ms = max(0.0, (recv_pc - sent_pc) * 1000.0)
            with sub_state["lock"]:
                sub_state["latencies"].append(lat_ms)
                if sub_state["target"] > 0 and len(sub_state["latencies"]) >= sub_state["target"]:
                    sub_state["done"].set()

        sub.on_connect = on_connect_sub
        sub.on_subscribe = on_subscribe_sub
        sub.on_message = on_message_sub
        sub.connect(BROKER_CONNECT_HOST, TEST_MQTT_PORT, keepalive=60)
        sub.loop_start()
        if not sub_ready.wait(timeout=5):
            raise RuntimeError("Subscriber timeout")

        pub_events = []
        for i in range(30):
            ev = threading.Event()
            c = config.create_mqtt_client(f"load_pub_{i}")
            c.on_connect = lambda client, ud, fl, rc, pr, e=ev: e.set() if not rc.is_failure else None
            c.connect(BROKER_CONNECT_HOST, TEST_MQTT_PORT, keepalive=60)
            c.loop_start()
            pubs.append(c)
            pub_events.append(ev)
        for ev in pub_events:
            if not ev.wait(timeout=10):
                raise RuntimeError("Publisher connect timeout")

        levels = [5, 25, 50, 100, 200, 300]
        rows: list[dict[str, Any]] = []
        print("\n=== KIỂM THỬ CHỊU TẢI BROKER CỤC BỘ (N = 5..300 NODE) ===", flush=True)
        for n in levels:
            row = run_load_level(n, pubs, sub_state, packets_per_node=3)
            rows.append(row)
            print(
                f"N={row['n_nodes']:3d} | gửi={row['sent_packets']:3d} nhận={row['received_packets']:3d} "
                f"| mất={row['loss_pct']:4.1f}% | {row['throughput_pkt_s']:6.1f} gói/s "
                f"| P50={row['p50_ms']:5.2f} ms | P95={row['p95_ms']:5.2f} ms | Max={row['max_ms']:5.2f} ms",
                flush=True,
            )

        with CSV_PATH.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(
                f,
                fieldnames=[
                    "n_nodes",
                    "sent_packets",
                    "received_packets",
                    "loss_pct",
                    "throughput_pkt_s",
                    "p50_ms",
                    "p95_ms",
                    "max_ms",
                ],
            )
            writer.writeheader()
            writer.writerows(rows)

        plt.figure(figsize=(7.5, 4.2))
        ns = [r["n_nodes"] for r in rows]
        p50s = [r["p50_ms"] for r in rows]
        p95s = [r["p95_ms"] for r in rows]
        plt.plot(ns, p50s, marker="o", label="P50 (ms)", color="#0284c7")
        plt.plot(ns, p95s, marker="s", label="P95 (ms)", color="#ef4444", linewidth=2)
        plt.xlabel("Số lượng Node ảo (N)")
        plt.ylabel("Độ trễ định tuyến Broker (ms)")
        plt.title("Độ trễ P50 & P95 theo số lượng Node (N = 5..300)")
        plt.grid(True, linestyle="--", alpha=0.4)
        plt.legend()
        plt.tight_layout()
        plt.savefig(FIG_PATH, dpi=150)
        plt.close()

        print(f"\nĐã xuất CSV: {CSV_PATH}", flush=True)
        print(f"Đã xuất biểu đồ: {FIG_PATH}", flush=True)
        return 0
    finally:
        for c in pubs:
            try:
                c.loop_stop()
                c.disconnect()
            except Exception:
                pass
        if sub is not None:
            try:
                sub.loop_stop()
                sub.disconnect()
            except Exception:
                pass
        if p_broker.poll() is None:
            p_broker.terminate()
            try:
                p_broker.wait(timeout=3)
            except subprocess.TimeoutExpired:
                p_broker.kill()


if __name__ == "__main__":
    raise SystemExit(main())
