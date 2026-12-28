# Phân hệ Cloud Server, Broker cục bộ & Kiểm thử (`feat/quoc-cloud-testing`)

- **Thành viên phụ trách:** Phạm Như Quốc (`24139041`)
- **Phạm vi theo Outline Nhóm 7:** Mục 2.3 (bảo mật cơ bản), Mục 3.3 (Broker cục bộ), Mục 3.4 (Flask, SQLite, xuất CSV, Web Dashboard), Mục 4.1–4.3 & 4.5 (Kiểm thử tự động `TC01–TC10`, chịu tải `N = 5..300`) và Chương 5.

---

## 1. Cấu trúc mã nguồn & kết quả thực nghiệm

| Thành phần | Tệp mã nguồn | Mô tả ngắn |
| :--- | :--- | :--- |
| Broker cục bộ `aMQTT` | [`broker/run_broker.py`](../broker/run_broker.py) | Chạy `127.0.0.1:1883`, xác thực Argon2 qua `FileAuthPlugin`, không cho phép kết nối ẩn danh, đọc thông tin qua `config.get_mqtt_credentials()`. |
| Lớp lưu trữ SQLite | [`cloud_server/storage.py`](../cloud_server/storage.py) | 4 bảng `telemetry`, `alerts`, `traffic_log`, `latency_log` (WAL mode, `threading.Lock`, truy vấn tham số `?` chống SQL Injection), xuất CSV. |
| Web Server & REST API | [`cloud_server/app.py`](../cloud_server/app.py) | Flask + luồng MQTT nền (`debug=False`), các API `/api/state`, `/api/telemetry`, `/api/alerts`, `/api/cmd`, `/api/config`, `/api/stats`, `/api/export.csv` (trả HTTP `400` khi đầu vào sai). |
| Giao diện Dashboard | [`cloud_server/templates/index.html`](../cloud_server/templates/index.html) | Hiển thị 3 vùng kho lạnh, trạng thái online/offline, cảnh báo đa vùng, điều khiển còi/LED, chuyển nóng `EDGE/SERVER`, giả lập mất mạng Cloud, xuất CSV. |
| Giả lập 3 Node | [`sim/fake_nodes.py`](../sim/fake_nodes.py) | Giả lập `NODE_01`, `NODE_02`, `NODE_03` gửi mẫu `2 s/lần`, hỗ trợ LWT, chống trùng 8 mã `id`, bỏ qua lệnh sai và gửi ACK. |
| Kiểm thử `TC01–TC10` | [`tests/run_tc01_tc10.py`](../tests/run_tc01_tc10.py) | Khởi chạy cụm Broker + Edge Gateway + Cloud Server trên cổng riêng (`1885` / `5055`), kiểm tra 10 kịch bản và xuất CSV. |
| Kiểm thử chịu tải | [`tests/load_test.py`](../tests/load_test.py) | Đo tải `N = 5, 25, 50, 100, 200, 300` node ảo trên `aMQTT` (cổng `1886`), xuất CSV và biểu đồ P50/P95. |
| Kết quả thực nghiệm | [`artifacts/`](../artifacts) | `tc01_tc10_results.csv`, `load_test_results.csv`, `fig_load_test_p95.png`. |

---

## 2. Hướng dẫn chạy

```bash
# 1. Chạy Broker cục bộ (aMQTT + Argon2)
python broker/run_broker.py

# 2. Chạy Cloud Server & Web Dashboard (http://127.0.0.1:5000)
python cloud_server/app.py

# 3. (Tùy chọn) Chạy bộ giả lập 3 Node khi không mở Wokwi
python sim/fake_nodes.py

# 4. Chạy kiểm thử chịu tải N = 5..300
python tests/load_test.py

# 5. Chạy bộ kiểm thử tự động TC01-TC10 (yêu cầu đã có gateway_edge.py & edge_engine.py từ nhánh feat/quang-edge-gateway)
python tests/run_tc01_tc10.py
```

---

## 3. Tóm tắt kết quả đã đo (`artifacts/`)

- **Kiểm thử tự động `TC01–TC10` (`artifacts/tc01_tc10_results.csv`):** Đạt **10/10 PASS** (`TC07` offline `1.02s`, `TC08` online lại `0.08s`, `TC09` mạng yếu `20/20 = 100.0%`, `TC10` mất Cloud vẫn bật còi `1.41s` và đồng bộ bù thành công).
- **Chịu tải `N = 5..300` (`artifacts/load_test_results.csv`):** `0.0%` mất gói ở cả 6 mức tải; tốc độ `1306.8 – 2262.3 gói/s`; độ trễ `P95` tăng từ `9.53 ms` (`N=5`) lên `294.85 ms` (`N=300`).
