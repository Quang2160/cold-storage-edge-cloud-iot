# Tài liệu Phần việc – Nguyễn Đức Quang (`24139039`)

**Nhánh Git:** `feat/quang-edge-gateway`  
**Phạm vi:** Lõi xử lý tại Biên (`edge_engine.py`), dịch vụ Edge Gateway (`gateway_edge.py`), kiểm thử đơn vị (`tests/test_edge_unit.py`) và thực nghiệm đối chứng `EDGE – SERVER` 300 s & khảo sát 3 mức Deadband (`experiments/compare_edge_server.py`).

## 1. Kiến trúc mã nguồn tầng Biên
- `edge_engine.py` (`EdgeEngine`): Pipeline 4 bước tách biệt khỏi MQTT để dùng chung cho cả `EDGE` và `SERVER`:
  1. Khử trùng `seq`, đếm mất gói, chặn gai ngoài `[-40, 60] °C` hoặc nhảy `> 12 °C` trong 4 s, lọc `MA(5)` (giữ nguyên `door_open`).
  2. Tính `T_ZoneB - T_ZoneA`, `dT/dt`, `t_open` và kiểm tra 5 luật CEP có vùng trễ (Hysteresis) + đếm mẫu liên tiếp.
  3. Tách nhánh Deadband (`0,5 °C` so với `last_pub`) + Heartbeat (`30 s`) để nén lưu lượng mà không làm chậm luật cảnh báo.
  4. Ring Buffer Offline (`deque(maxlen=500)`) giữ dữ liệu khi mất Cloud và xả bù FIFO khi có mạng lại.
- `gateway_edge.py` (`EdgeGatewayService`): Kết nối Broker, bảo vệ đa luồng bằng `threading.Lock`, bật/tắt còi `NODE_03` tại chỗ, chuyển nóng `EDGE/SERVER` qua topic `config`, Watchdog kiểm tra mất node mỗi 1 s (`NODE_TIMEOUT_S = 12 s`).

## 2. Cách chạy kiểm thử phần việc của Quang
```bash
# 1. Chạy unit test kiểm chứng lọc gai, trùng seq, 5 luật vùng trễ, Ring Buffer
python tests/test_edge_unit.py

# 2. Chạy kịch bản đối chứng 300 giây EDGE vs SERVER & 3 mức Deadband (0.3 / 0.5 / 1.0 °C)
python experiments/compare_edge_server.py

# 3. Chạy dịch vụ Edge Gateway (khi Broker cục bộ hoặc broker.emqx.io đang chạy)
python gateway_edge.py
```
