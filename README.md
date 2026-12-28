# Hệ thống Giám sát Kho lạnh Đa vùng theo Kiến trúc Edge – Cloud

> **Đồ án học phần:** Thực tập Kiến trúc và Giao thức IoT (`ITAL328264`) – HK1, Đợt 2, Năm học 2026 – 2027  
> **Đơn vị:** Khoa Điện – Điện tử, Trường Đại học Công nghệ Kỹ thuật TP. Hồ Chí Minh (HCM-UTE)  
> **Giảng viên hướng dẫn:** TS. Vũ Chí Cường  
> **Nhóm thực hiện:** Nhóm 7

---

## 1. Phân công nhiệm vụ và cấu trúc nhánh Git (Nhánh cha → 3 Nhánh con)

Dự án được tổ chức theo mô hình **1 nhánh cha (`main`)** chứa tài liệu tổng quan, quy ước giao thức và file cấu hình dùng chung (`config.py`), từ đó chia ra **3 nhánh con độc lập** ứng với đúng 3 mảng kỹ thuật của 3 thành viên Nhóm 7:

| STT | Thành viên | MSSV | Nhánh Git phụ trách | Hạng mục kỹ thuật & File mã nguồn phụ trách |
| :-: | :--- | :-: | :--- | :--- |
| 1 | **Nguyễn Hoài Sang** | `24139043` | [`feat/sang-nodes-wokwi`](../../tree/feat/sang-nodes-wokwi) | Thiết kế kiến trúc, bảng 8 Topic MQTT & sơ đồ chân; lập trình 03 Node ESP32 (`NODE_01`, `NODE_02`, `NODE_03`) + `GATEWAY_LCD` trên Wokwi (`LWT`, chống trùng 8 mã `id`, bỏ qua lệnh sai); tài liệu kiến trúc & pinout. |
| 2 | **Nguyễn Đức Quang** | `24139039` | [`feat/quang-edge-gateway`](../../tree/feat/quang-edge-gateway) | Xây dựng lõi xử lý tại Biên (`edge_engine.py`: khử trùng `seq`, chặn gai `[-40, 60] °C` / `> 12 °C`, lọc `MA(5)`, 5 luật CEP có vùng trễ, Deadband `0,5 °C` + Heartbeat `30 s`, Ring Buffer `500 gói`); dịch vụ `gateway_edge.py` (chuyển nóng `EDGE/SERVER`, Watchdog `12 s`); thực nghiệm đối chứng `EDGE–SERVER` 300 s & khảo sát 3 mức Deadband (`experiments/compare_edge_server.py`). |
| 3 | **Phạm Như Quốc** | `24139041` | [`feat/quoc-cloud-testing`](../../tree/feat/quoc-cloud-testing) | Cài đặt Broker cục bộ `aMQTT` xác thực Argon2 (`broker/run_broker.py`); Cloud Server Flask REST API + SQLite 4 bảng + xuất CSV + Web Dashboard (`cloud_server/`); bộ giả lập 3 node (`sim/fake_nodes.py`); bộ kiểm thử tự động `TC01–TC10` (`tests/run_tc01_tc10.py`) và kiểm thử chịu tải `5..300` node ảo (`tests/load_test.py`). |

### Sơ đồ phân nhánh Git

```mermaid
gitGraph
    commit id: "init: README, config.py, requirements (nhanh cha)"
    branch feat/sang-nodes-wokwi
    checkout feat/sang-nodes-wokwi
    commit id: "feat(sang): 03 Node ESP32 + Gateway LCD Wokwi & docs"
    checkout main
    branch feat/quang-edge-gateway
    checkout feat/quang-edge-gateway
    commit id: "feat(quang): edge_engine.py, gateway_edge.py & benchmark 300s"
    checkout main
    branch feat/quoc-cloud-testing
    checkout feat/quoc-cloud-testing
    commit id: "feat(quoc): aMQTT Argon2, Flask/SQLite Dashboard, TC01-TC10 & load_test"
```

---

## 2. Bài toán 3 khu vực kho lạnh & Kiến trúc tổng thể 5 lớp

Hệ thống giám sát kho lạnh gồm 3 vùng có dải nhiệt độ an toàn khác nhau:
- **Buồng cấp đông (`NODE_01` – Zone A):** chuẩn `-20 °C` đến `-15 °C` (mặc định `-18 °C`, `70%`), ngưỡng nguy hiểm `> -12 °C`.
- **Buồng mát (`NODE_02` – Zone B):** chuẩn `2 °C` đến `6 °C` (mặc định `4 °C`, `65%`).
- **Khu vực cửa kho (`NODE_03` – Zone DOOR):** chuẩn `< 8 °C` (mặc định `5 °C`, `60%`), gắn công tắc trượt cửa (GPIO 4), còi Buzzer (GPIO 18) và LED đỏ (GPIO 19).

```mermaid
flowchart LR
    subgraph LOCAL ["VÙNG LOCAL TẠI KHO (Chạy độc lập & bật còi tại chỗ khi mất Internet)"]
        N1["NODE_01 (Zone A)<br/>-18°C | DHT22 GPIO15<br/>Nút +48.5°C GPIO4"]
        N2["NODE_02 (Zone B)<br/>4°C | DHT22 GPIO15<br/>Nút Dup seq GPIO4"]
        N3["NODE_03 (Zone DOOR)<br/>5°C | Công tắc GPIO4<br/>Còi GPIO18 | LED GPIO19"]
        LCD["GATEWAY_LCD<br/>LCD I2C 20x4 (0x27)<br/>SDA GPIO21 | SCL GPIO22"]
        BRK_L["Broker cục bộ aMQTT<br/>127.0.0.1:1883<br/>Xác thực Argon2"]
        GW["EDGE GATEWAY<br/>gateway_edge.py<br/>EdgeEngine + Watchdog 12s<br/>Ring Buffer 500 gói"]

        N1 -- "node/NODE_01/raw (2s)" --> BRK_L
        N2 -- "node/NODE_02/raw (2s)" --> BRK_L
        N3 <-- "raw / cmd / ack" --> BRK_L
        LCD <-- "summary / alert" --> BRK_L
        BRK_L <-- "node/+/raw, cmd, config" --> GW
    end

    subgraph CLOUD ["VÙNG DỊCH VỤ & ỨNG DỤNG (CLOUD / MÁY CHỦ)"]
        SRV["Cloud Server<br/>Flask + SQLite (4 bảng)<br/>7 REST API + export.csv"]
        UI["Web Dashboard<br/>Refresh 2s | Đổi EDGE/SERVER"]
        TEST["Kiểm thử & Benchmark<br/>TC01-TC10 | 300s | Load 5..300"]

        SRV <--> UI
        SRV <--> TEST
    end

    GW -- "EDGE: summary/alert | SERVER: cloud/raw" --> SRV
    SRV -. "config (retained) / cmd" .-> GW
```

---

## 3. Quy ước 8 Topic MQTT & Bảo mật cơ bản

Gốc topic thống nhất cho toàn nhóm: **`hcmute/iot/24139043/coldstorage`**

| STT | Topic (sau gốc) | Chiều gửi | QoS | Retain | Mục đích sử dụng |
| :-: | :--- | :--- | :-: | :-: | :--- |
| 1 | `node/<id>/raw` | Node → Gateway | `0/1` | Không | Gói dữ liệu thô định kỳ `2 s/lần` (`NODE_01`, `02`, `03`) |
| 2 | `node/<id>/status` | Node → Broker | `1` | **Có** | Gửi `"online"` khi kết nối; LWT `"offline"` khi mất đột ngột (`keepalive = 10 s`, tối đa `15 s`) |
| 3 | `node/<id>/cmd` | Gateway/Cloud → Node | `1` | Không | Lệnh bật/tắt còi, LED có kèm mã `id` duy nhất chống chạy trùng |
| 4 | `node/<id>/ack` | Node → Cloud | `1` | Không | Xác nhận đã thực thi lệnh để Cloud đo độ trễ ACK |
| 5 | `edge/summary` | Edge → Cloud | `1` | Không | Bản tin tổng hợp 3 vùng (Deadband `0,5 °C` / đổi cửa / Heartbeat `30 s`) |
| 6 | `alert` | Edge → Cloud | `1` | Không | Cảnh báo tức thời khi kích hoạt hoặc khắc phục 5 luật đa vùng |
| 7 | `cloud/raw` | Gateway → Cloud | `1` | Không | Chuyển tiếp gói dữ liệu thô khi chạy chế độ `SERVER` để đối chứng |
| 8 | `config` | Dashboard → Gateway | `1` | **Có** | Chuyển nóng `EDGE/SERVER`, đổi Deadband, giả lập mất mạng Cloud |

- **Liên kết mô phỏng Wokwi chính thức (Nguyễn Hoài Sang):**
  - `NODE_01` (Zone A): https://wokwi.com/projects/484432608673000449
  - `NODE_02` (Zone B): https://wokwi.com/projects/484432847128641537
  - `NODE_03` (Cửa kho + Còi/LED): https://wokwi.com/projects/484432995658395649
  - `GATEWAY_LCD` (LCD I2C 20×4): https://wokwi.com/projects/484433068824893441

---

## 4. Lưu đồ thuật toán xử lý tại Biên (Pipeline 4 bước – Nguyễn Đức Quang)

```mermaid
flowchart TD
    IN(["Nhận gói JSON raw từ 3 Node (MQTT)"]) --> DUP{"Trùng seq hoặc<br/>nhiễu gai ngoài [-40, 60]°C<br/>hoặc nhảy > 12°C trong 4s?"}
    DUP -- "Có" --> DROP["Bỏ qua gói<br/>(tăng dup_dropped / outlier_dropped)"]
    DUP -- "Không" --> FILT["Bước 1: Đếm mất gói theo seq<br/>Lọc trung bình trượt MA(5) cho nhiệt độ<br/>Giữ nguyên tín hiệu cửa door_open"]

    FILT --> CEP["Bước 2 (Nhánh A): Tính dT/dt, T_B - T_A, t_open<br/>Chạy 5 luật CEP có vùng trễ & đếm mẫu liên tiếp"]
    FILT --> DB{"Bước 3 (Nhánh B):<br/>Đổi >= 0,5°C so với last_pub<br/>hoặc cửa đổi hoặc đủ 30s?"}

    CEP --> CRIT{"Vi phạm 1 trong 3<br/>luật khẩn cấp?"}
    CRIT -- "Có" --> LOCAL_CMD["Bật còi & LED NODE_03 tại chỗ<br/>(node/NODE_03/cmd, QoS 1, có mã id)"]
    CRIT -- "Không" --> STATE_UP["Cập nhật trạng thái / sự kiện CLEARED"]

    DB -- "Có" --> PACK["Đóng gói edge/summary (3 vùng)"]
    DB -- "Không" --> SKIP["Không gửi lên Cloud<br/>(Nén lưu lượng)"]

    LOCAL_CMD --> CLOUD_CHK{"Bước 4: Kết nối<br/>Cloud Online?"}
    STATE_UP --> CLOUD_CHK
    PACK --> CLOUD_CHK

    CLOUD_CHK -- "Có" --> PUB["Publish lên Cloud<br/>(edge/summary, alert)<br/>+ Xả Ring Buffer nếu còn tồn"]
    CLOUD_CHK -- "Không" --> RING["Lưu vào Ring Buffer Offline<br/>deque(maxlen=500) trên RAM<br/>(chờ đồng bộ bù FIFO khi có mạng)"]
```

### Đặc tả 5 luật phát hiện sự cố đa vùng (Hysteresis + Đếm mẫu liên tiếp)

| Luật CEP | Mức độ & Vị trí | Điều kiện kích hoạt (ACTIVE) | Điều kiện tắt / hồi phục (CLEARED) |
| :--- | :--- | :--- | :--- |
| `DOOR_THERMAL_BREACH` | **Khẩn cấp – Edge (bật còi)** | Cửa mở `≥ 10 s` kèm (`dT/dt ≥ 0,05 °C/s` hoặc `T_door > 8 °C`), đủ **2 mẫu liên tiếp** | Đóng cửa đủ **2 mẫu liên tiếp** |
| `FREEZER_OVERHEAT` | **Khẩn cấp – Edge (bật còi)** | Zone A `> -12 °C` đủ **3 mẫu liên tiếp** | Hạ về `≤ -14 °C` đủ **2 mẫu liên tiếp** |
| `DOOR_OPEN_LONG` | **Khẩn cấp – Edge (bật còi)** | Cửa mở liên tục `≥ 30 s` đủ **2 mẫu liên tiếp** | Tắt **ngay lập tức** khi đóng cửa |
| `CHILLER_OUT_OF_RANGE` | Cảnh báo | Zone B ngoài `2 – 6 °C` đủ **3 mẫu liên tiếp** | Ổn định trong `2,5 – 5,5 °C` đủ **2 mẫu liên tiếp** |
| `ZONE_DIFF_ABNORMAL` | Cảnh báo | `T_ZoneB - T_ZoneA` ngoài `12 – 30 °C` đủ **3 mẫu liên tiếp** | Về lại trong `14 – 28 °C` đủ **2 mẫu liên tiếp** |

---

## 5. Tổng hợp kết quả thực nghiệm xác thực (Chương 4 Báo cáo Nhóm 7)

- **Kiểm thử tự động (`TC01 – TC10`):** Đạt **10/10 PASS** (`TC07` báo offline `1,02 s`, `TC08` online lại `0,08 s`, `TC09` mạng yếu rớt 15% đạt `20/20 = 100%`, `TC10` mất Cloud vẫn bật còi trong `1,41 s` và đồng bộ bù thành công).
- **Hiệu năng lệnh (`latency_log`):** `45/45 ACK (100%)`, 44 lệnh cục bộ `< 5 ms`, TB `279,99 ms`, Max `12.382,26 ms` (1 lệnh qua broker công cộng lúc Wokwi reconnect).
- **Đối chứng `EDGE` vs `SERVER` kịch bản 300 s (454 gói thô, 5 pha):**
  - `SERVER`: **456 gói** (`68,27 KB`), độ trễ cảnh báo **185,04 ms**, không xử lý được khi đứt Cloud.
  - `EDGE` (`Deadband 0,5 °C`, `Heartbeat 30 s`): **61 gói** (`23,26 KB`) → giảm **86,62% số gói**, giảm **65,93% payload**, độ trễ xử lý cảnh báo tại chỗ **0,06 ms**, đệm đỉnh điểm **20 gói** vào Ring Buffer.
- **Khảo sát 3 mức Deadband (`Heartbeat = 30 s`):** `0,3 °C` → `75 gói` (`-83,55%`); **`0,5 °C` → `61 gói` (`-86,62%`, chọn tối ưu khớp sai số `±0,5 °C` DHT22)**; `1,0 °C` → `55 gói` (`-87,94%`).
- **Chịu tải `5..300` node ảo (`aMQTT`):** `0,0%` mất gói ở cả 6 mức tải, `P95` tăng từ `9,53 ms` (`N=5`) lên `294,85 ms` (`N=300`), tốc độ `1.306,8 – 2.262,3 gói/s`.

---

## 6. Hướng dẫn cài đặt và chạy nhanh

```bash
# 1. Tạo môi trường ảo & cài thư viện
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt

# 2. Chuyển sang từng nhánh để xem / tích hợp phần việc từng thành viên
git checkout feat/sang-nodes-wokwi      # Firmware 4 mạch ESP32 trên Wokwi
git checkout feat/quang-edge-gateway    # EdgeEngine, EdgeGatewayService & Đối chứng 300s
git checkout feat/quoc-cloud-testing    # Broker aMQTT Argon2, Flask/SQLite Dashboard, TC01-TC10, Load Test
```
