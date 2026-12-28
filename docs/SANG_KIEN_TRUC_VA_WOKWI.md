# Tài liệu Phần việc – Nguyễn Hoài Sang (`24139043`)

**Nhánh Git:** `feat/sang-nodes-wokwi`  
**Phạm vi:** Thiết kế kiến trúc 5 lớp, cây 8 Topic MQTT, sơ đồ chân Pinout và triển khai 04 mạch mô phỏng ESP32 trên Wokwi.

## 1. Liên kết 4 dự án Wokwi chính thức
- **NODE_01 (Buồng cấp đông Zone A):** https://wokwi.com/projects/484432608673000449
- **NODE_02 (Buồng mát Zone B):** https://wokwi.com/projects/484432847128641537
- **NODE_03 (Cửa kho + Còi Buzzer & LED đỏ):** https://wokwi.com/projects/484432995658395649
- **GATEWAY_LCD (LCD I2C 20×4 tại chỗ):** https://wokwi.com/projects/484433068824893441

## 2. Bảng phân bố chân GPIO (Pinout)

| Mạch ESP32 | Linh kiện | Chân GPIO | Ghi chú kỹ thuật |
| :--- | :--- | :---: | :--- |
| `NODE_01` | DHT22 DATA | `GPIO 15` | Mặc định `-18 °C`, `70%` |
| `NODE_01` | Nút đỏ tiêm gai `+48.5 °C` | `GPIO 4` | `INPUT_PULLUP`, nhấn nối `GND` |
| `NODE_02` | DHT22 DATA | `GPIO 15` | Mặc định `4 °C`, `65%` |
| `NODE_02` | Nút xanh gửi trùng `seq` | `GPIO 4` | `INPUT_PULLUP`, nhấn nối `GND` |
| `NODE_03` | DHT22 DATA | `GPIO 15` | Mặc định `5 °C`, `60%` |
| `NODE_03` | Công tắc trượt cửa | `GPIO 4` | `INPUT_PULLUP` (`LOW`=đóng, `HIGH`=mở) |
| `NODE_03` | Còi Buzzer | `GPIO 18` | Kích hoạt âm báo tại chỗ (`2 kHz`) |
| `NODE_03` | LED đỏ báo động | `GPIO 19` | Nối qua điện trở hạn dòng `220 Ω` về `GND` |
| `GATEWAY_LCD` | LCD I2C 20×4 (`0x27`) | `GPIO 21` (SDA), `GPIO 22` (SCL) | Cấp nguồn `5V` và `GND` |

## 3. Năm kỹ thuật cốt lõi trong Firmware ESP32
1. Cố định kênh WiFi 6 (`WiFi.begin("Wokwi-GUEST", "", 6)`) tránh timeout quét kênh ảo.
2. Lập lịch gửi `2 s/lần` không chặn bằng `millis()` + `delay(10)` để `mqtt.loop()` nhận lệnh ngay.
3. Mở rộng bộ đệm `mqtt.setBufferSize(512)` và cấu hình `keepalive = 10 s` kèm LWT `"offline"` (retained).
4. Tự đăng ký lại `node/<id>/cmd` (QoS 1) trong `ensureMqttConnected()`.
5. Mảng vòng `recentCmdIds[8]` (`isDuplicateCmd()` + `rememberCmdId()`) chống chạy trùng lệnh QoS 1 và bỏ qua lệnh sai `target`/`action`.
