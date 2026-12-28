/*
 * NODE_01 - Buồng cấp đông Zone A (-20 .. -15 °C, ngưỡng nguy hiểm > -12 °C)
 * Phân việc: Nguyễn Hoài Sang (24139043) - Nhánh feat/sang-nodes-wokwi
 * Link Wokwi: https://wokwi.com/projects/484432608673000449
 *
 * Sơ đồ chân GPIO:
 *   - DHT22 DATA              -> GPIO 15 (khởi tạo mặc định -18 °C, 70%)
 *   - Nút tiêm gai +48.5 °C   -> GPIO 4  (INPUT_PULLUP, nhấn nối GND)
 *   - LED trạng thái          -> GPIO 2  (LED tích hợp trên ESP32)
 */
#include <WiFi.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>
#include <DHT.h>

// 1. CẤU HÌNH MẠNG & MQTT (Khớp config.py - gốc hcmute/iot/24139043/coldstorage)
const char* WIFI_SSID    = "Wokwi-GUEST";
const char* WIFI_PASS    = "";
const int   WIFI_CHANNEL = 6;   // Cố định kênh 6 tránh timeout quét kênh ảo trên Wokwi

const char* MQTT_HOST   = "broker.emqx.io";
const int   MQTT_PORT   = 1883;
const char* MQTT_USER   = "";
const char* MQTT_PASS   = "";

const char* NODE_ID     = "NODE_01";
const char* ZONE_NAME   = "A";
const char* MQTT_PREFIX = "hcmute/iot/24139043/coldstorage";

String topicRaw    = String(MQTT_PREFIX) + "/node/NODE_01/raw";
String topicStatus = String(MQTT_PREFIX) + "/node/NODE_01/status";
String topicCmd    = String(MQTT_PREFIX) + "/node/NODE_01/cmd";
String topicAck    = String(MQTT_PREFIX) + "/node/NODE_01/ack";

// 2. PHẦN CỨNG & BIẾN TRẠNG THÁI
#define DHT_PIN       15
#define DHT_TYPE      DHT22
#define SPIKE_BTN_PIN 4
#define STATUS_LED    2

DHT dht(DHT_PIN, DHT_TYPE);
WiFiClient wifiClient;
PubSubClient mqtt(wifiClient);

unsigned long lastSendMs   = 0;
unsigned long lastBtnMs    = 0;
const unsigned long SEND_PERIOD_MS = 2000;
uint32_t seqCounter        = 0;
bool injectSpikeNext       = false;

// Mảng vòng 8 mã id gần nhất chống thực thi trùng lệnh QoS 1
String recentCmdIds[8];
int recentIdx = 0;

bool isDuplicateCmd(const String& cid) {
  for (int i = 0; i < 8; i++) {
    if (recentCmdIds[i].length() > 0 && recentCmdIds[i] == cid) return true;
  }
  return false;
}

void rememberCmdId(const String& cid) {
  recentCmdIds[recentIdx] = cid;
  recentIdx = (recentIdx + 1) % 8;
}

void onMqttMessage(char* topic, byte* payload, unsigned int length) {
  String body;
  body.reserve(length + 1);
  for (unsigned int i = 0; i < length; i++) body += (char)payload[i];

  JsonDocument doc;
  if (deserializeJson(doc, body)) {
    Serial.println("[CMD] Bỏ qua JSON sai định dạng");
    return;
  }
  const char* nodeId = doc["node_id"] | "";
  const char* cid    = doc["id"]      | "";
  const char* target = doc["target"]  | "";
  const char* action = doc["action"]  | "";

  if (String(nodeId) != NODE_ID || strlen(cid) == 0) return;
  bool validTarget = (String(target) == "BUZZER" || String(target) == "LED");
  bool validAction = (String(action) == "ON" || String(action) == "OFF");
  if (!validTarget || !validAction) {
    Serial.printf("[CMD] Bỏ qua lệnh không hợp lệ: target=%s action=%s\n", target, action);
    return;
  }
  if (isDuplicateCmd(cid)) {
    Serial.printf("[CMD] Phát hiện lệnh trùng id=%s -> bỏ qua\n", cid);
    return;
  }
  rememberCmdId(cid);
  if (String(target) == "LED") {
    digitalWrite(STATUS_LED, String(action) == "ON" ? HIGH : LOW);
  }
  JsonDocument ackDoc;
  ackDoc["node_id"] = NODE_ID;
  ackDoc["id"]      = cid;
  ackDoc["target"]  = target;
  ackDoc["action"]  = action;
  ackDoc["ok"]      = true;
  char ackBuf[256];
  serializeJson(ackDoc, ackBuf, sizeof(ackBuf));
  mqtt.publish(topicAck.c_str(), ackBuf);
}

void ensureWiFiConnected() {
  if (WiFi.status() == WL_CONNECTED) return;
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASS, WIFI_CHANNEL);
  Serial.print("[WiFi] Đang kết nối kênh 6");
  unsigned long t0 = millis();
  while (WiFi.status() != WL_CONNECTED && millis() - t0 < 15000) {
    delay(250);
    Serial.print(".");
  }
  Serial.printf("\n[WiFi] Đã kết nối, IP=%s\n", WiFi.localIP().toString().c_str());
}

void ensureMqttConnected() {
  if (mqtt.connected()) return;
  String clientId = String("nhom7-node01-") + String((uint32_t)ESP.getEfuseMac(), HEX);
  Serial.printf("[MQTT] Kết nối %s:%d ...\n", MQTT_HOST, MQTT_PORT);
  bool ok;
  if (strlen(MQTT_USER) > 0) {
    ok = mqtt.connect(clientId.c_str(), MQTT_USER, MQTT_PASS,
                      topicStatus.c_str(), 1, true, "offline");
  } else {
    ok = mqtt.connect(clientId.c_str(), topicStatus.c_str(), 1, true, "offline");
  }
  if (ok) {
    mqtt.publish(topicStatus.c_str(), "online", true);
    mqtt.subscribe(topicCmd.c_str(), 1);
    Serial.println("[MQTT] Thành công! Đã gửi online (retained) & subscribe cmd QoS 1");
  } else {
    Serial.printf("[MQTT] Lỗi rc=%d\n", mqtt.state());
  }
}

void setup() {
  Serial.begin(115200);
  pinMode(SPIKE_BTN_PIN, INPUT_PULLUP);
  pinMode(STATUS_LED, OUTPUT);
  digitalWrite(STATUS_LED, LOW);
  dht.begin();

  ensureWiFiConnected();
  mqtt.setServer(MQTT_HOST, MQTT_PORT);
  mqtt.setBufferSize(512);
  mqtt.setKeepAlive(10);      // Broker phát LWT offline sau tối đa 1,5 * 10 = 15s
  mqtt.setCallback(onMqttMessage);
  ensureMqttConnected();
}

void loop() {
  ensureWiFiConnected();
  ensureMqttConnected();
  mqtt.loop();

  // Kiểm tra nút đỏ tiêm nhiễu gai +48.5 °C (chống rung 300 ms)
  if (digitalRead(SPIKE_BTN_PIN) == LOW && millis() - lastBtnMs > 300) {
    lastBtnMs = millis();
    injectSpikeNext = true;
    Serial.println("[BTN] Đã kích hoạt tiêm nhiễu gai +48.5 °C cho gói tiếp theo!");
  }

  // Lập lịch gửi 2 giây/lần không chặn
  if (millis() - lastSendMs >= SEND_PERIOD_MS) {
    lastSendMs = millis();
    float t = dht.readTemperature();
    float h = dht.readHumidity();
    if (isnan(t) || isnan(h)) {
      t = -18.0f;
      h = 70.0f;
    }
    if (injectSpikeNext) {
      t = 48.5f;
      injectSpikeNext = false;
    }

    seqCounter++;
    JsonDocument doc;
    doc["node_id"] = NODE_ID;
    doc["zone"]    = ZONE_NAME;
    doc["seq"]     = seqCounter;
    doc["temp_c"]  = roundf(t * 10.0f) / 10.0f;
    doc["hum_pct"] = roundf(h * 10.0f) / 10.0f;

    char buf[256];
    serializeJson(doc, buf, sizeof(buf));
    mqtt.publish(topicRaw.c_str(), buf);
    Serial.printf("[RAW] %s\n", buf);
  }
  delay(10);
}
