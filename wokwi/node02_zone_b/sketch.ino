/*
 * NODE_02 - Buồng mát Zone B (2 .. 6 °C)
 * Phân việc: Nguyễn Hoài Sang (24139043) - Nhánh feat/sang-nodes-wokwi
 * Link Wokwi: https://wokwi.com/projects/484432847128641537
 *
 * Sơ đồ chân GPIO:
 *   - DHT22 DATA            -> GPIO 15 (khởi tạo mặc định 4 °C, 65%)
 *   - Nút gửi trùng seq     -> GPIO 4  (INPUT_PULLUP, nhấn nối GND)
 *   - LED trạng thái        -> GPIO 2  (LED tích hợp trên ESP32)
 */
#include <WiFi.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>
#include <DHT.h>

const char* WIFI_SSID    = "Wokwi-GUEST";
const char* WIFI_PASS    = "";
const int   WIFI_CHANNEL = 6;

const char* MQTT_HOST   = "broker.emqx.io";
const int   MQTT_PORT   = 1883;
const char* MQTT_USER   = "";
const char* MQTT_PASS   = "";

const char* NODE_ID     = "NODE_02";
const char* ZONE_NAME   = "B";
const char* MQTT_PREFIX = "hcmute/iot/24139043/coldstorage";

String topicRaw    = String(MQTT_PREFIX) + "/node/NODE_02/raw";
String topicStatus = String(MQTT_PREFIX) + "/node/NODE_02/status";
String topicCmd    = String(MQTT_PREFIX) + "/node/NODE_02/cmd";
String topicAck    = String(MQTT_PREFIX) + "/node/NODE_02/ack";

#define DHT_PIN     15
#define DHT_TYPE    DHT22
#define DUP_BTN_PIN 4
#define STATUS_LED  2

DHT dht(DHT_PIN, DHT_TYPE);
WiFiClient wifiClient;
PubSubClient mqtt(wifiClient);

unsigned long lastSendMs = 0;
unsigned long lastBtnMs  = 0;
const unsigned long SEND_PERIOD_MS = 2000;
uint32_t seqCounter      = 0;
String lastRawPayload    = "";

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
  if (deserializeJson(doc, body)) return;
  const char* nodeId = doc["node_id"] | "";
  const char* cid    = doc["id"]      | "";
  const char* target = doc["target"]  | "";
  const char* action = doc["action"]  | "";

  if (String(nodeId) != NODE_ID || strlen(cid) == 0) return;
  if ((String(target) != "BUZZER" && String(target) != "LED") ||
      (String(action) != "ON" && String(action) != "OFF")) return;
  if (isDuplicateCmd(cid)) {
    Serial.printf("[CMD] Bỏ qua lệnh trùng id=%s\n", cid);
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
  unsigned long t0 = millis();
  while (WiFi.status() != WL_CONNECTED && millis() - t0 < 15000) delay(250);
}

void ensureMqttConnected() {
  if (mqtt.connected()) return;
  String clientId = String("nhom7-node02-") + String((uint32_t)ESP.getEfuseMac(), HEX);
  bool ok = strlen(MQTT_USER) > 0
      ? mqtt.connect(clientId.c_str(), MQTT_USER, MQTT_PASS, topicStatus.c_str(), 1, true, "offline")
      : mqtt.connect(clientId.c_str(), topicStatus.c_str(), 1, true, "offline");
  if (ok) {
    mqtt.publish(topicStatus.c_str(), "online", true);
    mqtt.subscribe(topicCmd.c_str(), 1);
  }
}

void setup() {
  Serial.begin(115200);
  pinMode(DUP_BTN_PIN, INPUT_PULLUP);
  pinMode(STATUS_LED, OUTPUT);
  dht.begin();

  ensureWiFiConnected();
  mqtt.setServer(MQTT_HOST, MQTT_PORT);
  mqtt.setBufferSize(512);
  mqtt.setKeepAlive(10);
  mqtt.setCallback(onMqttMessage);
  ensureMqttConnected();
}

void loop() {
  ensureWiFiConnected();
  ensureMqttConnected();
  mqtt.loop();

  // Nhấn nút xanh -> phát lại đúng gói vừa gửi (trùng seq, không tăng seqCounter)
  if (digitalRead(DUP_BTN_PIN) == LOW && millis() - lastBtnMs > 300) {
    lastBtnMs = millis();
    if (lastRawPayload.length() > 0) {
      mqtt.publish(topicRaw.c_str(), lastRawPayload.c_str());
      Serial.printf("[DUP] %s\n", lastRawPayload.c_str());
    }
  }

  if (millis() - lastSendMs >= SEND_PERIOD_MS) {
    lastSendMs = millis();
    float t = dht.readTemperature();
    float h = dht.readHumidity();
    if (isnan(t) || isnan(h)) {
      t = 4.0f;
      h = 65.0f;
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
    lastRawPayload = String(buf);
    mqtt.publish(topicRaw.c_str(), buf);
    Serial.printf("[RAW] %s\n", buf);
  }
  delay(10);
}
