/*
 * NODE_03 - Khu vực cửa kho (< 8 °C, đóng kín) + Còi Buzzer + LED đỏ báo động
 * Phân việc: Nguyễn Hoài Sang (24139043) - Nhánh feat/sang-nodes-wokwi
 * Link Wokwi: https://wokwi.com/projects/484432995658395649
 *
 * Sơ đồ chân GPIO:
 *   - DHT22 DATA      -> GPIO 15 (khởi tạo mặc định 5 °C, 60%)
 *   - Công tắc cửa    -> GPIO 4  (INPUT_PULLUP: LOW = đóng kín, HIGH = mở cửa)
 *   - Còi Buzzer      -> GPIO 18
 *   - LED đỏ báo động -> GPIO 19 (qua điện trở 220 Ohm về GND)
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

const char* NODE_ID     = "NODE_03";
const char* ZONE_NAME   = "DOOR";
const char* MQTT_PREFIX = "hcmute/iot/24139043/coldstorage";

String topicRaw    = String(MQTT_PREFIX) + "/node/NODE_03/raw";
String topicStatus = String(MQTT_PREFIX) + "/node/NODE_03/status";
String topicCmd    = String(MQTT_PREFIX) + "/node/NODE_03/cmd";
String topicAck    = String(MQTT_PREFIX) + "/node/NODE_03/ack";

#define DHT_PIN       15
#define DHT_TYPE      DHT22
#define DOOR_SW_PIN   4
#define BUZZER_PIN    18
#define ALARM_LED_PIN 19

DHT dht(DHT_PIN, DHT_TYPE);
WiFiClient wifiClient;
PubSubClient mqtt(wifiClient);

unsigned long lastSendMs = 0;
const unsigned long SEND_PERIOD_MS = 2000;
uint32_t seqCounter      = 0;
bool prevDoorOpen        = false;
bool buzzerOn            = false;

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

void setAlarmHardware(const String& target, bool on) {
  if (target == "BUZZER") {
    buzzerOn = on;
    if (on) {
      tone(BUZZER_PIN, 2000);
      digitalWrite(ALARM_LED_PIN, HIGH);
    } else {
      noTone(BUZZER_PIN);
      digitalWrite(ALARM_LED_PIN, LOW);
    }
  } else if (target == "LED") {
    digitalWrite(ALARM_LED_PIN, on ? HIGH : LOW);
  }
}

void onMqttMessage(char* topic, byte* payload, unsigned int length) {
  String body;
  body.reserve(length + 1);
  for (unsigned int i = 0; i < length; i++) body += (char)payload[i];

  JsonDocument doc;
  if (deserializeJson(doc, body)) {
    Serial.println("[CMD] Bỏ qua gói JSON không hợp lệ");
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
    Serial.printf("[CMD] Bỏ qua lệnh sai cấu trúc: %s\n", body.c_str());
    return;
  }
  if (isDuplicateCmd(cid)) {
    Serial.printf("[CMD] Bỏ qua lệnh trùng id=%s\n", cid);
    return;
  }

  rememberCmdId(cid);
  bool on = (String(action) == "ON");
  setAlarmHardware(String(target), on);
  Serial.printf("[CMD] Thực thi %s -> %s (id=%s)\n", target, action, cid);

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

void publishTelemetry(const char* tag, bool doorOpen) {
  float t = dht.readTemperature();
  float h = dht.readHumidity();
  if (isnan(t) || isnan(h)) {
    t = 5.0f;
    h = 60.0f;
  }
  seqCounter++;
  JsonDocument doc;
  doc["node_id"]   = NODE_ID;
  doc["zone"]      = ZONE_NAME;
  doc["seq"]       = seqCounter;
  doc["temp_c"]    = roundf(t * 10.0f) / 10.0f;
  doc["hum_pct"]   = roundf(h * 10.0f) / 10.0f;
  doc["door_open"] = doorOpen;

  char buf[256];
  serializeJson(doc, buf, sizeof(buf));
  mqtt.publish(topicRaw.c_str(), buf);
  Serial.printf("[%s] %s\n", tag, buf);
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
  String clientId = String("nhom7-node03-") + String((uint32_t)ESP.getEfuseMac(), HEX);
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
  pinMode(DOOR_SW_PIN, INPUT_PULLUP);
  pinMode(BUZZER_PIN, OUTPUT);
  pinMode(ALARM_LED_PIN, OUTPUT);
  digitalWrite(ALARM_LED_PIN, LOW);
  dht.begin();
  prevDoorOpen = (digitalRead(DOOR_SW_PIN) == HIGH);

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

  bool doorOpen = (digitalRead(DOOR_SW_PIN) == HIGH);
  // Phát tức thời ngay khi cửa đóng/mở (không cần đợi chu kỳ 2 giây)
  if (doorOpen != prevDoorOpen) {
    prevDoorOpen = doorOpen;
    publishTelemetry("DOOR_INSTANT", doorOpen);
  }

  if (millis() - lastSendMs >= SEND_PERIOD_MS) {
    lastSendMs = millis();
    publishTelemetry("RAW", doorOpen);
  }
  delay(10);
}
