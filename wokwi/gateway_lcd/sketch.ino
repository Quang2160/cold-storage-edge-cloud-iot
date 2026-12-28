/*
 * GATEWAY_LCD - Màn hình giám sát tại chỗ LCD I2C 20x4 đặt tại cửa kho lạnh
 * Phân việc: Nguyễn Hoài Sang (24139043) - Nhánh feat/sang-nodes-wokwi
 * Link Wokwi: https://wokwi.com/projects/484433068824893441
 *
 * Sơ đồ chân GPIO:
 *   - LCD I2C 20x4 (địa chỉ 0x27, nguồn 5V): SDA -> GPIO 21, SCL -> GPIO 22
 */
#include <WiFi.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>
#include <LiquidCrystal_I2C.h>

const char* WIFI_SSID    = "Wokwi-GUEST";
const char* WIFI_PASS    = "";
const int   WIFI_CHANNEL = 6;

const char* MQTT_HOST   = "broker.emqx.io";
const int   MQTT_PORT   = 1883;
const char* MQTT_USER   = "";
const char* MQTT_PASS   = "";

const char* MQTT_PREFIX = "hcmute/iot/24139043/coldstorage";
String topicEdgeSummary = String(MQTT_PREFIX) + "/edge/summary";
String topicRawAll      = String(MQTT_PREFIX) + "/node/+/raw";
String topicAlert       = String(MQTT_PREFIX) + "/alert";
String topicCmdNode3    = String(MQTT_PREFIX) + "/node/NODE_03/cmd";

LiquidCrystal_I2C lcd(0x27, 20, 4);
WiFiClient wifiClient;
PubSubClient mqtt(wifiClient);

float  tempA    = -18.0f;
float  tempB    = 4.0f;
float  tempDoor = 5.0f;
bool   doorOpen = false;
bool   alarmOn  = false;
String statusLine = "OK (BINH THUONG)";

void renderLcd() {
  char line[21];
  lcd.setCursor(0, 0);
  snprintf(line, sizeof(line), "KHO LANH [COI:%-3s]  ", alarmOn ? "BAT" : "TAT");
  lcd.print(line);

  lcd.setCursor(0, 1);
  snprintf(line, sizeof(line), "ZA:%5.1fC ZB:%5.1fC ", tempA, tempB);
  lcd.print(line);

  lcd.setCursor(0, 2);
  snprintf(line, sizeof(line), "CUA:%-4s  T:%5.1fC  ", doorOpen ? "MO" : "DONG", tempDoor);
  lcd.print(line);

  lcd.setCursor(0, 3);
  snprintf(line, sizeof(line), "TT: %-16s", statusLine.c_str());
  lcd.print(line);
}

void onMqttMessage(char* topic, byte* payload, unsigned int length) {
  String body;
  body.reserve(length + 1);
  for (unsigned int i = 0; i < length; i++) body += (char)payload[i];

  JsonDocument doc;
  if (deserializeJson(doc, body)) return;
  String t = String(topic);

  if (t == topicEdgeSummary) {
    if (!doc["zones"]["A"]["temp_c"].isNull())    tempA    = doc["zones"]["A"]["temp_c"].as<float>();
    if (!doc["zones"]["B"]["temp_c"].isNull())    tempB    = doc["zones"]["B"]["temp_c"].as<float>();
    if (!doc["zones"]["DOOR"]["temp_c"].isNull()) tempDoor = doc["zones"]["DOOR"]["temp_c"].as<float>();
    if (!doc["zones"]["DOOR"]["door_open"].isNull()) doorOpen = doc["zones"]["DOOR"]["door_open"].as<bool>();
  } else if (t.endsWith("/raw")) {
    const char* zone = doc["zone"] | "";
    if (String(zone) == "A")    tempA    = doc["temp_c"] | tempA;
    if (String(zone) == "B")    tempB    = doc["temp_c"] | tempB;
    if (String(zone) == "DOOR") {
      tempDoor = doc["temp_c"] | tempDoor;
      doorOpen = doc["door_open"] | doorOpen;
    }
  } else if (t == topicAlert) {
    const char* rule  = doc["rule"]  | "";
    const char* state = doc["state"] | "";
    if (String(state) == "ACTIVE") {
      statusLine = String(rule).substring(0, 16);
    } else if (String(state) == "CLEARED") {
      statusLine = "OK (BINH THUONG)";
    }
  } else if (t == topicCmdNode3) {
    const char* target = doc["target"] | "";
    const char* action = doc["action"] | "";
    if (String(target) == "BUZZER") {
      alarmOn = (String(action) == "ON");
    }
  }
  renderLcd();
}

void ensureWiFiConnected() {
  if (WiFi.status() == WL_CONNECTED) return;
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASS, WIFI_CHANNEL);
  unsigned long t0 = millis();
  while (WiFi.status() != WL_CONNECTED && millis() - t0 < 15000) delay(250);
  Serial.printf("[WiFi] Đã kết nối, IP=%s\n", WiFi.localIP().toString().c_str());
}

void ensureMqttConnected() {
  if (mqtt.connected()) return;
  String clientId = String("nhom7-lcd-") + String((uint32_t)ESP.getEfuseMac(), HEX);
  bool ok = strlen(MQTT_USER) > 0
      ? mqtt.connect(clientId.c_str(), MQTT_USER, MQTT_PASS)
      : mqtt.connect(clientId.c_str());
  if (ok) {
    mqtt.subscribe(topicEdgeSummary.c_str(), 1);
    mqtt.subscribe(topicRawAll.c_str(), 0);
    mqtt.subscribe(topicAlert.c_str(), 1);
    mqtt.subscribe(topicCmdNode3.c_str(), 1);
    Serial.println("[MQTT] GATEWAY_LCD đã kết nối thành công!");
  }
}

void setup() {
  Serial.begin(115200);
  lcd.init();
  lcd.backlight();
  renderLcd();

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
  delay(10);
}
