// ESP32-S3: nhận biến động số dư qua MQTT và in ra Serial.
//
// Luồng chạy:
//   1. Đọc MAC từ eFuse làm định danh (device_id = MQTT client id).
//   2. Kết nối Wi-Fi (SSID/mật khẩu nạp qua serial, lưu NVS).
//   3. POST /api/devices/register -> backend trả về broker, tài khoản MQTT, topic.
//   4. Kết nối MQTT (persistent session, LWT), subscribe config + control.
//   5. Nhận payment.success -> in ra Serial -> gửi ack theo cmd_id.
//
// Lệnh serial: help, info, scan, ssid <ten>, pass <mat khau>, server <url>,
//              token <gia tri>, wifi, register, reset, reboot

#include <Arduino.h>
#include <WiFi.h>
#include <HTTPClient.h>
#include <Preferences.h>
#include <ArduinoJson.h>
#include <time.h>
#include "esp_system.h"
#if __has_include("esp_mac.h")
#include "esp_mac.h"
#endif
#include "mqtt_client.h"
#include "hal/usb_serial_jtag_ll.h"

#ifndef FW_VERSION
#define FW_VERSION "0.0.0"
#endif
#ifndef DEFAULT_PROVISION_TOKEN
#define DEFAULT_PROVISION_TOKEN ""
#endif
#define HW_NAME "ESP32-S3"

static const uint32_t HEARTBEAT_MS = 30000;
static const uint32_t WIFI_RETRY_MS = 20000;
static const uint32_t REGISTER_RETRY_MS = 15000;

// ---------------------------------------------------------------------------
// Trạng thái
// ---------------------------------------------------------------------------
static Preferences prefs;
static SemaphoreHandle_t stateMutex;  // bảo vệ topic/config (dùng chung giữa loop và task MQTT)
static SemaphoreHandle_t nvsMutex;    // bảo vệ Preferences

static String macHex;

// Do người dùng nạp qua serial
static String cfgSsid, cfgPass, cfgServer, cfgToken;

// Do backend cấp, lưu NVS để khởi động lại vẫn chạy được khi server tạm không truy cập được
static String mHost, mClientId, mUser, mPass;
static uint16_t mPort = 0;
static String qrName, vaAccount;
static int32_t configVersion = 0;
static String tControl, tResponse, tData, tStatus, tConfig;

static esp_mqtt_client_handle_t mqtt = nullptr;
static volatile bool mqttConnected = false;
static volatile uint32_t nextHeartbeatAt = 0;

static bool wifiStarted = false;
static volatile bool wifiUp = false;
static uint32_t lastWifiAttempt = 0;
static bool timeConfigured = false;
static bool registeredThisBoot = false;
static uint32_t nextRegisterAt = 0;
static uint32_t nextHintAt = 0;
static uint32_t offlineUntil = 0;  // lệnh test "offline <giay>": tắt Wi-Fi tới thời điểm này

// Chống xử lý trùng: nhớ 32 cmd_id gần nhất (lưu cả NVS để qua được lần khởi động lại)
static const int SEEN_MAX = 32;
static String seenIds[SEEN_MAX];
static int seenPos = 0;

// ---------------------------------------------------------------------------
// Tiện ích
// ---------------------------------------------------------------------------
struct Lock {
  SemaphoreHandle_t m;
  explicit Lock(SemaphoreHandle_t mm) : m(mm) { xSemaphoreTake(m, portMAX_DELAY); }
  ~Lock() { xSemaphoreGive(m); }
};

// Console qua cổng USB-Serial/JTAG (COM3).
// Lõi Arduino 2.0.x bật CONFIG_ESP_CONSOLE_SECONDARY_USB_SERIAL_JTAG: stdout của ESP-IDF đã tự
// ghi ra cổng USB này. Nếu dùng thêm HWCDC (Serial) thì có hai bên cùng ghi một FIFO và log bị
// cắt xén. Vì vậy firmware in bằng stdout (cùng đường với IDF) và tự đọc lệnh từ RX FIFO.
static SemaphoreHandle_t printMutex;

static void writeOut(const String &s) {
  Lock l(printMutex);
  fwrite(s.c_str(), 1, s.length(), stdout);
  fflush(stdout);
}

// Gom nhiều dòng thành một khối rồi in một lần
struct Block {
  String s;
  Block &f(const char *fmt, ...) __attribute__((format(printf, 2, 3))) {
    char buf[256];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(buf, sizeof buf, fmt, ap);
    va_end(ap);
    s += buf;
    s += '\n';
    return *this;
  }
  void print() { writeOut(s); }
};

static void logf(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
static void logf(const char *fmt, ...) {
  char buf[400];
  va_list ap;
  va_start(ap, fmt);
  vsnprintf(buf, sizeof buf, fmt, ap);
  va_end(ap);
  char line[440];
  snprintf(line, sizeof line, "[%8.1fs] %s\n", millis() / 1000.0, buf);
  writeOut(String(line));
}

static String readMac() {
  uint8_t m[6] = {0};
  esp_efuse_mac_get_default(m);  // MAC gốc trong eFuse, không đổi khi nạp firmware mới
  char b[13];
  snprintf(b, sizeof b, "%02X%02X%02X%02X%02X%02X", m[0], m[1], m[2], m[3], m[4], m[5]);
  return String(b);
}

static String formatVnd(long v) {
  String s = String(v < 0 ? -v : v);
  for (int i = (int)s.length() - 3; i > 0; i -= 3) s = s.substring(0, i) + "." + s.substring(i);
  return v < 0 ? "-" + s : s;
}

static void nvsPutString(const char *key, const String &value) {
  Lock l(nvsMutex);
  prefs.begin("cfg", false);
  prefs.putString(key, value);
  prefs.end();
}

static void loadSettings() {
  Lock l(nvsMutex);
  prefs.begin("cfg", false);
  cfgSsid = prefs.getString("ssid", "");
  cfgPass = prefs.getString("pass", "");
  cfgServer = prefs.getString("server", "");
  cfgToken = prefs.getString("token", DEFAULT_PROVISION_TOKEN);
  mHost = prefs.getString("m_host", "");
  mPort = prefs.getUShort("m_port", 0);
  mClientId = prefs.getString("m_cid", "");
  mUser = prefs.getString("m_user", "");
  mPass = prefs.getString("m_pass", "");
  qrName = prefs.getString("qr", "");
  vaAccount = prefs.getString("va", "");
  configVersion = prefs.getInt("cfg_ver", 0);
  tControl = prefs.getString("t_ctrl", "");
  tResponse = prefs.getString("t_resp", "");
  tData = prefs.getString("t_data", "");
  tStatus = prefs.getString("t_stat", "");
  tConfig = prefs.getString("t_cfg", "");
  String seen = prefs.getString("seen", "");
  prefs.end();

  // Topic trạng thái/cấu hình chỉ phụ thuộc MAC, dùng mặc định trước khi backend cấp
  if (tStatus.isEmpty()) tStatus = "devices/" + macHex + "/status";
  if (tConfig.isEmpty()) tConfig = "devices/" + macHex + "/config";

  int start = 0;
  while (start < (int)seen.length() && seenPos < SEEN_MAX) {
    int comma = seen.indexOf(',', start);
    if (comma < 0) comma = seen.length();
    if (comma > start) seenIds[seenPos++] = seen.substring(start, comma);
    start = comma + 1;
  }
  seenPos %= SEEN_MAX;
}

static void saveMqttCredentials() {
  Lock l(nvsMutex);
  prefs.begin("cfg", false);
  prefs.putString("m_host", mHost);
  prefs.putUShort("m_port", mPort);
  prefs.putString("m_cid", mClientId);
  prefs.putString("m_user", mUser);
  prefs.putString("m_pass", mPass);
  prefs.end();
}

static void saveTopics() {
  Lock l(nvsMutex);
  prefs.begin("cfg", false);
  prefs.putString("qr", qrName);
  prefs.putString("va", vaAccount);
  prefs.putInt("cfg_ver", configVersion);
  prefs.putString("t_ctrl", tControl);
  prefs.putString("t_resp", tResponse);
  prefs.putString("t_data", tData);
  prefs.putString("t_stat", tStatus);
  prefs.putString("t_cfg", tConfig);
  prefs.end();
}

static bool alreadySeen(const char *id) {
  for (int i = 0; i < SEEN_MAX; i++)
    if (seenIds[i].length() && seenIds[i] == id) return true;
  return false;
}

static void rememberId(const char *id) {
  seenIds[seenPos] = id;
  seenPos = (seenPos + 1) % SEEN_MAX;
  String joined;
  for (int i = 0; i < SEEN_MAX; i++) {
    if (seenIds[i].isEmpty()) continue;
    if (joined.length()) joined += ',';
    joined += seenIds[i];
  }
  nvsPutString("seen", joined);
}

// ---------------------------------------------------------------------------
// MQTT: gửi đi
// ---------------------------------------------------------------------------
static void publishJson(const String &topic, JsonDocument &doc, bool retain) {
  if (!mqtt || topic.isEmpty()) return;
  String s;
  serializeJson(doc, s);
  esp_mqtt_client_publish(mqtt, topic.c_str(), s.c_str(), s.length(), 1, retain ? 1 : 0);
}

static void publishStatus(const char *reason) {
  JsonDocument d;
  d["online"] = true;
  d["reason"] = reason;
  d["fw"] = FW_VERSION;
  d["ip"] = WiFi.localIP().toString();
  d["rssi"] = WiFi.RSSI();
  d["uptime_s"] = millis() / 1000;
  d["heap"] = ESP.getFreeHeap();
  String topic;
  {
    Lock l(stateMutex);
    d["qr_name"] = qrName;
    d["config_version"] = configVersion;
    topic = tStatus;
  }
  publishJson(topic, d, true);
}

static void sendAck(const char *cmdId, const char *type, const char *status) {
  String topic;
  {
    Lock l(stateMutex);
    topic = tResponse;
  }
  JsonDocument d;
  d["cmd_id"] = cmdId;
  d["type"] = type;
  d["status"] = status;
  d["at"] = (uint32_t)time(nullptr);
  publishJson(topic, d, false);
}

// ---------------------------------------------------------------------------
// Cấu hình từ backend (qua HTTP đăng ký hoặc qua topic config)
// ---------------------------------------------------------------------------
static void applyConfig(JsonVariantConst c, const char *source) {
  int32_t ver = c["config_version"] | 0;
  JsonVariantConst t = c["topics"];
  String newCtrl = t["control"] | "";
  if (newCtrl.isEmpty()) {
    logf("[CONFIG] Cau hinh tu %s thieu topic control, bo qua", source);
    return;
  }

  String oldCtrl;
  bool changed;
  {
    Lock l(stateMutex);
    if (ver < configVersion) {
      logf("[CONFIG] Bo qua config v%d cu hon ban dang dung v%d", ver, configVersion);
      return;
    }
    oldCtrl = tControl;
    changed = ver != configVersion || newCtrl != tControl;
    configVersion = ver;
    qrName = c["qr_name"] | qrName.c_str();
    vaAccount = c["va_account"] | vaAccount.c_str();
    tControl = newCtrl;
    tResponse = t["response"] | tResponse.c_str();
    tData = t["data"] | tData.c_str();
    tStatus = t["status"] | tStatus.c_str();
    tConfig = t["config"] | tConfig.c_str();
  }

  if (changed) saveTopics();

  // Đổi topic khi đang kết nối: subscribe topic mới trước, bỏ topic cũ sau
  if (mqtt && mqttConnected && newCtrl != oldCtrl) {
    esp_mqtt_client_subscribe(mqtt, newCtrl.c_str(), 1);
    if (oldCtrl.length()) esp_mqtt_client_unsubscribe(mqtt, oldCtrl.c_str());
    logf("[MQTT] Chuyen topic control: %s -> %s", oldCtrl.c_str(), newCtrl.c_str());
  }

  if (changed) {
    Block b;
    b.f("").f("--------------------------------------------------");
    b.f("  CAU HINH MOI v%d (tu %s)", (int)ver, source);
    b.f("  QR name       : %s", qrName.c_str());
    b.f("  Tai khoan VA  : %s", vaAccount.c_str());
    b.f("  Topic control : %s", newCtrl.c_str());
    b.f("--------------------------------------------------");
    b.print();
  } else {
    logf("[CONFIG] Config v%d khong doi (%s)", ver, source);
  }

  if (mqtt && mqttConnected) {
    JsonDocument ack;
    ack["type"] = "config.ack";
    ack["config_version"] = ver;
    ack["qr_name"] = qrName;
    String topic;
    {
      Lock l(stateMutex);
      topic = tResponse;
    }
    publishJson(topic, ack, false);
  }
}

// ---------------------------------------------------------------------------
// Lệnh từ backend
// ---------------------------------------------------------------------------
static void printPayment(JsonVariantConst c) {
  long amount = c["amount"] | 0L;
  Block b;
  b.f("").f("==================================================");
  b.f("  BIEN DONG SO DU:  +%s VND", formatVnd(amount).c_str());
  b.f("--------------------------------------------------");
  b.f("  Ma giao dich : %s", (const char *)(c["transaction_code"] | ""));
  b.f("  Noi dung     : %s", (const char *)(c["content"] | ""));
  b.f("  Ngan hang    : %s", (const char *)(c["bank"] | ""));
  b.f("  Tai khoan VA : %s", (const char *)(c["va_account"] | ""));
  b.f("  Thoi gian    : %s", (const char *)(c["paid_at"] | ""));
  b.f("  cmd_id       : %s", (const char *)(c["cmd_id"] | ""));
  b.f("==================================================").f("");
  b.print();
}

static void handleCommand(JsonVariantConst c) {
  const char *type = c["type"] | "";
  const char *cmdId = c["cmd_id"] | "";
  if (!*cmdId) {
    logf("[LENH] Thieu cmd_id, bo qua");
    return;
  }
  if (alreadySeen(cmdId)) {
    logf("[LENH] %s da xu ly roi (ban gui lai), khong in lai, chi gui lai ack", cmdId);
    sendAck(cmdId, type, "duplicate");
    return;
  }
  uint32_t expiresAt = c["expires_at"] | 0;
  time_t now = time(nullptr);
  bool clockOk = now > 1700000000;  // đã đồng bộ giờ qua SNTP
  if (expiresAt && clockOk && (uint32_t)now > expiresAt) {
    rememberId(cmdId);
    logf("[LENH] %s da het han %lus, chi ghi nhan, khong bao", cmdId, (unsigned long)(now - expiresAt));
    sendAck(cmdId, type, "expired");
    return;
  }
  rememberId(cmdId);

  if (!strcmp(type, "payment.success")) {
    printPayment(c);
  } else if (!strcmp(type, "display")) {
    logf("[HIEN THI] %s", (const char *)(c["text"] | ""));
  } else if (!strcmp(type, "ping")) {
    logf("[PING] pong");
  } else {
    logf("[LENH] Loai lenh chua ho tro: %s", type);
    sendAck(cmdId, type, "unsupported");
    return;
  }
  sendAck(cmdId, type, "done");
}

static bool isOwnControlTopic(const String &topic) {
  // qr/<bat ky>/<MAC>/control: kể cả topic cũ trước khi đổi QR vẫn là của máy này
  return topic.startsWith("qr/") && topic.endsWith("/" + macHex + "/control");
}

static void handleData(esp_mqtt_event_handle_t e) {
  if (e->current_data_offset != 0 || e->data_len != e->total_data_len) {
    logf("[MQTT] Tin qua lon (%d byte), bo qua", e->total_data_len);
    return;
  }
  String topic;
  topic.reserve(e->topic_len);
  for (int i = 0; i < e->topic_len; i++) topic += e->topic[i];

  String cfgTopic;
  {
    Lock l(stateMutex);
    cfgTopic = tConfig;
  }
  if (e->data_len == 0) {
    if (topic == cfgTopic) logf("[CONFIG] Server da xoa cau hinh cua may nay");
    return;
  }

  JsonDocument doc;
  DeserializationError err = deserializeJson(doc, e->data, e->data_len);
  if (err) {
    logf("[MQTT] JSON loi tren %s: %s", topic.c_str(), err.c_str());
    return;
  }
  if (topic == cfgTopic) {
    applyConfig(doc.as<JsonVariantConst>(), "mqtt");
  } else if (isOwnControlTopic(topic)) {
    handleCommand(doc.as<JsonVariantConst>());
  } else {
    logf("[MQTT] Tin tu topic khong mong doi: %s", topic.c_str());
  }
}

static void onMqttEvent(void *, esp_event_base_t, int32_t eventId, void *eventData) {
  auto e = static_cast<esp_mqtt_event_handle_t>(eventData);
  switch ((esp_mqtt_event_id_t)eventId) {
    case MQTT_EVENT_CONNECTED: {
      mqttConnected = true;
      nextHeartbeatAt = millis() + HEARTBEAT_MS;
      String cfgTopic, ctrlTopic;
      {
        Lock l(stateMutex);
        cfgTopic = tConfig;
        ctrlTopic = tControl;
      }
      logf("[MQTT] Da ket noi broker");
      publishStatus("connected");
      esp_mqtt_client_subscribe(mqtt, cfgTopic.c_str(), 1);
      logf("[MQTT] Subscribe %s", cfgTopic.c_str());
      if (ctrlTopic.length()) {
        esp_mqtt_client_subscribe(mqtt, ctrlTopic.c_str(), 1);
        logf("[MQTT] Subscribe %s", ctrlTopic.c_str());
      }
      break;
    }
    case MQTT_EVENT_DISCONNECTED:
      if (mqttConnected) logf("[MQTT] Mat ket noi broker, se tu ket noi lai");
      mqttConnected = false;
      break;
    case MQTT_EVENT_SUBSCRIBED:
      logf("[MQTT] Broker xac nhan subscribe (msg_id=%d)", e->msg_id);
      break;
    case MQTT_EVENT_DATA:
      handleData(e);
      break;
    case MQTT_EVENT_ERROR:
      if (e->error_handle->error_type == MQTT_ERROR_TYPE_CONNECTION_REFUSED) {
        logf("[MQTT] Broker tu choi ket noi, ma %d (sai tai khoan hoac client id?)", e->error_handle->connect_return_code);
      } else if (e->error_handle->error_type == MQTT_ERROR_TYPE_TCP_TRANSPORT) {
        logf("[MQTT] Khong ket noi duoc TCP (errno %d). Kiem tra IP, cong, firewall", e->error_handle->esp_transport_sock_errno);
      }
      break;
    default:
      break;
  }
}

static void stopMqtt() {
  if (!mqtt) return;
  esp_mqtt_client_stop(mqtt);
  esp_mqtt_client_destroy(mqtt);
  mqtt = nullptr;
  mqttConnected = false;
}

static void startMqtt() {
  if (mqtt || mHost.isEmpty() || mPort == 0 || mClientId.isEmpty()) return;
  static String uri;
  static const char *willMsg = "{\"online\":false,\"reason\":\"lwt\"}";
  uri = "mqtt://" + mHost + ":" + String(mPort);
  String willTopic;
  {
    Lock l(stateMutex);
    willTopic = tStatus;
  }

  esp_mqtt_client_config_t c = {};
  c.uri = uri.c_str();
  c.client_id = mClientId.c_str();
  c.username = mUser.c_str();
  c.password = mPass.c_str();
  c.lwt_topic = willTopic.c_str();  // esp-mqtt sao chép chuỗi khi init
  c.lwt_msg = willMsg;
  c.lwt_qos = 1;
  c.lwt_retain = 1;
  c.keepalive = 30;
  c.disable_clean_session = true;  // persistent session: broker giữ tin QoS 1 khi máy offline
  c.buffer_size = 2048;
  c.reconnect_timeout_ms = 5000;
  c.network_timeout_ms = 10000;

  mqtt = esp_mqtt_client_init(&c);
  if (!mqtt) {
    logf("[MQTT] Khoi tao client that bai");
    return;
  }
  esp_mqtt_client_register_event(mqtt, (esp_mqtt_event_id_t)ESP_EVENT_ANY_ID, onMqttEvent, nullptr);
  esp_mqtt_client_start(mqtt);
  logf("[MQTT] Dang ket noi %s (client_id=%s)", uri.c_str(), mClientId.c_str());
}

// ---------------------------------------------------------------------------
// Đăng ký với backend
// ---------------------------------------------------------------------------
static bool doRegister() {
  if (cfgServer.isEmpty()) {
    logf("[DANG KY] Chua co dia chi server. Go: server http://<ip may tinh>:3000");
    return false;
  }
  String url = cfgServer;
  while (url.endsWith("/")) url.remove(url.length() - 1);
  url += "/api/devices/register";
  logf("[DANG KY] POST %s", url.c_str());

  HTTPClient http;
  http.setConnectTimeout(5000);
  http.setTimeout(8000);
  if (!http.begin(url)) {
    logf("[DANG KY] URL khong hop le: %s", url.c_str());
    return false;
  }
  http.addHeader("Content-Type", "application/json");
  http.addHeader("X-Provision-Token", cfgToken);

  JsonDocument req;
  req["mac"] = macHex;
  req["firmware_version"] = FW_VERSION;
  req["hardware"] = HW_NAME;
  String body;
  serializeJson(req, body);

  int code = http.POST(body);
  String resp = code > 0 ? http.getString() : String();
  http.end();
  if (code != 200) {
    if (code > 0) logf("[DANG KY] That bai: HTTP %d %s", code, resp.c_str());
    else logf("[DANG KY] That bai: %s (server co dang chay? firewall?)", HTTPClient::errorToString(code).c_str());
    return false;
  }

  JsonDocument doc;
  if (deserializeJson(doc, resp)) {
    logf("[DANG KY] Phan hoi khong phai JSON");
    return false;
  }
  String host = doc["broker"] | "";
  uint16_t port = doc["port"] | 0;
  String cid = doc["mqtt"]["client_id"] | "";
  String user = doc["mqtt"]["username"] | "";
  String pass = doc["mqtt"]["password"] | "";
  if (host.isEmpty() || port == 0 || cid.isEmpty()) {
    logf("[DANG KY] Phan hoi thieu thong tin MQTT");
    return false;
  }

  bool credsChanged = host != mHost || port != mPort || cid != mClientId || user != mUser || pass != mPass;
  mHost = host;
  mPort = port;
  mClientId = cid;
  mUser = user;
  mPass = pass;
  if (credsChanged) saveMqttCredentials();

  logf("[DANG KY] OK: device_id=%s, qr_name=%s, broker=%s:%u",
       (const char *)(doc["device_id"] | ""), (const char *)(doc["qr_name"] | ""), host.c_str(), port);
  applyConfig(doc.as<JsonVariantConst>(), "dang ky");

  if (credsChanged && mqtt) {
    logf("[MQTT] Thong tin broker thay doi, ket noi lai");
    stopMqtt();
  }
  return true;
}

// ---------------------------------------------------------------------------
// Wi-Fi
// ---------------------------------------------------------------------------
static const char *wifiReasonHint(uint8_t reason) {
  switch (reason) {
    case WIFI_REASON_NO_AP_FOUND: return "khong thay mang (ESP32 chi bat duoc 2.4 GHz)";
    case WIFI_REASON_AUTH_FAIL:
    case WIFI_REASON_4WAY_HANDSHAKE_TIMEOUT:
    case WIFI_REASON_HANDSHAKE_TIMEOUT: return "co the sai mat khau";
    case WIFI_REASON_BEACON_TIMEOUT: return "mat song";
    default: return "";
  }
}

static void onWifiEvent(WiFiEvent_t ev, WiFiEventInfo_t info) {
  static uint8_t lastReason = 0;
  static uint32_t lastLog = 0;
  switch (ev) {
    case ARDUINO_EVENT_WIFI_STA_GOT_IP:
      wifiUp = true;
      lastReason = 0;
      logf("[WIFI] Da ket noi '%s', IP %s, RSSI %d dBm", WiFi.SSID().c_str(), WiFi.localIP().toString().c_str(), WiFi.RSSI());
      break;
    case ARDUINO_EVENT_WIFI_STA_DISCONNECTED: {
      uint8_t reason = info.wifi_sta_disconnected.reason;
      if (wifiUp || reason != lastReason || millis() - lastLog > 15000) {
        logf("[WIFI] Mat ket noi / chua vao duoc mang (ma %u) %s", reason, wifiReasonHint(reason));
        lastReason = reason;
        lastLog = millis();
      }
      wifiUp = false;
      break;
    }
    default:
      break;
  }
}

static void startWifi() {
  if (cfgSsid.isEmpty()) return;
  WiFi.disconnect(false);
  WiFi.begin(cfgSsid.c_str(), cfgPass.c_str());
  wifiStarted = true;
  lastWifiAttempt = millis();
  logf("[WIFI] Dang ket noi '%s'...", cfgSsid.c_str());
}

static void scanWifi() {
  // Quét chủ động trước; nếu không thấy gì thì quét thụ động (chỉ nghe beacon) để phân biệt
  // lỗi phát (TX) với lỗi thu (anten / RF).
  for (int round = 0; round < 2; round++) {
    bool passive = round == 1;
    logf("[WIFI] Quet %s (ESP32 chi thay mang 2.4 GHz)...", passive ? "thu dong" : "chu dong");
    int n = WiFi.scanNetworks(false, true, passive, passive ? 500 : 300);
    if (n < 0) {
      logf("[WIFI] Quet that bai, ma %d", n);
      continue;
    }
    logf("[WIFI] Thay %d mang", n);
    Block b;
    for (int i = 0; i < n; i++) {
      b.f("   %2d. %-32s %4d dBm  kenh %2d  %s", i + 1, WiFi.SSID(i).c_str(), (int)WiFi.RSSI(i), (int)WiFi.channel(i),
          WiFi.encryptionType(i) == WIFI_AUTH_OPEN ? "mang mo" : "co mat khau");
    }
    b.print();
    WiFi.scanDelete();
    if (n > 0) return;
  }
  logf("[WIFI] Khong thay mang nao ca hai cach quet. Kiem tra anten cua board (loai -1U can gan anten ngoai).");
}

// ---------------------------------------------------------------------------
// Serial console
// ---------------------------------------------------------------------------
static void printInfo() {
  Block b;
  {
    Lock l(stateMutex);
    String ip = WiFi.status() == WL_CONNECTED ? WiFi.localIP().toString() : String("chua ket noi");
    String broker = mHost.length() ? mHost + ":" + String(mPort) : String("(chua co)");
    b.f("").f("==================================================");
    b.f(" ESP32-S3 MQTT client   fw %s", FW_VERSION);
    b.f(" MAC (eFuse)    : %s  (device_id, MQTT client id)", macHex.c_str());
    b.f(" Wi-Fi          : %s  [%s]", cfgSsid.length() ? cfgSsid.c_str() : "(chua cau hinh)", ip.c_str());
    b.f(" Server         : %s", cfgServer.length() ? cfgServer.c_str() : "(chua cau hinh)");
    b.f(" MQTT broker    : %s  [%s]", broker.c_str(), mqttConnected ? "da ket noi" : "chua ket noi");
    b.f(" QR name        : %s  (config v%d)", qrName.length() ? qrName.c_str() : "(chua co)", (int)configVersion);
    b.f(" Tai khoan VA   : %s", vaAccount.length() ? vaAccount.c_str() : "(chua co)");
    b.f(" Topic control  : %s", tControl.length() ? tControl.c_str() : "(chua co)");
    b.f(" Topic status   : %s", tStatus.c_str());
    b.f(" Topic config   : %s", tConfig.c_str());
    b.f("==================================================");
  }
  b.print();
}

static void printHelp() {
  Block b;
  b.f("").f("Lenh:");
  b.f("  info               xem trang thai");
  b.f("  scan               quet mang Wi-Fi 2.4 GHz");
  b.f("  ssid <ten mang>    luu ten Wi-Fi");
  b.f("  pass <mat khau>    luu mat khau Wi-Fi va ket noi");
  b.f("  server <url>       vi du: server http://192.168.1.174:3000");
  b.f("  token <gia tri>    provision token (mac dinh theo firmware)");
  b.f("  wifi               ket noi lai Wi-Fi");
  b.f("  register           dang ky lai voi server");
  b.f("  offline <giay>     (test) tat Wi-Fi mot luc de gia lap mat mang");
  b.f("  reset              xoa toan bo cau hinh trong NVS");
  b.f("  reboot             khoi dong lai");
  b.print();
}

static void runCommand(const String &line) {
  int sp = line.indexOf(' ');
  String cmd = sp < 0 ? line : line.substring(0, sp);
  String arg = sp < 0 ? String() : line.substring(sp + 1);
  cmd.toLowerCase();

  if (cmd == "help") {
    printHelp();
  } else if (cmd == "info") {
    printInfo();
  } else if (cmd == "scan") {
    scanWifi();
  } else if (cmd == "ssid") {
    arg.trim();
    cfgSsid = arg;
    nvsPutString("ssid", arg);
    logf("[CAI DAT] SSID = '%s'. Tiep theo: pass <mat khau>", arg.c_str());
  } else if (cmd == "pass") {
    cfgPass = arg;  // không trim: mật khẩu có thể có khoảng trắng
    nvsPutString("pass", arg);
    logf("[CAI DAT] Da luu mat khau Wi-Fi (%u ky tu)", arg.length());
    startWifi();
  } else if (cmd == "server") {
    arg.trim();
    cfgServer = arg;
    nvsPutString("server", arg);
    logf("[CAI DAT] Server = %s", arg.c_str());
    registeredThisBoot = false;
    nextRegisterAt = 0;
  } else if (cmd == "token") {
    arg.trim();
    cfgToken = arg;
    nvsPutString("token", arg);
    logf("[CAI DAT] Da luu provision token");
    registeredThisBoot = false;
    nextRegisterAt = 0;
  } else if (cmd == "wifi") {
    startWifi();
  } else if (cmd == "offline") {
    // Giả lập mất mạng: tắt Wi-Fi đột ngột (không gửi MQTT DISCONNECT), broker sẽ phát LWT
    long sec = arg.toInt();
    if (sec <= 0) sec = 60;
    offlineUntil = millis() + (uint32_t)sec * 1000;
    WiFi.disconnect(true);
    logf("[TEST] Tat Wi-Fi %lds de gia lap mat mang", sec);
  } else if (cmd == "register") {
    registeredThisBoot = false;
    nextRegisterAt = 0;
  } else if (cmd == "reset") {
    {
      Lock l(nvsMutex);
      prefs.begin("cfg", false);
      prefs.clear();
      prefs.end();
    }
    logf("Da xoa cau hinh, khoi dong lai...");
    delay(300);
    ESP.restart();
  } else if (cmd == "reboot") {
    logf("Khoi dong lai...");
    delay(300);
    ESP.restart();
  } else {
    logf("Lenh khong ro: '%s'. Go help", cmd.c_str());
  }
}

static void handleSerial() {
  static String buf;
  uint8_t rx[64];
  int n;
  while (usb_serial_jtag_ll_rxfifo_data_available() && (n = usb_serial_jtag_ll_read_rxfifo(rx, sizeof rx)) > 0) {
    for (int i = 0; i < n; i++) {
      char ch = (char)rx[i];
      if (ch == '\r') continue;
      if (ch == '\n') {
        String l = buf;
        buf = "";
        if (l.length()) runCommand(l);
      } else if (buf.length() < 200) {
        buf += ch;
      }
    }
  }
}

// ---------------------------------------------------------------------------
void setup() {
  printMutex = xSemaphoreCreateMutex();
  stateMutex = xSemaphoreCreateMutex();
  nvsMutex = xSemaphoreCreateMutex();

  delay(1500);  // cho máy tính kịp mở cổng COM sau khi chip khởi động lại

  // Tắt log nội bộ của esp-mqtt/transport: chúng ghi thẳng ra cổng USB, chen vào log của firmware.
  // Firmware đã tự in thông báo lỗi MQTT dễ hiểu hơn.
  esp_log_level_set("MQTT_CLIENT", ESP_LOG_NONE);
  esp_log_level_set("TRANSPORT_BASE", ESP_LOG_NONE);
  esp_log_level_set("esp-tls", ESP_LOG_NONE);
  esp_log_level_set("TRANSPORT", ESP_LOG_NONE);

  macHex = readMac();
  loadSettings();
  printInfo();
  logf("Go 'help' de xem lenh.");

  WiFi.onEvent(onWifiEvent);
  WiFi.persistent(false);  // Wi-Fi lưu trong NVS riêng của firmware
  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true);
  if (cfgSsid.length()) startWifi();
}

void loop() {
  handleSerial();
  const uint32_t now = millis();

  if (cfgSsid.isEmpty()) {
    if ((int32_t)(now - nextHintAt) >= 0) {
      logf("Chua cau hinh Wi-Fi. Go: ssid <ten mang>, roi pass <mat khau>, roi server <url>");
      nextHintAt = now + 15000;
    }
    delay(20);
    return;
  }

  if (offlineUntil) {
    if ((int32_t)(now - offlineUntil) < 0) {
      delay(20);
      return;
    }
    offlineUntil = 0;
    logf("[TEST] Het thoi gian mat mang, bat lai Wi-Fi");
    WiFi.mode(WIFI_STA);
    startWifi();
  }

  if (WiFi.status() != WL_CONNECTED) {
    // Tự thử lại nếu cơ chế auto-reconnect của Arduino không kéo lại được
    if (!wifiStarted || now - lastWifiAttempt > WIFI_RETRY_MS) startWifi();
    delay(20);
    return;
  }

  if (!timeConfigured) {
    configTime(7 * 3600, 0, "pool.ntp.org", "time.google.com");
    timeConfigured = true;
  }

  if (!registeredThisBoot && (int32_t)(now - nextRegisterAt) >= 0) {
    if (doRegister()) {
      registeredThisBoot = true;
    } else {
      nextRegisterAt = now + REGISTER_RETRY_MS;
      if (mHost.length() && !mqtt) logf("[DANG KY] Tam dung cau hinh MQTT da luu trong NVS, se thu dang ky lai sau");
    }
  }

  if (!mqtt) startMqtt();

  if (mqttConnected && (int32_t)(now - nextHeartbeatAt) >= 0) {
    publishStatus("heartbeat");
    nextHeartbeatAt = now + HEARTBEAT_MS;
  }
  delay(20);
}
