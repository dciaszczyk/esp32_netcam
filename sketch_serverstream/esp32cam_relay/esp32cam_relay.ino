#include <WiFi.h>
#include <WebSocketsClient.h>
#include "esp_camera.h"

//Ustawienia

const char*    WIFI_SSID   = "iprivate-4";
const char*    WIFI_PASS   = "Tciaszczyk1980";
const char*    SERVER_HOST = "172.16.102.243"; 
const uint16_t SERVER_PORT = 8765;
const char*    SERVER_PATH = "/esp?token=abc";   // token = --token serwera

#define TARGET_FPS    20
#define FRAME_SIZE    FRAMESIZE_VGA
#define JPEG_QUALITY  4        
#define XCLK_HZ       10000000

//Pinout

#define PWDN_GPIO_NUM   32
#define RESET_GPIO_NUM  -1
#define XCLK_GPIO_NUM    0
#define SIOD_GPIO_NUM   26
#define SIOC_GPIO_NUM   27
#define D7_GPIO_NUM     35
#define D6_GPIO_NUM     34
#define D5_GPIO_NUM     39
#define D4_GPIO_NUM     36
#define D3_GPIO_NUM     21
#define D2_GPIO_NUM     19
#define D1_GPIO_NUM     18
#define D0_GPIO_NUM      5
#define VSYNC_GPIO_NUM  25
#define HREF_GPIO_NUM   23
#define PCLK_GPIO_NUM   22

WebSocketsClient ws;
bool connected = false;
uint32_t frames = 0, bytes = 0, dropped = 0;

// Komendy z przeglądarki (przez serwer), np. "framesize:8", "quality:12", "hmirror:1"
void applyCommand(const uint8_t* payload, size_t length) {
  char cmd[32];
  length = min(length, sizeof(cmd) - 1);
  memcpy(cmd, payload, length);
  cmd[length] = 0;

  char key[16];
  int val;
  sensor_t* s = esp_camera_sensor_get();
  if (!s || sscanf(cmd, "%15[a-z]:%d", key, &val) != 2) {
    Serial.printf("[CMD] niepoprawna: %s\n", cmd);
    return;
  }

  bool need_reapply = false;

  if      (!strcmp(key, "framesize")) s->set_framesize(s, (framesize_t)constrain(val, 0, 13)); 
  else if (!strcmp(key, "quality"))   s->set_quality(s, constrain(val, 4, 63));
  else if (!strcmp(key, "hmirror"))   s->set_hmirror(s, val);
  else if (!strcmp(key, "vflip"))     s->set_vflip(s, val);
  else { Serial.printf("[CMD] nieznana: %s\n", cmd); return; }

  Serial.printf("[CMD] %s\n", cmd);
}

void onWsEvent(WStype_t type, uint8_t* payload, size_t length) {
  switch (type) {
    case WStype_CONNECTED:    connected = true;  Serial.println("[WS] polaczono");  break;
    case WStype_DISCONNECTED: connected = false; Serial.println("[WS] rozlaczono"); break;
    case WStype_TEXT:         applyCommand(payload, length); break;
    default: break;
  }
}

void initCamera() {
  if (!psramFound()) {
    Serial.println("[CAM] BRAK PSRAM - wlacz Tools > PSRAM > Enabled");
    delay(1000);
    ESP.restart();
  }
  camera_config_t c = {};
  c.ledc_channel = LEDC_CHANNEL_0;
  c.ledc_timer   = LEDC_TIMER_0;
  c.pin_d0 = D0_GPIO_NUM; c.pin_d1 = D1_GPIO_NUM; c.pin_d2 = D2_GPIO_NUM; c.pin_d3 = D3_GPIO_NUM;
  c.pin_d4 = D4_GPIO_NUM; c.pin_d5 = D5_GPIO_NUM; c.pin_d6 = D6_GPIO_NUM; c.pin_d7 = D7_GPIO_NUM;
  c.pin_xclk = XCLK_GPIO_NUM;   c.pin_pclk = PCLK_GPIO_NUM;
  c.pin_vsync = VSYNC_GPIO_NUM; c.pin_href = HREF_GPIO_NUM;
  c.pin_sccb_sda = SIOD_GPIO_NUM; c.pin_sccb_scl = SIOC_GPIO_NUM;
  c.pin_pwdn = PWDN_GPIO_NUM;   c.pin_reset = RESET_GPIO_NUM;
  c.xclk_freq_hz = XCLK_HZ;
  c.pixel_format = PIXFORMAT_JPEG;
  c.frame_size   = FRAME_SIZE;
  c.jpeg_quality = JPEG_QUALITY;
  c.fb_count     = 2;
  c.fb_location  = CAMERA_FB_IN_PSRAM;
  c.grab_mode    = CAMERA_GRAB_LATEST; 

  esp_err_t err = esp_camera_init(&c);
  if (err != ESP_OK) {
    Serial.printf("[CAM] blad init: 0x%x - restart\n", err);
    delay(1000);
    ESP.restart();
  }
  Serial.println("[CAM] OK");
}

void printStats() {
  static uint32_t last = millis(), lastFrames = 0, lastBytes = 0;
  uint32_t now = millis();
  if (now - last < 5000) return;
  float dt = (now - last) / 1000.0f;
  Serial.printf("[STAT] fps=%.1f kB/s=%.0f odrzucone=%u | heap=%u psram=%u rssi=%d\n",
                (frames - lastFrames) / dt, (bytes - lastBytes) / 1024.0f / dt, dropped,
                ESP.getFreeHeap(), ESP.getFreePsram(), WiFi.RSSI());
  last = now; lastFrames = frames; lastBytes = bytes;
}

void setup() {
  Serial.begin(115200);

  WiFi.mode(WIFI_STA);
  WiFi.setSleep(false);
  WiFi.setAutoReconnect(true);
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  while (WiFi.status() != WL_CONNECTED) delay(250);
  Serial.printf("[WIFI] IP=%s\n", WiFi.localIP().toString().c_str());

  initCamera();

  ws.begin(SERVER_HOST, SERVER_PORT, SERVER_PATH);
  ws.onEvent(onWsEvent);
  ws.setReconnectInterval(2000);
  ws.enableHeartbeat(15000, 3000, 2);
}

void loop() {
  ws.loop();
  printStats();

  static uint32_t next = 0;
  if (!connected || (int32_t)(millis() - next) < 0) {
    delay(1);
    return;
  }
  next = millis() + 1000 / TARGET_FPS;

  camera_fb_t* fb = esp_camera_fb_get();
  
  if (!fb) { 
    dropped++; 
    return; 
  } 

  if (fb->len == 0 || !fb->buf) {
      dropped++;
      esp_camera_fb_return(fb);
      return;
  }

  if (ws.sendBIN(fb->buf, fb->len)) { 
      frames++; 
      bytes += fb->len; 
  } else {
      dropped++;
  }

  esp_camera_fb_return(fb);
}
