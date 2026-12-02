#include "esp_camera.h"
#include <WiFi.h>
#include <WebServer.h>

const char* ssid     = "iprivate-4";
const char* password = "Tciaszczyk1980";

#define TARGET_FPS 30  

#define PWDN_GPIO_NUM 32
#define RESET_GPIO_NUM -1
#define XCLK_GPIO_NUM 0
#define SIOD_GPIO_NUM 26
#define SIOC_GPIO_NUM 27
#define D7_GPIO_NUM 35
#define D6_GPIO_NUM 34
#define D5_GPIO_NUM 39
#define D4_GPIO_NUM 36
#define D3_GPIO_NUM 21
#define D2_GPIO_NUM 19
#define D1_GPIO_NUM 18
#define D0_GPIO_NUM 5
#define VSYNC_GPIO_NUM 25
#define HREF_GPIO_NUM 23
#define PCLK_GPIO_NUM 22

WebServer server(80);

void setup() {
  Serial.begin(115200);
  WiFi.begin(ssid, password);
  while (WiFi.status() != WL_CONNECTED) delay(500);
  Serial.println(WiFi.localIP());

  psramInit();

  camera_config_t config;
  config.ledc_channel = LEDC_CHANNEL_0;
  config.ledc_timer = LEDC_TIMER_0;
  config.pin_d0 = D0_GPIO_NUM;  
  config.pin_d1 = D1_GPIO_NUM;
  config.pin_d2 = D2_GPIO_NUM;  
  config.pin_d3 = D3_GPIO_NUM;
  config.pin_d4 = D4_GPIO_NUM;  
  config.pin_d5 = D5_GPIO_NUM;
  config.pin_d6 = D6_GPIO_NUM;  
  config.pin_d7 = D7_GPIO_NUM;
  config.pin_xclk = XCLK_GPIO_NUM;  
  config.pin_pclk = PCLK_GPIO_NUM;
  config.pin_vsync = VSYNC_GPIO_NUM; 
  config.pin_href = HREF_GPIO_NUM;
  config.pin_sccb_sda = SIOD_GPIO_NUM; 
  config.pin_sccb_scl = SIOC_GPIO_NUM;
  config.pin_pwdn = PWDN_GPIO_NUM;   
  config.pin_reset = RESET_GPIO_NUM;

  config.xclk_freq_hz = 20000000;
  config.pixel_format = PIXFORMAT_JPEG;
  config.frame_size   = FRAMESIZE_VGA;
  config.jpeg_quality = 9;
  config.fb_count     = 2;
  config.fb_location  = CAMERA_FB_IN_PSRAM;
  config.grab_mode    = CAMERA_GRAB_WHEN_EMPTY;

  Serial.printf("PSRAM przed init: %u\n", ESP.getFreePsram());
  
  if (esp_camera_init(&config) != ESP_OK) {
    Serial.println("Blad kamery");
    ESP.restart();
  }

  Serial.printf("PSRAM po init:    %u\n", ESP.getFreePsram());
  
  server.on("/", []() {
    server.send(200, "text/html",
      "<html><body style='margin:0;background:#000'>"
      "<img src='/stream' style='width:100%;display:block'>"
      "</body></html>");
  });

  server.on("/stream", []() {
    WiFiClient client = server.client();
    client.print("HTTP/1.1 200 OK\r\n"
                 "Content-Type: multipart/x-mixed-replace; boundary=frame\r\n"
                 "Cache-Control: no-cache\r\n"
                 "Connection: close\r\n\r\n");

    const uint32_t interval = 1000 / TARGET_FPS;
    uint32_t last = millis();

    while (client.connected()) {
      uint32_t now = millis();
      if (now - last < interval) { delay(1); continue; }
      last = now;

      camera_fb_t *fb = esp_camera_fb_get();
      if (!fb) continue;

      client.printf("--frame\r\nContent-Type: image/jpeg\r\nContent-Length: %u\r\n\r\n",
                    fb->len);
      client.write(fb->buf, fb->len);
      client.print("\r\n");
      esp_camera_fb_return(fb);
    }
  });

  server.begin();
}

void loop() {
  server.handleClient();
}