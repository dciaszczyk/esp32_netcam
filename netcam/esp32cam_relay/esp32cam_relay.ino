/*
  ESP32-CAM  ->  serwer pośredniczący (UDP po IPv6)   albo   podgląd bezpośredni (HTTP MJPEG)

  Dwa tryby (przełączane komendą "mode relay/direct" z konsoli):
  
  RELAY - kamera sama odnajduje serwer (multicast IPv6 + wspólny sekret), wysyła do niego
  klatki JPEG pocięte na pakiety UDP. Klatki lecą tylko, gdy jest połączony klient.
  
  DIRECT - kamera sama serwuje MJPEG pod http://<IP>/stream.

  Komendy ("nazwa wartość", z końcem linii) przyjmowane z Serial Monitora i z serwera
  po zalogowaniu w przeglądarce. 

  Biblioteki: tylko te z rdzenia ESP32 (WiFi, esp32-camera, esp_http_server, lwIP, mbedTLS).
*/
#include <WiFi.h>
#include <stdarg.h>
#include "esp_camera.h"
#include "esp_http_server.h"
#include "esp_heap_caps.h"
#include "lwip/sockets.h"
#include "lwip/netif.h"
#include "mbedtls/md.h"

//stała konfiguracja

const char*    WIFI_SSID    = "iprivate-44";
const char*    WIFI_PASS    = "Tciaszczyk1980";
const char*    SECRET       = "zmien-mnie";   // sekret powinien odpowiadać serwerowi
const uint16_t SERVER_PORT  = 8765;           // port serwera
const char*    GROUP        = "ff12::ffff";   // multicast do szukania serwera, również powinien odpowiadać
const bool     START_DIRECT = false;          // tryb po starcie, domyślnie relay

//Pakiet danych = 8 bajtów nagłówka + do 1192 Bajtów JPEG = 1200 Bajtów.

const size_t HDR     = 8;
const size_t PAYLOAD = 1192;

//Pinout ESP32-CAM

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

//opcje konfigurowalne

// Zmiana pól oznaczonych (*) wymaga ponownego uruchomienia kamery
struct Settings {
  framesize_t size = FRAMESIZE_UXGA;  // (*) 1600x1200 = maksimum sensora OV2640
  int  quality   = 12;                // jakość JPEG 4..63
  int  fps       = 10;                // docelowa liczba klatek/s
  bool psram     = true;              // (*) bufory klatek w PSRAM czy w DRAM
  int  fbCount   = 2;                 // (*) liczba buforów klatek
  int  xclkMHz   = 20;                // (*) zegar sensora w Mhz, 20 to pełna prędkość
  bool autoAdapt = false;             // automatycznie pogarszaj jakość, gdy sieć nie wyrabia
  bool direct    = START_DIRECT;      // tryb: direct (MJPEG HTTP) albo relay (UDP)
};
Settings cfg;

struct Size { const char* name; framesize_t id; int w, h; };
const Size SIZES[] = {
  {"qqvga", FRAMESIZE_QQVGA, 160, 120},  {"qvga", FRAMESIZE_QVGA, 320, 240},
  {"cif",   FRAMESIZE_CIF,   400, 296},  {"vga",  FRAMESIZE_VGA,  640, 480},
  {"svga",  FRAMESIZE_SVGA,  800, 600},  {"xga",  FRAMESIZE_XGA, 1024, 768},
  {"hd",    FRAMESIZE_HD,   1280, 720},  {"sxga", FRAMESIZE_SXGA, 1280, 1024},
  {"uxga",  FRAMESIZE_UXGA, 1600, 1200},
};

//Parametry obrazu są ustawiane bezpośrednio w rejestrach sensora.
// UNSET = nie ruszaj (zostaje domyślna sensora).
//zmiana rozmiaru itp. kasuje rejestry i trzeba je ustawić ponownie (applySensor).

const int UNSET = -999;
struct Knob { const char* name; int (*apply)(sensor_t*, int); int val; };
//Sensor OV2640 nie wspiera wszystkich funkcji - wtedy wskaźnik jest NULL, więc go sprawdzamy.
#define KNOB(n, setter) { n, [](sensor_t* s, int v) -> int { return s->setter ? s->setter(s, v) : -1; }, UNSET }
Knob knobs[] = {
  KNOB("hmirror", set_hmirror),     KNOB("vflip", set_vflip),          //0/1
  KNOB("brightness", set_brightness), KNOB("contrast", set_contrast),  //-2..2
  KNOB("saturation", set_saturation), KNOB("effect", set_special_effect), //effect: 0 brak,1 negatyw,2 szary,...
  KNOB("awb", set_whitebal),        KNOB("awb_gain", set_awb_gain),    //0/1 automatyczny balans bieli
  KNOB("wb_mode", set_wb_mode),                                         //0 auto,1 słońce,2 chmury,3 biuro,4 dom
  KNOB("aec", set_exposure_ctrl),   KNOB("aec2", set_aec2),            //0/1 automatyczna ekspozycja
  KNOB("ae_level", set_ae_level),   KNOB("aec_value", set_aec_value),  //aec_value 0..1200 (przy aec=0)
  KNOB("agc", set_gain_ctrl),       KNOB("agc_gain", set_agc_gain),    //0/1; agc_gain 0..30 (przy agc=0)
  KNOB("bpc", set_bpc), KNOB("wpc", set_wpc), KNOB("lenc", set_lenc),  //korekcje pikseli/obiektywu 0/1
  KNOB("dcw", set_dcw), KNOB("colorbar", set_colorbar),                //colorbar=1: wzór testowy
};

//stan

SemaphoreHandle_t camMutex;       //chroni kamerę przed jednoczesnym użyciem przez serwer HTTP i loop()
httpd_handle_t    httpd = NULL;

struct Peer { int sock; sockaddr_storage addr; socklen_t len; };
int  sock6 = -1, sock4 = -1;      // dwa gniazda UDP: IPv6 i v4 dla sieci bez v6
Peer srv;                         // serwer po znalezieniu
bool         haveServer = false;  // znamy serwer?
bool         streaming  = false;  // serwer mówi, że są klienci
uint32_t     lastServerRx = 0, nonce = 0;

uint32_t frames = 0, bytes = 0, dropped = 0, sendMs = 0;   //liczniki do statystyk

//komunikaty, podpisy, wyszukiwanie w tabelach

// Wypisuje na Serial i (jeśli jest połączenie z serwerem) odsyła do administratora w przeglądarce.

void sendCtl(const Peer& to, const char* body);
void say(const char* fmt, ...) {
  char b[200];
  va_list a; va_start(a, fmt); vsnprintf(b, sizeof b, fmt, a); va_end(a);
  Serial.println(b);
  if (haveServer) { char body[220]; snprintf(body, sizeof body, "LOG %s", b); sendCtl(srv, body); }
}

//Skrócony HMAC-SHA256 (16 znaków hex). Podpisujemy nim pakiety sterujące, żeby obca osoba w sieci
//nie mogła podszyć się pod serwer ani sterować kamerą bez znajomości sekretu.

void hmac16(const char* msg, char out[17]) {
  uint8_t h[32];
  mbedtls_md_hmac(mbedtls_md_info_from_type(MBEDTLS_MD_SHA256),
                  (const uint8_t*)SECRET, strlen(SECRET), (const uint8_t*)msg, strlen(msg), h);
  for (int i = 0; i < 8; i++) sprintf(out + 2 * i, "%02x", h[i]);
}

const Size* findSize(const char* name) {
  for (const Size& z : SIZES) if (!strcmp(z.name, name)) return &z;
  return nullptr;
}
const char* sizeName(framesize_t id) {
  for (const Size& z : SIZES) if (z.id == id) return z.name;
  return "?";
}

//kamera

// Wpisuje do sensora zapamiętane ustawienia (jakość + knobs).

void applySensor() {
  sensor_t* s = esp_camera_sensor_get();
  if (!s) return;
  s->set_quality(s, cfg.quality);
  for (Knob& k : knobs) if (k.val != UNSET) k.apply(s, k.val);
}

//(Re)inicjalizacja sterownika esp32-camera zgodnie z `cfg`. Zwraca false, gdy się nie udało
// (przeważnie za mało pamięci). Najważniejsze pola camera_config_t:
//   pixel_format = JPEG   sensor OV2640 sam kompresuje obraz, ESP32 dostaje gotowy JPEG.
//                         Inaczej (RGB/YUV) klatka 1600x1200 to 3,8 MB - do niczego.
//   frame_size            rozdzielczość, od niej zależy rozmiar bufora.
//   jpeg_quality          4..63, im niższa tym wyższa jakość. Zbyt niska liczba przy dużej rozdzielczości
//                         to klatka większa niż bufor czyli overflow i inne fajne problemy.
//   fb_count              1: kamera robi zdjęcie dopiero na żądanie (czyli źle). >=2: kamera działa
//                         ciągle, DMA wypełnia kolejne bufory, a my bierzemy jakiś.
//   grab_mode LATEST      zawsze oddaje NAJNOWSZĄ klatkę i wyrzuca starsze.
//                         WHEN_EMPTY oddaje po kolei.
//   fb_location           PSRAM: dużo miejsca (4 MB), ale wolniutki.
//                         DRAM: szybszy, ale to ~100-150 kB ciągłej pamięci współdzielonej z Wi-Fi,
//                         tu się może nawet najmniejsza jakość nie zmieścić.
//   xclk_freq_hz          zegar dla sensora.
bool cameraStart() {
  xSemaphoreTake(camMutex, portMAX_DELAY);
  esp_camera_deinit();                       //zwraca błąd, gdy kamera nie była włączona - ignorujemy
  camera_config_t c = {};
  c.ledc_channel = LEDC_CHANNEL_0;           //kanał PWM, którym ESP generuje zegar XCLK dla sensora
  c.ledc_timer   = LEDC_TIMER_0;
  c.pin_d0 = D0_GPIO_NUM; c.pin_d1 = D1_GPIO_NUM; c.pin_d2 = D2_GPIO_NUM; c.pin_d3 = D3_GPIO_NUM;
  c.pin_d4 = D4_GPIO_NUM; c.pin_d5 = D5_GPIO_NUM; c.pin_d6 = D6_GPIO_NUM; c.pin_d7 = D7_GPIO_NUM;
  c.pin_xclk = XCLK_GPIO_NUM;   c.pin_pclk = PCLK_GPIO_NUM;
  c.pin_vsync = VSYNC_GPIO_NUM; c.pin_href = HREF_GPIO_NUM;
  c.pin_sccb_sda = SIOD_GPIO_NUM; c.pin_sccb_scl = SIOC_GPIO_NUM;   //magistrala konfiguracji sensora
  c.pin_pwdn = PWDN_GPIO_NUM;   c.pin_reset = RESET_GPIO_NUM;
  c.xclk_freq_hz = cfg.xclkMHz * 1000000;
  c.pixel_format = PIXFORMAT_JPEG;
  c.frame_size   = cfg.size;
  c.jpeg_quality = cfg.quality;
  c.fb_count     = cfg.fbCount;
  c.fb_location  = cfg.psram ? CAMERA_FB_IN_PSRAM : CAMERA_FB_IN_DRAM;
  c.grab_mode    = cfg.fbCount > 1 ? CAMERA_GRAB_LATEST : CAMERA_GRAB_WHEN_EMPTY;
  esp_err_t err = esp_camera_init(&c);
  if (err == ESP_OK) applySensor();
  else Serial.printf("[CAM] init blad 0x%x\n", err);   //0x101 = brak pamięci
  xSemaphoreGive(camMutex);
  return err == ESP_OK;
}

//Próbuje wprowadzić nowe ustawienia wymagające restartu kamery; gdy się nie uda, wraca do starych.
bool tryConfig(Settings next) {
  Settings old = cfg;
  cfg = next;
  if (cameraStart()) return true;
  say("nie udalo sie (pamiec?) - wracam do poprzednich ustawien");
  cfg = old;
  cameraStart();
  return false;
}

//Porównanie DRAM/PSRAM i rozdzielczości: mierzy ile klatek/s potrafi SAMA kamera (bez Wi-Fi).
//Wynik to górna granica; realne fps w sieci bywa niższe.
void bench() {
  if (cfg.direct) { say("bench tylko w trybie relay (kamera jest uzywana przez /stream)"); return; }
  Settings saved = cfg;
  say("BENCH (tylko kamera): q=%d xclk=%dMHz, 3 s na wariant. DRAM: najpierw 2 bufory, potem 1", cfg.quality, cfg.xclkMHz);
  for (int psram = 1; psram >= 0; psram--) {
    if (psram && !psramFound()) continue;
    for (const Size& z : SIZES) {
      if (z.w < 640) continue;                       // małe rozmiary są nieciekawe
      cfg = saved; cfg.psram = psram; cfg.size = z.id;
      esp_camera_deinit();                           // zwolnij bufory, żeby zmierzyć NAJWIĘKSZY wolny blok DRAM
      size_t big = heap_caps_get_largest_free_block(MALLOC_CAP_INTERNAL | MALLOC_CAP_8BIT);   // sam DRAM, bez PSRAM
      bool ok = cameraStart();
      if (!ok && !psram && cfg.fbCount > 1) { cfg.fbCount = 1; ok = cameraStart(); }   // DRAM: ponów z 1 buforem
      if (!ok) {
        say("%-5s %-5s: BRAK PAMIECI (najwiekszy blok %u kB, bufor ok. %u kB)", psram ? "PSRAM" : "DRAM",
            z.name, (unsigned)(big / 1024), (unsigned)(z.w * z.h / 5 / 1024));
        continue;
      }
      for (int i = 0; i < 3; i++) { camera_fb_t* f = esp_camera_fb_get(); if (f) esp_camera_fb_return(f); }  // rozgrzewka
      uint32_t t = millis(), n = 0, b = 0;
      while (millis() - t < 3000) {
        camera_fb_t* f = esp_camera_fb_get();
        if (f) { n++; b += f->len; esp_camera_fb_return(f); }
      }
      say("%-5s %-5s x%d: %5.1f fps, srednia klatka %u kB", psram ? "PSRAM" : "DRAM", z.name, cfg.fbCount,
          n / 3.0f, n ? (unsigned)(b / n / 1024) : 0u);
      lastServerRx = millis();                        // nie traćmy sesji z serwerem w trakcie testu
    }
  }
  cfg = saved;
  cameraStart();
  say("BENCH koniec, przywrocono ustawienia");
}

//komendy

void printStatus() {
  say("tryb=%s rozmiar=%s q=%d fps_cel=%d fb=%s x%d xclk=%dMHz auto=%d",
      cfg.direct ? "direct" : "relay", sizeName(cfg.size), cfg.quality, cfg.fps,
      cfg.psram ? "psram" : "dram", cfg.fbCount, cfg.xclkMHz, cfg.autoAdapt);
  say("serwer=%s widzowie=%s | heap=%u psram=%u rssi=%d",
      haveServer ? "OK" : "szukam", streaming ? "tak" : "brak",
      (unsigned)ESP.getFreeHeap(), (unsigned)ESP.getFreePsram(), WiFi.RSSI());
}

void setMode(bool direct) {
  cfg.direct = direct;
  if (direct) say("tryb DIRECT: http://%s/stream", WiFi.localIP().toString().c_str());
  else { haveServer = false; streaming = false; say("tryb RELAY: szukam serwera"); }
}

// fromNet = komenda przyszła z serwera. "mode" przez sieć jest zablokowane,
// bo przełączenie na direct odcięłoby kamerę od serwera i nie dałoby się wrócić.

void handleCommand(const char* text, bool fromNet) {
  char name[17] = "", arg[17] = "";
  sscanf(text, "%16s %16s", name, arg);
  int v = atoi(arg);
  Settings next = cfg;

  if (!strcmp(name, "help")) {
    say("size <qqvga|qvga|cif|vga|svga|xga|hd|sxga|uxga>  quality <4-63>  fps <1-60>");
    say("fb <dram|psram>  fbcount <1-3>  xclk <5-20>  auto <0|1>  bench  status  reboot");
    say("mode <relay|direct> (tylko Serial)");
    say("sensor: hmirror vflip brightness contrast saturation effect awb awb_gain wb_mode");
    say("aec aec2 ae_level aec_value agc agc_gain bpc wpc lenc dcw colorbar  (np. 'brightness 1')");
  }
  else if (!strcmp(name, "status")) printStatus();
  else if (!strcmp(name, "size")) {
    const Size* z = findSize(arg);
    if (!z) say("nieznany rozmiar, wpisz help");
    else { next.size = z->id; if (tryConfig(next)) say("rozmiar=%s (%dx%d)", z->name, z->w, z->h); }
  }
  else if (!strcmp(name, "quality")) { cfg.quality = constrain(v, 4, 63); applySensor(); say("quality=%d", cfg.quality); }
  else if (!strcmp(name, "fps"))     { cfg.fps = constrain(v, 1, 60); say("fps cel=%d", cfg.fps); }
  else if (!strcmp(name, "fb")) {
    next.psram = !strcmp(arg, "psram");
    if (next.psram && !psramFound()) say("ta plytka nie ma PSRAM (Tools > PSRAM)");
    else if (tryConfig(next)) say("bufory w %s", cfg.psram ? "PSRAM" : "DRAM");
  }
  else if (!strcmp(name, "fbcount")) { next.fbCount = constrain(v, 1, 3); if (tryConfig(next)) say("fb_count=%d", cfg.fbCount); }
  else if (!strcmp(name, "xclk"))    { next.xclkMHz = constrain(v, 5, 20); if (tryConfig(next)) say("xclk=%d MHz", cfg.xclkMHz); }
  else if (!strcmp(name, "auto"))    { cfg.autoAdapt = v; say("auto=%d", cfg.autoAdapt); }
  else if (!strcmp(name, "mode")) {
    if (fromNet) say("mode tylko z Serial Monitora");
    else setMode(!strcmp(arg, "direct"));
  }
  else if (!strcmp(name, "bench"))  bench();
  else if (!strcmp(name, "reboot")) { say("restart"); delay(300); ESP.restart(); }
  else {
    for (Knob& k : knobs) {                          //parametry sensora z tabeli
      if (strcmp(k.name, name)) continue;
      k.val = v;
      sensor_t* s = esp_camera_sensor_get();
      say("%s=%d (%s)", name, v, s && k.apply(s, v) == 0 ? "ok" : "sensor tego nie obsluguje");
      return;
    }
    say("nieznana komenda: %s (help)", text);
  }
}

//Zbiera znaki z Serial do końca linii i wykonuje komendę.
void readSerial() {
  static String line;
  while (Serial.available()) {
    char ch = Serial.read();
    if (ch == '\n' || ch == '\r') { if (line.length()) handleCommand(line.c_str(), false); line = ""; }
    else if (line.length() < 60) line += ch;
  }
}

//sieć - odnajdywanie serwera i wysyłanie (UDP/IPv6, gniazda BSD z lwIP)
// Używamy gniazd BSD wprost, bo klasy WiFiUDP/WiFiClient w wielu wersjach rdzenia nie mają IPv6.

void netInit() {
  sock6 = socket(AF_INET6, SOCK_DGRAM, IPPROTO_UDP);
  if (sock6 >= 0) {
    sockaddr_in6 me = {};                    // adres ::, port 0 -> system wybierze port
    me.sin6_family = AF_INET6;
    bind(sock6, (sockaddr*)&me, sizeof me);
  }
  sock4 = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
  if (sock4 >= 0) {
    int on = 1;                              // bez tego lwIP nie pozwoli wysłać na 255.255.255.255
    setsockopt(sock4, SOL_SOCKET, SO_BROADCAST, &on, sizeof on);
    sockaddr_in me = {};                     // adres 0.0.0.0, port 0
    me.sin_family = AF_INET;
    bind(sock4, (sockaddr*)&me, sizeof me);
  }
}

// Wysyła jeden datagram. Gdy lwIP chwilowo nie ma buforów (ENOMEM - Wi-Fi nie nadąża),
// czeka 1 ms i ponawia; to naturalny hamulec dla szybkiego wysyłania klatek.

bool udpSend(const Peer& to, const void* data, size_t len) {
  for (int i = 0; i < 50; i++) {
    if (sendto(to.sock, data, len, 0, (const sockaddr*)&to.addr, to.len) >= 0) return true;
    if (errno != ENOMEM) return false;
    delay(1);
  }
  return false;
}

// Pakiet sterujący: "treść MAC".

void sendCtl(const Peer& to, const char* body) {
  char m[17], pkt[240];
  hmac16(body, m);
  int n = snprintf(pkt, sizeof pkt, "%s %s", body, m);
  udpSend(to, pkt, n);
}

// HELLO na multicast IPv6 ff12::ffff

void helloV6(const char* body) {
  sockaddr_in6 a = {};
  a.sin6_family = AF_INET6;
  a.sin6_port = htons(SERVER_PORT);
  inet_pton(AF_INET6, GROUP, &a.sin6_addr);
  a.sin6_scope_id = netif_default ? netif_get_index(netif_default) : 0; 
  Peer p = {};
  p.sock = sock6; p.len = sizeof a; memcpy(&p.addr, &a, sizeof a);
  sendCtl(p, body);
}
 
// HELLO na broadcast IPv4 255.255.255.255.

void helloV4(const char* body) {
  sockaddr_in a = {};
  a.sin_family = AF_INET;
  a.sin_port = htons(SERVER_PORT);
  a.sin_addr.s_addr = htonl(INADDR_BROADCAST);
  Peer p = {};
  p.sock = sock4; p.len = sizeof a; memcpy(&p.addr, &a, sizeof a);
  sendCtl(p, body);
}

// Wysyła jedną klatkę JPEG jako serię pakietów.
// Zwraca false, gdy któryś pakiet się nie wysłał (wtedy klatka i tak będzie bezużyteczna).

bool sendFrame(const uint8_t* jpg, size_t len) {
  static uint16_t frameId = 0;
  uint16_t cnt = (len + PAYLOAD - 1) / PAYLOAD;
  uint8_t pkt[HDR + PAYLOAD];
  frameId++;
  for (uint16_t i = 0; i < cnt; i++) {
    size_t off = (size_t)i * PAYLOAD;
    size_t n = min(PAYLOAD, len - off);
    pkt[0] = 0x01;  pkt[1] = 0;                              //typ=dane, flagi
    pkt[2] = frameId >> 8; pkt[3] = frameId;                 //numer klatki
    pkt[4] = i >> 8;       pkt[5] = i;                       //numer fragmentu
    pkt[6] = cnt >> 8;     pkt[7] = cnt;                     //ile fragmentów w klatce
    memcpy(pkt + HDR, jpg + off, n);
    if (!udpSend(srv, pkt, HDR + n)) return false;
    if ((i & 7) == 7) delay(1);                              //co 8 pakietów oddaj CPU stosowi Wi-Fi
  }
  return true;
}

// Obsługa jednego odebranego pakietu sterującego.

void onPacket(char* pkt, const Peer& from) {
  char* sp = strrchr(pkt, ' ');
  if (!sp) return;
  *sp = 0;                                   
  char m[17];
  hmac16(pkt, m);
  if (strcmp(m, sp + 1)) return;             // zły MAC = ignorujemy
 
  if (!haveServer) {                         // czekamy na odpowiedź na nasze HELLO
    if (!strncmp(pkt, "OFFER ", 6) && strtoul(pkt + 6, 0, 16) == nonce) {
      srv = from;                            // adres nadawcy (z portem, scope id i gniazdem) = serwer
      haveServer = true;
      lastServerRx = millis();
      say("[NET] znaleziono serwer (%s)", from.sock == sock6 ? "IPv6" : "IPv4");
    }
    return;
  }
  lastServerRx = millis();
  if      (!strncmp(pkt, "PING ", 5)) streaming = atoi(pkt + 5) > 0;     // czy są klienci
  else if (!strncmp(pkt, "CMD ", 4))  handleCommand(pkt + 4, true);
}
 
// Odbiera wszystkie oczekujące pakiety z jednego gniazda.

void drain(int fd) {
  if (fd < 0) return;
  char buf[300];
  while (true) {
    Peer from = {};
    from.sock = fd;
    from.len = sizeof from.addr;
    int n = recvfrom(fd, buf, sizeof buf - 1, MSG_DONTWAIT, (sockaddr*)&from.addr, &from.len);
    if (n <= 0) break;
    buf[n] = 0;
    onPacket(buf, from);
  }
}

//Wywoływane w pętli: odbiera pakiety i dba o discovery / keep-alive.

void netPoll() {
  drain(sock6);
  drain(sock4);
 
  static uint32_t lastTx = 0;
  if (millis() - lastTx < 2000) return;
  lastTx = millis();
  if (haveServer) {
    sendCtl(srv, "ALIVE");                   // serwer widzi, że żyjemy i uczy się naszego adresu
    if (millis() - lastServerRx > 6000) {    // serwer milczy, szukamy nowego
      haveServer = false; streaming = false;
      say("[NET] serwer zniknal - szukam");
    }
  } else {
    nonce = esp_random();
    char b[24];
    snprintf(b, sizeof b, "HELLO %08x", (unsigned)nonce);
    static bool tryV6 = true;                // co 2 s naprzemiennie: IPv6 multicast, IPv4 broadcast
    if ((tryV6 && sock6 >= 0) || sock4 < 0) helloV6(b); else helloV4(b);
    tryV6 = !tryV6;
  }
}

//Jeden obieg trybu RELAY: sieć + (jeśli trzeba) jedna klatka.

void relayTick() {
  netPoll();
  static uint32_t next = 0;
  if (!haveServer || !streaming || (int32_t)(millis() - next) < 0) { delay(1); return; }

  uint32_t t0 = millis();
  camera_fb_t* fb = esp_camera_fb_get();     //blokuje do czasu pojawienia się klatki
  if (!fb) { dropped++; return; }
  if (sendFrame(fb->buf, fb->len)) { frames++; bytes += fb->len; } else dropped++;
  esp_camera_fb_return(fb);                  //zwalnianie bufora
  sendMs += millis() - t0;
  next = t0 + 1000 / cfg.fps;                //okres liczony od początku klatki 
}

//TRYB DIRECT: MJPEG po HTTP (esp_http_server z rdzenia ESP32)

// MJPEG = odpowiedź "multipart/x-mixed-replace": w jednym GET kolejne części to
// kolejne JPEGi. Przeglądarka pokazuje to w <img src="/stream">.
//handler zajmuje jedyny wątek serwera, więc oglądać może jedna osoba naraz

esp_err_t streamHandler(httpd_req_t* req) {
  if (!cfg.direct) {
    httpd_resp_set_status(req, "503 Service Unavailable");
    httpd_resp_send(req, "tryb relay", HTTPD_RESP_USE_STRLEN);
    return ESP_FAIL;
  }
  httpd_resp_set_type(req, "multipart/x-mixed-replace;boundary=frame");
  char hdr[96];
  esp_err_t r = ESP_OK;
  while (cfg.direct && r == ESP_OK) {
    uint32_t t0 = millis();
    xSemaphoreTake(camMutex, portMAX_DELAY);               // kamera nie może być w tym czasie restartowana
    camera_fb_t* fb = esp_camera_fb_get();
    if (fb) {
      int n = snprintf(hdr, sizeof hdr, "--frame\r\nContent-Type: image/jpeg\r\nContent-Length: %u\r\n\r\n", (unsigned)fb->len);
      r = httpd_resp_send_chunk(req, hdr, n);
      if (r == ESP_OK) r = httpd_resp_send_chunk(req, (const char*)fb->buf, fb->len);
      if (r == ESP_OK) r = httpd_resp_send_chunk(req, "\r\n", 2);
      if (r == ESP_OK) { frames++; bytes += fb->len; }
      esp_camera_fb_return(fb);
    }
    xSemaphoreGive(camMutex);
    int wait = 1000 / cfg.fps - (int)(millis() - t0);
    delay(wait > 1 ? wait : 1);
  }
  httpd_resp_send_chunk(req, NULL, 0);
  return ESP_OK;
}

void httpdStart() {
  httpd_config_t hc = HTTPD_DEFAULT_CONFIG();              // port 80
  httpd_uri_t uri = { .uri = "/stream", .method = HTTP_GET, .handler = streamHandler, .user_ctx = NULL };
  if (httpd_start(&httpd, &hc) == ESP_OK) httpd_register_uri_handler(httpd, &uri);
}

//statystyki i automatyczna jakość

// Co 5 s: print fps i docelowe oraz ile ms średnio zajmuje wysłanie klatki.
// Tryb "auto 1": gdy sieć nie wyrabia, obniża jakość.

void statsTick() {
  static uint32_t t = millis(), f0 = 0, b0 = 0, s0 = 0;
  uint32_t now = millis();
  if (now - t < 5000) return;
  float dt = (now - t) / 1000.0f, fps = (frames - f0) / dt;
  uint32_t nf = frames - f0;
  float avgSend = nf ? (sendMs - s0) / (float)nf : 0;
  bool active = nf > 0 || (!cfg.direct && haveServer && streaming);
  if (active)
    Serial.printf("[STAT] %s %s q=%d fps=%.1f/%d kB/s=%.0f wysylanie=%.0f/%d ms odrzucone=%u heap=%u rssi=%d\n",
                  cfg.direct ? "direct" : "relay", sizeName(cfg.size), cfg.quality, fps, cfg.fps,
                  (bytes - b0) / 1024.0f / dt, avgSend, 1000 / cfg.fps, (unsigned)dropped,
                  (unsigned)ESP.getFreeHeap(), WiFi.RSSI());
  if (cfg.autoAdapt && active && fps < cfg.fps * 0.8f && avgSend > 500.0f / cfg.fps && cfg.quality < 40) {
    cfg.quality += 2;
    applySensor();
    say("[AUTO] siec nie nadaza -> quality=%d", cfg.quality);
  }
  t = now; f0 = frames; b0 = bytes; s0 = sendMs;
}

//setup i pętla

void setup() {
  Serial.begin(115200);
  delay(300);
  camMutex = xSemaphoreCreateMutex();
  if (!psramFound()) {
    Serial.println("[CAM] brak PSRAM (Tools > PSRAM > Enabled) - VGA w DRAM");
    cfg.psram = false; cfg.size = FRAMESIZE_VGA; cfg.fbCount = 1;
  }

  WiFi.mode(WIFI_STA);
  WiFi.setSleep(false);
  WiFi.setAutoReconnect(true);
  WiFi.onEvent([](arduino_event_id_t ev, arduino_event_info_t) {
    if (ev == ARDUINO_EVENT_WIFI_STA_CONNECTED) WiFi.enableIPv6();  
  });
  WiFi.enableIPv6();
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  while (WiFi.status() != WL_CONNECTED) delay(250);
  Serial.printf("[WIFI] IPv4=%s\n", WiFi.localIP().toString().c_str());

  if (!cameraStart()) { Serial.println("[CAM] start nieudany - restart"); delay(1000); ESP.restart(); }
  netInit();
  httpdStart();
  say("gotowe, tryb=%s. Wpisz 'help'.", cfg.direct ? "direct" : "relay");
  if (cfg.direct) setMode(true);
}

void loop() {
  readSerial();
  if (cfg.direct) delay(10); else relayTick();
  statsTick();
}
