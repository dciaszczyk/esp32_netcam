#!/usr/bin/env python3
"""
Serwer pośredniczący dla ESP32-CAM.

  ESP32 (UDP/IPv6)-> serwer (WebSocket)-> klienci (http://host:8765/)

Dwa kanały, jeden numer portu:
  UDP 8765  - kamera: wykrywanie serwera, klatki JPEG, komendy
  TCP 8765  - przeglądarki: strona + WebSocket /view

Wymagania: pip install "websockets>=13"
Uruchomienie:
  python relay_server.py --secret zmien-mnie --admin haslo

--secret  wspólny z ESP32; służy do podpisywania pakietów sterujących (HMAC)
--admin   hasło przeglądarki do wysyłania komend, bez niego podgląd jest tylko do odczytu

PROTOKÓŁ UDP (ESP32 <-> serwer)

Pakiety STEROWANIA:   treść;MAC
   MAC = pierwsze 16 znaków hex z HMAC-SHA256(secret, treść). Pakiet z błędnym MAC jest
   ignorowany. Tak ESP i serwer wzajemnie potwierdzają, że znają sekret.

   ESP -> multicast ff12::ffff   "HELLO <nonce>"    "szukam serwera"
   serwer -> ESP (unicast)       "OFFER <nonce>"    "jestem tutaj" (adres+port nadawcy = adres serwera)
   ESP -> serwer co 2 s          "ALIVE"            "żyję"
   ESP -> serwer                 "LOG (tekst)"      odpowiedzi na komendy
   serwer -> ESP co 2 s          "PING (liczba klientów)"  (ESP wysyła klatki tylko gdy są klienci)
   serwer -> ESP                 "CMD (komenda)"    komenda od administratora

Pakiety DANYCH - binarne, pierwszy bajt = 0x01 (pakiety tekstowe zaczynają się od litery):

   bajt:   0     1      2-3        4-5       6-7
         |0x01 |flagi| frame_id | frag_nr | frag_ile| fragment JPEG (<=1192B)|

   Jedna klatka JPEG (np. 120 kB) czyli jakieś 100 pakietów. Utrata jakiegokolwiek to utrata klatki
"""
import argparse
import asyncio
import hashlib
import hmac
import logging
import re
import socket
import struct
import time
from http import HTTPStatus
from urllib.parse import urlsplit

from websockets.asyncio.server import broadcast, serve
from websockets.exceptions import ConnectionClosed

log = logging.getLogger("relay")

GROUP = "ff12::ffff"                 # adres multicast (ff1x = tymczasowy, x=2 = zasięg link-local)
FRAG = struct.Struct("!BBHHH")       # typ, flagi, frame_id, frag_nr, frag_ile  (8 bajtów)
DATA = 0x01
ESP_TIMEOUT = 6.0                    

# Komenda od przeglądarki: "nazwa" lub "nazwa wartość" (np. "size uxga", "brightness -1").
# serwer pilnuje tylko formatu i długości.
CMD_RE = re.compile(r"^[a-z0-9_]{2,16}( -?[a-z0-9]{1,8})?$")

HTML = r"""<!doctype html><meta charset=utf-8>
<meta name=viewport content="width=device-width,initial-scale=1"><title>ESP32-CAM</title>
<style>
body{margin:0;background:#000;color:#ccc;font:14px system-ui}
img{width:100%;display:block}
#bar{position:fixed;top:6px;left:8px;max-width:calc(100% - 16px);text-shadow:0 0 3px #000;
     display:flex;gap:8px;flex-wrap:wrap;align-items:center;
     background:rgba(0,0,0,.55);padding:6px 10px;border-radius:8px}
#bar label{display:flex;gap:4px;align-items:center;cursor:pointer}
#bar input[type=range]{width:90px}
#bar input[type=text],#bar input[type=password]{width:110px}
pre{margin:0;flex-basis:100%;font:12px monospace;white-space:pre-wrap;max-height:9em;overflow:auto}
</style>
<div id=bar>
  <span id=s>łączenie…</span>
  <input type=password id=pw placeholder="hasło admina"><button id=login>OK</button>
  <select id=res>
    <option value="">rozdzielczość</option>
    <option>qvga</option><option>vga</option><option>svga</option>
    <option>xga</option><option>hd</option><option>sxga</option><option>uxga</option>
  </select>
  <label><input type=checkbox id=hm> hmirror</label>
  <label><input type=checkbox id=vf> vflip</label>
  <label>jakość <input type=range id=q min=4 max=63 value=12> <span id=qv>12</span></label>
  <input type=text id=cmd placeholder="komenda (help)">
  <pre id=log></pre>
</div>
<img id=v alt="">
<script>
const $=id=>document.getElementById(id);
const img=$('v'),st=$('s'),logEl=$('log');
let ws,n=0,info='';

img.onload=()=>URL.revokeObjectURL(img.src);

function send(cmd){
  if(ws&&ws.readyState===1) ws.send(cmd);
  else info='brak połączenia';
}
function addLog(t){ logEl.textContent=(logEl.textContent+'\n'+t).split('\n').slice(-10).join('\n'); }

$('login').onclick=()=>send('auth '+$('pw').value);
$('res').onchange=e=>{ if(e.target.value) send('size '+e.target.value); };
$('hm').onchange=e=>send('hmirror '+(e.target.checked?1:0));
$('vf').onchange=e=>send('vflip '+(e.target.checked?1:0));
$('q').oninput=e=>{ $('qv').textContent=e.target.value; };   // podgląd suwaka
$('q').onchange=e=>send('quality '+e.target.value);           // wyślij po puszczeniu
$('cmd').onkeydown=e=>{
  if(e.key==='Enter'&&e.target.value){ send(e.target.value.trim().toLowerCase()); e.target.value=''; }
};

function go(){
  ws=new WebSocket((location.protocol==='https:'?'wss://':'ws://')+location.host+'/view');
  ws.binaryType='blob';
  ws.onopen=()=>{info='połączono'};
  ws.onmessage=e=>{
    if(typeof e.data==='string'){
      if(e.data.startsWith('log: ')) addLog(e.data.slice(5)); else info=e.data;
      return}
    if(!img.complete&&img.src.startsWith('blob:'))URL.revokeObjectURL(img.src);
    img.src=URL.createObjectURL(e.data);n++};
  ws.onclose=()=>{info='rozłączono, ponawiam…';setTimeout(go,1000)};
}
setInterval(()=>{st.textContent=(n?n+' fps · ':'')+info;n=0},1000);
go();
</script>"""


#podpisy (HMAC)

def mac(body: str) -> str:
    """Skrócony HMAC-SHA256 (16 znaków hex = 64 bity)"""
    return hmac.new(S.secret, body.encode(), hashlib.sha256).hexdigest()[:16]


def sign(body: str) -> bytes:
    """Treść -> gotowy pakiet 'treść MAC'."""
    return f"{body} {mac(body)}".encode()


def unsign(packet: bytes):
    """Pakiet -> treść, jeśli MAC się zgadza; w przeciwnym razie None."""
    text = packet.decode("utf-8", "replace")
    body, _, m = text.rpartition(" ")
    if body and hmac.compare_digest(m.encode(), mac(body).encode()):
        return body
    return None


#klienci WWW

class Viewer:
    """Jeden klient-przeglądarka. Slot na jedną najnowszą klatkę."""

    _next_id = 1

    def __init__(self, ws):
        self.ws = ws
        self.id = Viewer._next_id
        Viewer._next_id += 1
        self.admin = False          # po poprawnym "auth (hasło)" może wysyłać komendy
        self.slot = None
        self.evt = asyncio.Event()
        self.sent = 0
        self.dropped = 0

    def push(self, frame: bytes):
        if self.slot is not None:
            self.dropped += 1
        self.slot = frame
        self.evt.set()

    async def pump(self):
        try:
            while True:
                await self.evt.wait()
                self.evt.clear()
                frame, self.slot = self.slot, None
                if frame is not None:
                    await self.ws.send(frame)
                    self.sent += 1
        except ConnectionClosed:
            pass


#składanie klatek

class Reassembler:
    """Składa klatkę JPEG z fragmentów UDP. Trzyma tylko jedną klatkę w budowie:
    ESP wysyła fragmenty po kolei, więc gdy zjawia się nowy frame_id, jeśli
    klatka jest niedokończona to jest uznawana za utraconą."""

    def __init__(self):
        self.fid = None
        self.cnt = 0
        self.parts = {}
        self.done = None            # frame_id ostatniej złożonej klatki

    def add(self, fid, idx, cnt, payload):
        """Zwraca kompletną klatkę (bytes) albo None."""
        if not (0 <= idx < cnt <= 1000) or fid == self.done:
            return None
        if fid != self.fid:
            if self.fid is not None and (fid - self.fid) & 0xFFFF >= 0x8000:
                return None         
            if self.parts:
                S.lost += 1         
            self.fid, self.cnt, self.parts = fid, cnt, {}
        if cnt != self.cnt:
            return None
        self.parts[idx] = payload
        if len(self.parts) < self.cnt:
            return None
        frame = b"".join(self.parts[i] for i in range(self.cnt))
        self.done, self.parts = fid, {}
        return frame


#stan serwera

class State:
    def __init__(self, secret: str, admin: str | None):
        self.secret = secret.encode()
        self.admin = admin
        self.esp_tx = None               # transport którym odpowiadamy
        self.esp_addr = None        # (host, port, flow, scope) ostatniego nadawcy z poprawnym MAC
        self.esp_seen = 0.0
        self.online = False
        self.reasm = Reassembler()
        self.last = None
        self.viewers = set()
        self.frames = self.bytes = self.lost = self.bad_mac = self.bad_jpeg = 0


S: State


def notify(text: str):
    broadcast([v.ws for v in S.viewers], text)


def ping():
    """Mówi kamerze, ilu mamy klientów i że serwer żyje."""
    if S.esp_tx and S.esp_addr:
        S.esp_tx.sendto(sign(f"PING {len(S.viewers)}"), S.esp_addr)


def send_command(cmd: str):
    if S.esp_tx and S.esp_addr:
        S.esp_tx.sendto(sign(f"CMD {cmd}"), S.esp_addr)


#UDP (kamera)

def on_control(data: bytes, addr, tx):
    body = unsign(data)
    if body is None:
        S.bad_mac += 1
        log.debug("pakiet z błędnym MAC od %s", addr)
        return
    kind, _, rest = body.partition(" ")
    if kind in ("HELLO", "ALIVE", "LOG"):
        #poprawny MAC = nadawca zna sekret, więc to nasza kamera
        S.esp_seen = time.monotonic()
        if S.esp_addr is None or addr[:2] != S.esp_addr[:2]:
            log.info("kamera znaleziona: %s", addr[:2])
            S.esp_addr, S.esp_tx = addr, tx      #zapamiętaj też, którym gniazdem (IPv6/IPv4) odpowiadać
            ping()
        if kind == "HELLO":
            tx.sendto(sign(f"OFFER {rest}"), addr)    #odsyłamy nonce, więc ESP wie, że to odpowiedź
        elif kind == "LOG":
            log.info("ESP: %s", rest)
            broadcast([v.ws for v in S.viewers if v.admin], "log: " + rest)


def on_frame(data: bytes, addr):
    # Dane nie są podpisane (za drogo przy 1000 pakietów/s), więc przyjmujemy je
    # tylko od adresu, który wcześniej podpisał HELLO/ALIVE.
    if S.esp_addr is None or addr[:2] != S.esp_addr[:2] or len(data) <= FRAG.size:
        return
    S.esp_seen = time.monotonic()
    _, _, fid, idx, cnt = FRAG.unpack_from(data)
    frame = S.reasm.add(fid, idx, cnt, data[FRAG.size:])
    if frame is None:
        return
    if frame[:2] != b"\xff\xd8":
        S.bad_jpeg += 1
        return
    S.last = frame
    S.frames += 1
    S.bytes += len(frame)
    for v in S.viewers:
        v.push(frame)


class Udp(asyncio.DatagramProtocol):
    """Jedna instancja na gniazdo"""
 
    def connection_made(self, transport):
        self.tx = transport
 
    def datagram_received(self, data, addr):
        if data[:1] == bytes([DATA]):
            on_frame(data, addr)
        else:
            on_control(data, addr, self.tx)


def make_udp_sockets(port: int) -> list:
    """Gniazda UDP: IPv6 i IPv4. Jeśli system nie ma
    IPv6, zostaje IPv4. Gniazda są osobne."""
    socks = []
    try:
        s6 = socket.socket(socket.AF_INET6, socket.SOCK_DGRAM)
        s6.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
        s6.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s6.bind(("::", port))
        group = socket.inet_pton(socket.AF_INET6, GROUP)
        joined = []
        for idx, name in socket.if_nameindex():
            try:
                s6.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_JOIN_GROUP, group + struct.pack("@I", idx))
                joined.append(name)
            except OSError:
                pass                                  # interfejs bez IPv6/multicastu
        s6.setblocking(False)
        socks.append(s6)
        log.info("UDP/IPv6 port %d, multicast %s na interfejsach: %s", port, GROUP, ", ".join(joined) or "BRAK!")
    except OSError as e:
        log.warning("IPv6 niedostępne (%s) - tylko IPv4", e)
    s4 = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s4.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s4.bind(("0.0.0.0", port))                        # odbiera też broadcast 255.255.255.255
    s4.setblocking(False)
    socks.append(s4)
    log.info("UDP/IPv4 port %d (broadcast, zapas gdy sieć nie ma IPv6)", port)
    return socks


#WebSocket (przeglądarka)

async def handle_viewer(ws):
    v = Viewer(ws)
    S.viewers.add(v)
    ping()
    log.info("klient #%d POŁĄCZONY %s (razem %d)", v.id, ws.remote_address, len(S.viewers))
    await ws.send("kamera: online" if S.online else "kamera: offline")
    if S.last:
        v.push(S.last)
    pump = asyncio.create_task(v.pump())
    try:
        async for msg in ws:
            if not isinstance(msg, str):
                continue
            if msg.startswith("auth "):
                ok = bool(S.admin) and hmac.compare_digest(msg[5:].encode(), S.admin.encode())
                v.admin = ok
                if not ok:
                    await asyncio.sleep(1)          
                await ws.send("admin: OK" if ok else "admin: złe hasło / brak --admin")
            elif not v.admin:
                await ws.send("tylko podgląd - zaloguj się hasłem admina")
            elif CMD_RE.match(msg):
                log.info("komenda od #%d -> ESP32: %s", v.id, msg)
                send_command(msg)
            else:
                log.warning("odrzucona wiadomość od #%d: %r", v.id, msg[:40])
    except ConnectionClosed:
        pass
    finally:
        pump.cancel()
        S.viewers.discard(v)
        ping()
        log.info("klient #%d ROZŁĄCZONY (wysłano=%d pominięto=%d, razem %d)",
                 v.id, v.sent, v.dropped, len(S.viewers))


async def router(ws):
    if urlsplit(ws.request.path).path == "/view":
        await handle_viewer(ws)
    else:
        await ws.close(1008, "unknown path")


def process_request(connection, request):
    """Zwykłe żądania HTTP (bez Upgrade): strona podglądu, /health i /snapshot.jpg."""
    path = urlsplit(request.path).path
    if path == "/":
        resp = connection.respond(HTTPStatus.OK, HTML)
        del resp.headers["Content-Type"]
        resp.headers["Content-Type"] = "text/html; charset=utf-8"
        return resp
    if path == "/health":
        return connection.respond(
            HTTPStatus.OK,
            f"camera={'up' if S.online else 'down'} viewers={len(S.viewers)} "
            f"frames={S.frames} lost={S.lost}\n",
        )
    if path == "/snapshot.jpg" and S.last:
        resp = connection.respond(HTTPStatus.OK, "")
        resp.body = S.last
        del resp.headers["Content-Type"]
        resp.headers["Content-Type"] = "image/jpeg"
        resp.headers["Content-Length"] = str(len(S.last))
        return resp
    return None


#zadania w tle

async def housekeeping():
    """Co 2 s: PING kamery (keep-alive + liczba klientów) i wykrycie czy żyje."""
    while True:
        await asyncio.sleep(2)
        ping()
        online = S.esp_addr is not None and time.monotonic() - S.esp_seen < ESP_TIMEOUT
        if online != S.online:
            S.online = online
            log.info("kamera: %s", "ONLINE" if online else "OFFLINE")
            notify("kamera: online" if online else "kamera: offline")
            if not online:
                S.last = None


async def stats_task(interval: float):
    lf, lb, ll, lt = 0, 0, 0, time.monotonic()
    while True:
        await asyncio.sleep(interval)
        now = time.monotonic()
        dt = now - lt
        per = " ".join(f"#{v.id}(wysl={v.sent} pom={v.dropped})" for v in S.viewers)
        log.info("STAT kamera=%s fps=%.1f kB/s=%.0f utracone_klatki=%d ostatnia=%s B klienci=%d %s zly_mac=%d zly_jpeg=%d",
                 "UP" if S.online else "DOWN", (S.frames - lf) / dt, (S.bytes - lb) / 1024 / dt,
                 S.lost - ll, len(S.last) if S.last else "-", len(S.viewers), per, S.bad_mac, S.bad_jpeg)
        lf, lb, ll, lt = S.frames, S.bytes, S.lost, now


async def main(args):
    global S
    S = State(args.secret, args.admin)
    loop = asyncio.get_running_loop()
    for sk in make_udp_sockets(args.port):
        await loop.create_datagram_endpoint(Udp, sock=sk)
    async with serve(router, args.host, args.port, process_request=process_request,
                     max_size=2**21, ping_interval=20, ping_timeout=20, compression=None):
        log.info("strona: http://<adres-serwera>:%d/   sterowanie: %s", args.port,
                 "włączone (--admin)" if args.admin else "WYŁĄCZONE (brak --admin)")
        await asyncio.gather(housekeeping(), stats_task(args.stats))
 
 
if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default=None, help="adres nasłuchu HTTP/WS (domyślnie wszystkie, IPv4+IPv6)")
    ap.add_argument("--port", type=int, default=8765, help="port UDP (kamera) i TCP (przeglądarki)")
    ap.add_argument("--secret", required=True, help="wspólny sekret z ESP32 (discovery + podpisy komend)")
    ap.add_argument("--admin", default=None, help="hasło przeglądarki do wysyłania komend")
    ap.add_argument("--stats", type=float, default=5.0, help="co ile sekund log statystyk")
    ap.add_argument("-v", "--verbose", action="store_true")
    a = ap.parse_args()
    logging.basicConfig(level=logging.DEBUG if a.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)-7s %(message)s")
    try:
        asyncio.run(main(a))
    except KeyboardInterrupt:
        pass