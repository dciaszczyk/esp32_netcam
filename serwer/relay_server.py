#!/usr/bin/env python3
"""
Serwer pośredniczący dla ESP32-CAM.

  ESP32  --ws://host:8765/esp?token=...-->  serwer  --ws://host:8765/view-->  przeglądarki
  Przeglądarka: http://host:8765/

Wymagania: pip install "websockets>=13"
Uruchomienie: python relay_server.py --token zmien-mnie
"""
import argparse
import asyncio
import hmac
import logging
import re
import time
from http import HTTPStatus
from urllib.parse import parse_qs, urlsplit

from websockets.asyncio.server import broadcast, serve
from websockets.exceptions import ConnectionClosed

log = logging.getLogger("relay")

CMD_RE = re.compile(r"^(framesize|quality|hmirror|vflip|brightness|contrast):-?\d{1,2}$")

HTML = """<!doctype html><meta charset=utf-8>
<meta name=viewport content="width=device-width,initial-scale=1"><title>ESP32-CAM</title>
<style>
body{margin:0;background:#000;color:#ccc;font:14px system-ui}
img{width:100%;display:block}
#bar{position:fixed;top:6px;left:8px;text-shadow:0 0 3px #000;
     display:flex;gap:10px;flex-wrap:wrap;align-items:center;
     background:rgba(0,0,0,.45);padding:6px 10px;border-radius:8px}
#bar label{display:flex;gap:4px;align-items:center;cursor:pointer}
#bar input[type=range]{width:90px}
</style>
<div id=bar>
  <span id=s>łączenie…</span>
  <select id=res>
    <option value="">rozdzielczość</option>
    <option value=5>QVGA</option>
    <option value=8>VGA</option>
    <option value=9>SVGA</option>
    <option value=10>XGA</option>
  </select>
  <label><input type=checkbox id=hm> hmirror</label>
  <label><input type=checkbox id=vf> vflip</label>
  <label>jakość <input type=range id=q min=4 max=63 value=12> <span id=qv>12</span></label>
</div>
<img id=v alt="">
<script>
const img=document.getElementById('v'),st=document.getElementById('s');
const res=document.getElementById('res'),hm=document.getElementById('hm'),vf=document.getElementById('vf');
const q=document.getElementById('q'),qv=document.getElementById('qv');
let ws,n=0,info='';

img.onload=()=>URL.revokeObjectURL(img.src);

function send(cmd){
  if(ws&&ws.readyState===1) ws.send(cmd);
  else info='brak połączenia';
}

res.onchange=e=>{ if(e.target.value) send('framesize:'+e.target.value); };
hm.onchange  =e=>send('hmirror:'+(e.target.checked?1:0));
vf.onchange  =e=>send('vflip:'  +(e.target.checked?1:0));
q.oninput    =e=>{ qv.textContent=e.target.value; };  // podgląd suwaka
q.onchange   =e=>send('quality:'+e.target.value);     // wyślij po puszczeniu

function go(){
  ws=new WebSocket((location.protocol==='https:'?'wss://':'ws://')+location.host+'/view');
  ws.binaryType='blob';
  ws.onopen=()=>{info='połączono'};
  ws.onmessage=e=>{
    if(typeof e.data==='string'){info=e.data;return}
    if(!img.complete&&img.src.startsWith('blob:'))URL.revokeObjectURL(img.src);
    img.src=URL.createObjectURL(e.data);n++};
  ws.onclose=()=>{info='rozłączono, ponawiam…';setTimeout(go,1000)};
}
setInterval(()=>{st.textContent=(n?n+' fps · ':'')+info;n=0},1000);
go();
</script>"""


class Viewer:
    """Jeden klient-przeglądarka. Slot na JEDNĄ najnowszą klatkę: wolny klient
    gubi klatki, a nie spowalnia pozostałych ani nie zjada pamięci serwera."""

    _next_id = 1

    def __init__(self, ws):
        self.ws = ws
        self.id = Viewer._next_id
        Viewer._next_id += 1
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


class State:
    def __init__(self, token: str):
        self.token = token
        self.source = None
        self.last = None          
        self.viewers = set()
        self.frames = 0
        self.bytes = 0
        self.last_frame_t = 0.0
        self.bad = 0


S: State


def notify(text: str):
    broadcast([v.ws for v in S.viewers], text)


async def handle_source(ws):
    if S.source is not None:
        log.warning("nowe połączenie ESP32 zastępuje poprzednie")
        await S.source.close(1000, "replaced")
    S.source = ws
    peer = ws.remote_address
    log.info("ESP32 POŁĄCZONE z %s", peer)
    notify("kamera: online")
    try:
        async for msg in ws:
            if isinstance(msg, bytes):
                if len(msg) < 4 or msg[:2] != b"\xff\xd8":
                    S.bad += 1
                    log.warning("ramka bez nagłówka JPEG (len=%d) - pomijam", len(msg))
                    continue
                S.last = msg
                S.frames += 1
                S.bytes += len(msg)
                S.last_frame_t = time.monotonic()
                for v in S.viewers:
                    v.push(msg)
            else:
                log.info("tekst od ESP32: %s", msg)
    except ConnectionClosed as e:
        log.warning("ESP32 rozłączone: code=%s reason=%r", getattr(e.rcvd, "code", None),
                    getattr(e.rcvd, "reason", ""))
    finally:
        if S.source is ws:
            S.source = None
            S.last = None
            notify("kamera: offline")
        log.info("ESP32 sesja zakończona")


async def handle_viewer(ws):
    v = Viewer(ws)
    S.viewers.add(v)
    log.info("klient #%d POŁĄCZONY %s (razem %d)", v.id, ws.remote_address, len(S.viewers))
    await ws.send("kamera: online" if S.source else "kamera: offline")
    if S.last:
        v.push(S.last)
    pump = asyncio.create_task(v.pump())
    try:
        async for msg in ws:
            if isinstance(msg, str) and CMD_RE.match(msg):
                if S.source:
                    log.info("komenda od #%d -> ESP32: %s", v.id, msg)
                    await S.source.send(msg)
                else:
                    log.warning("komenda %r, ale ESP32 offline", msg)
            else:
                log.warning("odrzucona wiadomość od #%d: %r", v.id, msg if isinstance(msg, str) else "<bin>")
    except ConnectionClosed:
        pass
    finally:
        pump.cancel()
        S.viewers.discard(v)
        log.info("klient #%d ROZŁĄCZONY (wysłano=%d pominięto=%d, razem %d)",
                 v.id, v.sent, v.dropped, len(S.viewers))


async def router(ws):
    parts = urlsplit(ws.request.path)
    if parts.path == "/esp":
        tok = parse_qs(parts.query).get("token", [""])[0]
        if not hmac.compare_digest(tok, S.token):
            log.warning("odrzucono ESP z %s: zły token", ws.remote_address)
            await ws.close(1008, "bad token")
            return
        await handle_source(ws)
    elif parts.path == "/view":
        await handle_viewer(ws)
    else:
        await ws.close(1008, "unknown path")


def process_request(connection, request):
    """Zwykłe żądania HTTP (bez Upgrade): strona podglądu i /health."""
    path = urlsplit(request.path).path
    if path == "/":
        resp = connection.respond(HTTPStatus.OK, HTML)
        del resp.headers["Content-Type"]
        resp.headers["Content-Type"] = "text/html; charset=utf-8"
        return resp
    if path == "/health":
        return connection.respond(
            HTTPStatus.OK,
            f"source={'up' if S.source else 'down'} viewers={len(S.viewers)} frames={S.frames}\n",
        )
    return None  


async def stats_task(interval: float):
    lf, lb, lt = 0, 0, time.monotonic()
    while True:
        await asyncio.sleep(interval)
        now = time.monotonic()
        dt = now - lt
        fps = (S.frames - lf) / dt
        kbs = (S.bytes - lb) / 1024 / dt
        per = " ".join(f"#{v.id}(wysl={v.sent} pom={v.dropped})" for v in S.viewers)
        log.info("STAT źródło=%s fps=%.1f kB/s=%.0f ostatnia=%s B klienci=%d %s złe=%d",
                 "UP" if S.source else "DOWN", fps, kbs,
                 len(S.last) if S.last else "-", len(S.viewers), per, S.bad)
        if S.source and S.last_frame_t and now - S.last_frame_t > 3:
            log.warning("ESP32 połączone, ale brak klatek od %.1f s", now - S.last_frame_t)
        lf, lb, lt = S.frames, S.bytes, now


async def main(args):
    global S
    S = State(args.token)
    async with serve(router, args.host, args.port, process_request=process_request,
                     max_size=2**21, ping_interval=20, ping_timeout=20, compression=None):
        log.info("słucham na http://%s:%d/ (ESP: /esp?token=..., klienci: /view)", args.host, args.port)
        await stats_task(args.stats)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--token", required=True)
    ap.add_argument("--stats", type=float, default=5.0, help="co ile sekund log statystyk")
    ap.add_argument("-v", "--verbose", action="store_true")
    a = ap.parse_args()
    logging.basicConfig(level=logging.DEBUG if a.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)-7s %(message)s")
    try:
        asyncio.run(main(a))
    except KeyboardInterrupt:
        pass
