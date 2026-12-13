#!/usr/bin/env python3
"""修学旅行ナイトバトル オンラインサーバー（標準ライブラリのみ / Python 3.8+）

起動:  python3 server.py
開く:  このPCなら http://localhost:8080
       同じWi-Fiの別端末（Chromebookなど）は http://このPCのIPアドレス:8080

1つのポートで「ゲーム画面（index.html）の配信」と「WebSocket通信」の両方を行います。
ゲームの判定（当たり・巡回・減点）はすべてサーバー側で行い、各端末は表示だけを担当します。
"""
import asyncio
import base64
import hashlib
import json
import math
import os
import random
import struct

PORT = int(os.environ.get("PORT", "8080"))
HERE = os.path.dirname(os.path.abspath(__file__))
WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
MATCH_SEC = 240          # 1試合の長さ（実時間・秒）。ゲーム内では22:00〜06:00に相当
TICK = 0.1               # サーバーの更新間隔（秒）＝10Hz
MAX_MSG = 64 * 1024      # 受信メッセージの上限サイズ
ROOM_MAX = 8

TEACHERS = {
    "taiiku":  {"name": "体育の先生",   "fine": 8, "warn": "ドスドスと大きな足音……！ 体育の先生の巡回だ！ 布団へ！"},
    "tannin":  {"name": "担任の先生",   "fine": 5, "warn": "廊下から足音……。担任の巡回だ！ 布団へ！"},
    "kyoto":   {"name": "教頭先生",     "fine": 5, "warn": "足音がしない……でも廊下の明かりが揺れた。教頭先生が来る！"},
    "shinnin": {"name": "新任の先生",   "fine": 5, "warn": "廊下から足音……。新任の先生の巡回だ！ 布団へ！"},
}
TEACHER_KEYS = list(TEACHERS.keys())
TIER_TXT = [
    "騒ぎは落ち着いている。",
    "声が大きくなってきた！",
    "隣の部屋まで聞こえていそうだ……",
    "MAX！ 限界の騒音！ 抜き打ちが来るかも……",
]
ROOM_CODE_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ"


def clamp(v, lo, hi):
    return lo if v < lo else hi if v > hi else v


def num(v, default=0.0):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return default
    return f if math.isfinite(f) else default


def tier_of(n):
    return 3 if n >= 90 else 2 if n >= 70 else 1 if n >= 40 else 0


def futon_pos(team, slot):
    """布団の位置。紅組は奥、白組は手前。1組4人まで。"""
    return (-5.4 + 3.6 * slot, -4.2 if team == 0 else 4.2)


# ---------------------------------------------------------------- WebSocket 最小実装

async def read_http_request(reader):
    data = await reader.readuntil(b"\r\n\r\n")
    lines = data.decode("latin-1").split("\r\n")
    method, path, _ = lines[0].split(" ", 2)
    headers = {}
    for ln in lines[1:]:
        if ":" in ln:
            k, v = ln.split(":", 1)
            headers[k.strip().lower()] = v.strip()
    return method, path, headers


def ws_accept(key):
    return base64.b64encode(hashlib.sha1((key + WS_GUID).encode()).digest()).decode()


async def ws_read(reader):
    b1, b2 = await reader.readexactly(2)
    opcode = b1 & 0x0F
    masked = b2 & 0x80
    ln = b2 & 0x7F
    if ln == 126:
        ln = struct.unpack(">H", await reader.readexactly(2))[0]
    elif ln == 127:
        ln = struct.unpack(">Q", await reader.readexactly(8))[0]
    if ln > MAX_MSG:
        raise ValueError("message too large")
    mask = await reader.readexactly(4) if masked else b""
    payload = await reader.readexactly(ln) if ln else b""
    if masked:
        payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    return opcode, payload


def ws_frame(opcode, payload):
    head = bytes([0x80 | opcode])
    n = len(payload)
    if n < 126:
        head += bytes([n])
    elif n < 65536:
        head += bytes([126]) + struct.pack(">H", n)
    else:
        head += bytes([127]) + struct.pack(">Q", n)
    return head + payload


# ---------------------------------------------------------------- 接続・部屋・プレイヤー

NEXT_ID = [1]
ROOMS = {}


class Conn:
    def __init__(self, writer):
        self.w = writer
        self.id = NEXT_ID[0]
        NEXT_ID[0] += 1
        self.room = None

    def send(self, obj):
        try:
            self.w.write(ws_frame(1, json.dumps(obj, ensure_ascii=False).encode("utf-8")))
        except Exception:
            pass


class Player:
    def __init__(self, pid, name, team, slot):
        self.id = pid
        self.name = (name or "").strip()[:8] or "名無し"
        self.team = team
        self.slot = slot
        self.x, self.z = futon_pos(team, slot)
        self.ry = 0.0
        self.lying = False
        self.moving = False
        self.score = 0


class Room:
    def __init__(self, code):
        self.code = code
        self.conns = {}      # pid -> Conn
        self.players = {}    # pid -> Player
        self.host = None
        self.phase = "lobby"  # lobby / play / end
        self.reset_match()

    def reset_match(self):
        self.level = 20.0
        self.tier = 0
        self.elapsed = 0.0
        self.patrol = None
        self.next_patrol = 40.0
        self.force_key = None
        self.team_pts = [0, 0]
        self.all_found = False

    def broadcast(self, obj):
        for c in list(self.conns.values()):
            c.send(obj)

    def ev(self, kind, text, **extra):
        d = {"t": "ev", "kind": kind, "text": text}
        d.update(extra)
        self.broadcast(d)

    def add_player(self, conn, name):
        counts = [0, 0]
        for p in self.players.values():
            counts[p.team] += 1
        team = 0 if counts[0] <= counts[1] else 1
        if counts[team] >= 4:
            team = 1 - team
        if counts[team] >= 4:
            return None
        used = {p.slot for p in self.players.values() if p.team == team}
        slot = min(i for i in range(4) if i not in used)
        p = Player(conn.id, name, team, slot)
        self.players[conn.id] = p
        self.conns[conn.id] = conn
        if self.host is None:
            self.host = conn.id
        return p

    def remove(self, pid):
        self.players.pop(pid, None)
        self.conns.pop(pid, None)
        if self.host == pid:
            self.host = next(iter(self.conns), None)

    # ---- 試合の進行
    def start_patrol(self, t, key, surprise):
        T = TEACHERS[key]
        arrive = t if surprise else t + 3.0
        self.patrol = {"key": key, "surprise": surprise, "arrive": arrive,
                       "end": arrive + 6.0, "marked": set(), "arrived": False}
        if surprise:
            self.ev("patrol", f"{T['name']}が抜き打ちで入ってきた！ 騒ぎすぎだ！")
        else:
            self.ev("patrol", T["warn"])

    def arrive(self, t):
        P = self.patrol
        P["arrived"] = True
        T = TEACHERS[P["key"]]
        self.ev("patrol", "ふすまがスッと開いた！ 懐中電灯が部屋を照らす……")
        caught_all = 0
        for p in self.players.values():
            busted = (p.id in P["marked"]) or (not p.lying) or p.moving or random.random() < 0.03
            if not busted:
                continue
            if P["key"] == "shinnin" and random.random() < 0.35:
                self.ev("escape", f"{p.name}、なんとか見逃された……！ セーフ！")
                continue
            if p.id in P["marked"]:
                why = "枕の投げ込みで布団が動いた！"
            elif not p.lying:
                why = "布団の外にいた！"
            elif p.moving:
                why = "寝返りが大きすぎた！"
            else:
                why = "寝息に合わせず動いていた！"
            p.score -= T["fine"]
            self.team_pts[p.team] -= T["fine"]
            caught_all += 1
            self.ev("found", f"{p.name}、{why} 見つかった！ −{T['fine']}点", pid=p.id)
        if caught_all == len(self.players) and caught_all > 0:
            self.all_found = True

    def end_patrol(self, t):
        key = self.patrol["key"]
        self.patrol = None
        self.ev("patrol", f"{TEACHERS[key]['name']}が部屋を出ていった……。ふう。")
        if key == "tannin" and random.random() < 0.3:
            self.ev("feint", "……戻ってきた！？ 担任のフェイントだ！")
            self.force_key = "tannin"
            self.next_patrol = t + 3.0
        else:
            self.next_patrol = t + (25 if self.tier >= 2 else 40 if self.tier == 1 else 60) + random.random() * 20

    def step(self, dt):
        t = self.elapsed = self.elapsed + dt
        self.level = min(100.0, self.level * (0.985 ** dt))   # 静かだと少しずつ下がる
        nt = tier_of(self.level)
        if nt > self.tier:
            self.ev("noise", TIER_TXT[nt], tier=nt)
        self.tier = nt
        if self.patrol is None and self.tier == 3 and random.random() < 0.3 * dt:
            self.start_patrol(t, random.choice(TEACHER_KEYS), True)
            self.level = 50.0
            self.tier = tier_of(self.level)
        if self.patrol is None and t >= self.next_patrol:
            self.start_patrol(t, self.force_key or random.choice(TEACHER_KEYS), False)
            self.force_key = None
        P = self.patrol
        if P:
            if not P["arrived"] and t >= P["arrive"]:
                self.arrive(t)
            if t >= P["end"]:
                self.end_patrol(t)
        if t >= MATCH_SEC:
            self.finish()

    def hit(self, a, b, charge):
        big = charge > 0.6
        pts = 2 if big else 1
        self.level = min(100.0, self.level + (4 if big else 2))
        P = self.patrol
        if P and not P["arrived"] and b.lying and b.id not in P["marked"]:
            P["marked"].add(b.id)
            a.score += 3
            self.team_pts[a.team] += 3
            self.ev("sneak", f"{a.name}が巡回中に{b.name}の布団へ枕を投げ込んだ！ {b.name}がバレた！ +3点",
                    pid=a.id, pts=3)
            return
        a.score += pts
        self.team_pts[a.team] += pts
        what = "チャージ投げ" if big else "枕"
        self.ev("hit", f"{a.name}の{what}が{b.name}に命中！ +{pts}点", pid=a.id, pts=pts)

    def finish(self):
        if self.phase != "play":
            return
        self.phase = "end"
        self.patrol = None
        tp = self.team_pts
        if tp[0] == tp[1]:
            text = "引き分け……両組とも廊下で正座。"
        elif tp[0] > tp[1]:
            text = "紅組の勝ち！ 朝食会場で堂々と着席。"
        else:
            text = "白組の勝ち！ 朝食会場で堂々と着席。"
        if self.all_found:
            text = "全員見つかった！ 全員そろって廊下で正座（特別エンディング）"
        self.broadcast({"t": "end", "scores": tp, "text": text})

    def snapshot(self):
        P = self.patrol
        teacher = None
        if P:
            teacher = {"key": P["key"], "phase": "arrive" if P["arrived"] else "warn"}
        return {
            "t": "snap",
            "phase": self.phase,
            "elapsed": round(self.elapsed, 2),
            "level": round(self.level, 1),
            "tier": self.tier,
            "team": self.team_pts,
            "teacher": teacher,
            "players": [{"id": p.id, "name": p.name, "team": p.team,
                         "x": round(p.x, 2), "z": round(p.z, 2), "ry": round(p.ry, 3),
                         "lying": p.lying, "score": p.score} for p in self.players.values()],
        }

    def lobby_msg(self):
        return {"t": "lobby", "host": self.host,
                "players": [{"id": p.id, "name": p.name, "team": p.team} for p in self.players.values()]}


# ---------------------------------------------------------------- メッセージ処理

def random_code():
    return "".join(random.choice(ROOM_CODE_CHARS) for _ in range(4))


def on_join(conn, msg):
    if conn.room is not None:
        return
    code = str(msg.get("room", "")).strip().upper()[:6] or random_code()
    room = ROOMS.get(code)
    if room is None:
        room = ROOMS[code] = Room(code)
    if room.phase == "play":
        conn.send({"t": "err", "text": "ゲーム中です。終わるまで待ってください。"})
        return
    if len(room.players) >= ROOM_MAX:
        conn.send({"t": "err", "text": "この部屋は満員です（8人まで）。"})
        return
    p = room.add_player(conn, msg.get("name", ""))
    conn.room = room
    conn.send({"t": "welcome", "id": conn.id, "room": code, "host": room.host == conn.id,
               "team": p.team, "spawn": {"x": p.x, "z": p.z}})
    room.broadcast(room.lobby_msg())


def on_start(conn):
    room = conn.room
    if room is None or room.host != conn.id:
        return
    if len(room.players) < 2:
        conn.send({"t": "err", "text": "2人以上で始められます。"})
        return
    room.reset_match()
    room.phase = "play"
    for p in room.players.values():
        p.x, p.z = futon_pos(p.team, p.slot)
        p.lying = False
        p.moving = False
        p.score = 0
    room.broadcast({"t": "start"})


def on_state(conn, msg):
    room = conn.room
    p = room.players.get(conn.id) if room else None
    if p is None:
        return
    p.x = clamp(num(msg.get("x")), -7.4, 7.4)
    p.z = clamp(num(msg.get("z")), -6.8, 6.8)
    p.ry = num(msg.get("ry"))
    p.lying = bool(msg.get("lying"))
    p.moving = bool(msg.get("moving")) and not p.lying


def on_throw(conn, msg):
    room = conn.room
    if room is None or room.phase != "play":
        return
    a = room.players.get(conn.id)
    if a is None or a.lying:
        return
    o = (num(msg.get("ox")), num(msg.get("oy")), num(msg.get("oz")))
    d = (num(msg.get("dx")), num(msg.get("dy")), num(msg.get("dz")))
    if math.hypot(o[0] - a.x, o[2] - a.z) > 2.0:      # 投げ位置は自分の近くのみ
        return
    L = math.sqrt(d[0] ** 2 + d[1] ** 2 + d[2] ** 2)
    if L < 1e-6:
        return
    d = (d[0] / L, d[1] / L, d[2] / L)
    charge = clamp(num(msg.get("charge")), 0.0, 1.0)
    rng = 6.0 + charge * 10.0
    best = None
    for q in room.players.values():
        if q.team == a.team:
            continue
        # 光線と人（半径0.6の球、中心の高さ1.0）の当たり判定
        wx, wy, wz = q.x - o[0], 1.0 - o[1], q.z - o[2]
        tca = wx * d[0] + wy * d[1] + wz * d[2]
        if tca < 0 or tca > rng:
            continue
        d2 = (wx * wx + wy * wy + wz * wz) - tca * tca
        if d2 > 0.36:
            continue
        if best is None or tca < best[0]:
            best = (tca, q)
    if best is not None:
        room.hit(a, best[1], charge)


def handle_msg(conn, msg):
    t = msg.get("t")
    if t == "join":
        on_join(conn, msg)
    elif t == "start":
        on_start(conn)
    elif t == "state":
        on_state(conn, msg)
    elif t == "throw":
        on_throw(conn, msg)


def leave(conn):
    room = conn.room
    if room is None:
        return
    conn.room = None
    room.remove(conn.id)
    if not room.conns:
        ROOMS.pop(room.code, None)
        return
    room.broadcast(room.lobby_msg())


# ---------------------------------------------------------------- 接続ハンドラ / 定期処理

INDEX_PATH = os.path.join(HERE, "index.html")


async def handle(reader, writer):
    conn = Conn(writer)
    try:
        _method, path, headers = await read_http_request(reader)
        if headers.get("upgrade", "").lower() == "websocket":
            writer.write(("HTTP/1.1 101 Switching Protocols\r\n"
                          "Upgrade: websocket\r\nConnection: Upgrade\r\n"
                          "Sec-WebSocket-Accept: %s\r\n\r\n" % ws_accept(headers["sec-websocket-key"])).encode())
            await writer.drain()
            while True:
                op, payload = await ws_read(reader)
                if op == 8:          # close
                    break
                if op == 9:          # ping
                    writer.write(ws_frame(10, payload))
                    continue
                if op == 1:          # text
                    try:
                        msg = json.loads(payload.decode("utf-8"))
                    except (ValueError, UnicodeDecodeError):
                        continue
                    if isinstance(msg, dict):
                        handle_msg(conn, msg)
        else:
            if path.split("?")[0] in ("/", "/index.html") and os.path.exists(INDEX_PATH):
                with open(INDEX_PATH, "rb") as f:
                    body = f.read()
                head = ("HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\n"
                        "Content-Length: %d\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n" % len(body))
            else:
                body = b"not found"
                head = ("HTTP/1.1 404 Not Found\r\nContent-Type: text/plain\r\n"
                        "Content-Length: %d\r\nConnection: close\r\n\r\n" % len(body))
            writer.write(head.encode() + body)
            await writer.drain()
    except (asyncio.IncompleteReadError, ConnectionError, ValueError, KeyError, UnicodeDecodeError):
        pass
    finally:
        leave(conn)
        try:
            writer.close()
        except Exception:
            pass


async def ticker():
    while True:
        await asyncio.sleep(TICK)
        for code, room in list(ROOMS.items()):
            if not room.conns:
                ROOMS.pop(code, None)
                continue
            if room.phase == "play":
                room.step(TICK)
            if room.phase in ("play", "end"):
                room.broadcast(room.snapshot())


async def main():
    asyncio.ensure_future(ticker())
    server = await asyncio.start_server(handle, "0.0.0.0", PORT)
    print(f"起動しました: http://localhost:{PORT}")
    print("同じWi-Fiの別端末（Chromebookなど）からは http://このPCのIPアドレス:%d を開いてください" % PORT)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
