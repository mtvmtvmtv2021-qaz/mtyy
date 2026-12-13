#!/usr/bin/env python3
"""server.py の動作確認（標準ライブラリのみ）。
使い方: PORT=8099 python3 server.py の起動後に  python3 test_server.py 8099
"""
import base64, json, os, socket, struct, sys, time

PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 8099
results = []


def check(name, ok, detail=""):
    results.append(ok)
    print(("PASS " if ok else "FAIL ") + name + (("  " + detail) if detail else ""))


def http_get(path="/"):
    s = socket.create_connection(("127.0.0.1", PORT), timeout=5)
    s.sendall(f"GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".encode())
    data = b""
    while True:
        chunk = s.recv(65536)
        if not chunk:
            break
        data += chunk
    s.close()
    return data


class WS:
    def __init__(self):
        self.s = socket.create_connection(("127.0.0.1", PORT), timeout=5)
        key = base64.b64encode(os.urandom(16)).decode()
        self.s.sendall((f"GET /ws HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                        f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n").encode())
        head = b""
        while b"\r\n\r\n" not in head:
            head += self.s.recv(1)
        self.ok = b" 101 " in head.split(b"\r\n")[0]
        self.buf = b""
        self.msgs = []

    def send(self, obj):
        payload = json.dumps(obj, ensure_ascii=False).encode()
        mask = os.urandom(4)
        n = len(payload)
        head = bytes([0x81])
        if n < 126:
            head += bytes([0x80 | n])
        else:
            head += bytes([0x80 | 126]) + struct.pack(">H", n)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self.s.sendall(head + mask + masked)

    def _recv_exact(self, n):
        while len(self.buf) < n:
            chunk = self.s.recv(65536)
            if not chunk:
                raise ConnectionError("closed")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def read_all(self, seconds):
        """指定秒数だけ受信して、受け取ったJSONを self.msgs に追加する。"""
        end = time.time() + seconds
        self.s.settimeout(0.2)
        while time.time() < end:
            try:
                b1, b2 = self._recv_exact(2)
            except socket.timeout:
                continue
            except ConnectionError:
                break
            ln = b2 & 0x7F
            if ln == 126:
                ln = struct.unpack(">H", self._recv_exact(2))[0]
            elif ln == 127:
                ln = struct.unpack(">Q", self._recv_exact(8))[0]
            payload = self._recv_exact(ln)
            if (b1 & 0x0F) == 1:
                self.msgs.append(json.loads(payload.decode()))
        self.s.settimeout(5)

    def take(self, t):
        return [m for m in self.msgs if m.get("t") == t]


# 1) 画面の配信
body = http_get("/")
check("GET / returns index.html", b"200 OK" in body and "修学旅行ナイトバトル".encode() in body)

# 2) 2人が同じ部屋に入る
a = WS(); b = WS()
check("websocket handshake", a.ok and b.ok)
a.send({"t": "join", "name": "たろう", "room": "TEST"})
a.read_all(0.4)
b.send({"t": "join", "name": "はなこ", "room": "TEST"})
a.read_all(0.4); b.read_all(0.4)
w_a = a.take("welcome"); w_b = b.take("welcome")
check("welcome received", bool(w_a) and bool(w_b))
check("host is first joiner", w_a and w_a[-1]["host"] is True and w_b and w_b[-1]["host"] is False)
check("teams balanced", w_a and w_b and w_a[-1]["team"] != w_b[-1]["team"])
lob = a.take("lobby")
check("lobby lists 2 players", bool(lob) and len(lob[-1]["players"]) == 2)

# 3) ホストが開始 → 開始通知と定期的なスナップショット
my_id_a = w_a[-1]["id"]
a.send({"t": "start"})
a.read_all(1.0); b.read_all(1.0)
check("start broadcast", bool(a.take("start")) and bool(b.take("start")))
snaps = b.take("snap")
check("snapshots arrive at ~10Hz", len(snaps) >= 5, f"count={len(snaps)} in 1s")
check("snapshot has players and phase play", bool(snaps) and snaps[-1]["phase"] == "play" and len(snaps[-1]["players"]) == 2)

# 4) 投げ → 当たり判定（A(紅) → B(白) 、チャージ満タン）
a_pos = next(p for p in snaps[-1]["players"] if p["id"] == my_id_a)
b_id = next(p["id"] for p in snaps[-1]["players"] if p["id"] != my_id_a)
b_pos = next(p for p in snaps[-1]["players"] if p["id"] == b_id)
a_team = a_pos["team"]
# 相手の位置へ向かって投げる（Aの近くから、Bの方向へ）
ox, oz = a_pos["x"], a_pos["z"] + (0.6 if a_team == 0 else -0.6)
dz = (b_pos["z"] - oz)
dx = (b_pos["x"] - ox)
a.send({"t": "throw", "ox": ox, "oy": 1.2, "oz": oz, "dx": dx, "dy": 0.0, "dz": dz, "charge": 1.0})
a.read_all(0.8); b.read_all(0.8)
hits = [m for m in a.take("ev") if m.get("kind") == "hit"]
check("throw hits enemy (charge)", bool(hits), hits[0]["text"] if hits else "no hit event")
if hits:
    check("charge hit gives +2", hits[0].get("pts") == 2)
last = b.take("snap")[-1]
check("team score updated", sum(last["team"]) >= 2, f"team={last['team']}")

# 5) 味方への投げは当たらない
a.send({"t": "throw", "ox": ox, "oy": 1.2, "oz": oz, "dx": 0.0, "dy": 0.0, "dz": -1.0, "charge": 0.1})
a.read_all(0.5)
check("throw with no enemy in line produces no hit", not [m for m in a.msgs if m.get("kind") == "hit" and m.get("pts") == 1])

# 6) 不正な投げ位置（遠すぎ）は無視
before = len([m for m in a.msgs if m.get("kind") == "hit"])
a.send({"t": "throw", "ox": 0, "oy": 1.2, "oz": 0, "dx": dx, "dy": 0, "dz": dz, "charge": 1.0})
a.read_all(0.5)
check("cheat origin far away is ignored", len([m for m in a.msgs if m.get("kind") == "hit"]) == before)

# 7) 部屋がいっぱい/ゲーム中の新規参加は断られる
c = WS()
c.send({"t": "join", "name": "おそい", "room": "TEST"})
c.read_all(0.5)
check("late join during play is refused", bool(c.take("err")))

# 8) 切断後もサーバーが動いている（ロビーに戻ると誰も残らない）
a.s.close(); b.s.close(); c.s.close()
time.sleep(0.5)
d = WS()
check("server still accepts new connections", d.ok)
d.send({"t": "join", "name": "ひとり", "room": "NEWROOM"})
d.read_all(0.4)
check("single player can join new room", bool(d.take("welcome")))
d.s.close()

print()
print(f"{sum(results)}/{len(results)} passed")
sys.exit(0 if all(results) else 1)
