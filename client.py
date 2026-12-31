import argparse
import ctypes
import os
import socket
import sys
import time
from pathlib import Path
from uuid import uuid4

from cache import Entry, ttl_value
from config import HOST, PORT, ROOT, SAMPLES, TTL, MAX_FILE
from datanode import digest
from protocol import Error, decode, encode, frame, receive


class Client:
    def __init__(self, number, port=PORT, log=print, key=None):
        self.name = f"CLIENT_{number}"
        self.port, self.log, self.key = port, log, key
        self.entries, self.handles = {}, {}
        self.ttl = TTL
        self.history = []
        self.sock = None
        self.connect()

    def connect(self):
        self.sock = socket.create_connection((HOST, self.port), timeout=15)
        try:
            self.rpc("HELLO")
            if self.key:
                self.rpc("JOIN", key=self.key)
            # Kết nối mới không còn phiên phía Server. Giữ nguyên bản dirty để thử lại.
            for entry in self.entries.values():
                if entry.opened:
                    self.rpc("OPEN", file_handle=entry.meta["file_handle"])
                    entry.valid = False
        except Exception:
            self.disconnect()
            raise

    def disconnect(self):
        if self.sock:
            self.sock.close()
            self.sock = None

    def rpc(self, method, **params):
        if not self.sock:
            self.connect()
        rid = f"R{len(self.history)+1:03d}"
        packet = frame(dict(request_id=rid, client_id=self.name, method=method, params=params))
        self.history.append(method)
        self.log(f"[{self.name}] [RPC REQUEST] {rid} | {method}")
        try:
            self.sock.sendall(packet)
            res = receive(self.sock)
            if res.get("request_id") != rid:
                raise Error("INVALID_RESPONSE")
        except (EOFError, OSError, Error) as exc:
            self.disconnect()
            raise Error("CONNECTION_LOST") from exc
        self.log(f"[RPC RESPONSE] {rid} | {res['error'] or 'SUCCESS'}")
        if not res["success"]:
            raise Error(res["error"])
        return res["result"]

    def ttl_set(self, seconds):
        self.ttl = ttl_value(seconds)
        for e in self.entries.values():
            e.ttl = self.ttl

    def lookup(self, path):
        self.log(f"[{self.name}] LOOKUP path={path!r}")
        h = self.rpc("LOOKUP", path=path)["file_handle"]
        self.handles[path] = h
        self.log(f"[LOOKUP] File Handle = {h}")
        return h

    def metadata(self, path, method="GETATTR"):
        return self.rpc(method, file_handle=self.handles.get(path) or self.lookup(path))

    def refresh(self, path, meta):
        entry = self.entries.get(path)
        if entry:
            self.log(f"[CACHE] Local  mtime={entry.meta['mtime']} v{entry.meta['version']}")
        self.log(f"[CACHE] Server mtime={meta['mtime']} v{meta['version']}")
        if entry and entry.matches(meta):
            entry.checked = time.monotonic()
            entry.opened = True
            self.log("[CACHE] CACHE VALIDATED")
            return entry.data
        if entry:
            entry.valid = False
        self.log("[CACHE] CACHE INVALIDATED" if entry else "[CACHE] CACHE MISS")
        result = self.rpc("READ", file_handle=meta["file_handle"])
        data = decode(result["data"])
        meta = result["meta"]
        if digest(data) != meta["sha256"] or len(data) != meta["size"]:
            raise Error("INTEGRITY_ERROR")
        self.entries[path] = Entry(meta, data, self.ttl, time.monotonic())
        self.log(f"[READ] Cached locally | {len(data)} bytes | v{meta['version']}")
        return data

    def open(self, path):
        if path in self.entries and self.entries[path].opened:
            raise Error("ALREADY_OPEN")
        try:
            meta = self.metadata(path, "OPEN")
        except Error as exc:
            if str(exc) != "INVALID_HANDLE":
                raise
            self.lookup(path)
            meta = self.metadata(path, "OPEN")
        self.log(f"[OPEN] {path} | {meta['size']} bytes")
        try:
            return self.refresh(path, meta)
        except Error:
            if self.sock:
                self.rpc("CLOSE", file_handle=meta["file_handle"], discard=True)
            raise

    def current(self, path):
        e = self.entries.get(path)
        if not e or not e.opened:
            raise Error("NOT_OPEN")
        return e

    def read(self, path):
        e = self.current(path)
        self.log(f"[{self.name}] [READ] {path}")
        # Không xác thực đè lên dữ liệu chưa công bố. Hit không đặt lại mốc TTL.
        if e.dirty:
            self.log("[CACHE] DIRTY | bản cục bộ")
        elif e.expired() or not e.valid:
            self.log("[CACHE] TTL EXPIRED / cần xác thực")
            try:
                return self.refresh(path, self.metadata(path))
            except (OSError, Error):
                self.log("[ERROR] Không xác thực được Cache")
                raise
        else:
            self.log("[CACHE] CACHE HIT | 0 RPC")
        return e.data

    def write(self, path, data):
        e = self.current(path)
        if len(data) > MAX_FILE:
            raise Error("FILE_TOO_LARGE")
        e.data, e.dirty = data, True
        self.log(f"[{self.name}] [WRITE] {e.meta['file_handle']} | {len(data)} bytes | dirty=True, chưa commit")

    def close(self, path, discard=False):
        e = self.current(path)
        h = e.meta["file_handle"]
        if e.dirty and not discard:
            self.rpc("WRITE", file_handle=h, version=e.meta["version"], data=encode(e.data))
            self.log("[WRITE] STAGED | chờ CLOSE")
        result = self.rpc("CLOSE", file_handle=h, discard=discard)
        # CLOSE sạch có thể trả phiên bản mới hơn nội dung đang nằm trong Cache.
        if discard or (not e.dirty and not e.matches(result)):
            del self.entries[path]
        else:
            e.meta, e.dirty, e.opened = result, False, False
            e.checked = time.monotonic()
        self.log(f"[CLOSE] {path} | v{result['version']} mtime={result['mtime']} | dirty=False")
        return result

    def clear(self):
        self.entries = {p: e for p, e in self.entries.items() if e.opened or e.dirty}

    def transfer(self, path, upload):
        if upload:
            files = sorted(f for f in SAMPLES.iterdir() if f.is_file() and not f.is_symlink())
            for i, f in enumerate(files, 1):
                print(i, f.name)
            n = int(input("Chọn tệp mẫu: "))
            if not 1 <= n <= len(files):
                raise Error("INVALID_FILE")
            data = files[n-1].read_bytes()
            try:
                self.lookup(path)
                if input("Thay nội dung tệp hiện có? (y/N) ") != "y":
                    return
            except Error as exc:
                if str(exc) != "FILE_NOT_FOUND":
                    raise
                self.rpc("CREATE", path=path)
            self.open(path)
            self.write(path, data)
            self.close(path)
        else:
            self.open(path)
            data = self.read(path)
            self.close(path)
            out = local_folder("downloads") / Path(path).name
            if out.is_symlink() or out.resolve().parent != ROOT / "downloads":
                raise Error("INVALID_PATH")
            if out.exists() and input("Ghi đè tệp đã tải? (y/N) ") != "y":
                return
            if out.exists():
                out.unlink()
            with out.open("xb") as dest:
                dest.write(data)
        print(f"[RESULT] {path} | {len(data)} bytes | SHA256 {digest(data)}")


def local_folder(name):
    folder = ROOT / name
    folder.mkdir(exist_ok=True)
    if folder.resolve() != folder:
        raise Error("INVALID_PATH")
    return folder


def show(path, data, meta):
    try:
        if not path.lower().endswith(".bin"):
            value = data.decode()
            if all(c.isprintable() or c in "\r\n\t" for c in value):
                print("[RESULT]", value)
                return
    except UnicodeDecodeError:
        pass
    print(f"[RESULT] {path} | {len(data)} bytes | Chunk đã commit: {meta['count']}")
    print("SHA256", digest(data))


def menu(c):
    while True:
        print(f"""
===========================================================
       DISTRIBUTED FILE SYSTEM SIMULATOR | {c.name}
===========================================================
Server: {HOST}:{c.port} | PID {os.getpid()} | Cache TTL: {c.ttl:g} giây
 1. Danh sách tệp (LIST)           9. Xem Cache
 2. File Handle (LOOKUP)          10. Xóa Cache sạch đã đóng
 3. Mở tệp (OPEN)                 11. Cấu hình Cache TTL
 4. Đọc tệp (READ)                12. Thông tin Chunk
 5. Chỉnh sửa (WRITE)             13. Upload từ sample_data
 6. Đóng tệp (CLOSE)              14. Download về downloads
 7. Tạo mới (CREATE)              15. Lịch sử RPC
 8. Thuộc tính (GETATTR)           0. Thoát""")
        try:
            a = int(input("Chọn chức năng: "))
            if a in (2, 3, 4, 5, 6, 7, 8, 12, 13, 14):
                path = input("Virtual Path [/docs/file.txt]: ") or "/docs/file.txt"
            if a == 0:
                for p, e in list(c.entries.items()):
                    if e.dirty:
                        choice = input(f"{p} chưa lưu. s = lưu, h = xác nhận hủy, Enter = quay lại: ")
                        if choice not in ("s", "h"):
                            break
                        c.close(p, discard=choice == "h")
                else:
                    return
            elif a == 1:
                for f in c.rpc("LIST"):
                    print(f["path"], f["size"], "bytes | v", f["version"])
            elif a == 2:
                c.lookup(path)
            elif a == 3:
                c.open(path)
            elif a == 4:
                show(path, c.read(path), c.current(path).meta)
            elif a == 5:
                c.write(path, input("Nội dung UTF-8 mới: ").encode())
            elif a == 6:
                if c.current(path).dirty and input("Enter để lưu, h để yêu cầu hủy: ") == "h":
                    if input("Xác nhận bỏ bản sửa? (y/N) ") == "y":
                        c.close(path, True)
                else:
                    c.close(path)
            elif a == 7:
                print(c.rpc("CREATE", path=path))
            elif a == 8:
                print(c.metadata(path))
            elif a == 9:
                for p, e in c.entries.items():
                    print(p, e.meta, f"open={e.opened} dirty={e.dirty} TTL={e.ttl} age={time.monotonic()-e.checked:.3f}")
            elif a == 10:
                c.clear()
            elif a == 11:
                c.ttl_set(input("TTL giây (0, 1, 3, 5, 10 hoặc tùy chọn): "))
            elif a == 12:
                for chunk in c.metadata(path, "GET_CHUNK_INFO"):
                    print(chunk)
            elif a in (13, 14):
                c.transfer(path, a == 13)
            elif a == 15:
                for i, method in enumerate(c.history, 1):
                    print(f"R{i:03d} | {method}")
            else:
                raise Error("INVALID_CHOICE")
        except (ValueError, Error, OSError) as exc:
            print("[ERROR]", exc)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", type=int, choices=(1, 2, 3), required=True)
    parser.add_argument("--port", type=int, default=PORT)
    args = parser.parse_args()
    if os.name == "nt" and sys.stdin.isatty():
        ctypes.windll.kernel32.SetConsoleTitleW(f"Lab12 - CLIENT_{args.id}")
    try:
        client = Client(args.id, args.port)
    except (Error, OSError) as exc:
        print("[ERROR] Không kết nối được Server", exc)
        raise SystemExit(1)
    try:
        menu(client)
    except (EOFError, KeyboardInterrupt):
        pass
    finally:
        client.disconnect()
        for path, entry in client.entries.items():
            if entry.dirty:
                draft = local_folder("drafts") / (uuid4().hex + ".bin")
                with draft.open("xb") as out:
                    out.write(entry.data)
                print(f"[RESULT] Bản sửa {path} lưu tại drafts/{draft.name}")
