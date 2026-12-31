import argparse
import ctypes
import json
import os
import socket
import socketserver
import sys
import tempfile
import threading
from pathlib import Path
from uuid import uuid4

from config import HOST, PORT, ROOT
from protocol import Error, decode, encode, frame, receive
from vfs import VFS, attrs

PRINT_LOCK = threading.Lock()
METHODS = {"HELLO", "LIST", "LOOKUP", "CREATE", "OPEN", "GETATTR", "READ", "WRITE",
           "CLOSE", "GET_FILE_INFO", "GET_CHUNK_INFO", "NODE", "BEGIN", "JOIN", "STATUS"}


def log(line):
    with PRINT_LOCK:
        print(line, flush=True)


class Server(socketserver.ThreadingTCPServer):
    daemon_threads = True

    def server_bind(self):
        if os.name == "nt":
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        super().server_bind()

    def __init__(self, port, root):
        self.lock = threading.RLock()
        self.clients = {}
        self.demos = {}
        super().__init__((HOST, port), Handler)
        try:
            self.fs = VFS(root, log)
        except Exception:
            self.server_close()
            raise


class Handler(socketserver.BaseRequestHandler):
    def setup(self):
        self.request.settimeout(120)
        self.fs = self.server.fs
        self.opened = set()
        self.pending = {}
        self.temp = None
        self.client = None

    def finish(self):
        with self.server.lock:
            self.server.clients.pop(self, None)
            self.fs.opened.difference_update((id(self), h) for h in self.opened)
            if self.temp:
                self.server.demos.pop(self.key, None)
                self.temp.cleanup()

    def handle(self):
        while True:
            rid, method = None, "?"
            try:
                try:
                    req = receive(self.request)
                    rid = req.get("request_id")
                    method = req.get("method")
                    client = req.get("client_id")
                    params = req.get("params", {})
                    if (not isinstance(rid, str) or not rid.isalnum() or len(rid) > 64
                            or client not in ("CLIENT_1", "CLIENT_2", "CLIENT_3", "DEMO", "START")
                            or (self.client and self.client != client) or not isinstance(params, dict)):
                        rid = rid if isinstance(rid, str) and len(rid) <= 64 else None
                        raise Error("INVALID_REQUEST")
                    if not isinstance(method, str) or method not in METHODS:
                        raise Error("UNKNOWN_METHOD")
                    # Khóa bao trọn kiểm tra Version, ghi bản sao và thay bảng VFS.
                    with self.server.lock:
                        self.client = client
                        self.server.clients[self] = (client, self.client_address[1])
                        log(f"[SERVER] [RPC REQUEST] [{client}] {rid} [{method}]")
                        result = self.dispatch(method, params)
                    reply = dict(request_id=rid, success=True, result=result, error=None)
                    packet = frame(reply)
                except (Error, ValueError, TypeError, OSError, KeyError) as exc:
                    if isinstance(exc, (ConnectionError, TimeoutError)):
                        return
                    reason = str(exc) if isinstance(exc, Error) else (
                        "STORAGE_ERROR" if isinstance(exc, OSError) else "INVALID_PARAMS")
                    packet = frame(dict(request_id=rid, success=False, result=None, error=reason))
                    log(f"[ERROR] {reason}")
                    if reason in ("INVALID_LENGTH", "INVALID_JSON"):
                        self.request.sendall(packet)
                        return
                self.request.sendall(packet)
                log(f"[SERVER] [RPC RESPONSE] [{self.client}] {rid!r} | {len(packet)} bytes")
            except (EOFError, OSError):
                return

    def dispatch(self, m, p):
        fs = self.fs
        if m == "HELLO":
            return {"service": "INT1405-Lab12", "pid": os.getpid()}
        # Kịch bản dùng vùng tạm riêng, lệnh NODE từ RPC chỉ tác động vùng này.
        if m == "BEGIN" and not self.temp and not self.opened and fs is self.server.fs:
            self.temp = tempfile.TemporaryDirectory(dir=ROOT, prefix=".tmp-demo-")
            self.key = uuid4().hex
            self.fs = VFS(Path(self.temp.name), log)
            self.server.demos[self.key] = self.fs
            return self.key
        if m == "JOIN" and not self.temp and not self.opened and fs is self.server.fs:
            self.fs = self.server.demos[p["key"]]
            return True
        if fs is not self.server.fs and fs not in self.server.demos.values():
            raise Error("DEMO_ENDED")
        if m == "NODE":
            if fs is self.server.fs:
                raise Error("DEMO_ONLY")
            return fs.switch(p["node"], p["online"])
        if m == "STATUS":
            return fs.store.online()
        if m == "LIST":
            return [attrs(f) for f in fs.files.values()]
        if m == "LOOKUP":
            h = fs.lookup(p["path"])
            log(f"[VFS] [LOOKUP] {p['path']} -> {h}")
            return {"file_handle": h}
        if m == "CREATE":
            return fs.save(p["path"], b"")
        h = p.get("file_handle")
        f = fs.get(h)
        if m == "GET_FILE_INFO":
            return f
        if m == "GET_CHUNK_INFO":
            return fs.allocation(f)
        if m == "OPEN":
            self.opened.add(h)
            fs.opened.add((id(self), h))
        if m in ("GETATTR", "OPEN"):
            return attrs(f)
        if h not in self.opened:
            raise Error("NOT_OPEN")
        if m == "READ":
            return dict(meta=attrs(f), data=encode(fs.store.read(f)))
        if m == "WRITE":
            if type(p["version"]) is not int or p["version"] != f["version"]:
                raise Error("WRITE_CONFLICT")
            self.pending[h] = (p["version"], decode(p["data"]))
            return "STAGED"
        if m == "CLOSE":
            result = attrs(f)
            if h in self.pending and not p.get("discard"):
                version, data = self.pending[h]
                if version != f["version"]:
                    raise Error("WRITE_CONFLICT")
                result = fs.save(f["path"], data, f)
                log(f"[CLOSE] COMMIT {h} v{result['version']} mtime={result['mtime']}")
            self.pending.pop(h, None)
            self.opened.remove(h)
            fs.opened.discard((id(self), h))
            return result
        raise Error("INVALID_METHOD")


def menu(server):
    fs = server.fs
    while True:
        log(f"""
============================================================
           DISTRIBUTED FILE SYSTEM SIMULATOR
                     METADATA SERVER
============================================================
Address: {HOST}:{server.server_address[1]} | PID {os.getpid()}
Replication Factor: 2 | Chunk Size: {fs.size} bytes
 1. VFS Lookup Table             7. Kiểm tra Replication Factor
 2. File Metadata                8. Cấu hình Chunk Size
 3. Trạng thái DataNode          9. Recovery Log
 4. Chunk Allocation            10. Client kết nối
 5. DataNode Failure            11. Kịch bản tự động
 6. Khôi phục DataNode          12. Khởi tạo lại dữ liệu mẫu
 0. Dừng Server""")
        action = input("Chọn chức năng: ")
        try:
            if action == "0":
                return
            if action == "11":
                from scenarios import run
                run(int(input("Kịch bản 1-10, 0 chạy tất cả: ")), server.server_address[1])
                continue
            if action == "2":
                path = input("Virtual Path: ")
            if action in ("5", "6", "8"):
                n = int(input("Chunk Size (bytes): " if action == "8" else "DataNode (1-3): "))
            if action == "12" and input("Thay toàn bộ dữ liệu mô phỏng bằng mẫu? (y/N) ") != "y":
                continue
            with server.lock:
                if action == "1":
                    log("[VFS] Virtual Path             File Handle                       Size    Version")
                    for h, f in fs.files.items():
                        log(f"{f['path']:30} {h} {f['size']:7}  v{f['version']}")
                elif action == "2":
                    log(json.dumps(fs.get(fs.lookup(path)), indent=2, ensure_ascii=False))
                elif action == "3":
                    for i, node in fs.store.nodes.items():
                        log(f"[DATANODE_{i}] " + ("ONLINE" if node.online else "OFFLINE"))
                elif action in ("4", "7"):
                    for f in fs.files.values():
                        for c in fs.allocation(f):
                            log(f"{f['path']} {c['id']} {c['size']} bytes | DN {c['active']} | {len(c['active'])}/2")
                elif action in ("5", "6"):
                    fs.switch(n, action == "6")
                elif action == "8":
                    fs.configure(n)
                elif action == "9":
                    log("\n".join(fs.store.history) or "Chưa có sự cố.")
                elif action == "10":
                    for client, port in server.clients.values():
                        log(f"[{client}] {HOST}:{port} CONNECTED")
                elif action == "12":
                    fs.reset()
                    log("[RESULT] Đã khởi tạo lại dữ liệu.")
                else:
                    log("[ERROR] Lựa chọn không hợp lệ")
        except (ValueError, Error, OSError, RuntimeError, EOFError) as exc:
            log(f"[ERROR] {exc}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=PORT)
    parser.add_argument("--temporary", action="store_true")
    args = parser.parse_args()
    if os.name == "nt" and sys.stdin.isatty():
        ctypes.windll.kernel32.SetConsoleTitleW("Lab12 - Metadata Server")
    with tempfile.TemporaryDirectory(dir=ROOT, prefix=".tmp-server-") as temp:
        root = Path(temp) if args.temporary else ROOT / "storage"
        with Server(args.port, root) as server:
            threading.Thread(target=server.serve_forever, daemon=True).start()
            log(f"[SERVER] READY {server.server_address[1]} PID {os.getpid()}")
            try:
                menu(server)
            except (EOFError, KeyboardInterrupt):
                pass
            finally:
                server.shutdown()
                with server.lock:
                    for conn in list(server.clients):
                        try:
                            conn.request.shutdown(socket.SHUT_RDWR)
                        except OSError:
                            pass


if __name__ == "__main__":
    try:
        main()
    except (OSError, Error, ValueError, KeyError) as exc:
        log(f"[ERROR] Không thể khởi động Server. Kiểm tra cổng và storage. {exc}")
        raise SystemExit(1)
