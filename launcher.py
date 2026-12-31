import socket
import subprocess
import sys
import time

from config import HOST, PORT, ROOT
from protocol import Error, frame, receive


def launch(script, *args):
    return subprocess.Popen([sys.executable, "-X", "utf8", script, *args],
                            cwd=ROOT, creationflags=subprocess.CREATE_NEW_CONSOLE)


def start():
    with socket.socket() as probe:
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        try:
            probe.bind((HOST, PORT))
        except OSError:
            raise Error(f"Cổng {PORT} đang được sử dụng hoặc không khả dụng.") from None
    server = launch("server.py")
    # Xác nhận đúng tiến trình vừa tạo đã xử lý được RPC.
    for _ in range(100):
        if server.poll() is not None:
            break
        try:
            with socket.create_connection((HOST, PORT), 0.5) as sock:
                sock.sendall(frame(dict(request_id="R0", client_id="START", method="HELLO")))
                reply = receive(sock)
                if reply["result"]["pid"] == server.pid:
                    clients = [launch("client.py", "--id", str(i)) for i in (1, 2, 3)]
                    time.sleep(1)
                    if any(p.poll() is not None for p in clients):
                        raise Error("Có Client không khởi động được.")
                    return
        except (OSError, EOFError):
            time.sleep(0.1)
    raise Error("Server chưa sẵn sàng. Kiểm tra cổng 9000 và thư mục storage.")


if __name__ == "__main__":
    try:
        start()
    except (OSError, Error) as exc:
        print("[ERROR]", exc)
        sys.exit(1)
