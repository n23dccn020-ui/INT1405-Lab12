import multiprocessing as mp
import os
import time
from contextlib import ExitStack

from client import Client
from config import PORT, SAMPLES
from datanode import digest
from protocol import Error

DOC = "/docs/file.txt"
BIN = "/data/example.bin"
NAMES = ["File Handle Lookup", "Cache Hit", "TTL Expiration", "Cache Invalidation",
         "Close-to-Open Consistency", "Chunk Slicing", "Replication Factor 2",
         "DataNode Failure", "Replication Recovery", "End-to-End Demo"]


def worker(pipe, number, port, key):
    # Pipe chỉ điều phối thao tác. Mọi truy cập VFS đều qua TCP của Client.
    lines = []
    c = Client(number, port, lines.append, key)
    try:
        pipe.send(os.getpid())
        while True:
            command = pipe.recv()
            if command is None:
                return
            method, args, kwargs = command
            start = len(c.history)
            try:
                value = getattr(c, method)(*args, **kwargs)
                reason = None
            except (Error, OSError) as exc:
                value, reason = None, str(exc)
            pipe.send((value, reason, lines, c.history[start:]))
            lines.clear()
    finally:
        c.disconnect()
        pipe.close()


class Remote:
    def __init__(self, number, port, key, log):
        ctx = mp.get_context("spawn")
        self.pipe, child = ctx.Pipe()
        self.proc = ctx.Process(target=worker, args=(child, number, port, key))
        self.proc.start()
        child.close()
        self.log = log
        self.pid = self.receive()
        log(f"[CLIENT_{number}] PID {self.pid} | TCP CONNECTED")

    def receive(self):
        if not self.pipe.poll(25):
            raise Error("WORKER_TIMEOUT")
        return self.pipe.recv()

    def __call__(self, method, *args, **kwargs):
        self.pipe.send((method, args, kwargs))
        value, reason, lines, self.calls = self.receive()
        for line in lines:
            self.log(line)
        if reason:
            raise Error(reason)
        return value

    def stop(self):
        try:
            self.pipe.send(None)
        except OSError:
            pass
        self.proc.join(3)
        if self.proc.is_alive():
            self.proc.terminate()
            self.proc.join()
        self.pipe.close()


def demo(n, port, log):
    checks = {}

    def check(label, ok):
        checks[label] = bool(ok) and checks.get(label, True)
        log(f"[RESULT] {label:<27} {'PASS' if checks[label] else 'FAIL'}")

    def allocation(path):
        chunks = a("metadata", path, "GET_CHUNK_INFO")
        log("Chunk ID                         | Size | Replica 1 | Replica 2 | Status")
        for row in chunks:
            ids = row["active"]
            pair = [f"DN{i}" for i in ids] + ["-", "-"]
            log(f"{row['id']} | {row['size']:4} | {pair[0]:9} | {pair[1]:9} | {len(ids)}/2")
        check("Replication Factor", chunks and all(len(set(x["active"])) == 2
              and sorted(x["nodes"]) == x["active"] for x in chunks))
        return chunks

    with ExitStack() as stack:
        control = Client(1, port, lambda _: None)
        stack.callback(control.disconnect)
        key = control.rpc("BEGIN")
        peers = []
        for i in (1, 2, 3):
            peer = Remote(i, port, key, log)
            stack.callback(peer.stop)
            peers.append(peer)
        a, b, c = peers
        check("RPC Communication", len({p.pid for p in peers}) == 3 and
              all(p("rpc", "STATUS") == [1, 2, 3] for p in peers))
        h = a("lookup", DOC)
        if n == 1:
            same = b("lookup", DOC)
            other = c("lookup", "/docs/student.txt")
            table = {f["path"]: f["file_handle"] for f in a("rpc", "LIST")}
            check("File Handle Lookup", table[DOC] == h == same != other == table["/docs/student.txt"])
            try:
                a("lookup", "/docs/missing.txt")
            except Error as exc:
                check("FILE_NOT_FOUND", str(exc) == "FILE_NOT_FOUND")
            else:
                check("FILE_NOT_FOUND", False)
        if n in (2, 3, 4, 5, 10):
            a("ttl_set", 5 if n in (2, 5) else 1)
            old = a("open", DOC)
            first = a.calls
            before = a("metadata", DOC)
            check("File Handle Lookup", before["file_handle"] == h)
            data = a("read", DOC)
            count = len(a.calls)
            again = a("read", DOC)
            log(f"[CACHE] OPEN {first} | READ lần 1: {count} RPC | lần 2: {len(a.calls)} RPC")
            check("Cache Hit", first == ["OPEN", "READ"] and data == old == again
                  and count == 0 and not a.calls)
            if n == 3:
                time.sleep(1.1)
                ok = a("read", DOC) == old and a.calls == ["GETATTR"]
                check("TTL Validation", ok and a("metadata", DOC) == before)
            if n in (4, 5, 10):
                if n == 5:
                    a("close", DOC)
                start = time.monotonic()
                new = "Phiên bản mới do Client 2 lưu.".encode()
                if n == 10:
                    new = new.ljust(2500, b".")
                b("open", DOC)
                b("write", DOC, new)
                if n == 5:
                    check("Before CLOSE", c("open", DOC) == old != new)
                after = b("close", DOC)
                log(f"[CLOSE] v{before['version']} -> v{after['version']} | mtime {before['mtime']} -> {after['mtime']}")
                check("Close-to-Open", after["version"] == before["version"] + 1
                      and after["mtime"] > before["mtime"] and after["file_handle"] == h)
                if n == 5:
                    check("Reopen within TTL", a("open", DOC) == new and a.calls == ["OPEN", "READ"]
                          and time.monotonic() - start < 5)
                else:
                    time.sleep(1.1)
                    actual = a("read", DOC)
                    check("TTL Validation", a.calls[:1] == ["GETATTR"])
                    check("Cache Invalidation", actual == new != old and a.calls == ["GETATTR", "READ"])
                    if n == 10:
                        check("Close-to-Open", c("open", DOC) == new)
                        c("close", DOC)
                        c("clear")
        if n >= 6:
            path = DOC if n == 10 else BIN
            expected = new if n == 10 else (SAMPLES / "example.bin").read_bytes()
            initial = a("read", path) if n == 10 else a("open", path)
            rows = allocation(path)
            check("Chunk Slicing", [x["size"] for x in rows] == [1024, 1024, 452])
            if n >= 8:
                log(f"[HDFS_MASTER] ONLINE {a('rpc', 'STATUS')} | tắt DN2")
                changes = a("rpc", "NODE", node=2, online=False)
                affected = {x["id"] for x in rows if 2 in x["nodes"]}
                events = [x for x in changes if x["id"] in affected]
                for x in events:
                    log(f"[RECOVERY] {x['id']} | {x['before']} {len(x['before'])}/2 -> {x['after']} {len(x['after'])}/2")
                active = a("rpc", "STATUS")
                log(f"[HDFS_MASTER] ONLINE {active}")
                check("Failure Recovery", active == [1, 3] and affected and len(events) == len(affected)
                      and all(len(x["before"]) == 1 and set(x["after"]) == {1, 3} for x in events))
                allocation(path)
            output = c("open", path)
            log(f"[READ] {path} | {len(output)} bytes | SHA256 {digest(output)}")
            check("Data Integrity", "READ" in c.calls and output == initial == expected)
            if n == 9:
                a("rpc", "NODE", node=2, online=True)
                allocation(path)
                check("Node rejoined", a("rpc", "STATUS") == [1, 2, 3] and b("open", path) == expected)
        log(f"--- {n:02d} {NAMES[n-1]} ---")
        for label, passed in checks.items():
            log(f"{label:28} | {'PASS' if passed else 'FAIL'}")
        return all(checks.values())


def run(number=0, port=PORT, log=print):
    if number not in range(11):
        raise Error("INVALID_SCENARIO")
    results = {}
    for n in ([number] if number else range(1, 11)):
        log(f"\n=== {n:02d} {NAMES[n-1]} ===")
        try:
            results[n] = demo(n, port, log)
        except (OSError, EOFError, Error, RuntimeError) as exc:
            log(f"[ERROR] {exc}")
            results[n] = False
    for n, ok in results.items():
        log(f"[RESULT] {n:02d} {NAMES[n-1]:30} {'PASS' if ok else 'FAIL'}")
    return results


if __name__ == "__main__":
    import sys
    raise SystemExit(0 if all(run(int(sys.argv[1]) if len(sys.argv) > 1 else 0).values()) else 1)
