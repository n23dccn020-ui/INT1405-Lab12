import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from cache import ttl_value
from client import Client
from config import FILES, ROOT, SAMPLES
from protocol import Error, frame, receive
from scenarios import BIN, DOC, run
from server import Server

NEW = "Đinh Thiên Hiệu".encode()
RAW = (SAMPLES / "example.bin").read_bytes()


class DFS(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(dir=ROOT, prefix=".tmp-test-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.lines = []
        capture = patch("server.log", self.lines.append)
        capture.start()
        self.addCleanup(capture.stop)
        self.start()
        self.addCleanup(self.stop)

    def start(self):
        self.s = Server(0, self.root)
        self.fs = self.s.fs
        self.port = self.s.server_address[1]
        self.thread = threading.Thread(target=self.s.serve_forever, args=(0.01,))
        self.thread.start()
        self.clients = [Client(i, self.port, self.lines.append) for i in (1, 2, 3)]
        self.a, self.b, self.c = self.clients

    def stop(self):
        for c in self.clients:
            c.disconnect()
        self.s.shutdown()
        self.thread.join()
        self.s.server_close()

    def file(self, path=DOC):
        return self.fs.files[self.fs.paths[path]]

    def single(self):
        self.fs.switch(2, False)
        self.fs.switch(3, False)

    def edit(self, data=NEW):
        self.b.open(DOC)
        self.b.write(DOC, data)
        return self.b.close(DOC)

    def packet(self, rid="R"):
        return frame(dict(request_id=rid, client_id="CLIENT_1", method="LIST", params={}))

    def location(self, chunk, node):
        return self.root / f"datanode_{node}" / (chunk["id"] + ".blk")

    def blocks(self):
        return [self.location(c, c["nodes"][0]) for c in self.file(BIN)["chunks"]]

    def verify(self):
        for c in self.file(BIN)["chunks"]:
            actual = {i for i in self.fs.store.online() if self.location(c, i).is_file()}
            self.assertEqual(len(actual), 2)
            self.assertEqual(actual, set(c["nodes"]))

    def test_TC01_vfs(self):
        self.assertEqual(set(self.fs.paths), set(FILES))
        self.assertEqual(len(list(self.root.glob("datanode_*"))), 3)

    def test_TC02_lookup(self):
        self.assertEqual(self.a.lookup(DOC), self.file()["file_handle"])

    def test_TC03_missing(self):
        with self.assertRaisesRegex(Error, "FILE_NOT_FOUND"):
            self.a.lookup("/no")

    def test_TC04_shared(self):
        self.assertEqual(self.a.lookup(DOC), self.b.lookup(DOC))

    def test_TC05_distinct(self):
        self.assertNotEqual(self.a.lookup(DOC), self.a.lookup(BIN))

    def test_TC06_handle(self):
        with self.assertRaisesRegex(Error, "INVALID_HANDLE"):
            self.a.rpc("OPEN", file_handle="x")

    def test_TC07_stable(self):
        h = self.a.lookup(DOC)
        self.edit()
        self.assertEqual(h, self.b.lookup(DOC))

    def test_TC08_paths(self):
        for p in ("", "/../etc", "/x/../y", "//x", "C:/x", "/a\\b", "/foo:bar"):
            with self.assertRaisesRegex(Error, "INVALID_PATH"):
                self.a.lookup(p)

    def test_TC09_restart(self):
        h = self.a.lookup(DOC)
        self.edit()
        self.stop()
        self.start()
        self.assertEqual(self.a.lookup(DOC), h)
        self.assertEqual(self.a.open(DOC), NEW)

    def test_TC10_connect(self):
        self.assertEqual(self.a.rpc("HELLO")["service"], "INT1405-Lab12")

    def test_TC11_three(self):
        self.assertEqual(len({c.sock.getsockname() for c in self.clients}), 3)
        self.assertEqual(len(self.s.clients), 3)

    def test_TC12_request(self):
        self.a.sock.sendall(self.packet("Test12"))
        self.assertEqual(receive(self.a.sock)["request_id"], "Test12")

    def test_TC13_unicode(self):
        self.edit()
        self.assertEqual(self.b.open(DOC).decode(), "Đinh Thiên Hiệu")

    def test_TC14_split(self):
        for part in (self.packet()[:2], self.packet()[2:9], self.packet()[9:]):
            self.a.sock.sendall(part)
            time.sleep(0.02)
        self.assertTrue(receive(self.a.sock)["success"])

    def test_TC15_disconnect(self):
        self.a.sock.sendall(self.packet()[:-5])
        self.a.disconnect()
        self.assertTrue(self.b.rpc("LIST"))

    def test_TC16_invalid(self):
        with self.assertRaisesRegex(Error, "UNKNOWN_METHOD"):
            self.a.rpc("INVALID")
        self.a.sock.sendall(b"\0\0\0\1{")
        self.assertEqual(receive(self.a.sock)["error"], "INVALID_JSON")

    def test_TC17_frames(self):
        self.a.sock.sendall(self.packet("A") + self.packet("B"))
        self.assertEqual([receive(self.a.sock)["request_id"] for _ in range(2)], ["A", "B"])

    def test_TC18_miss(self):
        self.a.open(DOC)
        self.assertIn("[CACHE] CACHE MISS", self.lines)
        self.assertEqual(self.a.history.count("READ"), 1)

    def test_TC19_hit(self):
        old = self.a.open(DOC)
        stamp = self.a.current(DOC).checked
        self.assertEqual(old, self.a.read(DOC))
        self.assertEqual(stamp, self.a.current(DOC).checked)
        self.assertIn("[CACHE] CACHE HIT | 0 RPC", self.lines)

    def test_TC20_no_rpc(self):
        self.a.open(DOC)
        previous = self.a.history.copy()
        self.a.read(DOC)
        self.assertEqual(previous, self.a.history)

    def test_TC21_ttl(self):
        self.a.ttl_set(1)
        self.a.open(DOC)
        time.sleep(1.05)
        self.a.read(DOC)
        self.assertEqual(self.a.history[-2:], ["READ", "GETATTR"])
        self.assertIn("[CACHE] CACHE VALIDATED", self.lines)

    def test_TC22_changed(self):
        self.a.open(DOC)
        old = self.a.current(DOC).meta["mtime"]
        self.edit()
        self.a.ttl_set(0)
        self.a.read(DOC)
        self.assertGreater(self.a.current(DOC).meta["mtime"], old)
        self.assertEqual(self.a.history[-2:], ["GETATTR", "READ"])

    def test_TC23_invalidate(self):
        self.a.open(DOC)
        self.edit()
        self.a.ttl_set(0)
        self.assertEqual(self.a.read(DOC), NEW)
        self.assertIn("[CACHE] CACHE INVALIDATED", self.lines)

    def test_TC24_reopen(self):
        self.a.open(DOC)
        self.a.close(DOC)
        self.edit()
        self.assertFalse(self.a.entries[DOC].expired())
        self.assertEqual(self.a.open(DOC), NEW)

    def test_TC25_private(self):
        old = self.a.open(DOC)
        self.a.write(DOC, NEW)
        self.assertEqual(self.a.read(DOC), NEW)
        self.assertEqual(self.b.open(DOC), old)
        self.assertNotEqual(old, NEW)

    def test_TC26_commit(self):
        old = self.a.metadata(DOC)
        new = self.edit()
        self.assertEqual(new["version"], old["version"] + 1)
        self.assertGreater(new["mtime"], old["mtime"])

    def test_TC27_clean(self):
        self.a.open(DOC)
        self.assertEqual(self.a.metadata(DOC), self.a.close(DOC))

    def test_TC28_independent(self):
        for c in self.clients:
            c.open(DOC)
        self.a.write(DOC, NEW)
        self.assertEqual([c.current(DOC).dirty for c in self.clients], [True, False, False])

    def test_TC29_zero(self):
        self.a.open(DOC)
        self.a.ttl_set(0)
        self.a.read(DOC)
        self.a.read(DOC)
        self.assertEqual(self.a.history[-2:], ["GETATTR", "GETATTR"])

    def test_TC30_bad_ttl(self):
        for v in ("-1", "nan", "inf", "abc"):
            with self.assertRaises((ValueError, Error)):
                ttl_value(v)

    def test_TC31_dirty(self):
        self.single()
        with self.assertRaisesRegex(Error, "UNDER_REPLICATED"):
            self.edit()
        self.b.clear()
        self.assertTrue(self.b.current(DOC).dirty)
        self.assertEqual(self.b.read(DOC), NEW)
        self.fs.switch(2, True)
        self.b.close(DOC)
        self.assertEqual(self.a.open(DOC), NEW)

    def test_TC32_conflict(self):
        self.a.open(DOC)
        self.a.write(DOC, b"draft")
        self.edit()
        with self.assertRaisesRegex(Error, "WRITE_CONFLICT"):
            self.a.close(DOC)
        self.assertEqual(self.a.read(DOC), b"draft")
        self.assertEqual(self.c.open(DOC), NEW)

    def test_TC33_slicing(self):
        self.assertEqual([p.stat().st_size for p in self.blocks()], [1024, 1024, 452])

    def test_TC34_empty(self):
        self.assertEqual(self.a.open("/docs/empty.txt"), b"")
        self.assertEqual(self.a.current("/docs/empty.txt").meta["count"], 0)

    def test_TC35_size_9(self):
        self.edit(bytes(9))
        self.assertEqual(len(self.file()["chunks"]), 1)
        self.assertEqual(self.a.open(DOC), bytes(9))

    def test_TC36_size_1024(self):
        self.edit(bytes(1024))
        self.assertEqual(len(self.file()["chunks"]), 1)
        self.assertEqual(self.a.open(DOC), bytes(1024))

    def test_TC37_size_2048(self):
        self.edit(bytes(2048))
        self.assertEqual(len(self.file()["chunks"]), 2)
        self.assertEqual(self.a.open(DOC), bytes(2048))

    def test_TC38_order(self):
        data = b"A"*1024 + b"B"*1024 + b"C"*452
        self.edit(data)
        self.assertEqual(self.a.open(DOC), data)

    def test_TC39_binary(self):
        self.assertEqual(self.a.open(BIN), RAW)

    def test_TC40_utf8(self):
        self.fs.configure(2)
        self.edit("ệ".encode())
        self.assertEqual(self.a.open(DOC).decode(), "ệ")
        self.assertEqual(len(self.file()["chunks"]), 2)

    def test_TC41_locations(self):
        self.verify()

    def test_TC42_copies(self):
        for i, c in enumerate(self.file(BIN)["chunks"]):
            for node in c["nodes"]:
                self.assertEqual(self.location(c, node).read_bytes(), RAW[i*1024:i*1024+1024])

    def test_TC43_resize(self):
        self.fs.configure(256)
        self.edit(bytes(300))
        self.assertEqual(self.file()["chunk_size"], 256)
        self.assertEqual(self.file(BIN)["chunk_size"], 1024)
        self.assertEqual(self.a.open(BIN), RAW)

    def test_TC44_offline(self):
        self.fs.switch(2, False)
        with patch.object(self.fs.store.nodes[2], "path", side_effect=AssertionError):
            self.edit()
            self.assertEqual(self.a.open(DOC), NEW)
        self.assertNotIn(2, self.file()["chunks"][0]["nodes"])

    def test_TC45_fallback(self):
        self.single()
        self.assertEqual(self.a.open(BIN), RAW)

    def test_TC46_auto(self):
        chunk = self.file(BIN)["chunks"][0]
        self.assertFalse(self.location(chunk, 3).exists())
        self.fs.switch(2, False)
        self.assertEqual(self.location(chunk, 3).read_bytes(), RAW[:1024])

    def test_TC47_factor(self):
        self.fs.switch(2, False)
        self.verify()
        self.assertTrue(all(set(c["nodes"]) == {1, 3} for c in self.file(BIN)["chunks"]))

    def test_TC48_degraded(self):
        self.single()
        self.assertTrue(any("UNDER_REPLICATED" in s for s in self.fs.store.history))
        self.assertTrue(all(c["nodes"] == [1] for c in self.file(BIN)["chunks"]))

    def test_TC49_reject(self):
        self.single()
        with self.assertRaisesRegex(Error, "UNDER_REPLICATED"):
            self.edit()

    def test_TC50_rollback(self):
        old = self.fs.meta.read_bytes()
        paths = set(self.root.glob("*/*.blk"))
        with patch.object(self.fs.store.nodes[2], "put", side_effect=OSError):
            with self.assertRaisesRegex(Error, "STORAGE_ERROR"):
                self.edit()
        self.assertEqual(old, self.fs.meta.read_bytes())
        self.assertEqual(paths, set(self.root.glob("*/*.blk")))
        self.assertEqual(self.a.open(DOC), (SAMPLES/"file.txt").read_bytes())

    def test_TC51_rejoin(self):
        old = self.location(self.file()["chunks"][0], 2)
        self.fs.switch(2, False)
        self.edit()
        self.fs.switch(2, True)
        self.assertFalse(old.exists())
        self.assertEqual(self.a.open(DOC), NEW)

    def test_TC52_lost(self):
        c = self.file(BIN)["chunks"][0]
        for node in c["nodes"]:
            self.location(c, node).write_bytes(b"bad")
        with self.assertRaisesRegex(Error, "CHUNK_UNAVAILABLE"):
            self.a.open(BIN)

    def test_TC53_integrity(self):
        self.assertEqual(self.a.open(BIN), RAW)
        self.fs.switch(1, False)
        self.assertEqual(self.b.open(BIN), RAW)
        self.fs.switch(1, True)
        self.verify()

    def test_TC54_scenarios(self):
        self.assertEqual(run(0, self.port, self.lines.append), dict.fromkeys(range(1, 11), True))
        self.assertEqual(self.a.open(DOC), (SAMPLES/"file.txt").read_bytes())

    def test_TC55_process(self):
        p = subprocess.Popen([sys.executable, "-u", "server.py", "--temporary", "--port", "0"],
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE, encoding="utf-8",
                             env=os.environ | {"PYTHONUTF8": "1"})
        try:
            for line in p.stdout:
                if line.startswith("[SERVER] READY"):
                    port = int(line.split()[2])
                    break
            else:
                self.fail("Không nhận READY")
            drain = threading.Thread(target=p.stdout.read)
            drain.start()
            self.assertTrue(run(10, port, self.lines.append)[10])
        finally:
            p.stdin.write("0\n")
            p.stdin.close()
            p.wait(timeout=10)
            p.stdout.close()
        self.assertEqual(p.returncode, 0)
