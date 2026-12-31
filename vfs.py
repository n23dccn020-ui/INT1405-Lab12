import json
import os
import time
import uuid
from pathlib import Path

from chunk_manager import Chunks
from config import CHUNK_SIZE, FILES, SAMPLES, MAX_FILE
from datanode import digest
from protocol import Error


def check_path(path):
    if (not isinstance(path, str) or not path.startswith("/") or len(path) > 240
            or not path.isprintable() or any(ch in path for ch in '\\:*?"<>|')
            or any(p in ("", ".", "..") or p.endswith((" ", ".")) or reserved(p)
                   for p in path[1:].split("/"))):
        raise Error("INVALID_PATH")
    return path


def reserved(name):
    if hasattr(os.path, "isreserved"):
        return os.path.isreserved(name)
    return Path(name).is_reserved()


def attrs(file):
    return {k: v for k, v in file.items() if k != "chunks"} | {"count": len(file["chunks"])}


class VFS:
    def __init__(self, root, log=print):
        root.mkdir(exist_ok=True)
        if root.resolve() != root.absolute():
            raise Error("INVALID_STORAGE")
        self.meta = root / "metadata.json"
        if self.meta.is_symlink():
            raise Error("INVALID_STORAGE")
        self.store = Chunks(root, log)
        self.size = CHUNK_SIZE
        self.files = {}
        self.paths = {}
        self.opened = set()
        if self.meta.exists():
            saved = json.loads(self.meta.read_text(encoding="utf-8"))
            self.size = saved["chunk_size"]
            self.files = saved["files"]
            for h, file in self.files.items():
                self.paths[check_path(file["path"])] = h
                if h != file["file_handle"] or any(
                        c["file_handle"] != h or c["index"] != i
                        for i, c in enumerate(file["chunks"])):
                    raise Error("INVALID_METADATA")
            if len(self.paths) != len(self.files):
                raise Error("INVALID_METADATA")
            self.recover()
            for file in self.files.values():
                try:
                    self.store.read(file)
                except Error as exc:
                    log(f"[ERROR] {file['path']} {exc}")
        else:
            self.reset()

    def publish(self, files):
        # Điểm commit duy nhất. Chỉ đổi bảng RAM sau khi thay Metadata thành công.
        tmp = self.meta.with_name(uuid.uuid4().hex + ".tmp")
        try:
            with tmp.open("x", encoding="utf-8") as out:
                json.dump(dict(files=files, chunk_size=self.size), out, ensure_ascii=False)
                out.flush()
                os.fsync(out.fileno())
            os.replace(tmp, self.meta)
        finally:
            tmp.unlink(missing_ok=True)
        self.files = files
        self.paths = {f["path"]: h for h, f in files.items()}

    def configure(self, size):
        if type(size) is not int or not 1 <= size <= MAX_FILE:
            raise Error("INVALID_CHUNK_SIZE")
        old = self.size
        self.size = size
        try:
            self.publish(self.files)
        except OSError:
            self.size = old
            raise

    def build(self, path, data, old=None):
        h = old["file_handle"] if old else uuid.uuid4().hex
        chunks = self.store.slice(h, data, self.size)
        return dict(path=path, file_handle=h, size=len(data), chunk_size=self.size,
                    mtime=max(time.time_ns(), old["mtime"] + 1 if old else 0),
                    version=old["version"] + 1 if old else 1,
                    sha256=digest(data), chunks=chunks)

    def reset(self):
        if self.opened:
            raise Error("FILES_OPEN")
        try:
            files = [self.build(p, (SAMPLES / Path(p).name).read_bytes()) for p in FILES]
            self.publish({f["file_handle"]: f for f in files})
        finally:
            self.store.clean(self.files.values())

    def save(self, path, data, old=None):
        if not old and check_path(path) in self.paths:
            raise Error("FILE_EXISTS")
        try:
            f = self.build(path, data, old)
            self.publish(self.files | {f["file_handle"]: f})
            return attrs(f)
        finally:
            self.store.clean(self.files.values())

    def lookup(self, path):
        if check_path(path) not in self.paths:
            raise Error("FILE_NOT_FOUND")
        return self.paths[path]

    def get(self, h):
        if not isinstance(h, str) or h not in self.files:
            raise Error("INVALID_HANDLE")
        return self.files[h]

    def recover(self):
        changes = []
        for f in self.files.values():
            for c in f["chunks"]:
                changes.append(self.store.repair(c))
        self.publish(self.files)
        self.store.clean(self.files.values())
        return changes

    def switch(self, node, online):
        if type(node) is not int or node not in self.store.nodes or type(online) is not bool:
            raise Error("INVALID_NODE")
        self.store.nodes[node].online = online
        self.store.note(f"[HDFS_MASTER] DataNode_{node} " + ("ONLINE" if online else "OFFLINE"))
        return self.recover()

    def allocation(self, f):
        return [c | {"active": self.store.valid(c)} for c in f["chunks"]]
