from collections import deque
from uuid import uuid4

from config import MAX_CHUNKS, MAX_FILE
from datanode import DataNode, digest
from protocol import Error


class Chunks:
    def __init__(self, root, log):
        self.nodes = {i: DataNode(root, i) for i in (1, 2, 3)}
        self.log = log
        self.history = deque(maxlen=500)

    def online(self):
        return [i for i, node in self.nodes.items() if node.online]

    def slice(self, handle, data, size):
        ids = self.online()
        if len(ids) < 2:
            raise Error("UNDER_REPLICATED")
        if len(data) > min(MAX_FILE, MAX_CHUNKS * size):
            raise Error("FILE_TOO_LARGE")
        chunks = []
        # Ghi thế hệ mới với ID mới, không sửa các Chunk đang được tham chiếu.
        for index, offset in enumerate(range(0, len(data), size)):
            block = data[offset:offset + size]
            pair = [ids[(index + k) % len(ids)] for k in (0, 1)]
            chunk = dict(id=uuid4().hex, file_handle=handle, index=index,
                         size=len(block), nodes=pair, sha256=digest(block))
            for i in pair:
                self.nodes[i].put(chunk, block)
            chunks.append(chunk)
            self.log(f"[CHUNK] #{index+1} {chunk['id']} | {len(block)} bytes | [REPLICATION] {pair}")
        return chunks

    def read(self, file):
        output = bytearray()
        for index, c in enumerate(file["chunks"]):
            if c["index"] != index or c["file_handle"] != file["file_handle"]:
                raise Error("INVALID_METADATA")
            for i in c["nodes"]:
                if self.nodes[i].online:
                    block = self.nodes[i].read(c)
                    if block is not None:
                        output.extend(block)
                        self.log(f"[DATANODE_{i}] [READ] {c['id']} | {len(block)} bytes")
                        break
            else:
                raise Error("CHUNK_UNAVAILABLE")
        if len(output) != file["size"] or digest(output) != file["sha256"]:
            raise Error("INTEGRITY_ERROR")
        return bytes(output)

    def valid(self, c):
        return [i for i in self.online() if self.nodes[i].read(c) is not None]

    def repair(self, c):
        # Chỉ xét đúng ID của phiên bản hiện tại trên các nút ONLINE.
        valid = self.valid(c)
        before = valid.copy()
        if len(valid) < 2:
            self.note(f"[CHUNK] {c['id']} | Replicas: {len(valid)}/2")
        if len(valid) == 1:
            src = valid[0]
            for dst in self.online():
                if dst == src:
                    continue
                try:
                    block = self.nodes[src].read(c)
                    if block is None:
                        break
                    node = self.nodes[dst]
                    node.path(c).unlink(missing_ok=True)
                    node.put(c, block)
                    valid.append(dst)
                    self.note(f"[RECOVERY] DataNode_{src} -> DataNode_{dst} | {c['id']}")
                    break
                except (OSError, Error):
                    self.note(f"[ERROR] COPY_FAILED DN{dst}")
        if len(valid) < 2:
            self.note(f"[REPLICATION] UNDER_REPLICATED {c['id']} {len(valid)}/2")
        elif len(before) < 2:
            self.note("[RESULT] REPLICATION RESTORED 2/2")
        # Ưu tiên hai vị trí đang dùng nếu nút cũ quay lại.
        preferred = [i for i in c["nodes"] if i in valid]
        c["nodes"] = (preferred + [i for i in valid if i not in preferred])[:2]
        return dict(id=c["id"], before=before, after=c["nodes"])

    def note(self, line):
        self.history.append(line)
        self.log(line)

    def clean(self, files):
        keep = {i: set() for i in self.nodes}
        for f in files:
            for c in f["chunks"]:
                for i in c["nodes"]:
                    keep[i].add(c["id"])
        for i, node in self.nodes.items():
            try:
                node.clean(keep[i])
            except OSError:
                self.log(f"[ERROR] Chưa dọn được Chunk dư tại DN{i}")
