import hashlib
import re

from protocol import Error


def digest(data):
    return hashlib.sha256(data).hexdigest()


class DataNode:
    def __init__(self, root, number):
        self.number = number
        self.folder = root / f"datanode_{number}"
        self.folder.mkdir(exist_ok=True)
        if self.folder.resolve() != root.resolve() / self.folder.name:
            raise Error("INVALID_STORAGE")
        self.online = True

    def path(self, chunk):
        # Không dùng Virtual Path hay chuỗi do Client cung cấp làm tên vật lý.
        if not self.online:
            raise Error("OFFLINE")
        name = chunk["id"]
        if not re.fullmatch("[0-9a-f]{32}", name):
            raise Error("INVALID_CHUNK")
        path = self.folder / (name + ".blk")
        if path.is_symlink():
            raise Error("INVALID_STORAGE")
        return path

    def read(self, chunk):
        try:
            data = self.path(chunk).read_bytes()
        except OSError:
            return None
        if len(data) == chunk["size"] and digest(data) == chunk["sha256"]:
            return data
        return None

    def put(self, chunk, data):
        path = self.path(chunk)
        with path.open("xb") as out:
            out.write(data)
        if self.read(chunk) != data:
            raise Error("VERIFY_FAILED")

    def clean(self, keep):
        if self.online:
            for path in self.folder.glob("*.blk"):
                if re.fullmatch("[0-9a-f]{32}", path.stem) and path.stem not in keep:
                    path.unlink(missing_ok=True)
