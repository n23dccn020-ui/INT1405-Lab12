from pathlib import Path

ROOT = Path(__file__).resolve().parent
SAMPLES = ROOT / "sample_data"
HOST, PORT = "127.0.0.1", 9000
TTL = 5
CHUNK_SIZE = 1024
MAX_FILE = 4 * 1024 * 1024
MAX_FRAME = 8 * 1024 * 1024
MAX_CHUNKS = 16384
FILES = ["/docs/file.txt", "/docs/student.txt", "/docs/large_text.txt",
         "/data/example.bin", "/docs/empty.txt"]
