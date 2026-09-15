"""Independent catalog encoder: only Python struct and zlib, no Rust codec."""
from pathlib import Path
import struct, zlib
nums = [1, 9, 100, 2, 2, 6, 8, 3, 5]
value = struct.pack('<' + 'Q'*len(nums), *nums)
key = b'catalog'
head = struct.pack('<4sBBHIQII', b'STRM', 1, 1, 0, 36+len(key)+len(value), 1, len(key), len(value))
frame = head + struct.pack('<I', zlib.crc32(head)) + key + value
frame += struct.pack('<I', zlib.crc32(frame))
path = Path(__file__).resolve().parents[1] / 'tests/fixtures/catalog-v1.hex'
path.write_text(frame.hex() + '\n')
print(f'catalog fixture: {len(frame)} bytes, {len(nums)} little-endian u64 fields')
