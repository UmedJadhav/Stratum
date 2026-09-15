"""Independent additive catalog v2 fixture; no production codecs."""
from pathlib import Path
import struct, zlib
nums = [2, 9, 100, 2, 2, 6, 8, 3, 5, 0, 1]
value = struct.pack('<' + 'Q'*len(nums), *nums)
key = b'catalog'
head = struct.pack('<4sBBHIQII', b'STRM', 1, 1, 0, 36+len(key)+len(value), 1, len(key), len(value))
frame = head + struct.pack('<I', zlib.crc32(head)) + key + value
frame += struct.pack('<I', zlib.crc32(frame))
path = Path(__file__).resolve().parents[1] / 'tests/fixtures/catalog-v2.hex'
path.write_text(frame.hex() + '\n')
print(f'catalog v2 independent fixture: {len(frame)} bytes')
