"""Writes the tiny synthetic Parquet samples with the standard library only.

Usage: python3 -B samples/make_samples.py NAME > samples/NAME.parquet
NAME is one of crc, nocrc, nan_only, no_null_count. The files are made-up price rows.
"""
import struct
import sys
import zlib
from typing import List, Optional, Tuple

NAMES = ("crc", "nocrc", "nan_only", "no_null_count")
OPEN = [101.5, 102.25, 100.75, 103.0, 104.5, 99.25]
VOLUME = [10.0, 20.0, 15.0, 5.0, 25.0, 30.0]
NAN = bytes([0, 0, 192, 127])
NAN8 = bytes([0, 0, 0, 0, 0, 0, 248, 127])


def varint(n: int) -> bytes:
    out = bytearray()
    while n > 127:
        out.append((n & 127) | 128)
        n >>= 7
    out.append(n)
    return bytes(out)


def zig(n: int) -> bytes:
    return varint((n << 1) ^ (n >> 63))


Field = Tuple[int, int, bytes]


def struct_of(fields: List[Field]) -> bytes:
    out = bytearray()
    last = 0
    for fid, ctype, body in sorted(fields):
        delta = fid - last
        out += bytes([(delta << 4) | ctype]) if 0 < delta < 16 else bytes([ctype]) + zig(fid)
        out += body
        last = fid
    return bytes(out) + bytes([0])


def i32(fid: int, v: int) -> Field:
    return (fid, 5, zig(v))


def i64(fid: int, v: int) -> Field:
    return (fid, 6, zig(v))


def binary(fid: int, v: bytes) -> Field:
    return (fid, 8, varint(len(v)) + v)


def sub(fid: int, body: bytes) -> Field:
    return (fid, 12, body)


def items(fid: int, etype: int, parts: List[bytes]) -> Field:
    head = bytes([(len(parts) << 4) | etype]) if len(parts) < 15 else bytes([240 | etype]) + varint(len(parts))
    return (fid, 9, head + b"".join(parts))


def stats(lo: Optional[bytes], hi: Optional[bytes], nulls: Optional[int], nans: Optional[int]) -> bytes:
    fields: List[Field] = []
    if nulls is not None:
        fields.append(i64(3, nulls))
    if hi is not None:
        fields.append(binary(5, hi))
    if lo is not None:
        fields.append(binary(6, lo))
    if nans is not None:
        fields.append(i64(9, nans))
    return struct_of(fields)


def page(values: bytes, with_crc: bool) -> bytes:
    fields = [i32(1, 0), i32(2, len(values)), i32(3, len(values))]
    if with_crc:
        crc = zlib.crc32(values)
        fields.append(i32(4, crc - 4294967296 if crc >= 2147483648 else crc))
    fields.append(sub(5, struct_of([i32(1, 6), i32(2, 0), i32(3, 3), i32(4, 3)])))
    return struct_of(fields) + values


def pack8(xs: List[float]) -> bytes:
    return b"".join(struct.pack("<d", x) for x in xs)


def pack4(xs: List[float]) -> bytes:
    return b"".join(struct.pack("<f", x) for x in xs)


def build(name: str, file_rows: int = 6, extra_leaf: bool = False) -> bytes:
    with_crc = name != "nocrc"
    if name == "nan_only":
        open_values, open_stats = NAN8 * 6, stats(None, None, 0, 6)
    else:
        open_values = pack8(OPEN)
        open_stats = stats(struct.pack("<d", min(OPEN)), struct.pack("<d", max(OPEN)), None if name == "no_null_count" else 0, 0)
    vol_stats = stats(struct.pack("<f", min(VOLUME)), struct.pack("<f", max(VOLUME)), None if name == "no_null_count" else 0, 0)
    body = bytearray(b"PAR1")
    chunks = []
    for cname, ctype, values, st in (("open", 5, open_values, open_stats), ("volume", 4, pack4(VOLUME), vol_stats)):
        start = len(body)
        blob = page(values, with_crc)
        body += blob
        meta = struct_of([i32(1, ctype), items(2, 5, [zig(0)]), items(3, 8, [varint(len(cname)) + cname.encode("ascii")]), i32(4, 0), i64(5, 6), i64(6, len(blob)), i64(7, len(blob)), i64(9, start), sub(12, st)])
        chunks.append(struct_of([i64(2, start), sub(3, meta)]))
    group = struct_of([items(1, 12, chunks), i64(2, len(body) - 4), i64(3, 6)])
    schema = [struct_of([binary(4, b"schema"), i32(5, 3 if extra_leaf else 2)]), struct_of([i32(1, 5), i32(3, 0), binary(4, b"open")]), struct_of([i32(1, 4), i32(3, 0), binary(4, b"volume")])]
    if extra_leaf:
        schema.append(struct_of([i32(1, 5), i32(3, 0), binary(4, b"close")]))
    order = struct_of([sub(1, struct_of([]))])
    footer = struct_of([i32(1, 2), items(2, 12, schema), i64(3, file_rows), items(4, 12, [group]), binary(6, b"make_samples stdlib"), items(7, 12, [order, order])])
    return bytes(body) + footer + struct.pack("<I", len(footer)) + b"PAR1"


def main(argv: List[str]) -> int:
    if len(argv) != 1 or argv[0] not in NAMES:
        sys.stderr.write("usage: make_samples.py " + "|".join(NAMES) + chr(10))
        return 2
    sys.stdout.buffer.write(build(argv[0]))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
