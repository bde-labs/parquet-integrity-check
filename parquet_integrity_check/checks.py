import struct
import zlib
from typing import Any, Dict, List, NamedTuple, Optional

from . import rules
from .model import Finding, show
from .thrift import Reader, ThriftError, dicts


class Report(NamedTuple):
    findings: List[Finding]
    pages: int
    with_crc: int
    not_parquet: bool


def err(check: str, where: str, message: str) -> Finding:
    return Finding("error", check, where, message)


def warn(check: str, where: str, message: str) -> Finding:
    return Finding("warning", check, where, message)


def column_name(md: Dict[int, Any]) -> str:
    path = md.get(3)
    parts = [show(p.decode("latin-1")) for p in path if isinstance(p, bytes)] if isinstance(path, list) else []
    return ".".join(parts) if parts else "(unnamed)"


def walk_pages(data: bytes, md: Dict[int, Any], where: str, out: List[Finding], counts: List[int], limit: int) -> None:
    dictionary, first, size = md.get(11), md.get(9), md.get(7)
    start = dictionary if isinstance(dictionary, int) and dictionary > 0 else first
    if not isinstance(start, int) or not isinstance(size, int) or start < 4 or size < 0 or start + size > limit:
        out.append(err("page-walk", where, "the chunk range (start %s, size %s) is not inside the file body" % (start, size)))
        return
    end, pos = start + size, start
    while pos < end:
        reader = Reader(data[:end], pos)
        try:
            header = reader.struct()
        except ThriftError as exc:
            out.append(err("page-walk", "%s page@%d" % (where, pos), "the page header does not parse: %s" % exc))
            return
        csize = header.get(3)
        if not isinstance(csize, int) or csize < 0 or reader.pos + csize > end:
            out.append(err("page-walk", "%s page@%d" % (where, pos), "compressed_page_size %s does not fit in the chunk" % csize))
            return
        payload = data[reader.pos:reader.pos + csize]
        counts[0] += 1
        crc = header.get(4)
        if isinstance(crc, int):
            counts[1] += 1
            if crc & 0xFFFFFFFF != zlib.crc32(payload):
                out.append(err("crc-mismatch", "%s page@%d" % (where, pos), "the stored crc is %d, the recomputed crc32 is %d" % (crc & 0xFFFFFFFF, zlib.crc32(payload))))
        pos = reader.pos + csize
    if pos != end:
        out.append(err("page-walk", where, "the page walk ended at %d, the chunk ends at %d" % (pos, end)))


def decode_float(raw: Any, width: int) -> Optional[bytes]:
    return raw if isinstance(raw, bytes) and len(raw) == width else None


def check_stats(md: Dict[int, Any], where: str, ctype: Any, default_order: bool, out: List[Finding]) -> None:
    stats = md.get(12) if isinstance(md.get(12), dict) else None
    values = md.get(5)
    nulls = stats.get(3) if stats is not None else None
    if not isinstance(nulls, int) or isinstance(nulls, bool):
        out.append(warn("null-count-absent", where, "null_count is absent; absent means unknown, never zero"))
        nulls = None
    elif nulls < 0 or (isinstance(values, int) and nulls > values):
        out.append(err("null-count-range", where, "null_count %d is outside 0 to num_values %s" % (nulls, values)))
    if stats is None or ctype not in (rules.FLOAT, rules.DOUBLE) or not default_order:
        return
    width = 4 if ctype == rules.FLOAT else 8
    raws = {}
    for key, label in ((6, "min_value"), (5, "max_value")):
        if key not in stats:
            continue
        raw = decode_float(stats[key], width)
        if raw is None:
            out.append(err("float-stats", where, "%s is not %d bytes" % (label, width)))
            continue
        raws[label] = raw
        number = struct.unpack("<f" if width == 4 else "<d", raw)[0]
        if number != number:
            out.append(err("float-stats", where, "%s is NaN" % label))
    nans = stats.get(9)
    if not isinstance(nans, int):
        out.append(warn("nan-count-missing", where, "nan_count is absent, so readers must assume NaN may be present"))
    elif nulls is not None and isinstance(values, int) and nans + nulls == values and raws:
        out.append(err("float-stats", where, "every value is NaN or null, but min_value or max_value is written"))
    if raws.get("max_value") == bytes(width - 1) + bytes([128]):
        out.append(warn("float-stats", where, "max_value is -0.0; a zero upper bound is written as +0.0"))
    if raws.get("min_value") == bytes(width):
        out.append(warn("float-stats", where, "min_value is +0.0; a zero lower bound is written as -0.0"))


def check_file(data: bytes) -> Report:
    out: List[Finding] = []
    counts = [0, 0]
    if len(data) < 4 or data[:4] != rules.MAGIC:
        return Report([err("footer", "file", "not a Parquet file: it does not start with PAR1")], 0, 0, True)
    if data[-4:] == rules.ENCRYPTED_MAGIC:
        return Report([warn("encrypted-footer", "file", "the footer is encrypted (PARE); nothing else was checked")], 0, 0, False)
    if len(data) < 12 or data[-4:] != rules.MAGIC:
        return Report([err("footer", "file", "the file does not end with PAR1")], 0, 0, False)
    size = int.from_bytes(data[-8:-4], "little")
    if size + 12 > len(data):
        return Report([err("footer", "file", "the footer length %d does not fit in a file of %d bytes" % (size, len(data)))], 0, 0, False)
    limit = len(data) - 8 - size
    try:
        meta = Reader(data[limit:len(data) - 8]).struct()
        schema = dicts(meta.get(2))
        groups = dicts(meta.get(4))
        orders = dicts(meta.get(7)) if 7 in meta else []
        chunks = [dicts(g.get(1)) for g in groups]
    except ThriftError as exc:
        return Report([err("footer", "file", "the footer does not parse: %s" % exc)], 0, 0, False)
    leaves = len([e for e in schema if 1 in e])
    if sum(g.get(3, 0) for g in groups if isinstance(g.get(3), int)) != meta.get(3):
        out.append(err("footer", "file", "the row groups hold %s rows, but the file says %s" % (sum(g.get(3, 0) for g in groups if isinstance(g.get(3), int)), meta.get(3))))
    for i, cols in enumerate(chunks):
        if len(cols) != leaves:
            out.append(err("footer", "rg%d" % i, "the row group has %d column chunks, the schema has %d leaf columns" % (len(cols), leaves)))
        for j, col in enumerate(cols):
            md = col.get(3)
            if not isinstance(md, dict):
                out.append(err("footer", "rg%d" % i, "column chunk %d has no meta_data" % j))
                continue
            where = "rg%d.%s" % (i, column_name(md))
            walk_pages(data, md, where, out, counts, limit)
            check_stats(md, where, md.get(1), j < len(orders) and 1 in orders[j], out)
    if counts[0] > counts[1]:
        out.append(warn("crc-absent", "file", "%d of %d pages carry no crc, so this tool cannot verify them" % (counts[0] - counts[1], counts[0])))
    return Report(out, counts[0], counts[1], False)


def render(report: Report) -> str:
    lines = ["%s %s %s: %s" % (f.severity, f.check, f.where, f.message) for f in report.findings]
    if report.not_parquet:
        return chr(10).join(lines) + chr(10)
    errors = len([f for f in report.findings if f.severity == "error"])
    lines.append("pages=%d with_crc=%d without_crc=%d" % (report.pages, report.with_crc, report.pages - report.with_crc))
    lines.append("findings: %d errors, %d warnings" % (errors, len(report.findings) - errors))
    return chr(10).join(lines) + chr(10)
