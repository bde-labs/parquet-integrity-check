import contextlib
import io
import os
import runpy
import shutil
import struct
import sys
import tempfile
import unittest
from typing import Any, Dict, List, Optional, Union

from parquet_integrity_check import rules
from parquet_integrity_check.checks import check_stats, walk_pages
from parquet_integrity_check.cli import main
from parquet_integrity_check.thrift import Reader, ThriftError, dicts

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MAKER = runpy.run_path(os.path.join(ROOT, "samples", "make_samples.py"))
NAN4 = bytes([0, 0, 192, 127])
NAN8 = bytes([0, 0, 0, 0, 0, 0, 248, 127])


# The .parquet samples hold binary bytes, so they are not stored in the repository.
# make_samples.py builds them into a temporary directory for these tests.
GENERATED = tempfile.mkdtemp(prefix="parquet-integrity-check-")
for _name in MAKER["NAMES"]:
    with open(os.path.join(GENERATED, _name + ".parquet"), "wb") as _fh:
        _fh.write(MAKER["build"](_name))


def tearDownModule() -> None:
    shutil.rmtree(GENERATED, ignore_errors=True)


def sample(name: str) -> str:
    if name.endswith(".parquet") and name[: -len(".parquet")] in MAKER["NAMES"]:
        return os.path.join(GENERATED, name)
    return os.path.join(ROOT, "samples", name)


def load(name: str) -> bytes:
    with open(sample(name), "rb") as fh:
        return fh.read()


def run(argv: List[str], stdin: Optional[Union[str, bytes]] = None) -> List[Any]:
    out, err = io.StringIO(), io.StringIO()
    saved = sys.stdin
    if stdin is not None:
        raw = stdin if isinstance(stdin, bytes) else stdin.encode("utf-8")
        sys.stdin = io.TextIOWrapper(io.BytesIO(raw), encoding="utf-8")
    try:
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = main(argv)
    finally:
        sys.stdin = saved
    return [code, out.getvalue(), err.getvalue()]


def check_bytes(data: bytes) -> List[Any]:
    return run(["-"], stdin=data)


def footer_of(data: bytes) -> Dict[int, Any]:
    size = struct.unpack("<I", data[-8:-4])[0]
    return Reader(data[len(data) - 8 - size:len(data) - 8]).struct()


def chunk_meta(data: bytes, index: int) -> Dict[int, Any]:
    return dicts(dicts(footer_of(data)[4])[0][1])[index][3]


def last_byte_of_chunk(data: bytes, index: int) -> int:
    md = chunk_meta(data, index)
    return md[9] + md[7] - 1


def flip(data: bytes, at: int) -> bytes:
    return data[:at] + bytes([data[at] ^ 1]) + data[at + 1:]


def stats_md(**kw: Any) -> Dict[int, Any]:
    st: Dict[int, Any] = {3: 0, 5: struct.pack("<d", 2.5), 6: struct.pack("<d", 1.5), 9: 0}
    for key, value in kw.items():
        if value is None:
            st.pop(int(key[1:]), None)
        else:
            st[int(key[1:])] = value
    return {1: 5, 5: 6, 12: st}


def stat_findings(md: Dict[int, Any], default_order: bool = True) -> List[str]:
    from parquet_integrity_check.model import Finding
    out: List[Finding] = []
    check_stats(md, "rg0.price", md.get(1), default_order, out)
    return ["%s %s" % (f.severity, f.check) for f in out]


class ParquetIntegrityTests(unittest.TestCase):
    def test_clean_sample_with_crc_exits_0(self) -> None:
        code, out, err = run([sample("crc.parquet")])
        self.assertEqual((code, err), (0, ""))
        self.assertEqual(out, "pages=2 with_crc=2 without_crc=0" + chr(10) + "findings: 0 errors, 0 warnings" + chr(10))

    def test_sample_without_crc_warns_and_exits_0(self) -> None:
        code, out, err = run([sample("nocrc.parquet")])
        self.assertEqual((code, err), (0, ""))
        self.assertIn("warning crc-absent file: 2 of 2 pages carry no crc", out)
        self.assertIn("pages=2 with_crc=0 without_crc=2", out)

    def test_bit_flip_in_crc_sample_is_a_mismatch(self) -> None:
        data = load("crc.parquet")
        code, out, err = check_bytes(flip(data, last_byte_of_chunk(data, 0)))
        self.assertEqual(code, 1)
        self.assertIn("error crc-mismatch rg0.open page@4:", out)
        self.assertIn("findings: 1 errors, 0 warnings", out)

    def test_bit_flip_in_second_chunk_is_a_mismatch(self) -> None:
        data = load("crc.parquet")
        code, out, err = check_bytes(flip(data, last_byte_of_chunk(data, 1)))
        self.assertEqual(code, 1)
        self.assertIn("error crc-mismatch rg0.volume page@", out)

    def test_same_bit_flip_without_crc_goes_undetected(self) -> None:
        data = load("nocrc.parquet")
        code, out, err = check_bytes(flip(data, last_byte_of_chunk(data, 0)))
        self.assertEqual(code, 0)
        self.assertEqual(out.splitlines()[-1], "findings: 0 errors, 1 warnings")

    def test_truncated_copy_reports_footer(self) -> None:
        code, out, err = check_bytes(load("crc.parquet")[:-20])
        self.assertEqual(code, 1)
        self.assertIn("error footer file: the file does not end with PAR1", out)

    def test_changed_trailing_magic_reports_footer(self) -> None:
        data = load("crc.parquet")
        code, out, err = check_bytes(data[:-1] + b"X")
        self.assertEqual(code, 1)
        self.assertIn("error footer file: the file does not end with PAR1", out)

    def test_footer_length_too_large_reports_footer(self) -> None:
        data = load("crc.parquet")
        code, out, err = check_bytes(data[:-8] + struct.pack("<I", 100000) + b"PAR1")
        self.assertEqual(code, 1)
        self.assertIn("error footer file: the footer length 100000 does not fit", out)

    def test_footer_length_too_small_reports_footer(self) -> None:
        data = load("crc.parquet")
        size = struct.unpack("<I", data[-8:-4])[0]
        code, out, err = check_bytes(data[:-8] + struct.pack("<I", size - 5) + b"PAR1")
        self.assertEqual(code, 1)
        self.assertIn("error footer", out)

    def test_row_count_mismatch_reports_footer(self) -> None:
        data = MAKER["build"]("crc", file_rows=7)
        code, out, err = check_bytes(data)
        self.assertEqual(code, 1)
        self.assertIn("error footer file: the row groups hold 6 rows, but the file says 7", out)

    def test_column_count_mismatch_reports_footer(self) -> None:
        data = MAKER["build"]("crc", extra_leaf=True)
        code, out, err = check_bytes(data)
        self.assertEqual(code, 1)
        self.assertIn("error footer rg0: the row group has 2 column chunks, the schema has 3 leaf columns", out)

    def test_all_nan_sample_without_min_or_max_exits_0(self) -> None:
        code, out, err = run([sample("nan_only.parquet")])
        self.assertEqual((code, err), (0, ""))
        self.assertEqual(out.splitlines()[-1], "findings: 0 errors, 0 warnings")

    def test_nan_in_max_value_reports_float_stats(self) -> None:
        data = load("crc.parquet")
        start = len(data) - 8 - struct.unpack("<I", data[-8:-4])[0]
        old = struct.pack("<d", 104.5)
        at = data.index(old, start)
        code, out, err = check_bytes(data[:at] + NAN8 + data[at + 8:])
        self.assertEqual(code, 1)
        self.assertIn("error float-stats rg0.open: max_value is NaN", out)

    def test_sample_without_null_count_reports_absent(self) -> None:
        code, out, err = run([sample("no_null_count.parquet")])
        self.assertEqual(code, 0)
        self.assertIn("warning null-count-absent rg0.open: null_count is absent; absent means unknown, never zero", out)
        self.assertIn("findings: 0 errors, 2 warnings", out)

    def test_null_count_range(self) -> None:
        self.assertEqual(stat_findings(stats_md(f3=-1)), ["error null-count-range"])
        self.assertEqual(stat_findings(stats_md(f3=7)), ["error null-count-range"])
        self.assertEqual(stat_findings(stats_md(f3=6, f5=None, f6=None, f9=0)), [])
        self.assertEqual(stat_findings({1: 5, 5: 6}), ["warning null-count-absent"])

    def test_float_stats_rules(self) -> None:
        self.assertEqual(stat_findings(stats_md()), [])
        self.assertEqual(stat_findings(stats_md(f6=NAN8)), ["error float-stats"])
        self.assertEqual(stat_findings(stats_md(f9=None)), ["warning nan-count-missing"])
        self.assertEqual(stat_findings(stats_md(f3=0, f9=6)), ["error float-stats"])
        self.assertEqual(stat_findings(stats_md(f3=2, f9=4)), ["error float-stats"])
        self.assertEqual(stat_findings(stats_md(f5=None, f6=None, f9=6)), [])
        self.assertEqual(stat_findings(stats_md(f5=b"abc")), ["error float-stats"])

    def test_zero_bounds_are_warnings(self) -> None:
        self.assertEqual(stat_findings(stats_md(f5=struct.pack("<d", -0.0))), ["warning float-stats"])
        self.assertEqual(stat_findings(stats_md(f6=struct.pack("<d", 0.0))), ["warning float-stats"])
        self.assertEqual(stat_findings(stats_md(f5=struct.pack("<d", 0.0), f6=struct.pack("<d", -0.0))), [])

    def test_float_rules_use_the_column_type_and_order(self) -> None:
        single = stats_md(f5=struct.pack("<f", -0.0), f6=NAN4)
        single[1] = 4
        self.assertEqual(stat_findings(single), ["error float-stats", "warning float-stats"])
        self.assertEqual(stat_findings(stats_md(f6=NAN8), default_order=False), [])
        integer = stats_md(f6=NAN8)
        integer[1] = 2
        self.assertEqual(stat_findings(integer), [])

    def test_page_walk_must_land_on_the_chunk_end(self) -> None:
        data = load("crc.parquet")
        limit = len(data) - 8 - struct.unpack("<I", data[-8:-4])[0]
        md = dict(chunk_meta(data, 0))
        for size in (md[7] + 3, md[7] - 1):
            md[7] = size
            found: List[Any] = []
            walk_pages(data, md, "rg0.open", found, [0, 0], limit)
            self.assertEqual([f.check for f in found], ["page-walk"], str(size))
        md[9] = 100000
        found = []
        walk_pages(data, md, "rg0.open", found, [0, 0], limit)
        self.assertIn("not inside the file body", found[0].message)

    def test_dictionary_page_offset_starts_the_walk(self) -> None:
        data = load("crc.parquet")
        limit = len(data) - 8 - struct.unpack("<I", data[-8:-4])[0]
        md = dict(chunk_meta(data, 0))
        md[11] = md[9]
        found: List[Any] = []
        counts = [0, 0]
        walk_pages(data, md, "rg0.open", found, counts, limit)
        self.assertEqual((found, counts), ([], [1, 1]))

    def test_encrypted_footer_is_one_warning(self) -> None:
        code, out, err = check_bytes(b"PAR1" + bytes(20) + b"PARE")
        self.assertEqual((code, err), (0, ""))
        self.assertEqual(out, "warning encrypted-footer file: the footer is encrypted (PARE); nothing else was checked" + chr(10) + "pages=0 with_crc=0 without_crc=0" + chr(10) + "findings: 0 errors, 1 warnings" + chr(10))

    def test_non_parquet_file_exits_2(self) -> None:
        code, out, err = run([sample("not_parquet.txt")])
        self.assertEqual((code, err), (2, ""))
        self.assertEqual(out, "error footer file: not a Parquet file: it does not start with PAR1" + chr(10))
        self.assertEqual(check_bytes(b"")[0], 2)

    def test_thrift_reader_reads_every_type(self) -> None:
        body = bytes([0x11, 0x12, 0x13, 0x7F, 0x15, 0x14, 0x16, 0x01, 0x17]) + struct.pack("<d", 1.5)
        body += bytes([0x18, 0x02, 0x61, 0x62, 0x19, 0x25, 0x02, 0x04, 0x1B, 0x01, 0x85, 0x01, 0x58, 0x02, 0x1C, 0x11, 0x00, 0x00])
        fields = Reader(body).struct()
        self.assertEqual(fields[1], True)
        self.assertEqual(fields[2], False)
        self.assertEqual(fields[3], 127)
        self.assertEqual(fields[4], 10)
        self.assertEqual(fields[5], -1)
        self.assertEqual(fields[6], struct.pack("<d", 1.5))
        self.assertEqual(fields[7], b"ab")
        self.assertEqual(fields[8], [1, 2])
        self.assertEqual(fields[9], [(b"X", 1)])
        self.assertEqual(fields[10], {1: True})

    def test_thrift_reader_rejects_bad_data(self) -> None:
        for bad in (b"", bytes([0x15]), bytes([0x18, 0x09, 0x61]), bytes([0x19, 0xF5]), bytes([0x1D, 0x00]), bytes([0x1C] * 40), bytes([0x15] + [0xFF] * 11)):
            with self.assertRaises(ThriftError):
                Reader(bad).struct()
        with self.assertRaises(ThriftError):
            dicts([1])

    def test_thrift_zigzag_and_long_field_ids(self) -> None:
        self.assertEqual(Reader(bytes([1])).zigzag(), -1)
        self.assertEqual(Reader(bytes([2])).zigzag(), 1)
        self.assertEqual(Reader(bytes([0xAC, 0x02])).varint(), 300)
        self.assertEqual(Reader(bytes([0x05, 0x64, 0x02, 0x00])).struct(), {50: 1})

    def test_usage_and_unreadable_file_exit_2(self) -> None:
        for argv in ([], ["a", "b"], ["--bogus"], [""]):
            self.assertEqual(run(argv), [2, "", rules.USAGE + chr(10)])
        code, out, err = run(["no" + chr(233) + "/missing.parquet"])
        self.assertEqual((code, out), (2, ""))
        self.assertEqual(err, "error: no?/missing.parquet: cannot read the file" + chr(10))

    def test_samples_match_the_generator(self) -> None:
        for name in MAKER["NAMES"]:
            data = load(name + ".parquet")
            self.assertEqual(MAKER["build"](name), data, name)
            self.assertEqual((data[:4], data[-4:]), (b"PAR1", b"PAR1"), name)
        self.assertEqual(sorted(os.listdir(os.path.join(ROOT, "samples"))), ["make_samples.py", "not_parquet.txt"])


if __name__ == "__main__":
    unittest.main()
