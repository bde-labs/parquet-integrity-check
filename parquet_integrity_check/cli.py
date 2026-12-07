import sys
from typing import List, Optional

from . import rules
from .checks import check_file, render
from .model import show


def fail(line: str) -> int:
    sys.stderr.write(line + chr(10))
    return 2


def read(path: str) -> Optional[bytes]:
    try:
        if path == "-":
            return sys.stdin.buffer.read(rules.MAX_BYTES + 1)
        with open(path, "rb") as fh:
            return fh.read(rules.MAX_BYTES + 1)
    except OSError:
        return None


def main(argv: List[str]) -> int:
    if len(argv) != 1 or argv[0] == "" or (argv[0].startswith("-") and argv[0] != "-"):
        return fail(rules.USAGE)
    data = read(argv[0])
    if data is None:
        return fail("error: %s: cannot read the file" % show(argv[0]))
    if len(data) > rules.MAX_BYTES:
        return fail("error: %s: the file is too large (limit is %d bytes)" % (show(argv[0]), rules.MAX_BYTES))
    report = check_file(data)
    sys.stdout.write(render(report))
    if report.not_parquet:
        return 2
    return 1 if any(f.severity == "error" for f in report.findings) else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
