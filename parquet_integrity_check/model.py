from typing import NamedTuple


class Finding(NamedTuple):
    severity: str
    check: str
    where: str
    message: str


def show(text: str, limit: int = 40) -> str:
    out = "".join(c if " " <= c <= "~" else "?" for c in text)
    if out == "":
        return "(empty)"
    return out if len(out) <= limit else out[:limit] + "..."
