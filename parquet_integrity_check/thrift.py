from typing import Any, Dict, List

from . import rules


class ThriftError(Exception):
    pass


class Reader:
    """A small reader for the Thrift compact protocol. Every field is read by its type, so unknown fields are skipped."""

    def __init__(self, data: bytes, pos: int = 0) -> None:
        self.data = data
        self.pos = pos

    def byte(self) -> int:
        if self.pos >= len(self.data):
            raise ThriftError("ran past the end of the data")
        self.pos += 1
        return self.data[self.pos - 1]

    def take(self, count: int) -> bytes:
        if count < 0 or self.pos + count > len(self.data):
            raise ThriftError("ran past the end of the data")
        self.pos += count
        return self.data[self.pos - count:self.pos]

    def varint(self) -> int:
        result = 0
        for shift in range(0, 70, 7):
            b = self.byte()
            result |= (b & 127) << shift
            if b < 128:
                return result
        raise ThriftError("varint is too long")

    def zigzag(self) -> int:
        n = self.varint()
        return (n >> 1) ^ -(n & 1)

    def value(self, ctype: int, depth: int) -> Any:
        if depth > rules.MAX_DEPTH:
            raise ThriftError("nested too deeply")
        if ctype in (1, 2):
            return ctype == 1
        if ctype == 3:
            b = self.byte()
            return b - 256 if b > 127 else b
        if ctype in (4, 5, 6):
            return self.zigzag()
        if ctype == 7:
            return self.take(8)
        if ctype == 8:
            return self.take(self.varint())
        if ctype in (9, 10):
            head = self.byte()
            size, etype = head >> 4, head & 15
            if size == 15:
                size = self.varint()
            if size > len(self.data) - self.pos:
                raise ThriftError("list is longer than the data")
            return [self.value(etype, depth + 1) for _ in range(size)]
        if ctype == 11:
            size = self.varint()
            if size == 0:
                return []
            kv = self.byte()
            if size > len(self.data) - self.pos:
                raise ThriftError("map is longer than the data")
            return [(self.value(kv >> 4, depth + 1), self.value(kv & 15, depth + 1)) for _ in range(size)]
        if ctype == 12:
            return self.struct(depth + 1)
        raise ThriftError("unknown field type %d" % ctype)

    def struct(self, depth: int = 0) -> Dict[int, Any]:
        fields: Dict[int, Any] = {}
        last = 0
        while True:
            b = self.byte()
            if b == 0:
                return fields
            ctype = b & 15
            last = last + (b >> 4) if b >> 4 else self.zigzag()
            fields[last] = self.value(ctype, depth)


def dicts(value: Any) -> List[Dict[int, Any]]:
    if not isinstance(value, list) or not all(isinstance(v, dict) for v in value):
        raise ThriftError("a list of structs was expected")
    return value
