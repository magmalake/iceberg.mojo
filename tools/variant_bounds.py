"""Decode a variant column's manifest bounds, and check them against rows.

The Iceberg v3 spec stores the lower and upper bounds of a shredded variant
column as a Variant object keyed by normalized JSON path (`$['a']['b']`, or
`$` for the root), serialized as its metadata followed by its value. Used by
tools/verify_variant.py and tools/spark_oracle/spark_oracle.py.
"""

import datetime
import decimal
import struct
import uuid

_PRIMITIVES = {
    0: "null", 1: "boolean", 2: "boolean", 3: "int8", 4: "int16", 5: "int32",
    6: "int64", 7: "double", 8: "decimal4", 9: "decimal8", 10: "decimal16",
    11: "date", 12: "timestamptz", 13: "timestamp", 14: "float",
    15: "binary", 16: "string", 17: "time", 18: "timestamptz_ns",
    19: "timestamp_ns", 20: "uuid",
}


def _le(b, at, n, signed=False):
    return int.from_bytes(b[at:at + n], "little", signed=signed)


def _metadata(raw):
    h = raw[0]
    if h & 0x0F != 1:
        raise ValueError("not variant metadata: header %#x" % h)
    w = ((h >> 6) & 3) + 1
    n = _le(raw, 1, w)
    offs = [_le(raw, 1 + w + i * w, w) for i in range(n + 1)]
    start = 1 + w + (n + 1) * w
    names = [raw[start + offs[i]:start + offs[i + 1]].decode("utf-8")
             for i in range(n)]
    return names, start + offs[n], bool(h & 0x10)


def decode_value(names, b):
    """(type name, Python value) of the Variant value at the start of `b`."""
    h = b[0]
    basic = h & 3
    if basic == 1:
        n = h >> 2
        return "string", b[1:1 + n].decode("utf-8")
    if basic == 2:
        vh = h >> 2
        off_size = (vh & 3) + 1
        id_size = ((vh >> 2) & 3) + 1
        large = (vh >> 4) & 1
        nw = 4 if large else 1
        n = _le(b, 1, nw)
        at = 1 + nw
        ids = [_le(b, at + i * id_size, id_size) for i in range(n)]
        at += n * id_size
        offs = [_le(b, at + i * off_size, off_size) for i in range(n + 1)]
        data = at + (n + 1) * off_size
        return "object", {names[ids[i]]: decode_value(names, b[data + offs[i]:])
                          for i in range(n)}
    if basic == 3:
        raise ValueError("an array is not a bound")
    t = h >> 2
    name = _PRIMITIVES[t]
    if t == 0:
        return name, None
    if t in (1, 2):
        return name, t == 1
    if t in (3, 4, 5, 6):
        return name, _le(b, 1, {3: 1, 4: 2, 5: 4, 6: 8}[t], signed=True)
    if t == 7:
        return name, struct.unpack("<d", b[1:9])[0]
    if t == 14:
        return name, struct.unpack("<f", b[1:5])[0]
    if t in (8, 9, 10):
        scale = b[1]
        unscaled = _le(b, 2, {8: 4, 9: 8, 10: 16}[t], signed=True)
        return name, decimal.Decimal(unscaled).scaleb(-scale)
    if t == 11:
        return name, datetime.date(1970, 1, 1) + datetime.timedelta(
            days=_le(b, 1, 4, signed=True))
    if t in (12, 13, 17, 18, 19):
        return name, _le(b, 1, 8, signed=True)
    if t == 15:
        n = _le(b, 1, 4)
        return name, bytes(b[5:5 + n])
    if t == 16:
        n = _le(b, 1, 4)
        return name, b[5:5 + n].decode("utf-8")
    if t == 20:
        return name, uuid.UUID(bytes=bytes(b[1:17]))
    raise ValueError("unknown variant type %d" % t)


def decode_bound(raw):
    """{path: (type name, value)} of one serialized bound, and whether its
    metadata is marked sorted."""
    raw = bytes(raw)
    names, size, is_sorted = _metadata(raw)
    kind, obj = decode_value(names, raw[size:])
    if kind != "object":
        raise ValueError("a variant bound is a %s, not an object" % kind)
    return obj, is_sorted


def parse_path(path):
    """`$['a']['b\\'c']` -> ["a", "b'c"]."""
    if not path.startswith("$"):
        raise ValueError(path)
    out = []
    i = 1
    while i < len(path):
        if path[i:i + 2] != "['":
            raise ValueError(path)
        i += 2
        name = []
        while path[i] != "'":
            if path[i] == "\\":
                c = path[i + 1]
                if c == "u":
                    name.append(chr(int(path[i + 2:i + 6], 16)))
                    i += 6
                    continue
                name.append({"b": "\b", "t": "\t", "n": "\n", "f": "\f",
                             "r": "\r"}.get(c, c))
                i += 2
                continue
            name.append(path[i])
            i += 1
        if path[i:i + 2] != "']":
            raise ValueError(path)
        i += 2
        out.append("".join(name))
    return out


def _at(value, names):
    for n in names:
        if not isinstance(value, dict) or n not in value:
            return None
        value = value[n]
    return value


def _key(v):
    if isinstance(v, bool):
        return (0, v)
    if isinstance(v, (int, float)):
        return (1, v)
    if isinstance(v, str):
        return (2, v.encode("utf-8"))
    return (3, repr(v))


def bounds_hold(lower, upper, values):
    """Problems with bounds `lower`/`upper` ({path: (type, value)}) for the
    JSON `values` of the rows they describe: every non-null value at each
    path must lie between them, and both must be of one type."""
    bad = []
    for path in set(lower) | set(upper):
        names = parse_path(path)
        lo = lower.get(path)
        hi = upper.get(path)
        if lo and hi and (lo[0] == "boolean") != (hi[0] == "boolean"):
            bad.append("%s: lower %r and upper %r differ in type" % (path, lo, hi))
        for v in values:
            x = _at(v, names) if names else v
            if x is None:
                continue
            if isinstance(x, (dict, list)):
                bad.append("%s: %r is not a primitive" % (path, x))
                continue
            if lo and _key(x) < _key(lo[1]):
                bad.append("%s: %r below the lower bound %r" % (path, x, lo[1]))
            if hi and _key(x) > _key(hi[1]):
                bad.append("%s: %r above the upper bound %r" % (path, x, hi[1]))
    return bad
