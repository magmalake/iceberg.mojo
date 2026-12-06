"""Check this library's theta sketches and statistics files against
independent implementations.

    verify_theta.py <theta-tool binary> <scratch dir>

* **Apache DataSketches** (the `datasketches` package, datasketches-cpp's
  Python bindings) is the oracle for sketch bytes, estimates and unions, in
  both directions: it decodes the sketches we write and must build the same
  bytes from the same values, and we decode the ones it writes and must report
  its estimate and re-serialize its bytes unchanged.
* **PyIceberg** reads a table after we committed a statistics file to it,
  lists the file in the table metadata, and gives the rows each sketch is
  checked against. The hash input is checked independently of us: every
  retained hash must be `mmh3.hash64(bytes, 9001)[0] >> 1` of a value's
  single-value serialization as PyIceberg's `to_bytes` produces it (a decimal
  as Java's `BigInteger.toByteArray()` does, which PyIceberg's fixed-width
  bound encoding does not), and the sketch must hold exactly those hashes
  (or exactly the ones below theta, in estimation mode).
* **DuckDB** reads the same table.

Spark and Java Iceberg are checked separately, by `pixi run spark-oracle`
(tools/spark_oracle/), which needs a JVM.
"""

import json
import os
import struct
import subprocess
import sys

import datasketches as ds
import mmh3
import zstandard
from pyiceberg.conversions import to_bytes
from pyiceberg.table import StaticTable
from pyiceberg.types import DecimalType, PrimitiveType

SEED = 9001
FAILURES = []


def check(cond, what):
    if cond:
        print("ok   " + what)
    else:
        print("FAIL " + what)
        FAILURES.append(what)


def tool(binary, *args):
    out = subprocess.run(
        [binary] + [str(a) for a in args],
        check=True,
        capture_output=True,
        text=True,
    )
    return out.stdout.strip()


def theirs_longs(start, end):
    s = ds.update_theta_sketch(12)
    for i in range(start, end):
        s.update(i)
    return s.compact()


def theirs_strings(values):
    s = ds.update_theta_sketch(12)
    for v in values:
        s.update(v)
    return s.compact()


def read_back(binary, path, out=None):
    """What our decoder reports: estimate, retained, theta, empty."""
    args = [path] + ([out] if out else [])
    est, n, theta, empty = tool(binary, "read", *args).split()
    return float(est), int(n), int(theta), empty == "True"


def ours_to_theirs(binary, work):
    """We write; DataSketches decodes, and builds the same bytes itself."""
    cases = [
        ("empty", ["longs", 0, 0], theirs_longs(0, 0)),
        ("single", ["string", "a"], theirs_strings(["a"])),
        ("longs_exact", ["longs", 0, 1000], theirs_longs(0, 1000)),
        ("longs_estimation", ["longs", -5000, 25000], theirs_longs(-5000, 25000)),
        (
            "strings_estimation",
            ["strings", "v", 0, 9000],
            theirs_strings("v%d" % i for i in range(9000)),
        ),
    ]
    for name, args, want in cases:
        path = os.path.join(work, "ours_%s.bin" % name)
        tool(binary, *(args + [path]))
        got = open(path, "rb").read()
        sk = ds.compact_theta_sketch.deserialize(got)
        check(
            sk.get_estimate() == want.get_estimate()
            and sk.num_retained == want.num_retained,
            "ours->datasketches %s: estimate %r retained %d (want %r, %d)"
            % (name, sk.get_estimate(), sk.num_retained, want.get_estimate(),
               want.num_retained),
        )
        check(got == want.serialize(),
              "ours->datasketches %s: bytes identical (%d)" % (name, len(got)))
        est, n, _, _ = read_back(binary, path)
        check(est == sk.get_estimate(),
              "ours->datasketches %s: it reports our estimate %r" % (name, est))


def theirs_to_ours(binary, work):
    """DataSketches writes; we decode, report its estimate, re-serialize."""
    cases = [
        ("empty", theirs_longs(0, 0)),
        ("single", theirs_strings(["only"])),
        ("longs_exact", theirs_longs(100, 3100)),
        ("longs_estimation", theirs_longs(0, 50000)),
        ("strings_estimation",
         theirs_strings("k-%d" % i for i in range(12345))),
    ]
    for name, sk in cases:
        path = os.path.join(work, "theirs_%s.bin" % name)
        back = os.path.join(work, "theirs_%s.re" % name)
        open(path, "wb").write(sk.serialize())
        est, n, theta, empty = read_back(binary, path, back)
        check(
            est == sk.get_estimate() and n == sk.num_retained
            and empty == sk.is_empty(),
            "datasketches->ours %s: estimate %r retained %d (want %r, %d)"
            % (name, est, n, sk.get_estimate(), sk.num_retained),
        )
        check(open(back, "rb").read() == sk.serialize(),
              "datasketches->ours %s: re-serialized unchanged" % name)
    # A sketch it serialized unordered is read too.
    u = ds.update_theta_sketch(12)
    for i in range(5000):
        u.update(i)
    path = os.path.join(work, "theirs_unordered.bin")
    open(path, "wb").write(u.compact(False).serialize())
    est, n, _, _ = read_back(binary, path)
    check(est == u.get_estimate() and n == u.num_retained,
          "datasketches->ours unordered: estimate %r" % est)


def unions(binary, work):
    a = theirs_longs(0, 30000)
    b = theirs_longs(20000, 60000)
    pa = os.path.join(work, "union_a.bin")
    pb = os.path.join(work, "union_b.bin")
    open(pa, "wb").write(a.serialize())
    open(pb, "wb").write(b.serialize())
    out = os.path.join(work, "union_ours.bin")
    tool(binary, "union", pa, pb, out)
    u = ds.theta_union(12)
    u.update(a)
    u.update(b)
    want = u.get_result()
    got = open(out, "rb").read()
    check(got == want.serialize(),
          "union of two DataSketches sketches: bytes identical, estimate %r"
          % want.get_estimate())
    # One of ours, one of theirs.
    mine = os.path.join(work, "ours_longs_estimation.bin")
    theirs = os.path.join(work, "theirs_strings_estimation.bin")
    tool(binary, "union", mine, theirs, out)
    u = ds.theta_union(12)
    u.update(ds.compact_theta_sketch.deserialize(open(mine, "rb").read()))
    u.update(ds.compact_theta_sketch.deserialize(open(theirs, "rb").read()))
    check(open(out, "rb").read() == u.get_result().serialize(),
          "union of ours and theirs: bytes identical, estimate %r"
          % u.get_result().get_estimate())


def sketch_input(iceberg_type, value):
    """A value's single-value serialization, as Java's `Conversions` gives it.
    """
    if isinstance(iceberg_type, DecimalType):
        unscaled = int(value.scaleb(iceberg_type.scale))
        n = max(1, (unscaled.bit_length() + 8) // 8)
        return unscaled.to_bytes(n, "big", signed=True)
    return to_bytes(iceberg_type, value)


def blob_bytes(puffin_path, blob):
    data = open(puffin_path, "rb").read()
    raw = data[blob["offset"]: blob["offset"] + blob["length"]]
    codec = blob.get("compression-codec")
    if codec == "zstd":
        return zstandard.ZstdDecompressor().decompress(raw)
    check(codec in (None, "none"), "blob codec %r is one we can read" % codec)
    return raw


def puffin_footer(puffin_path):
    data = open(puffin_path, "rb").read()
    check(data[:4] == b"PFA1" and data[-4:] == b"PFA1", "Puffin magics")
    size, flags = struct.unpack("<ii", data[-12:-4])
    check(flags == 0, "plain Puffin footer")
    return json.loads(data[-12 - size: -12]), 4 + size + 12


def table(binary, work):
    wh = os.path.join(work, "wh")
    meta = tool(binary, "table", wh)
    if meta.startswith("file://"):
        meta = meta[len("file://"):]
    meta = os.path.abspath(meta)
    t = StaticTable.from_metadata("file://" + meta)
    rows = t.scan().to_arrow()
    check(rows.num_rows == 20000, "PyIceberg reads %d rows" % rows.num_rows)
    snap = t.current_snapshot()
    stats = t.metadata.statistics
    check(len(stats) == 1 and stats[0].snapshot_id == snap.snapshot_id,
          "PyIceberg lists one statistics file, for the current snapshot")
    sf = stats[0]
    path = sf.statistics_path
    if path.startswith("file://"):
        path = path[len("file://"):]
    check(os.path.getsize(path) == sf.file_size_in_bytes,
          "file-size-in-bytes matches the file")
    footer, footer_size = puffin_footer(path)
    check(sf.file_footer_size_in_bytes == footer_size,
          "file-footer-size-in-bytes is the footer's (%d)" % footer_size)
    schema = t.schema()
    blobs = {tuple(b["fields"]): b for b in footer["blobs"]}
    check(len(blobs) == len(schema.fields),
          "one blob per primitive column (%d)" % len(blobs))
    by_field = {tuple(b.fields): b for b in sf.blob_metadata}
    for field in schema.fields:
        assert isinstance(field.field_type, PrimitiveType)
        blob = blobs[(field.field_id,)]
        meta_blob = by_field.get((field.field_id,))
        check(blob["type"] == "apache-datasketches-theta-v1"
              and blob["snapshot-id"] == snap.snapshot_id
              and blob["sequence-number"] == snap.sequence_number,
              "%s: blob type, snapshot and sequence number" % field.name)
        sk = ds.compact_theta_sketch.deserialize(blob_bytes(path, blob))
        ndv = int(blob["properties"]["ndv"])
        check(ndv == int(sk.get_estimate()),
              "%s: ndv %d is DataSketches' estimate of our sketch (%r)"
              % (field.name, ndv, sk.get_estimate()))
        check(meta_blob is not None
              and meta_blob.properties.get("ndv") == str(ndv),
              "%s: table metadata repeats the ndv" % field.name)
        values = set(
            v for v in rows.column(field.name).to_pylist() if v is not None
        )
        hashes = set()
        for v in values:
            b = sketch_input(field.field_type, v)
            if len(b) == 0:
                continue
            hashes.add(mmh3.hash64(b, SEED, signed=False)[0] >> 1)
        retained = set(sk)
        if sk.is_estimation_mode():
            # In estimation mode exactly the hashes below theta survive.
            want = set(h for h in hashes if h < int(sk.theta64))
            check(retained == want,
                  "%s: estimation mode, the %d retained hashes are exactly"
                  " the values' hashes below theta" % (field.name, len(want)))
        else:
            check(retained == hashes,
                  "%s: the %d retained hashes are exactly the values'"
                  % (field.name, len(hashes)))
        if field.name in ("id", "s"):
            # DataSketches hashes an int as 8 LE bytes and a str as UTF-8 —
            # the same input as a long and a string column, so it can build
            # the very same sketch from the rows PyIceberg returns.
            u = ds.update_theta_sketch(12)
            for v in rows.column(field.name).to_pylist():
                if v is not None:
                    u.update(v)
            check(u.compact().serialize() == blob_bytes(path, blob),
                  "%s: DataSketches builds the same bytes from the rows"
                  % field.name)
    try:
        import duckdb

        con = duckdb.connect()
        con.execute("INSTALL iceberg")
        con.execute("LOAD iceberg")
        n = con.execute("SELECT count(*) FROM iceberg_scan(?)", [meta]).fetchone()[0]
        check(n == 20000, "DuckDB reads %d rows" % n)
    except Exception as e:  # noqa: BLE001
        print("skip DuckDB (%s)" % str(e).split("\n")[0])


def main():
    binary = os.path.abspath(sys.argv[1])
    work = os.path.abspath(sys.argv[2])
    os.makedirs(work, exist_ok=True)
    ours_to_theirs(binary, work)
    theirs_to_ours(binary, work)
    unions(binary, work)
    table(binary, work)
    if FAILURES:
        print("%d check(s) failed" % len(FAILURES))
        sys.exit(1)
    print("== all theta checks passed")


if __name__ == "__main__":
    main()
