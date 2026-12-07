"""Regenerate tests/fixtures/theta_v4: theta sketches in serial version 4.

    make_fixtures.py <out dir> [<java classpath>]

Serial version 4 is the "compressed" compact theta sketch newer DataSketches
releases write when asked to (`compact_theta_sketch.serialize(compress=True)`
in datasketches-cpp and its Python bindings, `CompactSketch
.toByteArrayCompressed()` in datasketches-java): the hashes ascending,
delta-encoded and bit-packed. Iceberg's Puffin blob is the serial version 3
form, which is what this library writes; it only has to read version 4.

Every case is built by Apache DataSketches' Python bindings (`datasketches`
5.2.0, which wrap datasketches-cpp), `update_theta_sketch(lg_k)` and
`.compact()`, and written twice: `<case>.v4.bin` (compressed) and
`<case>.v3.bin` (plain), so a test can check that the two decode to the same
sketch. `expected.json` holds each case's retained count, theta and estimate
as the library reports them.

Given a classpath holding datasketches-java 6.2.0 and datasketches-memory
3.0.2 (the versions Iceberg 1.12 bundles, from Maven Central), the same cases
are also built in Java by `ThetaV4Fixtures.java` next to this script (a JDK 17
on PATH compiles it), and its compressed bytes must equal the C++ ones byte
for byte, and its retained counts, thetas and estimates the C++ ones; the
fixtures were made that way, and the two agreed on every case. The jars are
never committed.

The cases: longs 0..7 (exactly one block of eight deltas) and 0..99 (twelve
blocks and a tail of four) with lg_k 12; longs 0..299 with lg_k 9 (a two-byte
entry count); longs 0..999 with lg_k 5 (estimation mode, so theta is in the
preamble); and the strings "a", "b", "c". A long is hashed as its eight
little-endian bytes in both libraries, a string as its UTF-8 bytes.
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile

import datasketches as ds

CASES = [
    ("longs_8", 12, range(0, 8)),
    ("longs_100", 12, range(0, 100)),
    ("longs_300_lgk9", 9, range(0, 300)),
    ("longs_1000_lgk5", 5, range(0, 1000)),
    ("strings_abc", 12, ["a", "b", "c"]),
]


def theta_of(v3):
    """Theta from serial version 3 bytes (the bindings do not expose it)."""
    if v3[0] & 0x3F == 3:
        return int.from_bytes(v3[16:24], "little")
    return (1 << 63) - 1


def cpp(out):
    rows = []
    for name, lg_k, values in CASES:
        s = ds.update_theta_sketch(lg_k)
        for v in values:
            s.update(v)
        c = s.compact()
        v4 = c.serialize(True)
        v3 = c.serialize()
        assert v4[1] == 4 and v3[1] == 3, name
        with open(os.path.join(out, "%s.v4.bin" % name), "wb") as f:
            f.write(v4)
        with open(os.path.join(out, "%s.v3.bin" % name), "wb") as f:
            f.write(v3)
        rows.append({
            "name": name,
            "retained": c.num_retained,
            "theta": theta_of(v3),
            "estimate": repr(c.get_estimate()),
        })
    return rows


def java(out, classpath, rows):
    """Build the same cases in Java and check them against the C++ ones."""
    here = os.path.dirname(os.path.abspath(__file__))
    classes = tempfile.mkdtemp()
    written = tempfile.mkdtemp()
    try:
        subprocess.run(
            ["javac", "-cp", classpath, "-d", classes,
             os.path.join(here, "ThetaV4Fixtures.java")],
            check=True,
        )
        run = subprocess.run(
            ["java", "-cp", classpath + os.pathsep + classes,
             "ThetaV4Fixtures", written],
            check=True, capture_output=True, text=True,
        )
        theirs = {}
        for line in run.stdout.splitlines():
            if line:
                r = json.loads(line)
                theirs[r.pop("name").removeprefix("java_")] = r
        for r in rows:
            name = r["name"]
            with open(os.path.join(written, "java_%s.v4.bin" % name), "rb") as f:
                java_v4 = f.read()
            with open(os.path.join(out, "%s.v4.bin" % name), "rb") as f:
                assert f.read() == java_v4, "java v4 bytes differ: " + name
            t = theirs[name]
            assert t["retained"] == r["retained"], name
            assert t["theta"] == r["theta"], name
            assert float(t["estimate"]) == float(r["estimate"]), name
            print("java agrees: " + name)
    finally:
        shutil.rmtree(classes)
        shutil.rmtree(written)


def main():
    out = sys.argv[1]
    os.makedirs(out, exist_ok=True)
    rows = cpp(out)
    if len(sys.argv) > 2:
        java(out, sys.argv[2], rows)
    with open(os.path.join(out, "expected.json"), "w") as f:
        json.dump({"sketches": rows}, f, indent=1)
        f.write("\n")
    print("wrote %d cases to %s" % (len(rows), out))


if __name__ == "__main__":
    main()
