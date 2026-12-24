"""Theta sketches, byte-compatible with Apache DataSketches.

Iceberg keeps a column's number of distinct values (NDV) in a Puffin
`apache-datasketches-theta-v1` blob: a DataSketches *compact* theta sketch,
built with the default seed (9001) over each value's Appendix-D single-value
serialization. Everything here follows the reference libraries
(datasketches-java and datasketches-cpp) bit for bit, because a sketch is only
useful if another engine can union it with its own:

* **Hash.** MurmurHash3 x64 128 of the value's bytes, seeded with the 64-bit
  seed; the sketch keeps the first 64-bit half shifted right by one, so every
  hash is a positive 63-bit integer. A zero hash, an empty input and a hash
  at or above theta are not retained. The seed itself is fingerprinted as the
  low 16 bits of the same hash over its eight little-endian bytes, seeded 0
  (`0x93CC` for 9001), and every non-empty serialized sketch carries it.
* **Update sketch.** `ThetaSketch` is the QuickSelect sketch both libraries
  default to: nominal size k = 2^lg_k (lg_k 12, k 4096), a hash table of 2k
  slots rebuilt once it holds more than 15/16 of them. A rebuild sets theta to
  the (k+1)-th smallest hash and keeps the k below it. The table size the
  reference implementations start from does not change what is retained,
  because nothing is dropped until the table is at its full size; this one
  starts there.
* **Union.** `ThetaUnion` keeps a minimum theta over its inputs and the same
  QuickSelect table, and its result is cut back to k entries (theta becoming
  the (k+1)-th smallest) — `theta_union` / `SetOperation.buildUnion()`.
* **Compact serialization**, serial version 3, little-endian:

      byte 0     preamble longs (1, 2 or 3)
      byte 1     serial version (3)
      byte 2     family (3, compact)
      bytes 3-4  zero (lg_k and lg_arr are not kept in a compact sketch)
      byte 5     flags: 2 read-only, 4 empty, 8 compact, 16 ordered
      bytes 6-7  seed hash
      — 1 preamble long: empty (8 bytes), or exactly one hash (16 bytes)
      — 2: bytes 8-11 the retained count, 12-15 zero, then the hashes
      — 3: the same, then theta at bytes 16-23 (estimation mode), then hashes

  This is what datasketches-cpp writes (and Java reads); the hashes are written
  ascending (the *ordered* flag). Reading also accepts Java's single-item
  flag (32), unordered sketches and an empty sketch with no seed hash.
  Serial versions 1 and 2 (pre-2016) are refused.
* **Compressed compact serialization**, serial version 4, read only: what
  datasketches-cpp's `serialize(compress=true)` and datasketches-java's
  `toByteArrayCompressed()` write for an ordered sketch with at least two
  hashes, or one in estimation mode (anything else stays version 3):

      byte 0     preamble longs (1 exact, 2 estimation mode)
      byte 1     serial version (4)
      byte 2     family (3, compact)
      byte 3     entry bits: the width of every packed delta
      byte 4     entry-count bytes (1-4)
      byte 5     flags, as in version 3
      bytes 6-7  seed hash
      — 2 preamble longs: theta at bytes 8-15
      then the retained count, little-endian in entry-count bytes, then the
      ascending hashes as deltas (the first from 0), each entry-bits wide,
      packed most significant bit first, the last byte zero-padded.

  The Puffin `apache-datasketches-theta-v1` blob is the version 3 form, so
  version 4 is decoded (into the same `CompactThetaSketch`) and never
  written.

The estimate is `retained / (theta / 2^63-1)`, exact (the retained count) while
theta is still at its maximum. The `ndv` property Iceberg writes next to the
sketch is that estimate truncated to an integer, as Java's `(long)` does.
"""

comptime DEFAULT_SEED: UInt64 = 9001
"""The DataSketches default update seed, the one Iceberg's sketches use."""
comptime DEFAULT_LG_K = 12
"""The log2 of the nominal entries: k = 4096, both libraries' default."""
comptime MAX_THETA: UInt64 = 0x7FFFFFFFFFFFFFFF
"""Theta at its maximum (2^63 - 1): the sketch is exact."""

comptime SERIAL_VERSION: UInt8 = 3
comptime SERIAL_VERSION_COMPRESSED: UInt8 = 4
"""The bit-packed compact form DataSketches writes when asked to compress;
read, never written."""
comptime FAMILY_COMPACT: UInt8 = 3
comptime FLAG_BIG_ENDIAN: UInt8 = 1
comptime FLAG_READ_ONLY: UInt8 = 2
comptime FLAG_EMPTY: UInt8 = 4
comptime FLAG_COMPACT: UInt8 = 8
comptime FLAG_ORDERED: UInt8 = 16
comptime FLAG_SINGLE_ITEM: UInt8 = 32

comptime _REBUILD_NUM = 15
comptime _REBUILD_DEN = 16
"""A full-size table is rebuilt once it holds more than 15/16 of its slots."""

comptime _C1: UInt64 = 0x87C37B91114253D5
comptime _C2: UInt64 = 0x4CF5AD432745937F


# ── MurmurHash3 x64 128 ─────────────────────────────────────────────────────
def _rotl64(x: UInt64, r: UInt64) -> UInt64:
    return (x << r) | (x >> (64 - r))


def _fmix64(k_in: UInt64) -> UInt64:
    var k = k_in
    k ^= k >> 33
    k *= 0xFF51AFD7ED558CCD
    k ^= k >> 33
    k *= 0xC4CEB9FE1A85EC53
    k ^= k >> 33
    return k


def _le64(data: Span[UInt8, _], at: Int) -> UInt64:
    var v: UInt64 = 0
    for k in range(8):
        v |= UInt64(data[at + k]) << UInt64(8 * k)
    return v


def murmur3_x64_128(
    data: Span[UInt8, _], seed: UInt64
) -> Tuple[UInt64, UInt64]:
    """MurmurHash3 x64 128 with a 64-bit seed, as DataSketches computes it
    (both halves start at the seed). Returns `(h1, h2)`."""
    var n = len(data)
    var h1 = seed
    var h2 = seed
    var nblocks = n // 16
    for b in range(nblocks):
        var k1 = _le64(data, b * 16)
        var k2 = _le64(data, b * 16 + 8)
        k1 *= _C1
        k1 = _rotl64(k1, 31)
        k1 *= _C2
        h1 ^= k1
        h1 = _rotl64(h1, 27)
        h1 += h2
        h1 = h1 * 5 + 0x52DCE729
        k2 *= _C2
        k2 = _rotl64(k2, 33)
        k2 *= _C1
        h2 ^= k2
        h2 = _rotl64(h2, 31)
        h2 += h1
        h2 = h2 * 5 + 0x38495AB5
    var tail = nblocks * 16
    var rest = n - tail
    var k1: UInt64 = 0
    var k2: UInt64 = 0
    for k in range(8, rest):
        k2 |= UInt64(data[tail + k]) << UInt64(8 * (k - 8))
    for k in range(min(rest, 8)):
        k1 |= UInt64(data[tail + k]) << UInt64(8 * k)
    if rest > 8:
        k2 *= _C2
        k2 = _rotl64(k2, 33)
        k2 *= _C1
        h2 ^= k2
    if rest > 0:
        k1 *= _C1
        k1 = _rotl64(k1, 31)
        k1 *= _C2
        h1 ^= k1
    h1 ^= UInt64(n)
    h2 ^= UInt64(n)
    h1 += h2
    h2 += h1
    h1 = _fmix64(h1)
    h2 = _fmix64(h2)
    h1 += h2
    h2 += h1
    return (h1, h2)


def theta_hash(data: Span[UInt8, _], seed: UInt64 = DEFAULT_SEED) -> UInt64:
    """The 63-bit hash a theta sketch retains for `data`."""
    return murmur3_x64_128(data, seed)[0] >> 1


def seed_hash(seed: UInt64 = DEFAULT_SEED) -> UInt16:
    """The seed's 16-bit fingerprint, written into every non-empty sketch."""
    var b = List[UInt8]()
    for k in range(8):
        b.append(UInt8((seed >> UInt64(8 * k)) & 0xFF))
    var h = murmur3_x64_128(Span(b), 0)[0]
    return UInt16(h & 0xFFFF)


# ── the QuickSelect hash table ──────────────────────────────────────────────
struct ThetaSketch(Copyable, Movable):
    """An updatable theta sketch (QuickSelect, sampling probability 1).

    ```mojo
    var s = ThetaSketch()
    s.update("a".as_bytes())
    var bytes = s.compact().serialize()
    ```
    """

    var lg_k: Int
    var seed: UInt64
    var theta: UInt64
    var empty: Bool
    var count: Int
    var table: List[UInt64]
    """Open addressing, 2k slots, 0 for a free slot (a zero hash is never
    retained, so 0 cannot collide with a real entry)."""

    def __init__(
        out self, lg_k: Int = DEFAULT_LG_K, seed: UInt64 = DEFAULT_SEED
    ):
        self.lg_k = lg_k
        self.seed = seed
        self.theta = MAX_THETA
        self.empty = True
        self.count = 0
        self.table = List[UInt64](length=1 << (lg_k + 1), fill=0)

    def nominal(self) -> Int:
        return 1 << self.lg_k

    def _capacity(self) -> Int:
        return len(self.table) * _REBUILD_NUM // _REBUILD_DEN

    def _insert(mut self, hash: UInt64) -> Bool:
        """Insert unless already present; True when it was new."""
        var mask = len(self.table) - 1
        var i = Int(hash) & mask
        var stride = (Int(hash >> UInt64(self.lg_k + 1)) & mask) | 1
        while True:
            var v = self.table[i]
            if v == 0:
                self.table[i] = hash
                return True
            if v == hash:
                return False
            i = (i + stride) & mask

    def update_hash(mut self, hash: UInt64):
        """Offer a hash already reduced to 63 bits (what `theta_hash` returns).
        """
        self.empty = False
        if hash == 0 or hash >= self.theta:
            return
        if self._insert(hash):
            self.count += 1
            if self.count > self._capacity():
                self._rebuild()

    def update(mut self, data: Span[UInt8, _]):
        """Add one value, given its serialized bytes. Empty input is ignored,
        as DataSketches ignores an empty array, string or buffer."""
        if len(data) == 0:
            return
        self.update_hash(theta_hash(data, self.seed))

    def _rebuild(mut self):
        var values = self.retained()
        var k = self.nominal()
        sort(values)
        self.theta = values[k]
        for i in range(len(self.table)):
            self.table[i] = 0
        self.count = 0
        for i in range(k):
            _ = self._insert(values[i])
            self.count += 1

    def retained(self) -> List[UInt64]:
        """The retained hashes, in table order."""
        var out = List[UInt64](capacity=self.count)
        for i in range(len(self.table)):
            if self.table[i] != 0:
                out.append(self.table[i])
        return out^

    def estimate(self) -> Float64:
        return _estimate(self.empty, self.count, self.theta)

    def compact(self) -> CompactThetaSketch:
        """The ordered compact form: what gets serialized and unioned."""
        var entries = self.retained()
        sort(entries)
        return CompactThetaSketch(
            self.empty, self.theta, seed_hash(self.seed), entries^, True
        )


def _estimate(empty: Bool, count: Int, theta: UInt64) -> Float64:
    if empty:
        return 0.0
    if theta == MAX_THETA:
        return Float64(count)
    return Float64(count) / (Float64(theta) / Float64(MAX_THETA))


# ── the compact sketch ──────────────────────────────────────────────────────
def _put_u64(mut out: List[UInt8], v: UInt64):
    for k in range(8):
        out.append(UInt8((v >> UInt64(8 * k)) & 0xFF))


def _put_u32(mut out: List[UInt8], v: UInt32):
    for k in range(4):
        out.append(UInt8((v >> UInt32(8 * k)) & 0xFF))


@fieldwise_init
struct CompactThetaSketch(Copyable, Movable, Writable):
    """An immutable theta sketch: theta, the retained hashes, and the seed
    fingerprint. What a Puffin `apache-datasketches-theta-v1` blob holds."""

    var empty: Bool
    var theta: UInt64
    var seed_hash: UInt16
    var entries: List[UInt64]
    var ordered: Bool

    def num_retained(self) -> Int:
        return len(self.entries)

    def is_estimation_mode(self) -> Bool:
        return self.theta < MAX_THETA and not self.empty

    def estimate(self) -> Float64:
        return _estimate(self.empty, len(self.entries), self.theta)

    def ndv(self) -> Int64:
        """The estimate as Iceberg's `ndv` property states it: truncated."""
        return Int64(self.estimate())

    def serialize(self) -> List[UInt8]:
        """Serial version 3, as datasketches-cpp writes it (see the module
        doc for the layout)."""
        var single = not self.is_estimation_mode() and len(self.entries) == 1
        var pre: UInt8
        if self.is_estimation_mode():
            pre = 3
        elif self.empty or single:
            pre = 1
        else:
            pre = 2
        var flags = FLAG_READ_ONLY | FLAG_COMPACT
        if self.empty:
            flags |= FLAG_EMPTY
        if self.ordered:
            flags |= FLAG_ORDERED
        var out = List[UInt8](capacity=8 * (Int(pre) + len(self.entries)))
        out.append(pre)
        out.append(SERIAL_VERSION)
        out.append(FAMILY_COMPACT)
        out.append(0)
        out.append(0)
        out.append(flags)
        out.append(UInt8(self.seed_hash & 0xFF))
        out.append(UInt8(self.seed_hash >> 8))
        if self.empty:
            return out^
        if pre >= 2:
            _put_u32(out, UInt32(len(self.entries)))
            _put_u32(out, 0)
        if pre == 3:
            _put_u64(out, self.theta)
        for k in range(len(self.entries)):
            _put_u64(out, self.entries[k])
        return out^

    @staticmethod
    def deserialize(
        data: Span[UInt8, _], seed: UInt64 = DEFAULT_SEED
    ) raises -> Self:
        """Read a compact sketch written by DataSketches (Java or C++) or by
        `serialize`, in serial version 3 or the compressed version 4; checks
        the seed fingerprint against `seed`."""
        if len(data) < 8:
            raise Error("iceberg: theta sketch shorter than its preamble")
        var pre = Int(data[0] & 0x3F)
        var ver = data[1]
        var family = data[2]
        var flags = data[5]
        var sh = UInt16(data[6]) | (UInt16(data[7]) << 8)
        if ver == SERIAL_VERSION_COMPRESSED:
            return Self._deserialize_compressed(data, seed)
        if ver != SERIAL_VERSION:
            raise Error(
                "iceberg: theta sketch serial version "
                + String(Int(ver))
                + " is not supported; only serial versions 3 and 4"
            )
        if family != FAMILY_COMPACT:
            raise Error(
                "iceberg: theta sketch family "
                + String(Int(family))
                + " is not the compact family (3)"
            )
        if (flags & FLAG_BIG_ENDIAN) != 0:
            raise Error("iceberg: big-endian theta sketches are not supported")
        var ordered = (flags & FLAG_ORDERED) != 0
        var expected = seed_hash(seed)
        if (flags & FLAG_EMPTY) != 0 or (pre == 1 and len(data) == 8):
            # Java writes an empty sketch with a zero seed hash.
            return Self(True, MAX_THETA, expected, List[UInt64](), True)
        if sh != expected:
            raise Error(
                "iceberg: theta sketch seed hash "
                + String(Int(sh))
                + " does not match seed "
                + String(seed)
                + " ("
                + String(Int(expected))
                + ")"
            )
        var entries = List[UInt64]()
        if pre == 1:
            if len(data) < 16:
                raise Error("iceberg: truncated single-item theta sketch")
            entries.append(_le64(data, 8))
            return Self(False, MAX_THETA, sh, entries^, True)
        if pre != 2 and pre != 3:
            raise Error(
                "iceberg: theta sketch with "
                + String(pre)
                + " preamble longs is not a compact sketch"
            )
        if len(data) < 8 * pre:
            raise Error("iceberg: truncated theta sketch preamble")
        var count = Int(
            UInt32(data[8])
            | (UInt32(data[9]) << 8)
            | (UInt32(data[10]) << 16)
            | (UInt32(data[11]) << 24)
        )
        var theta = MAX_THETA
        if pre == 3:
            theta = _le64(data, 16)
        var start = 8 * pre
        if len(data) < start + 8 * count:
            raise Error(
                "iceberg: theta sketch claims "
                + String(count)
                + " hashes but holds "
                + String((len(data) - start) // 8)
            )
        entries.reserve(count)
        for k in range(count):
            entries.append(_le64(data, start + 8 * k))
        return Self(False, theta, sh, entries^, ordered)

    @staticmethod
    def _deserialize_compressed(
        data: Span[UInt8, _], seed: UInt64
    ) raises -> Self:
        """Serial version 4 (see the module doc): the preamble, then the
        hashes' ascending deltas bit-packed most significant bit first."""
        var pre = Int(data[0] & 0x3F)
        var entry_bits = Int(data[3])
        var count_bytes = Int(data[4])
        var flags = data[5]
        var sh = UInt16(data[6]) | (UInt16(data[7]) << 8)
        if data[2] != FAMILY_COMPACT:
            raise Error(
                "iceberg: theta sketch family "
                + String(Int(data[2]))
                + " is not the compact family (3)"
            )
        if (flags & FLAG_BIG_ENDIAN) != 0:
            raise Error("iceberg: big-endian theta sketches are not supported")
        var expected = seed_hash(seed)
        if (flags & FLAG_EMPTY) != 0:
            return Self(True, MAX_THETA, expected, List[UInt64](), True)
        if sh != expected:
            raise Error(
                "iceberg: theta sketch seed hash "
                + String(Int(sh))
                + " does not match seed "
                + String(seed)
                + " ("
                + String(Int(expected))
                + ")"
            )
        if pre != 1 and pre != 2:
            raise Error(
                "iceberg: compressed theta sketch with "
                + String(pre)
                + " preamble longs (1 or 2 expected)"
            )
        if entry_bits < 1 or entry_bits > 64:
            raise Error(
                "iceberg: compressed theta sketch with "
                + String(entry_bits)
                + "-bit entries"
            )
        if count_bytes < 1 or count_bytes > 4:
            raise Error(
                "iceberg: compressed theta sketch with a "
                + String(count_bytes)
                + "-byte entry count"
            )
        var at = 8 * pre
        if len(data) < at + count_bytes:
            raise Error("iceberg: truncated compressed theta sketch preamble")
        var theta = MAX_THETA
        if pre == 2:
            theta = _le64(data, 8)
        var count = 0
        for k in range(count_bytes):
            count |= Int(data[at + k]) << (8 * k)
        at += count_bytes
        var packed_bytes = (count * entry_bits + 7) // 8
        if len(data) < at + packed_bytes:
            raise Error(
                "iceberg: compressed theta sketch claims "
                + String(count)
                + " hashes but holds "
                + String((len(data) - at) * 8 // entry_bits)
            )
        var entries = List[UInt64](capacity=count)
        var bit = at * 8
        var previous: UInt64 = 0
        for _ in range(count):
            var delta: UInt64 = 0
            var remaining = entry_bits
            while remaining > 0:
                var offset = bit & 7
                var avail = 8 - offset
                var take = min(avail, remaining)
                var chunk = (UInt64(data[bit >> 3]) >> UInt64(avail - take)) & (
                    (UInt64(1) << UInt64(take)) - 1
                )
                delta = (delta << UInt64(take)) | chunk
                bit += take
                remaining -= take
            previous += delta
            entries.append(previous)
        return Self(False, theta, sh, entries^, True)

    def write_to(self, mut writer: Some[Writer]):
        writer.write(
            "CompactThetaSketch(retained=",
            len(self.entries),
            ", theta=",
            self.theta,
            ", estimate=",
            self.estimate(),
            ")",
        )


# ── union ───────────────────────────────────────────────────────────────────
struct ThetaUnion(Movable):
    """The union of compact sketches, as DataSketches' `theta_union` computes
    it — so a sketch written here can be merged with Spark's or Trino's."""

    var gadget: ThetaSketch
    var union_theta: UInt64
    var seed_hash: UInt16

    def __init__(
        out self, lg_k: Int = DEFAULT_LG_K, seed: UInt64 = DEFAULT_SEED
    ):
        self.gadget = ThetaSketch(lg_k, seed)
        self.union_theta = MAX_THETA
        self.seed_hash = seed_hash(seed)

    def update(mut self, sketch: CompactThetaSketch) raises:
        if sketch.empty:
            return
        if sketch.seed_hash != self.seed_hash:
            raise Error("iceberg: theta union of sketches with different seeds")
        self.gadget.empty = False
        self.union_theta = min(self.union_theta, sketch.theta)
        for k in range(len(sketch.entries)):
            var h = sketch.entries[k]
            if h < self.union_theta and h < self.gadget.theta:
                if h != 0 and self.gadget._insert(h):
                    self.gadget.count += 1
                    if self.gadget.count > self.gadget._capacity():
                        self.gadget._rebuild()
            elif sketch.ordered:
                break
        self.union_theta = min(self.union_theta, self.gadget.theta)

    def result(self) -> CompactThetaSketch:
        if self.gadget.empty:
            return CompactThetaSketch(
                True, MAX_THETA, self.seed_hash, List[UInt64](), True
            )
        var theta = min(self.union_theta, self.gadget.theta)
        var all = self.gadget.retained()
        var entries = List[UInt64](capacity=len(all))
        for k in range(len(all)):
            if all[k] < theta:
                entries.append(all[k])
        sort(entries)
        var k = self.gadget.nominal()
        if len(entries) > k:
            theta = entries[k]
            entries.resize(k, 0)
        return CompactThetaSketch(False, theta, self.seed_hash, entries^, True)


def theta_union(
    a: CompactThetaSketch, b: CompactThetaSketch
) raises -> CompactThetaSketch:
    """The union of two sketches with the default nominal size."""
    var u = ThetaUnion()
    u.update(a)
    u.update(b)
    return u.result()
