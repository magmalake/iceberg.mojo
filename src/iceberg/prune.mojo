"""Which row groups of a data file a filter can skip.

Two tests, the cheap one first:

1. **min/max statistics**, from the footer. They decide ranges well, and
   `=` / `in` only when the value falls outside the row group's range, which
   for an id or a UUID it hardly ever does.
2. **what the chunk holds**, for `=` and `in` only: a Parquet bloom filter, or
   the dictionary page when every data page of the chunk is certainly
   dictionary-encoded. Either can prove that a value is *not* there. They cost
   IO, so a chunk is probed only where the statistics left the question open,
   where an absent value would drop the whole row group, and where the probe is
   small next to the row group it might save.

**A wrong prune silently loses rows, so everything here is one-sided.** Only
"certainly absent" counts. An operator other than `=`, `in`, `and`, `or`, a
column found by anything but its field id, a type or promotion whose stored
bytes `stored_forms` cannot name, a filter that is missing, corrupt, empty or
of an unknown kind: each reads as "might match", and the row group is read.
"""

from std.memory import bitcast

from objectstore.ranges import ByteRange
from parquet import ParquetReader, Predicate
from parquet.arrow import (
    AT_BINARY,
    AT_DATE32,
    AT_DECIMAL128,
    AT_FIXED_SIZE_BINARY,
    AT_FLOAT32,
    AT_FLOAT64,
    AT_INT32,
    AT_INT64,
    AT_TIME32,
    AT_TIME64,
    AT_TIMESTAMP,
    AT_UTF8,
    TU_MICRO,
    TU_NANO,
)
from parquet.reader import (
    OP_EQ as OP_EQ_PQ,
    OP_GE as OP_GE_PQ,
    OP_GT as OP_GT_PQ,
    OP_LE as OP_LE_PQ,
    OP_LT as OP_LT_PQ,
    range_can_match,
)
from parquet.schema import LeafColumn
from parquet.stats import SV_NONE, ScalarValue, TypedStats
from parquet.codec import AllCodecs
from thrift import Type

from .expressions import (
    Expr,
    OP_AND,
    OP_EQ,
    OP_FALSE,
    OP_GT,
    OP_GT_EQ,
    OP_IN,
    OP_LT,
    OP_LT_EQ,
    OP_OR,
)
from .types import (
    P_BINARY,
    P_BOOLEAN,
    P_DATE,
    P_DECIMAL,
    P_DOUBLE,
    P_FIXED,
    P_FLOAT,
    P_INT,
    P_LONG,
    P_STRING,
    P_TIME,
    P_TIMESTAMP,
    P_TIMESTAMPTZ,
    P_TIMESTAMPTZ_NS,
    P_TIMESTAMP_NS,
    P_UUID,
)
from .values import Datum


comptime PROBE_MIN_REMOTE_BYTES = 1024 * 1024
"""On object storage the probes cost a round trip of their own, about what
fetching this much takes: a file whose undecided row groups add up to less is
read without probing, unless the probes' bytes came with the footer."""


comptime MAX_DICTIONARY_COMPARISONS = 1 << 24
"""A long `in` list against a large dictionary is not worth comparing: about
what decoding the column would take."""


# ── statistics predicates ───────────────────────────────────────────────────
def predicates_for(
    e: Expr, i: Int, reader: ParquetReader[AllCodecs]
) raises -> List[Predicate]:
    """The conjunction of simple comparisons the Parquet reader can prune on.

    Only the top-level `AND` chain contributes: a disjunction proves nothing
    about a page. `!=` and `not-in` are excluded for the same reason the
    metrics evaluator excludes them — a bound is not a value that occurs.
    """
    var out = List[Predicate]()
    _collect_predicates(e, i, reader, out)
    return out^


def _collect_predicates(
    e: Expr,
    i: Int,
    reader: ParquetReader[AllCodecs],
    mut out: List[Predicate],
) raises:
    if i < 0:
        return
    ref n = e.nodes[i]
    if n.op == OP_AND:
        _collect_predicates(e, n.left, reader, out)
        _collect_predicates(e, n.right, reader, out)
        return
    var op: Int
    if n.op == OP_EQ:
        op = OP_EQ_PQ
    elif n.op == OP_LT:
        op = OP_LT_PQ
    elif n.op == OP_LT_EQ:
        op = OP_LE_PQ
    elif n.op == OP_GT:
        op = OP_GT_PQ
    elif n.op == OP_GT_EQ:
        op = OP_GE_PQ
    else:
        return
    if len(n.lits) == 0:
        return
    # By the leaf's *dotted path*, so a struct field prunes on its own
    # statistics and never on a top-level column that happens to share its
    # name.
    var lf = _leaf_of(reader, n.field_id)
    if lf < 0 or not _same_unit(n.lits[0].kind, reader.schema.leaves[lf]):
        return
    var v = _scalar_of(n.lits[0])
    if v.kind == SV_NONE:
        return
    out.append(Predicate(reader.schema.leaves[lf].dotted(), op, v^))


def _leaf_of(reader: ParquetReader[AllCodecs], field_id: Int) raises -> Int:
    """The file's leaf column with this field id, or -1."""
    if field_id < 0:
        return -1
    var idx = reader.schema.field_by_id(Int32(field_id))
    return -1 if idx < 0 else reader.schema.fields[idx].leaf


def _same_unit(kind: UInt8, lc: LeafColumn) -> Bool:
    """Whether the file counts a date or a time in the literal's unit.

    A statistic is the number as stored. A file in milliseconds (or `INT96`)
    under a microsecond column is rescaled when it is read, so its raw
    statistics cannot be compared with the literal.
    """
    var id = lc.arrow.id
    if kind == P_DATE:
        return id == AT_DATE32
    if kind == P_TIME:
        return id == AT_TIME64 and lc.arrow.unit == TU_MICRO
    if kind == P_TIMESTAMP or kind == P_TIMESTAMPTZ:
        return id == AT_TIMESTAMP and lc.arrow.unit == TU_MICRO
    if kind == P_TIMESTAMP_NS or kind == P_TIMESTAMPTZ_NS:
        return id == AT_TIMESTAMP and lc.arrow.unit == TU_NANO
    return (
        id != AT_DATE32
        and id != AT_TIME32
        and id != AT_TIME64
        and id != AT_TIMESTAMP
    )


def _scalar_of(d: Datum) raises -> ScalarValue:
    if not d.valid:
        return ScalarValue()
    if d.kind == P_BOOLEAN:
        return ScalarValue.of_bool(d.i != 0)
    if d.kind == P_FLOAT or d.kind == P_DOUBLE:
        return ScalarValue.of_float(d.f)
    if d.kind == P_STRING:
        return ScalarValue.of_bytes(d.s.as_bytes())
    if d.kind == P_BINARY or d.kind == P_FIXED or d.kind == P_UUID:
        return ScalarValue.of_bytes(Span(d.b))
    if d.kind == P_DECIMAL:
        return ScalarValue()
    if (
        d.kind == P_INT
        or d.kind == P_LONG
        or d.kind == P_DATE
        or d.kind == P_TIME
        or d.kind == P_TIMESTAMP
        or d.kind == P_TIMESTAMPTZ
        or d.kind == P_TIMESTAMP_NS
        or d.kind == P_TIMESTAMPTZ_NS
    ):
        return ScalarValue.of_int(d.i)
    return ScalarValue()


# ── a literal as the file stores it ─────────────────────────────────────────
def stored_forms(
    d: Datum, lc: LeafColumn
) raises -> Optional[List[List[UInt8]]]:
    """Every byte string that `lc`'s chunks could store for a value equal to
    `d`: what a bloom filter hashes and a dictionary lists (PLAIN bytes,
    without a byte array's length).

    `None` when that cannot be established, and nothing may be concluded.
    An empty list when the column cannot hold such a value at all: a `long`
    beyond an `INT32` file's range.

    | table type | file column |
    |---|---|
    | `int` | `INT32` |
    | `long` | `INT64`, or `INT32` from before a promotion |
    | `float` | `FLOAT` |
    | `double` | `DOUBLE`, or `FLOAT` from before a promotion |
    | `date` | `INT32` date |
    | `time`, `timestamp[tz]` | `INT64` in microseconds |
    | `timestamp[tz]_ns` | `INT64` in nanoseconds |
    | `string`, `binary` | `BYTE_ARRAY` |
    | `uuid`, `fixed[L]` | `FIXED_LEN_BYTE_ARRAY` of that length |
    | `decimal(P, S)` | `INT32`, `INT64` or `FIXED_LEN_BYTE_ARRAY`, same `S` |

    `0.0` and `-0.0` are equal to a filter and different bytes, so a zero has
    both forms. NaNs are equal too and have many: `None`. So are `boolean`,
    other units, `INT96`, and decimals in a `BYTE_ARRAY`, whose width varies.
    """
    if not d.valid or lc.max_rep > 0 or lc.in_variant:
        return None
    var phys = lc.physical
    var id = lc.arrow.id
    var i32 = phys == Type.INT32.value
    var i64 = phys == Type.INT64.value
    var kind = d.kind
    var forms = List[List[UInt8]]()

    if kind == P_INT or kind == P_LONG:
        if i32 and id == AT_INT32:
            if d.i == Int64(Int32(d.i)):
                forms.append(_le(UInt64(d.i), 4))
            return forms^
        if kind == P_LONG and i64 and id == AT_INT64:
            forms.append(_le(UInt64(d.i), 8))
            return forms^
        return None

    if kind == P_DATE:
        if not i32 or not _same_unit(kind, lc):
            return None
        if d.i == Int64(Int32(d.i)):
            forms.append(_le(UInt64(d.i), 4))
        return forms^

    if (
        kind == P_TIME
        or kind == P_TIMESTAMP
        or kind == P_TIMESTAMPTZ
        or kind == P_TIMESTAMP_NS
        or kind == P_TIMESTAMPTZ_NS
    ):
        if not i64 or not _same_unit(kind, lc):
            return None
        forms.append(_le(UInt64(d.i), 8))
        return forms^

    if kind == P_FLOAT or kind == P_DOUBLE:
        if d.f != d.f:
            return None
        if phys == Type.FLOAT.value and id == AT_FLOAT32:
            # The nearest `float`. When it is not the literal exactly nothing
            # matches, but that is for the row filter to say.
            var f = Float32(d.f)
            forms.append(_le(UInt64(bitcast[DType.uint32](f)), 4))
            if f == 0:
                forms.append(_le(UInt64(bitcast[DType.uint32](-f)), 4))
            return forms^
        if kind == P_DOUBLE and phys == Type.DOUBLE.value and id == AT_FLOAT64:
            forms.append(_le(bitcast[DType.uint64](d.f), 8))
            if d.f == 0:
                forms.append(_le(bitcast[DType.uint64](-d.f), 8))
            return forms^
        return None

    if kind == P_STRING or kind == P_BINARY:
        if phys != Type.BYTE_ARRAY.value or (id != AT_UTF8 and id != AT_BINARY):
            return None
        if kind == P_STRING:
            var raw = List[UInt8]()
            raw.extend(d.s.as_bytes())
            forms.append(raw^)
        else:
            forms.append(d.b.copy())
        return forms^

    var fixed = phys == Type.FIXED_LEN_BYTE_ARRAY.value
    if kind == P_UUID or kind == P_FIXED:
        if (
            not fixed
            or id != AT_FIXED_SIZE_BINARY
            or lc.type_length != len(d.b)
            or len(d.b) == 0
        ):
            return None
        forms.append(d.b.copy())
        return forms^

    if kind == P_DECIMAL:
        if (
            id != AT_DECIMAL128
            or lc.arrow.scale != d.scale
            or len(d.b) == 0
            or not (i32 or i64 or fixed)
        ):
            return None
        var width = 4 if i32 else (8 if i64 else lc.type_length)
        if width <= 0:
            return None
        var be = _sign_extended(d.b, width)
        if not be:
            return forms^
        if fixed:
            forms.append(be.value().copy())
        else:
            var le = List[UInt8](capacity=width)
            for k in range(width):
                le.append(be.value()[width - 1 - k])
            forms.append(le^)
        return forms^

    return None


def _le(v: UInt64, width: Int) -> List[UInt8]:
    var out = List[UInt8](capacity=width)
    for k in range(width):
        out.append(UInt8((v >> UInt64(8 * k)) & 0xFF))
    return out^


def _sign_extended(be: List[UInt8], width: Int) -> Optional[List[UInt8]]:
    """A big-endian two's complement number in exactly `width` bytes, or
    `None` if it does not fit."""
    var sign = UInt8(0xFF) if (be[0] & 0x80) != 0 else UInt8(0)
    var extra = len(be) - width
    var out = List[UInt8](capacity=width)
    if extra <= 0:
        for _ in range(-extra):
            out.append(sign)
        out.extend(Span(be))
        return out^
    for k in range(extra):
        if be[k] != sign:
            return None
    if (be[extra] & 0x80) != (sign & 0x80):
        return None
    out.extend(Span(be)[extra:])
    return out^


# ── probes ──────────────────────────────────────────────────────────────────
struct _Term(Copyable, Movable):
    """One `=` or `in` of the filter, resolved against the file."""

    var node: Int
    var leaf: Int
    var values: List[ScalarValue]
    """Each literal as the statistics have it (`SV_NONE`: not comparable)."""
    var forms: List[List[List[UInt8]]]
    """Each literal's `stored_forms`."""

    def __init__(out self, node: Int, leaf: Int):
        self.node = node
        self.leaf = leaf
        self.values = List[ScalarValue]()
        self.forms = List[List[List[UInt8]]]()


@fieldwise_init
struct Probe(Copyable, Movable):
    """One chunk to look into, for the literals of one `=` or `in`."""

    var node: Int
    var leaf: Int
    var bloom: Bool
    """Its bloom filter; else its dictionary."""
    var offset: Int
    var length: Int
    var forms: List[List[UInt8]]
    """All absent: the predicate is false for the whole row group."""


struct GroupProbes(Copyable, Movable):
    """What would settle one row group that min/max left open."""

    var group: Int
    var settled: List[Int]
    """The predicates min/max already showed to be false for it."""
    var probes: List[Probe]

    def __init__(out self, group: Int):
        self.group = group
        self.settled = List[Int]()
        self.probes = List[Probe]()

    def ranges(self) -> List[ByteRange]:
        var out = List[ByteRange]()
        for ref p in self.probes:
            out.append(ByteRange(p.offset, p.length))
        return out^

    def might_match(self, e: Expr, reader: ParquetReader[AllCodecs]) -> Bool:
        """Whether the row group has to be read, once `ranges` are in the
        reader's buffer. A probe that fails for any reason settles nothing."""
        var settled = self.settled.copy()
        for ref p in self.probes:
            var absent = False
            try:
                absent = _all_absent(reader, self.group, p)
            except:
                pass
            if absent:
                settled.append(p.node)
                if not _might(e, e.root, settled):
                    return False
        return True


def _all_absent(
    reader: ParquetReader[AllCodecs], group: Int, p: Probe
) raises -> Bool:
    if p.bloom:
        var got = reader.bloom_filter(group, p.leaf)
        # A filter with no bit set rejects everything. The chunk has values,
        # as far as anyone knows, so the filter was never filled in.
        if not got or got.value().is_empty():
            return False
        for ref form in p.forms:
            if got.value().might_contain_bytes(Span(form)):
                return False
        return True
    var got = reader.dictionary_values(group, p.leaf)
    if not got or got.value().count == 0:
        return False
    ref dict = got.value()
    if dict.count * len(p.forms) > MAX_DICTIONARY_COMPARISONS:
        return False
    for i in range(dict.count):
        var v = dict.value_span(i)
        for ref form in p.forms:
            if _same_bytes(v, Span(form)):
                return False
    return True


def _same_bytes(a: Span[UInt8, _], b: Span[UInt8, _]) -> Bool:
    if len(a) != len(b):
        return False
    for k in range(len(a)):
        if a[k] != b[k]:
            return False
    return True


def _has(l: List[Int], v: Int) -> Bool:
    for x in l:
        if x == v:
            return True
    return False


def _might(e: Expr, i: Int, settled: List[Int]) -> Bool:
    """Could a row satisfy node `i`, when no row satisfies the nodes in
    `settled`? Everything but `and`, `or` and `false` answers yes, `not`
    among them: that no row satisfies its child says nothing against it."""
    if i < 0:
        return True
    ref n = e.nodes[i]
    if n.op == OP_FALSE:
        return False
    if n.op == OP_AND:
        return _might(e, n.left, settled) and _might(e, n.right, settled)
    if n.op == OP_OR:
        return _might(e, n.left, settled) or _might(e, n.right, settled)
    return not _has(settled, i)


def _collect_terms(
    e: Expr, i: Int, reader: ParquetReader[AllCodecs], mut out: List[_Term]
) raises:
    if i < 0:
        return
    ref n = e.nodes[i]
    if n.op == OP_AND or n.op == OP_OR:
        _collect_terms(e, n.left, reader, out)
        _collect_terms(e, n.right, reader, out)
        return
    if (n.op != OP_EQ and n.op != OP_IN) or len(n.lits) == 0:
        return
    var leaf = _leaf_of(reader, n.field_id)
    if leaf < 0:
        return
    var t = _Term(i, leaf)
    for ref d in n.lits:
        var forms = stored_forms(d, reader.schema.leaves[leaf])
        if not forms:
            return
        t.values.append(_scalar_of(d))
        t.forms.append(forms.value().copy())
    out.append(t^)


def _useful(
    e: Expr, i: Int, settled: List[Int], best: List[Int], mut out: List[Int]
):
    """The predicates under node `i` whose probe can help make it false:
    `best` is `settled` and every predicate that has a probe."""
    if _might(e, i, best):
        return
    ref n = e.nodes[i]
    if n.op == OP_AND or n.op == OP_OR:
        _useful(e, n.left, settled, best, out)
        _useful(e, n.right, settled, best, out)
    elif not _has(settled, i):
        out.append(i)


struct ProbePlan(Movable):
    """The row groups min/max left, and what would settle more of them."""

    var groups: List[Int]
    var open: List[GroupProbes]
    """In the order of `groups`, for those that have a useful probe."""

    def __init__(out self):
        self.groups = List[Int]()
        self.open = List[GroupProbes]()


def plan_probes(
    e: Expr,
    reader: ParquetReader[AllCodecs],
    groups: List[Int],
    have_from: Int,
) raises -> ProbePlan:
    """Settles what statistics can of `e`'s `=` and `in` predicates for each
    of `groups`, and names the bloom filters and dictionaries for the rest.

    `have_from` is the file offset from which the caller already holds the
    bytes: a probe there is free. Any other must cost at most half of what
    reading the row group would, or it is left out.
    """
    var plan = ProbePlan()
    var terms = List[_Term]()
    _collect_terms(e, e.root, reader, terms)
    if len(terms) == 0:
        plan.groups = groups.copy()
        return plan^
    for g in groups:
        var gp = GroupProbes(g)
        var probes = List[Probe]()
        var worth = _group_bytes(reader, g) // 2
        for ref t in terms:
            var st: TypedStats
            var bloom = True
            var at: Optional[Tuple[Int, Int]]
            try:
                st = reader.statistics(g, t.leaf)
                at = reader.bloom_filter_range(g, t.leaf)
                if not at:
                    bloom = False
                    at = reader.dictionary_range(g, t.leaf)
            except:
                # A footer that contradicts itself: nothing to go by.
                continue
            var forms = List[List[UInt8]]()
            for k in range(len(t.values)):
                if (
                    st.has_min_max
                    and t.values[k].kind != SV_NONE
                    and not range_can_match(
                        OP_EQ_PQ, st.min, st.max, t.values[k]
                    )
                ):
                    continue
                for ref form in t.forms[k]:
                    forms.append(form.copy())
            if len(forms) == 0:
                gp.settled.append(t.node)
                continue
            if not at:
                continue
            var off = at.value()[0]
            var n = at.value()[1]
            if off < have_from and n > worth:
                continue
            probes.append(Probe(t.node, t.leaf, bloom, off, n, forms^))
        if not _might(e, e.root, gp.settled):
            continue
        plan.groups.append(g)
        var best = gp.settled.copy()
        for ref p in probes:
            best.append(p.node)
        var useful = List[Int]()
        _useful(e, e.root, gp.settled, best, useful)
        for ref p in probes:
            if _has(useful, p.node):
                gp.probes.append(p.copy())
        if len(gp.probes) > 0:
            plan.open.append(gp^)
    return plan^


def _group_bytes(reader: ParquetReader[AllCodecs], g: Int) -> Int:
    """The bytes of the row group's chunks that the projection reads."""
    var total = 0
    ref cols = reader.meta.row_groups[g].columns
    for i in range(len(cols)):
        if i < len(reader._needed) and reader._needed[i] and cols[i].meta_data:
            total += Int(cols[i].meta_data.value().total_compressed_size)
    return total


def group_bytes(
    reader: ParquetReader[AllCodecs], open: List[GroupProbes]
) -> Int:
    """What dropping every one of `open`'s row groups would save."""
    var total = 0
    for ref gp in open:
        total += _group_bytes(reader, gp.group)
    return total


def without(ranges: List[ByteRange], have: List[ByteRange]) -> List[ByteRange]:
    """`ranges` minus the bytes in `have`, in order."""
    var out = ranges.copy()
    for ref h in have:
        var lo = h.offset
        var hi = h.offset + h.length
        var next = List[ByteRange]()
        for ref r in out:
            var a = r.offset
            var b = r.offset + r.length
            if hi <= a or lo >= b:
                next.append(ByteRange(a, r.length))
                continue
            if a < lo:
                next.append(ByteRange(a, lo - a))
            if hi < b:
                next.append(ByteRange(hi, b - hi))
        out = next^
    return out^
