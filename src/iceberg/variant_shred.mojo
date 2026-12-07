"""Which variant columns of a data file to shred, and to what shape.

Two table properties ask for shredding (see `iceberg.write`):

* `write.parquet.variant-shredding.<column>` gives a shape for one variant
  column, by its full dotted name: `v` at the top level, `s.inner` in a
  struct, `l.element` as a list element, `m.key` / `m.value` in a map — the
  names `Schema` gives every nested field;
* `write.parquet.shred-variants=true` infers a shape for every other variant
  column from the values each data file gets, the way Iceberg Java's
  `VariantShreddingAnalyzer` (1.12) does, from the file's first
  `write.parquet.variant-inference-buffer-size` rows (100 by default).

An explicit shape wins over inference. `variant_sites` finds every variant
column in a file's arrays, at any depth, with the rows that are actually
there (a row under a null struct or outside every list is not), and
`shred_sites` swaps each one for its shredded copy.

The inference keeps Java's rules:

* the values of a path must all be of one type family — the four integer
  widths are one family, widened to the widest seen, the three decimal
  widths another; everything else, `float` and `double` included, is a
  family of its own. A top-level variant of mixed families is not shredded
  at all; an object field of mixed families stays in the residual `value`
  while its siblings are shredded;
* variant nulls are not counted;
* an object field seen in fewer than 10% of the (non-null) values is left
  out, and an object keeps at most its 300 most frequent fields (ties go to
  the name first in Java's string order). Inside an array each element
  counts, as in Java;
* fields are shredded in Java's string order (UTF-16 code units);
* recursion stops 50 levels down, and an object stops tracking new field
  names once it has 1,000;
* an array is shredded when its elements are; an empty object or array
  shreds nothing.

Where this differs from Java:

* a field whose name is empty is not shredded (parquet.mojo refuses it);
* when the rows are written, parquet.mojo puts an integer of any width that
  fits into the inferred integer column, where Java's writer takes only the
  exact width and leaves narrower ones in `value`;
* Java infers only top-level variant columns; nested ones are inferred here
  too.
"""

from parquet.arrow import (
    AT_BINARY,
    AT_BOOL,
    AT_DATE32,
    AT_FLOAT32,
    AT_FLOAT64,
    AT_INT16,
    AT_INT32,
    AT_INT64,
    AT_INT8,
    AT_LARGE_LIST,
    AT_LIST,
    AT_MAP,
    AT_STRUCT,
    AT_TIME64,
    AT_UTF8,
    TU_MICRO,
    TU_NANO,
    ArrayArena,
    ArrayData,
    ArrowType,
    at_decimal,
    at_fixed,
    at_timestamp,
    bit_fill_valid,
    bit_get,
    bit_set,
)
from parquet.variant import (
    VT_ARRAY,
    VT_BINARY,
    VT_DATE,
    VT_DECIMAL16,
    VT_DECIMAL4,
    VT_DECIMAL8,
    VT_DOUBLE,
    VT_FALSE,
    VT_FLOAT,
    VT_INT16,
    VT_INT32,
    VT_INT64,
    VT_INT8,
    VT_NULL,
    VT_OBJECT,
    VT_STRING,
    VT_TIME_NTZ,
    VT_TIMESTAMP,
    VT_TIMESTAMP_NANOS,
    VT_TIMESTAMP_NTZ,
    VT_TIMESTAMP_NTZ_NANOS,
    VT_TRUE,
    VT_UUID,
    Variant,
)
from parquet.variant_arrow import is_variant, variant_bytes_at
from parquet.variant_shred import VariantShredding, shred_variant

from .schema import Schema

comptime MIN_FIELD_FREQUENCY = 0.10
"""An object field seen in fewer of the values than this is not shredded."""
comptime MAX_SHREDDED_FIELDS = 300
"""At most this many fields of one object are shredded."""
comptime MAX_SHREDDING_DEPTH = 50
"""Inference does not look further down than this."""
comptime MAX_INTERMEDIATE_FIELDS = 1000
"""An object stops tracking new field names once it has this many."""
comptime DEFAULT_INFERENCE_ROWS = 100
"""Rows of each data file the shape is inferred from: Java's
`write.parquet.variant-inference-buffer-size` default."""

comptime _OBJECT_SLOT = 21
comptime _ARRAY_SLOT = 22
comptime _SLOTS = 23


def _slot(type_id: Int) -> Int:
    """Where a value of `type_id` is counted: `false` with `true`, as one
    boolean type."""
    if type_id == VT_FALSE:
        return VT_TRUE
    if type_id == VT_OBJECT:
        return _OBJECT_SLOT
    if type_id == VT_ARRAY:
        return _ARRAY_SLOT
    return type_id


def _family(slot: Int) -> Int:
    """0 for the integers, 1 for the decimals, -1 for a type that widens to
    nothing else. Within a family a larger `VT_*` id is the wider type."""
    if slot >= VT_INT8 and slot <= VT_INT64:
        return 0
    if slot >= VT_DECIMAL4 and slot <= VT_DECIMAL16:
        return 1
    return -1


def _utf16(s: String) -> List[UInt16]:
    var out = List[UInt16]()
    for cp in s.codepoints():
        var c = Int(cp.to_u32())
        if c >= 0x10000:
            c -= 0x10000
            out.append(UInt16(0xD800 + (c >> 10)))
            out.append(UInt16(0xDC00 + (c & 0x3FF)))
        else:
            out.append(UInt16(c))
    return out^


def java_string_less(a: String, b: String) -> Bool:
    """`a.compareTo(b) < 0` in Java: UTF-16 code units, which put a
    character beyond the BMP before U+E000..U+FFFF where UTF-8 bytes do
    not."""
    var x = _utf16(a)
    var y = _utf16(b)
    var n = min(len(x), len(y))
    for k in range(n):
        if x[k] != y[k]:
            return x[k] < y[k]
    return len(x) < len(y)


def _digits(v: Int128) -> Int:
    """`BigDecimal.precision()` of an unscaled value: its decimal digits, 1
    for zero."""
    var m = -v if v < 0 else v
    var n = 1
    var lim = Int128(10)
    while lim <= m and n < 39:
        lim *= 10
        n += 1
    return n


struct _PathNode(Copyable, Movable):
    """What was seen at one path: the type counts, and the object fields or
    array element below it."""

    var name: String
    var names: List[String]
    """Object field names in the order first seen."""
    var kids: List[Int]
    """Their nodes, by position in `names`."""
    var index: Dict[String, Int]
    """Position in `names` by name."""
    var element: Int
    """The array element node, or -1."""
    var counts: List[Int]
    """Values seen per `_slot`."""
    var observed: Int
    var max_scale: Int
    var max_int_digits: Int

    def __init__(out self, var name: String):
        self.name = name^
        self.names = List[String]()
        self.kids = List[Int]()
        self.index = Dict[String, Int]()
        self.element = -1
        self.counts = List[Int](length=_SLOTS, fill=0)
        self.observed = 0
        self.max_scale = 0
        self.max_int_digits = 0


struct ShapeInference(Movable):
    """Feed it values with `add`, then ask for the `shape`."""

    var nodes: List[_PathNode]

    def __init__(out self):
        self.nodes = [_PathNode(String(""))]

    def add[mo: ImmOrigin, vo: ImmOrigin](mut self, v: Variant[mo, vo]) raises:
        self._traverse(0, v, 0)

    def _traverse[
        mo: ImmOrigin, vo: ImmOrigin
    ](mut self, node: Int, v: Variant[mo, vo], depth: Int) raises:
        var t = v.type_id()
        if t == VT_NULL:
            return
        self._observe(node, v, t)
        if depth >= MAX_SHREDDING_DEPTH:
            return
        if t == VT_OBJECT:
            for i in range(v.num_elements()):
                var name = v.field_name(i)
                var child: Int
                var at = self.nodes[node].index.get(name)
                if at:
                    child = self.nodes[node].kids[at.value()]
                else:
                    if len(self.nodes[node].names) >= MAX_INTERMEDIATE_FIELDS:
                        continue
                    child = len(self.nodes)
                    self.nodes.append(_PathNode(name.copy()))
                    self.nodes[node].index[name.copy()] = len(
                        self.nodes[node].names
                    )
                    self.nodes[node].names.append(name.copy())
                    self.nodes[node].kids.append(child)
                self._traverse(child, v.field_at(i), depth + 1)
        elif t == VT_ARRAY:
            if self.nodes[node].element < 0:
                self.nodes[node].element = len(self.nodes)
                self.nodes.append(_PathNode(String("")))
            var e = self.nodes[node].element
            for i in range(v.num_elements()):
                self._traverse(e, v.element(i), depth + 1)

    def _observe[
        mo: ImmOrigin, vo: ImmOrigin
    ](mut self, node: Int, v: Variant[mo, vo], t: Int) raises:
        self.nodes[node].observed += 1
        self.nodes[node].counts[_slot(t)] += 1
        if t == VT_DECIMAL4 or t == VT_DECIMAL8 or t == VT_DECIMAL16:
            var scale = v.decimal_scale()
            var int_digits = _digits(v.decimal_unscaled()) - scale
            if int_digits > self.nodes[node].max_int_digits:
                self.nodes[node].max_int_digits = int_digits
            if scale > self.nodes[node].max_scale:
                self.nodes[node].max_scale = scale

    def _admitted(self, node: Int) -> Int:
        """The one type family every value seen at `node` is in, as its
        widest `_slot`; -1 for mixed families or nothing seen."""
        var got = -1
        for s in range(_SLOTS):
            if self.nodes[node].counts[s] == 0:
                continue
            if got < 0 or got == s:
                got = s
                continue
            var f = _family(got)
            if f < 0 or f != _family(s):
                return -1
            got = max(got, s)
        return got

    def _prune(mut self, node: Int, total: Int):
        if len(self.nodes[node].names) == 0 and self.nodes[node].element < 0:
            return
        var keep = List[Int]()
        for p in range(len(self.nodes[node].names)):
            var c = self.nodes[node].kids[p]
            var share = Float64(self.nodes[c].observed) / Float64(total)
            if not (share < MIN_FIELD_FREQUENCY):
                keep.append(p)
        if len(keep) > MAX_SHREDDED_FIELDS:
            # Most observed first, then Java's string order.
            for i in range(1, len(keep)):
                var j = i
                while j > 0 and self._before(node, keep[j], keep[j - 1]):
                    var tmp = keep[j]
                    keep[j] = keep[j - 1]
                    keep[j - 1] = tmp
                    j -= 1
            keep.resize(MAX_SHREDDED_FIELDS, 0)
        var names = List[String]()
        var kids = List[Int]()
        var index = Dict[String, Int]()
        for p in keep:
            index[self.nodes[node].names[p].copy()] = len(names)
            names.append(self.nodes[node].names[p].copy())
            kids.append(self.nodes[node].kids[p])
        self.nodes[node].names = names^
        self.nodes[node].kids = kids.copy()
        self.nodes[node].index = index^
        for c in kids:
            self._prune(c, total)
        if self.nodes[node].element >= 0:
            self._prune(self.nodes[node].element, total)

    def _before(self, node: Int, p: Int, q: Int) -> Bool:
        var a = self.nodes[self.nodes[node].kids[p]].observed
        var b = self.nodes[self.nodes[node].kids[q]].observed
        if a != b:
            return a > b
        return java_string_less(
            self.nodes[node].names[p], self.nodes[node].names[q]
        )

    def _primitive(self, node: Int, slot: Int) -> Optional[ArrowType]:
        if slot == VT_TRUE:
            return ArrowType(AT_BOOL)
        if slot == VT_INT8:
            return ArrowType(AT_INT8)
        if slot == VT_INT16:
            return ArrowType(AT_INT16)
        if slot == VT_INT32:
            return ArrowType(AT_INT32)
        if slot == VT_INT64:
            return ArrowType(AT_INT64)
        if slot == VT_FLOAT:
            return ArrowType(AT_FLOAT32)
        if slot == VT_DOUBLE:
            return ArrowType(AT_FLOAT64)
        if slot == VT_STRING:
            return ArrowType(AT_UTF8)
        if slot == VT_BINARY:
            return ArrowType(AT_BINARY)
        if slot == VT_DATE:
            return ArrowType(AT_DATE32)
        if slot == VT_TIME_NTZ:
            var t = ArrowType(AT_TIME64)
            t.unit = TU_MICRO
            return t^
        if slot == VT_TIMESTAMP:
            return at_timestamp(TU_MICRO, String("UTC"))
        if slot == VT_TIMESTAMP_NTZ:
            return at_timestamp(TU_MICRO, String(""))
        if slot == VT_TIMESTAMP_NANOS:
            return at_timestamp(TU_NANO, String("UTC"))
        if slot == VT_TIMESTAMP_NTZ_NANOS:
            return at_timestamp(TU_NANO, String(""))
        if slot == VT_UUID:
            var t = at_fixed(16)
            t.extension = String("arrow.uuid")
            return t^
        if _family(slot) == 1:
            ref n = self.nodes[node]
            var precision = min(n.max_int_digits + n.max_scale, 38)
            var scale = min(n.max_scale, max(0, 38 - n.max_int_digits))
            return at_decimal(precision, scale)
        return None

    def _build(self, node: Int, slot: Int) raises -> Optional[VariantShredding]:
        if slot == _ARRAY_SLOT:
            var e = self.nodes[node].element
            if e < 0:
                return None
            var et = self._admitted(e)
            if et < 0:
                return None
            var inner = self._build(e, et)
            if not inner:
                return None
            return VariantShredding.array(inner.value())
        if slot == _OBJECT_SLOT:
            ref n = self.nodes[node]
            var order = List[Int]()
            for p in range(len(n.names)):
                order.append(p)
            for i in range(1, len(order)):
                var j = i
                while j > 0 and java_string_less(
                    n.names[order[j]], n.names[order[j - 1]]
                ):
                    var tmp = order[j]
                    order[j] = order[j - 1]
                    order[j - 1] = tmp
                    j -= 1
            var names = List[String]()
            var fields = List[VariantShredding]()
            for p in order:
                if n.names[p].byte_length() == 0:
                    continue
                var c = n.kids[p]
                var ct = self._admitted(c)
                if ct < 0:
                    continue
                var f = self._build(c, ct)
                if not f:
                    continue
                names.append(n.names[p].copy())
                fields.append(f.value().copy())
            if len(names) == 0:
                return None
            return VariantShredding.object(names, fields)
        var t = self._primitive(node, slot)
        if not t:
            return None
        return VariantShredding.primitive(t.value().copy())

    def shape(mut self) raises -> Optional[VariantShredding]:
        """The shape for the values added, or None when nothing should be
        shredded."""
        var t = self._admitted(0)
        if t < 0:
            return None
        self._prune(0, self.nodes[0].observed)
        return self._build(0, t)


def infer_variant_shredding(
    arena: ArrayArena, node: Int, rows: List[Bool]
) raises -> Optional[VariantShredding]:
    """The shape Java's inference picks for the rows of unshredded variant
    column `node` that `rows` marks; None when it would not shred."""
    var inference = ShapeInference()
    for r in range(arena.nodes[node].length):
        if r >= len(rows) or not rows[r]:
            continue
        var got = variant_bytes_at(arena, node, r)
        if not got:
            continue
        ref pair = got.value()
        inference.add(Variant(Span(pair[0]), Span(pair[1])))
    return inference.shape()


# ── where the variant columns are ───────────────────────────────────────────
@fieldwise_init
struct VariantSite(Copyable, Movable):
    """One variant column among a file's arrays."""

    var node: Int
    var field_id: Int
    var parent: Int
    """The array holding it, or -1 for a top-level column."""
    var slot: Int
    """Its position among the parent's children, or among the roots."""
    var live: List[Bool]
    """Rows that are there: not under a null struct, list or map."""
    var sample: List[Bool]
    """Live rows that come from the file's first rows, which a shape is
    inferred from."""


def _valid(a: ArrayData, r: Int) -> Bool:
    """Row `r` is not null. No bitmap, or a null count of zero, means no
    nulls: a map's entries struct may carry a bitmap that was never set."""
    if len(a.validity) == 0 or a.null_count == 0:
        return True
    return bit_get(Span(a.validity), r)


def _walk(
    arena: ArrayArena,
    node: Int,
    parent: Int,
    slot: Int,
    live: List[Bool],
    sample: List[Bool],
    schema: Schema,
    mut out: List[VariantSite],
    depth: Int,
):
    if depth > 256:
        return
    ref a = arena.nodes[node]
    if is_variant(a):
        var fid = Int(a.field_id)
        if fid < 0:
            return
        var k = schema.find_index(fid)
        if k >= 0 and schema.store.is_variant(schema.flat[k].type):
            out.append(
                VariantSite(node, fid, parent, slot, live.copy(), sample.copy())
            )
        return
    var kind = a.type.id
    if kind == AT_STRUCT:
        var kl = List[Bool](length=a.length, fill=False)
        var ks = List[Bool](length=a.length, fill=False)
        for r in range(min(a.length, len(live))):
            kl[r] = live[r] and _valid(a, r)
            ks[r] = kl[r] and sample[r]
        for c in range(len(a.children)):
            _walk(
                arena,
                a.children[c],
                node,
                c,
                kl,
                ks,
                schema,
                out,
                depth + 1,
            )
        return
    if (kind == AT_LIST or kind == AT_LARGE_LIST or kind == AT_MAP) and len(
        a.children
    ) == 1:
        var child = a.children[0]
        var n = arena.nodes[child].length
        var kl = List[Bool](length=n, fill=False)
        var ks = List[Bool](length=n, fill=False)
        for r in range(min(a.length, len(live))):
            if not live[r] or not _valid(a, r):
                continue
            var lo: Int
            var hi: Int
            if kind == AT_LARGE_LIST:
                if r + 1 >= len(a.large_offsets):
                    continue
                lo = Int(a.large_offsets[r])
                hi = Int(a.large_offsets[r + 1])
            else:
                if r + 1 >= len(a.offsets):
                    continue
                lo = Int(a.offsets[r])
                hi = Int(a.offsets[r + 1])
            for j in range(max(lo, 0), min(hi, n)):
                kl[j] = True
                ks[j] = sample[r]
        _walk(arena, child, node, 0, kl, ks, schema, out, depth + 1)


def variant_sites(
    arena: ArrayArena, roots: List[Int], schema: Schema, sample_rows: Int
) -> List[VariantSite]:
    """Every variant column of `schema` among the arrays at `roots`, in a
    fixed order: the same arrays copied elsewhere give the same list."""
    var out = List[VariantSite]()
    for k in range(len(roots)):
        var n = arena.nodes[roots[k]].length
        var live = List[Bool](length=n, fill=True)
        var sample = List[Bool](length=n, fill=False)
        for r in range(min(n, sample_rows)):
            sample[r] = True
        _walk(arena, roots[k], -1, k, live, sample, schema, out, 0)
    return out^


def shred_sites(
    mut arena: ArrayArena,
    mut roots: List[Int],
    sites: List[VariantSite],
    shapes: List[Optional[VariantShredding]],
) raises:
    """Replace each site that has a shape with its shredded copy. A row that
    is not there (under a null parent) is made null first, since what it
    holds is never read and need not be a valid variant."""
    for k in range(len(sites)):
        if not shapes[k]:
            continue
        ref site = sites[k]
        var node = site.node
        for r in range(arena.nodes[node].length):
            if r < len(site.live) and site.live[r]:
                continue
            if not _valid(arena.nodes[node], r):
                continue
            if len(arena.nodes[node].validity) == 0:
                bit_fill_valid(
                    arena.nodes[node].validity, arena.nodes[node].length
                )
            bit_set(arena.nodes[node].validity, r, False)
            arena.nodes[node].null_count += 1
        var shredded = shred_variant(arena, node, shapes[k].value())
        if site.parent < 0:
            roots[site.slot] = shredded
        else:
            arena.nodes[site.parent].children[site.slot] = shredded
