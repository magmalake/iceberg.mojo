"""The v3 `variant` type: where it may appear, and its Arrow column.

The spec calls `variant` neither a primitive nor a nested type. In
`iceberg.types` it is a primitive kind (`P_VARIANT`), because its schema
spelling is a bare string, but every column of it is a *tree* on the Arrow
side — what parquet.mojo reads a Parquet `VARIANT` group as and what its
writer takes: a struct carrying the extension `arrow.parquet.variant`, with
a binary `metadata` and a binary `value`. The `metadata` and `value` children
have no field ids; the spec addresses them by name.

parquet.mojo does the work that needs the encoding: it unshreds a shredded
column on read, validates every value on write, and its `VariantBuilder`
turns JSON into a `(metadata, value)` pair. This module only shapes columns
for the scan and write paths (`iceberg.nested` calls it for every variant it
meets, at any depth) and checks the rules the spec sets on where a variant
may go:

* only in a format version 3 (or later) table;
* never as an identifier field, a partition source or a sort-order source,
  since it is not a primitive (Java refuses all three the same way);
* never compared by a predicate (`iceberg.expressions` refuses those).

A variant may be a map key or value, a list element or a struct field, as
the spec allows any type there.
"""

from parquet import RecordBatch
from parquet.arrow import (
    AT_BINARY,
    AT_BOOL,
    AT_DATE32,
    AT_FLOAT32,
    AT_FLOAT64,
    AT_INT32,
    AT_INT64,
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
    bit_set,
)
from parquet.variant import VARIANT_EXTENSION, Variant, variant_from_json
from parquet.variant_arrow import (
    child_named,
    variant_bytes_at,
    variant_json_at,
)
from parquet.variant_shred import VariantShredding

from .kernels import cast_array
from .schema import Schema
from .transforms import PartitionSpec, SortOrder

comptime METADATA_NAME = String("metadata")
comptime VALUE_NAME = String("value")
comptime MIN_VARIANT_FORMAT_VERSION = 3


def variant_arrow_type() -> ArrowType:
    """A struct carrying the `arrow.parquet.variant` extension."""
    var t = ArrowType(AT_STRUCT)
    t.extension = String(VARIANT_EXTENSION)
    return t^


# ── where a variant may appear ──────────────────────────────────────────────
def _is_variant_field(schema: Schema, id: Int) -> Bool:
    var k = schema.find_index(id)
    return k >= 0 and schema.store.is_variant(schema.flat[k].type)


def check_variant_rules(
    schema: Schema,
    format_version: Int,
    spec: PartitionSpec,
    orders: List[SortOrder],
) raises:
    """Raise unless `schema` (with `spec` and `orders`) keeps the spec's
    rules for `variant`: v3 tables only, and never an identifier field, a
    partition source or a sort source."""
    for k in range(len(schema.flat)):
        ref f = schema.flat[k]
        if not schema.store.is_variant(f.type):
            continue
        if format_version < MIN_VARIANT_FORMAT_VERSION:
            raise Error(
                "iceberg: invalid type for '"
                + f.name
                + "': variant is not supported until format version "
                + String(MIN_VARIANT_FORMAT_VERSION)
                + ", and this table is version "
                + String(format_version)
            )
    for k in range(len(schema.identifier_field_ids)):
        var id = schema.identifier_field_ids[k]
        if _is_variant_field(schema, id):
            raise Error(
                "iceberg: '"
                + schema.name_of(id)
                + "' cannot be an identifier field: a variant is not a"
                " primitive"
            )
    for k in range(len(spec.fields)):
        ref pf = spec.fields[k]
        if _is_variant_field(schema, pf.source_id):
            raise Error(
                "iceberg: cannot partition by '"
                + schema.name_of(pf.source_id)
                + "': a variant is not a primitive"
            )
        for j in range(len(pf.source_ids)):
            if _is_variant_field(schema, pf.source_ids[j]):
                raise Error(
                    "iceberg: cannot partition by '"
                    + schema.name_of(pf.source_ids[j])
                    + "': a variant is not a primitive"
                )
    for k in range(len(orders)):
        for j in range(len(orders[k].fields)):
            ref sf = orders[k].fields[j]
            var ids = sf.source_ids.copy()
            ids.append(sf.source_id)
            for i in range(len(ids)):
                if _is_variant_field(schema, ids[i]):
                    raise Error(
                        "iceberg: cannot sort by '"
                        + schema.name_of(ids[i])
                        + "': a variant is not a primitive"
                    )


# ── the Arrow column ────────────────────────────────────────────────────────
def _binary_child(var name: String, n: Int) -> ArrayData:
    """`n` empty, non-null binary values: a variant child under null rows."""
    var a = ArrayData(ArrowType(AT_BINARY), name^)
    a.nullable = False
    a.length = n
    for _ in range(n + 1):
        a.offsets.append(0)
    return a^


def _variant_header(
    name: String, field_id: Int, nullable: Bool, n: Int
) -> ArrayData:
    var a = ArrayData(variant_arrow_type(), name)
    a.nullable = nullable
    a.field_id = Int32(field_id)
    a.length = n
    return a^


def empty_variant(
    mut dst: ArrayArena, name: String, field_id: Int, nullable: Bool
) -> Int:
    """A zero-row variant column."""
    var m = dst.add(_binary_child(METADATA_NAME, 0))
    var v = dst.add(_binary_child(VALUE_NAME, 0))
    var a = _variant_header(name, field_id, nullable, 0)
    a.children = [m, v]
    return dst.add(a^)


def null_variant(
    mut dst: ArrayArena, name: String, field_id: Int, nullable: Bool, n: Int
) -> Int:
    """`n` null variants — what a file written before the column was added
    reads as. The spec gives a variant no default other than null."""
    var m = dst.add(_binary_child(METADATA_NAME, n))
    var v = dst.add(_binary_child(VALUE_NAME, n))
    var a = _variant_header(name, field_id, nullable, n)
    a.null_count = n
    for _ in range((n + 7) // 8):
        a.validity.append(0)
    a.children = [m, v]
    return dst.add(a^)


def _variant_child(
    src: ArrayArena,
    s: ArrayData,
    node: Int,
    var name: String,
    column: String,
) raises -> ArrayData:
    """The `metadata` or `value` child of a variant struct, as plain
    non-nullable binary with no field id. A null in a row whose variant is
    not null has no meaning in an unshredded column and is refused."""
    var c = child_named(src, node, name)
    if c < 0:
        raise Error(
            "iceberg: variant column '" + column + "' has no '" + name + "'"
        )
    ref a = src.nodes[c]
    if len(a.validity) > 0 and a.null_count > 0:
        for r in range(a.length):
            if s.is_valid(r) and not a.is_valid(r):
                raise Error(
                    "iceberg: variant column '"
                    + column
                    + "' has a null '"
                    + name
                    + "' in row "
                    + String(r)
                )
    var out = cast_array(a.copy(), ArrowType(AT_BINARY), name, -1)
    out.nullable = False
    out.validity.clear()
    out.null_count = 0
    return out^


def cast_variant(
    src: ArrayArena,
    node: Int,
    name: String,
    field_id: Int,
    nullable: Bool,
    mut dst: ArrayArena,
) raises -> Int:
    """A variant column at the table's name and id, into `dst`.

    The source is what parquet.mojo reads (already unshredded) or what a
    caller built with `VariantColumnBuilder` or `NestedBuilder`: a struct of
    `metadata` and `value`, found by name. A shredded struct (one with a
    `typed_value`) is refused, since shredding on write is not supported.
    """
    ref s = src.nodes[node]
    if s.type.id != AT_STRUCT:
        raise Error(
            "iceberg: column '"
            + name
            + "' is a variant in the table schema but "
            + String(s.type)
            + " in the data"
        )
    if child_named(src, node, "typed_value") >= 0:
        raise Error(
            "iceberg: variant column '"
            + name
            + "' is shredded; writing typed_value is not supported —"
            " unshred it first (parquet.variant_arrow.unshred_variant)"
        )
    if len(s.children) != 2:
        raise Error(
            "iceberg: variant column '"
            + name
            + "' must have exactly 'metadata' and 'value' children"
        )
    var m = dst.add(_variant_child(src, s, node, METADATA_NAME, name))
    var v = dst.add(_variant_child(src, s, node, VALUE_NAME, name))
    var a = _variant_header(name, field_id, nullable, s.length)
    a.null_count = s.null_count
    a.validity = s.validity.copy()
    a.children = [m, v]
    return dst.add(a^)


def variant_matches(
    src: ArrayArena, node: Int, name: String, field_id: Int, nullable: Bool
) -> Bool:
    """Is this column exactly what `cast_variant` would make of it?"""
    ref s = src.nodes[node]
    if s.name != name or s.field_id != Int32(field_id):
        return False
    if s.nullable != nullable or s.type.id != AT_STRUCT:
        return False
    if s.type.extension != VARIANT_EXTENSION or len(s.children) != 2:
        return False
    ref m = src.nodes[s.children[0]]
    ref v = src.nodes[s.children[1]]
    return (
        m.name == METADATA_NAME
        and v.name == VALUE_NAME
        and m.type.id == AT_BINARY
        and v.type.id == AT_BINARY
        and not m.nullable
        and not v.nullable
        and m.field_id < 0
        and v.field_id < 0
        and m.null_count == 0
        and v.null_count == 0
    )


def append_variant_json(
    mut arena: ArrayArena, node: Int, text: String, present: Bool
) raises:
    """Append one row to a variant column built by `empty_variant`: the
    JSON `text` encoded by parquet.mojo's `variant_from_json`, or a null
    variant when not `present`."""
    var r = arena.nodes[node].length
    var kids = arena.nodes[node].children.copy()
    if present:
        var pair = variant_from_json(text)
        arena.nodes[kids[0]].values.extend(Span(pair[0]))
        arena.nodes[kids[1]].values.extend(Span(pair[1]))
    else:
        arena.nodes[node].null_count += 1
    bit_set(arena.nodes[node].validity, r, present)
    arena.nodes[node].length = r + 1
    for k in range(len(kids)):
        ref c = arena.nodes[kids[k]]
        # The children are never null; their bitmap is kept full so that
        # `batch.finish_tree` has nothing to pad.
        bit_set(c.validity, r, True)
        c.offsets.append(Int32(len(c.values)))
        c.length = r + 1


def variant_cell_json(arena: ArrayArena, node: Int, row: Int) raises -> String:
    """One variant cell as JSON — the value itself, not a string holding
    it; `null` for a null cell (and for a variant null)."""
    var j = variant_json_at(arena, node, row)
    if not j:
        return String("null")
    return j.value()


# ── reading a cell of a batch back ──────────────────────────────────────────
def variant_at(
    batch: RecordBatch, column: Int, row: Int
) raises -> Optional[Tuple[List[UInt8], List[UInt8]]]:
    """Row `row` of variant column `column` as its encoded `(metadata,
    value)` pair, or None when the cell is null. `parquet.variant.Variant`
    reads the pair."""
    return variant_bytes_at(batch.arena, batch.roots[column], row)


def variant_json(batch: RecordBatch, column: Int, row: Int) raises -> String:
    """Row `row` of variant column `column` as JSON text (`null` when the
    cell is null)."""
    return variant_cell_json(batch.arena, batch.roots[column], row)


# ── shredding shapes ────────────────────────────────────────────────────────
def _shred_primitive(name: String) raises -> ArrowType:
    """The Arrow type a shredded Iceberg primitive is written as."""
    if name == "boolean":
        return ArrowType(AT_BOOL)
    if name == "int":
        return ArrowType(AT_INT32)
    if name == "long":
        return ArrowType(AT_INT64)
    if name == "float":
        return ArrowType(AT_FLOAT32)
    if name == "double":
        return ArrowType(AT_FLOAT64)
    if name == "date":
        return ArrowType(AT_DATE32)
    if name == "time":
        var t = ArrowType(AT_TIME64)
        t.unit = TU_MICRO
        return t^
    if name == "timestamp":
        return at_timestamp(TU_MICRO, String(""))
    if name == "timestamptz":
        return at_timestamp(TU_MICRO, String("UTC"))
    if name == "timestamp_ns":
        return at_timestamp(TU_NANO, String(""))
    if name == "timestamptz_ns":
        return at_timestamp(TU_NANO, String("UTC"))
    if name == "string":
        return ArrowType(AT_UTF8)
    if name == "binary":
        return ArrowType(AT_BINARY)
    if name == "uuid":
        var t = at_fixed(16)
        t.extension = String("arrow.uuid")
        return t^
    raise Error("iceberg: '" + name + "' cannot be shredded from a variant")


struct _ShapeParser[o: ImmOrigin]:
    var text: Span[UInt8, Self.o]
    var pos: Int

    def __init__(out self, text: Span[UInt8, Self.o]):
        self.text = text
        self.pos = 0

    def fail(self, what: String) -> Error:
        return Error(
            "iceberg: variant shredding shape, at byte "
            + String(self.pos)
            + ": "
            + what
        )

    def skip_ws(mut self):
        while self.pos < len(self.text) and (
            self.text[self.pos] == 0x20 or self.text[self.pos] == 0x09
        ):
            self.pos += 1

    def word(mut self) -> String:
        """Up to the next `<`, `>`, `,`, `:`, `(` or `)`, trimmed."""
        self.skip_ws()
        var start = self.pos
        while self.pos < len(self.text):
            var c = self.text[self.pos]
            if (
                c == UInt8(ord("<"))
                or c == UInt8(ord(">"))
                or c == UInt8(ord(","))
                or c == UInt8(ord(":"))
                or c == UInt8(ord("("))
                or c == UInt8(ord(")"))
            ):
                break
            self.pos += 1
        var end = self.pos
        while end > start and (
            self.text[end - 1] == 0x20 or self.text[end - 1] == 0x09
        ):
            end -= 1
        return String(StringSpan(unsafe_from_utf8=self.text[start:end]))

    def expect(mut self, c: StringSpan) raises:
        self.skip_ws()
        if self.pos >= len(self.text) or self.text[self.pos] != c.as_bytes()[0]:
            raise self.fail("expected '" + String(c) + "'")
        self.pos += 1

    def peek(mut self) -> UInt8:
        self.skip_ws()
        if self.pos >= len(self.text):
            return 0
        return self.text[self.pos]

    def shape(mut self, depth: Int) raises -> VariantShredding:
        if depth > 64:
            raise self.fail("nested too deeply")
        var name = self.word()
        if name == "struct":
            self.expect("<")
            var names = List[String]()
            var fields = List[VariantShredding]()
            while True:
                var field = self.word()
                if field.byte_length() == 0:
                    raise self.fail("a field needs a name")
                self.expect(":")
                names.append(field^)
                fields.append(self.shape(depth + 1))
                if self.peek() == UInt8(ord(",")):
                    self.pos += 1
                    continue
                self.expect(">")
                break
            return VariantShredding.object(names, fields)
        if name == "list":
            self.expect("<")
            var element = self.shape(depth + 1)
            self.expect(">")
            return VariantShredding.array(element)
        if name == "decimal":
            self.expect("(")
            var p = self.word()
            self.expect(",")
            var sc = self.word()
            self.expect(")")
            try:
                return VariantShredding.primitive(at_decimal(Int(p), Int(sc)))
            except e:
                raise self.fail(String(e))
        if name.byte_length() == 0:
            raise self.fail("expected a type")
        return VariantShredding.primitive(_shred_primitive(name))


def parse_variant_shredding(text: String) raises -> VariantShredding:
    """A shredding shape spelt with Iceberg's type names:
    `struct<name: type, ...>` for an object's fields, `list<type>` for an
    array's elements, and a primitive — `boolean`, `int`, `long`, `float`,
    `double`, `decimal(P, S)` (P from 19), `date`, `time`, `timestamp`,
    `timestamptz`, `timestamp_ns`, `timestamptz_ns`, `string`, `binary`,
    `uuid`. For example `struct<id: long, tags: list<string>>`. Field names
    cannot contain `<`, `>`, `,`, `:`, `(` or `)`."""
    var p = _ShapeParser(text.as_bytes())
    var out = p.shape(0)
    p.skip_ws()
    if p.pos != len(p.text):
        raise p.fail("trailing characters")
    return out^


# ── manifest bounds ─────────────────────────────────────────────────────────
def _le_at(raw: List[UInt8], at: Int, width: Int) raises -> Int:
    if at + width > len(raw):
        raise Error("iceberg: a variant bound is cut short")
    var v = 0
    for k in range(width):
        v |= Int(raw[at + k]) << (8 * k)
    return v


def split_variant_bound(
    raw: List[UInt8],
) raises -> Tuple[List[UInt8], List[UInt8]]:
    """A variant column's `lower_bounds` or `upper_bounds` entry — the
    metadata of its normalized paths followed by an object of their bounds,
    as the spec serializes them — split into `(metadata, value)`."""
    if len(raw) < 1 or (raw[0] & 0x0F) != 1:
        raise Error("iceberg: a variant bound does not start with metadata")
    var width = Int((raw[0] >> 6) & 3) + 1
    var n = _le_at(raw, 1, width)
    var size = (
        1 + width + (n + 1) * width + _le_at(raw, 1 + width + n * width, width)
    )
    if size > len(raw):
        raise Error("iceberg: a variant bound is cut short")
    var m = List[UInt8](capacity=size)
    var v = List[UInt8](capacity=len(raw) - size)
    for k in range(len(raw)):
        if k < size:
            m.append(raw[k])
        else:
            v.append(raw[k])
    return (m^, v^)


def variant_bound_json(raw: List[UInt8]) raises -> String:
    """A variant column's manifest bound as JSON: an object from normalized
    path (`$['a']['b']`, `$` for the root) to that path's bound."""
    var pair = split_variant_bound(raw)
    return Variant(Span(pair[0]), Span(pair[1])).to_json()
