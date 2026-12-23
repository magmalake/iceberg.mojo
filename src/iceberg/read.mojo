"""Reading rows: `TableScan.to_table()` and `to_batches()`.

This is the half of a scan that `plan_files()` stops short of. For each
`FileScanTask` it opens the data file through the `FileIO`, decodes it with
[parquet.mojo](https://github.com/magmalake/parquet.mojo), resolves every
projected column **by field id**, applies the deletes the planner associated,
evaluates whatever is left of the filter, and hands back Arrow arrays.

Column projection follows the spec's order exactly. For each projected field
id, in turn:

1. the column with that id in the data file;
2. otherwise, the value from the manifest's partition tuple, when an identity
   partition field is defined on that source column — the "metadata-only Hive
   migration" case;
3. otherwise, the column the table property `schema.name-mapping.default` maps
   that id onto, for files written without field ids at all;
4. otherwise, the field's `initial-default`;
5. otherwise, null.

Schema evolution falls out of that: a renamed column is found by id under its
new name, a column added after the file was written resolves to its default or
null, and a promoted column (`int`->`long`, `float`->`double`, a decimal whose
precision grew) is read at the file's physical width and *cast* to the table's
current type by a columnar kernel.

**Nothing is materialised per cell.** The rows a scan returns are Arrow arrays
throughout: `iceberg.kernels` casts them, builds constant arrays for the
columns a file does not have, and applies deletes and the residual predicate as
one `List[Bool]` per batch followed by a single filter pass per column. A
`Datum` is built only when a caller asks for one — `ScanResult.value`, CSV and
JSON output — or for the handful of predicate shapes no kernel covers, which
`_vector_leaf` names.

Deletes are applied in the order the spec implies. A deletion vector, when one
applies, replaces every position delete file for that data file; otherwise
position delete files are read and their `pos` values collected for this file
path. Equality deletes are matched last, on the columns named by
`equality_ids`, through a hashed lookup over canonically encoded keys, with
`null` equal to `null` as the spec requires. The planner has already scoped
every delete by sequence number and partition.
"""

from std.collections import Dict
from std.ffi import external_call
from std.memory import unsafe_memcpy
from std.sys.info import CompilationTarget

from parquet import (
    ParquetReader,
    RecordBatch,
    footer_only_buffer,
    footer_start_of,
)
from parquet.arrow import (
    AT_BINARY,
    AT_DATE32,
    AT_FLOAT32,
    AT_FLOAT64,
    AT_INT16,
    AT_INT32,
    AT_INT64,
    AT_INT8,
    AT_TIME32,
    AT_TIME64,
    AT_TIMESTAMP,
    AT_UINT16,
    AT_UINT32,
    AT_UINT64,
    AT_UINT8,
    AT_UTF8,
    ArrayArena,
    ArrayData,
    ArrowType,
    bit_get,
)
from parquet_full import AllCodecs

from .expressions import (
    Expr,
    OP_AND,
    OP_EQ,
    OP_FALSE,
    OP_GT,
    OP_GT_EQ,
    OP_IN,
    OP_IS_NAN,
    OP_IS_NULL,
    OP_LT,
    OP_LT_EQ,
    OP_NOT,
    OP_NOT_EQ,
    OP_NOT_IN,
    OP_NOT_NAN,
    OP_NOT_NULL,
    OP_NOT_STARTS_WITH,
    OP_OR,
    OP_STARTS_WITH,
    OP_TRUE,
    bind,
    parse_filter,
)
from objectstore.ranges import ByteRange

from .io import FileIO
from .json import Json, json_quote, parse_json
from .nested import (
    ColumnTree,
    ColumnType,
    cast_column,
    cell_datum,
    cell_json,
    default_tree,
    empty_tree,
    find_struct_path,
    filter_tree,
    concat_tree,
    move_tree_into,
    flatten_leaf,
    subtree_copy,
    take_subtree,
)
from .prune import (
    GroupProbes,
    PROBE_MIN_REMOTE_BYTES,
    group_bytes,
    plan_probes,
    predicates_for,
    without,
)
from .kernels import (
    CMP_BYTES,
    CMP_FLOAT,
    CMP_INT,
    CMP_NONE,
    append_key,
    arrow_type_for,
    bytes_at,
    cast_array,
    compare_class,
    constant_array,
    decimal_le16,
    empty_array,
    extract_datum,
    float_at,
    hash_key,
    int64_array,
    int_at,
    keys_equal,
    sel_and,
    sel_any,
    sel_apply_validity,
    sel_compare,
    sel_count,
    sel_not,
    sel_or,
    sel_uninit,
    value_extent,
)
from .manifest import DataFile
from .puffin import deleted_positions
from .schema import Schema
from .transforms import PartitionSpec, T_IDENTITY
from .types import (
    NestedField,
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
    P_UNKNOWN,
    P_UUID,
    P_VARIANT,
    TK_PRIMITIVE,
    TypeStore,
)
from .values import (
    Datum,
    compare,
    datum_from_json_prim,
)


# ── reserved ids ────────────────────────────────────────────────────────────
comptime FOOTER_PREFETCH = 512 * 1024
"""Bytes read from a data file's end to get its footer in one request; the
Rust and Java readers prefetch the same."""

comptime POS_DELETE_FILE_PATH_ID = 2147483546
comptime POS_DELETE_POS_ID = 2147483545

comptime META_FILE = String("_file")
comptime META_POS = String("_pos")
comptime META_SPEC_ID = String("_spec_id")
comptime META_PARTITION = String("_partition")
comptime META_ROW_ID = String("_row_id")
comptime META_LAST_UPDATED = String("_last_updated_sequence_number")

comptime ROW_ID_FIELD_ID = 2147483540
"""The reserved field id of `_row_id` when a data file stores it (v3 row
lineage): a row an UPDATE or a copy-on-write rewrite moved keeps its id."""
comptime LAST_UPDATED_FIELD_ID = 2147483539
"""The reserved field id of a stored `_last_updated_sequence_number`."""

comptime NAME_MAPPING_PROPERTY = String("schema.name-mapping.default")


def is_metadata_column(name: String) -> Bool:
    return (
        name == META_FILE
        or name == META_POS
        or name == META_SPEC_ID
        or name == META_PARTITION
        or name == META_ROW_ID
        or name == META_LAST_UPDATED
    )


def arrow_type_of(
    kind: UInt8, precision: Int, scale: Int, length: Int
) raises -> ArrowType:
    """The Arrow type an Iceberg primitive is produced at."""
    return arrow_type_for(kind, precision, scale, length)


# ── a scan's rows ───────────────────────────────────────────────────────────
struct ScanColumn(Copyable, Movable):
    """One output column: its name, its Iceberg type, and its Arrow array.

    A primitive column is a single array. A struct, list or map column is a
    whole tree, so the array lives in the column's own `arena` with `root`
    naming it and every child referring to a sibling index — the layout
    parquet.mojo decodes into and `iceberg.nested` operates on. `ctype` is
    the column's Iceberg type, which is what tells a `Datum`, a JSON cell or
    a CSV cell how to read the bytes; it is empty for a metadata column,
    which is always one of a handful of primitives.
    """

    var name: String
    var field_id: Int
    var kind: UInt8
    var precision: Int
    var scale: Int
    var length: Int
    var ctype: ColumnType
    var arena: ArrayArena
    var root: Int

    def __init__(
        out self,
        var name: String,
        field_id: Int,
        kind: UInt8,
        precision: Int,
        scale: Int,
        length: Int,
        var array: ArrayData,
    ):
        self.name = name^
        self.field_id = field_id
        self.kind = kind
        self.precision = precision
        self.scale = scale
        self.length = length
        self.ctype = ColumnType(TypeStore(), -1)
        self.arena = ArrayArena()
        self.root = self.arena.add(array^)

    def __init__(
        out self,
        var name: String,
        field_id: Int,
        kind: UInt8,
        precision: Int,
        scale: Int,
        length: Int,
        var ctype: ColumnType,
        var tree: ColumnTree,
    ):
        self.name = name^
        self.field_id = field_id
        self.kind = kind
        self.precision = precision
        self.scale = scale
        self.length = length
        self.ctype = ctype^
        self.root = tree.root
        self.arena = tree^.take_arena()

    @staticmethod
    def empty(
        var name: String,
        field_id: Int,
        kind: UInt8,
        precision: Int,
        scale: Int,
        length: Int,
    ) raises -> Self:
        var a = empty_array(
            name, field_id, arrow_type_for(kind, precision, scale, length)
        )
        return Self(name^, field_id, kind, precision, scale, length, a^)

    def __init__(out self, *, copy: Self):
        self.name = copy.name.copy()
        self.field_id = copy.field_id
        self.kind = copy.kind
        self.precision = copy.precision
        self.scale = copy.scale
        self.length = copy.length
        self.ctype = copy.ctype.copy()
        self.arena = copy.arena.copy()
        self.root = copy.root

    def __init__(out self, *, deinit move: Self):
        self.name = move.name^
        self.field_id = move.field_id
        self.kind = move.kind
        self.precision = move.precision
        self.scale = move.scale
        self.length = move.length
        self.ctype = move.ctype^
        self.arena = move.arena^
        self.root = move.root

    def array(ref self) -> ref[self.arena.nodes[0]] ArrayData:
        """The column's Arrow array; its children index into `self.arena`."""
        return self.arena.nodes[self.root]

    def is_nested(self) -> Bool:
        return self.ctype.is_nested()

    def num_rows(self) -> Int:
        return self.arena.nodes[self.root].length

    def take_tree(deinit self) -> ColumnTree:
        return ColumnTree(self.arena^, self.root)


struct ScanResult(Copyable, Defaultable, Movable):
    """The rows a scan returned, column-major, as Arrow arrays."""

    var columns: List[ScanColumn]

    def __init__(out self):
        self.columns = []

    def __init__(out self, var columns: List[ScanColumn]):
        self.columns = columns^

    def __init__(out self, *, copy: Self):
        self.columns = copy.columns.copy()

    def __init__(out self, *, deinit move: Self):
        self.columns = move.columns^

    def num_columns(self) -> Int:
        return len(self.columns)

    def num_rows(self) -> Int:
        if len(self.columns) == 0:
            return 0
        return self.columns[0].num_rows()

    def name(self, i: Int) -> String:
        return self.columns[i].name

    def value(self, row: Int, col: Int) raises -> Datum:
        """One cell, typed as the table's current schema says it is.

        This is the only place a `Datum` is built on the read path, and it is
        built on demand. A `Datum` is a tagged *scalar*, so a struct, list or
        map cell arrives as its canonical JSON text — `cell` gives the same
        thing without the `Datum` around it.
        """
        ref c = self.columns[col]
        if c.ctype.type >= 0:
            return cell_datum(c.arena, c.root, c.ctype.store, c.ctype.type, row)
        return _extract(
            c.arena.nodes[c.root], row, c.kind, c.precision, c.scale, c.length
        )

    def cell(self, row: Int, col: Int) raises -> String:
        """One cell as JSON — nested for a struct, list or map."""
        ref c = self.columns[col]
        if c.ctype.type >= 0:
            return cell_json(c.arena, c.root, c.ctype.store, c.ctype.type, row)
        return _extract(
            c.arena.nodes[c.root], row, c.kind, c.precision, c.scale, c.length
        ).to_json()

    def column(
        ref self, i: Int
    ) -> ref[self.columns[0].arena.nodes[0]] ArrayData:
        return self.columns[i].arena.nodes[self.columns[i].root]

    def append(mut self, other: ScanResult) raises:
        """Concatenate another result with the same columns."""
        if len(self.columns) == 0:
            self.columns = other.columns.copy()
            return
        if other.num_rows() == 0:
            return
        if len(self.columns) != len(other.columns):
            raise Error("iceberg: cannot append results with different shapes")
        for k in range(len(self.columns)):
            concat_tree(
                self.columns[k].arena,
                self.columns[k].root,
                other.columns[k].arena,
                other.columns[k].root,
            )

    # ── output ─────────────────────────────────────────────────────────────
    def to_csv(self, header: Bool = True) raises -> String:
        var out = String("")
        if header:
            for c in range(len(self.columns)):
                if c > 0:
                    out += ","
                out += _csv_cell(self.columns[c].name)
            out += "\n"
        for r in range(self.num_rows()):
            for c in range(len(self.columns)):
                if c > 0:
                    out += ","
                var d = self.value(r, c)
                out += "" if not d.valid else _csv_cell(d.repr_())
            out += "\n"
        return out^

    def to_json(self) raises -> String:
        """One JSON object per row, in an array — the Appendix-D encoding."""
        var out = String("[")
        for r in range(self.num_rows()):
            if r > 0:
                out += ","
            out += "{"
            for c in range(len(self.columns)):
                if c > 0:
                    out += ","
                out += json_quote(self.columns[c].name) + ":"
                out += self.cell(r, c)
            out += "}"
        out += "]"
        return out^

    def to_batch(self) raises -> RecordBatch:
        """The same rows as an Arrow `RecordBatch`, ready for `export_c`.

        A nested column brings its whole subtree across, renumbered into the
        batch's arena, so the C Data Interface export of a nested scan is the
        same call as the export of a flat one.
        """
        var batch = RecordBatch()
        batch.num_rows = self.num_rows()
        for c in range(len(self.columns)):
            batch.roots.append(
                subtree_copy(
                    self.columns[c].arena, self.columns[c].root, batch.arena
                )
            )
        return batch^

    def take_batch(deinit self) raises -> RecordBatch:
        """`to_batch`, consuming the result so no buffer is copied."""
        var batch = RecordBatch()
        batch.num_rows = self.num_rows()
        var cols = self.columns^
        var n = len(cols)
        var rev = List[ColumnTree]()
        for _ in range(n):
            rev.append(cols.pop().take_tree())
        for _ in range(n):
            var t = rev.pop()
            batch.roots.append(move_tree_into(t.arena, t.root, batch.arena))
        return batch^


def _csv_cell(s: String) -> String:
    var needs = "," in s or '"' in s or "\n" in s or "\r" in s
    if not needs:
        return s
    var out = String('"')
    var b = s.as_bytes()
    for k in range(len(b)):
        if b[k] == 34:
            out += '""'
        else:
            out += String(StringSpan(unsafe_from_utf8=Span(b)[k : k + 1]))
    out += '"'
    return out^


# ── reading one value out of an Arrow array ─────────────────────────────────
def _int_at(a: ArrayData, i: Int) raises -> Int64:
    return int_at(a, i)


def _float_at(a: ArrayData, i: Int) raises -> Float64:
    return float_at(a, i)


def _bytes_at(a: ArrayData, i: Int) raises -> List[UInt8]:
    return bytes_at(a, i)


def _extract(
    a: ArrayData, i: Int, kind: UInt8, precision: Int, scale: Int, length: Int
) raises -> Datum:
    """One value, typed as the table's current schema says it is."""
    return extract_datum(a, i, kind, precision, scale, length)


def _decimal_le16(d: Datum) -> List[UInt8]:
    return decimal_le16(d)


# ── column plans ────────────────────────────────────────────────────────────
comptime SRC_FILE = 0
comptime SRC_CONSTANT = 1
comptime SRC_POS = 2
comptime SRC_ROW_ID = 3


@fieldwise_init
struct _ColumnPlan(Copyable, Movable):
    var name: String
    var field_id: Int
    var kind: UInt8
    var precision: Int
    var scale: Int
    var length: Int
    var source: Int
    var batch_index: Int
    """Which column of the Parquet batch, for `SRC_FILE`."""
    var constant: Datum
    var field: NestedField
    """The schema field this column projects, whose `type` indexes `read`."""
    var read: ColumnType
    """The type the file's column is cast to: everything this scan must see,
    which is the projection plus whatever the residual still needs."""
    var out: ColumnType
    """The type the caller asked for. Narrower than `read` only when the
    residual reaches a nested field beside the ones being projected."""
    var reproject: Bool
    var nullable: Bool

    def is_nested(self) -> Bool:
        return self.read.is_nested()


@fieldwise_init
struct _LeafPlan(Copyable, Movable):
    """A primitive nested inside a struct, as a filter sees it.

    `a.b > 5` binds to the id of `b`, which is not a column of the batch: it
    is a child of the column `a`. The path is the chain of child positions
    from that column's root, which `nested.flatten_leaf` walks to produce a
    flat array with the parent structs' nulls folded in.
    """

    var field_id: Int
    var slot: Int
    var path: List[Int]
    var kind: UInt8
    var precision: Int
    var scale: Int
    var length: Int


@fieldwise_init
struct NameMapping(Copyable, Defaultable, Movable):
    """`schema.name-mapping.default`: fallback ids for files without them."""

    var names: List[String]
    var ids: List[Int]

    def __init__(out self):
        self.names = []
        self.ids = []

    @staticmethod
    def parse(text: String) raises -> Self:
        var doc = parse_json(text)
        var out = Self()
        out._collect(doc, doc.root, "")
        return out^

    def _collect(mut self, doc: Json, node: Int, prefix: String) raises:
        for k in range(doc.size(node)):
            var e = doc.at(node, k)
            var id = -1
            var fi = doc.get(e, "field-id")
            if fi >= 0 and not doc.is_null(fi):
                id = Int(doc.as_int(fi))
            var names = doc.get(e, "names")
            var first = String("")
            if names >= 0:
                for j in range(doc.size(names)):
                    var n = doc.as_string(doc.at(names, j))
                    var full = n if prefix == "" else prefix + "." + n
                    if id >= 0:
                        self.names.append(full)
                        self.ids.append(id)
                    if j == 0:
                        first = full^
            var kids = doc.get(e, "fields")
            if kids >= 0 and not doc.is_null(kids):
                self._collect(doc, kids, first)

    def id_for(self, name: String) -> Int:
        for k in range(len(self.names)):
            if self.names[k] == name:
                return self.ids[k]
        return -1

    def name_for(self, id: Int) -> String:
        for k in range(len(self.ids)):
            if self.ids[k] == id:
                return self.names[k]
        return String("")


# ── row-level predicate evaluation ──────────────────────────────────────────
def collect_field_ids(e: Expr, i: Int, mut out: List[Int]):
    """Every column the expression touches, by id."""
    if i < 0:
        return
    ref n = e.nodes[i]
    if n.op == OP_AND or n.op == OP_OR:
        collect_field_ids(e, n.left, out)
        collect_field_ids(e, n.right, out)
        return
    if n.op == OP_NOT:
        collect_field_ids(e, n.left, out)
        return
    if n.op == OP_TRUE or n.op == OP_FALSE:
        return
    if n.field_id < 0:
        return
    for k in range(len(out)):
        if out[k] == n.field_id:
            return
    out.append(n.field_id)


def eval_leaf(e: Expr, i: Int, v: Datum) raises -> Bool:
    """One bound leaf predicate against one value.

    A predicate on a null value is false for everything except `is-null` and
    the negations that the planner's `rewrite_not` has already pushed down,
    which is Iceberg's three-valued logic collapsed the way a filter needs it.
    """
    ref n = e.nodes[i]
    if n.op == OP_IS_NULL:
        return not v.valid
    if n.op == OP_NOT_NULL:
        return v.valid
    if n.op == OP_IS_NAN:
        return v.valid and v.is_nan()
    if n.op == OP_NOT_NAN:
        return v.valid and not v.is_nan()
    if not v.valid:
        return False

    if n.op == OP_STARTS_WITH:
        return v.s.startswith(n.lits[0].s)
    if n.op == OP_NOT_STARTS_WITH:
        return not v.s.startswith(n.lits[0].s)
    if n.op == OP_IN or n.op == OP_NOT_IN:
        var found = False
        for k in range(len(n.lits)):
            if compare(v, n.lits[k]) == 0:
                found = True
                break
        return found if n.op == OP_IN else not found

    var c = compare(v, n.lits[0])
    if n.op == OP_EQ:
        return c == 0
    if n.op == OP_NOT_EQ:
        return c != 0
    if n.op == OP_LT:
        return c < 0
    if n.op == OP_LT_EQ:
        return c <= 0
    if n.op == OP_GT:
        return c > 0
    if n.op == OP_GT_EQ:
        return c >= 0
    raise Error("iceberg: cannot evaluate operator " + String(n.op))


def eval_row(e: Expr, i: Int, row: List[Datum], ids: List[Int]) raises -> Bool:
    """Evaluate a *bound* expression against one row.

    `row[k]` is the value of field `ids[k]`.
    """
    if i < 0:
        return True
    ref n = e.nodes[i]
    if n.op == OP_TRUE:
        return True
    if n.op == OP_FALSE:
        return False
    if n.op == OP_AND:
        return eval_row(e, n.left, row, ids) and eval_row(e, n.right, row, ids)
    if n.op == OP_OR:
        return eval_row(e, n.left, row, ids) or eval_row(e, n.right, row, ids)
    if n.op == OP_NOT:
        return not eval_row(e, n.left, row, ids)

    var slot = -1
    for k in range(len(ids)):
        if ids[k] == n.field_id:
            slot = k
            break
    if slot < 0:
        # A predicate on a column that is not being read: it was already
        # applied by the planner, or it cannot be evaluated here.
        return True
    return eval_leaf(e, i, row[slot])


# ── vectorised predicate evaluation ─────────────────────────────────────────
def _cmp_float(x: Float64, y: Float64) -> Int:
    """Iceberg's float order: NaN last, -0.0 == 0.0."""
    var xn = x != x
    var yn = y != y
    if xn and yn:
        return 0
    if xn:
        return 1
    if yn:
        return -1
    if x < y:
        return -1
    return 0 if x == y else 1


@always_inline
def _cmp_span(v: Span[UInt8, _], lit: Span[UInt8, _], m: Int) -> Int:
    """Unsigned lexicographic order of two byte spans."""
    var n = len(v)
    var k = 0
    var upto = n if n < m else m
    while k < upto:
        var x = v[k]
        var y = lit[k]
        if x != y:
            return -1 if x < y else 1
        k += 1
    if n == m:
        return 0
    return -1 if n < m else 1


def _cmp_bytes_at(a: ArrayData, i: Int, lit: List[UInt8]) raises -> Int:
    """Unsigned lexicographic order of element `i` against a literal."""
    var extent = value_extent(a, i)
    var n = extent[1] - extent[0]
    var m = n if n < len(lit) else len(lit)
    for k in range(m):
        var x = a.values[extent[0] + k]
        var y = lit[k]
        if x != y:
            return -1 if x < y else 1
    if n == len(lit):
        return 0
    return -1 if n < len(lit) else 1


def _starts_with_at(a: ArrayData, i: Int, lit: List[UInt8]) raises -> Bool:
    var extent = value_extent(a, i)
    if extent[1] - extent[0] < len(lit):
        return False
    for k in range(len(lit)):
        if a.values[extent[0] + k] != lit[k]:
            return False
    return True


def _literal_bytes(d: Datum) -> List[UInt8]:
    var out = List[UInt8]()
    if d.kind == P_STRING:
        out.extend(d.s.as_bytes())
    else:
        out.extend(Span(d.b))
    return out^


@fieldwise_init
struct _Accept(Copyable, Movable):
    """One comparison operator, resolved out of the row loop.

    A comparison kernel walks a million values; asking `_accept` which
    operator this is for each of them costs more than the comparison. The
    operator decides three booleans once, and the loop reduces to a sign test.
    """

    var lt: Bool
    var eq: Bool
    var gt: Bool

    @staticmethod
    def of(op: UInt8) raises -> Self:
        if op == OP_EQ:
            return Self(False, True, False)
        if op == OP_NOT_EQ:
            return Self(True, False, True)
        if op == OP_LT:
            return Self(True, False, False)
        if op == OP_LT_EQ:
            return Self(True, True, False)
        if op == OP_GT:
            return Self(False, False, True)
        if op == OP_GT_EQ:
            return Self(False, True, True)
        raise Error("iceberg: cannot evaluate operator " + String(op))

    @always_inline
    def takes(self, c: Int) -> Bool:
        return self.lt if c < 0 else (self.eq if c == 0 else self.gt)


def _accept(op: UInt8, c: Int) raises -> Bool:
    if op == OP_EQ:
        return c == 0
    if op == OP_NOT_EQ:
        return c != 0
    if op == OP_LT:
        return c < 0
    if op == OP_LT_EQ:
        return c <= 0
    if op == OP_GT:
        return c > 0
    if op == OP_GT_EQ:
        return c >= 0
    raise Error("iceberg: cannot evaluate operator " + String(op))


def _is_comparison(op: UInt8) -> Bool:
    return (
        op == OP_EQ
        or op == OP_NOT_EQ
        or op == OP_LT
        or op == OP_LT_EQ
        or op == OP_GT
        or op == OP_GT_EQ
    )


def _int_compare_bulk(
    a: ArrayData, lit: Int64, acc: _Accept, n: Int, mut out: List[Bool]
) raises -> Bool:
    """A comparison against an integral literal, sixteen rows at a time.

    Every width widens to `int64` before the comparison rather than narrowing
    the literal to the column's width, which removes the question of what an
    out-of-range literal means: `payment_type > 2**40` is simply false
    everywhere, decided by the same code that decides `payment_type > 2`.

    `AT_UINT64` is read *signed*, which is what the scalar path it replaces
    did; changing that is a semantic fix, not a performance one, and does not
    belong in the same change.

    Returns `False` for a shape with no kernel — `AT_BOOL`, whose values are a
    bitmap rather than a fixed-width buffer — so the caller keeps its scalar
    fallback for it.
    """
    var id = a.type.id
    var vals = Span(a.values)
    if (
        id == AT_INT64
        or id == AT_TIME64
        or id == AT_TIMESTAMP
        or id == AT_UINT64
    ):
        sel_compare[DType.int64, DType.int64](
            vals, n, lit, acc.lt, acc.eq, acc.gt, out
        )
        return True
    if id == AT_INT32 or id == AT_DATE32 or id == AT_TIME32:
        sel_compare[DType.int32, DType.int64](
            vals, n, lit, acc.lt, acc.eq, acc.gt, out
        )
        return True
    if id == AT_UINT32:
        sel_compare[DType.uint32, DType.int64](
            vals, n, lit, acc.lt, acc.eq, acc.gt, out
        )
        return True
    if id == AT_INT16:
        sel_compare[DType.int16, DType.int64](
            vals, n, lit, acc.lt, acc.eq, acc.gt, out
        )
        return True
    if id == AT_UINT16:
        sel_compare[DType.uint16, DType.int64](
            vals, n, lit, acc.lt, acc.eq, acc.gt, out
        )
        return True
    if id == AT_INT8:
        sel_compare[DType.int8, DType.int64](
            vals, n, lit, acc.lt, acc.eq, acc.gt, out
        )
        return True
    if id == AT_UINT8:
        sel_compare[DType.uint8, DType.int64](
            vals, n, lit, acc.lt, acc.eq, acc.gt, out
        )
        return True
    return False


def _vector_leaf(
    e: Expr, i: Int, a: ArrayData, mut out: List[Bool]
) raises -> Bool:
    """Evaluate one leaf predicate over a whole column.

    Returns `False` when no kernel covers this predicate/type pair, which is
    the caller's cue to fall back to `Datum` for that leaf alone. The shapes
    that fall back are: any comparison, `in` or `not-in` on a **decimal**
    column (Arrow stores it as a 16-byte little-endian two's complement, which
    is not orderable by a byte compare), and `starts-with` on anything that is
    not a byte-shaped column.
    """
    ref nd = e.nodes[i]
    var n = a.length
    var no_nulls = len(a.validity) == 0

    if nd.op == OP_IS_NULL:
        for r in range(n):
            out[r] = False if no_nulls else not bit_get(Span(a.validity), r)
        return True
    if nd.op == OP_NOT_NULL:
        for r in range(n):
            out[r] = True if no_nulls else bit_get(Span(a.validity), r)
        return True

    var cls = compare_class(a.type)

    if nd.op == OP_IS_NAN or nd.op == OP_NOT_NAN:
        var want_nan = nd.op == OP_IS_NAN
        for r in range(n):
            var valid = True if no_nulls else bit_get(Span(a.validity), r)
            if not valid:
                out[r] = False
                continue
            if cls != CMP_FLOAT:
                out[r] = not want_nan
                continue
            var v = float_at(a, r)
            out[r] = (v != v) if want_nan else (v == v)
        return True

    if cls == CMP_NONE:
        return False

    if nd.op == OP_STARTS_WITH or nd.op == OP_NOT_STARTS_WITH:
        if cls != CMP_BYTES:
            return False
        var lit = _literal_bytes(nd.lits[0])
        var want = nd.op == OP_STARTS_WITH
        for r in range(n):
            var valid = True if no_nulls else bit_get(Span(a.validity), r)
            if not valid:
                out[r] = False
                continue
            out[r] = _starts_with_at(a, r, lit) == want
        return True

    if nd.op == OP_IN or nd.op == OP_NOT_IN:
        var want = nd.op == OP_IN
        if cls == CMP_INT:
            var vals = List[Int64]()
            for k in range(len(nd.lits)):
                vals.append(nd.lits[k].i)
            for r in range(n):
                var valid = True if no_nulls else bit_get(Span(a.validity), r)
                if not valid:
                    out[r] = False
                    continue
                var v = int_at(a, r)
                var found = False
                for k in range(len(vals)):
                    if vals[k] == v:
                        found = True
                        break
                out[r] = found == want
            return True
        if cls == CMP_FLOAT:
            var fvals = List[Float64]()
            for k in range(len(nd.lits)):
                ref d = nd.lits[k]
                fvals.append(
                    d.f if (
                        d.kind == P_FLOAT or d.kind == P_DOUBLE
                    ) else Float64(d.i)
                )
            for r in range(n):
                var valid = True if no_nulls else bit_get(Span(a.validity), r)
                if not valid:
                    out[r] = False
                    continue
                var v = float_at(a, r)
                var found = False
                for k in range(len(fvals)):
                    if _cmp_float(v, fvals[k]) == 0:
                        found = True
                        break
                out[r] = found == want
            return True
        var bvals = List[List[UInt8]]()
        for k in range(len(nd.lits)):
            bvals.append(_literal_bytes(nd.lits[k]))
        for r in range(n):
            var valid = True if no_nulls else bit_get(Span(a.validity), r)
            if not valid:
                out[r] = False
                continue
            var found = False
            for k in range(len(bvals)):
                if _cmp_bytes_at(a, r, bvals[k]) == 0:
                    found = True
                    break
            out[r] = found == want
        return True

    if not _is_comparison(nd.op):
        return False
    if len(nd.lits) == 0:
        return False

    var acc = _Accept.of(nd.op)

    if cls == CMP_INT:
        var lit = nd.lits[0].i
        if _int_compare_bulk(a, lit, acc, n, out):
            sel_apply_validity(out, Span(a.validity), n)
            return True
        # `AT_BOOL` only: a bit per row, so there is no values buffer to walk.
        for r in range(n):
            var valid = True if no_nulls else bit_get(Span(a.validity), r)
            if not valid:
                out[r] = False
                continue
            var v = int_at(a, r)
            out[r] = acc.takes(0 if v == lit else (-1 if v < lit else 1))
        return True
    if cls == CMP_FLOAT:
        ref d = nd.lits[0]
        var flit = d.f if (
            d.kind == P_FLOAT or d.kind == P_DOUBLE
        ) else Float64(d.i)
        # A NaN literal inverts Iceberg's rule — every number sorts *below* it
        # rather than above — which is the one case the kernel does not model,
        # so it keeps the scalar comparator that already gets it right.
        if flit == flit:
            var vals = Span(a.values)
            if a.type.id == AT_FLOAT64:
                sel_compare[DType.float64, DType.float64](
                    vals, n, flit, acc.lt, acc.eq, acc.gt, out
                )
                sel_apply_validity(out, Span(a.validity), n)
                return True
            if a.type.id == AT_FLOAT32:
                # Widened to `double` before the comparison, so a literal that
                # no `float` represents exactly still compares against the
                # value Iceberg says the column holds.
                sel_compare[DType.float32, DType.float64](
                    vals, n, flit, acc.lt, acc.eq, acc.gt, out
                )
                sel_apply_validity(out, Span(a.validity), n)
                return True
        for r in range(n):
            var valid = True if no_nulls else bit_get(Span(a.validity), r)
            if not valid:
                out[r] = False
                continue
            out[r] = acc.takes(_cmp_float(float_at(a, r), flit))
        return True
    var blit = _literal_bytes(nd.lits[0])
    if a.type.id == AT_UTF8 or a.type.id == AT_BINARY:
        # 32-bit offsets, read directly: `value_extent` per row is a type
        # switch and a tuple for what is two array loads.
        var vals = Span(a.values)
        var lit = Span(blit)
        var m = len(blit)
        for r in range(n):
            if not no_nulls and not bit_get(Span(a.validity), r):
                out[r] = False
                continue
            var lo = Int(a.offsets[r])
            var hi = Int(a.offsets[r + 1])
            out[r] = acc.takes(_cmp_span(vals[lo:hi], lit, m))
        return True
    for r in range(n):
        var valid = True if no_nulls else bit_get(Span(a.validity), r)
        if not valid:
            out[r] = False
            continue
        out[r] = acc.takes(_cmp_bytes_at(a, r, blit))
    return True


def _selection(
    e: Expr,
    i: Int,
    arrays: List[ColumnTree],
    plans: List[_ColumnPlan],
    read_ids: List[Int],
    leaves: List[_LeafPlan],
    leaf_arrays: List[ArrayData],
    n: Int,
) raises -> List[Bool]:
    """A residual predicate as a selection bitmap over one batch."""
    if i < 0:
        return List[Bool](length=n, fill=True)
    ref nd = e.nodes[i]
    if nd.op == OP_TRUE:
        return List[Bool](length=n, fill=True)
    if nd.op == OP_FALSE:
        return List[Bool](length=n, fill=False)
    if nd.op == OP_AND:
        var left = _selection(
            e, nd.left, arrays, plans, read_ids, leaves, leaf_arrays, n
        )
        if not sel_any(left):
            return left^
        var right = _selection(
            e, nd.right, arrays, plans, read_ids, leaves, leaf_arrays, n
        )
        sel_and(left, right)
        return left^
    if nd.op == OP_OR:
        var left = _selection(
            e, nd.left, arrays, plans, read_ids, leaves, leaf_arrays, n
        )
        var right = _selection(
            e, nd.right, arrays, plans, read_ids, leaves, leaf_arrays, n
        )
        sel_or(left, right)
        return left^
    if nd.op == OP_NOT:
        var inner = _selection(
            e, nd.left, arrays, plans, read_ids, leaves, leaf_arrays, n
        )
        sel_not(inner)
        return inner^

    var slot = _index_of(read_ids, nd.field_id)
    if slot < 0:
        # A struct leaf: it came out of a column, not as one.
        for k in range(len(leaves)):
            if leaves[k].field_id != nd.field_id:
                continue
            ref lp = leaves[k]
            var out = sel_uninit(n)
            if _vector_leaf(e, i, leaf_arrays[k], out):
                return out^
            for r in range(n):
                out[r] = eval_leaf(
                    e,
                    i,
                    _extract(
                        leaf_arrays[k],
                        r,
                        lp.kind,
                        lp.precision,
                        lp.scale,
                        lp.length,
                    ),
                )
            return out^
        return List[Bool](length=n, fill=True)

    ref p = plans[slot]
    if p.source != SRC_FILE:
        # A constant column: one evaluation decides the whole batch.
        if p.is_nested():
            var v = eval_leaf(e, i, Datum.none())
            return List[Bool](length=n, fill=v)
        var v = eval_leaf(e, i, p.constant)
        return List[Bool](length=n, fill=v)

    var out = sel_uninit(n)
    ref a = arrays[slot].arena.nodes[arrays[slot].root]
    if _vector_leaf(e, i, a, out):
        return out^
    # No kernel for this shape: fall back to a `Datum` per row, for this
    # column only.
    for r in range(n):
        out[r] = eval_leaf(
            e, i, _extract(a, r, p.kind, p.precision, p.scale, p.length)
        )
    return out^


# ── scan options ────────────────────────────────────────────────────────────
@fieldwise_init
struct ScanOptions(Copyable, Defaultable, Movable):
    """How to read, as opposed to what."""

    var batch_size: Int
    """Rows per output batch. The default is one batch per Parquet row group.

    Chopping a row group into smaller batches costs and saves nothing: the
    decoder materialises the whole row group either way (`ParquetReader._load`
    decodes a column chunk in one go), so a small `batch_size` only multiplies
    the per-batch Arrow assembly, the per-batch selection vector and the
    per-batch concatenation. On the million-row bench table the 8192 this used
    to default to cost 24 ms of pure re-assembly. Set it smaller only when a
    consumer genuinely wants to see rows in smaller pieces.
    """
    var limit: Int
    """Stop after this many rows; -1 for all of them."""
    var verify_crc: Bool
    var prune: Bool
    """Use the residual to drop row groups and pages before decoding."""
    var probe: Bool
    """With `prune`, also look into the bloom filter, or the dictionary, of a
    row group that statistics cannot rule out for an `=` or `in` predicate.
    See `iceberg.prune`. On by default; the rows do not change either way."""
    var lazy: Bool
    """Retained, and no longer read.

    This used to fetch the footer and the row-group extents instead of the
    whole file. A row group holds every column, so on a file of any width
    that is the whole file minus its gaps — which is why it never paid for
    itself. Fetching by *column chunk* does pay, so a scan now does it
    unconditionally and this flag selects nothing. It stays so that a caller
    setting it still compiles."""
    var split_size: Int
    """Target bytes per scan task, or `0` to leave one task per data file.

    A data file records `split_offsets` at write time — the byte offset of
    every row group — so a planner can divide one file into several tasks
    without opening it. Setting this groups those offsets into runs of roughly
    this many bytes and emits a task per run, each carrying the `start` and
    `length` of its byte range.

    Why it matters: without splitting, the unit of parallelism is the file, so
    one 2 GB file is one task and a scan over it runs on a single worker no
    matter how many are free. That is the straggler that decides a query's
    wall clock. With it, the same file becomes as many tasks as it has room
    for, and they distribute like any others.

    Only whole row groups are ever assigned, so a split never lands mid-group
    and no row is read twice or missed. A file whose `split_offsets` the
    writer omitted stays one task, which is the safe reading of "I do not know
    where the boundaries are".

    128 MiB is the usual choice elsewhere; `0` here keeps existing callers
    byte-for-byte unchanged.
    """

    var num_workers: Int
    """How many OS threads a scan may use, in total.

    `1`, the default, reads on the calling thread and is what every existing
    caller gets. `0` means one worker per core. Anything else is that many
    workers.

    This is a budget, not a file count. A scan spends it on two nested axes —
    the planned data files, and the *(row group, leaf)* pairs inside one file
    that `ParquetReader.num_workers` decodes — and `TableScan._worker_split`
    divides it between them: files first, because file scan tasks are
    shared-nothing (each decodes, casts, deletes and filters into its own
    arena), and whatever the plan is too narrow to use is handed to the reader.
    A query that touches one file therefore still uses the whole budget, on row
    groups and columns, instead of the one core the file axis alone could give
    it. The product of the two never exceeds this number.

    Neither axis reorders anything: files merge by task index and row groups
    assemble in file order, so the rows a scan returns and the order they come
    in do not depend on what this is set to. A scan with a `limit` ignores the
    file axis and stays sequential — stopping early is only meaningful in
    order — but still reads each file it does visit with the full budget.
    """

    var files_at_once: Int
    """Data files a sequential scan reads together, `1` for one at a time.

    On object storage a file costs two rounds of requests, its footer and
    then its column chunks, and a scan reading one file after another waits
    through both for every file. Reading this many together fetches their
    footers in one round and their chunks in the next, then decodes them in
    order, so the rows and their order don't change. It holds this many
    files' chunks in memory at once. A scan with a `limit` reads one at a
    time, since it may stop after any file.
    """

    var overlap_io: Bool
    """With one decoding thread, fetch the next `files_at_once` files on a
    second thread while the current ones decode. On by default: the waits
    for object storage then overlap the decoding instead of adding to it, as
    pyarrow's I/O pool does beside its CPU thread."""

    var pipelined_open: Bool
    """Open each of the `files_at_once` files as its own pipeline, footer
    then chunks, on objectstore's evloop futures (`objectstore.aio`), instead
    of in two rounds (every footer, then every file's chunks). A file then
    asks for its chunks as soon as its own footer is in, and a slow footer
    holds up only its own file. On by default; the rows and their order do
    not change either way."""

    def __init__(out self):
        self.overlap_io = True
        self.pipelined_open = True
        self.batch_size = 1 << 20
        self.limit = -1
        self.verify_crc = False
        self.prune = True
        self.probe = True
        self.lazy = False
        self.num_workers = 1
        self.split_size = 0
        self.files_at_once = 8


# ── deletes ─────────────────────────────────────────────────────────────────
def _position_delete_bitmap(
    io: FileIO,
    data_path: String,
    record_count: Int64,
    deletes: List[DataFile],
    options: ScanOptions,
) raises -> List[Bool]:
    """Which positions of this data file are deleted.

    A deletion vector, when one applies, already contains every delete for the
    file — the spec requires a writer adding one to fold in the position
    delete files it replaces — so the older files are skipped, which is also
    what the planner's association guarantees.
    """
    var n = Int(record_count)
    var out = List[Bool](length=n if n > 0 else 0, fill=False)
    var has_vector = False
    for k in range(len(deletes)):
        if deletes[k].is_deletion_vector():
            has_vector = True
            break

    for k in range(len(deletes)):
        ref d = deletes[k]
        if d.is_deletion_vector():
            var positions = deleted_positions(
                io, d.file_path, d.content_offset, d.content_size_in_bytes
            )
            for j in range(len(positions)):
                var p = Int(positions[j])
                if p >= 0 and p < len(out):
                    out[p] = True
            continue
        if has_vector or not d.is_position_delete():
            continue
        _apply_position_delete_file(io, d, data_path, out, options)
    return out^


def _apply_position_delete_file(
    io: FileIO,
    delete_file: DataFile,
    data_path: String,
    mut out: List[Bool],
    options: ScanOptions,
) raises:
    """Read a position delete file and mark the rows it removes.

    The two columns are addressed by the reserved ids the spec assigns them,
    2147483546 (`file_path`) and 2147483545 (`pos`), never by name.
    """
    var data = io.read_all(delete_file.file_path)
    var reader = ParquetReader[AllCodecs](data^)
    reader.batch_size = options.batch_size
    reader.verify_crc = options.verify_crc
    var names = List[String]()
    var path_idx = reader.schema.field_by_id(Int32(POS_DELETE_FILE_PATH_ID))
    var pos_idx = reader.schema.field_by_id(Int32(POS_DELETE_POS_ID))
    if path_idx < 0 or pos_idx < 0:
        # Some writers omit the field ids; the spec fixes the names too.
        path_idx = reader.schema.field_by_name("file_path")
        pos_idx = reader.schema.field_by_name("pos")
    if path_idx < 0 or pos_idx < 0:
        raise Error(
            "iceberg: position delete file '"
            + delete_file.file_path
            + "' has no file_path/pos columns"
        )
    names.append(reader.schema.fields[path_idx].name)
    names.append(reader.schema.fields[pos_idx].name)
    reader.select_columns(names)
    var want = List[UInt8]()
    want.extend(data_path.as_bytes())
    while reader.has_next():
        var batch = reader.read_batch()
        var paths = batch.column(0).copy()
        var positions = batch.column(1).copy()
        for r in range(batch.num_rows):
            if not paths.is_valid(r):
                continue
            if _cmp_bytes_at(paths, r, want) != 0:
                continue
            var at = Int(int_at(positions, r))
            if at >= 0 and at < len(out):
                out[at] = True


struct _EqualityDeletes(Copyable, Defaultable, Movable):
    """One equality delete file's rows, as canonically encoded keys.

    A delete row matches when every delete column is equal, and `null` equals
    `null` — the spec's "a null value in a delete column matches a row if the
    row's value is null". `kernels.append_key` encodes exactly that, so a
    match is a byte comparison behind a hash bucket.
    """

    var ids: List[Int]
    var keys: List[List[UInt8]]
    var buckets: Dict[UInt64, List[Int]]

    def __init__(out self):
        self.ids = []
        self.keys = []
        self.buckets = Dict[UInt64, List[Int]]()

    def __init__(out self, *, copy: Self):
        self.ids = copy.ids.copy()
        self.keys = copy.keys.copy()
        self.buckets = copy.buckets.copy()

    def __init__(out self, *, deinit move: Self):
        self.ids = move.ids^
        self.keys = move.keys^
        self.buckets = move.buckets^

    def add(mut self, var key: List[UInt8]) raises:
        var h = hash_key(key)
        var at = len(self.keys)
        self.keys.append(key^)
        if h in self.buckets:
            self.buckets[h].append(at)
        else:
            self.buckets[h] = [at]

    def contains(self, key: List[UInt8]) raises -> Bool:
        var h = hash_key(key)
        if h not in self.buckets:
            return False
        ref bucket = self.buckets[h]
        for k in range(len(bucket)):
            if keys_equal(self.keys[bucket[k]], key):
                return True
        return False


def _read_equality_deletes(
    io: FileIO,
    deletes: List[DataFile],
    schema: Schema,
    options: ScanOptions,
) raises -> List[_EqualityDeletes]:
    """One `_EqualityDeletes` per delete file, since each names its own
    `equality_ids`."""
    var out = List[_EqualityDeletes]()
    for k in range(len(deletes)):
        ref d = deletes[k]
        if not d.is_equality_delete():
            continue
        if len(d.equality_ids) == 0:
            raise Error(
                "iceberg: equality delete file '"
                + d.file_path
                + "' declares no equality_ids"
            )
        var eq = _EqualityDeletes()
        eq.ids = d.equality_ids.copy()
        var data = io.read_all(d.file_path)
        var reader = ParquetReader[AllCodecs](data^)
        reader.batch_size = options.batch_size
        reader.verify_crc = options.verify_crc
        var names = List[String]()
        var targets = List[ArrowType]()
        for j in range(len(eq.ids)):
            var idx = reader.schema.field_by_id(Int32(eq.ids[j]))
            if idx < 0:
                raise Error(
                    "iceberg: equality delete file is missing column "
                    + String(eq.ids[j])
                )
            names.append(reader.schema.fields[idx].name)
            var f = schema.find_field(eq.ids[j])
            ref t = schema.store.nodes[f.type]
            if t.kind != TK_PRIMITIVE or t.prim == P_VARIANT:
                raise Error(
                    "iceberg: an equality delete cannot match on the nested"
                    " or variant field '"
                    + f.name
                    + "'"
                )
            targets.append(
                arrow_type_for(t.prim, t.precision, t.scale, t.length)
            )
        reader.select_columns(names)
        while reader.has_next():
            var batch = reader.read_batch()
            var cols = List[ArrayData]()
            for c in range(len(eq.ids)):
                cols.append(
                    cast_array(
                        batch.column(c).copy(),
                        targets[c],
                        names[c],
                        eq.ids[c],
                    )
                )
            for r in range(batch.num_rows):
                var key = List[UInt8]()
                for c in range(len(cols)):
                    append_key(key, cols[c], r)
                eq.add(key^)
        out.append(eq^)
    return out^


# ── the data-file reader ────────────────────────────────────────────────────
def _identity_partition_value(
    spec: PartitionSpec, partition: List[Datum], source_id: Int
) -> Datum:
    """The partition value that stands in for a column missing from a file.

    Only an identity transform can supply one: every other transform loses
    information, so it cannot reconstruct the column.
    """
    for k in range(len(spec.fields)):
        if spec.fields[k].transform.kind != T_IDENTITY:
            continue
        if spec.fields[k].source_id != source_id:
            continue
        if k < len(partition):
            return partition[k].copy()
    return Datum.none()


def _partition_json(spec: PartitionSpec, partition: List[Datum]) -> String:
    var out = String("{")
    for k in range(len(spec.fields)):
        if k > 0:
            out += ","
        out += json_quote(spec.fields[k].name) + ":"
        if k < len(partition):
            out += partition[k].to_json()
        else:
            out += "null"
    out += "}"
    return out^


def _column_type(schema: Schema, ids: List[Int]) raises -> ColumnType:
    """The type of the one top-level column `ids` all live under, pruned to
    exactly the fields `ids` selects."""
    var sel = schema.select(ids)
    ref top = sel.store.nodes[sel.root]
    if len(top.fields) != 1:
        raise Error("iceberg: a projection must resolve to one column")
    return ColumnType(sel.store.copy(), top.fields[0].type)


def _column_field(schema: Schema, ids: List[Int]) raises -> NestedField:
    var sel = schema.select(ids)
    ref top = sel.store.nodes[sel.root]
    return top.fields[0].copy()


def _same_ids(a: List[Int], b: List[Int]) -> Bool:
    if len(a) != len(b):
        return False
    for k in range(len(a)):
        if not _contains(b, a[k]):
            return False
    return True


def _take_column_trees(var batch: RecordBatch) raises -> List[ColumnTree]:
    """The batch's columns, moved out of its arena where that is safe.

    parquet.mojo builds a field's children before the field itself, so each
    root closes a contiguous run of arena nodes and the runs come out in
    order — which means every column, nested or not, can be lifted straight
    out instead of copied.
    """
    var n = batch.num_columns()
    var rev = List[ColumnTree]()
    for k in range(n - 1, -1, -1):
        rev.append(take_subtree(batch.arena, batch.roots[k]))
    var out = List[ColumnTree]()
    for _ in range(n):
        out.append(rev.pop())
    return out^


def _filter_column(
    tree: ColumnTree, keep: List[Bool], n_keep: Int
) raises -> ColumnTree:
    var out = ArrayArena()
    var r = filter_tree(tree.arena, tree.root, keep, n_keep, out)
    return ColumnTree(out^, r)


def _split_row_groups(
    data_file: DataFile, start: Int64, length: Int64, n_row_groups: Int
) raises -> List[Int]:
    """The row groups a scan task's byte range owns, or empty for "all".

    `split_offsets[i]` is the file offset of row group `i`, so a task covering
    [start, start+length) takes exactly the groups whose offset falls inside
    it. Assigning a group by its *start* is what makes a split a partition:
    every group belongs to one task, so no row is read twice and none is
    skipped.

    Empty means the whole file — an unsplit task, a writer that recorded no
    offsets, or any direct caller — and is deliberately not the same as "no
    groups": a task that owned nothing would return no rows, which is a
    different statement.
    """
    var groups = List[Int]()
    if length <= 0 or len(data_file.split_offsets) == 0:
        return groups^

    # A task covering the whole file is not a split, whatever its start and
    # length say — planning gives an undivided task `start = 0` and
    # `length = file_size`. Returning "all groups" here rather than filtering
    # keeps an unsplit read on exactly the path it was on before splitting
    # existed, which is worth more than the branch it saves: the filter below
    # indexes by `split_offsets` position, so a writer that recorded fewer
    # offsets than the file has row groups would silently drop the rest.
    if start <= 0 and start + length >= data_file.file_size_in_bytes:
        return groups^

    # For a genuine split the offsets must describe every row group, or the
    # tasks cannot partition the file: a group past the last recorded offset
    # belongs to no range and its rows would vanish. Refuse rather than return
    # a quietly short answer — a wrong row count is far harder to notice than
    # a failed scan.
    if len(data_file.split_offsets) != n_row_groups:
        raise Error(
            String(
                "iceberg: cannot split '",
                data_file.file_path,
                "': it records ",
                len(data_file.split_offsets),
                " split offsets for ",
                n_row_groups,
                " row groups, so a split would drop rows",
            )
        )

    for i in range(len(data_file.split_offsets)):
        var off = data_file.split_offsets[i]
        if off >= start and off < start + length:
            groups.append(i)
    return groups^


comptime _PROT_READ_WRITE: Int32 = 3
comptime _MAP_PRIVATE: Int32 = 0x02


def _map_anonymous() -> Int32:
    comptime if CompilationTarget.is_linux():
        return _MAP_PRIVATE | 0x20
    else:
        return _MAP_PRIVATE | 0x1000


struct SparseFile(Movable):
    """A data file's bytes at their file offsets, in pages of its own.

    `ParquetReader` addresses every page by its absolute file offset, so a
    read that fetches only some column chunks still needs a buffer the length
    of the whole file, with the footer and the fetched chunks written where
    they lie and the gaps never touched. That buffer used to be a `List` from
    the allocator, and on macOS the allocator hands a freed block of that size
    straight back to the next request without returning its pages: when every
    split of one large file is its own task, each task fills a different
    stretch of the same reused block and the scan's resident size climbs to
    the whole file (#138).

    This maps the buffer anonymously instead and unmaps it when the task is
    done, so its pages go back to the system then and a task holds only what
    it wrote: its footer and its own chunks.
    """

    var addr: Int
    var size: Int

    def __init__(out self):
        """No buffer: the reader owns the whole file instead."""
        self.addr = 0
        self.size = 0

    def __init__(out self, size: Int) raises:
        # All `Int`, as memory-region declares mmap: one program may link both,
        # and two `external_call`s of one symbol must agree.
        var addr = Int(
            external_call["mmap", Int](
                0,
                size,
                Int(_PROT_READ_WRITE),
                Int(_map_anonymous()),
                -1,
                Int64(0),
            )
        )
        if addr == -1 or addr == 0:
            raise Error(
                String("iceberg: cannot map a ", size, "-byte read buffer")
            )
        self.addr = addr
        self.size = size

    def __init__(out self, *, deinit move: Self):
        self.addr = move.addr
        self.size = move.size

    def __deinit__(deinit self):
        if self.size > 0:
            _ = external_call["munmap", Int32](self.addr, self.size)

    def write(self, offset: Int, src: Span[UInt8, _]) raises:
        """Writes `src` at absolute file offset `offset`."""
        if offset < 0 or offset + len(src) > self.size:
            raise Error(
                String(
                    "iceberg: ",
                    len(src),
                    " bytes at ",
                    offset,
                    " do not fit inside a ",
                    self.size,
                    "-byte file",
                )
            )
        if len(src) == 0:
            return
        unsafe_memcpy(
            dest=Pointer[UInt8, MutAnyOrigin](
                unsafe_from_address=self.addr + offset
            ),
            src=src.unsafe_ptr(),
            count=len(src),
        )

    def bytes(self) -> Span[UInt8, ImmAnyOrigin]:
        """The whole buffer, for `ParquetReader.from_span`: valid only as long
        as this lives, which `OpenDataFile` sees to by holding both."""
        return Span[UInt8, ImmAnyOrigin](
            unsafe_ptr=Pointer[UInt8, ImmAnyOrigin](
                unsafe_from_address=self.addr
            ),
            length=self.size,
        )


struct OpenDataFile(Movable):
    """A data file between `open_data_file` and `decode`."""

    var data_file: DataFile
    var reader: ParquetReader[AllCodecs]
    var buffer: SparseFile
    """The bytes `reader` reads, when it does not own them: see
    `SparseFile`. Empty when the reader holds the whole file."""
    var sparse: Bool
    """The reader holds the footer alone: `needed()` has to be filled."""
    var residual: Expr
    var trivial: Bool
    var equality: List[_EqualityDeletes]
    var read_ids: List[Int]
    var n_projected: Int
    var plans: List[_ColumnPlan]
    var file_fields: List[Int]
    var leaves: List[_LeafPlan]
    var groups: List[Int]
    """The row groups to decode: the task's, less those already ruled out."""
    var probes: List[GroupProbes]
    """Those of `groups` that `probe_ranges` would settle."""
    var probed: List[ByteRange]
    """The probed bytes, already in the reader's buffer."""
    var deleted: List[Bool]

    def __init__(
        out self,
        var data_file: DataFile,
        var reader: ParquetReader[AllCodecs],
        var buffer: SparseFile,
        sparse: Bool,
        var residual: Expr,
        trivial: Bool,
        var equality: List[_EqualityDeletes],
        var read_ids: List[Int],
        n_projected: Int,
        var plans: List[_ColumnPlan],
        var file_fields: List[Int],
        var leaves: List[_LeafPlan],
        var groups: List[Int],
        var deleted: List[Bool],
    ):
        self.data_file = data_file^
        self.reader = reader^
        self.buffer = buffer^
        self.sparse = sparse
        self.residual = residual^
        self.trivial = trivial
        self.equality = equality^
        self.read_ids = read_ids^
        self.n_projected = n_projected
        self.plans = plans^
        self.file_fields = file_fields^
        self.leaves = leaves^
        self.groups = groups^
        self.probes = List[GroupProbes]()
        self.probed = List[ByteRange]()
        self.deleted = deleted^

    def prune(
        mut self,
        tail: List[UInt8],
        tail_start: Int,
        local: Bool,
        options: ScanOptions,
    ) raises:
        """Drops the row groups the filter cannot match: by statistics, then
        by the bloom filters and dictionaries whose bytes are here, `tail`
        being the file from `tail_start` on. `probe_ranges` then has the ones
        that are worth a request."""
        if not options.prune or len(self.file_fields) == 0 or self.trivial:
            return
        var preds = predicates_for(
            self.residual, self.residual.root, self.reader
        )
        if len(preds) > 0:
            _ = self.reader.prune_row_groups(preds)
            self.groups = self.reader._row_groups.copy()
        if not options.probe:
            return
        # A whole file is all here.
        var have_from = tail_start if self.sparse else 0
        var plan = plan_probes(
            self.residual, self.reader, self.groups, have_from
        )
        self.groups = plan.groups.copy()
        var now = List[GroupProbes]()
        for ref gp in plan.open:
            var ranges = gp.ranges()
            var here = True
            for ref r in ranges:
                if r.offset < have_from:
                    here = False
            if not here:
                self.probes.append(gp.copy())
                continue
            if self.sparse:
                for ref r in ranges:
                    var at = r.offset - tail_start
                    self._put(r, Span(tail)[at : at + r.length])
            now.append(gp.copy())
        self._settle(now)
        if (
            not local
            and group_bytes(self.reader, self.probes) < PROBE_MIN_REMOTE_BYTES
        ):
            self.probes = List[GroupProbes]()

    def probe_ranges(self) -> List[ByteRange]:
        """The bloom filters and dictionaries to fetch and `fill_probes`
        before `needed` is asked; none, when no probe is worth a request."""
        var out = List[ByteRange]()
        for ref gp in self.probes:
            for ref r in gp.ranges():
                var seen = False
                for ref o in out:
                    if o.offset == r.offset and o.length == r.length:
                        seen = True
                if not seen:
                    out.append(ByteRange(r.offset, r.length))
        return out^

    def fill_probes(
        mut self, ranges: List[ByteRange], bufs: List[List[UInt8]]
    ) raises:
        """Takes the fetched `probe_ranges()`, and drops the row groups they
        rule out."""
        for k in range(len(ranges)):
            self._put(ranges[k], Span(bufs[k]))
        var probes = List[GroupProbes]()
        swap(probes, self.probes)
        self._settle(probes)

    def _settle(mut self, probes: List[GroupProbes]) raises:
        var drop = List[Int]()
        for ref gp in probes:
            if not gp.might_match(self.residual, self.reader):
                drop.append(gp.group)
        var keep = List[Int]()
        for g in self.groups:
            if not _contains(drop, g):
                keep.append(g)
        self.groups = keep^
        self.reader.select_row_groups(self.groups.copy())

    def _put(mut self, at: ByteRange, data: Span[UInt8, _]) raises:
        """Writes fetched bytes where the reader looks for them."""
        if self.buffer.size > 0:
            self.buffer.write(at.offset, data)
        else:
            self.reader.fill_range(at.offset, data)
        self.probed.append(ByteRange(at.offset, at.length))

    def needed(self) raises -> List[ByteRange]:
        """The byte ranges to fetch and `fill` before `decode`: exactly what
        the selection decodes, or nothing when the whole file is here."""
        var out = List[ByteRange]()
        if not self.sparse:
            return out^
        # `needed_byte_ranges` is asked *after* `select_fields`, so what is
        # fetched is exactly what the reader will decode rather than a guess
        # that has to be kept in step with the plan.
        var ranges = self.reader.needed_byte_ranges()
        for k in range(len(ranges)):
            out.append(ByteRange(ranges[k][0], ranges[k][1]))
        return without(out, self.probed)

    def fill(mut self, ranges: List[ByteRange], bufs: List[List[UInt8]]) raises:
        """Writes the fetched `needed()` ranges into the reader's buffer."""
        for k in range(len(ranges)):
            self._put(ranges[k], Span(bufs[k]))
        self.sparse = False

    def decode(
        mut self,
        schema: Schema,
        meta_columns: List[String],
        options: ScanOptions,
    ) raises -> List[ScanResult]:
        """The file's surviving rows, as Arrow batches."""
        ref reader = self.reader
        ref residual = self.residual
        var trivial = self.trivial
        ref equality = self.equality
        ref read_ids = self.read_ids
        var n_projected = self.n_projected
        ref plans = self.plans
        ref file_fields = self.file_fields
        ref leaves = self.leaves
        ref groups = self.groups
        ref deleted = self.deleted

        # Which columns need a materialised array: everything projected, plus the
        # key columns of any equality delete and the owner of any struct leaf.
        var need_array = List[Bool](length=len(read_ids), fill=False)
        for k in range(n_projected):
            need_array[k] = True
        for k in range(len(equality)):
            for j in range(len(equality[k].ids)):
                var at = _index_of(read_ids, equality[k].ids[j])
                if at >= 0:
                    need_array[at] = True
        for k in range(len(leaves)):
            need_array[leaves[k].slot] = True

        # ── deletes and pruning ────────────────────────────────────────────────
        var has_position_deletes = False
        for k in range(len(deleted)):
            if deleted[k]:
                has_position_deletes = True
                break
        var need_positions = has_position_deletes or _wants_positions(
            meta_columns
        )

        var starts = List[Int64]()
        var at_row: Int64 = 0
        for g in range(reader.num_row_groups()):
            starts.append(at_row)
            at_row += reader.meta.row_groups[g].num_rows

        # ── read ───────────────────────────────────────────────────────────────
        var out = List[ScanResult]()
        var kept_total = 0
        for gi in range(len(groups)):
            var g = groups[gi]
            reader.select_row_groups([g])
            if options.prune and not need_positions and len(file_fields) > 0:
                var preds = predicates_for(residual, residual.root, reader)
                if len(preds) > 0:
                    _ = reader.prune_pages(preds)
            var pos = starts[g]
            while reader.has_next():
                var batch = reader.read_batch()
                var n = batch.num_rows
                var base = pos
                pos += Int64(n)
                var decoded = _take_column_trees(batch^)
                # Consumed in `batch_index` order, which is the order the
                # `SRC_FILE` plans were built in, so each decoded buffer is moved
                # into its cast exactly once and never copied.
                var pending = List[ColumnTree]()
                for _ in range(len(decoded)):
                    pending.append(decoded.pop())

                # Cast every column that was read to the table's current type.
                var arrays = List[ColumnTree]()
                for c in range(len(read_ids)):
                    ref p = plans[c]
                    if p.source == SRC_FILE:
                        arrays.append(
                            cast_column(
                                pending.pop(),
                                p.read.store,
                                p.read.type,
                                p.name,
                                p.field_id,
                                p.nullable,
                            )
                        )
                    elif need_array[c]:
                        if p.is_nested():
                            var arena = ArrayArena()
                            var r = default_tree(
                                arena, p.read.store, p.field, n
                            )
                            arrays.append(ColumnTree(arena^, r))
                        else:
                            arrays.append(
                                ColumnTree(
                                    constant_array(
                                        p.name,
                                        p.field_id,
                                        p.kind,
                                        p.precision,
                                        p.scale,
                                        p.length,
                                        p.constant,
                                        n,
                                    )
                                )
                            )
                    else:
                        var arena = ArrayArena()
                        var r = empty_tree(
                            arena,
                            p.read.store,
                            p.read.type,
                            p.name,
                            p.field_id,
                            p.nullable,
                        )
                        arrays.append(ColumnTree(arena^, r))

                # ── selection ──────────────────────────────────────────────────
                var leaf_arrays = List[ArrayData]()
                if not trivial:
                    for k in range(len(leaves)):
                        ref lp = leaves[k]
                        leaf_arrays.append(
                            flatten_leaf(
                                arrays[lp.slot].arena,
                                arrays[lp.slot].root,
                                lp.path,
                            )
                        )
                # The residual already produces one bool per row, so when nothing
                # else has an opinion it *is* the selection vector — a batch of a
                # million rows does not need a second million-entry list and a
                # second pass to say the same thing.
                var keep: List[Bool]
                if trivial:
                    keep = List[Bool](length=n, fill=True)
                else:
                    keep = _selection(
                        residual,
                        residual.root,
                        arrays,
                        plans,
                        read_ids,
                        leaves,
                        leaf_arrays,
                        n,
                    )
                var all_kept: Bool
                if has_position_deletes:
                    for r in range(n):
                        var p_at = Int(base) + r
                        if p_at < len(deleted) and deleted[p_at]:
                            keep[r] = False
                for e in range(len(equality)):
                    ref eq = equality[e]
                    var slots = List[Int]()
                    for j in range(len(eq.ids)):
                        slots.append(_index_of(read_ids, eq.ids[j]))
                    for r in range(n):
                        if not keep[r]:
                            continue
                        var key = List[UInt8]()
                        for j in range(len(slots)):
                            ref a = arrays[slots[j]].arena.nodes[
                                arrays[slots[j]].root
                            ]
                            append_key(key, a, r)
                        if eq.contains(key):
                            keep[r] = False

                var n_keep = sel_count(keep)
                all_kept = n_keep == n
                if options.limit >= 0 and kept_total + n_keep > options.limit:
                    var room = options.limit - kept_total
                    var seen = 0
                    for r in range(n):
                        if not keep[r]:
                            continue
                        if seen >= room:
                            keep[r] = False
                            all_kept = False
                        seen += 1
                    n_keep = room
                if n_keep == 0:
                    if options.limit >= 0 and kept_total >= options.limit:
                        return out^
                    continue

                # ── the surviving rows ─────────────────────────────────────────
                var rest = List[ColumnTree]()
                for _ in range(len(arrays)):
                    rest.append(arrays.pop())
                var cols = List[ScanColumn]()
                for c in range(n_projected):
                    ref p = plans[c]
                    var raw = rest.pop()
                    var t = raw^ if all_kept else _filter_column(
                        raw, keep, n_keep
                    )
                    if p.reproject:
                        t = cast_column(
                            t^,
                            p.out.store,
                            p.out.type,
                            p.name,
                            p.field_id,
                            p.nullable,
                        )
                    cols.append(
                        ScanColumn(
                            p.name,
                            p.field_id,
                            p.kind,
                            p.precision,
                            p.scale,
                            p.length,
                            p.out.copy(),
                            t^,
                        )
                    )
                if len(meta_columns) > 0:
                    var positions = List[Int64]()
                    if need_positions:
                        for r in range(n):
                            if keep[r]:
                                positions.append(base + Int64(r))
                    for c in range(len(read_ids), len(plans)):
                        ref p = plans[c]
                        var a: ArrayData
                        if p.batch_index >= 0:
                            a = _lineage_column(pending.pop(), p, keep, base)
                        elif p.source == SRC_POS:
                            a = int64_array(p.name, positions)
                        elif p.source == SRC_ROW_ID:
                            var ids = List[Int64](capacity=len(positions))
                            for j in range(len(positions)):
                                ids.append(p.constant.i + positions[j])
                            a = int64_array(p.name, ids)
                        else:
                            a = constant_array(
                                p.name,
                                p.field_id,
                                p.kind,
                                p.precision,
                                p.scale,
                                p.length,
                                p.constant,
                                n_keep,
                            )
                        cols.append(
                            ScanColumn(
                                p.name,
                                p.field_id,
                                p.kind,
                                p.precision,
                                p.scale,
                                p.length,
                                a^,
                            )
                        )
                out.append(ScanResult(cols^))
                kept_total += n_keep
                if options.limit >= 0 and kept_total >= options.limit:
                    return out^
        return out^


def open_data_file(
    io: FileIO,
    data_file: DataFile,
    delete_files: List[DataFile],
    data_sequence_number: Int64,
    spec: PartitionSpec,
    schema: Schema,
    projected: List[Int],
    meta_columns: List[String],
    mapping: NameMapping,
    residual_dsl: String,
    case_sensitive: Bool,
    options: ScanOptions,
    start: Int64 = 0,
    length: Int64 = 0,
    var tail: List[UInt8] = List[UInt8](),
) raises -> OpenDataFile:
    """One data file opened for reading: its footer parsed, the projection
    resolved against it, its deletes read, and the bytes the read needs
    named but, when `sparse`, not fetched yet.

    `read_data_file` is `open_data_file`, then fetching `needed()`, then
    `decode`. A scan reading several files opens them all first, so their
    footers (passed in as `tail`, the file's last `FOOTER_PREFETCH` bytes)
    and then their chunks can each be fetched in one round of requests.
    The arguments are `read_data_file`'s.
    """
    if data_file.file_format.lower() != "parquet":
        raise Error(
            "iceberg: only Parquet data files can be read; '"
            + data_file.file_path
            + "' is "
            + data_file.file_format
        )

    var residual = bind(parse_filter(residual_dsl), schema, case_sensitive)
    var filter_ids = List[Int]()
    collect_field_ids(residual, residual.root, filter_ids)
    var trivial = (
        residual.root < 0 or residual.nodes[residual.root].op == OP_TRUE
    )

    var equality = _read_equality_deletes(io, delete_files, schema, options)

    # ── which columns, and how much of each ────────────────────────────────
    # Every projected id is resolved to the top-level column it lives in;
    # `out_subs` is what the caller asked for, `read_subs` adds whatever the
    # residual and the equality deletes still need to see.
    var read_ids = List[Int]()
    var out_subs = List[List[Int]]()
    var read_subs = List[List[Int]]()
    for k in range(len(projected)):
        var top = schema.top_ancestor_id(projected[k])
        var at = _index_of(read_ids, top)
        if at < 0:
            read_ids.append(top)
            out_subs.append([projected[k]])
            read_subs.append([projected[k]])
        else:
            if not _contains(out_subs[at], projected[k]):
                out_subs[at].append(projected[k])
                read_subs[at].append(projected[k])
    var n_projected = len(read_ids)

    for k in range(len(filter_ids)):
        var top = schema.top_ancestor_id(filter_ids[k])
        var at = _index_of(read_ids, top)
        if at < 0:
            read_ids.append(top)
            out_subs.append(List[Int]())
            read_subs.append([filter_ids[k]])
        elif not _contains(read_subs[at], filter_ids[k]):
            read_subs[at].append(filter_ids[k])
    for k in range(len(equality)):
        for j in range(len(equality[k].ids)):
            var id = equality[k].ids[j]
            if not schema.is_top_level(id):
                raise Error(
                    "iceberg: an equality delete cannot match on the nested"
                    " field '"
                    + schema.name_of(id)
                    + "'"
                )
            if _index_of(read_ids, id) < 0:
                read_ids.append(id)
                out_subs.append(List[Int]())
                read_subs.append([id])

    # The bytes arrive in two steps, and the projection is what separates
    # them. Step one is the footer, which is all it takes to resolve the
    # column plan below; step two, once `file_fields` says which leaves this
    # scan actually decodes, fetches those chunks and nothing else. A
    # four-of-nineteen projection over an NYC-taxi file reads 13 MiB instead
    # of 60 MiB, and on that file reading the other 47 MiB cost more than
    # decompressing the 13 (measured: 13.8 ms -> 7.7 ms for one column,
    # 32.5 ms -> 26.6 ms for four). `_load_footer` falls back to the whole
    # file whenever anything about the footer is unexpected, so the second
    # step is an optimisation and never a correctness condition.
    #
    # A split of a file gets its file-length buffer from `SparseFile` rather
    # than from the allocator; see there for why. A whole file keeps the
    # allocator's buffer, which a scan of many files reuses from one file to
    # the next without faulting its pages in again.
    var is_split = length > 0 and not (
        start <= 0 and start + length >= data_file.file_size_in_bytes
    )
    var sparse = False
    var buffer = SparseFile()
    var tail_start = 0
    var whole = _load_footer(
        io, data_file, sparse, buffer, is_split, tail, tail_start
    )
    var reader: ParquetReader[AllCodecs]
    if buffer.size > 0:
        reader = ParquetReader[AllCodecs].from_span(buffer.bytes())
    else:
        reader = ParquetReader[AllCodecs](whole^)

    # Honour the task's byte range, if it has one. `split_offsets[i]` is the
    # file offset of row group `i`, so a task covering [start, start+length)
    # owns exactly the groups whose offset falls inside it. Assigning by the
    # group's *start* is what makes the split a partition: every group belongs
    # to exactly one task, so no row is read twice and none is skipped.
    #
    # A zero length means "the whole file", which is what an unsplit task
    # carries and what a direct caller of read_data_file gets.
    reader.batch_size = options.batch_size
    reader.verify_crc = options.verify_crc
    # The inner axis. `_worker_split` has already taken out whatever the file
    # axis is using, so this is the remainder and the two cannot oversubscribe;
    # a direct caller of `read_data_file` reads one file and gets all of it.
    reader.num_workers = options.num_workers
    # Probed before the chunks are fetched, or not at all (`prune`).
    reader.fetch_bloom_filters = False

    # ── column projection, in the spec's order ─────────────────────────────
    var plans = List[_ColumnPlan]()
    var file_fields = List[Int]()
    var n_file_columns = 0
    for k in range(len(read_ids)):
        var id = read_ids[k]
        var field = _column_field(schema, read_subs[k])
        var read_ct = _column_type(schema, read_subs[k])
        var out_ct = read_ct.copy()
        var reproject = False
        if k < n_projected and not _same_ids(read_subs[k], out_subs[k]):
            out_ct = _column_type(schema, out_subs[k])
            reproject = True
        ref t = read_ct.store.nodes[read_ct.type]
        var prim = t.prim if t.kind == TK_PRIMITIVE else P_UNKNOWN
        var plan = _ColumnPlan(
            field.name,
            id,
            prim,
            t.precision,
            t.scale,
            t.length,
            SRC_CONSTANT,
            -1,
            Datum.none(),
            field.copy(),
            read_ct^,
            out_ct^,
            reproject,
            not field.required,
        )
        # 1. the column with this id in the file.
        var idx = reader.schema.field_by_id(Int32(id))
        # 2. an identity partition value.
        if idx < 0:
            var pv = _identity_partition_value(spec, data_file.partition, id)
            if pv.valid:
                plan.constant = pv^
                plans.append(plan^)
                continue
        # 3. `schema.name-mapping.default`.
        if idx < 0:
            var mapped = mapping.name_for(id)
            if mapped != "":
                idx = reader.schema.field_by_name(mapped)
        if idx >= 0:
            plan.source = SRC_FILE
            plan.batch_index = n_file_columns
            n_file_columns += 1
            # Only the sub-trees this scan needs are decoded.
            var sel = List[Int]()
            if not _contains(read_subs[k], id):
                for j in range(len(read_subs[k])):
                    var fi = reader.schema.field_by_id(Int32(read_subs[k][j]))
                    if fi >= 0 and not _contains(sel, fi):
                        sel.append(fi)
            if len(sel) == 0:
                sel.append(idx)
            for j in range(len(sel)):
                file_fields.append(sel[j])
            plans.append(plan^)
            continue
        # 4. `initial-default`, then 5. null — both in `nested.default_tree`.
        if plan.field.has_initial_default and not plan.is_nested():
            plan.constant = datum_from_json_prim(
                plan.kind,
                plan.precision,
                plan.scale,
                plan.length,
                parse_json(plan.field.initial_default),
                parse_json(plan.field.initial_default).root,
            )
        plans.append(plan^)

    # Struct leaves the residual reaches: they are children of a column, not
    # columns, so each one records where to find it once a batch is decoded.
    var leaves = List[_LeafPlan]()
    for k in range(len(filter_ids)):
        var id = filter_ids[k]
        if _index_of(read_ids, id) >= 0:
            continue
        var slot = _index_of(read_ids, schema.top_ancestor_id(id))
        if slot < 0:
            continue
        var path = List[Int]()
        if not find_struct_path(
            plans[slot].read.store, plans[slot].read.type, id, path
        ):
            continue
        var af = schema.find_field(id)
        ref tn = schema.store.nodes[af.type]
        leaves.append(
            _LeafPlan(
                id,
                slot,
                path^,
                tn.prim if tn.kind == TK_PRIMITIVE else P_UNKNOWN,
                tn.precision,
                tn.scale,
                tn.length,
            )
        )

    # Metadata columns are appended after the real ones, in the order asked.
    for k in range(len(meta_columns)):
        var name = meta_columns[k]
        var plan = _ColumnPlan(
            name,
            -1,
            P_LONG,
            0,
            0,
            0,
            SRC_CONSTANT,
            -1,
            Datum.none(),
            NestedField.simple(-1, name, False, 0),
            ColumnType(TypeStore(), -1),
            ColumnType(TypeStore(), -1),
            False,
            True,
        )
        if name == META_FILE:
            plan.kind = P_STRING
            plan.constant = Datum.string_(data_file.file_path)
        elif name == META_POS:
            plan.source = SRC_POS
        elif name == META_SPEC_ID:
            plan.kind = P_INT
            plan.constant = Datum.int_(Int64(spec.spec_id))
        elif name == META_PARTITION:
            plan.kind = P_STRING
            plan.constant = Datum.string_(
                _partition_json(spec, data_file.partition)
            )
        elif name == META_ROW_ID:
            # v3 row lineage: `_row_id` is the file's `first_row_id` plus the
            # row's position, and null when the file has no `first_row_id`.
            if data_file.has_first_row_id:
                plan.source = SRC_ROW_ID
                plan.constant = Datum.long_(data_file.first_row_id)
        elif name == META_LAST_UPDATED:
            plan.constant = Datum.long_(data_sequence_number)
        else:
            raise Error("iceberg: unknown metadata column '" + name + "'")
        # A file a rewrite or an UPDATE wrote stores the two lineage columns
        # under their reserved ids; a stored value wins, and a null in it
        # falls back to the inherited one above (see `_lineage_column`).
        var stored = -1
        if name == META_ROW_ID:
            stored = reader.schema.field_by_id(Int32(ROW_ID_FIELD_ID))
        elif name == META_LAST_UPDATED:
            stored = reader.schema.field_by_id(Int32(LAST_UPDATED_FIELD_ID))
        if stored >= 0:
            plan.batch_index = n_file_columns
            n_file_columns += 1
            file_fields.append(stored)
        plans.append(plan^)

    reader.select_fields(file_fields)

    # Narrow to the task's row groups *before* asking what to fetch.
    # `needed_byte_ranges` walks the current selection, so a split task pulls
    # only the bytes of the groups it owns — which is the point of splitting on
    # object storage, where the alternative is every worker downloading the
    # whole file.
    #
    # This has to happen before the `sparse` block below: the fetch and the
    # decode read the same selection, and if they disagree, decoding walks
    # into bytes that were never filled in.
    var task_groups = _split_row_groups(
        data_file, start, length, reader.num_row_groups()
    )
    if len(task_groups) == 0:
        for g in range(reader.num_row_groups()):
            task_groups.append(g)
    reader.select_row_groups(task_groups.copy())

    # One flag per row of the *file*, so only when a position delete or a
    # deletion vector can set one: built for every task, it cost each split
    # of a large file the whole file's row count in memory and in the scan
    # `decode` makes of it. Empty reads as "nothing deleted".
    var deleted = List[Bool]()
    for k in range(len(delete_files)):
        if (
            delete_files[k].is_deletion_vector()
            or delete_files[k].is_position_delete()
        ):
            deleted = _position_delete_bitmap(
                io,
                data_file.file_path,
                data_file.record_count,
                delete_files,
                options,
            )
            break
    var f = OpenDataFile(
        data_file.copy(),
        reader^,
        buffer^,
        sparse,
        residual^,
        trivial,
        equality^,
        read_ids^,
        n_projected,
        plans^,
        file_fields^,
        leaves^,
        task_groups^,
        deleted^,
    )
    f.prune(tail, tail_start, io.is_local(data_file.file_path), options)
    return f^


def read_data_file(
    io: FileIO,
    data_file: DataFile,
    delete_files: List[DataFile],
    data_sequence_number: Int64,
    spec: PartitionSpec,
    schema: Schema,
    projected: List[Int],
    meta_columns: List[String],
    mapping: NameMapping,
    residual_dsl: String,
    case_sensitive: Bool,
    options: ScanOptions,
    start: Int64 = 0,
    length: Int64 = 0,
) raises -> List[ScanResult]:
    """One data file's surviving rows, as Arrow batches.

    `start` and `length` name a byte range of the file, as a split scan task
    carries. `length == 0` means the whole file, which is what an unsplit task
    and every direct caller get.

    `projected` is a list of field ids, which may name whole columns or
    fields nested inside them. Ids that share a top-level column come back as
    one column whose type has been pruned to exactly what was asked for, and
    the Parquet read is pruned with it: `["a.b", "c"]` decodes the leaves
    under `a.b` and `c`, and nothing else.
    """
    var f = open_data_file(
        io,
        data_file,
        delete_files,
        data_sequence_number,
        spec,
        schema,
        projected,
        meta_columns,
        mapping,
        residual_dsl,
        case_sensitive,
        options,
        start,
        length,
    )
    var probes = f.probe_ranges()
    if len(probes) > 0:
        f.fill_probes(probes, io.read_ranges(data_file.file_path, probes))
    # All the chunks in one call: on object storage the nearby ones are
    # coalesced and the rest fetched at once, not one after another.
    var want = f.needed()
    if len(want) > 0:
        f.fill(want, io.read_ranges(data_file.file_path, want))
    return f.decode(schema, meta_columns, options)


def read_data_file_table(
    io: FileIO,
    data_file: DataFile,
    delete_files: List[DataFile],
    data_sequence_number: Int64,
    spec: PartitionSpec,
    schema: Schema,
    projected: List[Int],
    meta_columns: List[String],
    mapping: NameMapping,
    residual_dsl: String,
    case_sensitive: Bool,
    options: ScanOptions,
) raises -> ScanResult:
    """`read_data_file`, with the batches concatenated into one result."""
    var parts = read_data_file(
        io,
        data_file,
        delete_files,
        data_sequence_number,
        spec,
        schema,
        projected,
        meta_columns,
        mapping,
        residual_dsl,
        case_sensitive,
        options,
    )
    var out = ScanResult()
    for k in range(len(parts)):
        out.append(parts[k])
    if len(out.columns) == 0:
        out = empty_scan_result(schema, projected, meta_columns)
    return out^


def empty_scan_result(
    schema: Schema, ids: List[Int], meta_columns: List[String]
) raises -> ScanResult:
    """A result with the right columns and no rows."""
    var cols = List[ScanColumn]()
    var tops = List[Int]()
    var subs = List[List[Int]]()
    for k in range(len(ids)):
        var top = schema.top_ancestor_id(ids[k])
        var at = _index_of(tops, top)
        if at < 0:
            tops.append(top)
            subs.append([ids[k]])
        elif not _contains(subs[at], ids[k]):
            subs[at].append(ids[k])
    for k in range(len(tops)):
        var ct = _column_type(schema, subs[k])
        var field = _column_field(schema, subs[k])
        ref t = ct.store.nodes[ct.type]
        var arena = ArrayArena()
        var r = empty_tree(
            arena, ct.store, ct.type, field.name, tops[k], not field.required
        )
        cols.append(
            ScanColumn(
                field.name,
                tops[k],
                t.prim if t.kind == TK_PRIMITIVE else P_UNKNOWN,
                t.precision,
                t.scale,
                t.length,
                ct^,
                ColumnTree(arena^, r),
            )
        )
    for k in range(len(meta_columns)):
        var name = meta_columns[k]
        var kind = P_LONG
        if name == META_FILE or name == META_PARTITION:
            kind = P_STRING
        elif name == META_SPEC_ID:
            kind = P_INT
        cols.append(ScanColumn.empty(name, -1, kind, 0, 0, 0))
    return ScanResult(cols^)


def _lineage_column(
    stored: ColumnTree, p: _ColumnPlan, keep: List[Bool], base: Int64
) raises -> ArrayData:
    """A row-lineage column the file stores, for the rows `keep` selects.

    A null falls back to the inherited value, as the spec says a reader must:
    `first_row_id + _pos` for `_row_id`, the file's data sequence number for
    `_last_updated_sequence_number`.
    """
    ref raw = stored.arena.nodes[stored.root]
    var values = List[Int64]()
    var valid = List[Bool]()
    for r in range(len(keep)):
        if not keep[r]:
            continue
        var ok = (
            len(raw.validity) == 0
            or ((raw.validity[r >> 3] >> UInt8(r & 7)) & 1) == 1
        )
        if ok:
            values.append(int_at(raw, r))
            valid.append(True)
        elif p.constant.valid:
            if p.source == SRC_ROW_ID:
                values.append(p.constant.i + base + Int64(r))
            else:
                values.append(p.constant.i)
            valid.append(True)
        else:
            values.append(0)
            valid.append(False)
    var a = int64_array(p.name, values)
    var nulls = 0
    for k in range(len(valid)):
        if not valid[k]:
            nulls += 1
            a.validity[k >> 3] &= ~(UInt8(1) << UInt8(k & 7))
    a.null_count = nulls
    return a^


def _wants_positions(meta_columns: List[String]) -> Bool:
    for k in range(len(meta_columns)):
        if meta_columns[k] == META_POS or meta_columns[k] == META_ROW_ID:
            return True
    return False


def _contains(l: List[Int], v: Int) -> Bool:
    for k in range(len(l)):
        if l[k] == v:
            return True
    return False


def _index_of(l: List[Int], v: Int) -> Int:
    for k in range(len(l)):
        if l[k] == v:
            return k
    return -1


def _nested_field(schema: Schema, id: Int) raises -> NestedField:
    var cols = schema.columns()
    for k in range(len(cols)):
        if cols[k].id == id:
            return cols[k].copy()
    return NestedField.simple(id, String(""), False, 0)


# ── loading the bytes ───────────────────────────────────────────────────────
def _load_footer(
    io: FileIO,
    data_file: DataFile,
    mut sparse: Bool,
    mut buffer: SparseFile,
    mapped: Bool,
    mut tail: List[UInt8],
    mut tail_start: Int,
) raises -> List[UInt8]:
    """A file-length buffer holding the footer, ready to be filled in: in
    `buffer` when `mapped`, returned otherwise.

    One range request for the file's last `FOOTER_PREFETCH` bytes — a second
    only when the footer is larger — is enough to build a `ParquetReader` and
    resolve a projection against it. The
    chunks that projection reaches are fetched afterwards, by the caller,
    through `OpenDataFile.fill`.

    `tail` is that request's answer if the caller has made it, and holds it
    on return if not; `tail_start` comes back as its file offset.

    `sparse` comes back True when the buffer holds the footer alone and the
    chunks still have to be fetched, and False when anything unexpected about
    the footer made this read the whole file instead — returned, for the
    reader to own — in which case the caller skips the second step. That is
    the only fallback there is: this never guesses which bytes a scan will
    want.
    """
    sparse = False
    var size = Int(data_file.file_size_in_bytes)
    if size <= 0:
        size = io.length(data_file.file_path)
    if size < 12:
        return io.read_all(data_file.file_path)
    # Speculatively read more than the trailer: the footer almost always
    # fits, and then the 8-byte trailer and the metadata cost one request
    # instead of two.
    var want = min(size, FOOTER_PREFETCH)
    if len(tail) != want:
        # Not prefetched by the caller (or not the expected bytes).
        tail = io.read_range(data_file.file_path, size - want, want)
    if len(tail) != want:
        return io.read_all(data_file.file_path)
    var footer_start = footer_start_of(size, Span(tail)[want - 8 : want])
    if footer_start < 0:
        return io.read_all(data_file.file_path)
    var footer: List[UInt8]
    tail_start = size - want
    if footer_start >= size - want:
        footer = List[UInt8](Span(tail)[footer_start - (size - want) : want])
    else:
        # A footer larger than the prefetch: fetch what's missing in front.
        footer = io.read_range(
            data_file.file_path, footer_start, size - want - footer_start
        )
        footer.extend(Span(tail))
    if len(footer) != size - footer_start:
        return io.read_all(data_file.file_path)
    sparse = True
    if not mapped:
        return footer_only_buffer(size, footer_start, Span(footer))
    # The magic and the footer where they lie, and nothing between them.
    var magic: List[UInt8] = [0x50, 0x41, 0x52, 0x31]
    buffer = SparseFile(size)
    buffer.write(0, Span(magic))
    buffer.write(footer_start, Span(footer))
    return List[UInt8]()
