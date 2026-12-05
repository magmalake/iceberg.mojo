"""Building an Arrow `RecordBatch` from Mojo values.

The write path takes Arrow, which is the right input when the data already
*is* Arrow — a scan of another table, a Parquet file, anything speaking the C
Data Interface. When it is not, this is the bridge: a `ColumnBuilder` per
column, a `Datum` per cell, and `batch_of` to tie them together.

```mojo
var ids = ColumnBuilder(String("id"), 1, P_LONG)
var region = ColumnBuilder(String("region"), 2, P_STRING)
for k in range(n):
    ids.add(Datum.long_(Int64(k)))
    region.add(Datum.string_(names[k]))
var batch = batch_of([ids^, region^])
```

`add(Datum)` is the convenient side — one tagged value per cell, which is
exactly what `iceberg.kernels` exists to avoid on the read path. A builder
fed by a parser that already holds the bytes or the integer should use
`add_bytes` / `add_int` / `add_float` / `add_bool` instead, which append the
value straight to the Arrow buffers, and `take` the array at the end rather
than `build` a copy of it. Either way nobody lays out validity bitmaps and
offset buffers by hand.

A `list<primitive>` column goes through the same builder, a whole list per
row (`add_strings`, `add_ints`, `add_floats`, `add_bools`, `add_datums`,
`add_null` for a null list), and `list_at` / `strings_at` / `ints_at` /
`floats_at` / `bools_at` read a row of one back. Other nested columns take
`NestedBuilder` and `batch_of_columns`; `from iceberg import ColumnTree,
batch_of_columns` names both from one place (`ColumnTree` lives in
`iceberg.nested`).
"""

from std.memory import bitcast

from parquet import RecordBatch
from parquet.arrow import (
    AT_BINARY,
    AT_BOOL,
    AT_DECIMAL128,
    AT_FIXED_SIZE_BINARY,
    AT_FLOAT32,
    AT_FLOAT64,
    AT_LARGE_BINARY,
    AT_LARGE_LIST,
    AT_LARGE_UTF8,
    AT_LIST,
    AT_NULL,
    AT_UTF8,
    ArrayArena,
    ArrayData,
    ArrowType,
    bit_get,
    bit_set,
)

from .kernels import (
    arrow_type_for,
    decimal_le16,
    float_at,
    int_at,
    value_extent,
)
from .json import Json, parse_json
from .nested import (
    ColumnTree,
    ColumnType,
    empty_tree,
    move_tree_into,
)
from .schema import Schema
from .types import (
    P_STRING,
    TK_LIST,
    TK_PRIMITIVE,
    TK_STRUCT,
    TypeStore,
)
from .values import Datum, datum_from_json_prim
from .variant import append_variant_json


struct ColumnBuilder(Copyable, Movable, Sized):
    """One column's values, before they become an Arrow array.

    `add` takes a `Datum` per cell. `add_bytes`, `add_int`, `add_float` and
    `add_bool` take the value itself and append it straight to the Arrow
    buffers, with no tagged value at all — what a parser that already holds
    the bytes or the integer should use. The two may be mixed: `Datum`s wait
    in `values` and are folded into `array`, in order, before the next direct
    append and when the column is built.
    """

    var name: String
    var field_id: Int
    var kind: UInt8
    var precision: Int
    var scale: Int
    var length: Int
    var nullable: Bool
    var values: List[Datum]
    """`Datum`s added since the last direct append, not yet in `array`."""
    var array: ArrayData
    """Everything before `values`. Its last validity byte may be short until
    the column is built. On a list column, the elements of every row."""
    var is_list: Bool
    """A `list<primitive>` column: `kind` and the type fields describe the
    element, and rows are added a whole list at a time."""
    var element_id: Int
    var list_offsets: List[Int32]
    """A list column's `length + 1` offsets into `array`."""
    var list_validity: List[UInt8]
    var list_length: Int
    var list_nulls: Int

    def __init__(
        out self,
        var name: String,
        field_id: Int,
        kind: UInt8,
        precision: Int = 0,
        scale: Int = 0,
        length: Int = 0,
        nullable: Bool = True,
    ):
        # A kind with no Arrow type raises when the column is built, as it
        # always did; a direct append to it raises at once.
        try:
            self.array = ArrayData(
                arrow_type_for(kind, precision, scale, length), name.copy()
            )
        except:
            self.array = ArrayData(ArrowType(AT_NULL), name.copy())
        self.array.nullable = nullable
        self.array.field_id = Int32(field_id)
        if is_var_width_array(self.array):
            self.array.offsets.append(0)
        self.name = name^
        self.field_id = field_id
        self.kind = kind
        self.precision = precision
        self.scale = scale
        self.length = length
        self.nullable = nullable
        self.values = []
        self.is_list = False
        self.element_id = -1
        self.list_offsets = []
        self.list_validity = []
        self.list_length = 0
        self.list_nulls = 0

    def __init__(out self, *, copy: Self):
        self.name = copy.name.copy()
        self.field_id = copy.field_id
        self.kind = copy.kind
        self.precision = copy.precision
        self.scale = copy.scale
        self.length = copy.length
        self.nullable = copy.nullable
        self.values = copy.values.copy()
        self.array = copy.array.copy()
        self.is_list = copy.is_list
        self.element_id = copy.element_id
        self.list_offsets = copy.list_offsets.copy()
        self.list_validity = copy.list_validity.copy()
        self.list_length = copy.list_length
        self.list_nulls = copy.list_nulls

    def __init__(out self, *, deinit move: Self):
        self.name = move.name^
        self.field_id = move.field_id
        self.kind = move.kind
        self.precision = move.precision
        self.scale = move.scale
        self.length = move.length
        self.nullable = move.nullable
        self.values = move.values^
        self.array = move.array^
        self.is_list = move.is_list
        self.element_id = move.element_id
        self.list_offsets = move.list_offsets^
        self.list_validity = move.list_validity^
        self.list_length = move.list_length
        self.list_nulls = move.list_nulls

    @staticmethod
    def of(schema: Schema, field_id: Int) raises -> Self:
        """A builder typed by one of the table's columns: a primitive, or a
        `list` of one, whose element id and `element-required` come from the
        schema too."""
        var f = schema.find_field(field_id)
        ref t = schema.store.nodes[f.type]
        if t.kind == TK_LIST:
            ref e = schema.store.nodes[t.element]
            if e.kind == TK_PRIMITIVE:
                return Self.list_of(
                    f.name,
                    field_id,
                    t.element_id,
                    e.prim,
                    e.precision,
                    e.scale,
                    e.length,
                    nullable=not f.required,
                    element_nullable=not t.element_required,
                )
        if t.kind != TK_PRIMITIVE:
            raise Error(
                "iceberg: cannot build a nested column ('" + f.name + "')"
            )
        if schema.store.is_variant(f.type):
            raise Error(
                "iceberg: '"
                + f.name
                + "' is a variant; build it with NestedBuilder (one JSON"
                " value per row) or parquet.variant_arrow.VariantColumnBuilder"
            )
        return Self(
            f.name,
            field_id,
            t.prim,
            t.precision,
            t.scale,
            t.length,
            not f.required,
        )

    @staticmethod
    def list_of(
        var name: String,
        field_id: Int,
        element_id: Int,
        kind: UInt8,
        precision: Int = 0,
        scale: Int = 0,
        length: Int = 0,
        nullable: Bool = True,
        element_nullable: Bool = True,
    ) -> Self:
        """A `list<primitive>` column; `kind` and the rest type the element.

        Rows are added a whole list at a time — `add_strings`, `add_ints`,
        `add_floats`, `add_bools`, or `add_datums` for any element type and
        for null elements — and `add_null` adds a null list.
        """
        var b = Self(
            String("element"),
            element_id,
            kind,
            precision,
            scale,
            length,
            element_nullable,
        )
        b.name = name^
        b.field_id = field_id
        b.nullable = nullable
        b.is_list = True
        b.element_id = element_id
        b.list_offsets.append(0)
        return b^

    def add(mut self, var value: Datum):
        self.values.append(value^)

    def add_null(mut self):
        """A null cell; on a list column, a null list (not an empty one)."""
        if self.is_list:
            self._end_list(False)
            return
        self.values.append(Datum.none())

    def _fold(mut self) raises:
        """Move the waiting `Datum`s into `array`, in order."""
        if len(self.values) == 0:
            return
        if self.is_list:
            self._not_list("add(Datum)")
        if self.array.type.id == AT_NULL:
            # No Arrow type for this kind: raise what building would.
            _ = arrow_type_for(
                self.kind, self.precision, self.scale, self.length
            )
        for r in range(len(self.values)):
            append_datum(self.array, self.values[r], self.kind)
        self.values = List[Datum]()

    @always_inline
    def _valid_row(mut self) -> Int:
        var r = self.array.length
        bit_set(self.array.validity, r, True)
        self.array.length = r + 1
        return r

    def _not_list(self, what: StaticString) raises:
        if self.is_list:
            raise Error(
                "iceberg: "
                + String(what)
                + " on column '"
                + self.name
                + "', which is a list: add a row with add_strings, add_ints,"
                " add_floats, add_bools or add_datums"
            )

    def _not_flat_build(self) raises:
        if self.is_list:
            raise Error(
                "iceberg: column '"
                + self.name
                + "' is a list: use build_tree, or batch_of"
            )

    def _subject(self) -> String:
        return "whose element is" if self.is_list else "which is"

    def _need_bytes(self, what: StaticString) raises:
        if not is_var_width_array(self.array):
            raise Error(
                "iceberg: "
                + String(what)
                + " on column '"
                + self.name
                + "', "
                + self._subject()
                + " not a string or binary"
            )

    def _need_int(self, what: StaticString) raises -> Int:
        """The value width, once the column is known to take `add_int`."""
        var id = self.array.type.id
        var width = self.array.type.fixed_width()
        if (
            width == 0
            or id == AT_BOOL
            or id == AT_FLOAT32
            or id == AT_FLOAT64
            or id == AT_DECIMAL128
            or id == AT_FIXED_SIZE_BINARY
        ):
            raise Error(
                "iceberg: "
                + String(what)
                + " on column '"
                + self.name
                + "', "
                + self._subject()
                + " not an integer, date, time or timestamp"
            )
        return width

    def _need_float(self, what: StaticString) raises:
        var id = self.array.type.id
        if id != AT_FLOAT64 and id != AT_FLOAT32:
            raise Error(
                "iceberg: "
                + String(what)
                + " on column '"
                + self.name
                + "', "
                + self._subject()
                + " not a float or double"
            )

    def _need_bool(self, what: StaticString) raises:
        if self.array.type.id != AT_BOOL:
            raise Error(
                "iceberg: "
                + String(what)
                + " on column '"
                + self.name
                + "', "
                + self._subject()
                + " not a boolean"
            )

    def _put_bytes(mut self, value: Span[UInt8, _]) raises:
        self.array.values.extend(value)
        if len(self.array.values) > 0x7FFFFFFF:
            raise Error(
                "iceberg: column '"
                + self.name
                + "' holds more than 2 GiB of values in one batch"
            )
        self.array.offsets.append(Int32(len(self.array.values)))
        _ = self._valid_row()

    def _put_int(mut self, value: Int64, width: Int):
        var at = len(self.array.values)
        self.array.values.resize(at + width, 0)
        var p = self.array.values.unsafe_ptr().unsafe_offset(at)
        if width == 8:
            p.unsafe_bitcast[Int64]().unsafe_store[alignment=1](value)
        elif width == 4:
            p.unsafe_bitcast[Int32]().unsafe_store[alignment=1](Int32(value))
        else:
            var u = UInt64(value)
            for k in range(width):
                p.unsafe_store(k, UInt8((u >> UInt64(8 * k)) & 0xFF))
        _ = self._valid_row()

    def _put_float(mut self, value: Float64):
        if self.array.type.id == AT_FLOAT64:
            _put_le(self.array.values, bitcast[DType.uint64](value), 8)
        else:
            _put_le(
                self.array.values,
                UInt64(bitcast[DType.uint32](Float32(value))),
                4,
            )
        _ = self._valid_row()

    def _put_bool(mut self, value: Bool):
        var r = self.array.length
        while len(self.array.values) <= r // 8:
            self.array.values.append(0)
        if value:
            self.array.values[r // 8] |= UInt8(1) << UInt8(r % 8)
        _ = self._valid_row()

    def add_bytes(mut self, value: Span[UInt8, _]) raises:
        """A `string` or `binary` value, as its bytes (UTF-8 for a string)."""
        self._not_list("add_bytes")
        self._fold()
        self._need_bytes("add_bytes")
        self._put_bytes(value)

    def add_int(mut self, value: Int64) raises:
        """An `int`, `long`, `date`, `time` or timestamp value, in the units
        the column stores (days, microseconds, nanoseconds)."""
        self._not_list("add_int")
        self._fold()
        self._put_int(value, self._need_int("add_int"))

    def add_float(mut self, value: Float64) raises:
        """A `float` or `double` value."""
        self._not_list("add_float")
        self._fold()
        self._need_float("add_float")
        self._put_float(value)

    def add_bool(mut self, value: Bool) raises:
        """A `boolean` value."""
        self._not_list("add_bool")
        self._fold()
        self._need_bool("add_bool")
        self._put_bool(value)

    # ── list<primitive> rows ────────────────────────────────────────────────
    def _list_row(self, what: StaticString) raises:
        if not self.is_list:
            raise Error(
                "iceberg: "
                + String(what)
                + " on column '"
                + self.name
                + "', which is not a list"
            )
        if len(self.values) > 0:
            self._not_list("add(Datum)")

    def _end_list(mut self, valid: Bool):
        """Close row `list_length`: its elements are everything appended to
        `array` since the previous row closed."""
        bit_set(self.list_validity, self.list_length, valid)
        if not valid:
            self.list_nulls += 1
        self.list_offsets.append(Int32(self.array.length))
        self.list_length += 1

    def _check_elements(self, n: Int) raises:
        if self.array.length + n > 0x7FFFFFFF:
            raise Error(
                "iceberg: column '"
                + self.name
                + "' holds more than 2^31 list elements in one batch"
            )

    def add_strings(mut self, values: List[String]) raises:
        """One row of a `list<string>` (or `list<binary>`) column."""
        self._list_row("add_strings")
        self._need_bytes("add_strings")
        self._check_elements(len(values))
        for k in range(len(values)):
            self._put_bytes(values[k].as_bytes())
        self._end_list(True)

    def add_ints(mut self, values: List[Int64]) raises:
        """One row of a list of `int`, `long`, `date`, `time` or timestamps,
        in the units the element stores."""
        self._list_row("add_ints")
        var width = self._need_int("add_ints")
        self._check_elements(len(values))
        for k in range(len(values)):
            self._put_int(values[k], width)
        self._end_list(True)

    def add_floats(mut self, values: List[Float64]) raises:
        """One row of a `list<float>` or `list<double>` column."""
        self._list_row("add_floats")
        self._need_float("add_floats")
        self._check_elements(len(values))
        for k in range(len(values)):
            self._put_float(values[k])
        self._end_list(True)

    def add_bools(mut self, values: List[Bool]) raises:
        """One row of a `list<boolean>` column."""
        self._list_row("add_bools")
        self._need_bool("add_bools")
        self._check_elements(len(values))
        for k in range(len(values)):
            self._put_bool(values[k])
        self._end_list(True)

    def add_datums(mut self, values: List[Datum]) raises:
        """One row of a list of any primitive, one `Datum` per element;
        `Datum.none()` is a null element."""
        self._list_row("add_datums")
        if self.array.type.id == AT_NULL:
            # No Arrow type for this kind: raise what building would.
            _ = arrow_type_for(
                self.kind, self.precision, self.scale, self.length
            )
        self._check_elements(len(values))
        if not self.array.nullable:
            for k in range(len(values)):
                if not values[k].valid:
                    raise Error(
                        "iceberg: a null element in column '"
                        + self.name
                        + "', whose elements are required"
                    )
        for k in range(len(values)):
            append_datum(self.array, values[k], self.kind)
        self._end_list(True)

    def __len__(self) -> Int:
        if self.is_list:
            return self.list_length + len(self.values)
        return self.array.length + len(self.values)

    def build_tree(self) raises -> ColumnTree:
        """The same array, ready to sit beside a nested one. A list column
        builds only this way (or through `batch_of`)."""
        if not self.is_list:
            return ColumnTree(self.build())
        if len(self.values) > 0:
            self._not_list("add(Datum)")
        _ = arrow_type_for(self.kind, self.precision, self.scale, self.length)
        var arena = ArrayArena()
        var elements = self.array.copy()
        finish_array(elements)
        var child = arena.add(elements^)
        var a = ArrayData(ArrowType(AT_LIST), self.name)
        a.nullable = self.nullable
        a.field_id = Int32(self.field_id)
        a.length = self.list_length
        a.null_count = self.list_nulls
        a.validity = self.list_validity.copy()
        a.offsets = self.list_offsets.copy()
        a.children.append(child)
        finish_array(a)
        var root = arena.add(a^)
        return ColumnTree(arena^, root)

    def build(self) raises -> ArrayData:
        """The column as an Arrow array, leaving the builder as it was."""
        self._not_flat_build()
        if self.array.length == 0:
            return array_from_datums(
                self.name,
                self.field_id,
                self.kind,
                self.precision,
                self.scale,
                self.length,
                self.nullable,
                self.values,
            )
        var a = self.array.copy()
        for r in range(len(self.values)):
            append_datum(a, self.values[r], self.kind)
        finish_array(a)
        return a^

    def take(deinit self) raises -> ArrayData:
        """The column as an Arrow array, without `build`'s copy of it."""
        self._not_flat_build()
        if self.array.length == 0:
            return self.build()
        self._fold()
        var a = self.array^
        finish_array(a)
        return a^


def array_from_datums(
    name: String,
    field_id: Int,
    kind: UInt8,
    precision: Int,
    scale: Int,
    length: Int,
    nullable: Bool,
    values: List[Datum],
) raises -> ArrayData:
    """One Arrow array from a column of tagged values."""
    var t = arrow_type_for(kind, precision, scale, length)
    var a = ArrayData(t^, name)
    a.nullable = nullable
    a.field_id = Int32(field_id)
    if is_var_width_array(a):
        a.offsets.append(0)
    for r in range(len(values)):
        append_datum(a, values[r], kind)
    finish_array(a)
    return a^


def is_var_width_array(a: ArrayData) -> Bool:
    return (
        a.type.id == AT_UTF8
        or a.type.id == AT_BINARY
        or a.type.id == AT_LARGE_UTF8
        or a.type.id == AT_LARGE_BINARY
    )


@always_inline
def append_datum(mut a: ArrayData, d: Datum, kind: UInt8) raises:
    """Append one value to a primitive array, growing every buffer it has."""
    var r = a.length
    var width = a.type.fixed_width()
    bit_set(a.validity, r, d.valid)
    if not d.valid:
        a.null_count += 1
    if a.type.id == AT_BOOL:
        while len(a.values) <= r // 8:
            a.values.append(0)
        if d.valid and d.i != 0:
            a.values[r // 8] |= UInt8(1) << UInt8(r % 8)
    elif is_var_width_array(a):
        if d.valid:
            if kind == P_STRING:
                a.values.extend(d.s.as_bytes())
            else:
                a.values.extend(Span(d.b))
        a.offsets.append(Int32(len(a.values)))
    elif a.type.id == AT_DECIMAL128:
        var le = decimal_le16(d)
        for k in range(16):
            a.values.append(le[k])
    elif a.type.id == AT_FIXED_SIZE_BINARY:
        for k in range(width):
            a.values.append(d.b[k] if d.valid and k < len(d.b) else 0)
    elif a.type.id == AT_FLOAT32:
        _put_le(
            a.values,
            UInt64(
                UInt32(bitcast[DType.uint32](Float32(d.f if d.valid else 0.0)))
            ),
            4,
        )
    elif a.type.id == AT_FLOAT64:
        _put_le(a.values, bitcast[DType.uint64](d.f if d.valid else 0.0), 8)
    else:
        _put_le(a.values, UInt64(Int64(d.i if d.valid else 0)), width)
    a.length = r + 1


def finish_array(mut a: ArrayData):
    """Pad the buffers a partly filled last byte leaves short."""
    var n = a.length
    while len(a.validity) < (n + 7) // 8:
        a.validity.append(0)
    if a.type.id == AT_BOOL:
        while len(a.values) < (n + 7) // 8:
            a.values.append(0)


def _put_le(mut out: List[UInt8], v: UInt64, width: Int):
    for k in range(width):
        out.append(UInt8((v >> UInt64(8 * k)) & 0xFF))


def batch_of(columns: List[ColumnBuilder]) raises -> RecordBatch:
    """One `RecordBatch` from a set of equally long column builders, flat or
    `list<primitive>`."""
    var batch = RecordBatch()
    if len(columns) == 0:
        return batch^
    var n = len(columns[0])
    for k in range(len(columns)):
        if len(columns[k]) != n:
            raise Error(
                "iceberg: column '"
                + columns[k].name
                + "' has "
                + String(len(columns[k]))
                + " values, expected "
                + String(n)
            )
    batch.num_rows = n
    for k in range(len(columns)):
        if columns[k].is_list:
            var tree = columns[k].build_tree()
            batch.roots.append(
                move_tree_into(tree.arena, tree.root, batch.arena)
            )
        else:
            batch.roots.append(batch.arena.add(columns[k].build()))
    return batch^


# ── nested columns ──────────────────────────────────────────────────────────
struct NestedBuilder(Copyable, Movable, Sized):
    """A struct, list or map column, one JSON value per row.

    A nested cell has no scalar to carry it, so the input here is text: the
    same JSON shape `ScanResult.cell` prints, which makes a round trip through
    this library one string per cell.

    ```mojo
    var addr = NestedBuilder.of(schema, 4)
    addr.add('{"city":"eu","zip":10}')
    addr.add_null()
    var batch = batch_of_columns([ids^.build_tree(), addr^.build()])
    ```

    Structs are objects keyed by field **name**, lists are arrays, and a map is
    either `{"keys": [...], "values": [...]}` — the spec's own shape — or a
    plain object when its keys are strings. A `variant` takes any JSON value,
    encoded by parquet.mojo's `variant_from_json`; a JSON `null` in its place
    is a null cell.
    """

    var name: String
    var field_id: Int
    var ctype: ColumnType
    var nullable: Bool
    var rows: List[String]

    def __init__(
        out self,
        var name: String,
        field_id: Int,
        var ctype: ColumnType,
        nullable: Bool = True,
    ):
        self.name = name^
        self.field_id = field_id
        self.ctype = ctype^
        self.nullable = nullable
        self.rows = []

    def __init__(out self, *, copy: Self):
        self.name = copy.name.copy()
        self.field_id = copy.field_id
        self.ctype = copy.ctype.copy()
        self.nullable = copy.nullable
        self.rows = copy.rows.copy()

    def __init__(out self, *, deinit move: Self):
        self.name = move.name^
        self.field_id = move.field_id
        self.ctype = move.ctype^
        self.nullable = move.nullable
        self.rows = move.rows^

    @staticmethod
    def of(schema: Schema, field_id: Int) raises -> Self:
        """A builder typed by one of the table's columns."""
        var f = schema.find_field(field_id)
        var sel = schema.select([field_id])
        ref top = sel.store.nodes[sel.root]
        return Self(
            f.name,
            field_id,
            ColumnType(sel.store.copy(), top.fields[0].type),
            not f.required,
        )

    def add(mut self, var json: String):
        self.rows.append(json^)

    def add_null(mut self):
        self.rows.append(String("null"))

    def __len__(self) -> Int:
        return len(self.rows)

    def build(self) raises -> ColumnTree:
        var arena = ArrayArena()
        var root = empty_tree(
            arena,
            self.ctype.store,
            self.ctype.type,
            self.name,
            self.field_id,
            self.nullable,
        )
        var whole_variant = self.ctype.store.is_variant(self.ctype.type)
        for r in range(len(self.rows)):
            var doc = parse_json(self.rows[r])
            if whole_variant:
                # The row's own text, not a re-serialisation of it, so
                # numbers keep exactly the spelling the caller gave.
                append_variant_json(
                    arena, root, self.rows[r], not doc.is_null(doc.root)
                )
                continue
            push_json(
                arena, root, self.ctype.store, self.ctype.type, doc, doc.root
            )
        finish_tree(arena, root)
        return ColumnTree(arena^, root)


def push_json(
    mut arena: ArrayArena,
    node: Int,
    store: TypeStore,
    ti: Int,
    doc: Json,
    at: Int,
) raises:
    """Append one JSON value to a (possibly nested) Arrow array."""
    ref t = store.nodes[ti]
    var present = at >= 0 and not doc.is_null(at)
    if store.is_variant(ti):
        # Any JSON value; a JSON `null` here is a null cell, as for every
        # other type, and a variant null only inside an object or array.
        append_variant_json(
            arena, node, doc.dump(at) if present else String(""), present
        )
        return
    if t.kind == TK_PRIMITIVE:
        var d = Datum.none()
        if present:
            d = datum_from_json_prim(
                t.prim, t.precision, t.scale, t.length, doc, at
            )
        append_datum(arena.nodes[node], d, t.prim)
        return

    var r = arena.nodes[node].length
    bit_set(arena.nodes[node].validity, r, present)
    if not present:
        arena.nodes[node].null_count += 1
    arena.nodes[node].length = r + 1
    var kids = arena.nodes[node].children.copy()

    if t.kind == TK_STRUCT:
        for k in range(len(t.fields)):
            ref f = t.fields[k]
            var child_at = -1
            if present:
                child_at = doc.get(at, f.name)
            push_json(arena, kids[k], store, f.type, doc, child_at)
        return

    if t.kind == TK_LIST:
        var n = doc.size(at) if present else 0
        for k in range(n):
            push_json(arena, kids[0], store, t.element, doc, doc.at(at, k))
        arena.nodes[node].offsets.append(Int32(arena.nodes[kids[0]].length))
        return

    # A map: `{"keys": [...], "values": [...]}`, or an object of string keys.
    var entries = kids[0]
    var pair = arena.nodes[entries].children.copy()
    var n = 0
    if present:
        var keys = doc.get(at, "keys")
        var values = doc.get(at, "values")
        if keys >= 0 and values >= 0:
            n = doc.size(keys)
            for k in range(n):
                push_json(arena, pair[0], store, t.key, doc, doc.at(keys, k))
                push_json(
                    arena, pair[1], store, t.value, doc, doc.at(values, k)
                )
        else:
            if store.nodes[t.key].prim != P_STRING:
                raise Error(
                    "iceberg: a map with non-string keys needs the"
                    ' {"keys": [...], "values": [...]} form'
                )
            n = doc.size(at)
            for k in range(n):
                append_datum(
                    arena.nodes[pair[0]],
                    Datum.string_(doc.key_at(at, k)),
                    P_STRING,
                )
                push_json(arena, pair[1], store, t.value, doc, doc.at(at, k))
    arena.nodes[entries].length += n
    arena.nodes[node].offsets.append(Int32(arena.nodes[entries].length))


def finish_tree(mut arena: ArrayArena, node: Int) raises:
    """Pad every buffer in a freshly built tree."""
    var kids = arena.nodes[node].children.copy()
    if len(kids) > 0:
        for k in range(len(kids)):
            finish_tree(arena, kids[k])
    var n = arena.nodes[node].length
    while len(arena.nodes[node].validity) < (n + 7) // 8:
        arena.nodes[node].validity.append(0)
    if arena.nodes[node].type.id == AT_BOOL:
        while len(arena.nodes[node].values) < (n + 7) // 8:
            arena.nodes[node].values.append(0)


def batch_of_columns(var columns: List[ColumnTree]) raises -> RecordBatch:
    """One `RecordBatch` from column trees, nested or not."""
    var batch = RecordBatch()
    if len(columns) == 0:
        return batch^
    batch.num_rows = columns[0].length()
    for k in range(len(columns)):
        if columns[k].length() != batch.num_rows:
            raise Error(
                "iceberg: column '"
                + columns[k].node().name
                + "' has "
                + String(columns[k].length())
                + " values, expected "
                + String(batch.num_rows)
            )
        batch.roots.append(
            move_tree_into(columns[k].arena, columns[k].root, batch.arena)
        )
    return batch^


# ── reading a list<primitive> cell back ─────────────────────────────────────
@fieldwise_init
struct ListCell(Copyable, Movable, Sized):
    """Where one row of a list column sits: its elements are rows
    `start ..< end` of the element array `batch.arena.nodes[node]`.

    A null list and an empty one both have no elements; `valid` tells them
    apart.
    """

    var node: Int
    var start: Int
    var end: Int
    var valid: Bool

    def __len__(self) -> Int:
        return self.end - self.start

    def is_null(self) -> Bool:
        return not self.valid

    def is_valid(self, batch: RecordBatch, k: Int) -> Bool:
        """Whether element `k` of this list (counted from 0) is not null."""
        return batch.arena.nodes[self.node].is_valid(self.start + k)


def list_at(batch: RecordBatch, column: Int, row: Int) raises -> ListCell:
    """Row `row` of the list column `column` (an index into `batch.roots`),
    as the range of its elements in the child array."""
    ref a = batch.column(column)
    if a.type.id != AT_LIST and a.type.id != AT_LARGE_LIST:
        raise Error(
            "iceberg: column '"
            + a.name
            + "' is not a list, it is "
            + String(a.type)
        )
    if row < 0 or row >= a.length:
        raise Error(
            "iceberg: row "
            + String(row)
            + " of column '"
            + a.name
            + "', which has "
            + String(a.length)
        )
    var lo: Int
    var hi: Int
    if a.type.id == AT_LARGE_LIST:
        lo = Int(a.large_offsets[row])
        hi = Int(a.large_offsets[row + 1])
    else:
        lo = Int(a.offsets[row])
        hi = Int(a.offsets[row + 1])
    return ListCell(a.children[0], lo, hi, a.is_valid(row))


def strings_at(
    batch: RecordBatch, column: Int, row: Int
) raises -> Optional[List[String]]:
    """Row `row` of a `list<string>` column; `None` for a null list. A null
    element reads as ""; `list_at` tells it apart."""
    var c = list_at(batch, column, row)
    if not c.valid:
        return None
    ref e = batch.arena.nodes[c.node]
    var id = e.type.id
    if id != AT_UTF8 and id != AT_LARGE_UTF8:
        raise Error(
            "iceberg: strings_at on column '"
            + batch.column(column).name
            + "', whose element is not a string"
        )
    var out = List[String](capacity=len(c))
    for k in range(c.start, c.end):
        if not e.is_valid(k):
            out.append(String())
            continue
        var extent = value_extent(e, k)
        out.append(
            String(
                StringSpan(
                    unsafe_from_utf8=Span(e.values)[extent[0] : extent[1]]
                )
            )
        )
    return out^


def ints_at(
    batch: RecordBatch, column: Int, row: Int
) raises -> Optional[List[Int64]]:
    """Row `row` of a list of `int`, `long`, `date`, `time` or timestamps,
    in the units the element stores; `None` for a null list. A null element
    reads as 0; `list_at` tells it apart."""
    var c = list_at(batch, column, row)
    if not c.valid:
        return None
    ref e = batch.arena.nodes[c.node]
    var out = List[Int64](capacity=len(c))
    for k in range(c.start, c.end):
        out.append(int_at(e, k) if e.is_valid(k) else 0)
    return out^


def floats_at(
    batch: RecordBatch, column: Int, row: Int
) raises -> Optional[List[Float64]]:
    """Row `row` of a `list<float>` or `list<double>` column; `None` for a
    null list. A null element reads as 0; `list_at` tells it apart."""
    var c = list_at(batch, column, row)
    if not c.valid:
        return None
    ref e = batch.arena.nodes[c.node]
    var out = List[Float64](capacity=len(c))
    for k in range(c.start, c.end):
        out.append(float_at(e, k) if e.is_valid(k) else 0.0)
    return out^


def bools_at(
    batch: RecordBatch, column: Int, row: Int
) raises -> Optional[List[Bool]]:
    """Row `row` of a `list<boolean>` column; `None` for a null list. A null
    element reads as False; `list_at` tells it apart."""
    var c = list_at(batch, column, row)
    if not c.valid:
        return None
    ref e = batch.arena.nodes[c.node]
    if e.type.id != AT_BOOL:
        raise Error(
            "iceberg: bools_at on column '"
            + batch.column(column).name
            + "', whose element is not a boolean"
        )
    var out = List[Bool](capacity=len(c))
    for k in range(c.start, c.end):
        out.append(e.is_valid(k) and bit_get(Span(e.values), k))
    return out^
