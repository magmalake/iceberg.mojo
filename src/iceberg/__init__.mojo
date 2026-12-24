"""Native Apache Iceberg: metadata, planning, and rows — the `iceberg` package of iceberg.mojo.

Part of magmalake: data lake building blocks in Mojo.

```mojo
from iceberg.catalog.filesystem import Table

def main() raises:
    var t = Table.load_local("/warehouse/db/orders")
    var rows = t.scan().filter('[">","id",2]').to_table()
    print(rows.to_csv())
```

Reads format versions 1, 2 and 3, and tolerates the parts of v4 the spec
already tells readers to tolerate: metadata, snapshots, partition transforms,
expressions, manifests, scan planning, Puffin deletion vectors, and the data
files themselves — over local files, S3, GCS, Azure or HTTP, from a filesystem
layout or a live REST catalog.

Writes v2 and v3: `create_table`, `append`, `delete_where` (copy-on-write, or
merge-on-read with deletion vectors on v3 and position delete files on v2),
`delete_by_equality`, `overwrite`, `dynamic_partition_overwrite`,
`update` and `merge` (both modes), and `expire_snapshots`, each committed optimistically against a filesystem layout
or a REST catalog — and schema changes (`UpdateSchema`: add, rename, make
optional, widen, delete, move, set defaults), partition spec changes
(`UpdateSpec`: add, remove, rename) and branch and tag changes
(`ManageSnapshots`) through the same commit paths; every write can go to a
branch other than `main`.
"""

from iceberg.append import (
    AppendResult,
    metadata_file_name,
    next_metadata_version,
    prepare_append,
    write_and_prepare_append,
)
from iceberg.batch import (
    ColumnBuilder,
    ListCell,
    NestedBuilder,
    array_from_datums,
    batch_of,
    batch_of_columns,
    bools_at,
    floats_at,
    ints_at,
    list_at,
    strings_at,
)
from iceberg.commit import (
    RemovedFile,
    FileChanges,
    OP_DELETE,
    OP_OVERWRITE,
    STALE_REMOVAL,
    is_stale_removal,
    prepare_commit,
)
from iceberg.delete import (
    MODE_COPY_ON_WRITE,
    MODE_MERGE_ON_READ,
    PROP_DELETE_MODE,
    RowDelete,
    delete_mode_of,
    plan_delete,
    plan_delete_where,
    plan_dynamic_partition_overwrite,
    plan_overwrite,
    plan_row_deletes,
    prepare_delete,
    prepare_delete_from,
    prepare_dynamic_partition_overwrite,
    prepare_equality_delete,
    prepare_overwrite,
    write_equality_deletes,
    write_deletion_vectors,
    write_position_deletes,
)
from iceberg.expressions import (
    ColumnMetrics,
    Expr,
    FieldSummary,
    InclusiveMetricsEvaluator,
    ManifestEvaluator,
    ResidualEvaluator,
    bind,
    parse_filter,
    project_inclusive,
    project_strict,
    rewrite_not,
)
from iceberg.isolation import (
    ISOLATION_SERIALIZABLE,
    ISOLATION_SNAPSHOT,
    PROP_DELETE_ISOLATION,
    PROP_MERGE_ISOLATION,
    PROP_UPDATE_ISOLATION,
    VALIDATION_FAILED,
    ConflictCheck,
    PlannedChange,
    apply_planned,
    delete_isolation_level,
    is_validation_failure,
    merge_isolation_level,
    update_isolation_level,
    validate_concurrent,
)
from iceberg.inspect import METADATA_TABLES, batch_json, metadata_table
from iceberg.io import FileIO, IOCounts, strip_scheme
from objectstore.fileio import InputFile
from objectstore.local import LocalInputFile
from iceberg.metadata_log import (
    DEFAULT_PREVIOUS_VERSIONS_MAX,
    DELETE_AFTER_COMMIT,
    PREVIOUS_VERSIONS_MAX,
    trim_metadata_log,
)
from iceberg.kernels import (
    arrow_type_for,
    cast_array,
    concat_into,
    constant_array,
    filter_array,
)
from iceberg.json import Json, parse_json
from iceberg.nested import (
    ColumnTree,
    ColumnType,
    cast_column,
    cell_datum,
    cell_json,
    concat_tree,
    filter_tree,
    flatten_leaf,
    null_tree,
    subtree_copy,
)
from iceberg.maintain import (
    DEFAULT_MAX_SNAPSHOT_AGE_MS,
    DEFAULT_MIN_SNAPSHOTS_TO_KEEP,
    ExpirePolicy,
    ExpireResult,
    ExpiryPlan,
    MAX_REF_AGE_MS,
    MAX_SNAPSHOT_AGE_MS,
    MIN_SNAPSHOTS_TO_KEEP,
    NO_AGE_LIMIT,
    choose_expired,
    delete_expired_files,
    expire_snapshots,
    expire_with_policy,
    plan_expiry,
)
from iceberg.orphans import (
    DEFAULT_ORPHAN_AGE_MS,
    ListedFile,
    MIN_ORPHAN_AGE_MS,
    OrphanOptions,
    OrphanResult,
    PREFIX_MISMATCH_ERROR,
    PREFIX_MISMATCH_IGNORE,
    delete_orphan_files,
    list_with_times,
    plan_orphan_files,
    referenced_locations,
    remove_orphan_files,
)
from iceberg.manage_snapshots import (
    ManageSnapshots,
    RefCommit,
    branch_state,
    onto_branch,
    prepare_ref_update,
    ref_update_body,
)
from iceberg.manifest import (
    DATA_FILE_WIRE_VERSION,
    DataFile,
    Manifest,
    ManifestEntry,
    ManifestFile,
    read_manifest,
    read_manifest_io,
    read_manifest_list,
    read_manifest_list_io,
    decode_data_files,
    encode_data_files,
)
from iceberg.manifest_write import (
    WrittenManifest,
    manifest_entry_schema_json,
    manifest_list_schema_json,
    write_manifest,
    write_manifest_list,
)
from iceberg.metadata import (
    Snapshot,
    SnapshotRef,
    TableMetadata,
    SUPPORTED_FORMAT_VERSION,
)
from iceberg.puffin import (
    BlobMetadata,
    PuffinFile,
    PuffinWriter,
    deleted_positions,
    read_deletion_vector,
    read_theta_sketch,
)
from iceberg.read import (
    NameMapping,
    ScanColumn,
    ScanOptions,
    ScanResult,
    arrow_type_of,
    is_metadata_column,
    read_data_file,
    read_data_file_table,
)
from iceberg.row_update import (
    PROP_MERGE_MODE,
    PROP_UPDATE_MODE,
    Assignment,
    MergeMatches,
    MergeResult,
    merge_mode_of,
    parse_assignments,
    plan_merge,
    plan_merge_matches,
    plan_merge_on,
    plan_update,
    plan_update_where,
    prepare_merge,
    prepare_update,
    update_mode_of,
)
from iceberg.scan import FileScanTask, TableScan
from iceberg.schema import Schema
from iceberg.stats import (
    column_ndv,
    read_column_sketch,
    set_statistics_body,
    with_statistics,
    write_table_stats,
)
from iceberg.theta import (
    CompactThetaSketch,
    ThetaSketch,
    ThetaUnion,
    theta_union,
)
from iceberg.write import (
    WriteOptions,
    partition_path,
    truncate_lower,
    truncate_upper,
    write_data_files,
)
from iceberg.transforms import (
    PartitionField,
    PartitionSpec,
    SortOrder,
    Transform,
    bucket_of,
    parse_transform,
)
from iceberg.types import NestedField, TypeStore
from iceberg.update_schema import (
    SchemaCommit,
    UpdateSchema,
    prepare_schema_update,
    schema_update_body,
)
from iceberg.update_spec import (
    SpecCommit,
    UpdateSpec,
    prepare_spec_update,
    spec_update_body,
)
from iceberg.values import Datum, compare
from iceberg.variant import check_variant_rules, variant_at, variant_json
from iceberg.view import (
    SqlViewRepresentation,
    UnknownViewRepresentation,
    ViewHistoryEntry,
    ViewMetadata,
    ViewProperties,
    ViewRepresentation,
    ViewVersion,
    new_view_metadata_location,
    read_view_metadata,
    write_view_metadata,
)
