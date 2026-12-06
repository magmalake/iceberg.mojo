// The Java side of tests/fixtures/isolation_oracle.tsv (#141): two writers on
// one Iceberg table, run through the Java Iceberg core library.
//
// Writer A plans a change on snapshot S (the table after two seed appends).
// Writer B commits something. A then commits with exactly the validations
// Spark turns on for that operation and isolation level, starting from S:
//
//   * copy-on-write DELETE, UPDATE, MERGE (SparkWrite.CopyOnWriteOperation):
//     OverwriteFiles.deleteFile + addFile, conflictDetectionFilter(scan
//     filter), validateFromSnapshot(S), validateNoConflictingData() at
//     serializable only, validateNoConflictingDeletes() at both levels;
//   * merge-on-read DELETE, UPDATE, MERGE (SparkPositionDeltaWrite): RowDelta
//     with the delete file (v2) or deletion vector (v3) for the file holding
//     the row, conflictDetectionFilter(scan filter),
//     validateDataFilesExist(the referenced file), validateFromSnapshot(S),
//     validateDeletedFiles() and validateNoConflictingDeleteFiles() for UPDATE
//     and MERGE, validateNoConflictingDataFiles() at serializable;
//   * overwrite by filter (SparkWrite.OverwriteByFilter, with the
//     validate-from-snapshot-id option): overwriteByRowFilter(region = 'eu'),
//     validateNoConflictingDeletes() at both levels and
//     validateNoConflictingData() at serializable. On an unpartitioned table
//     no file is wholly eu, so Spark cannot run that overwrite at all; the
//     driver deletes the two files iceberg.mojo rewrites explicitly and sets
//     the filter as the conflict-detection filter, which is the closest Java
//     equivalent of iceberg.mojo's copy-on-write overwrite;
//   * dynamic partition overwrite (SparkWrite.DynamicOverwrite, partitioned
//     only): ReplacePartitions, the same two validations.
//
// The conflict-detection filter is what Spark pushes into the scan: the
// WHERE clause for DELETE and UPDATE, and for MERGE ... ON t.id = s.id only
// the ON clause's target-only conjuncts, of which these merges have none, so
// `true` (runtime filters are not part of it). Column `java_mojo_filter`
// repeats each MERGE with the filter iceberg.mojo uses instead (the source
// keys, one `in` per key column), which isolates the filter choice from
// everything else.
//
// No data is written: the files are metadata only (paths, partitions, record
// counts and column bounds mirroring what iceberg.mojo writes for the same
// rows), which is all the validations read. Tables live in an InMemoryCatalog.
//
// Usage: java -cp <jars>:<classes> IsolationOracle > isolation_oracle.tsv

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.ReplacePartitions;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.relocated.com.google.common.util.concurrent.MoreExecutors;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.CharSequenceSet;

public class IsolationOracle {
  static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.required(2, "region", Types.StringType.get()));
  static final String[] REGIONS = {"eu", "us", "apac", "latam", "emea"};

  static final String[] OPS = {
    "delete", "update", "merge_id", "merge_id_region", "overwrite", "dynamic_overwrite"
  };
  static final String[] LEVELS = {"serializable", "snapshot"};
  static final String[] B_ACTIONS = {
    "append_eu_1_2", // rows A's DELETE/UPDATE filter can match
    "append_us_1_2", // another partition / region bounds
    "append_eu_100_101", // same partition, id bounds outside the filter
    "append_eu_500", // a MERGE source key (both merges' 500 / merge_id)
    "append_eu_501", // merge_id_region's key cross product, not a source row
    "mor_delete_row5", // A's target file
    "cow_delete_row5", // A's target file rewritten
    "drop_target_file", // A's target file removed whole (`delete` snapshot)
    "mor_delete_row10", // another file, same partition
    "cow_delete_row10",
    "mor_delete_row11", // another file, another partition
    "cow_delete_row11",
  };

  static InMemoryCatalog catalog;
  // Every operation scans and merges manifests on the calling thread: the
  // shared worker pool polls its futures with 10 ms sleeps, which makes a
  // thousand tiny commits take minutes. Nothing else changes.
  static final ExecutorService DIRECT = MoreExecutors.newDirectExecutorService();
  static int tableCounter = 0;

  public static void main(String[] args) throws Exception {
    catalog = new InMemoryCatalog();
    catalog.initialize("oracle", new HashMap<>());
    catalog.createNamespace(Namespace.of("db"));
    StringBuilder out = new StringBuilder();
    out.append("op\tmode\tlevel\tlayout\tversion\tb\tjava\tjava_mojo_filter\texpect\tnote\n");
    int n = 0;
    for (String op : OPS) {
      for (String mode : modesOf(op)) {
        for (String level : LEVELS) {
          for (String layout : new String[] {"partitioned", "unpartitioned"}) {
            if (op.equals("dynamic_overwrite") && layout.equals("unpartitioned")) {
              continue;
            }
            for (int version : new int[] {2, 3}) {
              for (String b : B_ACTIONS) {
                String java = run(op, mode, level, layout, version, b, false);
                String same = java;
                if (op.startsWith("merge")) {
                  same = run(op, mode, level, layout, version, b, true);
                }
                String note = knownDifference(op, java, same);
                String expect = note.isEmpty() ? java : same;
                out.append(
                    String.join(
                        "\t",
                        op,
                        mode,
                        level,
                        layout,
                        "v" + version,
                        b,
                        java,
                        same,
                        expect,
                        note.isEmpty() ? "-" : note));
                out.append("\n");
                n++;
              }
            }
          }
        }
      }
    }
    System.out.print(out);
    System.err.println(n + " cases");
  }

  /** Why iceberg.mojo is expected to decide a case differently from Java (a
   * code the fixture's header explains), or "" when it is not. */
  static String knownDifference(String op, String java, String mojoFilter) {
    if (op.startsWith("merge") && !java.equals(mojoFilter)) {
      // Spark's MERGE conflict filter is `true` (an ON clause without
      // target-only predicates pushes nothing into the scan); iceberg.mojo's
      // is the source keys, one `in` per key column, which only rules out
      // files that cannot hold a row the merge matches. Java with that filter
      // agrees (java_mojo_filter).
      return "merge_filter";
    }
    return "";
  }

  static String[] modesOf(String op) {
    if (op.equals("overwrite") || op.equals("dynamic_overwrite")) {
      return new String[] {"-"};
    }
    return new String[] {"copy-on-write", "merge-on-read"};
  }

  // ── one case ───────────────────────────────────────────────────────────────
  static String run(
      String op,
      String mode,
      String level,
      String layout,
      int version,
      String b,
      boolean mojoFilter) {
    boolean partitioned = layout.equals("partitioned");
    PartitionSpec spec =
        partitioned
            ? PartitionSpec.builderFor(SCHEMA).identity("region").build()
            : PartitionSpec.unpartitioned();
    Map<String, String> props = new HashMap<>();
    props.put("format-version", Integer.toString(version));
    TableIdentifier id = TableIdentifier.of("db", "t" + (tableCounter++));
    Table t = catalog.createTable(id, SCHEMA, spec, "mem://" + id.name(), props);
    Seed seed = new Seed(t, partitioned);
    long start = t.currentSnapshot().snapshotId();

    writerB(t, seed, b, version, partitioned);
    t.refresh();

    try {
      writerA(t, seed, op, mode, level, version, partitioned, start, mojoFilter);
      return "accept";
    } catch (ValidationException e) {
      return "refuse";
    } finally {
      catalog.dropTable(id, false);
    }
  }

  // ── files ──────────────────────────────────────────────────────────────────
  static int fileCounter = 0;

  static ByteBuffer bound(Type type, Object value) {
    return Conversions.toByteBuffer(type, value);
  }

  /** A data file of rows `ids`, region of each row `region(id)` unless given. */
  static DataFile dataFile(Table t, String name, long[] ids, String[] regions) {
    long lo = Long.MAX_VALUE;
    long hi = Long.MIN_VALUE;
    String rlo = null;
    String rhi = null;
    for (int k = 0; k < ids.length; k++) {
      lo = Math.min(lo, ids[k]);
      hi = Math.max(hi, ids[k]);
      String r = regions[k];
      if (rlo == null || r.compareTo(rlo) < 0) rlo = r;
      if (rhi == null || r.compareTo(rhi) > 0) rhi = r;
    }
    long n = ids.length;
    Map<Integer, Long> counts = Map.of(1, n, 2, n);
    Map<Integer, Long> nulls = Map.of(1, 0L, 2, 0L);
    Map<Integer, ByteBuffer> lower =
        Map.of(1, bound(Types.LongType.get(), lo), 2, bound(Types.StringType.get(), rlo));
    Map<Integer, ByteBuffer> upper =
        Map.of(1, bound(Types.LongType.get(), hi), 2, bound(Types.StringType.get(), rhi));
    DataFiles.Builder builder =
        DataFiles.builder(t.spec())
            .withPath(t.location() + "/data/" + name + "-" + (fileCounter++) + ".parquet")
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(100)
            .withRecordCount(n)
            .withMetrics(new Metrics(n, null, counts, nulls, null, lower, upper));
    if (!t.spec().isUnpartitioned()) {
      if (!rlo.equals(rhi)) {
        throw new IllegalStateException("a partitioned file spans regions");
      }
      builder.withPartitionPath("region=" + rlo);
    }
    return builder.build();
  }

  static String regionOf(long id) {
    return REGIONS[(int) (id % 5)];
  }

  static DataFile rowsFile(Table t, String name, long... ids) {
    String[] regions = new String[ids.length];
    for (int k = 0; k < ids.length; k++) regions[k] = regionOf(ids[k]);
    return dataFile(t, name, ids, regions);
  }

  static DataFile regionFile(Table t, String name, String region, long... ids) {
    String[] regions = new String[ids.length];
    for (int k = 0; k < ids.length; k++) regions[k] = region;
    return dataFile(t, name, ids, regions);
  }

  /** `f`'s ids without `drop` (and with `add`, in the same partition). */
  static DataFile rewrite(Table t, DataFile f, long[] fileIds, long drop, long... add) {
    List<Long> ids = new ArrayList<>();
    List<String> regions = new ArrayList<>();
    for (long id : fileIds) {
      if (id != drop) {
        ids.add(id);
        regions.add(regionOf(id));
      }
    }
    for (long id : add) {
      ids.add(id);
      regions.add(regionOf(fileIds[0]));
    }
    long[] a = new long[ids.size()];
    for (int k = 0; k < a.length; k++) a[k] = ids.get(k);
    return dataFile(t, "rewrite", a, regions.toArray(new String[0]));
  }

  /** What a merge-on-read delete of rows in `f` writes: a position delete
   * file (v2, one per partition, `file_path` bounds as iceberg.mojo keeps
   * them) or a deletion vector (v3). */
  static DeleteFile deletesFor(Table t, DataFile f, int version) {
    FileMetadata.Builder b =
        FileMetadata.deleteFileBuilder(t.spec()).ofPositionDeletes().withRecordCount(1);
    if (!t.spec().isUnpartitioned()) {
      b.withPartition(f.partition());
    }
    if (version >= 3) {
      return b.withPath(t.location() + "/data/dv-" + (fileCounter++) + ".puffin")
          .withFormat(FileFormat.PUFFIN)
          .withFileSizeInBytes(100)
          .withReferencedDataFile(f.location())
          .withContentOffset(4L)
          .withContentSizeInBytes(40L)
          .build();
    }
    int pathId = MetadataColumns.DELETE_FILE_PATH.fieldId();
    int posId = MetadataColumns.DELETE_FILE_POS.fieldId();
    ByteBuffer path = bound(Types.StringType.get(), f.location());
    Map<Integer, ByteBuffer> lower =
        Map.of(pathId, path, posId, bound(Types.LongType.get(), 0L));
    Map<Integer, ByteBuffer> upper =
        Map.of(pathId, path, posId, bound(Types.LongType.get(), 9L));
    return b.withPath(t.location() + "/data/pos-" + (fileCounter++) + ".parquet")
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(100)
        .withMetrics(
            new Metrics(1L, null, Map.of(pathId, 1L, posId, 1L), null, null, lower, upper))
        .build();
  }

  // ── the seed: ids 0..9, then 10..19, regions cycling eu, us, apac, ... ─────
  static class Seed {
    DataFile target; // holds row 0 (and 5)
    long[] targetIds;
    DataFile other; // holds row 10 (and 15): same partition, another file
    long[] otherIds;
    DataFile elsewhere; // holds row 11: another partition
    long[] elsewhereIds;
    List<DataFile> euFiles = new ArrayList<>();
    List<DataFile> all = new ArrayList<>();

    Seed(Table t, boolean partitioned) {
      for (int a = 0; a < 2; a++) {
        var append = t.newAppend().scanManifestsWith(DIRECT);
        int base = a * 10;
        if (partitioned) {
          for (int r = 0; r < 5; r++) {
            long[] ids = {base + r, base + r + 5};
            DataFile f = rowsFile(t, "seed", ids);
            append.appendFile(f);
            all.add(f);
            if (r == 0) euFiles.add(f);
            if (a == 0 && r == 0) {
              target = f;
              targetIds = ids;
            } else if (a == 1 && r == 0) {
              other = f;
              otherIds = ids;
            } else if (a == 1 && r == 1) {
              elsewhere = f;
              elsewhereIds = ids;
            }
          }
        } else {
          long[] ids = new long[10];
          for (int k = 0; k < 10; k++) ids[k] = base + k;
          DataFile f = rowsFile(t, "seed", ids);
          append.appendFile(f);
          all.add(f);
          euFiles.add(f);
          if (a == 0) {
            target = f;
            targetIds = ids;
          } else {
            other = f;
            otherIds = ids;
            elsewhere = f;
            elsewhereIds = ids;
          }
        }
        append.commit();
      }
    }
  }

  // ── writer B ───────────────────────────────────────────────────────────────
  static void writerB(Table t, Seed s, String b, int version, boolean partitioned) {
    switch (b) {
      case "append_eu_1_2":
        t.newAppend().scanManifestsWith(DIRECT).appendFile(regionFile(t, "b", "eu", 1, 2)).commit();
        return;
      case "append_us_1_2":
        t.newAppend().scanManifestsWith(DIRECT).appendFile(regionFile(t, "b", "us", 1, 2)).commit();
        return;
      case "append_eu_100_101":
        t.newAppend().scanManifestsWith(DIRECT).appendFile(regionFile(t, "b", "eu", 100, 101)).commit();
        return;
      case "append_eu_500":
        t.newAppend().scanManifestsWith(DIRECT).appendFile(regionFile(t, "b", "eu", 500)).commit();
        return;
      case "append_eu_501":
        t.newAppend().scanManifestsWith(DIRECT).appendFile(regionFile(t, "b", "eu", 501)).commit();
        return;
      case "mor_delete_row5":
        t.newRowDelta().scanManifestsWith(DIRECT).addDeletes(deletesFor(t, s.target, version)).commit();
        return;
      case "cow_delete_row5":
        t.newOverwrite().scanManifestsWith(DIRECT)
            .deleteFile(s.target)
            .addFile(rewrite(t, s.target, s.targetIds, 5))
            .commit();
        return;
      case "drop_target_file":
        t.newDelete().scanManifestsWith(DIRECT).deleteFile(s.target).commit();
        return;
      case "mor_delete_row10":
        t.newRowDelta().scanManifestsWith(DIRECT).addDeletes(deletesFor(t, s.other, version)).commit();
        return;
      case "cow_delete_row10":
        t.newOverwrite().scanManifestsWith(DIRECT)
            .deleteFile(s.other)
            .addFile(rewrite(t, s.other, s.otherIds, 10))
            .commit();
        return;
      case "mor_delete_row11":
        t.newRowDelta().scanManifestsWith(DIRECT).addDeletes(deletesFor(t, s.elsewhere, version)).commit();
        return;
      case "cow_delete_row11":
        t.newOverwrite().scanManifestsWith(DIRECT)
            .deleteFile(s.elsewhere)
            .addFile(rewrite(t, s.elsewhere, s.elsewhereIds, 11))
            .commit();
        return;
      default:
        throw new IllegalArgumentException("unknown action " + b);
    }
  }

  // ── writer A ───────────────────────────────────────────────────────────────
  /** `region = 'eu' and id < 3`: row 0 only. */
  static Expression deleteFilter() {
    return Expressions.and(Expressions.equal("region", "eu"), Expressions.lessThan("id", 3L));
  }

  /** The conflict-detection filter of each operation, as Spark builds it
   * (or, with `mojoFilter`, as iceberg.mojo does for a MERGE). */
  static Expression conflictFilter(String op, boolean mojoFilter) {
    switch (op) {
      case "delete":
      case "update":
        return deleteFilter();
      case "merge_id":
        // MERGE INTO t USING (eu rows 0, 500) s ON t.id = s.id
        return mojoFilter ? Expressions.in("id", 0L, 500L) : Expressions.alwaysTrue();
      case "merge_id_region":
        // MERGE INTO t USING ((0, eu), (501, us)) s
        //   ON t.id = s.id AND t.region = s.region
        return mojoFilter
            ? Expressions.and(
                Expressions.in("id", 0L, 501L), Expressions.in("region", "eu", "us"))
            : Expressions.alwaysTrue();
      default:
        return Expressions.equal("region", "eu");
    }
  }

  static void writerA(
      Table t,
      Seed s,
      String op,
      String mode,
      String level,
      int version,
      boolean partitioned,
      long start,
      boolean mojoFilter) {
    boolean serializable = level.equals("serializable");
    if (op.equals("overwrite")) {
      OverwriteFiles o = t.newOverwrite().scanManifestsWith(DIRECT).overwriteByRowFilter(Expressions.equal("region", "eu"));
      o.addFile(regionFile(t, "a", "eu", 200, 201));
      if (!partitioned) {
        for (DataFile f : s.all) {
          o.deleteFile(f);
          o.addFile(rewriteWithoutEu(t, f));
        }
        o.conflictDetectionFilter(Expressions.equal("region", "eu"));
      }
      o.validateFromSnapshot(start);
      if (serializable) {
        o.validateNoConflictingDeletes();
        o.validateNoConflictingData();
      } else {
        o.validateNoConflictingDeletes();
      }
      o.commit();
      return;
    }
    if (op.equals("dynamic_overwrite")) {
      ReplacePartitions r = t.newReplacePartitions().scanManifestsWith(DIRECT);
      r.addFile(regionFile(t, "a", "eu", 200, 201));
      r.validateFromSnapshot(start);
      if (serializable) {
        r.validateNoConflictingData();
        r.validateNoConflictingDeletes();
      } else {
        r.validateNoConflictingDeletes();
      }
      r.commit();
      return;
    }

    Expression filter = conflictFilter(op, mojoFilter);
    boolean isDelete = op.equals("delete");
    // The new rows an UPDATE or MERGE writes: row 0 again (as 1000 for the
    // update) and, for a merge, the inserted source row.
    List<DataFile> newRows = new ArrayList<>();
    if (op.equals("update")) {
      newRows.add(regionFile(t, "a", "eu", 1000));
    } else if (op.equals("merge_id")) {
      newRows.add(regionFile(t, "a", "eu", 0, 500));
    } else if (op.equals("merge_id_region")) {
      newRows.add(regionFile(t, "a", "eu", 0));
      newRows.add(regionFile(t, "a", "us", 501));
    }

    if (mode.equals("copy-on-write")) {
      OverwriteFiles o = t.newOverwrite().scanManifestsWith(DIRECT);
      o.deleteFile(s.target);
      o.addFile(rewrite(t, s.target, s.targetIds, 0));
      for (DataFile f : newRows) o.addFile(f);
      o.validateFromSnapshot(start);
      o.conflictDetectionFilter(filter);
      if (serializable) {
        o.validateNoConflictingData();
      }
      o.validateNoConflictingDeletes();
      o.commit();
      return;
    }

    RowDelta d = t.newRowDelta().scanManifestsWith(DIRECT);
    for (DataFile f : newRows) d.addRows(f);
    d.addDeletes(deletesFor(t, s.target, version));
    d.conflictDetectionFilter(filter);
    CharSequenceSet referenced = CharSequenceSet.empty();
    referenced.add(s.target.location());
    d.validateDataFilesExist(referenced);
    d.validateFromSnapshot(start);
    if (!isDelete) {
      d.validateDeletedFiles();
      d.validateNoConflictingDeleteFiles();
    }
    if (serializable) {
      d.validateNoConflictingDataFiles();
    }
    d.commit();
  }

  /** An unpartitioned seed file without its eu rows. */
  static DataFile rewriteWithoutEu(Table t, DataFile f) {
    long lo = Conversions.fromByteBuffer(Types.LongType.get(), f.lowerBounds().get(1));
    List<Long> ids = new ArrayList<>();
    for (long id = lo; id < lo + 10; id++) {
      if (id % 5 != 0) ids.add(id);
    }
    long[] a = new long[ids.size()];
    for (int k = 0; k < a.length; k++) a[k] = ids.get(k);
    return rowsFile(t, "a", a);
  }
}
