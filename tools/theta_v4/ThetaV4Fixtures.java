// The datasketches-java cross-check of tests/fixtures/theta_v4: every case in
// make_fixtures.py, built with Java's UpdateSketch and written both compressed
// (serial version 4, `toByteArrayCompressed`) and plain (serial version 3,
// `toByteArray`) into a scratch directory. Prints one JSON object per case.
// Run by make_fixtures.py, which checks the bytes against the C++ ones.
//
//     java -cp <datasketches-java>:<datasketches-memory>:<classes> \
//         ThetaV4Fixtures <out dir>

import java.io.FileOutputStream;
import java.io.IOException;

import org.apache.datasketches.theta.CompactSketch;
import org.apache.datasketches.theta.UpdateSketch;

public class ThetaV4Fixtures {
    static void write(String path, byte[] bytes) throws IOException {
        try (FileOutputStream out = new FileOutputStream(path)) {
            out.write(bytes);
        }
    }

    static void emit(String dir, String name, UpdateSketch s) throws IOException {
        CompactSketch c = s.compact(true, null);
        write(dir + "/java_" + name + ".v4.bin", c.toByteArrayCompressed());
        write(dir + "/java_" + name + ".v3.bin", c.toByteArray());
        System.out.println(
            "{\"name\":\"java_" + name + "\",\"retained\":"
                + c.getRetainedEntries(true) + ",\"theta\":" + c.getThetaLong()
                + ",\"estimate\":\"" + Double.toString(c.getEstimate()) + "\"}");
    }

    static UpdateSketch longs(int lgK, long start, long end) {
        UpdateSketch s = UpdateSketch.builder().setNominalEntries(1 << lgK).build();
        for (long i = start; i < end; i++) {
            s.update(i);
        }
        return s;
    }

    public static void main(String[] args) throws IOException {
        String dir = args[0];
        emit(dir, "longs_8", longs(12, 0, 8));
        emit(dir, "longs_100", longs(12, 0, 100));
        emit(dir, "longs_300_lgk9", longs(9, 0, 300));
        emit(dir, "longs_1000_lgk5", longs(5, 0, 1000));
        UpdateSketch abc = UpdateSketch.builder().build();
        abc.update("a");
        abc.update("b");
        abc.update("c");
        emit(dir, "strings_abc", abc);
    }
}
