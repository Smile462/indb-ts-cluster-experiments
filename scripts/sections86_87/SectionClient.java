import com.google.gson.*;
import java.io.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import java.util.stream.Stream;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.session.Session;
import org.apache.iotdb.session.SessionDataSet;
import org.apache.iotdb.tsfile.file.metadata.ChunkMetadata;
import org.apache.iotdb.tsfile.file.metadata.statistics.Statistics;
import org.apache.iotdb.tsfile.read.TsFileSequenceReader;
import org.apache.iotdb.tsfile.read.common.BatchData;
import org.apache.iotdb.tsfile.read.common.Chunk;
import org.apache.iotdb.tsfile.read.common.Field;
import org.apache.iotdb.tsfile.read.reader.IPageReader;
import org.apache.iotdb.tsfile.read.reader.chunk.ChunkReader;

/** Query boundary RSS sampling and persisted Page/Chunk inspection for 8.6 and 8.7. */
public final class SectionClient {
  private static final Gson G = new Gson();

  public static void main(String[] args) throws Exception {
    if (args[0].equals("inspect")) {
      inspect(Path.of(args[1]), Path.of(args[2]));
      return;
    }
    if (!args[0].equals("serve")) throw new IllegalArgumentException(args[0]);
    Session session = new Session("127.0.0.1", Integer.parseInt(args[1]), "root", "root");
    try {
      session.open();
      BufferedReader commands = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
      signal("@@READY");
      for (String line; (line = commands.readLine()) != null && !line.equals("QUIT"); ) {
        JsonObject request = JsonParser.parseString(line).getAsJsonObject();
        query(session, request);
        signal("@@DONE");
      }
    } finally {
      session.close();
    }
  }

  private static void signal(String marker) {
    System.out.println(marker);
    System.out.flush();
  }

  private static void save(Path output, JsonObject record) throws IOException {
    Path temporary = output.resolveSibling(output.getFileName() + ".tmp");
    Files.writeString(temporary, G.toJson(record), StandardCharsets.UTF_8);
    Files.move(temporary, output, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
  }

  private static long rss(JsonObject record, Path proc, String field, String name) throws IOException {
    for (String line : Files.readAllLines(proc.resolve("status"))) {
      if (line.startsWith(field + ":")) {
        String[] parts = line.trim().split("\\s+");
        if (parts.length != 3 || !parts[2].equals("kB")) break;
        long bytes = Math.multiplyExact(1024L, Long.parseLong(parts[1]));
        record.addProperty(name, bytes);
        return bytes;
      }
    }
    throw new IOException("Missing " + field + " in " + proc);
  }

  private static String sql(JsonObject request, int k, int l) {
    String method = request.get("method").getAsString();
    String aggregate;
    if (method.equals("Raw-K")) {
      aggregate = "kshapeudf(s0,'k'='" + k + "','l'='" + l + "')";
    } else if (method.equals("Raw-M")) {
      aggregate = "kshapemudf(s0,'k'='" + k + "','l'='" + l + "','r'='0.2','edK'='" + (k + 2) + "')";
    } else {
      String level = method.startsWith("Chunk") ? "chunk" : "page";
      String function = method.endsWith("K") ? "lsmkshape" : "lsmmshape";
      aggregate = function + "(s0,'level'='" + level + "','theta_page'='"
          + request.get("theta_page").getAsString() + "','theta_chunk'='"
          + request.get("theta_chunk").getAsString() + "')";
    }
    return "select " + aggregate + " from " + ExperimentClient.DEVICE
        + " where time>=" + request.get("a").getAsLong() + " and time<=" + request.get("b").getAsLong();
  }

  private static void query(Session session, JsonObject request) throws Exception {
    Path out = Path.of(request.get("out").getAsString());
    int k = request.get("k").getAsInt();
    int l = request.get("l").getAsInt();
    String sql = sql(request, k, l);
    Files.writeString(out.resolve("query.sql"), sql + "\n");
    session.setQueryTimeout(request.get("timeout").getAsLong() * 1000);
    JsonObject result = new JsonObject();
    Path proc = request.has("rss_pid") ? Path.of("/proc", request.get("rss_pid").getAsString()) : null;
    if (proc != null) {
      Files.writeString(proc.resolve("clear_refs"), "5\n");
      rss(result, proc, "VmHWM", "rss_start_hwm_bytes");
      rss(result, proc, "VmRSS", "rss_start_bytes");
      save(out.resolve("rss-start.json"), result);
    }

    List<double[]> centers = new ArrayList<>();
    double[] center = new double[l];
    int column = 0;
    long startedAt = System.nanoTime();
    boolean serverTimeout = false;
    try (SessionDataSet rows = session.executeQueryStatement(sql)) {
      result.addProperty("engine_query_id", ExperimentClient.queryId(rows));
      while (rows.hasNext()) {
        for (Field field : rows.next().getFields()) {
          if (field.getDataType() == null) continue;
          double value = Double.parseDouble(field.getStringValue());
          if (!Double.isFinite(value)) throw new IOException("Nonfinite center");
          center[column++] = value;
          if (column == l) {
            centers.add(center);
            center = new double[l];
            column = 0;
          }
        }
      }
    } catch (StatementExecutionException error) {
      if (error.getStatusCode() != 701) throw error;
      serverTimeout = true;
      result.addProperty("server_error", error.getMessage());
    } finally {
      result.addProperty("client_query_seconds", (System.nanoTime() - startedAt) / 1e9);
      if (proc != null) {
        rss(result, proc, "VmHWM", "rss_peak_bytes");
        save(out.resolve("rss-end.json"), result);
      }
    }
    result.addProperty("server_timeout", serverTimeout);
    if (!serverTimeout) {
      if (column != 0 || centers.size() != k) throw new IOException("Unexpected number of centers");
      ExperimentClient.matrix(out.resolve("centers.tsv"), centers);
      if (request.has("samples")) {
        int[] labels = ExperimentClient.assign(
            ExperimentClient.readMatrix(request.get("samples").getAsString(), l), centers);
        long count = (request.get("b").getAsLong() - request.get("a").getAsLong() + 1) / l;
        if (labels.length != count) throw new IOException("Unexpected label count");
        ExperimentClient.labels(out.resolve("labels.csv"), labels);
      }
    }
    save(out.resolve("result.json"), result);
  }

  private static String hex(byte[] bytes) {
    StringBuilder result = new StringBuilder();
    for (byte b : bytes) result.append(String.format("%02x", b & 255));
    return result.toString();
  }

  private static void inspect(Path data, Path output) throws Exception {
    JsonArray chunks = new JsonArray();
    try (Stream<Path> paths = Files.walk(data)) {
      for (Iterator<Path> iterator = paths.filter(p -> p.toString().endsWith(".tsfile")).sorted().iterator();
          iterator.hasNext(); ) {
        Path file = iterator.next();
        try (TsFileSequenceReader reader = new TsFileSequenceReader(file.toString())) {
          for (String device : reader.getAllDevices()) {
            if (!device.equals(ExperimentClient.DEVICE)) throw new IOException("Unexpected device " + device);
            for (List<ChunkMetadata> metadata : reader.readChunkMetadataInDevice(device).values()) {
              for (ChunkMetadata meta : metadata) {
                chunks.add(inspectChunk(data.relativize(file), reader, meta));
              }
            }
          }
        }
      }
    }
    JsonObject record = new JsonObject();
    record.add("chunks", chunks);
    save(output, record);
  }

  private static JsonObject inspectChunk(Path file, TsFileSequenceReader reader, ChunkMetadata meta)
      throws Exception {
    Chunk chunk = reader.readMemChunk(meta);
    ChunkReader pages = new ChunkReader(chunk, null);
    JsonObject record = new JsonObject();
    record.addProperty("file", file.toString().replace('\\', '/'));
    record.addProperty("a", meta.getStartTime());
    record.addProperty("b", meta.getEndTime());
    record.addProperty("points", meta.getNumOfPoints());
    Statistics statistics = meta.getStatistics();
    boolean storedPayload = statistics.journalPayload();
    record.addProperty("payload", storedPayload);
    record.addProperty("chunk_payload", storedPayload && statistics.idx != null
        && statistics.idx.length > 0 && statistics.idx[0] == Integer.MIN_VALUE);
    record.addProperty("encoding", chunk.getHeader().getEncodingType().name());
    record.addProperty("compression", chunk.getHeader().getCompressionType().name());

    JsonArray pageRecords = new JsonArray();
    long count = 0;
    MessageDigest digest = MessageDigest.getInstance("SHA-256");
    ByteBuffer row = ByteBuffer.allocate(16);
    for (IPageReader page : pages.loadPageReaderList()) {
      Statistics stats = page.getStatistics();
      BatchData points = page.getAllSatisfiedPageData();
      int size = points.length();
      if (size == 0 || size != stats.getCount() || points.getTimeByIndex(0) != stats.getStartTime()
          || points.getTimeByIndex(size - 1) != stats.getEndTime()) {
        throw new IOException("Decoded Page does not match its metadata");
      }
      for (int i = 0; i < size; i++) {
        row.clear();
        row.putLong(points.getTimeByIndex(i)).putDouble(points.getDoubleByIndex(i));
        digest.update(row.array());
      }
      JsonObject p = new JsonObject();
      p.addProperty("a", stats.getStartTime());
      p.addProperty("b", stats.getEndTime());
      p.addProperty("points", size);
      p.addProperty("payload", stats.journalPayload());
      p.addProperty("data_sha256", hex(digest.digest()));
      pageRecords.add(p);
      count += size;
    }
    if (count != meta.getNumOfPoints()) throw new IOException("Chunk/Page point count differs: " + file);
    record.add("pages", pageRecords);
    return record;
  }
}
