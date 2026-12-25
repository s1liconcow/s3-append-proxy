package io.s3append.kafka;

import org.apache.kafka.common.KafkaException;
import org.apache.kafka.server.common.RequestLocal;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Function;
import java.util.regex.Pattern;
import static java.nio.file.StandardOpenOption.WRITE;

/** Kafka segment and metadata operations recorded at their native publication boundaries. */
public final class Storage {
    private static final int CREATE = 1, APPEND = 2, TRUNCATE = 3, REPLACE = 4,
            MOVE = 5, MOVE_DIR = 6, REMOVE = 7, MTIME = 8, APPEND_STAGED = 9, DIRECTORY = 10;
    private static final int CHUNK = 1 << 20;
    private static final int DIRECT_BATCH = 8 << 20;
    private static final Pattern INDEX = Pattern.compile("[0-9]+\\.(?:index|timeindex)(?:\\..+)?");
    private static final Pattern TXN_INDEX = Pattern.compile("[0-9]+\\.txnindex(?:\\..+)?");
    private static final ByteBuffer EMPTY = ByteBuffer.allocate(0);
    private static final Pattern SEGMENT = Pattern.compile("[0-9]+\\.log(?:\\..+)?");
    private static volatile Storage active;
    /** A request with more partitions than free threads appends the others on its own thread. */
    private static final Executor APPENDERS = new ThreadPoolExecutor(0, 64, 60, TimeUnit.SECONDS,
            new SynchronousQueue<>(), task -> {
                Thread thread = new Thread(task, "s3-append-partition");
                thread.setDaemon(true);
                return thread;
            }, new ThreadPoolExecutor.CallerRunsPolicy());
    private final Path root;
    private final Set<String> dirs;
    private final JournalWriter journal;

    Storage(Path root, Set<String> dirs, JournalWriter journal) {
        this.root = root;
        this.dirs = Set.copyOf(dirs);
        this.journal = journal;
    }

    static void install(Storage storage) { active = storage; }

    private String key(Path file) {
        Path path = file.toAbsolutePath().normalize();
        if (!path.startsWith(root)) return null;
        Path relative = root.relativize(path);
        if (relative.getNameCount() < 2 || !dirs.contains(relative.getName(0).toString())) return null;
        return relative.toString();
    }

    private Path resolve(String key) throws IOException {
        Path relative = Path.of(key);
        if (relative.isAbsolute() || relative.getNameCount() < 2 || !relative.normalize().equals(relative)
                || (!dirs.contains(relative.getName(0).toString()) && !relative.getName(0).toString().equals("stage"))
                || !root.resolve(relative).normalize().startsWith(root)) {
            throw new IOException("invalid journal path " + key);
        }
        return root.resolve(relative);
    }

    private static JournalWriter.Event event(int type, String key, long position, long time,
                                             String target, ByteBuffer payload) throws IOException {
        var header = new ByteArrayOutputStream();
        var data = new DataOutputStream(header);
        data.writeByte(type);
        data.writeUTF(key);
        data.writeLong(position);
        data.writeLong(time);
        if (target != null) data.writeUTF(target);
        data.writeInt(payload.remaining());
        return new JournalWriter.Event(header.toByteArray(), payload.duplicate());
    }

    private void submit(int type, String key, long position, String target, ByteBuffer payload) throws IOException {
        journal.commit(List.of(event(type, key, position, System.currentTimeMillis(), target, payload)));
    }

    private static boolean segment(Path p) { return SEGMENT.matcher(p.getFileName().toString()).matches(); }
    private static boolean index(Path p) {
        return INDEX.matcher(p.getFileName().toString()).matches();
    }

    public static void created(Path path) throws IOException {
        Storage s = active;
        if (s == null || !segment(path)) return;
        String key = s.key(path);
        if (key != null) s.submit(CREATE, key, 0, null, EMPTY);
    }

    public static void append(Path path, long position, ByteBuffer records) throws IOException {
        Storage s = active;
        if (s == null || !records.hasRemaining()) return;
        String key = s.key(path);
        if (key == null) return;
        if (records.remaining() <= DIRECT_BATCH) {
            s.submit(APPEND, key, position, null, records);
        } else {
            // Publish very large batches atomically without a second batch-sized heap allocation.
            String staged = s.stage(new BufferInput(records));
            s.submit(APPEND_STAGED, key, position, staged, EMPTY);
        }
    }

    public static void truncate(Path path, long size) throws IOException {
        Storage s = active;
        if (s == null) return;
        String key = s.key(path);
        if (key != null) s.submit(TRUNCATE, key, size, null, EMPTY);
    }

    public static void modified(Path path, long millis) throws IOException {
        Storage s = active;
        if (s == null) return;
        String key = s.key(path);
        if (key != null) s.submit(MTIME, key, millis, null, EMPTY);
    }

    /**
     * Run the appends of one request at the same time, so that their commits can share a group.
     * Each append still returns only after its own commit. Results keep the order of the appends.
     */
    public static <T> List<T> together(List<Function<RequestLocal, T>> appends, RequestLocal local) {
        List<FutureTask<T>> others = new ArrayList<>();
        for (var append : appends.subList(1, appends.size())) {
            // The buffers of the request belong to its own thread.
            others.add(new FutureTask<>(() -> append.apply(RequestLocal.noCaching())));
        }
        others.forEach(APPENDERS::execute);
        List<T> results = new ArrayList<>();
        results.add(appends.get(0).apply(local));
        for (var other : others) {
            try {
                results.add(other.get());
            } catch (InterruptedException | ExecutionException e) {
                throw new KafkaException("append did not finish", e);
            }
        }
        return results;
    }

    private String stage(InputStream in) throws IOException {
        String staged = "stage/" + UUID.randomUUID();
        byte[] chunk = new byte[CHUNK];
        long offset = 0;
        for (int n; (n = in.readNBytes(chunk, 0, chunk.length)) != 0; ) {
            submit(APPEND, staged, offset, null, ByteBuffer.wrap(chunk, 0, n));
            offset += n;
        }
        return staged;
    }

    public static void snapshot(Path file) throws IOException {
        Storage s = active;
        if (s == null) return;
        String key = s.key(file);
        if (key == null) return;
        try {
            s.replace(key, file);
        } catch (IOException e) {
            JournalWriter.fatal(e);
        }
    }

    private void replace(String key, Path file) throws IOException {
        if (Files.size(file) <= CHUNK) {
            submit(REPLACE, key, 0, null, ByteBuffer.wrap(Files.readAllBytes(file)));
        } else {
            try (InputStream in = Files.newInputStream(file)) {
                submit(MOVE, stage(in), 0, key, EMPTY);
            }
        }
    }

    public static void moved(Path source, Path target) throws IOException {
        Storage s = active;
        if (s == null) return;
        String from = s.key(source), to = s.key(target);
        if (to == null && from == null) return;
        if (to == null || from == null) {
            JournalWriter.fatal(new IOException("move crosses gateway storage boundary"));
        }
        if (index(target)) return; // Kafka regenerates these from authoritative batch and producer state.
        if (Files.isDirectory(target)) {
            s.submit(MOVE_DIR, from, 0, to, EMPTY);
        } else if (segment(source) || TXN_INDEX.matcher(source.getFileName().toString()).matches()
                || target.getFileName().toString().endsWith(".deleted")) {
            s.submit(MOVE, from, 0, to, EMPTY);
        } else {
            // Kafka publishes checkpoints, topic IDs, election votes and frozen KRaft
            // snapshots by replacing a file after writing its private temporary.
            snapshot(target);
        }
    }

    public static void removed(Path path) throws IOException {
        Storage s = active;
        if (s == null || index(path)) return;
        String key = s.key(path);
        if (key != null) s.submit(REMOVE, key, 0, null, EMPTY);
    }

    public static boolean deleteIfExists(Path path) throws IOException {
        boolean existed = Files.deleteIfExists(path);
        if (existed) removed(path);
        return existed;
    }

    public static void delete(Path path) throws IOException {
        Files.delete(path);
        removed(path);
    }

    void bootstrap() throws IOException {
        List<JournalWriter.Event> files = new ArrayList<>();
        for (String dir : new TreeSet<>(dirs)) {
            try (var paths = Files.walk(root.resolve(dir))) {
                for (Path path : paths.filter(Files::isRegularFile).sorted().toList()) {
                    files.add(event(REPLACE, key(path), 0, Files.getLastModifiedTime(path).toMillis(), null,
                            ByteBuffer.wrap(Files.readAllBytes(path))));
                }
            }
        }
        journal.commit(files);
    }

    // This tree is a private, validated cold replay. Kafka has not opened its files.
    void writeCheckpoint(Path output) throws IOException {
        byte[] chunk = new byte[CHUNK];
        try (var out = new DataOutputStream(new BufferedOutputStream(
                Files.newOutputStream(output, StandardOpenOption.CREATE_NEW)))) {
            for (String dir : new TreeSet<>(dirs)) {
                Files.walkFileTree(root.resolve(dir), new SimpleFileVisitor<>() {
                    @Override public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                        if (!attrs.isRegularFile()) throw new IOException("unexpected file in Kafka projection: " + file);
                        String name = key(file);
                        long time = attrs.lastModifiedTime().toMillis();
                        try (InputStream in = Files.newInputStream(file)) {
                            long offset = 0;
                            int n;
                            do {
                                n = in.readNBytes(chunk, 0, chunk.length);
                                if (offset > 0 && n == 0) break;
                                writeGroup(out, event(offset == 0 ? REPLACE : APPEND, name, offset,
                                        time, null, ByteBuffer.wrap(chunk, 0, n)));
                                offset += n;
                            } while (n == chunk.length);
                        }
                        return FileVisitResult.CONTINUE;
                    }

                    @Override public FileVisitResult postVisitDirectory(Path path, IOException error) throws IOException {
                        if (error != null) throw error;
                        String name = key(path);
                        if (name != null) writeGroup(out, event(DIRECTORY, name, 0,
                                Files.getLastModifiedTime(path).toMillis(), null, EMPTY));
                        return FileVisitResult.CONTINUE;
                    }
                });
            }
        }
    }

    private static void writeGroup(DataOutputStream out, JournalWriter.Event e) throws IOException {
        out.writeInt(4 + e.size());
        out.writeInt(JournalWriter.MAGIC);
        out.write(e.header());
        ByteBuffer data = e.payload();
        if (data.hasRemaining()) out.write(data.array(), data.arrayOffset() + data.position(), data.remaining());
    }

    void replay(DataInputStream stream) throws IOException {
        for (int length; (length = stream.readInt()) != 0; ) {
            if (length < 5 || length > JournalWriter.MAX_FRAME) throw new IOException("invalid group length");
            byte[] bytes = new byte[length];
            stream.readFully(bytes);
            try (var group = new DataInputStream(new ByteArrayInputStream(bytes))) {
                if (group.readInt() != JournalWriter.MAGIC) throw new IOException("unsupported gateway journal");
                while (group.available() > 0) apply(group);
            }
        }
        // A crash between staging and publication can leave private chunks.
        // No future operation can refer to these writer-local intent IDs.
        removeTree(root.resolve("stage"));
    }

    private void apply(DataInputStream group) throws IOException {
        int type = group.readUnsignedByte();
        Path path = resolve(group.readUTF());
        long position = group.readLong(), time = group.readLong();
        Path target = switch (type) {
            case MOVE, MOVE_DIR, APPEND_STAGED -> resolve(group.readUTF());
            default -> null;
        };
        int size = group.readInt();
        if (size < 0 || size > group.available()) throw new IOException("invalid operation length");
        byte[] bytes = group.readNBytes(size);
        Files.createDirectories(path.getParent());
        switch (type) {
            case DIRECTORY -> Files.createDirectories(path);
            case CREATE -> {
                if (!Files.exists(path)) Files.createFile(path);
            }
            case REPLACE -> Files.write(path, bytes);
            case APPEND, APPEND_STAGED -> {
                try (var out = FileChannel.open(path, StandardOpenOption.CREATE, WRITE)) {
                    if (out.size() != position) throw new IOException("non-contiguous Kafka log " + path);
                    out.position(position);
                    if (type == APPEND) {
                        ByteBuffer data = ByteBuffer.wrap(bytes);
                        while (data.hasRemaining()) out.write(data);
                    } else {
                        try (var output = java.nio.channels.Channels.newOutputStream(out)) {
                            Files.copy(target, output);
                        }
                        Files.delete(target);
                    }
                }
            }
            case TRUNCATE -> {
                try (var out = FileChannel.open(path, WRITE)) {
                    if (position < 0 || position > out.size()) throw new IOException("invalid Kafka truncation");
                    out.truncate(position);
                }
            }
            case MOVE, MOVE_DIR -> {
                Files.createDirectories(target.getParent());
                if (type == MOVE_DIR && !Files.exists(path)) Files.createDirectory(path);
                Files.move(path, target, StandardCopyOption.REPLACE_EXISTING);
                return;
            }
            case REMOVE -> { removeTree(path); return; }
            case MTIME -> time = position;
            default -> throw new IOException("unknown Kafka journal operation " + type);
        }
        Files.setLastModifiedTime(path, FileTime.fromMillis(time));
    }

    static void removeTree(Path path) throws IOException {
        if (Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)) {
            try (var children = Files.newDirectoryStream(path)) {
                for (Path child : children) removeTree(child);
            }
        }
        Files.deleteIfExists(path);
    }

    private static final class BufferInput extends InputStream {
        private final ByteBuffer value;
        private BufferInput(ByteBuffer value) { this.value = value.duplicate(); }
        @Override public int read() { return value.hasRemaining() ? value.get() & 255 : -1; }
        @Override public int read(byte[] b, int off, int len) {
            if (len == 0) return 0;
            if (!value.hasRemaining()) return -1;
            int n = Math.min(len, value.remaining());
            value.get(b, off, n);
            return n;
        }
    }
}
