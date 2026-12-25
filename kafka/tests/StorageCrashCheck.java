package io.s3append.kafka;

import org.apache.kafka.server.common.RequestLocal;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/** Capture production storage operations and cold-replay each possible committed prefix. */
public class StorageCrashCheck {
    public static void main(String[] args) throws Exception {
        var commands = new PipedInputStream(64 * 1024);
        var send = new PipedOutputStream(commands);
        var receipts = new PipedInputStream();
        var reply = new PipedOutputStream(receipts);
        var groups = Collections.synchronizedList(new ArrayList<byte[]>());
        var early = new AtomicInteger();
        Thread receiver = new Thread(() -> {
            try (var read = new DataInputStream(commands)) {
                while (true) {
                    int word = read.readInt(), size = word & Integer.MAX_VALUE;
                    if (word < 0) early.incrementAndGet();
                    byte[] frame = read.readNBytes(size);
                    if (frame.length != size) throw new EOFException();
                    groups.add(frame);
                    reply.write(1);
                    reply.flush();
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
        receiver.setDaemon(true);
        receiver.start();
        var writer = new JournalWriter(send, new DataInputStream(receipts));
        Path root = Files.createTempDirectory("gateway-prefix-test");
        Path live = root.resolve("live");
        try {
            Path relative = Path.of("data-0", "topic-0", "0.log");
            Path file = live.resolve(relative);
            Files.createDirectories(file.getParent());
            Files.createFile(file);
            Storage.install(new Storage(live, Set.of("data-0"), writer));
            byte[] first = {1, 2, 3}, large = new byte[(8 << 20) + 19];
            new Random(177).nextBytes(large);
            Storage.created(file);
            Storage.append(file, 0, ByteBuffer.wrap(first));
            Storage.append(file, first.length, ByteBuffer.wrap(large));
            int published = groups.size();
            Storage.truncate(file, 2);
            if (published <= 3) throw new AssertionError("did not reach the staged publication path");
            for (int prefix = 2; prefix <= groups.size(); prefix++) {
                Path target = root.resolve("restore-" + prefix);
                var tape = new ByteArrayOutputStream();
                var data = new DataOutputStream(tape);
                for (byte[] group : groups.subList(0, prefix)) {
                    data.writeInt(group.length);
                    data.write(group);
                }
                data.writeInt(0);
                var input = new DataInputStream(new ByteArrayInputStream(tape.toByteArray()));
                new Storage(target, Set.of("data-0"), null).replay(input);
                byte[] restored = Files.readAllBytes(target.resolve(relative));
                if (prefix < published && !Arrays.equals(restored, first)) throw new AssertionError("partial visibility");
                if (prefix == published && (restored.length != first.length + large.length
                        || !Arrays.equals(restored, 0, first.length, first, 0, first.length)
                        || !Arrays.equals(restored, first.length, restored.length, large, 0, large.length)))
                    throw new AssertionError("published batch mismatch");
                if (prefix > published && !Arrays.equals(restored, new byte[]{1, 2})) throw new AssertionError("truncation");
                if (Files.exists(target.resolve("stage"))) throw new AssertionError("abandoned stage in projection");
            }
            checkTogether(groups, early, live);
            System.out.println("PASS oversized Kafka batch and truncation at " + (groups.size()-1) + " crash boundaries");
        } finally {
            Storage.removeTree(root);
        }
    }

    /** Appends of one request share groups, return after their own commit and keep their order. */
    private static void checkTogether(List<byte[]> groups, AtomicInteger early, Path live) throws Exception {
        int before = groups.size();
        // More appends than threads. The first ones each fill a group.
        var appends = new ArrayList<Function<RequestLocal, Integer>>();
        for (int i = 0; i < 200; i++) {
            int partition = i;
            Path file = live.resolve(Path.of("data-0", "many-" + i, "0.log"));
            byte[] records = new byte[i < 20 ? 250_000 : 100];
            Arrays.fill(records, (byte) i);
            appends.add(local -> {
                try {
                    Storage.append(file, 0, ByteBuffer.wrap(records));
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
                byte[] name = ("many-" + partition + "/").getBytes();
                synchronized (groups) {
                    if (groups.subList(before, groups.size()).stream().noneMatch(group -> contains(group, name)))
                        throw new AssertionError("append returned before its commit");
                }
                return partition;
            });
        }
        var results = Storage.together(appends, RequestLocal.noCaching());
        for (int i = 0; i < appends.size(); i++) {
            if (results.get(i) != i) throw new AssertionError("results changed their order");
        }
        if (groups.size() - before >= appends.size()) throw new AssertionError("no append shared a group");
        if (early.get() == 0) throw new AssertionError("no group was sent ahead");
    }

    private static boolean contains(byte[] group, byte[] name) {
        return new String(group, StandardCharsets.ISO_8859_1).contains(new String(name, StandardCharsets.ISO_8859_1));
    }
}
