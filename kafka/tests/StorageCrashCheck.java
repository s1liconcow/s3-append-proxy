package io.s3append.kafka;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.util.*;

/** Capture production storage operations and cold-replay each possible committed prefix. */
public class StorageCrashCheck {
    public static void main(String[] args) throws Exception {
        var commands = new PipedInputStream(64 * 1024);
        var send = new PipedOutputStream(commands);
        var receipts = new PipedInputStream();
        var reply = new PipedOutputStream(receipts);
        var groups = new ArrayList<byte[]>();
        Thread receiver = new Thread(() -> {
            try (var read = new DataInputStream(commands)) {
                while (true) {
                    int size = read.readInt();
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
            System.out.println("PASS oversized Kafka batch and truncation at " + (groups.size()-1) + " crash boundaries");
        } finally {
            Storage.removeTree(root);
        }
    }
}
