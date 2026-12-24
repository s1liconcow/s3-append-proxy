package io.s3append.kafka;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.WritableByteChannel;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;

/** One ordered publication stream per Kafka node. Callers retain their buffers until receipt. */
final class JournalWriter {
    static final int MAGIC = 0x4b475731; // KGW1
    static final int MAX_FRAME = 128 << 20;
    /** Tells the worker that another group follows before the receipt. */
    private static final int FOLLOWED = 1 << 31;
    private static final int GROUP_TARGET = 256 * 1024 - 8;
    private final ArrayBlockingQueue<Call> queue = new ArrayBlockingQueue<>(256);
    private final DataOutputStream out;
    private final WritableByteChannel payloads;
    private final DataInputStream receipts;

    record Event(byte[] header, ByteBuffer payload) {
        int size() { return Math.addExact(header.length, payload.remaining()); }
    }
    private record Call(List<Event> events, int size, CompletableFuture<Void> done) {}

    JournalWriter(OutputStream commands, DataInputStream receipts) {
        out = new DataOutputStream(new BufferedOutputStream(commands, 64 * 1024));
        payloads = Channels.newChannel(out);
        this.receipts = receipts;
        Thread worker = new Thread(this::run, "s3-append-group-commit");
        worker.setDaemon(true);
        worker.start();
    }

    void commit(List<Event> events) {
        int bytes = 0;
        for (Event event : events) bytes = Math.addExact(bytes, event.size());
        if (bytes > MAX_FRAME - 4 || events.isEmpty()) throw new IllegalArgumentException("invalid journal group");
        Call call = new Call(events, bytes, new CompletableFuture<>());
        try {
            queue.put(call);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fatal(e);
        }
        call.done.join();
    }

    private void run() {
        try {
            // Groups that the worker has and that wait for their receipt, oldest first.
            var sent = new ArrayDeque<List<Call>>();
            while (true) {
                List<Call> group = new ArrayList<>();
                Call first = queue.take();
                group.add(first);
                int length = 4 + first.size;
                // Requests arriving while the previous append was in flight share its successor.
                Call next;
                while ((next = queue.peek()) != null && length + next.size <= GROUP_TARGET) {
                    group.add(queue.remove());
                    length += next.size;
                }
                // Waiting cannot add to a group that is full already. The worker prepares it
                // while the previous one commits.
                boolean followed = fullGroupWaits();
                out.writeInt(followed ? length | FOLLOWED : length);
                out.writeInt(MAGIC);
                for (Call call : group) {
                    for (Event event : call.events) {
                        out.write(event.header);
                        while (event.payload.hasRemaining()) payloads.write(event.payload);
                    }
                }
                out.flush();
                sent.add(group);
                while (sent.size() > (followed ? 1 : 0)) {
                    if (receipts.read() != 1) throw new IOException("lost storage writer or Raft commit receipt");
                    for (Call call : sent.remove()) call.done.complete(null);
                }
            }
        } catch (Throwable failure) {
            fatal(failure);
        }
    }

    private boolean fullGroupWaits() {
        int length = 4;
        for (Call call : queue) {
            if ((length = Math.addExact(length, call.size)) > GROUP_TARGET) return true;
        }
        return false;
    }

    // Some upstream checkpoint paths log and swallow IOExceptions. They must never
    // continue serving after an ambiguous commit or a displaced journal cursor.
    static void fatal(Throwable failure) {
        System.err.println("Kafka gateway storage failure; stopping node: " + failure);
        failure.printStackTrace(System.err);
        Runtime.getRuntime().halt(74);
    }
}
