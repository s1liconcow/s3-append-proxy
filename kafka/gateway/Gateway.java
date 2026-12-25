package io.s3append.kafka;

import kafka.server.KafkaConfig;
import kafka.server.KafkaRaftServer;
import kafka.tools.StorageTool;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.record.internal.FileRecords;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.Utils;

import java.io.*;
import java.nio.file.*;
import java.util.*;

/** Entry point for the s3-append backed Kafka 4.4.0 broker/controller. */
public final class Gateway {
    public static void main(String[] args) throws Exception {
        var artifact = Gateway.class.getProtectionDomain().getCodeSource().getLocation();
        if (!FileRecords.class.getProtectionDomain().getCodeSource().getLocation().equals(artifact)
                || !Utils.class.getProtectionDomain().getCodeSource().getLocation().equals(artifact)) {
            throw new IllegalStateException("gateway storage classes must be first on the classpath");
        }
        Path parent = Path.of(args[0]).toAbsolutePath().normalize();
        Files.createDirectories(parent);
        Path root = Files.createTempDirectory(parent, "kafka-gateway-").toRealPath();
        Process child = null;
        try {
            Properties config = Utils.loadProps(args[1]);
            int dataDirs = Integer.parseInt(args[2]);
            Map<String, Path> dirs = new LinkedHashMap<>();
            for (int i = 0; i < dataDirs; ++i) {
                String name = "data-" + i;
                dirs.put(name, Files.createDirectory(root.resolve(name)));
            }
            config.setProperty("log.dirs", String.join(",", dirs.values().stream().map(Path::toString).toList()));
            dirs.put("metadata", Files.createDirectory(root.resolve("metadata")));
            config.setProperty("metadata.log.dir", dirs.get("metadata").toString());
            boolean create = args[3].equals("create");
            if (create) {
                Path props = root.resolve("server.properties");
                try (var out = Files.newOutputStream(props)) { config.store(out, null); }
                var format = new ArrayList<>(List.of("format", "-c", props.toString(), "-t",
                        args[4].isEmpty() ? Uuid.randomUuid().toString() : args[4]));
                if (!args[5].isEmpty()) format.add(args[5]);
                if (!args[6].isEmpty()) format.add(args[6]);
                if (StorageTool.execute(format.toArray(String[]::new), System.out) != 0) {
                    throw new IOException("Kafka cluster format failed");
                }
                Files.delete(props);
            }
            boolean checkpoint = args[3].equals("checkpoint");
            Path snapshot = root.resolve("checkpoint.kgw");
            var worker = new ArrayList<>(Arrays.asList(args).subList(7, args.length));
            if (checkpoint) worker.addAll(1, List.of("--checkpoint-file", snapshot.toString()));
            child = new ProcessBuilder(worker)
                    .redirectError(ProcessBuilder.Redirect.INHERIT).start();
            var input = new DataInputStream(new BufferedInputStream(child.getInputStream(), 64 * 1024));
            var writer = new JournalWriter(child.getOutputStream(), input);
            var storage = new Storage(root, dirs.keySet(), writer);
            storage.replay(input);
            if (create) storage.bootstrap();
            for (Path dir : dirs.values()) {
                Properties meta = Utils.loadProps(dir.resolve("meta.properties").toString());
                if (!Objects.equals(meta.getProperty("node.id"), config.getProperty("node.id"))) {
                    throw new IOException("journal node.id differs from configuration");
                }
            }
            if (checkpoint) storage.writeCheckpoint(snapshot);
            if (!create) {
                var commands = child.getOutputStream();
                commands.write(0xa1);
                commands.flush();
                if (input.read() != 1) throw new IOException("failed to claim restored node journal");
            }
            if (checkpoint) {
                if (child.waitFor() != 0) throw new IOException("checkpoint publication failed");
                System.out.println("Published Kafka journal checkpoint (" + Files.size(snapshot) + " bytes)");
                return;
            }
            Storage.install(storage);
            var server = new KafkaRaftServer(KafkaConfig.fromProps(config), Time.SYSTEM);
            // Shutdown Kafka (including final checkpoints) before closing the storage writer.
            Process journal = child;
            Runnable stop = new Runnable() {
                private boolean stopped;
                public synchronized void run() {
                    if (stopped) return;
                    stopped = true;
                    try {
                        server.shutdown();
                        journal.getOutputStream().close();
                        journal.waitFor();
                        Storage.removeTree(root);
                    } catch (Exception e) {
                        System.err.println("Gateway shutdown: " + e);
                    }
                }
            };
            Runtime.getRuntime().addShutdownHook(new Thread(stop, "gateway-shutdown"));
            try {
                server.startup();
                server.awaitShutdown();
            } finally {
                stop.run();
            }
        } finally {
            if (child != null) child.destroy();
            Storage.removeTree(root);
        }
    }
}
