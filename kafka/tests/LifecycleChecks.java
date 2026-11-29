// Cross-check storage lifecycle through public Kafka clients, including multi-megabyte batches.
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.*;
import org.apache.kafka.common.serialization.*;
import java.time.Duration;
import java.util.*;

public class LifecycleChecks {
    static final String LARGE = "gateway-lifecycle", REUSED = "gateway-recreated";
    static final TopicPartition TP = new TopicPartition(LARGE, 0);

    static byte[] value(int i) {
        byte[] bytes = new byte[i == 3 ? 40 : 1_200_000];
        new Random(i).nextBytes(bytes);
        return bytes;
    }

    static void verify(boolean condition, String description) {
        if (!condition) throw new AssertionError(description);
    }
    static void write(Admin admin, Properties props) throws Exception {
        admin.createTopics(List.of(new NewTopic(LARGE, 1, (short)1)
                .configs(Map.of("max.message.bytes", "2097152", "segment.bytes", "2097152", "preallocate", "true")),
                new NewTopic(REUSED, 1, (short)1))).all().get();
        props.setProperty("max.request.size", "2097152");
        props.setProperty("acks", "all");
        try (var producer = new KafkaProducer<>(props, new ByteArraySerializer(), new ByteArraySerializer())) {
            for (int i = 0; i < 4; i++)
                verify(producer.send(new ProducerRecord<>(LARGE, 0, null, value(i))).get().offset() == i, "offset");
            producer.send(new ProducerRecord<>(REUSED, new byte[]{1})).get();
        }
        long start = admin.deleteRecords(Map.of(TP, RecordsToDelete.beforeOffset(2))).lowWatermarks().get(TP).get().lowWatermark();
        verify(start == 2, "delete-records low watermark");
        var replica = new TopicPartitionReplica(LARGE, 0, 1);
        String current = admin.describeReplicaLogDirs(List.of(replica)).all().get().get(replica).getCurrentReplicaLogDir();
        String other = admin.describeLogDirs(List.of(1)).allDescriptions().get().get(1).keySet()
                .stream().filter(d -> !d.equals(current)).findFirst().orElseThrow();
        admin.alterReplicaLogDirs(Map.of(replica, other)).all().get();
        long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
        while (true) {
            var info = admin.describeReplicaLogDirs(List.of(replica)).all().get().get(replica);
            if (other.equals(info.getCurrentReplicaLogDir()) && info.getFutureReplicaLogDir() == null) break;
            if (System.nanoTime() >= deadline) throw new AssertionError("replica directory move timed out");
            Thread.sleep(100);
        }
        var oldId = admin.describeTopics(List.of(REUSED)).allTopicNames().get().get(REUSED).topicId();
        admin.deleteTopics(List.of(REUSED)).all().get();
        var newId = admin.createTopics(List.of(new NewTopic(REUSED, 1, (short)1))).topicId(REUSED).get();
        verify(!newId.equals(oldId), "recreated topic ID");
        try (var p = new KafkaProducer<>(props, new ByteArraySerializer(), new ByteArraySerializer())) {
            verify(p.send(new ProducerRecord<>(REUSED, new byte[]{2})).get().offset() == 0, "new topic offset");
        }
    }

    static void read(Admin admin, Properties props) throws Exception {
        var other = new TopicPartition(REUSED, 0);
        verify(admin.listOffsets(Map.of(TP, OffsetSpec.earliest())).all().get().get(TP).offset() == 2, "log start");
        var ends = admin.listOffsets(Map.of(TP, OffsetSpec.latest(), other, OffsetSpec.latest())).all().get();
        verify(ends.get(TP).offset() == 4 && ends.get(other).offset() == 1, "log ends");
        props.setProperty("max.partition.fetch.bytes", "2097152");
        props.setProperty("enable.auto.commit", "false");
        try (var consumer = new KafkaConsumer<>(props, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            consumer.assign(List.of(TP, other));
            consumer.seek(TP, 2);
            consumer.seek(other, 0);
            var seen = new HashSet<String>();
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (seen.size() < 3 && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(300))) {
                    byte[] expected = record.topic().equals(LARGE) ? value((int)record.offset()) : new byte[]{2};
                    verify(Arrays.equals(expected, record.value()), "payload bytes");
                    verify(seen.add(record.topic() + "/" + record.offset()), "duplicate");
                }
            }
            verify(seen.equals(Set.of(LARGE + "/2", LARGE + "/3", REUSED + "/0")), "retained records");
        }
    }

    static void compact(Admin admin, Properties props, boolean create) throws Exception {
        String topic = "gateway-cleaner";
        var tp = new TopicPartition(topic, 0);
        if (create) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short)1).configs(Map.of(
                    "cleanup.policy", "compact", "min.cleanable.dirty.ratio", "0.01",
                    "segment.bytes", "1048576", "file.delete.delay.ms", "100")))).all().get();
            try (var producer = new KafkaProducer<>(props, new ByteArraySerializer(), new ByteArraySerializer())) {
                for (int i = 0; i < 48; ++i) {
                    byte[] data = new byte[96 * 1024];
                    data[0] = (byte)i;
                    producer.send(new ProducerRecord<>(topic, new byte[]{1}, data)).get();
                }
            }
        }
        try (var consumer = new KafkaConsumer<>(props, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            consumer.assign(List.of(tp));
            long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (System.nanoTime() < deadline) {
                consumer.seekToBeginning(List.of(tp));
                int seen = 0;
                long last = -1;
                while (consumer.position(tp) < 48 && System.nanoTime() < deadline) {
                    for (var r : consumer.poll(Duration.ofMillis(200))) {
                        verify(r.offset() > last && r.value()[0] == r.offset(), "compacted batch order and value");
                        last = r.offset();
                        ++seen;
                    }
                }
                if (last == 47 && seen < 24) return;
                Thread.sleep(200);
            }
            throw new AssertionError("expected physical compaction with latest keyed value retained");
        }
    }

    public static void main(String[] args) throws Exception {
        var props = new Properties();
        props.setProperty("bootstrap.servers", args[0]);
        try (var admin = Admin.create(props)) {
            if (args[1].equals("write")) write(admin, props);
            read(admin, props);
            compact(admin, props, args[1].equals("write"));
        }
        System.out.println("PASS segment roll, large batch, DeleteRecords, replica directory move, topic recreation and compaction (" + args[1] + ")");
    }
}
