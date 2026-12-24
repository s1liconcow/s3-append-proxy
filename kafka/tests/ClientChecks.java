// Run with a JDK and the Apache Kafka distribution's libs/* on the classpath.
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TopicExistsException;

public class ClientChecks {
    private static final Duration POLL = Duration.ofMillis(250);
    private static final String KEY = "key";
    private static final byte[] HEADER = {1, 2, 3};
    private static final String SERIALIZER = "org.apache.kafka.common.serialization.StringSerializer";
    private static final String DESERIALIZER = "org.apache.kafka.common.serialization.StringDeserializer";

    private static void check(boolean ok, String description) {
        if (!ok) throw new AssertionError(description);
    }

    private static Properties config(String bootstrap) {
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", bootstrap);
        properties.setProperty("default.api.timeout.ms", "90000");
        return properties;
    }

    private static void create(Admin admin, String name) throws Exception {
        var topic = new NewTopic(name, 1, (short) 1).configs(Map.of("cleanup.policy", "compact"));
        admin.createTopics(List.of(topic)).all().get(90, TimeUnit.SECONDS);
        try {
            admin.createTopics(List.of(topic)).all().get(90, TimeUnit.SECONDS);
            throw new AssertionError("duplicate topic creation succeeded");
        } catch (java.util.concurrent.ExecutionException e) {
            if (!(e.getCause() instanceof TopicExistsException)) throw e;
        }
        admin.createPartitions(Map.of(name, NewPartitions.increaseTo(2))).all().get();
        var resource = new ConfigResource(ConfigResource.Type.TOPIC, name);
        var config = admin.describeConfigs(List.of(resource)).all().get().get(resource);
        check(config.get("cleanup.policy").value().equals("compact"), "compacted topic configuration");
    }

    private static void write(String bootstrap, String topic) throws Exception {
        var props = config(bootstrap);
        props.setProperty("key.serializer", SERIALIZER);
        props.setProperty("value.serializer", SERIALIZER);
        props.setProperty("transactional.id", topic + "-writer");
        props.setProperty("acks", "all");
        props.setProperty("compression.type", "zstd");
        try (var producer = new KafkaProducer<String,String>(props)) {
            producer.initTransactions();
            producer.beginTransaction();
            var record = new ProducerRecord<String,String>(topic, 0, KEY, "committed");
            record.headers().add("marker", HEADER);
            var metadata = producer.send(record).get();
            check(metadata.offset() == 0 && metadata.partition() == 0, "assigned offset and partition");
            producer.commitTransaction();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(topic, 0, KEY, "aborted")).get();
            producer.abortTransaction();
        }
    }

    private static void checkGroup(String bootstrap, String topic, String protocol, boolean recovery) {
        var props = config(bootstrap);
        props.setProperty("key.deserializer", DESERIALIZER);
        props.setProperty("value.deserializer", DESERIALIZER);
        props.setProperty("group.id", topic + "-" + protocol);
        props.setProperty("group.protocol", protocol);
        props.setProperty("enable.auto.commit", "false");
        props.setProperty("isolation.level", "read_committed");
        props.setProperty("auto.offset.reset", "earliest");
        var partition = new TopicPartition(topic, 0);
        try (var consumer = new KafkaConsumer<String,String>(props)) {
            if (recovery) {
                check(consumer.committed(Set.of(partition)).get(partition).offset() == 1,
                      "committed group offset after restart");
                consumer.assign(List.of(partition));
                consumer.seekToBeginning(List.of(partition));
            } else {
                consumer.subscribe(List.of(topic));
            }
            long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
            List<String> values = new ArrayList<>();
            while (System.nanoTime() < deadline) {
                for (var record : consumer.poll(POLL)) {
                    values.add(record.value());
                    check(KEY.equals(record.key()) && record.partition() == 0, "key and partition");
                    check(record.offset() == 0 && Arrays.equals(record.headers().lastHeader("marker").value(), HEADER),
                          "record offset and headers");
                }
                if (consumer.assignment().contains(partition) && consumer.position(partition) >= 4) break;
            }
            check(consumer.assignment().contains(partition) && consumer.position(partition) >= 4,
                  "consumer advanced past both transaction markers");
            check(values.equals(List.of("committed")), "transactional read isolation: " + values);
            if (!recovery) consumer.commitSync(Map.of(partition, new OffsetAndMetadata(1)));
        }
    }

    private static void checkShareGroup(Admin admin, String bootstrap, String topic, boolean recovery) throws Exception {
        String groupId = topic + "-workers";
        if (!recovery) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
            var groupConfig = new ConfigResource(ConfigResource.Type.GROUP, groupId);
            var earliest = new AlterConfigOp(new ConfigEntry("share.auto.offset.reset", "earliest"), AlterConfigOp.OpType.SET);
            admin.incrementalAlterConfigs(Map.of(groupConfig, List.of(earliest))).all().get();
        }
        var props = config(bootstrap);
        props.setProperty("key.serializer", SERIALIZER);
        props.setProperty("value.serializer", SERIALIZER);
        try (var producer = new KafkaProducer<String,String>(props)) {
            for (String value : recovery ? List.of("new") : List.of("accepted", "released")) {
                producer.send(new ProducerRecord<>(topic, 0, KEY, value)).get();
            }
        }
        props = config(bootstrap);
        props.setProperty("group.id", groupId);
        props.setProperty("share.acknowledgement.mode", "explicit");
        props.setProperty("key.deserializer", DESERIALIZER);
        props.setProperty("value.deserializer", DESERIALIZER);
        Set<String> expected = recovery ? Set.of("released", "new") : Set.of("accepted", "released");
        Set<String> received = new HashSet<>();
        try (var consumer = new KafkaShareConsumer<String,String>(props)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (!received.equals(expected) && System.nanoTime() < deadline) {
                var records = consumer.poll(POLL);
                if (records.isEmpty()) continue;
                for (var record : records) {
                    check(expected.contains(record.value()) && received.add(record.value()), "unexpected share record " + record.value());
                    var action = !recovery && record.value().equals("released") ? AcknowledgeType.RELEASE : AcknowledgeType.ACCEPT;
                    consumer.acknowledge(record, action);
                }
                var receipts = consumer.commitSync(Duration.ofSeconds(30));
                check(!receipts.isEmpty() && receipts.values().stream().allMatch(Optional::isEmpty), "share acknowledgements " + receipts);
            }
        }
        check(received.equals(expected), "share deliveries " + received);
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3 || !(args[2].equals("write") || args[2].equals("recover")))
            throw new IllegalArgumentException("BOOTSTRAP TOPIC write|recover");
        boolean recovery = args[2].equals("recover");
        try (var admin = Admin.create(config(args[0]))) {
            if (!recovery) {
                create(admin, args[1]);
                write(args[0], args[1]);
            }
            check(admin.describeTopics(List.of(args[1])).allTopicNames().get().get(args[1]).partitions().size() == 2,
                  "topic and partition metadata");
            var tp = new TopicPartition(args[1], 0);
            // Ending a transaction returns once the coordinator has recorded the
            // outcome. It writes the marker to the partition afterwards.
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            long end;
            while ((end = admin.listOffsets(Map.of(tp, OffsetSpec.latest())).all().get().get(tp).offset()) < 4
                   && System.nanoTime() < deadline) Thread.sleep(50);
            check(end == 4, "log end includes both transaction markers: " + end);
            for (var protocol : List.of("classic", "consumer")) checkGroup(args[0], args[1], protocol, recovery);
            checkShareGroup(admin, args[0], args[1] + "-share", recovery);
        }
        System.out.println("PASS transactions, isolation, record headers, group offsets, share acknowledgements and admin metadata (" + args[2] + ")");
    }
}
