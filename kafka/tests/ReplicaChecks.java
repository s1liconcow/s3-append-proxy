import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;

public class ReplicaChecks {
    // Use a dedicated cluster with broker IDs 1, 2 and 3. Stop broker 2 between
    // "seed" and "failover", then restart it before running "rejoin".
    public static void main(String[] args) throws Exception {
        if (args.length != 3 || !Set.of("seed", "failover", "rejoin").contains(args[2]))
            throw new IllegalArgumentException("BOOTSTRAP TOPIC seed|failover|rejoin");
        String topic = args[1], phase = args[2];
        var props = new Properties();
        props.setProperty("bootstrap.servers", args[0]);
        var partition = new TopicPartition(topic, 0);
        try (var admin = Admin.create(props)) {
            if (phase.equals("seed")) {
                long registrationDeadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
                while (true) {
                    Set<Integer> registered = new HashSet<>();
                    admin.describeCluster().nodes().get().forEach(node -> registered.add(node.id()));
                    if (registered.containsAll(List.of(1, 2, 3))) break;
                    if (System.nanoTime() >= registrationDeadline)
                        throw new AssertionError("registered brokers " + registered);
                    Thread.sleep(250);
                }
                var spec = new NewTopic(topic, Map.of(0, List.of(2, 3, 1)))
                        .configs(Map.of("min.insync.replicas", "2"));
                admin.createTopics(List.of(spec)).all().get(90, TimeUnit.SECONDS);
            }
            long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
            while (true) {
                TopicPartitionInfo info = admin.describeTopics(List.of(topic)).allTopicNames().get()
                    .get(topic).partitions().get(0);
                Set<Integer> isr = new HashSet<>();
                info.isr().forEach(node -> isr.add(node.id()));
                boolean ready = switch (phase) {
                    case "seed" -> info.leader() != null && info.leader().id() == 2 && isr.equals(Set.of(1, 2, 3));
                    case "failover" -> info.leader() != null && info.leader().id() != 2 && isr.equals(Set.of(1, 3));
                    default -> isr.equals(Set.of(1, 2, 3));
                };
                if (ready) break;
                if (System.nanoTime() >= deadline) throw new AssertionError("replica state: " + info);
                Thread.sleep(250);
            }
        }
        if (!phase.equals("rejoin")) {
            props.setProperty("acks", "all");
            props.setProperty("enable.idempotence", "true");
            props.setProperty("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
            props.setProperty("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
            try (var producer = new KafkaProducer<String, String>(props)) {
                long offset = producer.send(new ProducerRecord<>(topic, 0, "key", phase)).get().offset();
                if (offset != (phase.equals("seed") ? 0 : 1)) throw new AssertionError("offset " + offset);
            }
        }
        if (!phase.equals("seed")) {
            props.setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
            props.setProperty("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
            props.setProperty("enable.auto.commit", "false");
            try (var consumer = new KafkaConsumer<String, String>(props)) {
                consumer.assign(List.of(partition));
                consumer.seek(partition, 0);
                var values = new ArrayList<String>();
                long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
                while (values.size() < 2 && System.nanoTime() < deadline)
                    consumer.poll(Duration.ofMillis(500)).forEach(record -> values.add(record.value()));
                if (!values.equals(List.of("seed", "failover"))) throw new AssertionError("records " + values);
            }
        }
        System.out.println("PASS replicated Kafka partition (" + phase + ")");
    }
}
