import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.acl.*;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.resource.*;
import org.apache.kafka.common.serialization.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ExecutionException;

public class SecurityChecks {
    private static Properties props(String[] args, String user, String password) {
        var p = new Properties();
        p.setProperty("bootstrap.servers", args[0]);
        p.setProperty("security.protocol", "SASL_SSL");
        p.setProperty("ssl.truststore.type", "PKCS12");
        p.setProperty("ssl.truststore.location", args[1]);
        p.setProperty("ssl.truststore.password", "test-store");
        p.setProperty("sasl.mechanism", "PLAIN");
        p.setProperty("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required "
                + "username=\"" + user + "\" password=\"" + password + "\";");
        p.setProperty("default.api.timeout.ms", "15000");
        p.setProperty("request.timeout.ms", "10000");
        return p;
    }

    public static void main(String[] args) throws Exception {
        String topic = "authorized-reads";
        var writer = props(args, "admin", "test-admin");
        var reader = props(args, "reader", "test-reader");
        if (args[2].equals("write")) {
            try (var admin = Admin.create(writer)) {
                admin.createTopics(List.of(new NewTopic(topic, 1, (short)1))).all().get();
                var acl = new AclBinding(new ResourcePattern(ResourceType.TOPIC, topic, PatternType.LITERAL),
                        new AccessControlEntry("User:reader", "*", AclOperation.READ, AclPermissionType.ALLOW));
                admin.createAcls(List.of(acl)).all().get();
            }
            try (var producer = new KafkaProducer<>(writer, new ByteArraySerializer(), new ByteArraySerializer())) {
                producer.send(new ProducerRecord<>(topic, new byte[]{42})).get();
            }
        }
        try (var denied = Admin.create(props(args, "reader", "incorrect"))) {
            try {
                denied.describeCluster().nodes().get();
                throw new AssertionError("bad SASL credentials accepted");
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof SaslAuthenticationException)) throw e;
            }
        }
        reader.setProperty("enable.auto.commit", "false");
        try (var consumer = new KafkaConsumer<>(reader, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            var partition = new TopicPartition(topic, 0);
            consumer.assign(List.of(partition));
            consumer.seek(partition, 0);
            var end = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            boolean seen = false;
            while (!seen && System.nanoTime() < end) {
                for (var r : consumer.poll(Duration.ofMillis(200))) {
                    if (r.offset() != 0 || !Arrays.equals(r.value(), new byte[]{42})) throw new AssertionError("record");
                    seen = true;
                }
            }
            if (!seen) throw new AssertionError("authorized read failed");
        }
        reader.setProperty("enable.idempotence", "false");
        try (var producer = new KafkaProducer<>(reader, new ByteArraySerializer(), new ByteArraySerializer())) {
            try {
                producer.send(new ProducerRecord<>(topic, new byte[]{0})).get();
                throw new AssertionError("read-only principal produced");
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof TopicAuthorizationException)) throw e;
            }
        }
        System.out.println("PASS TLS, SASL authentication and Kafka ACL enforcement (" + args[2] + ")");
    }
}
