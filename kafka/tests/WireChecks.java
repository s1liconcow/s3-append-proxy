// Explicit version selection exercises older and flexible wire encodings that
// a negotiating Java producer/consumer would otherwise skip.
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.message.*;
import org.apache.kafka.common.protocol.*;
import org.apache.kafka.common.record.internal.*;
import org.apache.kafka.common.requests.*;

import java.io.*;
import java.net.*;
import java.nio.*;
import java.security.MessageDigest;
import java.util.*;

public class WireChecks implements AutoCloseable {
    private static final String TOPIC = "version-matrix";
    private static final Set<ApiKeys> QUERIES = EnumSet.of(
        ApiKeys.LIST_OFFSETS, ApiKeys.DESCRIBE_CONFIGS, ApiKeys.DESCRIBE_GROUPS, ApiKeys.LIST_GROUPS,
        ApiKeys.DESCRIBE_USER_SCRAM_CREDENTIALS, ApiKeys.DESCRIBE_CLIENT_QUOTAS,
        ApiKeys.CONSUMER_GROUP_DESCRIBE, ApiKeys.SHARE_GROUP_DESCRIBE, ApiKeys.STREAMS_GROUP_DESCRIBE,
        ApiKeys.DESCRIBE_TRANSACTIONS, ApiKeys.DESCRIBE_PRODUCERS, ApiKeys.LIST_TRANSACTIONS,
        ApiKeys.DESCRIBE_ACLS, ApiKeys.DESCRIBE_DELEGATION_TOKEN, ApiKeys.LIST_PARTITION_REASSIGNMENTS,
        ApiKeys.CREATE_PARTITIONS, ApiKeys.ALTER_CONFIGS, ApiKeys.INCREMENTAL_ALTER_CONFIGS,
        ApiKeys.DELETE_RECORDS, ApiKeys.ALTER_CLIENT_QUOTAS, ApiKeys.OFFSET_FOR_LEADER_EPOCH);
    private final Socket socket = new Socket();
    private final DataOutputStream out;
    private final DataInputStream in;
    private int correlation;
    private Uuid topicId;

    WireChecks(String address) throws IOException {
        int split = address.lastIndexOf(':');
        socket.connect(new InetSocketAddress(address.substring(0, split), Integer.parseInt(address.substring(split+1))), 5000);
        socket.setSoTimeout(20000);
        out = new DataOutputStream(socket.getOutputStream());
        in = new DataInputStream(socket.getInputStream());
    }

    private AbstractResponse call(ApiMessage message, short version) throws IOException {
        ApiKeys key = ApiKeys.forId(message.apiKey());
        var header = new RequestHeader(key, version, "gateway-wire-check", ++correlation);
        ByteBuffer buffer = RequestUtils.serialize(header.data(), header.headerVersion(), message, version);
        out.writeInt(buffer.remaining());
        out.write(buffer.array(), buffer.position(), buffer.remaining());
        out.flush();
        int size;
        try { size = in.readInt(); }
        catch (IOException failure) { throw new IOException(key + " v" + version, failure); }
        if (size < 4 || size > (2 << 20)) throw new IOException("unexpected response length " + size);
        byte[] bytes = new byte[size];
        in.readFully(bytes);
        var response = ByteBuffer.wrap(bytes);
        var value = AbstractResponse.parseResponse(response, header);
        if (response.hasRemaining()) throw new IOException("unconsumed " + key + " response, version " + version);
        return value;
    }

    private void prepare(String address) throws Exception {
        var props = new Properties();
        props.setProperty("bootstrap.servers", address);
        try (var admin = Admin.create(props)) {
            topicId = admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short)1))).topicId(TOPIC).get();
            long deadline = System.nanoTime() + java.time.Duration.ofSeconds(30).toNanos();
            while (System.nanoTime() < deadline) {
                try {
                    var description = admin.describeTopics(List.of(TOPIC)).allTopicNames().get().get(TOPIC);
                    if (topicId.equals(description.topicId()) && description.partitions().get(0).leader() != null) return;
                } catch (java.util.concurrent.ExecutionException e) {
                    if (!(e.getCause() instanceof org.apache.kafka.common.errors.RetriableException)) throw e;
                }
                Thread.sleep(50);
            }
            throw new AssertionError("topic leader not visible at the broker");
        }
    }

    private void produce(short version, long offset) throws Exception {
        var data = new ProduceRequestData().setAcks((short)-1).setTimeoutMs(10000);
        var topic = new ProduceRequestData.TopicProduceData().setName(TOPIC).setTopicId(topicId);
        var records = MemoryRecords.withRecords(Compression.NONE, new SimpleRecord(new byte[]{(byte) version, 0, -1}));
        topic.setPartitionData(List.of(new ProduceRequestData.PartitionProduceData().setIndex(0).setRecords(records)));
        data.topicData().add(topic);
        var response = (ProduceResponse) call(data, version);
        var partition = response.data().responses().iterator().next().partitionResponses().get(0);
        if (partition.errorCode() != 0 || partition.baseOffset() != offset)
            throw new AssertionError("Produce v" + version + " " + partition);
    }

    private void fetch(short version, int count) throws Exception {
        var partition = new FetchRequestData.FetchPartition().setPartition(0).setFetchOffset(0).setPartitionMaxBytes(1 << 20);
        var topic = new FetchRequestData.FetchTopic().setTopic(TOPIC).setTopicId(topicId).setPartitions(List.of(partition));
        var request = new FetchRequestData().setTopics(List.of(topic)).setMinBytes(1).setMaxWaitMs(1000);
        var response = (FetchResponse) call(request, version);
        var result = response.data().responses().get(0).partitions().get(0);
        if (result.errorCode() != 0 || result.highWatermark() != count)
            throw new AssertionError("Fetch v" + version + " " + result);
        int offset = 0;
        for (var record : ((Records)result.records()).records()) {
            ByteBuffer value = record.value();
            if (record.offset() != offset || value.remaining() != 3 || value.get() != ApiKeys.PRODUCE.oldestVersion() + offset
                    || value.get() != 0 || value.get() != -1) throw new AssertionError("record at " + offset);
            ++offset;
        }
        if (offset != count) throw new AssertionError("Fetch v" + version + " count " + offset);
    }

    private ApiMessage query(ApiKeys key, short version) {
        if (key == ApiKeys.DESCRIBE_ACLS)
            return new DescribeAclsRequest.Builder(org.apache.kafka.common.acl.AclBindingFilter.ANY).build(version).data();
        if (key == ApiKeys.DESCRIBE_CONFIGS) {
            var resource = new DescribeConfigsRequestData.DescribeConfigsResource()
                    .setResourceType((byte)2).setResourceName(TOPIC).setConfigurationKeys(List.of("cleanup.policy"));
            return new DescribeConfigsRequestData().setResources(List.of(resource));
        }
        if (key == ApiKeys.LIST_OFFSETS) {
            var partition = new ListOffsetsRequestData.ListOffsetsPartition().setPartitionIndex(0).setTimestamp(-1);
            return new ListOffsetsRequestData().setReplicaId(-1).setTopics(List.of(
                    new ListOffsetsRequestData.ListOffsetsTopic().setName(TOPIC).setPartitions(List.of(partition))));
        }
        return key.messageType.newRequest();
    }

    private void check(boolean broker) throws Exception {
        var api = (ApiVersionsResponse) call(new ApiVersionsRequestData(), (short)0);
        int written = 0;
        for (var entry : api.data().apiKeys().stream().sorted(Comparator.comparingInt(x -> x.apiKey())).toList()) {
            ApiKeys key = ApiKeys.forId(entry.apiKey());
            for (short v = (short)Math.max(key.oldestVersion(), entry.minVersion()); v <= entry.maxVersion(); ++v) {
                if (broker && key == ApiKeys.PRODUCE) {
                    produce(v, written++);
                    System.out.println("WIRE " + key.id + "/" + v + " offset=" + (written-1));
                } else if (broker && key == ApiKeys.FETCH) {
                    fetch(v, written);
                    System.out.println("WIRE " + key.id + "/" + v + " count=" + written);
                } else if (QUERIES.contains(key)) {
                    var result = call(query(key, v), v);
                    var bytes = MessageUtil.toByteBufferAccessor(result.data(), v).buffer();
                    var hash = MessageDigest.getInstance("SHA-256");
                    hash.update(bytes);
                    System.out.println("WIRE " + key.id + "/" + v + " " + HexFormat.of().formatHex(hash.digest()));
                }
            }
        }
    }

    public void close() throws IOException { socket.close(); }
    public static void main(String[] args) throws Exception {
        boolean broker = args[1].equals("broker");
        try (var wire = new WireChecks(args[0])) {
            if (broker) wire.prepare(args[0]);
            wire.check(broker);
        }
    }
}
