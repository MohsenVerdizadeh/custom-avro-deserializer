package io.github.mohsenverdizadeh.avro;

import static org.apache.kafka.clients.producer.ProducerConfig.BOOTSTRAP_SERVERS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.GenericRecordBuilder;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.ConfluentKafkaContainer;

@Testcontainers
class IntegrationTest {

    @AutoClose
    static final Network NETWORK = Network.newNetwork();

    static final String SOURCE_TOPIC = "users";

    static final Schema WRITER_SCHEMA_V1 =
            new Schema.Parser().parse("""
                {
                    "type": "record",
                    "name": "User",
                    "schema_version": "1",
                    "fields": [
                        {"name": "id", "type": "long"},
                        {"name": "email", "type": "string"},
                        {"name": "name", "type": "string"},
                        {"name": "age", "type": "int"},
                        {"name": "balance", "type": "double"},
                        {"name": "score", "type": "float"},
                        {"name": "active", "type": "boolean"},
                        {"name": "lastLogin", "type": "long"},
                        {
                            "name": "plates",
                            "type": {
                                "type": "array",
                                "items": "int"
                            }
                        },
                        {
                            "name": "tags",
                            "type": {
                                "type": "array",
                                "items": "string"
                            }
                        },
                        {
                            "name": "nickname",
                            "type": ["null", "string"],
                            "default": null
                        },
                        {
                            "name": "address",
                            "type": {
                                "type": "record",
                                "name": "Address",
                                "fields": [
                                    {"name": "city", "type": "string"},
                                    {"name": "street", "type": "string"},
                                    {"name": "postalCode", "type": "int"}
                                ]
                            }
                        },
                        {"name": "city", "type": "string"}
                    ]
                }
                """);

    static final Schema WRITER_SCHEMA_V2 =
            new Schema.Parser().parse("""
                {
                    "type": "record",
                    "name": "User",
                    "schema_version": "2",
                    "fields": [
                        {"name": "city", "type": "string"},
                        {"name": "active", "type": "boolean"},
                        {
                            "name": "plates",
                            "type": {
                                "type": "array",
                                "items": "int"
                            }
                        },
                        {"name": "age", "type": "int"},
                        {"name": "email", "type": "string"},
                        {"name": "balance", "type": "double"},
                        {"name": "id", "type": "long"},
                        {
                            "name": "country",
                            "type": "string",
                            "default": "Iran"
                        },
                        {
                            "name": "nickname",
                            "type": ["null", "string"],
                            "default": null
                        },
                        {"name": "lastLogin", "type": "long"},
                        {
                            "name": "tags",
                            "type": {
                                "type": "array",
                                "items": "string"
                            }
                        },
                        {"name": "score", "type": "float"},
                        {
                            "name": "address",
                            "type": {
                                "type": "record",
                                "name": "Address",
                                "fields": [
                                    {"name": "postalCode", "type": "int"},
                                    {"name": "street", "type": "string"},
                                    {"name": "city", "type": "string"},
                                    {"name": "district", "type": "string", "default": "unknown"}
                                ]
                            }
                        },
                        {"name": "name", "type": "string"}
                    ]
                }
                """);

    static final Schema READER_SCHEMA =
            new Schema.Parser().parse("""
                {
                    "type": "record",
                    "name": "User",
                    "fields": [
                        {"name": "id", "type": "long"},
                        {"name": "name", "type": "string"},
                        {"name": "age", "type": "int"},
                        {"name": "balance", "type": "double"},
                        {"name": "score", "type": "float"},
                        {"name": "active", "type": "boolean"},
                        {"name": "lastLogin", "type": "long"},
                        {
                            "name": "plates",
                            "type": {
                                "type": "array",
                                "items": "int"
                            }
                        },
                        {
                            "name": "tags",
                            "type": {
                                "type": "array",
                                "items": "string"
                            }
                        },
                        {
                            "name": "nickname",
                            "type": ["null", "string"],
                            "default": null
                        },
                        {
                            "name": "address",
                            "type": {
                                "type": "record",
                                "name": "Address",
                                "fields": [
                                    {"name": "city", "type": "string"},
                                    {"name": "postalCode", "type": "int"}
                                ]
                            }
                        }
                    ]
                }
                """);

    @Container
    static final ConfluentKafkaContainer kafkaContainer =
            new ConfluentKafkaContainer("confluentinc/cp-kafka:7.9.5")
                    .withNetwork(NETWORK)
                    .withListener("kafka:19092");

    @Container
    static final GenericContainer<?> schemaRegistryContainer =
            new GenericContainer<>("confluentinc/cp-schema-registry:7.9.5")
                    .withNetwork(NETWORK)
                    .withExposedPorts(8081)
                    .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
                    .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
                    .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://kafka:19092")
                    .dependsOn(kafkaContainer)
                    .waitingFor(Wait.forHttp("/subjects"));

    private InputProducer inputProducer;

    private static String schemaRegistryUrl() {
        return "http://" + schemaRegistryContainer.getHost()
                + ":" + schemaRegistryContainer.getMappedPort(8081);
    }

    @BeforeAll
    static void createTopic() throws Exception {
        try (Admin admin = Admin.create(Map.of(BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(SOURCE_TOPIC, 1, (short) 1)))
                    .all().get(30, TimeUnit.SECONDS);
        }
    }

    @BeforeEach
    void setUp() {
        inputProducer = new InputProducer();
    }

    @AfterEach
    void tearDown() {
        if (inputProducer != null) {
            inputProducer.close();
        }
    }

    @Test
    void testUnknownSchemaIdReportsRegistryFailure() throws Exception {
        int unknownId = Integer.MAX_VALUE;
        byte[] frame = AvroFrames.event(unknownId, 1);
        try (var client = new CachedSchemaRegistryClient(schemaRegistryUrl(), 5)) {
            var reader = createSelectiveDeserializer(new ConfluentSchemaProvider(client));
            try {
                var error = assertThrows(AvroReadException.class, () -> reader.deserialize(frame));
                assertEquals(AvroReadException.Stage.SCHEMA_LOOKUP, error.stage());
                assertEquals(unknownId, error.schemaId());
                var cause = assertInstanceOf(RestClientException.class, error.getCause());
                assertEquals(40403, cause.getErrorCode());
            } finally {
                reader.clearThreadContext();
            }
        }
    }

    @Test
    void testFiltersAndProjectsBothWriterSchemas() throws Exception {
        var originalDataV1 = getTestDataV1();
        var originalDataV2 = getTestDataV2();
        produceRecords(originalDataV1, WRITER_SCHEMA_V1);
        produceRecords(originalDataV2, WRITER_SCHEMA_V2);

        Map<String, User> originalData = Stream
                .concat(originalDataV1.stream(), originalDataV2.stream())
                .collect(Collectors.toMap(
                        user -> String.valueOf(user.id()),
                        Function.identity()
                ));

        List<ConsumerRecord<String, byte[]>> consumedRecords = consumeRecords(originalData.size());

        assertEquals(originalData.size(), consumedRecords.size());

        try (CachedSchemaRegistryClient client = new CachedSchemaRegistryClient(schemaRegistryUrl(), 5)) {
            WriterSchemaProvider provider = new ConfluentSchemaProvider(client);
            SmartAvroDeserializer<UserSummary> deserializer = createSelectiveDeserializer(provider);
            try {
                for (ConsumerRecord<String, byte[]> record : consumedRecords) {
                    // Match records by key because partition order is not guaranteed.
                    User original = originalData.remove(record.key());
                    UserSummary actual = deserializer.deserialize(record.value());
                    if (original.age() < 18 || !original.active()
                            || !original.plates().contains(6)
                            || original.address().postalCode() <= 0) {
                        assertNull(actual, "Expected record to be rejected");
                    } else {
                        UserSummary expected = new UserSummary(
                                original.id(),
                                original.name(),
                                original.age(),
                                original.balance(),
                                original.score(),
                                original.active(),
                                original.lastLogin(),
                                original.plates(),
                                original.tags(),
                                original.nickname(),
                                new AddressSummary(
                                        original.address().city(),
                                        original.address().postalCode()
                                )
                        );

                        assertEquals(expected, actual);
                    }
                }
                assertEquals(0, originalData.size(), "Missing records");
            } finally {
                deserializer.clearThreadContext();
            }
        }
    }

    private static List<User> getTestDataV1() {
        return List.of(
                new User(
                        1L,
                        "ali@example.com",
                        "Ali",
                        25,
                        "Tehran",
                        1250.75,
                        4.5f,
                        true,
                        1765000000000L,
                        List.of(6, 17, 80),
                        List.of("admin", "premium"),
                        "ali",
                        new Address("Tehran", "Valiasr Street", 12345)
                ),
                new User(
                        2L,
                        "reza@example.com",
                        "Reza",
                        16,
                        "Shiraz",
                        200.25,
                        3.2f,
                        true,
                        1765000001000L,
                        List.of(6, 443),
                        List.of("basic"),
                        null,
                        new Address("Shiraz", "Zand Street", 23456)
                ),
                new User(
                        3L,
                        "sara@example.com",
                        "Sara",
                        30,
                        "Tabriz",
                        3500.50,
                        4.8f,
                        true,
                        1765000002000L,
                        List.of(),
                        List.of("premium"),
                        "sara",
                        new Address("Tabriz", "Abrasan Street", 34567)
                )
        );
    }

    private static List<User> getTestDataV2() {
        return List.of(
                new User(
                        4L,
                        "amir@example.com",
                        "Amir",
                        18,
                        "Tehran",
                        500.99,
                        3.7f,
                        true,
                        1765000003000L,
                        List.of(6),
                        List.of(),
                        null,
                        new Address("Tehran", "Azadi Street", 45678)
                ),
                new User(
                        5L,
                        "mina@example.com",
                        "Mina",
                        24,
                        "Shiraz",
                        1500.45,
                        4.1f,
                        false,
                        1765000004000L,
                        List.of(6, 53),
                        List.of("basic"),
                        "mina",
                        new Address("Shiraz", "Eram Street", 56789)
                ),
                new User(
                        6L,
                        "hasan@example.com",
                        "Hasan",
                        35,
                        "Tabriz",
                        -250.75,
                        4.9f,
                        true,
                        1765000005000L,
                        List.of(17, 6, 443),
                        List.of("admin", "developer"),
                        "hasan",
                        new Address("Tabriz", "Imam Street", 67890)
                ),
                new User(
                        7L,
                        "nima@example.com",
                        "Nima",
                        28,
                        "Tehran",
                        100.25,
                        4.0f,
                        true,
                        1765000006000L,
                        List.of(6, 17),
                        List.of("basic"),
                        "nima",
                        new Address("Tehran", "Azadi Street", 0)
                )
        );
    }

    private void produceRecords(List<User> users, Schema writerSchema) throws Exception {
        var records = users.stream()
                .map(user -> toGenericRecord(user, writerSchema))
                .toList();
        inputProducer.send(records);
    }

    private static GenericRecord toGenericRecord(User user, Schema writerSchema) {
        Schema addressSchema = writerSchema.getField("address").schema();

        GenericRecord address = new GenericRecordBuilder(addressSchema)
                .set("city", user.address().city())
                .set("street", user.address().street())
                .set("postalCode", user.address().postalCode())
                .build();

        return new GenericRecordBuilder(writerSchema)
                .set("id", user.id())
                .set("email", user.email())
                .set("name", user.name())
                .set("age", user.age())
                .set("city", user.city())
                .set("balance", user.balance())
                .set("score", user.score())
                .set("active", user.active())
                .set("lastLogin", user.lastLogin())
                .set("plates", user.plates())
                .set("tags", user.tags())
                .set("nickname", user.nickname())
                .set("address", address)
                .build();
    }

    private static List<ConsumerRecord<String, byte[]>> consumeRecords(int expectedCount) {

        Map<String, Object> configs = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                kafkaContainer.getBootstrapServers(),

                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class,

                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                ByteArrayDeserializer.class,

                ConsumerConfig.GROUP_ID_CONFIG,
                UUID.randomUUID().toString(),

                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                "earliest",

                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
                false
        );

        List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();

        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(configs)) {
            consumer.subscribe(List.of(SOURCE_TOPIC));

            // Limit the waiting time so missing messages cannot block the test.
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();

            while (records.size() < expectedCount && System.nanoTime() - deadline < 0) {
                consumer.poll(Duration.ofMillis(500)).forEach(records::add);
            }
        }

        return records;
    }

    private static SmartAvroDeserializer<UserSummary> createSelectiveDeserializer(WriterSchemaProvider provider) {

        ReaderSpec spec = ReaderSpec.forSchema(READER_SCHEMA)
                .filter("age", value -> (Integer) value >= 18)
                .filter("active", (Boolean.class::cast))
                .filter("plates", value -> ((List<?>) value).contains(6))
                .filter("address", value -> {
                    GenericRecord address = (GenericRecord) value;
                    return (Integer) address.get("postalCode") > 0;
                })
                .build();

        return new SmartAvroDeserializer<>(
                provider,
                spec,
                row -> new UserSummary(
                        row.getLong("id"),
                        row.getString("name"),
                        row.getInt("age"),
                        row.getDouble("balance"),
                        row.getFloat("score"),
                        row.getBoolean("active"),
                        row.getLong("lastLogin"),
                        row.getList("plates")
                                .stream()
                                .map(Integer.class::cast)
                                .toList(),
                        row.getList("tags")
                                .stream()
                                .map(Object::toString)
                                .toList(),
                        row.getString("nickname"),
                        toAddressSummary(row.getAs("address", GenericRecord.class))
                )
        );
    }

    private static AddressSummary toAddressSummary(GenericRecord address) {
        return new AddressSummary(
                address.get("city").toString(),
                (Integer) address.get("postalCode")
        );
    }

    static class InputProducer implements AutoCloseable {

        private final KafkaProducer<String, GenericRecord> kafkaProducer;

        InputProducer() {
            Properties props = new Properties();
            props.put(BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
            props.put(KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            props.put(VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
            props.put("schema.registry.url", schemaRegistryUrl());
            props.put("auto.register.schemas", true);
            this.kafkaProducer = new KafkaProducer<>(props);
        }

        @Override
        public void close() {
            kafkaProducer.close();
        }

        void send(List<GenericRecord> avroRecords) throws Exception {
            for (GenericRecord record : avroRecords) {
                String key = record.get("id").toString();

                kafkaProducer.send(
                        new ProducerRecord<>(SOURCE_TOPIC, key, record)
                ).get(10, TimeUnit.SECONDS);
            }
        }
    }

    private record User(
            long id,
            String email,
            String name,
            int age,
            String city,
            double balance,
            float score,
            boolean active,
            long lastLogin,
            List<Integer> plates,
            List<String> tags,
            String nickname,
            Address address) {

    }

    private record UserSummary(
            long id,
            String name,
            int age,
            double balance,
            float score,
            boolean active,
            long lastLogin,
            List<Integer> plates,
            List<String> tags,
            String nickname,
            AddressSummary address) {

    }

    private record Address(
            String city,
            String street,
            int postalCode) {

    }

    private record AddressSummary(
            String city,
            int postalCode) {

    }
}
