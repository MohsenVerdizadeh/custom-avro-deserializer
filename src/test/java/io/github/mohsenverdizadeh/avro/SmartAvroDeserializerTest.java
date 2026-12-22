package io.github.mohsenverdizadeh.avro;

import static io.github.mohsenverdizadeh.avro.AvroFrames.EVENT;
import static io.github.mohsenverdizadeh.avro.AvroFrames.event;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SmartAvroDeserializerTest {
    private static final ReaderSpec SPEC = ReaderSpec.forSchema(EVENT).build();

    @Test
    void testTombstoneBypassesLookupAndMapping() {
        var reader = new SmartAvroDeserializer<>(
                schemaId -> fail("Unexpected lookup"), SPEC, row -> fail("Unexpected mapping"));

        assertNull(reader.deserialize(null));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3, 4})
    void testTruncatedHeaderHasNoSchemaId(int length) {
        assertInvalidFrame(new byte[length], null);
    }

    @Test
    void testInvalidMagicByteHasNoSchemaId() {
        assertInvalidFrame(new byte[]{1, 0, 0, 0, 7}, null);
    }

    @Test
    void testNegativeSchemaIdIsReported() {
        assertInvalidFrame(new byte[]{0, -1, -1, -1, -1}, -1);
    }

    @Test
    void testSizeLimitIncludesHeaderAndAcceptsExactLimit() throws IOException {
        byte[] frame = event(257, 1);
        var reader = new SmartAvroDeserializer<>(schemaId -> EVENT, SPEC, row -> row.getInt("id"), 1, frame.length);

        assertEquals(1, reader.deserialize(frame));
        assertFailure(reader, Arrays.copyOf(frame, frame.length + 1), AvroReadException.Stage.FRAME, 257);
    }

    @Test
    void testLookupFailurePreservesCauseAndAllowsRetry() throws IOException {
        var attempts = new AtomicInteger();
        var outage = new IOException("Registry unavailable");
        var reader = new SmartAvroDeserializer<>(id -> {
            if (attempts.incrementAndGet() == 1) {
                throw outage;
            }
            return EVENT;
        }, SPEC, row -> row.getInt("id"));
        byte[] frame = event(42, 9);

        var failure = assertFailure(reader, frame, AvroReadException.Stage.SCHEMA_LOOKUP, 42);
        assertSame(outage, failure.getCause());
        assertEquals(9, reader.deserialize(frame));
    }

    @Test
    void testMissingRequiredFieldFailsSchemaResolution() throws IOException {
        Schema schema = new Schema.Parser().parse("""
                {"type":"record","name":"Event","fields":[{"name":"required","type":"int"}]}
                """);
        var reader = new SmartAvroDeserializer<>(
                schemaId -> EVENT, ReaderSpec.forSchema(schema).build(), row -> row);
        assertFailure(reader, event(7, 1), AvroReadException.Stage.SCHEMA_RESOLUTION, 7);
    }

    @Test
    void testEarlyRejectionSkipsLaterPredicatesFieldAndMapper() throws IOException {
        var spec = ReaderSpec.forSchema(EVENT)
                .filter("id", value -> (int) value > 0)
                .filter("id", value -> fail("Second predicate ran"))
                .filter("label", value -> fail("Later field filter ran"))
                .build();
        var rejecting = new SmartAvroDeserializer<>(schemaId -> EVENT, spec, row -> fail("Mapper ran"));
        byte[] frame = event(7, 0);
        byte[] truncated = Arrays.copyOf(frame, frame.length - 1);
        assertNull(rejecting.deserialize(frame));
        assertNull(rejecting.deserialize(truncated));

        // The same truncated payload must fail when decoding reaches the label.
        var accepting = new SmartAvroDeserializer<>(schemaId -> EVENT, SPEC, row -> row.getString("label"));
        assertFailure(accepting, truncated, AvroReadException.Stage.DECODE, 7);
        assertEquals("event-0", accepting.deserialize(frame));
    }

    @Test
    void testFilterFailurePropagatesAndReaderRecovers() throws IOException {
        var filterError = new IllegalArgumentException("filter");
        var spec = ReaderSpec.forSchema(EVENT).filter("id", value -> {
            if ((int) value == 1) {
                throw filterError;
            }
            return true;
        }).build();
        var reader = new SmartAvroDeserializer<>(schemaId -> EVENT, spec, row -> row.getInt("id"));
        byte[] rejectedFrame = event(1, 1);

        var failure = assertThrows(IllegalArgumentException.class, () -> reader.deserialize(rejectedFrame));

        assertSame(filterError, failure);
        assertEquals(3, reader.deserialize(event(1, 3)));
    }

    @Test
    void testMapperFailurePropagatesAndReaderRecovers() throws IOException {
        var mapperError = new IllegalStateException("mapper");
        var reader = new SmartAvroDeserializer<>(schemaId -> EVENT, SPEC, row -> {
            int eventId = row.getInt("id");
            if (eventId == 2) {
                throw mapperError;
            }
            return eventId;
        });
        byte[] unmappableFrame = event(1, 2);

        var failure = assertThrows(IllegalStateException.class, () -> reader.deserialize(unmappableFrame));

        assertSame(mapperError, failure);
        assertEquals(3, reader.deserialize(event(1, 3)));
    }

    @Test
    void testCacheUsesAccessOrderAndClearsWithThreadContext() throws IOException {
        var lookups = new ArrayList<Integer>();
        var reader = new SmartAvroDeserializer<>(id -> {
            lookups.add(id);
            return EVENT;
        }, SPEC, row -> row.getInt("id"), 2, 1024);

        // Reusing 1 makes 2 the eviction candidate when 3 arrives.
        for (int id : List.of(1, 2, 1, 3, 1, 2)) {
            assertEquals(id, reader.deserialize(event(id, id)));
        }
        assertEquals(List.of(1, 2, 3, 2), lookups);
        reader.clearThreadContext();
        reader.deserialize(event(2, 1));
        assertEquals(List.of(1, 2, 3, 2, 2), lookups);
    }

    private static void assertInvalidFrame(byte[] frame, Integer expectedSchemaId) {
        var reader = new SmartAvroDeserializer<>(
                schemaId -> fail("Unexpected lookup for " + schemaId), SPEC, row -> row);
        assertFailure(reader, frame, AvroReadException.Stage.FRAME, expectedSchemaId);
    }

    private static AvroReadException assertFailure(
            SmartAvroDeserializer<?> reader, byte[] frame, AvroReadException.Stage stage, Integer schemaId) {
        var failure = assertThrows(AvroReadException.class, () -> reader.deserialize(frame));
        assertEquals(stage, failure.stage());
        assertEquals(schemaId, failure.schemaId());
        return failure;
    }
}
