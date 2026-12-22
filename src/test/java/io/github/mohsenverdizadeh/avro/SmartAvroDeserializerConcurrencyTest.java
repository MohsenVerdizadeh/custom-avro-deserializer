package io.github.mohsenverdizadeh.avro;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.util.ArrayList;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class SmartAvroDeserializerConcurrencyTest {
    private static final int WORKER_COUNT = 4;
    private static final int EVENTS_PER_WORKER = 100;

    @Test
    void testSharedReaderIsolatesDecodersAndCachesAcrossThreads() throws Exception {
        var lookupsByThread = new ConcurrentHashMap<Thread, Integer>();
        WriterSchemaProvider provider = schemaId -> {
            lookupsByThread.merge(Thread.currentThread(), 1, Integer::sum);
            return AvroFrames.EVENT;
        };
        var spec = ReaderSpec.forSchema(AvroFrames.EVENT).build();
        var reader = new SmartAvroDeserializer<>(provider, spec, row -> row);
        var start = new CyclicBarrier(WORKER_COUNT);

        try (var executor = Executors.newFixedThreadPool(WORKER_COUNT)) {
            var results = new ArrayList<Future<Void>>();
            for (int worker = 0; worker < WORKER_COUNT; worker++) {
                int firstEventId = worker * EVENTS_PER_WORKER;
                results.add(executor.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    verifyEvents(reader, firstEventId);
                    return null;
                }));
            }
            for (var result : results) {
                result.get(30, TimeUnit.SECONDS);
            }
        }

        assertEquals(WORKER_COUNT, lookupsByThread.size());
        lookupsByThread.forEach((thread, count) -> assertEquals(1, count, thread.getName()));
    }

    private static void verifyEvents(SmartAvroDeserializer<ResultRow> reader, int firstEventId) throws IOException {
        try {
            for (int index = 0; index < EVENTS_PER_WORKER; index++) {
                int eventId = firstEventId + index;
                byte[] frame = AvroFrames.event(7, eventId);
                ResultRow row = reader.deserialize(frame);
                assertEquals(eventId, row.getInt("id"));
                assertEquals("event-" + eventId, row.getString("label"));
            }
        } finally {
            reader.clearThreadContext();
        }
    }
}
