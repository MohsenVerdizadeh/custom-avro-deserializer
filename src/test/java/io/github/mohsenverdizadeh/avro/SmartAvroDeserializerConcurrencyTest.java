package io.github.mohsenverdizadeh.avro;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class SmartAvroDeserializerConcurrencyTest {
    @Test
    void testSharedReaderIsolatesDecodersAndCachesAcrossThreads() throws Exception {
        int workers = 4;
        var start = new CyclicBarrier(workers);
        var lookups = new AtomicInteger();
        var reader = new SmartAvroDeserializer<>(id -> {
            lookups.incrementAndGet();
            return AvroFrames.EVENT;
        }, ReaderSpec.forSchema(AvroFrames.EVENT).build(), row -> row);

        try (var executor = Executors.newFixedThreadPool(workers)) {
            var results = new ArrayList<Future<Void>>();
            for (int worker = 0; worker < workers; worker++) {
                int offset = worker * 100;
                results.add(executor.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    for (int index = 0; index < 100; index++) {
                        int id = offset + index;
                        var row = reader.deserialize(AvroFrames.event(7, id));
                        assertEquals(id, row.getInt("id"));
                        assertEquals("event-" + id, row.getString("label"));
                    }
                    return null;
                }));
            }
            for (var result : results) {
                result.get(30, TimeUnit.SECONDS);
            }
        }
        assertEquals(workers, lookups.get());
    }
}
