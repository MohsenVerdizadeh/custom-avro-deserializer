package io.github.mohsenverdizadeh.avro;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import org.apache.avro.Schema;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;

/**
 * Selectively deserializes Avro records in the Confluent v0 wire format.
 *
 * <p>Reads the fields defined in the reader schema, applies filters,
 * and maps accepted records to the output type. Unread fields are
 * not fully validated.
 *
 * <p>Thread-safe if the schema provider, filters, and mapper are
 * thread-safe. Recursive deserialization through the same instance
 * is not supported.
 *
 * @param <T> the mapped result type
 */
public final class SmartAvroDeserializer<T> {

    /** Default maximum number of plans in each thread's LRU cache. */
    public static final int DEFAULT_PLAN_CAPACITY = 256;

    /** Default maximum framed message size (16 MiB). */
    public static final int DEFAULT_MAX_MESSAGE_BYTES = 16 * 1024 * 1024;

    private static final int HEADER_SIZE = 5;

    private final WriterSchemaProvider provider;
    private final ReaderSpec spec;
    private final Function<ResultRow, T> mapper;
    private final int maxMessageBytes;
    private final int planCapacity;
    // Keep mutable decoders and read plans separate between threads
    // to avoid synchronization during deserialization.
    private final ThreadLocal<Context> contexts = ThreadLocal.withInitial(Context::new);

    /**
     * Creates a deserializer with the default cache and message size limits.
     *
     * @param provider provides writer schemas by ID
     * @param spec defines the required fields and filters
     * @param mapper converts accepted records to non-null results
     * @throws NullPointerException if any argument is null
     */
    public SmartAvroDeserializer(
            WriterSchemaProvider provider, ReaderSpec spec, Function<ResultRow, T> mapper) {
        this(provider, spec, mapper, DEFAULT_PLAN_CAPACITY, DEFAULT_MAX_MESSAGE_BYTES);
    }

    /**
     * Creates a deserializer with custom cache and message size limits.
     *
     * @param provider provides writer schemas by ID
     * @param spec defines the required fields and filters
     * @param mapper converts accepted records to non-null results
     * @param planCapacity maximum number of cached read plans per thread
     * @param maxMessageBytes maximum message size, including the five-byte header
     * @throws IllegalArgumentException if planCapacity is less than 1
     *                                  or maxMessageBytes is less than 5
     * @throws NullPointerException if provider, spec, or mapper is null
     */
    public SmartAvroDeserializer(
            WriterSchemaProvider provider,
            ReaderSpec spec,
            Function<ResultRow, T> mapper,
            int planCapacity,
            int maxMessageBytes) {
        this.provider = Objects.requireNonNull(provider, "provider");
        this.spec = Objects.requireNonNull(spec, "spec");
        this.mapper = Objects.requireNonNull(mapper, "mapper");
        if (planCapacity < 1) {
            throw new IllegalArgumentException("planCapacity must be positive");
        }
        if (maxMessageBytes < HEADER_SIZE) {
            throw new IllegalArgumentException("maxMessageBytes must be >= 5");
        }
        this.planCapacity = planCapacity;
        this.maxMessageBytes = maxMessageBytes;
    }

    /**
     * Deserializes a record and maps it if all filters accept it.
     *
     * <p>Stops reading when a filter rejects the record.
     * Exceptions from filters and the mapper are passed directly
     * to the caller.
     *
     * @param data the Avro message with its Confluent header,
     *             or null for a Kafka tombstone
     * @return the mapped result, or null for a tombstone or rejected record
     * @throws AvroReadException if message validation, schema lookup,
     *                           schema resolution, or decoding fails
     * @throws IllegalStateException if recursive deserialization is detected
     * @throws NullPointerException if the mapper returns null
     */
    public T deserialize(byte[] data) {
        if (data == null) {
            return null;
        }
        int schemaId = readSchemaId(data);
        Context context = contexts.get();
        // Recursive calls could reset the decoder while the current
        // record is still being processed.
        if (context.isDecoding) {
            throw new IllegalStateException("Reentrant deserialization is not supported");
        }
        context.isDecoding = true;
        try {
            ReadPlan plan = getOrCompilePlan(context.plans, schemaId);
            // Reuse the decoder to reduce object allocation between messages.
            context.decoder =
                    DecoderFactory.get()
                            .binaryDecoder(
                                    data, HEADER_SIZE, data.length - HEADER_SIZE, context.decoder);
            Object[] values = plan.execute(context.decoder);
            if (values == null) {
                return null;
            }
            ResultRow row = new ResultRow(spec.schema(), values);
            return Objects.requireNonNull(mapper.apply(row), "mapper returned null");
        } finally {
            context.isDecoding = false;
        }
    }

    /**
     * Releases the decoder and cached read plans of the current thread.
     *
     * <p>Does not affect other threads. A new context is created
     * when the current thread deserializes another record.
     *
     * @throws IllegalStateException if deserialization is in progress
     *                               on the current thread
     */
    public void clearThreadContext() {
        if (contexts.get().isDecoding) {
            throw new IllegalStateException("Cannot clear an active context");
        }
        contexts.remove();
    }

    private int readSchemaId(byte[] data) {
        if (data.length < HEADER_SIZE || data[0] != 0) {
            throw new AvroReadException(
                    AvroReadException.Stage.FRAME,
                    null,
                    "Expected a Confluent v0 header (5 bytes)",
                    null);
        }

        // Confluent stores the schema ID in big-endian byte order.
        // Mask each byte to prevent sign extension during conversion to int.
        int id =
                ((data[1] & 0xff) << 24)
                        | ((data[2] & 0xff) << 16)
                        | ((data[3] & 0xff) << 8)
                        | (data[4] & 0xff);
        if (id < 0 || data.length > maxMessageBytes) {
            throw new AvroReadException(
                    AvroReadException.Stage.FRAME,
                    id,
                    "Invalid schema ID or message exceeds configured byte limit",
                    null);
        }
        return id;
    }

    private ReadPlan getOrCompilePlan(Map<Integer, ReadPlan> plans, int schemaId) {
        ReadPlan cached = plans.get(schemaId);
        if (cached != null) {
            return cached;
        }

        ReadPlan plan = compile(schemaId);
        plans.put(schemaId, plan);

        // Limit memory usage while keeping recently used plans available.
        if (plans.size() > planCapacity) {
            Integer leastRecentlyUsed = plans.keySet().iterator().next();
            plans.remove(leastRecentlyUsed);
        }
        return plan;
    }

    private ReadPlan compile(int id) {
        Schema writer;
        try {
            writer = Objects.requireNonNull(provider.getSchemaById(id), "provider returned null");
        } catch (Exception e) {

            // Preserve the interrupt status so the caller can detect
            // interruption after the exception is wrapped.
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new AvroReadException(
                    AvroReadException.Stage.SCHEMA_LOOKUP,
                    id,
                    "Cannot fetch writer schema ID " + id,
                    e);
        }
        try {
            return ReadPlan.compile(id, writer, spec);
        } catch (RuntimeException e) {
            throw new AvroReadException(
                    AvroReadException.Stage.SCHEMA_RESOLUTION,
                    id,
                    "Cannot resolve writer schema ID " + id,
                    e);
        }
    }

    /**
     * Holds the mutable deserialization state of a single thread.
     */
    private static final class Context {

        private BinaryDecoder decoder;

        // Access order keeps the least recently used plan at the
        // beginning of the map for cache eviction.
        private final Map<Integer, ReadPlan> plans = new LinkedHashMap<>(16, 0.75f, true);
        private boolean isDecoding;
    }
}
