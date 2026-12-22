package io.github.mohsenverdizadeh.avro;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;
import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.io.BinaryDecoder;

/**
 * Represents a sequence of operations for selectively reading an Avro record.
 *
 * <p>Each plan is compiled for a writer schema and a reader specification.
 * It reads required fields, skips unnecessary fields, provides default
 * values, and applies filters.
 *
 * <p>A plan can be reused for records with the same writer schema.
 */
final class ReadPlan {

    private final int fieldCount;
    private final Step[] defaultSteps;
    private final Step[] writerSteps;

    private ReadPlan(int fieldCount, List<Step> defaultSteps, List<Step> writerSteps) {
        this.fieldCount = fieldCount;
        this.defaultSteps = defaultSteps.toArray(Step[]::new);
        this.writerSteps = writerSteps.toArray(Step[]::new);
    }

    /**
     * Compiles a read plan for the given writer schema and reader specification.
     *
     * <p>Schema compatibility and field mappings are resolved during compilation
     * to avoid repeating this work for every record.
     *
     * @param schemaId the writer schema ID
     * @param writerSchema the schema used to write the record
     * @param spec defines the required fields and filters
     * @return the compiled read plan
     * @throws IllegalArgumentException if the schemas are incompatible,
     *                                  the writer schema is not a record,
     *                                  or a writer field matches multiple reader fields
     */
    static ReadPlan compile(int schemaId, Schema writerSchema, ReaderSpec spec) {
        Schema readerSchema = spec.schema();
        validateCompatibility(readerSchema, writerSchema);

        // Use Avro's classic resolving reader. Do not modify global GenericData.
        GenericData model = new GenericData().setFastReaderEnabled(false);
        Schema.Field[] readerFieldsByWriterPosition = new Schema.Field[writerSchema.getFields().size()];
        List<Step> defaultSteps = new ArrayList<>();
        int lastRequiredWriterPosition = -1;

        // Match reader fields to writer fields before building operations
        // in writer order, which is required by Avro's binary format.
        for (Schema.Field readerField : readerSchema.getFields()) {
            Schema.Field writerField = SchemaCompatibility.lookupWriterField(writerSchema, readerField);
            if (writerField == null) {
                // Schema evolution may introduce reader fields that are absent
                // from older writer schemas. Compatibility validation guarantees
                // that these fields have a default value.
                // Create a separate step because no bytes exist for this field
                // in the writer's binary payload.
                defaultSteps.add(
                        defaultStep(readerField, spec.filterFor(readerField.name()), model));
            } else {
                // Existing logic
                if (readerFieldsByWriterPosition[writerField.pos()] != null) {
                    throw new IllegalArgumentException(
                            "Ambiguous mapping for writer field: " + writerField.name());
                }
                readerFieldsByWriterPosition[writerField.pos()] = readerField;
                lastRequiredWriterPosition =
                        Math.max(lastRequiredWriterPosition, writerField.pos());
            }
        }

        List<Step> writerSteps = new ArrayList<>(lastRequiredWriterPosition + 1);

        // Stop compiling at the last required writer field (tail truncation).
        for (int i = 0; i <= lastRequiredWriterPosition; i++) {
            Schema.Field writerField = writerSchema.getFields().get(i);
            Schema.Field readerField = readerFieldsByWriterPosition[i];
            if (readerField == null) {
                writerSteps.add(skipStep(schemaId, writerField));
            } else {
                writerSteps.add(
                        readStep(
                                schemaId,
                                writerField,
                                readerField,
                                spec.filterFor(readerField.name()),
                                model));
            }
        }
        return new ReadPlan(readerSchema.getFields().size(), defaultSteps, writerSteps);
    }

    /**
     * Executes the plan and returns the values of an accepted record.
     *
     * <p>Values are returned in reader schema order. Processing stops
     * as soon as a filter rejects the record.
     *
     * <p>The decoder may not reach the end of the record.
     * Exceptions from filters are passed directly to the caller.
     *
     * @param decoder the decoder positioned at the beginning of the Avro record
     * @return the decoded values, or null if a filter rejects the record
     * @throws AvroReadException if reading or skipping a writer field fails
     */
    Object[] execute(BinaryDecoder decoder) {
        Object[] values = new Object[fieldCount];

        // Evaluate default values first to allow rejection without reading
        // any bytes from the record.
        for (Step step : defaultSteps) {
            if (!step.apply(decoder, values)) {
                return null;
            }
        }
        for (Step step : writerSteps) {
            if (!step.apply(decoder, values)) {
                return null;
            }
        }
        return values;
    }

    private static void validateCompatibility(Schema reader, Schema writer) {
        if (writer.getType() != Schema.Type.RECORD) {
            throw new IllegalArgumentException("Writer schema must be a record");
        }

        // Validate all possible writer values during compilation so
        // incompatible union branches are detected before reading records.
        var compatibility = SchemaCompatibility.checkReaderWriterCompatibility(reader, writer);
        if (compatibility.getType() != SchemaCompatibility.SchemaCompatibilityType.COMPATIBLE) {
            throw new IllegalArgumentException(compatibility.getDescription());
        }
    }

    private static Step defaultStep(
            Schema.Field readerField, Predicate<Object> filter, GenericData model) {
        Object template = model.getDefaultValue(readerField);
        int readerFieldPosition = readerField.pos();
        return (decoder, values) -> {

            // Protect the original default value from changes made
            // by filters or mappers processing individual records.
            Object value = model.deepCopy(readerField.schema(), template);
            values[readerFieldPosition] = value;
            return filter == null || filter.test(value);
        };
    }

    private static Step skipStep(int schemaId, Schema.Field writerField) {
        return (decoder, values) -> {
            try {
                GenericDatumReader.skip(writerField.schema(), decoder);
            } catch (IOException | RuntimeException cause) {
                throw decodeError(schemaId, writerField.name(), cause);
            }
            return true;
        };
    }

    private static Step readStep(
            int schemaId,
            Schema.Field writerField,
            Schema.Field readerField,
            Predicate<Object> filter,
            GenericData model) {
        GenericDatumReader<Object> datumReader =
                new GenericDatumReader<>(writerField.schema(), readerField.schema(), model);
        int readerFieldPosition = readerField.pos();
        return (decoder, values) -> {
            Object value;
            try {
                value = datumReader.read(null, decoder);
            } catch (IOException | RuntimeException cause) {
                throw decodeError(schemaId, writerField.name(), cause);
            }
            values[readerFieldPosition] = value;
            return filter == null || filter.test(value);
        };
    }

    private static AvroReadException decodeError(int schemaId, String field, Exception cause) {
        return new AvroReadException(
                AvroReadException.Stage.DECODE,
                schemaId,
                "Cannot decode/skip writer field '" + field + "' (schema ID " + schemaId + ")",
                cause);
    }

    /**
     * Represents a single operation in a read plan.
     */
    @FunctionalInterface
    private interface Step {

        /**
         * Applies the operation and determines whether processing should continue.
         *
         * <p>Default operations do not consume binary data.
         * Read and skip operations advance the decoder.
         *
         * @param decoder the decoder for the current record
         * @param values the output values in reader schema order
         * @return true to continue processing, or false to reject the record
         */
        boolean apply(BinaryDecoder decoder, Object[] values);
    }
}
