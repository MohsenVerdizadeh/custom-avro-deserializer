package io.github.mohsenverdizadeh.avro;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;
import org.apache.avro.Schema;

/** Defines a reader schema and filters on its top-level fields. */
public final class ReaderSpec {
    private final Schema schema;
    private final Map<String, Predicate<Object>> filters;

    private ReaderSpec(Schema schema, Map<String, Predicate<Object>> filters) {
        this.schema = schema;
        this.filters = Map.copyOf(filters);
    }

    public static Builder forSchema(Schema schema) {
        return new Builder(schema);
    }

    Schema schema() {
        return schema;
    }

    Predicate<Object> filterFor(String field) {
        return filters.get(field);
    }

    public static final class Builder {
        private final Schema schema;
        private final Map<String, Predicate<Object>> filters = new HashMap<>();

        private Builder(Schema schema) {
            Objects.requireNonNull(schema, "schema");
            if (schema.getType() != Schema.Type.RECORD) {
                throw new IllegalArgumentException("Reader schema must be a record");
            }
            this.schema = new Schema.Parser().parse(schema.toString());
        }

        /** Filters resolved values, including defaults and nulls, in registration order. */
        public Builder filter(String field, Predicate<Object> predicate) {
            Objects.requireNonNull(field, "field");
            Objects.requireNonNull(predicate, "predicate");
            if (schema.getField(field) == null) {
                throw new IllegalArgumentException("Unknown reader field: " + field);
            }
            filters.merge(field, predicate, Predicate::and);
            return this;
        }

        public ReaderSpec build() {
            return new ReaderSpec(schema, filters);
        }
    }
}
