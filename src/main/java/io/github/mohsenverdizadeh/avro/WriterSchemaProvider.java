package io.github.mohsenverdizadeh.avro;

import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import java.io.IOException;
import org.apache.avro.Schema;

/** Provides writer schemas for IDs from Confluent wire headers. */
@FunctionalInterface
public interface WriterSchemaProvider {
    /** Returns a non-null writer schema that must not be modified after retrieval. */
    Schema getSchemaById(int id) throws IOException, RestClientException;
}
