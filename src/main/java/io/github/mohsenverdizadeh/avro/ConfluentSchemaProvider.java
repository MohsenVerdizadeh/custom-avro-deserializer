package io.github.mohsenverdizadeh.avro;

import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import java.io.IOException;
import java.util.Objects;
import org.apache.avro.Schema;

/** Retrieves writer schemas using a caller-owned Schema Registry client. */
public final class ConfluentSchemaProvider implements WriterSchemaProvider {
    private final SchemaRegistryClient client;

    public ConfluentSchemaProvider(SchemaRegistryClient client) {
        this.client = Objects.requireNonNull(client, "client");
    }

    @Override
    public Schema getSchemaById(int id) throws IOException, RestClientException {
        ParsedSchema schema = client.getSchemaById(id);
        if (!(schema instanceof AvroSchema avro)) {
            throw new IllegalArgumentException("Schema ID " + id + " is not Avro");
        }
        return avro.rawSchema();
    }
}
