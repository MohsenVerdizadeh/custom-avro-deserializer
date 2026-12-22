# Custom Avro deserializer

A Java library for projecting and filtering Avro records encoded in Confluent's wire format. Configure a reader schema with `ReaderSpec`, supply writer schemas via `WriterSchemaProvider`, and pass a mapper to `SmartAvroDeserializer` to convert accepted rows to your result type.

## Build and test

Use JDK 21 and a running Docker engine.

```sh
./gradlew build
```

The integration test starts Kafka and Schema Registry in Docker. It publishes records with two writer schemas and verifies projection, filtering, and mapping. GitHub Actions runs the build on pushes and pull requests. Local reports are in `build/reports/tests/test/index.html`.
