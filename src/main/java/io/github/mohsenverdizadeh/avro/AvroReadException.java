package io.github.mohsenverdizadeh.avro;

/** Identifies a deserialization failure and its schema ID, if known. */
public final class AvroReadException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private final Stage stage;
    private final Integer schemaId;

    public AvroReadException(Stage stage, Integer schemaId, String message, Throwable cause) {
        super(message, cause);
        this.stage = stage;
        this.schemaId = schemaId;
    }

    public Stage stage() {
        return stage;
    }

    public Integer schemaId() {
        return schemaId;
    }

    public enum Stage {
        FRAME,
        SCHEMA_LOOKUP,
        SCHEMA_RESOLUTION,
        DECODE
    }
}
