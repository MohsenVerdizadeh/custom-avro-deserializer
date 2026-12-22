package io.github.mohsenverdizadeh.avro;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;

class ReadPlanTest {
    @Test
    void testFilterReceivesPromotedValueOfAliasedField() throws IOException {
        Schema readerSchema = new Schema.Parser().parse("""
                {"type":"record","name":"Event","fields":[
                  {"name":"number","aliases":["id"],"type":"long"}
                ]}
                """);
        var spec = ReaderSpec.forSchema(readerSchema)
                .filter("number", value -> Long.valueOf(8).equals(value))
                .build();
        var reader = new SmartAvroDeserializer<>(schemaId -> AvroFrames.EVENT, spec, row -> row);

        ResultRow accepted = reader.deserialize(AvroFrames.event(1, 8));

        assertEquals(8L, accepted.getLong("number"));
        assertNull(reader.deserialize(AvroFrames.event(1, 9)));
    }

    @Test
    void testDefaultListIsFilteredAndCopiedForEachRecord() throws IOException {
        var schema = new Schema.Parser().parse("""
                {"type":"record","name":"Event","fields":[
                  {"name":"tags","type":{"type":"array","items":"int"},"default":[1]}
                ]}
                """);
        var spec = ReaderSpec.forSchema(schema)
                .filter("tags", value -> List.of(1).equals(value))
                .build();
        var reader = new SmartAvroDeserializer<>(schemaId -> AvroFrames.EVENT, spec, row -> row);
        byte[] frame = AvroFrames.event(1, 8);

        reader.deserialize(frame).getList("tags").clear();

        assertEquals(List.of(1), reader.deserialize(frame).getList("tags"));
    }

    @Test
    void testProjectionSkipsLeadingField() throws IOException {
        var label = new Schema.Parser().parse("""
                {"type":"record","name":"Event","fields":[{"name":"label","type":"string"}]}
                """);
        var reader = new SmartAvroDeserializer<>(
                schemaId -> AvroFrames.EVENT, ReaderSpec.forSchema(label).build(), row -> row.getString("label"));

        assertEquals("event-512", reader.deserialize(AvroFrames.event(1, 512)));
    }

    @Test
    void testProjectionIgnoresDamagedTrailingField() throws IOException {
        var idOnly = new Schema.Parser().parse("""
                {"type":"record","name":"Event","fields":[{"name":"id","type":"int"}]}
                """);
        var reader = new SmartAvroDeserializer<>(
                schemaId -> AvroFrames.EVENT, ReaderSpec.forSchema(idOnly).build(), row -> row.getInt("id"));
        byte[] frame = AvroFrames.event(1, 512);
        byte[] truncated = Arrays.copyOf(frame, frame.length - 1);

        assertEquals(512, reader.deserialize(truncated));
    }
}
