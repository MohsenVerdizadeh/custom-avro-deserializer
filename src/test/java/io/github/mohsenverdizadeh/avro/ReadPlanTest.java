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
    void testAliasPromotionAndIndependentMutableDefaults() throws IOException {
        Schema readerSchema = new Schema.Parser().parse("""
                {"type":"record","name":"Event","fields":[
                  {"name":"tags","type":{"type":"array","items":"int"},"default":[1]},
                  {"name":"number","aliases":["id"],"type":"long"}
                ]}
                """);
        var spec = ReaderSpec.forSchema(readerSchema)
                .filter("tags", value -> List.of(1).equals(value))
                .filter("number", value -> Long.valueOf(8).equals(value))
                .build();
        var reader = new SmartAvroDeserializer<>(id -> AvroFrames.EVENT, spec, row -> row);
        byte[] frame = AvroFrames.event(1, 8);
        var first = reader.deserialize(frame);
        assertEquals(8L, first.getLong("number"));
        first.getList("tags").clear();
        assertEquals(List.of(1), reader.deserialize(frame).getList("tags"));
        assertNull(reader.deserialize(AvroFrames.event(1, 9)));
    }

    @Test
    void testProjectionSkipsLeadingFieldAndIgnoresDamagedTrailingField() throws IOException {
        var label = new Schema.Parser().parse("""
                {"type":"record","name":"Event","fields":[{"name":"label","type":"string"}]}
                """);
        var id = new Schema.Parser().parse("""
                {"type":"record","name":"Event","fields":[{"name":"id","type":"int"}]}
                """);
        var labels = new SmartAvroDeserializer<>(key -> AvroFrames.EVENT,
                ReaderSpec.forSchema(label).build(), row -> row.getString("label"));
        var ids = new SmartAvroDeserializer<>(key -> AvroFrames.EVENT,
                ReaderSpec.forSchema(id).build(), row -> row.getInt("id"));
        byte[] frame = AvroFrames.event(1, 512);
        assertEquals("event-512", labels.deserialize(frame));
        assertEquals(512, ids.deserialize(Arrays.copyOf(frame, frame.length - 1)));
    }
}
