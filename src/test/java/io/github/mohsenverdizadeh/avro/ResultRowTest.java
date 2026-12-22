package io.github.mohsenverdizadeh.avro;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.util.Utf8;
import org.junit.jupiter.api.Test;

class ResultRowTest {
    @Test
    void testComplexValuesSurviveBinaryRoundTrip() throws IOException {
        var schema = new Schema.Parser().parse("""
                {"type":"record","name":"Payload","fields":[
                  {"name":"state","type":{"type":"enum","name":"State","symbols":["ON","OFF"]}},
                  {"name":"counts","type":{"type":"map","values":"int"}},
                  {"name":"data","type":"bytes"},
                  {"name":"code","type":{"type":"fixed","name":"Code","size":2}}
                ]}
                """);
        var record = new GenericData.Record(schema);
        record.put("state", new GenericData.EnumSymbol(schema.getField("state").schema(), "OFF"));
        record.put("counts", Map.of("ok", 42));
        record.put("data", ByteBuffer.wrap(new byte[]{0, -1, 2}));
        record.put("code", new GenericData.Fixed(schema.getField("code").schema(), new byte[]{7, 8}));

        var spec = ReaderSpec.forSchema(schema).build();
        var reader = new SmartAvroDeserializer<>(schemaId -> schema, spec, row -> row);
        byte[] frame = AvroFrames.encode(9, record);

        ResultRow row = reader.deserialize(frame);

        assertEquals(4, row.size());
        assertEquals("OFF", row.getEnum("state").toString());
        assertEquals(row.get("state"), row.get(0));
        assertEquals(42, row.getMap("counts").get(new Utf8("ok")));
        assertEquals(ByteBuffer.wrap(new byte[]{0, -1, 2}), row.getBytes("data"));
        assertArrayEquals(new byte[]{7, 8}, row.getFixed("code").bytes());
    }
}
