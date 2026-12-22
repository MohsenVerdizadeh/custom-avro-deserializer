package io.github.mohsenverdizadeh.avro;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.io.EncoderFactory;

final class AvroFrames {
    static final Schema EVENT = new Schema.Parser().parse("""
            {"type":"record","name":"Event","fields":[
              {"name":"id","type":"int"},
              {"name":"label","type":"string"}
            ]}
            """);

    private AvroFrames() {}

    static byte[] event(int schemaId, int id) throws IOException {
        var record = new GenericData.Record(EVENT);
        record.put("id", id);
        record.put("label", "event-" + id);
        return encode(schemaId, record);
    }

    static byte[] encode(int schemaId, GenericData.Record record) throws IOException {
        try (var bytes = new ByteArrayOutputStream();
                var output = new DataOutputStream(bytes)) {
            // Confluent v0 prefixes the Avro payload with a magic byte and a big-endian schema ID.
            output.writeByte(0);
            output.writeInt(schemaId);
            var encoder = EncoderFactory.get().binaryEncoder(output, null);
            var writer = new GenericDatumWriter<GenericData.Record>(record.getSchema());
            writer.write(record, encoder);
            encoder.flush();
            return bytes.toByteArray();
        }
    }
}
