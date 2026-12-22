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
        var bytes = new ByteArrayOutputStream();
        var header = new DataOutputStream(bytes);
        header.writeByte(0);
        header.writeInt(schemaId);
        var encoder = EncoderFactory.get().binaryEncoder(bytes, null);
        new GenericDatumWriter<GenericData.Record>(record.getSchema()).write(record, encoder);
        encoder.flush();
        return bytes.toByteArray();
    }
}
