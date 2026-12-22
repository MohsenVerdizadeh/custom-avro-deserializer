package io.github.mohsenverdizadeh.avro;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericEnumSymbol;
import org.apache.avro.generic.GenericFixed;
import org.apache.avro.generic.GenericRecord;

/**
 * Represents the selected values of a deserialized Avro record.
 *
 * <p>Values are stored in reader schema order and follow Avro's
 * generic Java data model.
 *
 * <p>Values can be accessed by field name or position.
 * Returned values may be null or mutable. Unless otherwise
 * documented, no defensive copies are made when accessing them.
 */
public final class ResultRow {

    private final Schema schema;
    private final Object[] values;

    ResultRow(Schema schema, Object[] values) {
        this.schema = schema;
        this.values = values;
    }

    /**
     * Returns the value of the given reader field.
     *
     * @param name the reader field name
     * @return the field value, or null if its value is null
     * @throws NullPointerException if the name is null
     * @throws IllegalArgumentException if the field does not exist
     */
    public Object get(String name) {
        Schema.Field field = schema.getField(
                Objects.requireNonNull(name, "name")
        );

        if (field == null) {
            throw new IllegalArgumentException(
                    "Unknown reader field: " + name
            );
        }

        return values[field.pos()];
    }

    /**
     * Returns the field value at the given reader schema position.
     *
     * @param position the zero-based field position
     * @return the field value, which may be null
     * @throws IndexOutOfBoundsException if the position is outside the row
     */
    public Object get(int position) {
        return values[position];
    }

    /**
     * Returns the field value as the requested Java type.
     *
     * <p>Performs a type cast without converting the value.
     *
     * @param name the reader field name
     * @param type the Java type used to cast the value
     * @param <T> the requested Java type
     * @return the cast value, or null if the field value is null
     * @throws NullPointerException if the name or type is null
     * @throws IllegalArgumentException if the field does not exist
     * @throws ClassCastException if the value is not compatible with the type
     */
    public <T> T getAs(String name, Class<T> type) {
        return type.cast(get(name));
    }

    /**
     * Returns the field value as a Java String.
     *
     * <p>Normalizes Avro Utf8 and other CharSequence implementations.
     *
     * @param name the reader field name
     * @return the string value, or null
     */
    public String getString(String name) {
        CharSequence value = getAs(name, CharSequence.class);
        return value == null ? null : value.toString();
    }

    /**
     * Returns a non-null Avro long.
     *
     * @param name the reader field name
     * @return the field value as a Java long
     * @throws NullPointerException if the field value is null
     * @throws ClassCastException if the value is not a Long
     */
    public long getLong(String name) {
        return getAs(name, Long.class);
    }

    /**
     * Returns a non-null Avro int.
     *
     * @param name the reader field name
     * @return the field value as a Java int
     * @throws NullPointerException if the field value is null
     * @throws ClassCastException if the value is not an Integer
     */
    public int getInt(String name) {
        return getAs(name, Integer.class);
    }

    /**
     * Returns a non-null Avro float.
     *
     * @param name the reader field name
     * @return the field value as a Java float
     * @throws NullPointerException if the field value is null
     * @throws ClassCastException if the value is not a Float
     */
    public float getFloat(String name) {
        return getAs(name, Float.class);
    }

    /**
     * Returns a non-null Avro double.
     *
     * @param name the reader field name
     * @return the field value as a Java double
     * @throws NullPointerException if the field value is null
     * @throws ClassCastException if the value is not a Double
     */
    public double getDouble(String name) {
        return getAs(name, Double.class);
    }

    /**
     * Returns a non-null Avro boolean.
     *
     * @param name the reader field name
     * @return the field value as a Java boolean
     * @throws NullPointerException if the field value is null
     * @throws ClassCastException if the value is not a Boolean
     */
    public boolean getBoolean(String name) {
        return getAs(name, Boolean.class);
    }

    /**
     * Returns the bytes of an Avro bytes field.
     *
     * <p>The returned buffer is not copied.
     *
     * @param name the reader field name
     * @return the byte buffer, or null
     * @throws ClassCastException if the value is not a ByteBuffer
     */
    public ByteBuffer getBytes(String name) {
        return getAs(name, ByteBuffer.class);
    }

    /**
     * Returns an Avro array as a Java list.
     *
     * <p>Elements retain their original Avro Java types.
     *
     * @param name the reader field name
     * @return the list value, or null
     * @throws ClassCastException if the value is not a List
     */
    public List<?> getList(String name) {
        return getAs(name, List.class);
    }

    /**
     * Converts an Avro array to a Java object array.
     *
     * <p>Creates a new array without copying its individual elements.
     *
     * @param name the reader field name
     * @return a new object array, or null
     * @throws ClassCastException if the value is not a List
     */
    public Object[] getArray(String name) {
        List<?> list = getList(name);
        return list == null ? null : list.toArray();
    }

    /**
     * Returns an Avro map.
     *
     * <p>Keys and values retain their original Avro Java types.
     *
     * @param name the reader field name
     * @return the map value, or null
     * @throws ClassCastException if the value is not a Map
     */
    public Map<?, ?> getMap(String name) {
        return getAs(name, Map.class);
    }

    /**
     * Returns a nested Avro record.
     *
     * @param name the reader field name
     * @return the nested record, or null
     * @throws ClassCastException if the value is not a GenericRecord
     */
    public GenericRecord getRecord(String name) {
        return getAs(name, GenericRecord.class);
    }

    /**
     * Returns an Avro enum symbol.
     *
     * @param name the reader field name
     * @return the enum symbol, or null
     * @throws ClassCastException if the value is not a GenericEnumSymbol
     */
    public GenericEnumSymbol<?> getEnum(String name) {
        return getAs(name, GenericEnumSymbol.class);
    }

    /**
     * Returns an Avro fixed value.
     *
     * @param name the reader field name
     * @return the fixed value, or null
     * @throws ClassCastException if the value is not a GenericFixed
     */
    public GenericFixed getFixed(String name) {
        return getAs(name, GenericFixed.class);
    }

    /**
     * Tests whether a known field is null.
     *
     * @param name the reader field name
     * @return true if the field value is null
     */
    public boolean isNull(String name) {
        return get(name) == null;
    }

    /**
     * Returns the number of fields in the projection.
     *
     * @return the number of projected fields
     */
    public int size() {
        return values.length;
    }
}
