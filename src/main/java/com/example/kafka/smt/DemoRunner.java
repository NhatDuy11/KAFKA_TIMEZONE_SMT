package com.example.kafka.smt;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Timestamp;
import org.apache.kafka.connect.source.SourceRecord;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;

/**
 * Demo để in ra kết quả chuyển đổi - chạy bằng: mvn exec:java
 */
public class DemoRunner {

    private static final DateTimeFormatter FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss z");

    public static void main(String[] args) {
        System.out.println("\n" + repeat("=", 80));
        System.out.println("DEMO: Timestamp Timezone Converter");
        System.out.println(repeat("=", 80));

        // Test 1: TIMESTAMP format
        System.out.println("\n--- TEST 1: TIMESTAMP format (Default - giu nguyen epoch) ---");
        testWithFormat("TIMESTAMP");

        // Test 2: STRING format
        System.out.println("\n--- TEST 2: STRING format (Hien thi voi timezone +07:00) ---");
        testWithFormat("STRING");

        // Test 3: EPOCH_MILLIS format
        System.out.println("\n--- TEST 3: EPOCH_MILLIS format (Giu nguyen epoch Long) ---");
        testWithFormat("EPOCH_MILLIS");

        // Test 4: Multiple fields
        System.out.println("\n--- TEST 4: Nhieu cot timestamp ---");
        testMultipleFields();

        System.out.println("\n" + repeat("=", 80));
        System.out.println("DEMO COMPLETED!");
        System.out.println(repeat("=", 80) + "\n");
    }

    private static void testWithFormat(String outputFormat) {
        TimestampTimezoneConverter<SourceRecord> transformer = new TimestampTimezoneConverter.Value<>();

        Map<String, String> config = new HashMap<>();
        config.put("timestamp.fields", "created_at");
        config.put("target.timezone", "Asia/Ho_Chi_Minh");
        config.put("output.format", outputFormat);
        transformer.configure(config);

        // Input: UTC 2024-01-15 08:30:00
        Instant inputInstant = Instant.parse("2024-01-15T08:30:00Z");
        Date inputDate = Date.from(inputInstant);

        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("name", Schema.STRING_SCHEMA)
                .field("created_at", outputFormat.equals("EPOCH_MILLIS") ? Schema.INT64_SCHEMA : Timestamp.SCHEMA)
                .build();

        Object timestampValue = outputFormat.equals("EPOCH_MILLIS") ? inputInstant.toEpochMilli() : inputDate;

        Struct struct = new Struct(schema)
                .put("id", 123)
                .put("name", "Test User")
                .put("created_at", timestampValue);

        SourceRecord record = new SourceRecord(
                null, null, "test-topic", 0,
                null, null, schema, struct);

        // Transform
        SourceRecord result = transformer.apply(record);
        Struct resultStruct = (Struct) result.value();
        Object outputValue = resultStruct.get("created_at");

        // In ket qua
        System.out.println("  INPUT:");
        System.out.println("    - Epoch millis : " + inputInstant.toEpochMilli());
        System.out.println("    - UTC          : " + formatInstant(inputInstant, "UTC"));
        System.out.println("    - Vietnam      : " + formatInstant(inputInstant, "Asia/Ho_Chi_Minh"));

        System.out.println("  OUTPUT (" + outputFormat + "):");
        if (outputValue instanceof Date) {
            Date outDate = (Date) outputValue;
            Instant outInstant = outDate.toInstant();
            System.out.println("    - Type         : java.util.Date");
            System.out.println("    - Epoch millis : " + outDate.getTime());
            System.out.println("    - UTC          : " + formatInstant(outInstant, "UTC"));
            System.out.println("    - Vietnam      : " + formatInstant(outInstant, "Asia/Ho_Chi_Minh"));
        } else if (outputValue instanceof String) {
            System.out.println("    - Type         : String");
            System.out.println("    - Value        : " + outputValue);
        } else if (outputValue instanceof Long) {
            Long outEpoch = (Long) outputValue;
            Instant outInstant = Instant.ofEpochMilli(outEpoch);
            System.out.println("    - Type         : Long");
            System.out.println("    - Epoch millis : " + outEpoch);
            System.out.println("    - UTC          : " + formatInstant(outInstant, "UTC"));
            System.out.println("    - Vietnam      : " + formatInstant(outInstant, "Asia/Ho_Chi_Minh"));
        }

        transformer.close();
    }

    private static void testMultipleFields() {
        TimestampTimezoneConverter<SourceRecord> transformer = new TimestampTimezoneConverter.Value<>();

        Map<String, String> config = new HashMap<>();
        config.put("timestamp.fields", "created_at,updated_at,deleted_at");
        config.put("target.timezone", "Asia/Ho_Chi_Minh");
        config.put("output.format", "STRING");
        transformer.configure(config);

        Instant instant1 = Instant.parse("2024-01-15T00:00:00Z");
        Instant instant2 = Instant.parse("2024-01-15T06:00:00Z");
        Instant instant3 = Instant.parse("2024-01-15T18:00:00Z");

        Schema schema = SchemaBuilder.struct()
                .field("id", Schema.INT32_SCHEMA)
                .field("created_at", Timestamp.SCHEMA)
                .field("updated_at", Timestamp.SCHEMA)
                .field("deleted_at", Timestamp.SCHEMA)
                .build();

        Struct struct = new Struct(schema)
                .put("id", 1)
                .put("created_at", Date.from(instant1))
                .put("updated_at", Date.from(instant2))
                .put("deleted_at", Date.from(instant3));

        SourceRecord record = new SourceRecord(
                null, null, "test-topic", 0,
                null, null, schema, struct);

        SourceRecord result = transformer.apply(record);
        Struct resultStruct = (Struct) result.value();

        System.out.println("  INPUT (UTC) -> OUTPUT (Vietnam String):");
        System.out.println(
                "    - created_at: " + formatInstant(instant1, "UTC") + " -> " + resultStruct.get("created_at"));
        System.out.println(
                "    - updated_at: " + formatInstant(instant2, "UTC") + " -> " + resultStruct.get("updated_at"));
        System.out.println(
                "    - deleted_at: " + formatInstant(instant3, "UTC") + " -> " + resultStruct.get("deleted_at"));

        transformer.close();
    }

    private static String formatInstant(Instant instant, String timezone) {
        ZonedDateTime zdt = instant.atZone(ZoneId.of(timezone));
        return FORMATTER.format(zdt);
    }

    private static String repeat(String s, int n) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < n; i++) {
            sb.append(s);
        }
        return sb.toString();
    }
}
