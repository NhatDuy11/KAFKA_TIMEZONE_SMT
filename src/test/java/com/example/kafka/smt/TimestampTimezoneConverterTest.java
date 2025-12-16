package com.example.kafka.smt;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Timestamp;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.*;

/**
 * Test cases cho TimestampTimezoneConverter SMT
 */
public class TimestampTimezoneConverterTest {

        private TimestampTimezoneConverter<SourceRecord> transformer;

        @Before
        public void setUp() {
                transformer = new TimestampTimezoneConverter.Value<>();
        }

        @After
        public void tearDown() {
                if (transformer != null) {
                        transformer.close();
                }
        }

        // ==================== Test cấu hình ====================

        @Test
        public void testConfigureWithDefaultTimezone() {
                Map<String, String> config = new HashMap<>();
                config.put("timestamp.fields", "created_at,updated_at");

                transformer.configure(config);
                // Nếu không có exception thì test pass
        }

        @Test
        public void testConfigureWithCustomTimezone() {
                Map<String, String> config = new HashMap<>();
                config.put("timestamp.fields", "event_time");
                config.put("target.timezone", "Asia/Tokyo");

                transformer.configure(config);
                // Nếu không có exception thì test pass
        }

        @Test
        public void testConfigureWithOutputFormatString() {
                Map<String, String> config = new HashMap<>();
                config.put("timestamp.fields", "created_at");
                config.put("output.format", "STRING");

                transformer.configure(config);
        }

        @Test
        public void testConfigureWithEmptyFields() {
                Map<String, String> config = new HashMap<>();
                config.put("timestamp.fields", "");

                transformer.configure(config);

                // Record không nên bị thay đổi khi không có fields
                SourceRecord record = createRecordWithDate("2024-01-15T08:30:00Z");
                SourceRecord result = transformer.apply(record);

                assertNotNull(result);
        }

        // ==================== Test chuyển đổi với Date ====================

        @Test
        public void testConvertDateFromUTCToVietnam() {
                // Cấu hình
                Map<String, String> config = new HashMap<>();
                config.put("timestamp.fields", "created_at");
                config.put("target.timezone", "Asia/Ho_Chi_Minh");
                config.put("output.format", "TIMESTAMP");
                transformer.configure(config);

                // Tạo record với timestamp UTC: 2024-01-15T08:30:00Z
                Instant utcInstant = Instant.parse("2024-01-15T08:30:00Z");
                Date utcDate = Date.from(utcInstant);
                SourceRecord record = createRecordWithTimestamp(utcDate);

                // Transform
                SourceRecord result = transformer.apply(record);

                // Verify
                assertNotNull(result);
                Struct resultStruct = (Struct) result.value();
                Date convertedDate = (Date) resultStruct.get("created_at");

                assertNotNull(convertedDate);

                // TIMESTAMP format: epoch được CỘNG offset để downstream (UTC) hiển thị đúng
                // local time
                // UTC 08:30 + 7h offset = epoch tương ứng 15:30 UTC (khi Dremio đọc như UTC sẽ
                // hiển thị 15:30)
                long expectedShiftedEpoch = utcInstant.toEpochMilli() + (7 * 60 * 60 * 1000L);
                assertEquals(expectedShiftedEpoch, convertedDate.getTime());
        }

        @Test
        public void testConvertDatePreservesOtherFields() {
                Map<String, String> config = new HashMap<>();
                config.put("timestamp.fields", "created_at");
                config.put("target.timezone", "Asia/Ho_Chi_Minh");
                transformer.configure(config);

                // Tạo schema với nhiều fields
                Schema schema = SchemaBuilder.struct()
                                .field("id", Schema.INT32_SCHEMA)
                                .field("name", Schema.STRING_SCHEMA)
                                .field("created_at", Timestamp.SCHEMA)
                                .field("active", Schema.BOOLEAN_SCHEMA)
                                .build();

                Struct struct = new Struct(schema)
                                .put("id", 123)
                                .put("name", "Test User")
                                .put("created_at", Date.from(Instant.parse("2024-01-15T08:30:00Z")))
                                .put("active", true);

                SourceRecord record = new SourceRecord(
                                null, null, "test-topic", 0,
                                null, null, schema, struct);

                // Transform
                SourceRecord result = transformer.apply(record);

                // Verify các field khác không bị thay đổi
                Struct resultStruct = (Struct) result.value();
                assertEquals(123, (int) resultStruct.getInt32("id"));
                assertEquals("Test User", resultStruct.getString("name"));
                assertEquals(true, resultStruct.getBoolean("active"));
        }

        // ==================== Test chuyển đổi với Long (epoch millis)
        // ====================

        @Test
        public void testConvertEpochMillisFromUTCToVietnam() {
                Map<String, String> config = new HashMap<>();
                config.put("timestamp.fields", "event_time");
                config.put("target.timezone", "Asia/Ho_Chi_Minh");
                config.put("output.format", "EPOCH_MILLIS");
                transformer.configure(config);

                // UTC 2024-01-15T08:30:00Z = 1705308600000 millis
                long utcEpochMillis = Instant.parse("2024-01-15T08:30:00Z").toEpochMilli();

                Schema schema = SchemaBuilder.struct()
                                .field("event_time", Schema.INT64_SCHEMA)
                                .build();

                Struct struct = new Struct(schema)
                                .put("event_time", utcEpochMillis);

                SourceRecord record = new SourceRecord(
                                null, null, "test-topic", 0,
                                null, null, schema, struct);

                // Transform
                SourceRecord result = transformer.apply(record);

                // Verify - EPOCH_MILLIS giữ nguyên giá trị (epoch là timezone-agnostic)
                Struct resultStruct = (Struct) result.value();
                Object eventTime = resultStruct.get("event_time");

                assertNotNull(eventTime);
                assertTrue(eventTime instanceof Long);

                // EPOCH_MILLIS: Cộng offset để downstream (UTC) hiển thị đúng local time
                long expectedShiftedEpoch = utcEpochMillis + (7 * 60 * 60 * 1000L);
                assertEquals(expectedShiftedEpoch, (long) eventTime);
        }

        // ==================== Test chuyển đổi với String output ====================

        @Test
        public void testConvertToStringFormat() {
                Map<String, String> config = new HashMap<>();
                config.put("timestamp.fields", "created_at");
                config.put("target.timezone", "Asia/Ho_Chi_Minh");
                config.put("output.format", "STRING");
                transformer.configure(config);

                Date utcDate = Date.from(Instant.parse("2024-01-15T08:30:00Z"));
                SourceRecord record = createRecordWithTimestamp(utcDate);

                // Transform
                SourceRecord result = transformer.apply(record);

                // Verify - output là String ISO-8601 với timezone +07:00
                Struct resultStruct = (Struct) result.value();
                Object createdAt = resultStruct.get("created_at");

                assertNotNull(createdAt);
                assertTrue(createdAt instanceof String);

                String dateString = (String) createdAt;
                // Kiểm tra có chứa +07:00 (Vietnam timezone)
                assertTrue("Expected +07:00 in output: " + dateString,
                                dateString.contains("+07:00"));
                // Kiểm tra thời gian là 15:30 (UTC 08:30 + 7h)
                assertTrue("Expected 15:30 in output: " + dateString,
                                dateString.contains("15:30"));
        }

        // ==================== Test với nhiều cột ====================

        @Test
        public void testConvertMultipleTimestampFields() {
                Map<String, String> config = new HashMap<>();
                config.put("timestamp.fields", "created_at,updated_at,deleted_at");
                config.put("target.timezone", "Asia/Ho_Chi_Minh");
                config.put("output.format", "TIMESTAMP");
                transformer.configure(config);

                Schema schema = SchemaBuilder.struct()
                                .field("id", Schema.INT32_SCHEMA)
                                .field("created_at", Timestamp.SCHEMA)
                                .field("updated_at", Timestamp.SCHEMA)
                                .field("deleted_at", Timestamp.SCHEMA)
                                .build();

                Instant instant1 = Instant.parse("2024-01-15T00:00:00Z");
                Instant instant2 = Instant.parse("2024-01-15T06:00:00Z");
                Instant instant3 = Instant.parse("2024-01-15T12:00:00Z");

                Struct struct = new Struct(schema)
                                .put("id", 1)
                                .put("created_at", Date.from(instant1))
                                .put("updated_at", Date.from(instant2))
                                .put("deleted_at", Date.from(instant3));

                SourceRecord record = new SourceRecord(
                                null, null, "test-topic", 0,
                                null, null, schema, struct);

                // Transform
                SourceRecord result = transformer.apply(record);

                // TIMESTAMP: epoch được cộng offset +7h
                long offset7h = 7 * 60 * 60 * 1000L;
                Struct resultStruct = (Struct) result.value();

                Date createdAt = (Date) resultStruct.get("created_at");
                assertEquals(instant1.toEpochMilli() + offset7h, createdAt.getTime());

                Date updatedAt = (Date) resultStruct.get("updated_at");
                assertEquals(instant2.toEpochMilli() + offset7h, updatedAt.getTime());

                Date deletedAt = (Date) resultStruct.get("deleted_at");
                assertEquals(instant3.toEpochMilli() + offset7h, deletedAt.getTime());
        }

        // ==================== Test với Schemaless (Map) ====================

        @Test
        public void testConvertSchemalessMap() {
                Map<String, String> config = new HashMap<>();
                config.put("timestamp.fields", "timestamp");
                config.put("target.timezone", "Asia/Ho_Chi_Minh");
                config.put("output.format", "TIMESTAMP");
                transformer.configure(config);

                // Tạo record schemaless (Map)
                Instant originalInstant = Instant.parse("2024-01-15T08:30:00Z");
                Map<String, Object> value = new HashMap<>();
                value.put("id", 1);
                value.put("message", "Hello");
                value.put("timestamp", Date.from(originalInstant));

                SourceRecord record = new SourceRecord(
                                null, null, "test-topic", 0,
                                null, null, null, value);

                // Transform
                SourceRecord result = transformer.apply(record);

                // Verify - epoch giữ nguyên
                assertNotNull(result);
                @SuppressWarnings("unchecked")
                Map<String, Object> resultMap = (Map<String, Object>) result.value();

                assertEquals(1, resultMap.get("id"));
                assertEquals("Hello", resultMap.get("message"));

                // TIMESTAMP: epoch được cộng offset +7h
                Date convertedTimestamp = (Date) resultMap.get("timestamp");
                long expectedShiftedEpoch = originalInstant.toEpochMilli() + (7 * 60 * 60 * 1000L);
                assertEquals(expectedShiftedEpoch, convertedTimestamp.getTime());
        }

        // ==================== Test với null values ====================

        @Test
        public void testNullValueNotConverted() {
                Map<String, String> config = new HashMap<>();
                config.put("timestamp.fields", "created_at");
                config.put("target.timezone", "Asia/Ho_Chi_Minh");
                transformer.configure(config);

                Schema schema = SchemaBuilder.struct()
                                .field("id", Schema.INT32_SCHEMA)
                                .field("created_at", Schema.OPTIONAL_INT64_SCHEMA)
                                .build();

                Struct struct = new Struct(schema)
                                .put("id", 1)
                                .put("created_at", null);

                SourceRecord record = new SourceRecord(
                                null, null, "test-topic", 0,
                                null, null, schema, struct);

                // Transform should not throw
                SourceRecord result = transformer.apply(record);

                Struct resultStruct = (Struct) result.value();
                assertNull(resultStruct.get("created_at"));
        }

        // ==================== Test field không tồn tại ====================

        @Test
        public void testNonExistentFieldIgnored() {
                Map<String, String> config = new HashMap<>();
                config.put("timestamp.fields", "non_existent_field");
                config.put("target.timezone", "Asia/Ho_Chi_Minh");
                transformer.configure(config);

                Schema schema = SchemaBuilder.struct()
                                .field("id", Schema.INT32_SCHEMA)
                                .field("name", Schema.STRING_SCHEMA)
                                .build();

                Struct struct = new Struct(schema)
                                .put("id", 1)
                                .put("name", "Test");

                SourceRecord record = new SourceRecord(
                                null, null, "test-topic", 0,
                                null, null, schema, struct);

                // Transform should not throw
                SourceRecord result = transformer.apply(record);

                // Record should be unchanged
                Struct resultStruct = (Struct) result.value();
                assertEquals(1, (int) resultStruct.getInt32("id"));
                assertEquals("Test", resultStruct.getString("name"));
        }

        // ==================== Test với Key transform ====================

        @Test
        public void testKeyTransform() {
                TimestampTimezoneConverter<SourceRecord> keyTransformer = new TimestampTimezoneConverter.Key<>();

                Map<String, String> config = new HashMap<>();
                config.put("timestamp.fields", "key_timestamp");
                config.put("target.timezone", "Asia/Ho_Chi_Minh");
                config.put("output.format", "TIMESTAMP");
                keyTransformer.configure(config);

                Instant originalInstant = Instant.parse("2024-01-15T08:30:00Z");

                Schema keySchema = SchemaBuilder.struct()
                                .field("key_timestamp", Timestamp.SCHEMA)
                                .build();

                Struct keyStruct = new Struct(keySchema)
                                .put("key_timestamp", Date.from(originalInstant));

                SourceRecord record = new SourceRecord(
                                null, null, "test-topic", 0,
                                keySchema, keyStruct, null, null);

                // Transform
                SourceRecord result = keyTransformer.apply(record);

                // Verify key - epoch giữ nguyên
                Struct resultKey = (Struct) result.key();
                // TIMESTAMP: epoch được cộng offset +7h
                Date convertedDate = (Date) resultKey.get("key_timestamp");
                long expectedShiftedEpoch = originalInstant.toEpochMilli() + (7 * 60 * 60 * 1000L);
                assertEquals(expectedShiftedEpoch, convertedDate.getTime());

                keyTransformer.close();
        }

        // ==================== Test với timezone khác ====================

        @Test
        public void testConvertToTokyoTimezone() {
                Map<String, String> config = new HashMap<>();
                config.put("timestamp.fields", "created_at");
                config.put("target.timezone", "Asia/Tokyo"); // UTC+9
                config.put("output.format", "TIMESTAMP");
                transformer.configure(config);

                Instant originalInstant = Instant.parse("2024-01-15T08:30:00Z");
                Date utcDate = Date.from(originalInstant);
                SourceRecord record = createRecordWithTimestamp(utcDate);

                // Transform
                SourceRecord result = transformer.apply(record);

                // TIMESTAMP: epoch được cộng offset +9h (Tokyo)
                Struct resultStruct = (Struct) result.value();
                Date convertedDate = (Date) resultStruct.get("created_at");
                long expectedShiftedEpoch = originalInstant.toEpochMilli() + (9 * 60 * 60 * 1000L);
                assertEquals(expectedShiftedEpoch, convertedDate.getTime());
        }

        // ==================== Test edge cases ====================

        @Test
        public void testMidnightConversion() {
                Map<String, String> config = new HashMap<>();
                config.put("timestamp.fields", "created_at");
                config.put("target.timezone", "Asia/Ho_Chi_Minh");
                config.put("output.format", "TIMESTAMP");
                transformer.configure(config);

                // UTC midnight = Vietnam 07:00 AM (epoch giữ nguyên)
                Instant utcMidnight = Instant.parse("2024-01-15T00:00:00Z");
                SourceRecord record = createRecordWithTimestamp(Date.from(utcMidnight));

                SourceRecord result = transformer.apply(record);

                // TIMESTAMP: epoch được cộng offset +7h
                Struct resultStruct = (Struct) result.value();
                Date convertedDate = (Date) resultStruct.get("created_at");
                long expectedShiftedEpoch = utcMidnight.toEpochMilli() + (7 * 60 * 60 * 1000L);
                assertEquals(expectedShiftedEpoch, convertedDate.getTime());
        }

        @Test
        public void testDateCrossover() {
                Map<String, String> config = new HashMap<>();
                config.put("timestamp.fields", "created_at");
                config.put("target.timezone", "Asia/Ho_Chi_Minh");
                config.put("output.format", "TIMESTAMP");
                transformer.configure(config);

                // UTC 18:00 Jan 15 = Vietnam 01:00 AM Jan 16 (epoch giữ nguyên)
                Instant utcEvening = Instant.parse("2024-01-15T18:00:00Z");
                SourceRecord record = createRecordWithTimestamp(Date.from(utcEvening));

                SourceRecord result = transformer.apply(record);

                // TIMESTAMP: epoch được cộng offset +7h
                Struct resultStruct = (Struct) result.value();
                Date convertedDate = (Date) resultStruct.get("created_at");
                long expectedShiftedEpoch = utcEvening.toEpochMilli() + (7 * 60 * 60 * 1000L);
                assertEquals(expectedShiftedEpoch, convertedDate.getTime());
        }

        // ==================== Helper methods ====================

        private SourceRecord createRecordWithDate(String isoDateTime) {
                Schema schema = SchemaBuilder.struct()
                                .field("created_at", Timestamp.SCHEMA)
                                .build();

                Struct struct = new Struct(schema)
                                .put("created_at", Date.from(Instant.parse(isoDateTime)));

                return new SourceRecord(
                                null, null, "test-topic", 0,
                                null, null, schema, struct);
        }

        private SourceRecord createRecordWithTimestamp(Date timestamp) {
                Schema schema = SchemaBuilder.struct()
                                .field("created_at", Timestamp.SCHEMA)
                                .build();

                Struct struct = new Struct(schema)
                                .put("created_at", timestamp);

                return new SourceRecord(
                                null, null, "test-topic", 0,
                                null, null, schema, struct);
        }
}
