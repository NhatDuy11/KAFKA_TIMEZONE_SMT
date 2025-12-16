package com.example.kafka.smt;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Timestamp;
import org.apache.kafka.connect.transforms.Transformation;
import org.apache.kafka.connect.transforms.util.SimpleConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Kafka Connect SMT để chuyển đổi các cột timestamp sang timezone đích.
 * 
 * Cấu hình đơn giản (giống Debezium TimezoneConverter):
 * - Chỉ cần set target.timezone, SMT sẽ TỰ ĐỘNG phát hiện tất cả cột timestamp
 * - Hoặc chỉ định danh sách cột cụ thể qua timestamp.fields
 * 
 * Ví dụ config:
 * transforms=timezone
 * transforms.timezone.type=com.example.kafka.smt.TimestampTimezoneConverter$Value
 * transforms.timezone.target.timezone=Asia/Ho_Chi_Minh
 * 
 * @param <R> ConnectRecord type
 */
public abstract class TimestampTimezoneConverter<R extends ConnectRecord<R>> implements Transformation<R> {

    private static final Logger log = LoggerFactory.getLogger(TimestampTimezoneConverter.class);

    // Config keys
    public static final String TIMESTAMP_FIELDS_CONFIG = "timestamp.fields";
    public static final String TARGET_TIMEZONE_CONFIG = "target.timezone";
    public static final String OUTPUT_FORMAT_CONFIG = "output.format";
    public static final String AUTO_DETECT_CONFIG = "auto.detect";

    // Default values
    private static final String DEFAULT_TIMEZONE = "Asia/Ho_Chi_Minh";
    private static final String DEFAULT_OUTPUT_FORMAT = "STRING";

    // Output format constants
    private static final int FORMAT_TIMESTAMP = 0;
    private static final int FORMAT_STRING = 1;
    private static final int FORMAT_EPOCH_MILLIS = 2;

    // Logical names for timestamp types
    private static final String TIMESTAMP_LOGICAL_NAME = Timestamp.LOGICAL_NAME;
    private static final String DATE_LOGICAL_NAME = "org.apache.kafka.connect.data.Date";
    private static final String TIME_LOGICAL_NAME = "org.apache.kafka.connect.data.Time";

    // Config definition
    public static final ConfigDef CONFIG_DEF = new ConfigDef()
            .define(TIMESTAMP_FIELDS_CONFIG,
                    ConfigDef.Type.STRING,
                    "",
                    ConfigDef.Importance.MEDIUM,
                    "Danh sách các cột timestamp cần chuyển đổi (phân cách bởi dấu phẩy). Để trống để tự động phát hiện.")
            .define(TARGET_TIMEZONE_CONFIG,
                    ConfigDef.Type.STRING,
                    DEFAULT_TIMEZONE,
                    ConfigDef.Importance.HIGH,
                    "Timezone đích. Mặc định: Asia/Ho_Chi_Minh (UTC+7)")
            .define(OUTPUT_FORMAT_CONFIG,
                    ConfigDef.Type.STRING,
                    DEFAULT_OUTPUT_FORMAT,
                    ConfigDef.Importance.MEDIUM,
                    "Định dạng output: TIMESTAMP, STRING, EPOCH_MILLIS. Mặc định: STRING")
            .define(AUTO_DETECT_CONFIG,
                    ConfigDef.Type.BOOLEAN,
                    true,
                    ConfigDef.Importance.MEDIUM,
                    "Tự động phát hiện tất cả cột timestamp/date/time khi timestamp.fields để trống. Mặc định: true");

    // Instance fields
    private Set<String> timestampFields;
    private ZoneId targetZone;
    private int outputFormatCode;
    private DateTimeFormatter isoFormatter;
    private boolean autoDetect;
    // REMOVED: timezoneOffsetMillis - was buggy with DST, now calculated
    // dynamically

    // Schema cache
    private final Map<Schema, Schema> schemaCache = new ConcurrentHashMap<>();

    // Performance: Cache timestamp fields per schema - avoid recalculating every
    // record
    private final Map<Schema, Set<String>> timestampFieldsCache = new ConcurrentHashMap<>();

    @Override
    public void configure(Map<String, ?> configs) {
        SimpleConfig config = new SimpleConfig(CONFIG_DEF, configs);

        // Parse timestamp fields
        String fieldsStr = config.getString(TIMESTAMP_FIELDS_CONFIG);
        if (fieldsStr != null && !fieldsStr.trim().isEmpty()) {
            List<String> fieldsList = Arrays.asList(fieldsStr.split(","));
            this.timestampFields = new HashSet<>(fieldsList.size());
            for (String field : fieldsList) {
                this.timestampFields.add(field.trim());
            }
            this.autoDetect = false; // Có danh sách fields -> không auto detect
        } else {
            this.timestampFields = new HashSet<>();
            this.autoDetect = config.getBoolean(AUTO_DETECT_CONFIG);
        }

        // Parse target timezone
        String timezone = config.getString(TARGET_TIMEZONE_CONFIG);
        this.targetZone = ZoneId.of(timezone);

        // Parse output format
        String outputFormatStr = config.getString(OUTPUT_FORMAT_CONFIG).toUpperCase();
        switch (outputFormatStr) {
            case "TIMESTAMP":
                this.outputFormatCode = FORMAT_TIMESTAMP;
                break;
            case "EPOCH_MILLIS":
                this.outputFormatCode = FORMAT_EPOCH_MILLIS;
                break;
            default:
                this.outputFormatCode = FORMAT_STRING;
        }

        // Initialize ISO formatter
        this.isoFormatter = DateTimeFormatter.ISO_OFFSET_DATE_TIME.withZone(targetZone);

        log.info("TimestampTimezoneConverter configured: timezone={}, format={}, autoDetect={}, fields={}",
                targetZone, outputFormatStr, autoDetect, timestampFields);
    }

    @Override
    public R apply(R record) {
        Schema schema = operatingSchema(record);
        Object value = operatingValue(record);

        if (value == null) {
            return record;
        }

        // Handle Struct (schema-based) records
        if (value instanceof Struct) {
            // Performance: Get cached timestamp fields for this schema
            Set<String> fieldsToConvert = getTimestampFieldsForSchema(schema);

            // Performance: Early return - skip entirely if no timestamp fields
            if (fieldsToConvert.isEmpty()) {
                return record;
            }

            Struct struct = (Struct) value;
            Struct updatedStruct = convertStructTimestamps(schema, struct, fieldsToConvert);
            return newRecord(record, getOrCreateSchema(schema), updatedStruct);
        }

        // Handle Map (schemaless) records
        if (value instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> map = (Map<String, Object>) value;
            Map<String, Object> updatedMap = convertMapTimestamps(map);
            return newRecord(record, null, updatedMap);
        }

        return record;
    }

    /**
     * Performance: Get cached timestamp fields for a schema.
     * This is called once per unique schema, not per record.
     */
    private Set<String> getTimestampFieldsForSchema(Schema schema) {
        if (schema == null) {
            return java.util.Collections.emptySet();
        }
        return timestampFieldsCache.computeIfAbsent(schema, this::detectTimestampFields);
    }

    /**
     * Performance: Detect timestamp fields ONCE per schema.
     * All String operations (toLowerCase, contains) happen here, not in hot path.
     */
    private Set<String> detectTimestampFields(Schema schema) {
        Set<String> result = new HashSet<>();

        for (Field field : schema.fields()) {
            if (shouldConvertField(field)) {
                result.add(field.name());
            }
        }

        if (log.isDebugEnabled() && !result.isEmpty()) {
            log.debug("Detected timestamp fields for schema '{}': {}", schema.name(), result);
        }

        return result;
    }

    /**
     * Kiểm tra xem field có phải là timestamp type không.
     * CHỈ được gọi từ detectTimestampFields() - KHÔNG gọi trong hot path.
     */
    private boolean shouldConvertField(Field field) {
        // Nếu có danh sách fields cụ thể -> check field name
        if (!timestampFields.isEmpty()) {
            return timestampFields.contains(field.name());
        }

        // Auto detect: kiểm tra schema type
        if (!autoDetect) {
            return false;
        }

        Schema fieldSchema = field.schema();
        if (fieldSchema == null) {
            return false;
        }

        // Check logical name (Timestamp, Date, Time)
        String logicalName = fieldSchema.name();
        if (logicalName != null) {
            if (TIMESTAMP_LOGICAL_NAME.equals(logicalName) ||
                    DATE_LOGICAL_NAME.equals(logicalName) ||
                    TIME_LOGICAL_NAME.equals(logicalName)) {
                return true;
            }
        }

        // Check data type: INT64 có thể là epoch millis
        // Chỉ convert nếu field name gợi ý là timestamp
        if (fieldSchema.type() == Schema.Type.INT64) {
            String fieldName = field.name().toLowerCase();
            return fieldName.contains("time") ||
                    fieldName.contains("date") ||
                    fieldName.contains("created") ||
                    fieldName.contains("updated") ||
                    fieldName.contains("modified") ||
                    fieldName.contains("timestamp") ||
                    fieldName.endsWith("_at") ||
                    fieldName.endsWith("_on");
        }

        return false;
    }

    /**
     * Kiểm tra xem value có phải là timestamp không (cho schemaless records)
     */
    private boolean isTimestampValue(String fieldName, Object value) {
        // Nếu có danh sách fields cụ thể
        if (!timestampFields.isEmpty()) {
            return timestampFields.contains(fieldName);
        }

        if (!autoDetect) {
            return false;
        }

        // Auto detect dựa vào type và field name
        if (value instanceof Date) {
            return true;
        }

        if (value instanceof Long || value instanceof Integer) {
            String name = fieldName.toLowerCase();
            return name.contains("time") ||
                    name.contains("date") ||
                    name.contains("created") ||
                    name.contains("updated") ||
                    name.contains("modified") ||
                    name.contains("timestamp") ||
                    name.endsWith("_at") ||
                    name.endsWith("_on");
        }

        return false;
    }

    private Schema getOrCreateSchema(Schema originalSchema) {
        if (originalSchema == null) {
            return null;
        }

        // Always check if schema needs update (for any output format)
        return schemaCache.computeIfAbsent(originalSchema, this::createUpdatedSchema);
    }

    /**
     * Create updated schema based on output format.
     * - STRING: Convert timestamp fields to STRING
     * - TIMESTAMP: Convert STRING/INT64 timestamp fields to Timestamp logical type
     * - EPOCH_MILLIS: Convert to INT64
     */
    private Schema createUpdatedSchema(Schema originalSchema) {
        Set<String> fieldsToConvert = getTimestampFieldsForSchema(originalSchema);

        // Check if any field needs schema update
        boolean needsSchemaUpdate = false;
        for (Field field : originalSchema.fields()) {
            if (fieldsToConvert.contains(field.name())) {
                Schema fieldSchema = field.schema();
                String logicalName = fieldSchema.name();

                // If field is already the target type, skip
                if (outputFormatCode == FORMAT_TIMESTAMP && Timestamp.LOGICAL_NAME.equals(logicalName)) {
                    continue;
                }
                if (outputFormatCode == FORMAT_STRING && fieldSchema.type() == Schema.Type.STRING
                        && logicalName == null) {
                    continue;
                }
                if (outputFormatCode == FORMAT_EPOCH_MILLIS && fieldSchema.type() == Schema.Type.INT64
                        && logicalName == null) {
                    continue;
                }
                needsSchemaUpdate = true;
                break;
            }
        }

        if (!needsSchemaUpdate) {
            return originalSchema;
        }

        SchemaBuilder builder = SchemaBuilder.struct().name(originalSchema.name());
        if (originalSchema.isOptional()) {
            builder.optional();
        }

        for (Field field : originalSchema.fields()) {
            if (fieldsToConvert.contains(field.name())) {
                Schema newFieldSchema = getTargetFieldSchema(field.schema().isOptional());
                builder.field(field.name(), newFieldSchema);
            } else {
                builder.field(field.name(), field.schema());
            }
        }

        return builder.build();
    }

    /**
     * Get target schema type based on output format.
     */
    private Schema getTargetFieldSchema(boolean isOptional) {
        switch (outputFormatCode) {
            case FORMAT_STRING:
                return isOptional ? Schema.OPTIONAL_STRING_SCHEMA : Schema.STRING_SCHEMA;
            case FORMAT_EPOCH_MILLIS:
                return isOptional ? Schema.OPTIONAL_INT64_SCHEMA : Schema.INT64_SCHEMA;
            case FORMAT_TIMESTAMP:
            default:
                return isOptional ? Timestamp.builder().optional().build() : Timestamp.SCHEMA;
        }
    }

    /**
     * Performance: Accepts pre-computed fieldsToConvert to avoid recalculating.
     */
    private Struct convertStructTimestamps(Schema schema, Struct originalStruct, Set<String> fieldsToConvert) {
        Schema updatedSchema = getOrCreateSchema(schema);
        Struct updatedStruct = new Struct(updatedSchema);

        for (Field field : schema.fields()) {
            String fieldName = field.name();
            Object fieldValue = originalStruct.get(field);

            // Performance: O(1) HashSet lookup instead of method call with String
            // operations
            if (fieldValue != null && fieldsToConvert.contains(fieldName)) {
                Object convertedValue = convertTimestamp(fieldValue);
                updatedStruct.put(fieldName, convertedValue);
            } else {
                updatedStruct.put(fieldName, fieldValue);
            }
        }

        return updatedStruct;
    }

    private Map<String, Object> convertMapTimestamps(Map<String, Object> originalMap) {
        Map<String, Object> updatedMap = new HashMap<>(originalMap);

        for (Map.Entry<String, Object> entry : originalMap.entrySet()) {
            String fieldName = entry.getKey();
            Object originalValue = entry.getValue();

            if (originalValue != null && isTimestampValue(fieldName, originalValue)) {
                Object convertedValue = convertTimestamp(originalValue);
                updatedMap.put(fieldName, convertedValue);

                if (log.isDebugEnabled()) {
                    log.debug("Converted '{}': {} -> {}", fieldName, originalValue, convertedValue);
                }
            }
        }

        return updatedMap;
    }

    private Object convertTimestamp(Object value) {
        long epochMillis = parseToEpochMillis(value);
        if (epochMillis == Long.MIN_VALUE) {
            return value;
        }
        return formatOutput(epochMillis);
    }

    private long parseToEpochMillis(Object value) {
        if (value instanceof Long) {
            return (Long) value;
        }
        if (value instanceof Date) {
            return ((Date) value).getTime();
        }
        if (value instanceof Integer) {
            return ((Integer) value) * 1000L;
        }
        if (value instanceof String) {
            String strValue = (String) value;

            // Performance: Avoid exception overhead for ISO-8601 strings
            // Check first char - only try parseLong if it looks like a number
            if (!strValue.isEmpty()) {
                char firstChar = strValue.charAt(0);
                if (firstChar == '-' || (firstChar >= '0' && firstChar <= '9')) {
                    try {
                        return Long.parseLong(strValue);
                    } catch (NumberFormatException e) {
                        // Fall through to ISO-8601 parsing
                    }
                }
            }

            // Parse as ISO-8601 datetime string
            try {
                return Instant.parse(strValue).toEpochMilli();
            } catch (Exception ex) {
                log.warn("Could not parse timestamp: {}", strValue);
                return Long.MIN_VALUE;
            }
        }
        log.warn("Unsupported timestamp type: {}", value.getClass().getName());
        return Long.MIN_VALUE;
    }

    private Object formatOutput(long epochMillis) {
        switch (outputFormatCode) {
            case FORMAT_STRING:
                // STRING: Format với timezone đích (hiển thị đúng local time)
                return isoFormatter.format(Instant.ofEpochMilli(epochMillis));
            case FORMAT_EPOCH_MILLIS:
            case FORMAT_TIMESTAMP:
            default:
                // TIMESTAMP/EPOCH_MILLIS: Cộng offset để downstream system (UTC) hiển thị đúng
                // local time
                // Ví dụ: Input 08:30 UTC + 7h offset = 15:30 (khi Dremio đọc như UTC sẽ hiển
                // thị 15:30)
                // DST-safe: Tính offset động cho mỗi timestamp
                Instant instant = Instant.ofEpochMilli(epochMillis);
                long offsetMillis = targetZone.getRules().getOffset(instant).getTotalSeconds() * 1000L;
                long shiftedEpoch = epochMillis + offsetMillis;

                if (outputFormatCode == FORMAT_EPOCH_MILLIS) {
                    return shiftedEpoch;
                }
                return new Date(shiftedEpoch);
        }
    }

    @Override
    public ConfigDef config() {
        return CONFIG_DEF;
    }

    @Override
    public void close() {
        schemaCache.clear();
        timestampFieldsCache.clear();
    }

    protected abstract Schema operatingSchema(R record);

    protected abstract Object operatingValue(R record);

    protected abstract R newRecord(R record, Schema updatedSchema, Object updatedValue);

    /**
     * SMT cho Value
     */
    public static class Value<R extends ConnectRecord<R>> extends TimestampTimezoneConverter<R> {
        @Override
        protected Schema operatingSchema(R record) {
            return record.valueSchema();
        }

        @Override
        protected Object operatingValue(R record) {
            return record.value();
        }

        @Override
        protected R newRecord(R record, Schema updatedSchema, Object updatedValue) {
            return record.newRecord(
                    record.topic(),
                    record.kafkaPartition(),
                    record.keySchema(),
                    record.key(),
                    updatedSchema,
                    updatedValue,
                    record.timestamp());
        }
    }

    /**
     * SMT cho Key
     */
    public static class Key<R extends ConnectRecord<R>> extends TimestampTimezoneConverter<R> {
        @Override
        protected Schema operatingSchema(R record) {
            return record.keySchema();
        }

        @Override
        protected Object operatingValue(R record) {
            return record.key();
        }

        @Override
        protected R newRecord(R record, Schema updatedSchema, Object updatedValue) {
            return record.newRecord(
                    record.topic(),
                    record.kafkaPartition(),
                    updatedSchema,
                    updatedValue,
                    record.valueSchema(),
                    record.value(),
                    record.timestamp());
        }
    }
}
