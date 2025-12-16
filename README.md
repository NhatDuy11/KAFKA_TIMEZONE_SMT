# Kafka Connect SMT - Timezone Converter

[![Java](https://img.shields.io/badge/Java-11+-orange.svg)](https://openjdk.java.net/)
[![Kafka](https://img.shields.io/badge/Kafka-3.6.0-blue.svg)](https://kafka.apache.org/)
[![License](https://img.shields.io/badge/License-Apache%202.0-green.svg)](LICENSE)

A high-performance Kafka Connect Single Message Transform (SMT) for converting timestamp columns from UTC to any target timezone (default: `Asia/Ho_Chi_Minh` UTC+7).

## 🚀 Features

- **Automatic timestamp detection** - Automatically detects timestamp/date/time columns based on schema logical types
- **Multiple input formats** - Supports `java.util.Date`, `Long` (epoch millis), `Integer` (epoch seconds), `String` (epoch or ISO-8601)
- **Multiple output formats** - `TIMESTAMP`, `STRING` (ISO-8601), `EPOCH_MILLIS`
- **Schema conversion** - Automatically converts schema types (e.g., STRING → TIMESTAMP)
- **DST-safe** - Calculates timezone offset dynamically for each timestamp
- **High performance** - Schema caching, field detection caching, early return optimization
- **Both Key and Value transforms** - Supports transforming both record keys and values

## 📦 Installation

### Build from source

```bash
git clone https://github.com/NhatDuy11/KAFKA_TIMEZONE_SMT.git
cd KAFKA_TIMEZONE_SMT
mvn clean package -DskipTests
```

### Deploy to Kafka Connect

```bash
# Copy JAR to Kafka Connect plugins directory
cp target/kafka-smt-timezone-converter-1.1.0.jar /usr/share/java/kafka/

# For Strimzi/Kubernetes
cp target/kafka-smt-timezone-converter-1.1.0.jar /opt/kafka/libs/
```

## ⚙️ Configuration

### Configuration Properties

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `timestamp.fields` | String | `""` | Comma-separated list of timestamp fields to convert. Leave empty for auto-detection. |
| `target.timezone` | String | `Asia/Ho_Chi_Minh` | Target timezone (IANA timezone ID) |
| `output.format` | String | `STRING` | Output format: `TIMESTAMP`, `STRING`, `EPOCH_MILLIS` |
| `auto.detect` | Boolean | `true` | Auto-detect timestamp columns when `timestamp.fields` is empty |

### Output Formats

| Format | Output Type | Example | Use Case |
|--------|-------------|---------|----------|
| `TIMESTAMP` | `java.util.Date` | Date object with shifted epoch | JDBC Sink, databases |
| `STRING` | `String` | `"2024-01-15T15:30:00+07:00"` | Elasticsearch, readable logs |
| `EPOCH_MILLIS` | `Long` | `1705332600000` | Downstream processing |

## 📝 Usage Examples

### Basic Configuration

```properties
transforms=timezone
transforms.timezone.type=com.example.kafka.smt.TimestampTimezoneConverter$Value
transforms.timezone.target.timezone=Asia/Ho_Chi_Minh
```

### Convert Specific Fields

```properties
transforms=timezone
transforms.timezone.type=com.example.kafka.smt.TimestampTimezoneConverter$Value
transforms.timezone.target.timezone=Asia/Ho_Chi_Minh
transforms.timezone.timestamp.fields=created_at,updated_at,op_ts,current_ts
transforms.timezone.output.format=TIMESTAMP
```

### JSON Connector Configuration

```json
{
  "name": "my-sink-connector",
  "config": {
    "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
    "topics": "my-topic",
    
    "transforms": "timezone",
    "transforms.timezone.type": "com.example.kafka.smt.TimestampTimezoneConverter$Value",
    "transforms.timezone.target.timezone": "Asia/Ho_Chi_Minh",
    "transforms.timezone.timestamp.fields": "op_ts,current_ts",
    "transforms.timezone.output.format": "TIMESTAMP"
  }
}
```

### Chaining with InsertField SMT

```json
{
  "transforms": "insertTimestamp,timezone",
  
  "transforms.insertTimestamp.type": "org.apache.kafka.connect.transforms.InsertField$Value",
  "transforms.insertTimestamp.timestamp.field": "K_TIME",
  
  "transforms.timezone.type": "com.example.kafka.smt.TimestampTimezoneConverter$Value",
  "transforms.timezone.target.timezone": "Asia/Ho_Chi_Minh",
  "transforms.timezone.timestamp.fields": "K_TIME,op_ts,current_ts",
  "transforms.timezone.output.format": "TIMESTAMP"
}
```

## 🔄 Data Flow

```
INPUT RECORD
┌─────────────────────────────────────────────────────┐
│ Schema: current_ts = STRING                         │
│ Value:  current_ts = "1765870537000" (epoch string) │
└─────────────────────────────────────────────────────┘
                          │
                          ▼ SMT Transform
┌─────────────────────────────────────────────────────┐
│ 1. Parse: "1765870537000" → 1765870537000L          │
│ 2. Add offset: epoch + 25200000ms (UTC+7)           │
│ 3. Convert: new Date(shifted_epoch)                 │
│ 4. Update schema: STRING → TIMESTAMP                │
└─────────────────────────────────────────────────────┘
                          │
                          ▼
OUTPUT RECORD
┌─────────────────────────────────────────────────────┐
│ Schema: current_ts = TIMESTAMP ✅                   │
│ Value:  current_ts = Date(1765895737000) ✅         │
└─────────────────────────────────────────────────────┘
```

## 🏗️ Architecture

### Supported Input Types

| Input Type | Example | Handling |
|------------|---------|----------|
| `java.util.Date` | Kafka Timestamp logical type | Direct `getTime()` |
| `Long` | `1705307400000` | Treated as epoch milliseconds |
| `Integer` | `1705307400` | Treated as epoch seconds (×1000) |
| `String` (epoch) | `"1705307400000"` | Parsed with `Long.parseLong()` |
| `String` (ISO-8601) | `"2024-01-15T08:30:00Z"` | Parsed with `Instant.parse()` |

### Performance Optimizations

1. **Schema Caching** - `ConcurrentHashMap<Schema, Schema>` prevents schema rebuilding
2. **Field Detection Caching** - Timestamp fields detected once per unique schema
3. **Early Return** - Skip records with no timestamp fields to convert
4. **Primitive Comparisons** - Use `int` instead of `String` for format comparison
5. **String Parsing Optimization** - Check first char before attempting `Long.parseLong()`

### Class Diagram

```
TimestampTimezoneConverter<R> (abstract)
├── TimestampTimezoneConverter.Value<R>  // For record values
└── TimestampTimezoneConverter.Key<R>    // For record keys
```

## 🧪 Testing

```bash
# Run all tests
mvn test

# Run specific test
mvn test -Dtest=TimestampTimezoneConverterTest
```

## 📋 Requirements

- Java 11+
- Apache Kafka 3.x
- Kafka Connect Runtime

## 🐛 Troubleshooting

### Error: Invalid Java object for schema with type STRING

**Cause:** Input field has STRING schema but output format is TIMESTAMP.

**Solution:** Use version 1.1.0+ which automatically converts schema types.

### Timestamps showing wrong time

**Cause:** Downstream system timezone mismatch.

**Solution:** 
- For systems that can't set timezone (e.g., Dremio), use `output.format=TIMESTAMP` - the SMT shifts epoch so UTC display shows local time
- For systems with timezone support, use `output.format=STRING` for explicit timezone in output

## 📄 License

Apache License 2.0

## 🤝 Contributing

1. Fork the repository
2. Create your feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add some amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 📞 Contact

- GitHub: [@NhatDuy11](https://github.com/NhatDuy11)
- Repository: [KAFKA_TIMEZONE_SMT](https://github.com/NhatDuy11/KAFKA_TIMEZONE_SMT)
