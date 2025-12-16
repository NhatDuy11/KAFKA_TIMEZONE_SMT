# Kafka SMT Timezone Converter

Kafka Connect SMT (Single Message Transform) để chuyển đổi các cột timestamp từ **UTC sang UTC+7 (Asia/Ho_Chi_Minh)**.

## Tính năng

- ✅ Chuyển đổi timestamp từ UTC sang bất kỳ timezone nào (mặc định: Asia/Ho_Chi_Minh - UTC+7)
- ✅ Hỗ trợ nhiều kiểu dữ liệu timestamp:
  - `java.util.Date`
  - `Long` (epoch milliseconds)
  - `Integer` (epoch seconds)
  - `String` (ISO-8601 format)
- ✅ Hỗ trợ cả schema-based (Avro, JSON Schema) và schemaless data
- ✅ Cấu hình danh sách các cột cần chuyển đổi
- ✅ Hỗ trợ nhiều định dạng output: TIMESTAMP, STRING, EPOCH_MILLIS

## Cài đặt

### Build JAR

```bash
mvn clean package
```

### Deploy

Copy file JAR từ `target/kafka-smt-timezone-converter-1.0.0.jar` vào thư mục plugins của Kafka Connect:

```bash
cp target/kafka-smt-timezone-converter-1.0.0.jar /path/to/kafka-connect/plugins/
```

## Cấu hình

### Các tham số

| Tham số | Mô tả | Bắt buộc | Mặc định |
|---------|-------|----------|----------|
| `timestamp.fields` | Danh sách các cột timestamp, phân cách bởi dấu phẩy | Có | - |
| `target.timezone` | Timezone đích | Không | `Asia/Ho_Chi_Minh` |
| `output.format` | Định dạng output: `TIMESTAMP`, `STRING`, `EPOCH_MILLIS` | Không | `TIMESTAMP` |

### Ví dụ cấu hình Connector

#### Source Connector với Debezium

```json
{
  "name": "mysql-source-connector",
  "config": {
    "connector.class": "io.debezium.connector.mysql.MySqlConnector",
    "database.hostname": "localhost",
    "database.port": "3306",
    "database.user": "debezium",
    "database.password": "dbz",
    "database.server.id": "184054",
    "database.server.name": "dbserver1",
    "database.include.list": "inventory",
    "database.history.kafka.bootstrap.servers": "kafka:9092",
    "database.history.kafka.topic": "schema-changes.inventory",
    
    "transforms": "convertTimezone",
    "transforms.convertTimezone.type": "com.example.kafka.smt.TimestampTimezoneConverter$Value",
    "transforms.convertTimezone.timestamp.fields": "created_at,updated_at,event_time",
    "transforms.convertTimezone.target.timezone": "Asia/Ho_Chi_Minh",
    "transforms.convertTimezone.output.format": "TIMESTAMP"
  }
}
```

#### Sink Connector (JDBC Sink)

```json
{
  "name": "jdbc-sink-connector",
  "config": {
    "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
    "connection.url": "jdbc:postgresql://localhost:5432/mydb",
    "connection.user": "postgres",
    "connection.password": "postgres",
    "topics": "my-topic",
    "auto.create": "true",
    
    "transforms": "convertTimezone",
    "transforms.convertTimezone.type": "com.example.kafka.smt.TimestampTimezoneConverter$Value",
    "transforms.convertTimezone.timestamp.fields": "created_at,updated_at,modified_time",
    "transforms.convertTimezone.target.timezone": "Asia/Ho_Chi_Minh"
  }
}
```

#### Với output dạng String (ISO-8601)

```json
{
  "transforms": "convertTimezone",
  "transforms.convertTimezone.type": "com.example.kafka.smt.TimestampTimezoneConverter$Value",
  "transforms.convertTimezone.timestamp.fields": "created_at,updated_at",
  "transforms.convertTimezone.target.timezone": "Asia/Ho_Chi_Minh",
  "transforms.convertTimezone.output.format": "STRING"
}
```

Output sẽ có dạng: `2024-01-15T15:30:45+07:00`

## Ví dụ hoạt động

### Input (UTC)

```json
{
  "id": 1,
  "name": "John Doe",
  "created_at": "2024-01-15T08:30:45Z",
  "updated_at": 1705308645000
}
```

### Output (UTC+7 Asia/Ho_Chi_Minh)

```json
{
  "id": 1,
  "name": "John Doe",
  "created_at": "2024-01-15T15:30:45+07:00",
  "updated_at": "2024-01-15T15:30:45+07:00"
}
```

## Transform cho Key

Nếu muốn transform timestamp trong record key thay vì value, sử dụng class `Key`:

```json
{
  "transforms.convertTimezone.type": "com.example.kafka.smt.TimestampTimezoneConverter$Key"
}
```

## Logging

SMT sử dụng SLF4J để logging. Các log levels:
- `DEBUG`: Chi tiết từng field được chuyển đổi
- `INFO`: Thông tin cấu hình
- `WARN`: Các giá trị không thể parse
- `ERROR`: Lỗi trong quá trình chuyển đổi

## License

MIT License
