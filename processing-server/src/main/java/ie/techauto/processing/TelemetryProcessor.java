package ie.techauto.processing;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class TelemetryProcessor {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "localhost:29092"));
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "tech-auto-processor");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");

        String url = System.getenv().getOrDefault("MYSQL_URL", "jdbc:mysql://localhost:3306/telemetry");
        String user = System.getenv().getOrDefault("MYSQL_USER", "telemetry_user");
        String pass = System.getenv().getOrDefault("MYSQL_PASSWORD", "telemetry_pass");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
             Connection db = DriverManager.getConnection(url, user, pass)) {
            consumer.subscribe(List.of("vehicle-telemetry"));
            String sql = "INSERT INTO vehicle_events(vehicle_id,event_timestamp,speed_kph,latitude,longitude,engine_temp_c) VALUES(?,?,?,?,?,?)";
            try (PreparedStatement stmt = db.prepareStatement(sql)) {
                System.out.println("Telemetry processor subscribed to vehicle-telemetry");
                while (true) {
                    var records = consumer.poll(Duration.ofMillis(1000));
                    for (var record : records) {
                        try {
                            JsonNode e = MAPPER.readTree(record.value());
                            stmt.setString(1, e.get("vehicleId").asText());
                            stmt.setString(2, e.get("timestamp").asText());
                            stmt.setBigDecimal(3, e.get("speedKph").decimalValue());
                            stmt.setBigDecimal(4, e.get("latitude").decimalValue());
                            stmt.setBigDecimal(5, e.get("longitude").decimalValue());
                            stmt.setBigDecimal(6, e.get("engineTempC").decimalValue());
                            stmt.executeUpdate();
                        } catch (Exception badEvent) {
                            System.err.println("Skipping malformed event: " + badEvent.getMessage());
                        }
                    }
                }
            }
        }
    }
}
