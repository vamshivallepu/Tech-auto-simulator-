package ie.techauto.acceptance;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class TcpAcceptanceServer {
    private static final int PORT = Integer.parseInt(System.getenv().getOrDefault("SERVER_PORT", "9090"));
    private static final String TOPIC = "vehicle-telemetry";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "localhost:29092"));
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("acks", "all");
        props.put("retries", 3);
        KafkaProducer<String, String> producer = new KafkaProducer<>(props);
        ExecutorService pool = Executors.newFixedThreadPool(32);

        try (ServerSocket server = new ServerSocket(PORT)) {
            System.out.println("TCP Acceptance Server listening on port " + PORT);
            while (true) {
                Socket client = server.accept();
                pool.submit(() -> handle(client, producer));
            }
        } finally {
            pool.shutdown();
            producer.close();
        }
    }

    private static void handle(Socket socket, KafkaProducer<String, String> producer) {
        try (socket;
             BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
             var writer = new java.io.PrintWriter(socket.getOutputStream(), true, StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                try {
                    JsonNode event = MAPPER.readTree(line);
                    if (!event.hasNonNull("vehicleId") || !event.hasNonNull("timestamp")
                            || !event.hasNonNull("speedKph") || !event.hasNonNull("latitude")
                            || !event.hasNonNull("longitude") || !event.hasNonNull("engineTempC")) {
                        writer.println("ERROR: missing required field");
                        continue;
                    }
                    String key = event.get("vehicleId").asText();
                    producer.send(new ProducerRecord<>(TOPIC, key, line)).get();
                    writer.println("ACCEPTED");
                } catch (Exception ex) {
                    writer.println("ERROR: invalid JSON or Kafka publish failed");
                }
            }
        } catch (Exception ex) {
            System.err.println("Client connection error: " + ex.getMessage());
        }
    }
}
