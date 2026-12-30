CREATE DATABASE IF NOT EXISTS telemetry;
USE telemetry;

CREATE TABLE IF NOT EXISTS vehicle_events (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    vehicle_id VARCHAR(64) NOT NULL,
    event_timestamp VARCHAR(40) NOT NULL,
    speed_kph DECIMAL(7,2) NOT NULL,
    latitude DECIMAL(10,7) NOT NULL,
    longitude DECIMAL(10,7) NOT NULL,
    engine_temp_c DECIMAL(6,2) NOT NULL,
    received_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_vehicle_timestamp (vehicle_id, event_timestamp)
);
