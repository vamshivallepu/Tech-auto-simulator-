import json
import socket
from datetime import datetime, timezone

event = {
    "vehicleId": "VH-001",
    "timestamp": datetime.now(timezone.utc).isoformat(),
    "speedKph": 62.5,
    "latitude": 53.4239,
    "longitude": -7.9407,
    "engineTempC": 89.2,
}

with socket.create_connection(("localhost", 9090), timeout=10) as sock:
    sock.sendall((json.dumps(event) + "\n").encode())
    response = sock.makefile("r", encoding="utf-8").readline().strip()
    print("Server response:", response)
