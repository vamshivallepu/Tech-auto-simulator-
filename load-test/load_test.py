import argparse
import json
import socket
import time
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

def send_events(client_id, count, host, port):
    sent, accepted, errors = 0, 0, 0
    try:
        with socket.create_connection((host, port), timeout=15) as sock:
            reader = sock.makefile("r", encoding="utf-8")
            for i in range(count):
                event = {
                    "vehicleId": f"VH-{client_id:04d}",
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "speedKph": round(20 + (i % 100) * 0.7, 2),
                    "latitude": 53.4239,
                    "longitude": -7.9407,
                    "engineTempC": 88.0 + (i % 10),
                }
                sock.sendall((json.dumps(event) + "\n").encode())
                sent += 1
                reply = reader.readline().strip()
                if reply == "ACCEPTED":
                    accepted += 1
                else:
                    errors += 1
    except Exception as exc:
        errors += max(1, count - sent)
        print(f"Client {client_id} error: {exc}")
    return sent, accepted, errors

def main():
    parser = argparse.ArgumentParser(description="Concurrent TCP telemetry load test")
    parser.add_argument("--clients", type=int, default=10)
    parser.add_argument("--events", type=int, default=100, help="Events per client")
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=9090)
    args = parser.parse_args()

    start = time.perf_counter()
    totals = [0, 0, 0]
    with ThreadPoolExecutor(max_workers=args.clients) as pool:
        futures = [pool.submit(send_events, i, args.events, args.host, args.port) for i in range(args.clients)]
        for future in as_completed(futures):
            result = future.result()
            totals = [a + b for a, b in zip(totals, result)]
    elapsed = time.perf_counter() - start
    print("\n--- Load Test Summary ---")
    print(f"Concurrent clients : {args.clients}")
    print(f"Events/client     : {args.events}")
    print(f"Sent              : {totals[0]}")
    print(f"Accepted          : {totals[1]}")
    print(f"Errors            : {totals[2]}")
    print(f"Duration          : {elapsed:.2f} seconds")
    print(f"Accepted rate     : {totals[1] / elapsed:.2f} events/sec")

if __name__ == "__main__":
    main()
