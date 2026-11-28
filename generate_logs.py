import json
import os
import random
from datetime import datetime, timedelta

ENDPOINTS = ["/api/orders", "/api/checkout", "/api/products", "/api/profile"]


def create_sample_logs(file_path="data/raw_logs.json", num_rows=100000):
    os.makedirs(os.path.dirname(file_path), exist_ok=True)
    start_dt = datetime(2026, 11, 28, 0, 0, 0)

    with open(file_path, "w", encoding="utf-8") as f:
        for i in range(num_rows):
            is_payment = i % 4 == 0
            ts = (start_dt + timedelta(seconds=i % 86400)).strftime("%Y-%m-%d %H:%M:%S")

            row = {
                "event_id": f"evt_{1000 + i}",
                "type": "payment" if is_payment else "access",
                "timestamp": ts,
                "endpoint": random.choice(ENDPOINTS),
                "status_code": random.choice([200, 200, 201, 404, 500]),
                "amount": round(random.uniform(10.0, 250.0), 2) if is_payment else None,
            }

            # Add a small number of bad rows to test validation checks
            if i % 250 == 0:
                row["status_code"] = 999

            f.write(json.dumps(row) + "\n")

    print(f"Created {num_rows:,} log records in {file_path}")


if __name__ == "__main__":
    create_sample_logs()
