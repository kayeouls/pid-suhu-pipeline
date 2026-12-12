"""Helper bersama untuk test integrasi (butuh docker compose jalan)."""
import os

import psycopg2
import pytest
import requests

GATEWAY = os.getenv("GATEWAY_URL", "http://localhost:8000")
REPORT = os.getenv("REPORT_URL", "http://localhost:8001")


def up(url: str) -> bool:
    try:
        return requests.get(f"{url}/health", timeout=2).ok
    except requests.RequestException:
        return False


def needs(*urls):
    return pytest.mark.skipif(not all(up(u) for u in urls), reason="stack belum jalan (docker compose up -d --build)")


def db(user=None, password=None):
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "sensordb"),
        user=user or os.getenv("POSTGRES_USER", "pid"),
        password=password or os.getenv("POSTGRES_PASSWORD", "pidpass"),
    )


def scalar(sql, params=()):
    with db() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchone()[0]
