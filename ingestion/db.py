"""Koneksi PostgreSQL dari environment variable (.env)."""
import os

import psycopg2


def get_conn():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "sensordb"),
        user=os.getenv("POSTGRES_USER", "pid"),
        password=os.getenv("POSTGRES_PASSWORD", "pidpass"),
    )
