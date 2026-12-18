-- =====================================================================
-- schema.sql
-- Dijalankan otomatis oleh container Postgres saat pertama kali dibuat
-- (lewat folder /docker-entrypoint-initdb.d).
--
-- 4 schema:
--   master    = data referensi (ruang & perangkat)            -> sumber DB
--   raw       = data APA ADANYA dari sumber (termasuk yang rusak)
--   processed = data bersih hasil validasi + agregasi
--   ops       = karantina, log run, log halaman, alert
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS master;
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS processed;
CREATE SCHEMA IF NOT EXISTS ops;

-- ---------------------------------------------------------------------
-- MASTER: data referensi (Sumber 3: database perangkat)
-- ---------------------------------------------------------------------
CREATE TABLE master.room (
  room_id   TEXT PRIMARY KEY,
  room_name TEXT NOT NULL
);

CREATE TABLE master.device (
  device_id    TEXT PRIMARY KEY,
  room_id      TEXT NOT NULL REFERENCES master.room(room_id),
  installed_at TIMESTAMPTZ DEFAULT now()
);

-- ---------------------------------------------------------------------
-- RAW: semua kolom TEXT/JSONB supaya data rusak tetap tersimpan
-- (bukti "sebelum diproses", bisa diproses ulang kapan saja)
-- ---------------------------------------------------------------------
-- Jalur batch: riwayat sensor dari Gateway API (berhalaman). Sensor sama dengan jalur stream
CREATE TABLE raw.api_reading (
  id              BIGSERIAL PRIMARY KEY,
  batch_id        TEXT NOT NULL,          -- penanda satu kali run, mis. RUN-20261212-0900
  page_no         INT  NOT NULL,
  row_no          INT  NOT NULL,          -- urutan baris di dalam halaman
  event_id        TEXT,
  device_id       TEXT,
  ts_raw          TEXT,
  temperature_raw TEXT,
  ingested_at     TIMESTAMPTZ DEFAULT now()
);

-- Jalur stream: sensor yang sama lewat MQTT (±2 detik)
CREATE TABLE raw.stream_reading (
  id          BIGSERIAL PRIMARY KEY,
  topic       TEXT  NOT NULL,             -- sensors/{room}/{device}/temperature
  payload     JSONB NOT NULL,
  received_at TIMESTAMPTZ DEFAULT now()
);

-- Sumber 4: Open-Meteo (data real suhu luar ruangan Kota Malang)
CREATE TABLE raw.outdoor_weather (
  id         BIGSERIAL PRIMARY KEY,
  payload    JSONB NOT NULL,
  fetched_at TIMESTAMPTZ DEFAULT now()
);

-- ---------------------------------------------------------------------
-- PROCESSED: hanya data yang lolos validasi V1-V6
-- Constraint (PK, FK, CHECK) = lapisan kualitas kedua di level DB
-- ---------------------------------------------------------------------
CREATE TABLE processed.reading (
  event_id    TEXT PRIMARY KEY,                                         -- unik (dedup)
  device_id   TEXT NOT NULL REFERENCES master.device(device_id),        -- perangkat terdaftar
  room_id     TEXT NOT NULL REFERENCES master.room(room_id),
  ts          TIMESTAMPTZ NOT NULL,
  temperature NUMERIC(5,2) NOT NULL CHECK (temperature BETWEEN -10 AND 60),
  source      TEXT NOT NULL CHECK (source IN ('api','stream')),
  ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),   -- untuk ukur latency
  CONSTRAINT event_id_format CHECK (event_id ~ '^E[0-9]+$')
);

CREATE TABLE processed.hourly_room_avg (
  room_id    TEXT REFERENCES master.room(room_id),
  hour_start TIMESTAMPTZ,
  n_readings INT NOT NULL,
  avg_temp   NUMERIC(5,2),
  PRIMARY KEY (room_id, hour_start)
);

-- hasil window 1 menit dari jalur stream (rata-rata per ruang per menit)
CREATE TABLE processed.stream_window (
  room_id      TEXT REFERENCES master.room(room_id),
  window_start TIMESTAMPTZ,
  n_readings   INT NOT NULL,
  avg_temp     NUMERIC(5,2),
  max_temp     NUMERIC(5,2),
  PRIMARY KEY (room_id, window_start)
);

CREATE TABLE processed.outdoor_temp (
  ts          TIMESTAMPTZ PRIMARY KEY,
  temperature NUMERIC(5,2)
);

-- ---------------------------------------------------------------------
-- OPS: karantina, log run, log per halaman, alert
-- ---------------------------------------------------------------------
CREATE TABLE ops.quarantine (
  id         BIGSERIAL PRIMARY KEY,
  source     TEXT,              -- 'api' / 'stream'
  batch_id   TEXT,
  event_id   TEXT,
  rule       TEXT,              -- V1..V6
  reason     TEXT,              -- mis. 'perangkat belum terdaftar'
  payload    JSONB,
  created_at TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE ops.pipeline_run (
  run_id           TEXT PRIMARY KEY,
  dag_id           TEXT,
  status           TEXT,        -- SUCCESS / SUCCESS_NO_DATA / FAILED
  rows_in          INT,
  rows_out         INT,
  rows_quarantined INT,
  started_at       TIMESTAMPTZ,
  finished_at      TIMESTAMPTZ,
  error            TEXT
);

-- Log per halaman, sesuai Tabel 5.4 laporan tahap 1
-- (waktu, run_id, halaman, kejadian, percobaan, status). Token TIDAK dicatat.
CREATE TABLE ops.ingestion_log (
  id         BIGSERIAL PRIMARY KEY,
  logged_at  TIMESTAMPTZ DEFAULT now(),
  run_id     TEXT,
  page_no    INT,
  event      TEXT,              -- OK / TIMEOUT / HTTP_500 / AUTH_401 / EMPTY_PAGE
  attempt    INT,               -- 0 = permintaan awal
  status     TEXT               -- RETRY / SUCCESS / FAILED
);

CREATE TABLE ops.alert (
  id           BIGSERIAL PRIMARY KEY,
  room_id      TEXT,
  window_start TIMESTAMPTZ,
  avg_temp     NUMERIC(5,2),
  threshold    NUMERIC(5,2) DEFAULT 35,
  created_at   TIMESTAMPTZ DEFAULT now()
);

CREATE INDEX ON processed.reading (room_id, ts);
CREATE INDEX ON raw.stream_reading (received_at);
CREATE INDEX ON raw.api_reading (batch_id);
CREATE INDEX ON ops.quarantine (created_at);
CREATE INDEX ON ops.alert (created_at);

-- ---------------------------------------------------------------------
-- SEED: sama dengan tahap 1. D099 SENGAJA tidak didaftarkan
-- supaya aturan "perangkat belum terdaftar" bisa didemokan.
-- ---------------------------------------------------------------------
INSERT INTO master.room (room_id, room_name) VALUES
  ('R101', 'Lab Komputer'),
  ('R102', 'Ruang Kelas'),
  ('R103', 'Server Room');

INSERT INTO master.device (device_id, room_id) VALUES
  ('D001', 'R101'),
  ('D002', 'R101'),
  ('D003', 'R102'),
  ('D004', 'R103');
