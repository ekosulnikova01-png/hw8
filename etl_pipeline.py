#!/usr/bin/env python
"""Мини-ETL: генерация -> SQLAlchemy Core -> pandas -> CSV. ДЗ №8."""

from __future__ import annotations

import os
from pathlib import Path

import numpy as np
import pandas as pd
from sqlalchemy import Column, Integer, MetaData, String, Table, create_engine, text
from sqlalchemy.exc import OperationalError, SQLAlchemyError

DB_URL = os.getenv(
    "DATABASE_URL",
    "postgresql+psycopg://postgres:postgres@localhost:5432/postgres",
)
TABLE_NAME = "flights_synth"
N_ROWS = 10_000
RNG_SEED = 42
OUTPUT_DIR = Path(__file__).resolve().parent / "output"
OUTPUT_CSV = OUTPUT_DIR / "long_dme_flights.csv"
AIRPORTS = ["DME", "SVO", "LED"]


def generate_flights(n: int = N_ROWS, seed: int = RNG_SEED) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    return pd.DataFrame(
        {
            "flight_id": np.arange(1, n + 1, dtype=np.int64),
            "airport_code": rng.choice(AIRPORTS, size=n),
            "distance": rng.integers(100, 5001, size=n, dtype=np.int64),
        }
    )


def load_to_db(df: pd.DataFrame, engine) -> None:
    metadata = MetaData()
    flights_tbl = Table(
        TABLE_NAME, metadata,
        Column("flight_id", Integer, primary_key=True),
        Column("airport_code", String(3), nullable=False),
        Column("distance", Integer, nullable=False),
    )
    with engine.begin() as conn:
        flights_tbl.drop(conn, checkfirst=True)
        flights_tbl.create(conn)
        conn.execute(flights_tbl.insert(), df.to_dict(orient="records"))
    print(f"[load] inserted {len(df)} rows into {TABLE_NAME}")


def extract_and_map(engine) -> pd.DataFrame:
    with engine.connect() as conn:
        df = pd.read_sql(
            text(f"SELECT flight_id, airport_code, distance FROM {TABLE_NAME}"), conn
        )
    df["flight_type"] = np.select(
        [df["distance"] < 1000,
         (df["distance"] >= 1000) & (df["distance"] <= 3000),
         df["distance"] > 3000],
        ["short", "medium", "long"],
        default="unknown",
    )
    long_dme = df[(df["flight_type"] == "long") & (df["airport_code"] == "DME")].copy()
    print(f"[extract] total={len(df)}, long&DME={len(long_dme)}")
    return long_dme


def aggregate_and_save(df: pd.DataFrame, out_path: Path) -> pd.DataFrame:
    if df.empty:
        result = pd.DataFrame(columns=["airport_code", "avg_distance", "flight_count"])
    else:
        result = (
            df.groupby("airport_code", as_index=False)
            .agg(avg_distance=("distance", "mean"),
                 flight_count=("flight_id", "count"))
            .sort_values("airport_code").reset_index(drop=True)
        )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    result.to_csv(out_path, index=False)
    print(f"[save] wrote {len(result)} rows -> {out_path}")
    return result


def main() -> None:
    df_synth = generate_flights()
    print(f"[generate] {len(df_synth)} rows")
    engine = create_engine(DB_URL, future=True)
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        load_to_db(df_synth, engine)
        long_dme = extract_and_map(engine)
        aggregate_and_save(long_dme, OUTPUT_CSV)
    except OperationalError as exc:
        print(f"[ERROR] OperationalError: {exc}")
        print("Проверьте, что контейнер pg16_check запущен (seminar8_setup.sh).")
        raise SystemExit(1)
    except SQLAlchemyError as exc:
        print(f"[ERROR] SQLAlchemyError: {exc}")
        raise SystemExit(1)
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()