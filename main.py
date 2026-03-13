from fastapi import FastAPI
from pydantic import BaseModel
import psycopg2
from psycopg2 import OperationalError
from datetime import datetime
import os
from dotenv import load_dotenv

load_dotenv()  # Load từ file .env nếu có

app = FastAPI()

# Tham số kết nối rõ ràng (tách host/port để tránh lỗi socket)
DB_HOST = "aws-1-ap-northeast-1.pooler.supabase.com"  # Pooler hostname từ dashboard
DB_PORT = "5432"  # Session mode (5432) - hỗ trợ IPv4 tốt hơn
DB_NAME = "postgres"
DB_USER = "postgres.jiryiehzeonkqnbckpnz"  # Từ project của bạn
DB_PASSWORD = "Nguyenduy15023"  # Thay bằng password thật nếu khác (reset nếu quên)
DB_SSLMODE = "require"

class SensorData(BaseModel):
    device_code: str
    seq: int
    heart_rate: float | None = None
    spo2: float | None = None
    temperature: float | None = None
    humidity: float | None = None
    gas_level: float
    blood_pressure: None = None
    sent_at: str | None = None
    measured_at: str | None = None
    is_offline: bool = False

@app.post("/iot/push")
async def push_iot_data(data: SensorData):
    conn = None
    cur = None
    try:
        # Kết nối psycopg2 với tham số rõ ràng
        conn = psycopg2.connect(
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD,
            host=DB_HOST,
            port=DB_PORT,
            sslmode=DB_SSLMODE
        )
        cur = conn.cursor()

        # Tạo table nếu chưa có
        cur.execute("""
            CREATE TABLE IF NOT EXISTS measurements (
                id SERIAL PRIMARY KEY,
                device_code TEXT NOT NULL,
                seq INTEGER UNIQUE NOT NULL,
                heart_rate FLOAT,
                spo2 FLOAT,
                temperature FLOAT,
                humidity FLOAT,
                gas_level FLOAT,
                measured_at TIMESTAMP,
                received_at TIMESTAMP DEFAULT NOW(),
                is_offline BOOLEAN DEFAULT FALSE
            )
        """)
        conn.commit()

        # Insert dữ liệu, tránh trùng seq
        cur.execute("""
            INSERT INTO measurements (device_code, seq, heart_rate, spo2, temperature, humidity, gas_level, measured_at, is_offline)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (seq) DO NOTHING
        """, (
            data.device_code,
            data.seq,
            data.heart_rate,
            data.spo2,
            data.temperature,
            data.humidity,
            data.gas_level,
            data.measured_at or datetime.now().isoformat(),
            data.is_offline
        ))
        conn.commit()

        cur.close()
    except OperationalError as e:
        return {"status": "error", "message": f"Kết nối DB lỗi: {str(e)}"}
    except Exception as e:
        if conn:
            conn.rollback()
        return {"status": "error", "message": str(e)}
    finally:
        if cur:
            cur.close()
        if conn:
            conn.close()

    return {"status": "success", "seq": data.seq}

@app.get("/")
def read_root():
    return {"message": "Hello from FastAPI backend!"}