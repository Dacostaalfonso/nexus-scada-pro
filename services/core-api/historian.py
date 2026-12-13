import asyncio
import json
import logging
from datetime import datetime
import asyncpg
import aiomqtt

logging.basicConfig(level=logging.INFO, format="%(asctime)s [HISTORIAN] %(message)s")

DB_DSN = "postgresql://nexus_admin:nexus_secret_password@localhost:5432/nexus_telemetry"
MQTT_BROKER = "localhost"
MQTT_PORT = 1883

async def init_db(pool: asyncpg.Pool):
    """Crea la tabla de telemetría y la convierte en una Hypertable de TimescaleDB"""
    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS telemetry_history (
                time TIMESTAMPTZ NOT NULL,
                device_id TEXT NOT NULL,
                tag_name TEXT NOT NULL,
                value DOUBLE PRECISION NOT NULL,
                unit TEXT,
                quality TEXT
            );
        """)
        # Convertir en Hypertable (particionamiento automático por tiempo de nivel industrial)
        await conn.execute("""
            SELECT create_hypertable('telemetry_history', 'time', if_not_exists => TRUE);
        """)
        # Crear índice para consultas rápidas por dispositivo y tag
        await conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_device_tag_time 
            ON telemetry_history (device_id, tag_name, time DESC);
        """)
    logging.info("Base de datos TimescaleDB inicializada (Hypertable lista).")

async def consume_and_store(pool: asyncpg.Pool):
    """Escucha toda la telemetría del Unified Namespace y la guarda en TimescaleDB"""
    async with aiomqtt.Client(hostname=MQTT_BROKER, port=MQTT_PORT) as mqtt_client:
        topic_filter = "nexus/telemetry/#"
        await mqtt_client.subscribe(topic_filter)
        logging.info(f"Suscrito a {topic_filter} - Guardando historial en tiempo real...")

        async for message in mqtt_client.messages:
            try:
                # Topic formato: nexus/telemetry/{device_id}/{tag_name}
                parts = str(message.topic).split("/")
                if len(parts) < 4:
                    continue

                device_id = parts[2]
                tag_name = parts[3]

                data = json.loads(message.payload.decode())
                val = float(data["value"])
                unit = data.get("unit", "")
                quality = data.get("quality", "UNKNOWN")
                ts = datetime.fromisoformat(data["timestamp"])

                async with pool.acquire() as conn:
                    await conn.execute("""
                        INSERT INTO telemetry_history (time, device_id, tag_name, value, unit, quality)
                        VALUES ($1, $2, $3, $4, $5, $6)
                    """, ts, device_id, tag_name, val, unit, quality)

                logging.info(f"Guardado -> {device_id}.{tag_name} = {val} {unit}")

            except Exception as e:
                logging.error(f"Error guardando registro histórico: {e}")

async def main():
    logging.info("Conectando a TimescaleDB...")
    pool = await asyncpg.create_pool(dsn=DB_DSN, min_size=2, max_size=10)
    try:
        await init_db(pool)
        await consume_and_store(pool)
    finally:
        await pool.close()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("Servicio Historian detenido.")
