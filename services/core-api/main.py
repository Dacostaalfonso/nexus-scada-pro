import asyncio
import json
import logging
from contextlib import asynccontextmanager
from typing import List
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import asyncpg
import aiomqtt

logging.basicConfig(level=logging.INFO, format="%(asctime)s [CORE-API] %(message)s")

DB_DSN = "postgresql://nexus_admin:nexus_secret_password@localhost:5432/nexus_telemetry"
MQTT_BROKER = "localhost"
MQTT_PORT = 1883

# Gestor de conexiones WebSocket activas (pantallas HMI conectadas)
class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)
        logging.info(f"Nueva pantalla HMI conectada. Total: {len(self.active_connections)}")

    def disconnect(self, websocket: WebSocket):
        self.active_connections.remove(websocket)
        logging.info(f"Pantalla HMI desconectada. Total: {len(self.active_connections)}")

    async def broadcast(self, message: str):
        for connection in list(self.active_connections):
            try:
                await connection.send_text(message)
            except Exception:
                self.disconnect(connection)

manager = ConnectionManager()
db_pool: asyncpg.Pool = None

async def mqtt_to_websocket_bridge():
    """Escucha MQTT en tiempo real y retransmite cada dato a todas las pantallas HMI conectadas"""
    while True:
        try:
            async with aiomqtt.Client(hostname=MQTT_BROKER, port=MQTT_PORT) as client:
                await client.subscribe("nexus/telemetry/#")
                logging.info("Puente MQTT -> WebSocket activo.")
                async for message in client.messages:
                    parts = str(message.topic).split("/")
                    if len(parts) >= 4:
                        payload = json.loads(message.payload.decode())
                        ws_event = json.dumps({
                            "device_id": parts[2],
                            "tag": parts[3],
                            **payload
                        })
                        await manager.broadcast(ws_event)
        except Exception as e:
            logging.error(f"Error en puente MQTT->WS, reintentando en 3s: {e}")
            await asyncio.sleep(3)

@asynccontextmanager
async def lifespan(app: FastAPI):
    global db_pool
    db_pool = await asyncpg.create_pool(dsn=DB_DSN, min_size=2, max_size=10)
    bridge_task = asyncio.create_task(mqtt_to_websocket_bridge())
    yield
    bridge_task.cancel()
    await db_pool.close()

app = FastAPI(title="Nexus SCADA Core API", version="1.0.0", lifespan=lifespan)

# Permitir que nuestro futuro Frontend (React/Next.js) se conecte sin bloqueos CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

class CommandRequest(BaseModel):
    device_id: str
    tag: str
    value: float | int

@app.get("/api/health")
async def health_check():
    return {"status": "online", "service": "Nexus SCADA Core API"}

@app.get("/api/history/{device_id}/{tag_name}")
async def get_tag_history(device_id: str, tag_name: str, limit: int = 50):
    """Devuelve los últimos N registros históricos desde TimescaleDB"""
    async with db_pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT time, value, unit, quality
            FROM telemetry_history
            WHERE device_id = $1 AND tag_name = $2
            ORDER BY time DESC
            LIMIT $3
        """, device_id, tag_name, limit)
    
    # Devolver ordenados cronológicamente (más antiguo -> más reciente) para graficar
    return [
        {
            "time": r["time"].isoformat(),
            "value": r["value"],
            "unit": r["unit"],
            "quality": r["quality"]
        }
        for r in reversed(rows)
    ]

@app.post("/api/command")
async def send_command(cmd: CommandRequest):
    """Envía una orden de control hacia el PLC a través del Broker MQTT"""
    topic = f"nexus/command/{cmd.device_id}/{cmd.tag}"
    payload = json.dumps({"value": cmd.value})
    try:
        async with aiomqtt.Client(hostname=MQTT_BROKER, port=MQTT_PORT) as client:
            await client.publish(topic, payload)
        logging.info(f"Orden API enviada -> {topic}: {payload}")
        return {"status": "sent", "topic": topic, "value": cmd.value}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error enviando comando MQTT: {e}")

@app.websocket("/ws/live")
async def websocket_endpoint(websocket: WebSocket):
    """Canal en tiempo real para el HMI"""
    await manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)
