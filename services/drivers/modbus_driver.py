import asyncio
import json
import logging
from datetime import datetime, timezone
from pymodbus.client import AsyncModbusTcpClient
import aiomqtt

logging.basicConfig(level=logging.INFO, format="%(asctime)s [MODBUS-DRIVER] %(message)s")

import os
MQTT_BROKER = os.getenv("MQTT_BROKER", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", 1883))
MQTT_PORT = 1883

def load_config():
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        return json.load(f)

async def poll_plc(modbus_client: AsyncModbusTcpClient, mqtt_client: aiomqtt.Client, config: dict):
    """Lee los tags configurados del PLC y los publica en el Unified Namespace (MQTT)"""
    device_name = config["device_name"]
    device_id = config["device_id"]
    interval = config["poll_interval_sec"]
    tags = config["tags"]

    while True:
        try:
            if not modbus_client.connected:
                await modbus_client.connect()

            # Leemos desde la dirección 0 hasta la cantidad total de tags
            result = await modbus_client.read_holding_registers(address=0, count=len(tags), device_id=device_id)

            if result.isError():
                logging.error(f"Error leyendo registros Modbus: {result}")
            else:
                timestamp = datetime.now(timezone.utc).isoformat()
                for tag in tags:
                    raw_val = result.registers[tag["address"]]
                    scaled_val = round(raw_val * tag["scale"], 2) if tag["scale"] != 1.0 else raw_val

                    topic = f"nexus/telemetry/{device_name}/{tag['name']}"
                    payload = json.dumps({
                        "value": scaled_val,
                        "unit": tag["unit"],
                        "quality": "GOOD",
                        "timestamp": timestamp
                    })
                    await mqtt_client.publish(topic, payload)

                logging.info(f"Telemetría publicada para {device_name} ({len(tags)} tags)")

        except Exception as e:
            logging.error(f"Fallo en ciclo de lectura: {e}")

        await asyncio.sleep(interval)

async def listen_commands(modbus_client: AsyncModbusTcpClient, mqtt_client: aiomqtt.Client, config: dict):
    """Escucha órdenes de control desde MQTT y las escribe en el PLC"""
    device_name = config["device_name"]
    device_id = config["device_id"]
    tags_by_name = {t["name"]: t for t in config["tags"]}

    command_topic = f"nexus/command/{device_name}/#"
    await mqtt_client.subscribe(command_topic)
    logging.info(f"Escuchando comandos de control en: {command_topic}")

    async for message in mqtt_client.messages:
        try:
            topic_parts = str(message.topic).split("/")
            tag_name = topic_parts[-1]
            payload = json.loads(message.payload.decode())
            new_value = int(payload["value"])

            tag_cfg = tags_by_name.get(tag_name)
            if not tag_cfg:
                logging.warning(f"Comando ignorado: Tag desconocido '{tag_name}'")
                continue

            if not tag_cfg.get("writable", False):
                logging.warning(f"Seguridad: Intento de escritura bloqueado en tag de solo lectura '{tag_name}'")
                continue

            # Escribir el valor en el registro Modbus del PLC
            res = await modbus_client.write_register(address=tag_cfg["address"], value=new_value, device_id=device_id)
            if not res.isError():
                logging.info(f"COMANDO EJECUTADO -> {tag_name} = {new_value}")
            else:
                logging.error(f"Error escribiendo en PLC: {res}")

        except Exception as e:
            logging.error(f"Error procesando comando MQTT: {e}")

async def main():
    config = load_config()
    modbus_client = AsyncModbusTcpClient(host=config["host"], port=config["port"])
    await modbus_client.connect()
    logging.info(f"Conectado al PLC {config['host']}:{config['port']}")

    async with aiomqtt.Client(hostname=MQTT_BROKER, port=MQTT_PORT) as mqtt_client:
        logging.info(f"Conectado al Broker MQTT en {MQTT_BROKER}:{MQTT_PORT}")
        await asyncio.gather(
            poll_plc(modbus_client, mqtt_client, config),
            listen_commands(modbus_client, mqtt_client, config)
        )

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("Driver Modbus detenido.")
