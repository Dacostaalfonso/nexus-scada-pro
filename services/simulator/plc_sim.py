import asyncio
import random
import logging
from pymodbus.server import ModbusTcpServer
from pymodbus.simulator import SimData, SimDevice, DataType

logging.basicConfig(level=logging.INFO, format="%(asctime)s [PLC-SIM] %(message)s")

async def update_sensors(server: ModbusTcpServer):
    """Simula el comportamiento físico de una línea de producción en tiempo real"""
    device_id = 1
    func_code = 3  # Holding Registers
    address = 0
    
    # Valores iniciales
    motor_temp = 45.0     # Registro 0: Temperatura (°C * 10 -> 450)
    pump_pressure = 3.2   # Registro 1: Presión en Bar (* 100 -> 320)
    motor_rpm = 1450      # Registro 2: Velocidad (RPM)
    system_status = 1     # Registro 3: 1 = Encendido, 0 = Apagado

    # Inicializar el estado en 1 (Encendido) en la memoria del PLC
    await server.async_setValues(device_id, func_code, 3, [1])

    while True:
        # Leer si algún operador cambió el estado del sistema (Registro 3) desde el SCADA
        current_values = await server.async_getValues(device_id, func_code, address, count=4)
        system_status = current_values[3]

        if system_status == 1:
            # Si el motor está encendido, fluctúan temperatura, presión y RPM
            motor_temp = round(min(95.0, max(40.0, motor_temp + random.uniform(-0.8, 1.1))), 1)
            pump_pressure = round(min(6.0, max(2.0, pump_pressure + random.uniform(-0.15, 0.15))), 2)
            motor_rpm = random.randint(1440, 1460)
        else:
            # Si el operador lo apagó desde el SCADA, el motor se enfría y cae a 0 RPM
            motor_temp = round(max(25.0, motor_temp - 0.5), 1)
            pump_pressure = 0.0
            motor_rpm = 0

        # Modbus maneja enteros de 16 bits, así que escalamos decimales (x10 y x100)
        registers = [
            int(motor_temp * 10),
            int(pump_pressure * 100),
            int(motor_rpm),
            int(system_status)
        ]

        # Escribir nuevos valores en la memoria del PLC simulado
        await server.async_setValues(device_id, func_code, address, registers)
        logging.info(f"Estado: {'ON' if system_status else 'OFF'} | Temp: {motor_temp}°C | Presión: {pump_pressure} Bar | RPM: {motor_rpm}")
        
        await asyncio.sleep(2)  # Actualiza cada 2 segundos

async def main():
    # Definimos 100 registros iniciales en 0 usando la API moderna SimData/SimDevice
    device = SimDevice(
        id=1,
        simdata=[SimData(0, datatype=DataType.REGISTERS, values=[0] * 100)]
    )
    server = ModbusTcpServer(context=device, address=("0.0.0.0", 5020))

    logging.info("Iniciando PLC Virtual Modbus TCP en el puerto 5020 (Device ID: 1)...")
    
    # Ejecutar simulación en segundo plano y arrancar el servidor
    task = asyncio.create_task(update_sensors(server))
    try:
        await server.serve_forever()
    finally:
        task.cancel()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("Simulador detenido manualmente.")
