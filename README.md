# Nexus SCADA Pro (v1.0 MVP)

Prototipo funcional de sistema SCADA / IIoT desarrollado en Python utilizando arquitectura **Unified Namespace (UNS)** sobre MQTT.

## Arquitectura e Implementación
- **Simulador Industrial:** PLC virtual Modbus TCP (`pymodbus`) con dinámica física de temperatura, presión y RPM.
- **Adquisición de Datos:** Driver bidireccional Modbus TCP -> MQTT (`aiomqtt`) configurable por mapeo JSON.
- **Almacenamiento Histórico:** Servicio *Historian* conectado a **TimescaleDB** (Hypertables).
- **Backend & Tiempo Real:** API REST y puente WebSocket en **FastAPI**.
- **Interfaz HMI:** Panel oscuro en tiempo real con tendencias SVG, alarmas dinámicas y control remoto de arranque/parada.

> **Nota:** Este repositorio corresponde a la versión de prueba de concepto (`v1.0-mvp`). El desarrollo activo de la plataforma empresarial y comunitaria continúa en el repositorio principal **[scada-py](https://github.com)**.
