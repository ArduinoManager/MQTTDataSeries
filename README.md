# MQTTDataSeries

MQTTDataSeries is a Python-based application designed to collect, store, and manage time-series data received from an MQTT broker.

It subscribes to configurable MQTT topics, receives measurement data published by connected devices, and stores the collected information in a local SQLite database. Each data series can be configured independently, specifying the MQTT topics used to trigger data acquisition and those containing the measurements to be recorded.

MQTTDataSeries provides a lightweight and self-contained solution for monitoring and recording physical quantities from IoT devices. By storing data locally, it does not require an external database or cloud service, making it particularly suitable for home automation, electronics experiments, and IoT monitoring applications.

The application also supports remote configuration and management through MQTT commands, allowing users to create, list, modify, and delete data series without directly accessing the host running the application.

It can be used alongside MQTT Manager to build complete monitoring solutions, combining physical sensors, MQTT communication, local data logging, and graphical visualization.


```mermaid
architecture
