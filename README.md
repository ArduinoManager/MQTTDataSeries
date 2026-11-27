# MQTTDataSeries

MQTTDataSeries is a Python-based application designed to collect, store, and manage time-series data received from an MQTT broker.

It subscribes to configurable MQTT topics, receives measurement data published by connected devices, and stores the collected information in a local SQLite database. Each data series can be configured independently, specifying the MQTT topics used to trigger data acquisition and those containing the measurements to be recorded.

MQTTDataSeries provides a lightweight and self-contained solution for monitoring and recording physical quantities from IoT devices. By storing data locally, it does not require an external database or cloud service, making it particularly suitable for home automation, electronics experiments, and IoT monitoring applications.

The application also supports remote configuration and management through MQTT commands, allowing users to create, list, modify, and delete data series without directly accessing the host running the application.

It can be used alongside MQTT Manager to build complete monitoring solutions, combining physical sensors, MQTT communication, local data logging, and graphical visualization.

```mermaid
flowchart TB
    subgraph Devices["IoT Devices"]
        D1["Sensor / Device 1"]
        D2["Sensor / Device 2"]
        DN["Other MQTT Devices"]
    end

    subgraph Broker["MQTT Broker"]
        MQTT["MQTT Communication"]
    end

    subgraph App["MQTTDataSeries"]
        MDS["Data Collection and Management"]
        DB[("SQLite Database")]
        MDS ---|"Stores and retrieves data"| DB
    end

    MANAGER["MQTT Manager /<br/>MQTT Client"]

    D1 -->|"Measurements"| MQTT
    D2 -->|"Measurements"| MQTT
    DN -->|"Measurements"| MQTT

    MQTT <-->|"MQTT messages"| MDS
    MANAGER <-->|"MQTT commands and data"| MQTT

    classDef device fill:#e1f0ff,stroke:#3679b9,color:#1a1a1a
    classDef application fill:#e5f4e5,stroke:#459b52,color:#1a1a1a
    classDef storage fill:#fff0d9,stroke:#c58b32,color:#1a1a1a
    classDef broker fill:#eee5fa,stroke:#8660b5,color:#1a1a1a

    class D1,D2,DN device
    class MDS application
    class DB storage
    class MQTT broker
```

![MQTTDataSeries Architecture](docs/architecture.svg)