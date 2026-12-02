# MQTTDataSeries

MQTTDataSeries is a Python-based application designed to collect, store, and manage time-series data received from an MQTT broker. It records measurements in a local SQLite database and allows collected data to be published as JSON documents through MQTT, making them available to other applications and devices for further processing and visualization.

The application subscribes to configurable MQTT topics and receives measurement data published by connected devices. Each data series can be configured independently, specifying the MQTT topic used to trigger data acquisition and two groups of topics containing the measurements to be recorded. These groups allow applications such as MQTT Manager to display measurements on two independent vertical axes when their units or magnitudes differ.

Collected data can be published to configurable MQTT topics as JSON documents upon receiving a publishing command. This allows other MQTT clients and applications to retrieve and process the recorded time-series data.

MQTTDataSeries provides a **lightweight and self-contained solution** for monitoring and recording physical quantities from IoT devices. Since all measurements are stored locally, it **does not require an external database or cloud service**, making it particularly suitable for home automation, experiments, and IoT monitoring applications.

The application also supports remote configuration and management through MQTT commands, allowing users to create, list, modify, and delete data series without directly accessing the host running the application.

MQTTDataSeries can be used alongside MQTT Manager to build complete monitoring solutions, combining physical sensors, MQTT communication, local data logging, and graphical visualization.

## Architecture

<p align="center">
  <img src="docs/architecture.svg" width="70%" alt="MQTTDataSeries Architecture">
</p>


## How It Works

Consider an environmental monitoring device equipped with a temperature and humidity sensor.

### 1. MQTT Data Sources

The device periodically publishes measurements to an MQTT broker:

| MQTT Topic | Description | Example Payload |
|---|---|---|
| `Environment/temperature` | Temperature (°C) | `23.5` |
| `Environment/humidity` | Relative humidity (%) | `56.2` |

### 2. Data Collection

#### Data Topics Left and Data Topics Right

MQTTDataSeries allows the measurements belonging to a data series to be organised into two groups:

- **Data Topics Left (`data_topics_left`):** Additional measurements associated with the left Y-axis. The trigger topic is automatically included as the first measurement in this group.
- **Data Topics Right (`data_topics_right`):** Measurements associated with the right Y-axis. This group is optional and can be left empty.

The two groups are particularly useful when measurements have different units or significantly different numerical ranges. When such measurements are displayed on a single Y-axis, smaller values may be compressed near the X-axis, making their variations difficult to observe. Using two independent Y-axis scales allows both groups to remain readable while sharing the same time axis.

For example, temperature (°C) and relative humidity (%) can be assigned to the left and right axes, respectively. Similarly, voltage (V) and current (A) can be assigned to different axes when monitoring an electrical system.

Measurements with comparable units and numerical ranges can be assigned to the same group. If a single Y-axis is sufficient, all additional measurement topics can be assigned to `data_topics_left` and `data_topics_right` can be set to `[]` or omitted from the configuration.

The grouping affects the organisation of the published data and its graphical representation, not the data collection process. MQTTDataSeries stores the original values without scaling or normalising them. Both groups are collected as part of the same acquisition cycle, and the receiving application determines the scale of each Y-axis.

#### Measurement acquisition

MQTTDataSeries continuously monitors the configured MQTT topics and collects the values required to build data records.

The `trigger_topic` determines when a new data collection cycle starts. Whenever a message is received on this topic, MQTTDataSeries:

1. Starts a new collection cycle and reads the value received on the trigger topic.
2. Clears any values collected during the previous cycle.
3. Waits for messages on all configured topics in `data_topics_left` and `data_topics_right`.
4. Once a value has been received from every configured data topic in both groups, combines the trigger value and the collected values into a new data record.
5. Associates the record with a timestamp and stores it in the local database.

Messages received on either group of data topics before a trigger message are ignored. Messages received after the trigger update the corresponding values while a collection cycle is pending, but do not independently trigger the acquisition of a new record.

For example, a message on `Environment/temperature` starts a new collection cycle. Temperature belongs to the left group because it is the trigger measurement. MQTTDataSeries then waits for a message on `Environment/humidity`, which is assigned to the right group. Once both values are available, it stores a new record containing the temperature and humidity values.

A new trigger message starts a new cycle, discarding any incomplete data from the previous cycle. If both additional data topic groups are empty, each trigger message is stored immediately as a record containing only the trigger value.

### 3. Storage

Once a new data record has been acquired, it is immediately stored in the local SQLite database as a time-series record.

Each record contains:
- **Timestamp:** Date and time when the record was acquired.
- **Trigger value:** Value received on the trigger topic.
- **Data values:** Values received on the configured data topics in both groups during the same acquisition cycle, stored by topic. The values are arranged into an ordered array when published.

The following table illustrates an example of the stored records:

| Timestamp | Temperature (°C) | Humidity (%) |
|---|---:|---:|
| 10:00:00 | 23.5 | 56.2 |
| 10:01:00 | 23.7 | 56.5 |
| 10:02:00 | 23.8 | 56.8 |

In this example, each temperature message starts a collection cycle. The record is stored once the humidity measurement for that cycle has been received.

### 4. Publishing

MQTTDataSeries listens for publishing commands on a dedicated MQTT topic.

Whenever it receives a publishing command, it retrieves the collected records and publishes them to a configured MQTT topic as a JSON document.

```json
{
    "topic_group_left": [
        "temperature"
    ],
    "topic_group_right": [
        "humidity"
    ],
    "data": [
        {
            "timestamp": "2026-11-27T10:00:00.000+00:00",
            "values": [23.5, 56.2]
        },
        {
            "timestamp": "2026-11-27T10:01:00.000+00:00",
            "values": [23.7, 56.5]
        },
        {
            "timestamp": "2026-11-27T10:02:00.000+00:00",
            "values": [23.8, 56.8]
        }
    ]
}
```

The published JSON document contains three elements:

| Element | Description |
|---|---|
| `topic_group_left` | Ordered array of measurement labels associated with the left Y-axis. The trigger measurement is always the first element. |
| `topic_group_right` | Ordered array of measurement labels associated with the right Y-axis. This array is empty when a secondary axis is not required. |
| `data` | Array of recorded measurements, each containing a timestamp and an ordered array of values. |

MQTTDataSeries generates short labels from the configured topics, using additional topic components when necessary to make the labels unique across both groups.

For each record, the `values` array follows the order of `topic_group_left` followed by `topic_group_right`: the trigger value first, then the remaining left-group values, and finally the right-group values. This order is independent of the order in which the MQTT messages were received.

In the example above, `values[0]` corresponds to `temperature` (left axis) and `values[1]` corresponds to `humidity` (right axis). MQTT Manager can display temperature and humidity on two independent Y-axis scales, using the same timestamps on the X-axis.

**Single-axis configuration**

If no secondary axis is required, the published JSON retains the same structure, but `topic_group_right` is an empty array:

```json
{
    "topic_group_left": ["temperature", "humidity"],
    "topic_group_right": [],
    "data": [
        {
            "timestamp": "2026-11-27T10:00:00.000+00:00",
            "values": [23.5, 56.2]
        }
    ]
}
```

In this case, both measurements are associated with the left Y-axis and MQTT Manager does not display a right Y-axis. The published data always contains both group keys, even when `topic_group_right` is empty.

## MQTTDataSeries Commands

MQTTDataSeries can be remotely controlled by publishing JSON commands to the following MQTT topic:

```text
MQTTDataSeries/command 
```

The following commands are supported:

| Command | Description |
|---|---|
| `configure` | Creates or updates a configuration |
| `list` | Lists configured data series |
| `delete` | Deletes a configuration and its data |
| `publish` | Publishes collected measurements |
| `purge` | Deletes collected measurements |

### 1. Configure

Creates a new data series or updates an existing configuration.

**Payload:**

```json
{
    "command": "configure",
    "name": "Environment Monitoring",
    "topicsBase": "Environment",
    "trigger_topic": "temperature",
    "data_topics_left": [],
    "data_topics_right": [
        "humidity"
    ],
    "output_topic": "data"
}
```

**Parameters:**

**name:** Unique name identifying the data series.<br>
**topicsBase:** Base MQTT topic used as a common prefix for the other topic parameters. The `trigger_topic`, `data_topics_left`, `data_topics_right`, and `output_topic` values are specified relative to this base topic. An empty base leaves the topics unchanged.<br>
**trigger_topic:** MQTT topic whose received message starts a new acquisition cycle. Its value is automatically included as the first measurement in the left group.<br>
**data_topics_left:** Array of MQTT topics containing additional measurements associated with the left Y-axis. This parameter is required, but the array can be empty because the trigger measurement is already included.<br>
**data_topics_right:** Array of MQTT topics containing measurements associated with the right Y-axis. This parameter is optional and can be omitted or set to `[]` when a single Y-axis is sufficient.<br>
**output_topic:** MQTT topic where collected data will be published.<br>

The trigger topic must not be repeated in either group, and each data topic must be unique across both groups.

In this example, `temperature` is automatically assigned to the left Y-axis and `humidity` is assigned to the right Y-axis. The resulting published JSON contains `topic_group_left: ["temperature"]` and `topic_group_right: ["humidity"]`.

**Single-axis configuration:**

To assign both measurements to the left Y-axis instead, use the following configuration:

```json
{
    "command": "configure",
    "name": "Environment Monitoring",
    "topicsBase": "Environment",
    "trigger_topic": "temperature",
    "data_topics_left": ["humidity"],
    "data_topics_right": [],
    "output_topic": "data"
}
```

Changing the group assignment or order of existing topics does not require deleting the collected measurements, provided the trigger topic, base topic and set of measured topics remain unchanged. Changing any of these requires purging existing measurements first.

### 2. List

Displays the list of configured data series in the application console, including the trigger topic and the two data topic groups.

**Payload:**

```json
{
    "command": "list"
}
```

### 3. Delete

Deletes a data series configuration and its associated measurements.

**Payload:**

```json
{
    "command": "delete",
    "name": "Environment Monitoring"
}
```

The configuration and its associated data are permanently removed.

### 4. Publish

Publishes the collected records of a specified data series to its configured output topic.

**Payload:**

```json
{
    "command": "publish",
    "name": "Environment Monitoring"
}
```

The published JSON document contains `topic_group_left`, `topic_group_right`, and the collected records, including their timestamps and values. The `values` array in each record follows the order of the left group followed by the right group. If the right group is not configured, `topic_group_right` is published as an empty array.

### 5. Purge

Deletes the collected measurements associated with a data series, while retaining its configuration.

**Payload:**
```json
{
    "command": "purge",
    "name": "Environment Monitoring"
}
```

The name parameter is optional. If omitted, the measurements of all configured data series are deleted.

## Installation and Configuration

MQTTDataSeries is a Python application that requires Python 3 and the Paho MQTT client library.

### 1. Requirements

Make sure Python 3 and pip are installed.

It is recommended to use a Python virtual environment to keep the application's dependencies isolated.

### 2. Installation

Install the application under `/opt/mqtt_data_series`.

Create the application directory:

```bash
sudo mkdir -p /opt/mqtt_data_series
```

Copy the application files into this directory. The installation directory should contain at least:

- `mqtt_data_series.py` — main application program
- `requirements.txt` — Python dependencies

Create a Python virtual environment:

```bash
sudo python3 -m venv /opt/mqtt_data_series/venv
```

Install the dependencies:

```bash
sudo /opt/mqtt_data_series/venv/bin/pip install -r /opt/mqtt_data_series/requirements.txt
```

### 3. Configuration

Before running MQTTDataSeries, open `/opt/mqtt_data_series/mqtt_data_series.py` and configure the application settings according to your environment.

**MQTT broker connection**

Configure the MQTT broker connection parameters as follows:

- **MQTT_BROKER**: The IP address to which MQTTDataSeries will connect. 
- **MQTT_PORT**: The MQTT broker listening port. Use `1883` for an unencrypted MQTT connection or `8883` for an MQTT connection secured with TLS.
- **MQTT_USERNAME**: The username required to authenticate with the MQTT broker. Replace `<user>` with the username configured on the broker.
- **MQTT_PASSWORD**: The password associated with the MQTT username. Replace `<password>` with the corresponding password.

**TLS configuration**

The `MQTT_CA_CERT` parameter determines how the broker's TLS certificate is verified when using port `8883`:

- Set it to `None` to use the system CA certificates.
- Specify the path to a CA certificate file to use a particular Certificate Authority to verify the broker's certificate.
- When using port `1883`, this parameter is ignored and TLS is not enabled.

The following connection configurations are supported:

| Connection type | MQTT port | CA certificate |
|---|---:|---|
| MQTT without TLS | `1883` | Not used |
| MQTT over TLS using system CA certificates | `8883` | `None` |
| MQTT over TLS using a provided CA certificate | `8883` | Path to CA certificate |

**SQLite database**

The SQLite database stores the configurations and collected measurements. Set the database location by modifying the `DATABASE` constant.

The recommended location is `/var/lib/mqtt_data_series/mqtt_data_series.db`. This keeps persistent application data separate from the application files installed under `/opt/mqtt_data_series/`.

Create the database directory and assign ownership to the Linux user running MQTTDataSeries:

```bash
sudo mkdir -p /var/lib/mqtt_data_series
sudo chown -R <YOUR_USERNAME>:<YOUR_USERNAME> /var/lib/mqtt_data_series
sudo chmod 755 /var/lib/mqtt_data_series
```

Replace `YOUR_USERNAME` with the Linux username that will run the application.

You must also specify the SQLite database location by modifying the DATABASE constant:

```python
DATABASE = "/var/lib/mqtt_data_series/mqtt_data_series.db"

```

### 4. Running from the Command Line

To start MQTTDataSeries, execute:

```bash
/opt/mqtt_data_series/venv/bin/python /opt/mqtt_data_series/mqtt_data_series.py
```

Once started, MQTTDataSeries connects to the configured MQTT broker and begins collecting measurements.

To stop the application, press `CTRL+C`.

### 5. Running in the Background

For continuous operation, MQTTDataSeries can also be configured as a system service using systemd on Linux.

This allows the application to start automatically when the system boots and run in the background without requiring an open terminal.

#### 1. Create the systemd Service

Determine the Linux username that will run the application:

```bash
whoami
```

Create a systemd service configuration file:

```bash
sudo nano /etc/systemd/system/mqtt_data_series.service
```

Add the following configuration:

```ini
[Unit]
Description=MQTTDataSeries
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=YOUR_USERNAME
WorkingDirectory=/opt/mqtt_data_series
ExecStart=/opt/mqtt_data_series/venv/bin/python -u /opt/mqtt_data_series/mqtt_data_series.py
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
```

Replace `YOUR_USERNAME` with the Linux username that will run the application.

Ensure that this user has read and execute permissions for `/opt/mqtt_data_series` and write permissions for `/var/lib/mqtt_data_series`.

Save the file and exit the editor.

#### 2. Enable and Start the Service

Reload the systemd configuration:

```bash
sudo systemctl daemon-reload
```

Enable the service so that it starts automatically at boot:

```bash
sudo systemctl enable mqtt_data_series
```

Start the service:

```bash
sudo systemctl start mqtt_data_series
```

You can also enable and start it in a single command:

```bash
sudo systemctl enable --now mqtt_data_series
```

#### 3. Check the Service Status

To check whether MQTTDataSeries is running:

```bash
sudo systemctl status mqtt_data_series
```

The output indicates whether the service is active and displays information about its execution.

#### 4. View Application Logs

MQTTDataSeries writes its standard output and error messages to the systemd journal.

To display the logs:

```bash
sudo journalctl -u mqtt_data_series
```

To follow the logs in real time:

```bash
sudo journalctl -u mqtt_data_series -f
```

Press `CTRL+C` to stop following the logs.

To display only the most recent 100 lines:

```bash
sudo journalctl -u mqtt_data_series -n 100
```

#### 5. Manage the Service

The following commands can be used to manage MQTTDataSeries:

| Command | Description |
|---|---|
| `sudo systemctl start mqtt_data_series` | Start the service |
| `sudo systemctl stop mqtt_data_series` | Stop the service |
| `sudo systemctl restart mqtt_data_series` | Restart the service |
| `sudo systemctl status mqtt_data_series` | Check the service status |
| `sudo systemctl enable mqtt_data_series` | Enable automatic startup |
| `sudo systemctl disable mqtt_data_series` | Disable automatic startup |

After modifying the Python script, restart the service to apply the changes:

```bash
sudo systemctl restart mqtt_data_series
```

#### 6. Remove the Service

If you no longer want to run MQTTDataSeries as a system service:

```bash
sudo systemctl disable --now mqtt_data_series
sudo rm /etc/systemd/system/mqtt_data_series.service
sudo systemctl daemon-reload
```

This removes the systemd service configuration but does not delete the application files or the SQLite database.

To completely uninstall MQTTDataSeries, you can also remove its application and database directories:

```bash
sudo rm -rf /opt/mqtt_data_series
sudo rm -rf /var/lib/mqtt_data_series
```

**Warning:** Removing `/var/lib/mqtt_data_series` permanently deletes the collected data stored in the SQLite database.
