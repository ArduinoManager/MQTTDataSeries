
import os
import json
import re
import sqlite3
import threading
from datetime import datetime, timezone

import paho.mqtt.client as mqtt


# --------------------------------------------------
# MQTT configuration
# --------------------------------------------------

MQTT_BROKER = "<MQTT broker ip address>"
MQTT_PORT = 8883
MQTT_USERNAME = os.getenv("MQTT_USERNAME", "<user>")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "<password>")

# Set to None to use the system CA certificates
MQTT_CA_CERT = "<path to Certification Authority Certificate>"

TOPIC_COMMAND = "MQTTDataSeries/command"

# --------------------------------------------------
# SQLite configuration
# --------------------------------------------------

DATABASE = "/opt/MQTTDataSeries/MQTTDataSeries.db"

db = sqlite3.connect(DATABASE, check_same_thread=False)
db_lock = threading.Lock()

with db:
    db.execute("""
        CREATE TABLE IF NOT EXISTS configurations (
            name TEXT PRIMARY KEY,
            trigger_topic TEXT NOT NULL,
            data_topics TEXT NOT NULL,
            output_topic TEXT NOT NULL
        )
    """)

    db.execute("""
        CREATE TABLE IF NOT EXISTS measurements (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            configuration TEXT NOT NULL,
            timestamp TEXT NOT NULL,
            trigger_value TEXT NOT NULL,
            values_json TEXT NOT NULL
        )
    """)

    db.execute("""
        CREATE INDEX IF NOT EXISTS idx_measurements_configuration
        ON measurements(configuration, id)
    """)


# --------------------------------------------------
# Configuration and in-memory data
# --------------------------------------------------

configurations = {}
latest_values = {}

configuration_lock = threading.RLock()


def load_configurations():
    with db_lock:
        rows = db.execute("""
            SELECT name, trigger_topic, data_topics, output_topic
            FROM configurations
        """).fetchall()

    with configuration_lock:
        configurations.clear()
        latest_values.clear()

        for name, trigger_topic, data_topics, output_topic in rows:
            configurations[name] = {
                "trigger_topic": trigger_topic,
                "data_topics": json.loads(data_topics),
                "output_topic": output_topic
            }

            latest_values[name] = {}


def get_subscribed_topics():
    topics = set()

    with configuration_lock:
        for config in configurations.values():
            topics.add(config["trigger_topic"])
            topics.update(config["data_topics"])

    topics.add(TOPIC_COMMAND)

    return topics


def refresh_subscriptions():
    topics = get_subscribed_topics()

    if client.is_connected():
        result, mid = client.subscribe(
            [(topic, 0) for topic in sorted(topics)]
        )

        if result == mqtt.MQTT_ERR_SUCCESS:
            print("Subscriptions updated:")
            for topic in sorted(topics):
                print(f"  {topic}")
        else:
            print(f"Subscription error: {result}")


# --------------------------------------------------
# Helpers
# --------------------------------------------------

def timestamp_now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def decode_value(payload):
    """
    Decode MQTT payload as JSON when possible.
    Otherwise return the original string.
    """

    value = payload.decode("utf-8").strip()

    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return value


def compact_values_json(message):
    """
    Keep the values arrays on a single line in the exported JSON.
    """

    message = re.sub(
        r'"values": \[\n\s*(.*?)\n\s*\]',
        lambda match: '"values": [' + match.group(1).strip() + ']',
        message,
        flags=re.DOTALL
    )

    return message


# --------------------------------------------------
# Configuration management
# --------------------------------------------------

def configure(payload):
    name = payload.get("name")
    trigger_topic = payload.get("trigger_topic")
    data_topics = payload.get("data_topics")
    output_topic = payload.get("output_topic")

    if not isinstance(name, str) or not name.strip():
        print("Configure error: missing or invalid name")
        return

    if not isinstance(trigger_topic, str) or not trigger_topic.strip():
        print("Configure error: missing or invalid trigger_topic")
        return

    if not isinstance(data_topics, list) or not data_topics:
        print("Configure error: data_topics must be a non-empty list")
        return

    if not all(isinstance(topic, str) and topic.strip() for topic in data_topics):
        print("Configure error: invalid data topic")
        return

    if not isinstance(output_topic, str) or not output_topic.strip():
        print("Configure error: missing or invalid output_topic")
        return

    name = name.strip()
    trigger_topic = trigger_topic.strip()
    output_topic = output_topic.strip()

    data_topics = list(dict.fromkeys(
        topic.strip() for topic in data_topics
    ))

    if trigger_topic in data_topics:
        print("Configure error: trigger_topic cannot be a data topic")
        return

    with db_lock:
        db.execute("""
            INSERT INTO configurations
                (name, trigger_topic, data_topics, output_topic)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(name) DO UPDATE SET
                trigger_topic = excluded.trigger_topic,
                data_topics = excluded.data_topics,
                output_topic = excluded.output_topic
        """, (
            name,
            trigger_topic,
            json.dumps(data_topics),
            output_topic
        ))
        db.commit()

    with configuration_lock:
        configurations[name] = {
            "trigger_topic": trigger_topic,
            "data_topics": data_topics,
            "output_topic": output_topic
        }

        # Preserve cached values for topics that remain configured
        previous_values = latest_values.get(name, {})

        latest_values[name] = {
            topic: previous_values[topic]
            for topic in data_topics
            if topic in previous_values
        }

    print(f"Configuration '{name}' saved")

    refresh_subscriptions()


def delete_configuration(name):
    if not name:
        print("Delete error: missing configuration name")
        return

    with db_lock:
        db.execute(
            "DELETE FROM measurements WHERE configuration = ?",
            (name,)
        )

        db.execute(
            "DELETE FROM configurations WHERE name = ?",
            (name,)
        )

        db.commit()

    with configuration_lock:
        configurations.pop(name, None)
        latest_values.pop(name, None)

    print(f"Configuration '{name}' deleted")

    refresh_subscriptions()


def list_configurations():
    with configuration_lock:
        if not configurations:
            print("No configurations defined")
            return

        for name, config in configurations.items():
            print(f"\nConfiguration: {name}")
            print(f"  Trigger: {config['trigger_topic']}")
            print(f"  Data topics:")
            for topic in config["data_topics"]:
                print(f"    {topic}")
            print(f"  Output: {config['output_topic']}")


# --------------------------------------------------
# Measurement handling
# --------------------------------------------------

def save_measurement(name, trigger_value, values):
    timestamp = timestamp_now()

    with db_lock:
        db.execute("""
            INSERT INTO measurements
                (configuration, timestamp, trigger_value, values_json)
            VALUES (?, ?, ?, ?)
        """, (
            name,
            timestamp,
            json.dumps(trigger_value),
            json.dumps(values)
        ))

        db.commit()

    print(
        f"{timestamp} | "
        f"Configuration: {name} | "
        f"Trigger: {trigger_value} | "
        f"Values: {values}"
    )


def store_trigger(name, trigger_value):
    with configuration_lock:
        config = configurations.get(name)

        if config is None:
            return

        cached_values = latest_values.get(name, {})

        missing_topics = [
            topic for topic in config["data_topics"]
            if topic not in cached_values
        ]

        if missing_topics:
            print(
                f"Configuration '{name}': trigger received, "
                f"but waiting for data from: {missing_topics}"
            )
            return

        values = {
            topic: cached_values[topic]
            for topic in config["data_topics"]
        }

    save_measurement(name, trigger_value, values)


def handle_data_topic(topic, value):
    with configuration_lock:
        for name, config in configurations.items():
            if topic in config["data_topics"]:
                latest_values[name][topic] = value

                print(
                    f"Configuration '{name}' | "
                    f"{topic}: {value}"
                )


def handle_trigger_topic(topic, value):
    with configuration_lock:
        matching = [
            name for name, config in configurations.items()
            if config["trigger_topic"] == topic
        ]

    for name in matching:
        store_trigger(name, value)


# --------------------------------------------------
# Publishing
# --------------------------------------------------

def publish_data(name):
    with configuration_lock:
        config = configurations.get(name)

        if config is None:
            print(f"Unknown configuration: {name}")
            return

        output_topic = config["output_topic"]
        data_topics = config["data_topics"]

    with db_lock:
        rows = db.execute("""
            SELECT timestamp, trigger_value, values_json
            FROM measurements
            WHERE configuration = ?
            ORDER BY id
        """, (name,)).fetchall()

    labels = [
        topic.rsplit("/", 1)[-1]
        for topic in [config["trigger_topic"]] + data_topics
    ]

    payload = {
        "labels": labels,
        "data": []
    }

    for timestamp, trigger_value, values_json in rows:
        trigger_value = json.loads(trigger_value)
        values = json.loads(values_json)

        payload["data"].append({
            "timestamp": timestamp,
            "values": [
                trigger_value,
                *[values[topic] for topic in data_topics]
            ]
        })

    message = compact_values_json(
        json.dumps(payload, indent=2)
    )

    result = client.publish(
        output_topic,
        message,
        qos=0
    )

    if result.rc == mqtt.MQTT_ERR_SUCCESS:
        print(
            f"Published {len(rows)} records for '{name}' "
            f"to {output_topic}"
        )
    else:
        print(f"Publish error: {result.rc}")


# --------------------------------------------------
# Purge
# --------------------------------------------------

def purge_configuration(name):
    with configuration_lock:
        if name not in configurations:
            print(f"Unknown configuration: {name}")
            return

    with db_lock:
        db.execute(
            "DELETE FROM measurements WHERE configuration = ?",
            (name,)
        )
        db.commit()

    print(f"Measurements for '{name}' deleted")


def purge_all():
    with db_lock:
        db.execute("DELETE FROM measurements")
        db.commit()

    print("All measurements deleted")


# --------------------------------------------------
# Command handling
# --------------------------------------------------

def handle_command(payload):
    if not isinstance(payload, dict):
        print("Invalid command: JSON object expected")
        return

    command = payload.get("command", "").lower()
    name = payload.get("name")

    if command == "configure":
        configure(payload)

    elif command == "publish":
        if not name:
            print("Publish error: missing configuration name")
        else:
            publish_data(name)

    elif command == "purge":
        if name:
            purge_configuration(name)
        else:
            purge_all()

    elif command == "delete":
        if not name:
            print("Delete error: missing configuration name")
        else:
            delete_configuration(name)

    elif command == "list":
        list_configurations()

    else:
        print(f"Unknown command: {command}")


# --------------------------------------------------
# MQTT callbacks
# --------------------------------------------------

def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print("Connected to MQTT broker")
        refresh_subscriptions()
    else:
        print(f"MQTT connection failed: {reason_code}")


def on_message(client, userdata, message):
    try:
        value = decode_value(message.payload)

        print(f"Topic: {message.topic} | Value: {value}")

        if message.topic == TOPIC_COMMAND:
            handle_command(value)
            return

        handle_data_topic(message.topic, value)
        handle_trigger_topic(message.topic, value)

    except Exception as e:
        print(f"Error processing MQTT message: {e}")


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
    print(f"Disconnected from MQTT broker: {reason_code}")


# --------------------------------------------------
# MQTT client
# --------------------------------------------------

client = mqtt.Client(
    callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
    client_id="measurement_logger"
)

client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)

if MQTT_CA_CERT:
    client.tls_set(ca_certs=MQTT_CA_CERT)
else:
    client.tls_set()

client.on_connect = on_connect
client.on_message = on_message
client.on_disconnect = on_disconnect

# --------------------------------------------------
# Startup
# --------------------------------------------------

load_configurations()

try:
    print(f"Connecting to {MQTT_BROKER}:{MQTT_PORT}...")

    client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
    client.loop_forever()

except KeyboardInterrupt:
    print("\nStopping MQTT logger...")

finally:
    client.disconnect()
    db.close()
    print("Logger stopped.")
