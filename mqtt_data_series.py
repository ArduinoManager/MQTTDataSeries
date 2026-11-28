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
MQTT_PORT = <1883 | 8883>
MQTT_USERNAME = os.getenv("MQTT_USERNAME", "<user>")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "<password>")

# CA certificate path:
# - None: use system CA certificates (TLS only)
# - Path: use the provided CA certificate (TLS only)
# - Ignored when using port 1883
MQTT_CA_CERT = None  # or "<path to Certification Authority Certificate>"

TOPIC_COMMAND = "MQTTDataSeries/command"

# --------------------------------------------------
# SQLite configuration
# --------------------------------------------------

DATABASE = "/var/lib/mqtt_data_series/mqtt_data_series.db"

db = sqlite3.connect(DATABASE, check_same_thread=False)
db_lock = threading.Lock()

with db_lock:
    db.execute("""
        CREATE TABLE IF NOT EXISTS configurations (
            name TEXT PRIMARY KEY,
            topics_base TEXT NOT NULL DEFAULT '',
            trigger_topic TEXT NOT NULL,
            data_topics TEXT NOT NULL,
            output_topic TEXT NOT NULL
        )
    """)

    # Migrate databases created by earlier versions.
    columns = {
        row[1] for row in db.execute(
            "PRAGMA table_info(configurations)"
        ).fetchall()
    }

    if "topics_base" not in columns:
        db.execute("""
            ALTER TABLE configurations
            ADD COLUMN topics_base TEXT NOT NULL DEFAULT ''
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

    db.commit()


# --------------------------------------------------
# Configuration and in-memory measurement state
# --------------------------------------------------

configurations = {}

# Data values received after the current trigger only.
cycle_values = {}

# None means that no trigger is currently waiting for data.
pending_triggers = {}

configuration_lock = threading.RLock()


# --------------------------------------------------
# Topic helpers
# --------------------------------------------------

def normalize_topic(topic):
    return topic.strip().strip("/")


def compose_topic(topics_base, topic):
    """
    Return the complete MQTT topic for a topic relative to topicsBase.
    An empty topicsBase leaves the topic unchanged.
    """

    base = normalize_topic(topics_base)
    relative = normalize_topic(topic)

    if not base:
        return relative

    if not relative:
        return base

    return f"{base}/{relative}"


def load_configurations():
    with db_lock:
        rows = db.execute("""
            SELECT name, topics_base, trigger_topic, data_topics, output_topic
            FROM configurations
        """).fetchall()

    with configuration_lock:
        configurations.clear()
        cycle_values.clear()
        pending_triggers.clear()

        for name, topics_base, trigger_topic, data_topics, output_topic in rows:
            topics_base = normalize_topic(topics_base or "")
            relative_data_topics = json.loads(data_topics)

            configurations[name] = {
                "topics_base": topics_base,
                "trigger_topic": trigger_topic,
                "data_topics": relative_data_topics,
                "output_topic": output_topic,
                "full_trigger_topic": compose_topic(topics_base, trigger_topic),
                "full_data_topics": [
                    compose_topic(topics_base, topic)
                    for topic in relative_data_topics
                ],
                "full_output_topic": compose_topic(topics_base, output_topic)
            }

            cycle_values[name] = {}
            pending_triggers[name] = None


def get_subscribed_topics():
    topics = {TOPIC_COMMAND}

    with configuration_lock:
        for config in configurations.values():
            topics.add(config["full_trigger_topic"])
            topics.update(config["full_data_topics"])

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


def generate_topic_labels(topics):
    """
    Generate short, unique labels from MQTT topics.

    Uses the last topic component whenever possible.
    If labels conflict, progressively includes preceding
    components until all labels are unique.
    """

    components = [
        normalize_topic(topic).split("/")
        for topic in topics
    ]

    depths = [1] * len(components)

    while True:
        labels = [
            "/".join(parts[-depth:])
            for parts, depth in zip(components, depths)
        ]

        if len(labels) == len(set(labels)):
            return labels

        duplicates = {
            label for label in labels
            if labels.count(label) > 1
        }

        changed = False

        for index, label in enumerate(labels):
            if label in duplicates and depths[index] < len(components[index]):
                depths[index] += 1
                changed = True

        if not changed:
            # Identical complete topics are not expected,
            # but keep labels unique if they occur.
            counts = {}
            unique_labels = []

            for label in labels:
                counts[label] = counts.get(label, 0) + 1
                unique_labels.append(
                    f"{label} ({counts[label]})"
                    if counts[label] > 1 else label
                )

            return unique_labels



# --------------------------------------------------
# General helpers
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

    return re.sub(
        r'"values": \[\n\s*(.*?)\n\s*\]',
        lambda match: '"values": [' + match.group(1).strip() + ']',
        message,
        flags=re.DOTALL
    )


# --------------------------------------------------
# Configuration management
# --------------------------------------------------

def configure(payload):
    name = payload.get("name")
    topics_base = payload.get("topicsBase", "")
    trigger_topic = payload.get("trigger_topic")
    data_topics = payload.get("data_topics")
    output_topic = payload.get("output_topic")

    if not isinstance(name, str) or not name.strip():
        print("Configure error: missing or invalid name")
        return

    if not isinstance(topics_base, str):
        print("Configure error: topicsBase must be a string")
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
    topics_base = normalize_topic(topics_base)
    trigger_topic = normalize_topic(trigger_topic)
    output_topic = normalize_topic(output_topic)

    data_topics = list(dict.fromkeys(
        normalize_topic(topic) for topic in data_topics
    ))

    if not trigger_topic or not output_topic or any(not topic for topic in data_topics):
        print("Configure error: topic names cannot be empty")
        return

    full_trigger_topic = compose_topic(topics_base, trigger_topic)
    full_data_topics = [
        compose_topic(topics_base, topic)
        for topic in data_topics
    ]
    full_output_topic = compose_topic(topics_base, output_topic)

    if full_trigger_topic in full_data_topics:
        print("Configure error: trigger_topic cannot be a data topic")
        return

    with db_lock:
        db.execute("""
            INSERT INTO configurations
                (name, topics_base, trigger_topic, data_topics, output_topic)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(name) DO UPDATE SET
                topics_base = excluded.topics_base,
                trigger_topic = excluded.trigger_topic,
                data_topics = excluded.data_topics,
                output_topic = excluded.output_topic
        """, (
            name,
            topics_base,
            trigger_topic,
            json.dumps(data_topics),
            output_topic
        ))
        db.commit()

    with configuration_lock:
        configurations[name] = {
            "topics_base": topics_base,
            "trigger_topic": trigger_topic,
            "data_topics": data_topics,
            "output_topic": output_topic,
            "full_trigger_topic": full_trigger_topic,
            "full_data_topics": full_data_topics,
            "full_output_topic": full_output_topic
        }

        # A reconfiguration starts with a clean measurement cycle.
        cycle_values[name] = {}
        pending_triggers[name] = None

    print(f"Configuration '{name}' saved to database")
    print(f"  Topics base: {topics_base or '(none)'}")
    print(f"  Trigger: {full_trigger_topic}")
    print(f"  Data topics: {full_data_topics}")
    print(f"  Output: {full_output_topic}")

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
        cycle_values.pop(name, None)
        pending_triggers.pop(name, None)

    print(f"Configuration '{name}' deleted")
    refresh_subscriptions()


def list_configurations():
    with configuration_lock:
        if not configurations:
            print("No configurations defined")
            return

        for name, config in configurations.items():
            print(f"\nConfiguration: {name}")
            print(f"  Topics base: {config['topics_base'] or '(none)'}")
            print(f"  Trigger: {config['trigger_topic']}")
            print("  Data topics:")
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
        f"*** {timestamp} | "
        f"Configuration: {name} | "
        f"Trigger: {trigger_value} | "
        f"Saved values: {values} ***"
    )


def handle_data_topic(topic, value):
    completed_measurements = []

    with configuration_lock:
        for name, config in configurations.items():
            if topic not in config["full_data_topics"]:
                continue

            # Ignore data arriving before a trigger. This prevents old
            # cached values from being used by a later trigger.
            if pending_triggers.get(name) is None:
                continue

            relative_topic = config["data_topics"][
                config["full_data_topics"].index(topic)
            ]

            cycle_values[name][relative_topic] = value

            print(
                f"Configuration '{name}' | "
                f"{topic}: {value}"
            )

            if all(
                data_topic in cycle_values[name]
                for data_topic in config["data_topics"]
            ):
                values = {
                    data_topic: cycle_values[name][data_topic]
                    for data_topic in config["data_topics"]
                }
                trigger_value = pending_triggers[name]

                # Clear the pending trigger before saving, so additional
                # messages cannot save the same measurement a second time.
                pending_triggers[name] = None
                cycle_values[name] = {}

                completed_measurements.append(
                    (name, trigger_value, values)
                )

    for name, trigger_value, values in completed_measurements:
        save_measurement(name, trigger_value, values)


def handle_trigger_topic(topic, value):
    with configuration_lock:
        matching = [
            name for name, config in configurations.items()
            if config["full_trigger_topic"] == topic
        ]

        for name in matching:
            # Every trigger starts a new collection cycle.
            pending_triggers[name] = value
            cycle_values[name] = {}

            print(
                f"Configuration '{name}': trigger received on {topic}; "
                f"waiting for data topics"
            )


# --------------------------------------------------
# Publishing
# --------------------------------------------------

def publish_data(name):
    with configuration_lock:
        config = configurations.get(name)

        if config is None:
            print(f"Unknown configuration: {name}")
            return

        output_topic = config["full_output_topic"]
        relative_data_topics = config["data_topics"]
        relative_trigger_topic = config["trigger_topic"]

    with db_lock:
        rows = db.execute("""
            SELECT timestamp, trigger_value, values_json
            FROM measurements
            WHERE configuration = ?
            ORDER BY id
        """, (name,)).fetchall()

    # Generate short, unique labels from the configured topics.
    topics = [relative_trigger_topic] + relative_data_topics
    labels = generate_topic_labels(topics)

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
                *[values[topic] for topic in relative_data_topics]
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

        # A topic is configured as either a trigger or a data topic.
        # Check the trigger first; configuration validation prevents overlap.
        handle_trigger_topic(message.topic, value)
        handle_data_topic(message.topic, value)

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

if MQTT_PORT == 8883:
    if MQTT_CA_CERT:
        client.tls_set(ca_certs=MQTT_CA_CERT)
    else:
        client.tls_set()
elif MQTT_PORT != 1883:
    raise ValueError(f"Unsupported MQTT port: {MQTT_PORT}")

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
