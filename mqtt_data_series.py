import os
import json
import math
import re
import sqlite3
import threading
from datetime import datetime, timezone

import paho.mqtt.client as mqtt


# --------------------------------------------------
# MQTT configuration
# --------------------------------------------------

MQTT_BROKER = os.getenv("MQTT_BROKER", "<MQTT broker ip address>")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))  # 1883 or 8883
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
            data_topics_left TEXT NOT NULL,
            data_topics_right TEXT NOT NULL DEFAULT '[]',
            output_topic TEXT NOT NULL
        )
    """)

    # Do not silently use the old schema or destroy an existing database.
    columns = {row[1] for row in db.execute("PRAGMA table_info(configurations)")}
    if not {"data_topics_left", "data_topics_right"}.issubset(columns):
        db.close()
        raise RuntimeError("Old configuration schema: data_topics_left and data_topics_right are required. Stop the logger and move the database to a backup path before restarting.")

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


def build_configuration(topics_base, trigger_topic, data_topics_left, data_topics_right, output_topic):
    data_topics = data_topics_left + data_topics_right

    return {
        "topics_base": topics_base,
        "trigger_topic": trigger_topic,
        "data_topics_left": data_topics_left,
        "data_topics_right": data_topics_right,
        "data_topics": data_topics,
        "output_topic": output_topic,
        "full_trigger_topic": compose_topic(topics_base, trigger_topic),
        "full_data_topics": [compose_topic(topics_base, topic) for topic in data_topics],
        "full_output_topic": compose_topic(topics_base, output_topic)
    }


def load_configurations():
    with db_lock:
        rows = db.execute("""
            SELECT name, topics_base, trigger_topic, data_topics_left, data_topics_right, output_topic
            FROM configurations
        """).fetchall()

    with configuration_lock:
        configurations.clear()
        cycle_values.clear()
        pending_triggers.clear()

        for name, topics_base, trigger_topic, data_topics_left, data_topics_right, output_topic in rows:
            configurations[name] = build_configuration(
                normalize_topic(topics_base or ""),
                trigger_topic,
                json.loads(data_topics_left),
                json.loads(data_topics_right),
                output_topic
            )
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
    """Keep the flat values arrays on a single line in the exported JSON."""

    return re.sub(
        r'"values": (\[.*?\])',
        lambda match: '"values": ' + json.dumps(json.loads(match.group(1)), allow_nan=False),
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
    data_topics_left = payload.get("data_topics_left")
    data_topics_right = payload.get("data_topics_right", [])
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

    for group_name, group in (("data_topics_left", data_topics_left), ("data_topics_right", data_topics_right)):
        if not isinstance(group, list):
            print(f"Configure error: {group_name} must be a list")
            return
        if not all(isinstance(topic, str) and normalize_topic(topic) for topic in group):
            print(f"Configure error: invalid topic in {group_name}")
            return

    if not isinstance(output_topic, str) or not output_topic.strip():
        print("Configure error: missing or invalid output_topic")
        return

    name = name.strip()
    topics_base = normalize_topic(topics_base)
    trigger_topic = normalize_topic(trigger_topic)
    output_topic = normalize_topic(output_topic)
    data_topics_left = [normalize_topic(topic) for topic in data_topics_left]
    data_topics_right = [normalize_topic(topic) for topic in data_topics_right]

    if not trigger_topic or not output_topic:
        print("Configure error: topic names cannot be empty")
        return

    data_topics = data_topics_left + data_topics_right

    if len(set(data_topics)) != len(data_topics):
        print("Configure error: data topics must be unique across both groups")
        return

    config = build_configuration(topics_base, trigger_topic, data_topics_left, data_topics_right, output_topic)

    if config["full_trigger_topic"] in config["full_data_topics"]:
        print("Configure error: trigger_topic cannot be a data topic")
        return

    # A publish must never be treated as an incoming measurement or command.
    input_topics = {config["full_trigger_topic"], *config["full_data_topics"]}
    if TOPIC_COMMAND in input_topics or config["full_output_topic"] in input_topics | {TOPIC_COMMAND}:
        print("Configure error: command, output and measurement topics must not overlap")
        return

    if any("+" in topic or "#" in topic or "\x00" in topic for topic in input_topics | {config["full_output_topic"]}):
        print("Configure error: concrete MQTT topics are required (no wildcards)")
        return

    with configuration_lock:
        previous = configurations.get(name)

        with db_lock:
            # Regrouping or reordering is safe: stored values are keyed by topic.
            # A different trigger or set of measured topics requires a purge.
            if previous is not None:
                changed = (
                    previous["topics_base"] != topics_base
                    or previous["trigger_topic"] != trigger_topic
                    or set(previous["data_topics"]) != set(data_topics)
                )
                if changed and db.execute("SELECT 1 FROM measurements WHERE configuration = ? LIMIT 1", (name,)).fetchone():
                    print(f"Configure error: purge '{name}' before changing its measured topics, trigger or base")
                    return

            db.execute("""
                INSERT INTO configurations
                    (name, topics_base, trigger_topic, data_topics_left, data_topics_right, output_topic)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(name) DO UPDATE SET
                    topics_base = excluded.topics_base,
                    trigger_topic = excluded.trigger_topic,
                    data_topics_left = excluded.data_topics_left,
                    data_topics_right = excluded.data_topics_right,
                    output_topic = excluded.output_topic
            """, (
                name,
                topics_base,
                trigger_topic,
                json.dumps(data_topics_left),
                json.dumps(data_topics_right),
                output_topic
            ))
            db.commit()

        configurations[name] = config
        cycle_values[name] = {}
        pending_triggers[name] = None

    print(f"Configuration '{name}' saved to database")
    print(f"  Topics base: {topics_base or '(none)'}")
    print(f"  Trigger (first series on left axis): {config['full_trigger_topic']}")
    print(f"  Data Topics Left: {data_topics_left}")
    print(f"  Data Topics Right: {data_topics_right}")
    print(f"  Output: {config['full_output_topic']}")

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
            print("  Data Topics Left (after trigger):")
            for topic in config["data_topics_left"]:
                print(f"    {topic}")
            print("  Data Topics Right:")
            for topic in config["data_topics_right"]:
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

            missing_topics = [
                data_topic for data_topic in config["data_topics"]
                if data_topic not in cycle_values[name]
            ]

            print(
                f"Configuration '{name}': "
                f"received {len(cycle_values[name])}/{len(config['data_topics'])} data values"
            )

            if missing_topics:
                print(f"  Still waiting for: {missing_topics}")
            else:
                print("  All data values received. Saving measurement.")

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
    completed_measurements = []

    with configuration_lock:
        for name, config in configurations.items():
            if config["full_trigger_topic"] != topic:
                continue

            if pending_triggers.get(name) is not None:
                missing_topics = [
                    data_topic for data_topic in config["data_topics"]
                    if data_topic not in cycle_values[name]
                ]

                print(f"WARNING: Configuration '{name}': previous measurement cycle incomplete")
                print(f"  Previous trigger: {pending_triggers[name]}")
                print(f"  Received values: {cycle_values[name]}")
                print(f"  Missing topics: {missing_topics}")
                print("  Discarding incomplete measurement")

            cycle_values[name] = {}

            if not config["data_topics"]:
                pending_triggers[name] = None
                completed_measurements.append((name, value, {}))
            else:
                pending_triggers[name] = value

                print(f"Configuration '{name}': trigger received on {topic}")
                print(f"  Trigger value: {value}")
                print(f"  Waiting for topics: {config['full_data_topics']}")

    for name, trigger_value, values in completed_measurements:
        save_measurement(name, trigger_value, values)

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
        data_topics_left = config["data_topics_left"]
        data_topics_right = config["data_topics_right"]
        relative_trigger_topic = config["trigger_topic"]

    with db_lock:
        rows = db.execute("""
            SELECT timestamp, trigger_value, values_json
            FROM measurements
            WHERE configuration = ?
            ORDER BY id
        """, (name,)).fetchall()

    # Generate labels jointly so they are unique across both groups.
    topics_left = [relative_trigger_topic] + data_topics_left
    topics_right = data_topics_right
    labels = generate_topic_labels(topics_left + topics_right)
    split_index = len(topics_left)
    labels_left = labels[:split_index]
    labels_right = labels[split_index:]

    payload = {
        "topic_group_left": labels_left,
        "topic_group_right": labels_right,
        "data": []
    }

    for timestamp, trigger_value, values_json in rows:
        trigger_value = json.loads(trigger_value)
        values = json.loads(values_json)

        # Exactly the same order as topic_group_left + topic_group_right.
        record_values = [
            trigger_value,
            *[values[topic] for topic in data_topics_left],
            *[values[topic] for topic in data_topics_right]
        ]

        payload["data"].append({
            "timestamp": timestamp,
            "values": record_values
        })

    # The Swift receiver expects numbers, not strings, booleans or NaN.
    # Reject invalid samples at export, without deleting stored measurements.
    valid_data = []
    for record in payload["data"]:
        if all(type(value) in (int, float) and math.isfinite(value) for value in record["values"]):
            valid_data.append(record)
        else:
            print(f"Skipping non-numeric or non-finite measurement at {record['timestamp']}")
    payload["data"] = valid_data

    message = compact_values_json(json.dumps(payload, indent=2, allow_nan=False))
    result = client.publish(output_topic, message, qos=0)

    if result.rc == mqtt.MQTT_ERR_SUCCESS:
        print(f"Published {len(payload['data'])} records for '{name}' to {output_topic}")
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

    with configuration_lock:
        cycle_values[name] = {}
        pending_triggers[name] = None

    print(f"Measurements for '{name}' deleted")


def purge_all():
    with db_lock:
        db.execute("DELETE FROM measurements")
        db.commit()

    with configuration_lock:
        for name in configurations:
            cycle_values[name] = {}
            pending_triggers[name] = None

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