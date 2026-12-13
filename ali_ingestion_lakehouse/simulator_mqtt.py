"""IoT fleet simulator publishing C-MAPSS telemetry JSON events over MQTT."""

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import paho.mqtt.client as mqtt  # type: ignore

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from schema_config import ALL_SENSORS, MQTT_TOPIC, OP_SETTINGS, resolve_host  # noqa: E402

COLUMNS = ["unit_id", "time_cycles"] + OP_SETTINGS + ALL_SENSORS


def build_event(row: pd.Series, source_name: str) -> dict:
    """Convert a C-MAPSS row into the canonical Kafka/MQTT JSON contract."""
    event = {
        "unit_id": int(row["unit_id"]),
        "time_cycles": int(row["time_cycles"]),
    }
    for col_name in OP_SETTINGS + ALL_SENSORS:
        event[col_name] = float(row[col_name])
    event["event_timestamp"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    event["source_name"] = source_name
    return event


def inject_invalid_events(
    client: mqtt.Client, topic: str, count: int, source_name: str
) -> int:
    """Publish synthetic invalid events to test Great Expectations & Quarantine routing."""
    samples = [
        {
            "unit_id": -1,
            "time_cycles": 1,
            "op_setting_1": 0.0,
            "op_setting_2": 0.0,
            "op_setting_3": 100.0,
            **{s: 500.0 for s in ALL_SENSORS},
            "s_2": 9999.0,
            "event_timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "source_name": source_name,
        },
        {
            "unit_id": 999,
            "time_cycles": 1,
            "op_setting_1": 0.0,
            "op_setting_2": 0.0,
            "op_setting_3": 100.0,
            **{s: 600.0 for s in ALL_SENSORS},
            "s_2": 9999.0,  # hors bornes physiques (500..750)
            "s_3": 1580.0,
            "s_4": 1400.0,
            "s_6": 21.6,
            "s_7": 554.0,
            "s_8": 2388.0,
            "s_9": 9046.0,
            "s_11": 47.4,
            "s_12": 521.6,
            "s_13": 2388.0,
            "s_14": 8138.0,
            "s_15": 8.4,
            "s_17": 392.0,
            "s_20": 39.0,
            "s_21": 23.4,
            "event_timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "source_name": source_name,
        },
        {
            "unit_id": 998,
            "time_cycles": 0,  # cycle invalide (< 1)
            "op_setting_1": 0.0,
            "op_setting_2": 0.0,
            "op_setting_3": 100.0,
            **{s: 600.0 for s in ALL_SENSORS},
            "s_2": 642.0,
            "s_3": 1580.0,
            "s_4": 1400.0,
            "s_6": 21.6,
            "s_7": 554.0,
            "s_8": 2388.0,
            "s_9": 9046.0,
            "s_11": 47.4,
            "s_12": 521.6,
            "s_13": 2388.0,
            "s_14": 8138.0,
            "s_15": 8.4,
            "s_17": 392.0,
            "s_20": 39.0,
            "s_21": 23.4,
            "event_timestamp": "invalid-timestamp",
            "source_name": source_name,
        },
    ]
    sent = 0
    for idx in range(count):
        payload = json.dumps(samples[idx % len(samples)])
        info = client.publish(topic, payload=payload, qos=1)
        info.wait_for_publish()
        sent += 1
    return sent


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Simulateur IoT MQTT publiant le dataset NASA C-MAPSS"
    )
    parser.add_argument(
        "--file",
        default="data/raw/test_FD001.txt",
        help="Chemin relatif vers le fichier dataset depuis la racine du projet",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Nombre max de lignes a envoyer (par defaut : None = tout le fichier)",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.005,
        help="Delai en secondes entre deux messages (0.005 par defaut)",
    )
    parser.add_argument(
        "--broker",
        default=resolve_host("mosquitto", "localhost"),
        help="Adresse du broker MQTT",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=1883,
        help="Port du broker MQTT",
    )
    parser.add_argument(
        "--topic",
        default=MQTT_TOPIC,
        help="Topic MQTT cible",
    )
    parser.add_argument(
        "--source-name",
        default="mqtt_simulator_fd001",
        help="Nom de la source injecte dans chaque evenement",
    )
    parser.add_argument(
        "--inject-invalid",
        type=int,
        default=0,
        help="Nombre d'evenements invalides synthetiques a injecter pour tester la Quarantaine",
    )
    args = parser.parse_args()

    project_root = Path(__file__).resolve().parent.parent
    data_path = project_root / args.file
    if not data_path.exists():
        raise FileNotFoundError(f"Dataset introuvable : {data_path}")

    df = pd.read_csv(data_path, sep=r"\s+", header=None, names=COLUMNS)
    total_available = len(df)
    if args.limit is not None and args.limit > 0:
        df = df.head(args.limit)

    client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
    print(f"Connexion au broker MQTT {args.broker}:{args.port}...")
    client.connect(args.broker, args.port, 60)
    client.loop_start()

    sent_count = 0
    invalid_sent = 0
    pending_infos = []
    try:
        for _, row in df.iterrows():
            event = build_event(row, args.source_name)
            payload = json.dumps(event)
            info = client.publish(args.topic, payload=payload, qos=1)
            pending_infos.append(info)
            sent_count += 1

            if args.delay > 0:
                info.wait_for_publish()
                pending_infos.clear()
                time.sleep(args.delay)
            elif len(pending_infos) >= 500:
                for p in pending_infos:
                    p.wait_for_publish()
                pending_infos.clear()

            if sent_count % 1000 == 0 or sent_count == len(df):
                print(
                    f"Progression : {sent_count}/{len(df)} messages envoyes "
                    f"(sur {total_available} disponibles) | dernier moteur={event['unit_id']} "
                    f"| cycle={event['time_cycles']}"
                )

        for p in pending_infos:
            p.wait_for_publish()
        pending_infos.clear()

        if args.inject_invalid > 0:
            invalid_sent = inject_invalid_events(
                client, args.topic, args.inject_invalid, args.source_name
            )
            print(f"Evenements invalides injectes pour test Quarantaine : {invalid_sent}")
    finally:
        client.loop_stop()
        client.disconnect()

    print(
        f"\nSimulation terminee : {sent_count} messages valides + "
        f"{invalid_sent} messages invalides envoyes."
    )


if __name__ == "__main__":
    main()
