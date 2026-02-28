import requests
from src.config import HEADERS, NIFI_URL, PG_ID, ProcessorConfig


def create_processor(proc_config: ProcessorConfig) -> dict[str, str | int]:
    """Создание процессора на основе конфигурации."""
    payload = {
        "revision": {"version": 0},
        "component": {
            "type": proc_config["type"],
            "name": proc_config["name"],
            "position": proc_config["position"],
        },
    }
    url = f"{NIFI_URL}/nifi-api/process-groups/{PG_ID}/processors"
    response = requests.post(url, json=payload, headers=HEADERS)
    if response.ok:
        data: dict = response.json()
        return {"id": data["component"]["id"], "revision": data["revision"]["version"]}


def start_processor(proc_id: str, current_revision: int) -> int:
    """Запуск процессора."""
    payload = {"revision": {"version": current_revision}, "state": "RUNNING"}
    url = f"{NIFI_URL}/nifi-api/processors/{proc_id}/run-status"
    response = requests.put(url, json=payload, headers=HEADERS)
    if response.ok:
        data: dict = response.json()
        return data["revision"]["version"]


def setup_processor(proc_id: str, proc_config: ProcessorConfig, current_revision: int) -> int:
    """Настройка свойств процессора."""
    payload_config = {"properties": proc_config["properties"]}
    if "auto_terminated" in proc_config and proc_config["auto_terminated"]:
        payload_config["autoTerminatedRelationships"] = proc_config["auto_terminated"]
    payload = {
        "revision": {"version": current_revision},
        "component": {"id": proc_id, "config": payload_config},
    }
    url = f"{NIFI_URL}/nifi-api/processors/{proc_id}"
    response = requests.put(url, json=payload, headers=HEADERS)
    if response.ok:
        data: dict = response.json()
        return data["revision"]["version"]


def create_connection(source_id: str, dest_id: str) -> None:
    """Создание связи между двумя процессорами."""
    payload = {
        "revision": {"version": 0},
        "component": {
            "source": {"id": source_id, "groupId": PG_ID, "type": "PROCESSOR"},
            "destination": {"id": dest_id, "groupId": PG_ID, "type": "PROCESSOR"},
            "selectedRelationships": ["success"],
            "name": "Connection",
        },
    }
    url = f"{NIFI_URL}/nifi-api/process-groups/{PG_ID}/connections"
    response = requests.post(url, json=payload, headers=HEADERS)
    response.raise_for_status()


def set_auto_terminated(proc_id: str, relationships: list[str], current_revision: int) -> int:
    """Установка auto-terminated relationships."""
    payload = {
        "revision": {"version": current_revision},
        "component": {
            "id": proc_id,
            "config": {"autoTerminatedRelationships": relationships},
        },
    }
    url = f"{NIFI_URL}/nifi-api/processors/{proc_id}"
    response = requests.put(url, json=payload, headers=HEADERS)
    if response.ok:
        data: dict = response.json()
        return data["revision"]["version"]
