import logging
import sys
import time
import uuid

import redis
import requests
from src.config import HEADERS, NIFI_URL, PG_ID, REDIS_HOST, REDIS_PORT

CLIENT_ID = str(uuid.uuid4())
LOG = logging.getLogger("nifi-clean")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def get_json(url: str, timeout: int = 5) -> dict:
    r = requests.get(url, headers=HEADERS, timeout=timeout)
    r.raise_for_status()
    return r.json()


def get_group_revision(pg_id: str) -> int:
    try:
        data = get_json(f"{NIFI_URL}/nifi-api/process-groups/{pg_id}")
        return data["revision"]["version"]
    except Exception as e:
        LOG.error("Failed to get group revision: %s", e)
        return 0


def empty_all_connections(pg_id: str):
    LOG.info("Triggering empty-all-connections for group %s", pg_id)
    ver = get_group_revision(pg_id)
    url = f"{NIFI_URL}/nifi-api/process-groups/{pg_id}/empty-all-connections-requests"
    payload = {"revision": {"version": ver}}
    try:
        resp = requests.post(url, json=payload, headers=HEADERS, timeout=10)
        if resp.status_code not in (200, 201, 202):
            LOG.warning("empty-all-connections returned %s: %s", resp.status_code, resp.text)
        else:
            LOG.info("Empty-all-connections request accepted")
    except Exception as e:
        LOG.warning("Failed to trigger empty-all-connections: %s", e)


def stop_all_processors(pg_id: str, wait_seconds: int = 30) -> bool:
    LOG.info("Stopping all processors in group %s", pg_id)
    try:
        procs = get_json(f"{NIFI_URL}/nifi-api/process-groups/{pg_id}/processors").get("processors", [])
        for p in procs:
            proc_id = p["component"]["id"]
            proc_name = p["component"]["name"]
            state = p["component"]["state"]
            rev = p["revision"]["version"]
            if state == "RUNNING":
                LOG.info("Stopping processor: %s (id=%s)", proc_name, proc_id)
                url = f"{NIFI_URL}/nifi-api/processors/{proc_id}/run-status"
                payload = {"revision": {"version": rev}, "state": "STOPPED"}
                try:
                    resp = requests.put(url, json=payload, headers=HEADERS, timeout=5)
                    if resp.status_code not in (200, 202):
                        LOG.warning("Failed to stop %s: %s", proc_name, resp.status_code)
                except Exception as e:
                    LOG.warning("Error stopping %s: %s", proc_name, e)
            else:
                LOG.info("Processor %s already stopped", proc_name)

        deadline = time.time() + wait_seconds
        while time.time() < deadline:
            procs = get_json(f"{NIFI_URL}/nifi-api/process-groups/{pg_id}/processors").get("processors", [])
            running = [p for p in procs if p["component"]["state"] == "RUNNING"]
            if not running:
                LOG.info("All processors stopped")
                return True
            LOG.info("Waiting for %d processors to stop...", len(running))
            time.sleep(1)
        LOG.warning("Timeout waiting for processors to stop")
        return False
    except Exception as e:
        LOG.error("Error stopping processors: %s", e)
        return False


def delete_all_connections(pg_id: str) -> None:
    LOG.info("Deleting all connections in group %s", pg_id)
    try:
        conns = get_json(f"{NIFI_URL}/nifi-api/process-groups/{pg_id}/connections").get("connections", [])
        LOG.info("Found %d connections to delete", len(conns))
        for conn in conns:
            conn_id = conn["component"]["id"]
            ver = conn["revision"]["version"]
            source_name = conn["component"].get("source", {}).get("name", "unknown")
            dest_name = conn["component"].get("destination", {}).get("name", "unknown")
            LOG.info("Deleting connection: %s -> %s", source_name, dest_name)
            url = f"{NIFI_URL}/nifi-api/connections/{conn_id}"
            params = {"version": ver, "clientId": CLIENT_ID}
            try:
                resp = requests.delete(url, headers=HEADERS, params=params, timeout=5)
                if resp.status_code not in (200, 202):
                    LOG.warning("Failed to delete connection: %s", resp.status_code)
            except Exception as e:
                LOG.warning("Error deleting connection: %s", e)
            time.sleep(0.3)
    except Exception as e:
        LOG.error("Error deleting connections: %s", e)


def delete_all_processors(pg_id: str) -> None:
    LOG.info("Deleting all processors in group %s", pg_id)
    try:
        procs = get_json(f"{NIFI_URL}/nifi-api/process-groups/{pg_id}/processors").get("processors", [])
        LOG.info("Found %d processors to delete", len(procs))
        for p in procs:
            proc_id = p["component"]["id"]
            proc_name = p["component"]["name"]
            try:
                current = get_json(f"{NIFI_URL}/nifi-api/processors/{proc_id}")
                ver = current["revision"]["version"]
            except Exception:
                ver = p["revision"]["version"]

            LOG.info("Deleting processor: %s (id=%s)", proc_name, proc_id)
            url = f"{NIFI_URL}/nifi-api/processors/{proc_id}"
            params = {"version": ver, "clientId": CLIENT_ID}
            try:
                resp = requests.delete(url, headers=HEADERS, params=params, timeout=5)
                if resp.status_code not in (200, 202):
                    LOG.warning("Failed to delete %s: %s %s", proc_name, resp.status_code, resp.text)
            except Exception as e:
                LOG.warning("Error deleting %s: %s", proc_name, e)
            time.sleep(0.3)
    except Exception as e:
        LOG.error("Error deleting processors: %s", e)


def clear_flow() -> None:
    """Удаление компонентов NiFi и очистка состояния."""
    redis_client = redis.Redis(host=REDIS_HOST, port=int(REDIS_PORT), db=0)
    if not redis_client.get("initialized_nifi_flow"):
        LOG.info("NiFi flow is not initialized. Nothing to clean.")
        return
    LOG.info("=" * 60)
    LOG.info("Starting NiFi cleanup for group: %s", PG_ID)
    LOG.info("=" * 60)
    try:
        requests.get(f"{NIFI_URL}/nifi-api/access", timeout=3)
        LOG.info("NiFi is accessible at %s", NIFI_URL)
    except Exception:
        LOG.error("Cannot reach NiFi at %s", NIFI_URL)
        sys.exit(1)

    if not stop_all_processors(PG_ID, wait_seconds=30):
        LOG.warning("Some processors may still be running, proceeding anyway...")

    empty_all_connections(PG_ID)
    delete_all_connections(PG_ID)
    delete_all_processors(PG_ID)

    redis_client.delete("initialized_nifi_flow")
    LOG.info("=" * 60)
    LOG.info("NiFi cleanup completed successfully")


if __name__ == "__main__":
    clear_flow()
