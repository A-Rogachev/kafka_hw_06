import multiprocessing
import signal
import sys
import time
from typing import cast

from src.http_producer import generate_user_clicks
from src.kafka_consumer import consume_messages
from src.queue_producer import generate_events


def _start_process(target, name: str) -> multiprocessing.Process:
    p = multiprocessing.Process(target=target, name=name)
    p.start()
    time.sleep(2)
    return p


def main() -> None:
    processes = []
    try:
        processes.append(_start_process(generate_user_clicks, "http_producer"))
        processes.append(_start_process(generate_events, "queue_producer"))
        consume_messages()
    except KeyboardInterrupt:
        print("\nReceived interrupt, shutting down...")
    finally:
        for p in (cast(multiprocessing.Process, p) for p in processes):
            if cast(multiprocessing.Process, p).is_alive():
                cast(multiprocessing.Process, p).terminate()
        deadline = time.time() + 5
        for p in (cast(multiprocessing.Process, p) for p in processes):
            p.join(max(0, deadline - time.time()))
        for p in (cast(multiprocessing.Process, p) for p in processes):
            if p.is_alive():
                print(f"Process {p.name} (pid={p.pid}) did not stop, killing")
                try:
                    p.kill()
                except Exception:
                    pass
        print("====== All producers stopped. ======")
        try:
            sys.exit(0)
        except SystemExit:
            pass


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda sig, frame: (_ for _ in ()).throw(KeyboardInterrupt()))
    main()
