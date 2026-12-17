import argparse
import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

from fix_codec import decode
from fix_session import Exchange
from fix_transport import Transport, append_record, process_lock, write_atomic


def now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def run(root, config):
    transports = {name: Transport(root, name) for name in config["sessions"]}
    store = root / "store.jsonl"
    engine = Exchange(config)

    def market_file(data):
        write_atomic(root / "marketdata" / (data["symbol"] + ".json"),
                     json.dumps(data).encode())

    def deliver(record):
        for output in engine.receive(record):
            if "fix" in output:
                raw = output["fix"].replace("|", "\x01").encode("latin1")
                number, _ = decode(raw)
                transports[output["session"]].publish_answer(number, raw)
            elif "event" in output:
                logging.info("%s: %s", output["session"], output["event"])
            else:
                market_file(output["marketdata"])

    with process_lock(root / ".exchange.lock"):
        if store.exists() or (root / "sessions").exists():
            raise ValueError("This V1 needs a fresh exchange directory for each run")
        append_record(store, config)
        for transport in transports.values():
            transport.create()
        for data in engine.middle.market.values():
            market_file(data)
        while True:
            for name, transport in transports.items():
                for filename, raw in transport.incoming():
                    record = dict(session=name, time=now(),
                                  fix=raw.decode("latin1").replace("\x01", "|"))
                    append_record(store, record)
                    transport.remove_incoming(filename)
                    deliver(record)
            time.sleep(.01)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    parser.add_argument("config", type=Path)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    run(args.root, json.loads(args.config.read_text()))

