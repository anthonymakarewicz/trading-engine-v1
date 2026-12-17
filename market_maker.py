import json
import logging
import random
import sys
import time
from contextlib import ExitStack
from decimal import Decimal
from pathlib import Path

from fix_client import FixClient, age
from fix_middle import ticks_as_text
from fix_transport import Transport


def choose_price(client, item, side, settings, rng):
    symbol = item["symbol"]
    tick = Decimal(item["tick"])
    quote = client.quote(symbol)
    if quote["last"] is not None:
        reference = Decimal(quote["last"])
    elif quote["bid"] is not None and quote["ask"] is not None:
        reference = (Decimal(quote["bid"]) + Decimal(quote["ask"])) / 2
    else:
        reference = Decimal(item["start"])
    reference_ticks = int((reference / tick).to_integral_value(rounding="ROUND_FLOOR"))
    offset = rng.randint(-1, settings.get("S", 5))
    price = ticks_as_text(reference_ticks + (offset if side == "2" else -offset), tick)
    return price


def step(client, item, settings, rng):
    for order in client.orders.values():
        if not order["finished"] and not order["pending"] and age(order["created"]) >= settings.get("L", 30):
            client.cancel_order(order)

    if rng.random() >= settings.get("act_probability", 0.3):
        return
    symbol = item["symbol"]
    orders = [order for order in client.orders.values()
              if order["symbol"] == symbol and not order["finished"]]
    available = [order for order in orders if not order["pending"]]
    market = settings.get("market_probability", 0.05)
    cancel = settings.get("cancel_probability", 0.1)
    replace = settings.get("replace_probability", 0.1)
    action = rng.choices(["market", "cancel", "replace", "limit"],
                         weights=[market, cancel, replace, 1 - market - cancel - replace])[0]
    if action in ("cancel", "replace"):
        if available:
            order = rng.choice(available)
            if action == "cancel":
                client.cancel_order(order)
            else:
                price = choose_price(client, item, order["side"], settings, rng)
                client.replace_order(order, price)
        return
    counted = sum(order["pending"] not in ("F", "G") for order in orders)
    if counted >= settings.get("M", 4):
        if available:
            client.cancel_order(available[0])
        return
    client_id = f"{client.name}-{client.next_request}"
    side = rng.choice(("1", "2"))
    quantity = rng.randint(1, settings.get("N", 5))
    if action == "market":
        client.send_market(client_id, symbol, side, quantity)
    else:
        price = choose_price(client, item, side, settings, rng)
        client.send_limit(client_id, symbol, side, quantity, price)


def run(root, settings):
    rng = random.Random(settings["seed"])
    clients = []
    with ExitStack() as locks:
        for name in settings["sessions"]:
            transport = Transport(root, name)
            locks.enter_context(transport.lock_client())
            clients.append(FixClient(root, name, transport))
        try:
            while True:
                rng.shuffle(clients)
                for client in clients:
                    client.poll()
                    client.check_timeouts(settings.get("T", 10))
                    step(client, rng.choice(settings["instruments"]), settings, rng)
                time.sleep(settings.get("interval", .1))
        except KeyboardInterrupt:
            while any(client.pending for client in clients):
                for client in clients:
                    client.poll()
                time.sleep(.02)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run(Path(sys.argv[1]), json.loads(Path(sys.argv[2]).read_text()))

