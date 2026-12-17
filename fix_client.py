import json
import logging
from datetime import datetime, timezone

from fix_codec import decode, encode, fix_time


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def age(timestamp):
    return (datetime.now(timezone.utc) - datetime.fromisoformat(timestamp)).total_seconds()


class FixClient:
    def __init__(self, root, name, transport):
        self.root = root
        self.name = name
        self.transport = transport
        self.next_request = 1
        self.next_answer = 1
        self.orders = {}
        self.aliases = {}
        self.pending = {}
        self.exec_ids = set()

    def quote(self, symbol):
        return json.loads((self.root / "marketdata" / f"{symbol}.json").read_bytes())

    def send(self, kind, fields, order):
        timestamp = fix_time(utc_now())
        number = self.next_request
        raw = encode(kind, self.name, "EXCH", number, timestamp, [*fields, (60, timestamp)])
        self.transport.publish_request(number, raw)
        self.next_request += 1
        order["pending"] = kind
        order["request_number"] = number
        self.pending[number] = order
        order["sent_at"] = utc_now()
        order["warned"] = False

    def send_limit(self, client_id, symbol, side, quantity, price):
        self.new_order(client_id, symbol, side, quantity, [(40, 2), (44, price), (59, 0)])

    def send_market(self, client_id, symbol, side, quantity):
        self.new_order(client_id, symbol, side, quantity, [(40, 1), (59, 3)])

    def new_order(self, client_id, symbol, side, quantity, terms):
        order = dict(current=client_id, symbol=symbol, side=side, qty=quantity, price=None,
                     created=utc_now(), acknowledged=None, finished=False, reports=[])
        self.orders[client_id] = self.aliases[client_id] = order
        fields = [(11, client_id), (55, symbol), (54, side), (38, quantity)]
        self.send("D", fields + terms, order)

    def cancel_order(self, order):
        self.change_order("F", order, [])

    def replace_order(self, order, price):
        self.change_order("G", order, [(38, order["qty"]), (40, 2), (44, price)])

    def change_order(self, kind, order, terms):
        if order["pending"] or order["finished"]:
            return
        client_id = f"{self.name}-{self.next_request}"
        self.aliases[client_id] = order
        fields = [(41, order["current"]), (11, client_id),
                  (55, order["symbol"]), (54, order["side"])]
        self.send(kind, fields + terms, order)

    def poll(self):
        for number, raw in self.transport.answers(self.next_answer):
            seq, fields = decode(raw)
            report = dict(fields)
            if (seq != self.next_answer or seq != number or report.get("49") != "EXCH"
                    or report.get("56") != self.name or report["35"] not in ("3", "8", "9")
                    or len(fields) != len(report)):
                raise ValueError(f"Unexpected exchange answer {number} for {self.name}")
            self.handle_report(report)
            self.next_answer += 1

    def handle_report(self, report):
        kind = report["35"]
        event = report.get("150")
        if kind == "8":
            if report["17"] in self.exec_ids:
                return
            self.exec_ids.add(report["17"])

        if kind == "3":
            order = self.pending[int(report["45"])]
        else:
            order = self.aliases[report["11"]]
        order["reports"].append(report)
        direct_answer = (kind in ("3", "9") or event in ("0", "5", "8")
                         or (event == "4" and "41" in report))
        if direct_answer:
            if kind == "3" and order["pending"] == "D":
                order["finished"] = True
            del self.pending[order["request_number"]]
            order["pending"] = None
        if kind in ("3", "9") or event == "8":
            log = logging.info if report.get("58") == "already_finished" else logging.error
            log("%s: %s", self.name, report.get("58"))
        if event in ("0", "5"):
            order.update(current=report["11"], price=report.get("44"), acknowledged=utc_now())
        if kind == "8" and report["39"] in ("2", "4", "8"):
            order["finished"] = True

    def check_timeouts(self, seconds):
        for number, order in self.pending.items():
            if not order["warned"] and age(order["sent_at"]) >= seconds:
                logging.error("No answer to %s request %s", self.name, number)
                order["warned"] = True
