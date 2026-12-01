"""
GridPulse producer: AEMO NEMWeb DispatchIS 5-minute reports -> Fabric Eventstream.

Modes
  backfill : replay the last N hours (NEMWeb keeps a ~2 day rolling window)
  live     : poll every 60s and send only intervals not seen before

Examples
  python producer.py --mode backfill --hours 1 --dry-run     # parse only, print events
  python producer.py --mode backfill --hours 48              # replay 2 days
  python producer.py --mode live                             # keep running (Ctrl+C to stop)
  python producer.py --mode live --faults --fault-rate 0.03  # inject production-style errors
"""
import argparse
import csv
import io
import json
import logging
import os
import random
import re
import time
import uuid
import zipfile
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import requests

try:  # not needed for --dry-run
    from azure.eventhub import EventData, EventHubProducerClient
    from dotenv import load_dotenv
except ImportError:
    EventData = EventHubProducerClient = load_dotenv = None

# Event Hubs closes connections idle for ~4 minutes; the SDK reconnects on its own, but logs a scary warning.
logging.getLogger("azure").setLevel(logging.ERROR)

BASE = "https://nemweb.com.au/Reports/CURRENT/DispatchIS_Reports/"  # HTTPS + case-sensitive
FILE_RE = re.compile(r"PUBLIC_DISPATCHIS_\d{12}_\d+\.zip")
# NEM time is fixed UTC+10 with NO daylight saving. Brisbane has the same rule.
NEM_TZ = ZoneInfo("Australia/Brisbane")
STATE_FILE = "state.json"
FAULT_LOG = "injected_faults.jsonl"
HEADERS = {"User-Agent": "gridpulse-portfolio-project/0.1"}


# ---------- fetching ----------
def list_files(session):
    r = session.get(BASE, headers=HEADERS, timeout=30)
    r.raise_for_status()
    return sorted(set(FILE_RE.findall(r.text)))  # timestamp is first, so name sort = time sort


def download_csv(session, name):
    r = session.get(BASE + name, headers=HEADERS, timeout=60)
    r.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(r.content)) as z:
        member = z.namelist()[0]
        return z.read(member).decode("utf-8", errors="replace")


# ---------- parsing ----------
def parse_dispatchis(csv_text):
    """Rows: C=comment, I=table header (cols start at index 4), D=data row.
    Returns {"PRICE": {(settlement, region): rec}, "REGIONSUM": {...}}."""
    headers, tables = {}, {"PRICE": {}, "REGIONSUM": {}}
    for row in csv.reader(io.StringIO(csv_text)):
        if not row:
            continue
        kind = row[0]
        if kind == "I":
            headers[(row[1], row[2])] = row[4:]
        elif kind == "D" and row[2] in tables and (row[1], row[2]) in headers:
            rec = dict(zip(headers[(row[1], row[2])], row[4:]))
            if rec.get("INTERVENTION") != "0":  # keep the pricing run only
                continue
            tables[row[2]][(rec["SETTLEMENTDATE"], rec["REGIONID"])] = rec
    return tables


def f(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def build_events(tables, source_file):
    now = datetime.now(timezone.utc).isoformat()
    events = []
    for (sd, region), p in tables["PRICE"].items():
        r = tables["REGIONSUM"].get((sd, region), {})
        ts_nem = datetime.strptime(sd, "%Y/%m/%d %H:%M:%S").replace(tzinfo=NEM_TZ)
        ts_utc = ts_nem.astimezone(timezone.utc).isoformat()
        events.append({
            "event_key": f"{region}|{ts_utc}",          # natural key, used later for dedupe
            "region_id": region,
            "settlement_time_nem": sd,                   # interval END, NEM time (UTC+10)
            "settlement_time_utc": ts_utc,
            "run_no": int(p["RUNNO"]),
            "rrp": f(p["RRP"]),                          # spot price $/MWh (can be negative)
            "price_status": p["PRICE_STATUS"],           # FIRM / not firm
            "total_demand": f(r.get("TOTALDEMAND")),
            "available_generation": f(r.get("AVAILABLEGENERATION")),
            "dispatchable_generation": f(r.get("DISPATCHABLEGENERATION")),
            "net_interchange": f(r.get("NETINTERCHANGE")),
            "demand_and_nonsched_gen": f(r.get("DEMAND_AND_NONSCHEDGEN")),
            "intermittent_generation": f(r.get("TOTALINTERMITTENTGENERATION")),
            "source_file": source_file,
            "ingest_time_utc": now,
        })
    return events


# ---------- fault injection (ground truth is logged for later data-quality tests) ----------
class Faults:
    def __init__(self, rate):
        self.rate, self.held = rate, []  # held = [(release_countdown, event)]

    def _log(self, kind, ev):
        with open(FAULT_LOG, "a") as fh:
            fh.write(json.dumps({"fault": kind, "event_key": ev["event_key"]}) + "\n")

    def apply(self, events):
        # release previously held (late) events once their countdown ends
        out, still = [], []
        for n, ev in self.held:
            if n <= 1:
                out.append(ev)
            else:
                still.append((n - 1, ev))
        self.held = still
        for ev in events:
            if random.random() >= self.rate:
                out.append(ev)
                continue
            kind = random.choice(["duplicate", "late", "null_demand",
                                  "schema_drift", "bad_price", "bad_type"])
            self._log(kind, ev)
            ev = dict(ev)
            if kind == "duplicate":
                out += [ev, dict(ev)]
            elif kind == "late":
                self.held.append((random.randint(3, 10), ev))  # arrives 3-10 batches later
            elif kind == "null_demand":
                ev["total_demand"] = None
                out.append(ev)
            elif kind == "schema_drift":
                ev["price"] = ev.pop("rrp")                    # upstream renamed a field
                out.append(ev)
            elif kind == "bad_price":
                ev["rrp"] = 999999.0                            # implausible spike
                out.append(ev)
            elif kind == "bad_type":
                ev["total_demand"] = "N/A"
                out.append(ev)
        return out


# ---------- sending ----------
def make_client():
    return EventHubProducerClient.from_connection_string(
        os.environ["EVENTHUB_CONN_STR"], eventhub_name=os.getenv("EVENTHUB_NAME") or None)


def send(client, events):
    if not events:
        return
    batch = client.create_batch()
    for ev in events:
        data = EventData(json.dumps(ev))
        try:
            batch.add(data)
        except ValueError:  # batch full
            client.send_batch(batch)
            batch = client.create_batch()
            batch.add(data)
    client.send_batch(batch)


def process_file(session, name, client, faults, dry_run):
    tables = parse_dispatchis(download_csv(session, name))
    events = build_events(tables, name)
    if faults:
        events = faults.apply(events)
    if dry_run:
        for ev in events:
            print(json.dumps(ev))
    elif client is not None:
        send(client, events)  # backfill: steady traffic, one long-lived connection
    else:
        with make_client() as c:  # live: files arrive every ~5 min, so use a short-lived connection
            send(c, events)
    print(f"{name}: {len(events)} events {'(dry run)' if dry_run else 'sent'}", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["backfill", "live"], required=True)
    ap.add_argument("--hours", type=int, default=24, help="backfill window")
    ap.add_argument("--faults", action="store_true")
    ap.add_argument("--fault-rate", type=float, default=0.03)
    ap.add_argument("--dry-run", action="store_true", help="parse and print, do not send")
    args = ap.parse_args()

    client = None
    if not args.dry_run:
        if EventHubProducerClient is None:
            raise SystemExit("pip install azure-eventhub python-dotenv")
        load_dotenv()
        os.environ["EVENTHUB_CONN_STR"]  # fail early if the .env value is missing
        if args.mode == "backfill":
            client = make_client()

    faults = Faults(args.fault_rate) if args.faults else None
    session = requests.Session()

    try:
        if args.mode == "backfill":
            for name in list_files(session)[-(args.hours * 12):]:  # 12 files per hour
                process_file(session, name, client, faults, args.dry_run)
                time.sleep(0.3)  # be polite to NEMWeb
        else:
            last = None
            if os.path.exists(STATE_FILE):
                last = json.load(open(STATE_FILE)).get("last_file")
            while True:
                try:
                    names = list_files(session)
                    new = [n for n in names if last is None or n > last]
                    if last is None:
                        new = new[-1:]  # first run: start from the latest file only
                    for name in new:
                        process_file(session, name, client, faults, args.dry_run)
                        last = name
                        json.dump({"last_file": last}, open(STATE_FILE, "w"))
                except requests.RequestException as e:
                    print("network error, will retry:", e, flush=True)
                time.sleep(60)
    except KeyboardInterrupt:
        print("stopped")
    finally:
        if client:
            client.close()


if __name__ == "__main__":
    main()