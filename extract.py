#!/usr/bin/env python3
"""Cut the departures of a few stops out of the gtfs.de timetable (Germany, local transport).

Writes board.json: for each platform of the stops below, every departure of the chosen lines
in the next DAYS days, with its gtfs.de trip_id (to match the real-time stream), the line,
the destination and whether the trip still passes Bremen Hauptbahnhof after this stop.

Data: gtfs.de (DELFI e.V.), CC BY-SA 4.0. Runs in GitHub Actions, see .github/workflows/update.yml.
"""
import csv, io, json, sys, urllib.request, zipfile, datetime as dt
from zoneinfo import ZoneInfo

ZIP_URL = "https://download.gtfs.de/germany/nv_free/latest.zip"
STOPS = [  # parent station name in stops.txt, lines to keep
    {"name": "Dobbenweg", "station": "Bremen Dobbenweg", "lines": ["25", "25X", "N5"]},
    {"name": "Parkstraße", "station": "Bremen Parkstraße", "lines": ["1", "4", "6E", "N1", "N4"]},
]
VIA = "Bremen Hauptbahnhof"  # a stop name; trips that pass it after our stop get via=1
DAYS = 3
TZ = ZoneInfo("Europe/Berlin")


def rows(z, name):
    with z.open(name) as f:
        yield from csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig", newline=""))


def main(path):
    z = zipfile.ZipFile(path)
    names = set(z.namelist())

    # stops: our platforms (children of the stations) and all names (for destinations)
    stop_name, platforms, via_ids = {}, {}, set()
    stations = {}
    for r in rows(z, "stops.txt"):
        stop_name[r["stop_id"]] = r["stop_name"]
        for i, s in enumerate(STOPS):
            if r["stop_name"] == s["station"] and r.get("location_type", "") == "1":
                stations[r["stop_id"]] = i
    for r in rows(z, "stops.txt"):
        p = r.get("parent_station", "")
        if p in stations:
            platforms[r["stop_id"]] = stations[p]
        if r["stop_name"].startswith(VIA) or stop_name.get(p, "").startswith(VIA):
            via_ids.add(r["stop_id"])
    for sid, i in stations.items():  # a station without platforms is its own platform
        if i not in platforms.values():
            platforms[sid] = i
    if not platforms:
        sys.exit("no platforms found for " + ", ".join(s["station"] for s in STOPS))

    # routes of our lines
    route_line = {}
    want_lines = {l for s in STOPS for l in s["lines"]}
    for r in rows(z, "routes.txt"):
        if r.get("route_short_name") in want_lines:
            route_line[r["route_id"]] = r["route_short_name"]

    trip_route, trip_service = {}, {}
    for r in rows(z, "trips.txt"):
        if r["route_id"] in route_line:
            trip_route[r["trip_id"]] = r["route_id"]
            trip_service[r["trip_id"]] = r["service_id"]

    # stop_times: one pass, rows of a trip come together (fallback: runs are merged)
    seqs = {}  # trip_id -> list of (seq, stop_id, departure)
    with z.open("stop_times.txt") as f:
        t = io.TextIOWrapper(f, encoding="utf-8-sig", newline="")
        head = next(csv.reader([t.readline()]))
        it, isq, ist, idp, iar = (head.index(c) for c in ("trip_id", "stop_sequence", "stop_id", "departure_time", "arrival_time"))
        for line in t:
            c = line.rstrip("\r\n").split(",")
            if '"' in line:
                c = next(csv.reader([line]))
            tid = c[it]
            if tid in trip_route:
                seqs.setdefault(tid, []).append((int(c[isq]), c[ist], c[idp] or c[iar]))

    # services: dates in the next DAYS days
    today = dt.datetime.now(TZ).date()
    dates = [today + dt.timedelta(days=d) for d in range(-1, DAYS)]  # yesterday too: trips after midnight
    active = {}  # service_id -> set of dates
    if "calendar.txt" in names:
        wd = ["monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"]
        for r in rows(z, "calendar.txt"):
            a = dt.datetime.strptime(r["start_date"], "%Y%m%d").date()
            b = dt.datetime.strptime(r["end_date"], "%Y%m%d").date()
            for d in dates:
                if a <= d <= b and r[wd[d.weekday()]] == "1":
                    active.setdefault(r["service_id"], set()).add(d)
    if "calendar_dates.txt" in names:
        for r in rows(z, "calendar_dates.txt"):
            d = dt.datetime.strptime(r["date"], "%Y%m%d").date()
            if d in dates:
                s = active.setdefault(r["service_id"], set())
                (s.add if r["exception_type"] == "1" else s.discard)(d)

    def epoch(day, hms):
        h, m, s = (int(x) for x in hms.split(":"))
        noon = dt.datetime(day.year, day.month, day.day, 12, tzinfo=TZ)  # GTFS: times count from noon minus 12 h
        return int((noon - dt.timedelta(hours=12)).timestamp()) + h * 3600 + m * 60 + s

    now = int(dt.datetime.now(TZ).timestamp())
    deps = []
    for tid, st in seqs.items():
        st.sort()
        line = route_line[trip_route[tid]]
        dest = stop_name.get(st[-1][1], "")
        for k, (seq, sid, dep) in enumerate(st):
            if sid not in platforms or not dep or k == len(st) - 1:
                continue
            i = platforms[sid]
            if line not in STOPS[i]["lines"]:
                continue
            via = int(any(x[1] in via_ids for x in st[k + 1:]))
            for d in active.get(trip_service[tid], ()):
                e = epoch(d, dep)
                if now - 3600 <= e <= now + DAYS * 86400:
                    deps.append([i, sid, e, tid, line, dest, via])
    deps.sort(key=lambda x: (x[0], x[2]))
    out = {
        "generated": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "source": "gtfs.de / DELFI e.V., CC BY-SA 4.0",
        "stops": [{"name": s["name"], "lines": s["lines"], "platforms": sorted(p for p, i in platforms.items() if i == n)} for n, s in enumerate(STOPS)],
        "deps": deps,
    }
    with open("board.json", "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
    print("platforms", {p: STOPS[i]["name"] for p, i in platforms.items()}, "departures", len(deps), "via Hbf", sum(d[6] for d in deps))


if __name__ == "__main__":
    if len(sys.argv) > 1:
        main(sys.argv[1])
    else:
        req = urllib.request.Request(ZIP_URL, headers={"User-Agent": "bremen-abfahrten (GitHub Actions)"})
        with urllib.request.urlopen(req) as r, open("gtfs.zip", "wb") as f:
            while chunk := r.read(1 << 20):
                f.write(chunk)
        main("gtfs.zip")
