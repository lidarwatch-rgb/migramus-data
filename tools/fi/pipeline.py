#!/usr/bin/env python3
"""Migrabot FI GTFS subsetting pipeline (repo copy for the nightly
GitHub Actions build; FI_HOME points at the scratch dir holding
finland_gtfs.zip + aland_gtfs.zip).

Classifies every route of the Finnish national GTFS into dataset
groups and writes one subset GTFS zip per group, plus fi-aland from
the separate Åland feed. Streaming throughout: stop_times.txt
(2.58 GB) is read in two raw-line passes, never loaded whole.
"""
import zipfile, csv, io, os, sys, json, time
from collections import defaultdict

BASE = os.environ.get('FI_HOME') or os.path.join(os.getcwd(), 'fi-work')
WORK = os.path.join(BASE, 'work')
SUBSETS = os.path.join(BASE, 'subsets')
os.makedirs(WORK, exist_ok=True)
os.makedirs(SUBSETS, exist_ok=True)

GROUPS = ['fi-rail', 'fi-hsl', 'fi-tre', 'fi-tku', 'fi-long',
          'fi-north', 'fi-west', 'fi-east', 'fi-south', 'fi-aland']
GIDX = {g: i for i, g in enumerate(GROUPS)}

t0 = time.time()
def log(msg):
    print(f'[{time.time()-t0:7.1f}s] {msg}', flush=True)

zf = zipfile.ZipFile(os.path.join(BASE, 'finland_gtfs.zip'))

def text_rows(name):
    f = zf.open(name)
    return csv.DictReader(io.TextIOWrapper(f, encoding='utf-8-sig', newline=''))

# ---------- load agencies, routes, stops ----------
agencies = {}          # agency_id -> row dict
for r in text_rows('agency.txt'):
    agencies[r['agency_id']] = r
log(f'agencies: {len(agencies)}')

routes = {}             # route_id -> (agency_id, route_type str)
for r in text_rows('routes.txt'):
    routes[r['route_id']] = (r['agency_id'], (r.get('route_type') or '').strip())
log(f'routes: {len(routes)}')

stop_lat, stop_lon, stop_parent = {}, {}, {}
for r in text_rows('stops.txt'):
    sid = r['stop_id']
    try:
        stop_lat[sid] = float(r['stop_lat']); stop_lon[sid] = float(r['stop_lon'])
    except (TypeError, ValueError):
        stop_lat[sid] = None; stop_lon[sid] = None
    stop_parent[sid] = r.get('parent_station') or ''
log(f'stops: {len(stop_lat)}')

# ---------- trips: trip_id -> route_id ----------
trip_route = {}
route_trips = defaultdict(int)
f = zf.open('trips.txt')
trip_rows_raw = []      # keep raw csv rows for subsetting later (608k rows OK)
rdr = csv.reader(io.TextIOWrapper(f, encoding='utf-8-sig', newline=''))
trip_header = next(rdr)
ti = {c: i for i, c in enumerate(trip_header)}
for row in rdr:
    trip_route[row[ti['trip_id']]] = row[ti['route_id']]
    route_trips[row[ti['route_id']]] += 1
    trip_rows_raw.append(row)
log(f'trips: {len(trip_route)}')

# ---------- pass A over stop_times: per-agency lat span + stop sets ----------
agency_span = {}        # agency_id -> [minlat, maxlat]
agency_stops = defaultdict(set)
agency_of_route = {rid: a for rid, (a, _t) in routes.items()}
trip_agency = {}
for tid, rid in trip_route.items():
    trip_agency[tid] = agency_of_route.get(rid)
n = 0
f = zf.open('stop_times.txt')
header = f.readline()   # bytes header
for raw in f:
    parts = raw.rstrip(b'\r\n').split(b',')
    if len(parts) < 5:
        continue
    sid = parts[3].decode('utf-8', 'replace')
    tid = parts[-2].decode('utf-8', 'replace')
    aid = trip_agency.get(tid)
    if aid is None:
        continue
    n += 1
    agency_stops[aid].add(sid)
    la = stop_lat.get(sid)
    if la is not None:
        sp = agency_span.get(aid)
        if sp is None:
            agency_span[aid] = [la, la]
        else:
            if la < sp[0]: sp[0] = la
            if la > sp[1]: sp[1] = la
log(f'pass A stop_times rows matched: {n}')

# ---------- classification ----------
def is_rail(rtype):
    if rtype == '2':
        return True
    try:
        v = int(rtype)
    except ValueError:
        return False
    # Extended GTFS railway-service subclasses 100-109 (VR uses 102
    # long-distance and 109 suburban). 110 = rail replacement BUS, out.
    return 100 <= v <= 109

def agency_fixed_group(aid):
    name = (agencies.get(aid, {}).get('agency_name') or '')
    low = name.lower()
    if 'helsingin seudun liikenne' in low or low.strip() == 'hsl':
        return 'fi-hsl'
    if low.startswith('nysse'):
        return 'fi-tre'
    if 'föli' in low:
        return 'fi-tku'
    return None

agency_group = {}
agency_note = {}
for aid in agencies:
    fg = agency_fixed_group(aid)
    if fg:
        agency_group[aid] = fg; agency_note[aid] = 'name rule'
        continue
    sp = agency_span.get(aid)
    stops = agency_stops.get(aid, set())
    if sp is not None and (sp[1] - sp[0]) > 3.0:
        agency_group[aid] = 'fi-long'
        agency_note[aid] = f'lat span {sp[1]-sp[0]:.2f} > 3'
        continue
    if stops:
        lats = [stop_lat[s] for s in stops if stop_lat.get(s) is not None]
        lons = [stop_lon[s] for s in stops if stop_lon.get(s) is not None]
        if lats:
            clat = sum(lats) / len(lats); clon = sum(lons) / len(lons)
            if clat >= 64.0: g = 'fi-north'
            elif clon < 23.5: g = 'fi-west'
            elif clon >= 26.5: g = 'fi-east'
            else: g = 'fi-south'
            agency_group[aid] = g
            agency_note[aid] = f'centroid {clat:.2f},{clon:.2f}'
            continue
    agency_group[aid] = 'fi-south'
    agency_note[aid] = 'no stop_times data (no trips?) -> default fi-south'

def is_ferry(rtype):
    if rtype == '4':
        return True
    try:
        v = int(rtype)
    except ValueError:
        return False
    return 1200 <= v <= 1299

route_group = {}
for rid, (aid, rtype) in routes.items():
    if is_rail(rtype):
        route_group[rid] = 'fi-rail'
    elif is_ferry(rtype):
        # Ferries always ride in the nationwide layer (fix after the
        # first build: Tallink/Viking span longitude, not latitude,
        # so the agency lat-span rule missed them and Baltic
        # crossings out of Helsinki could never be planned).
        route_group[rid] = 'fi-long'
    else:
        route_group[rid] = agency_group.get(aid, 'fi-south')
log('classification done')
for g in GROUPS[:-1]:
    cnt = sum(1 for v in route_group.values() if v == g)
    log(f'  {g}: {cnt} routes')

with open(os.path.join(BASE, 'classification.json'), 'w', encoding='utf-8') as fh:
    json.dump({
        'agency_group': agency_group,
        'agency_note': agency_note,
        'agency_span': {k: v for k, v in agency_span.items()},
        'route_group': route_group,
    }, fh, ensure_ascii=False, indent=1)

# ---------- per-group accumulators from trips ----------
group_services = defaultdict(set)
group_shapes = defaultdict(set)
group_routes = defaultdict(list)
for rid, g in route_group.items():
    group_routes[g].append(rid)
si, shi = ti['service_id'], ti['shape_id']
for row in trip_rows_raw:
    g = route_group.get(row[ti['route_id']])
    if g is None: continue
    group_services[g].add(row[si])
    if row[shi]:
        group_shapes[g].add(row[shi])

# ---------- pass B over stop_times: bucket rows per group ----------
trip_group = {}
for tid, rid in trip_route.items():
    g = route_group.get(rid)
    if g is not None:
        trip_group[tid] = g
group_stop_ids = defaultdict(set)
wdir = {}
handles = {}
for g in GROUPS[:-1]:
    d = os.path.join(WORK, g)
    os.makedirs(d, exist_ok=True)
    wdir[g] = d
    handles[g] = open(os.path.join(d, 'stop_times.txt'), 'wb')
    handles[g].write(header)
n = 0; missed = 0
f = zf.open('stop_times.txt')
f.readline()
for raw in f:
    parts = raw.rstrip(b'\r\n').split(b',')
    if len(parts) < 5:
        continue
    tid = parts[-2].decode('utf-8', 'replace')
    g = trip_group.get(tid)
    if g is None:
        missed += 1
        continue
    handles[g].write(raw if raw.endswith(b'\n') else raw + b'\n')
    group_stop_ids[g].add(parts[3].decode('utf-8', 'replace'))
    n += 1
for h in handles.values():
    h.close()
log(f'pass B stop_times rows written: {n}, missed (unknown trip): {missed}')

# ---------- shapes pass (bucket by shape_id) ----------
all_group_shapes = {}
for g, ss in group_shapes.items():
    for s in ss:
        all_group_shapes.setdefault(s, []).append(g)
shapes_present = 'shapes.txt' in zf.namelist()
if shapes_present:
    shandles = {g: open(os.path.join(wdir[g], 'shapes.txt'), 'wb') for g in GROUPS[:-1]}
    f = zf.open('shapes.txt')
    sheader = f.readline()
    for h in shandles.values():
        h.write(sheader)
    for raw in f:
        sid = raw.split(b',', 1)[0].decode('utf-8', 'replace')
        for g in all_group_shapes.get(sid, ()):  # a shape is per-trip; one group in practice
            shandles[g].write(raw if raw.endswith(b'\n') else raw + b'\n')
    for h in shandles.values():
        h.close()
    log('shapes pass done')

# ---------- write the small files per group ----------
def write_csv_subset(name, keep):
    """Stream one feed file, write rows passing keep(row) per group."""
    f = zf.open(name)
    rdr = csv.reader(io.TextIOWrapper(f, encoding='utf-8-sig', newline=''))
    hdr = next(rdr)
    writers, files = {}, {}
    for g in GROUPS[:-1]:
        fh = open(os.path.join(wdir[g], name), 'w', encoding='utf-8', newline='')
        w = csv.writer(fh)
        w.writerow(hdr)
        writers[g] = w; files[g] = fh
    for row in rdr:
        d = dict(zip(hdr, row))
        for g in keep(d):
            writers[g].writerow(row)
    for fh in files.values():
        fh.close()

# agency.txt + routes.txt (raw rows from memory where possible)
for g in GROUPS[:-1]:
    aids = {aid for aid, gg in agency_group.items() if False}  # placeholder
# agency.txt: agencies owning at least one route of the group, plus
# fixed-group agencies with no routes (kept for completeness).
group_agencies = defaultdict(set)
for rid, g in route_group.items():
    group_agencies[g].add(routes[rid][0])
for aid, g in agency_group.items():
    if g in ('fi-hsl', 'fi-tre', 'fi-tku') and route_trips.get(aid, 0) == 0:
        pass  # only add if it owns routes; handled above
f = zf.open('agency.txt')
rdr = csv.reader(io.TextIOWrapper(f, encoding='utf-8-sig', newline=''))
hdr = next(rdr); ai = hdr.index('agency_id')
agency_rows = list(rdr)
for g in GROUPS[:-1]:
    with open(os.path.join(wdir[g], 'agency.txt'), 'w', encoding='utf-8', newline='') as fh:
        w = csv.writer(fh); w.writerow(hdr)
        for row in agency_rows:
            if row[ai] in group_agencies[g]:
                w.writerow(row)
log('agency.txt written')

# routes.txt: re-read raw and filter
f = zf.open('routes.txt')
rdr = csv.reader(io.TextIOWrapper(f, encoding='utf-8-sig', newline=''))
hdr = next(rdr); ri = hdr.index('route_id')
route_rows = list(rdr)
for g in GROUPS[:-1]:
    with open(os.path.join(wdir[g], 'routes.txt'), 'w', encoding='utf-8', newline='') as fh:
        w = csv.writer(fh); w.writerow(hdr)
        for row in route_rows:
            if route_group.get(row[ri]) == g:
                w.writerow(row)
log('routes.txt written')

# trips.txt from memory rows
for g in GROUPS[:-1]:
    with open(os.path.join(wdir[g], 'trips.txt'), 'w', encoding='utf-8', newline='') as fh:
        w = csv.writer(fh); w.writerow(trip_header)
        for row in trip_rows_raw:
            if route_group.get(row[ti['route_id']]) == g:
                w.writerow(row)
log('trips.txt written')

# stops.txt: referenced stops + parent-station closure
f = zf.open('stops.txt')
rdr = csv.reader(io.TextIOWrapper(f, encoding='utf-8-sig', newline=''))
hdr = next(rdr); sti = hdr.index('stop_id'); psi = hdr.index('parent_station')
stop_rows = {row[sti]: row for row in rdr}
for g in GROUPS[:-1]:
    want = set(group_stop_ids[g])
    frontier = list(want)
    while frontier:
        nxt = []
        for sid in frontier:
            p = stop_parent.get(sid)
            if p and p not in want:
                want.add(p); nxt.append(p)
        frontier = nxt
    group_stop_ids[g] = want
    with open(os.path.join(wdir[g], 'stops.txt'), 'w', encoding='utf-8', newline='') as fh:
        w = csv.writer(fh); w.writerow(hdr)
        for sid, row in stop_rows.items():
            if sid in want:
                w.writerow(row)
log('stops.txt written')

# calendar.txt + calendar_dates.txt filtered by group services
names = set(zf.namelist())
for fname in ['calendar.txt', 'calendar_dates.txt']:
    if fname not in names:
        continue
    f = zf.open(fname)
    rdr = csv.reader(io.TextIOWrapper(f, encoding='utf-8-sig', newline=''))
    hdr = next(rdr); svi = hdr.index('service_id')
    writers, files = {}, {}
    for g in GROUPS[:-1]:
        fh = open(os.path.join(wdir[g], fname), 'w', encoding='utf-8', newline='')
        w = csv.writer(fh); w.writerow(hdr)
        writers[g] = w; files[g] = fh
    for row in rdr:
        svc = row[svi]
        for g in GROUPS[:-1]:
            if svc in group_services[g]:
                writers[g].writerow(row)
    for fh in files.values():
        fh.close()
    log(f'{fname} written')

# copy-as-is extras
for extra in ['feed_info.txt', 'translations.txt', 'fare_attributes.txt',
              'fare_rules.txt', 'rider_categories.txt', 'transfers.txt',
              'areas.txt', 'stop_areas.txt']:
    if extra in names:
        data = zf.read(extra)
        for g in GROUPS[:-1]:
            with open(os.path.join(wdir[g], extra), 'wb') as fh:
                fh.write(data)
        log(f'{extra} copied as-is ({len(data)} bytes)')

# ---------- zip the subsets ----------
for g in GROUPS[:-1]:
    zpath = os.path.join(SUBSETS, g + '.zip')
    with zipfile.ZipFile(zpath, 'w', zipfile.ZIP_DEFLATED) as out:
        for fn in sorted(os.listdir(wdir[g])):
            out.write(os.path.join(wdir[g], fn), fn)
    log(f'{g}.zip: {os.path.getsize(zpath):,} bytes, stops={len(group_stop_ids[g])}')

# Åland: whole feed as its own subset, byte copy
import shutil
shutil.copyfile(os.path.join(BASE, 'aland_gtfs.zip'), os.path.join(SUBSETS, 'fi-aland.zip'))
log('fi-aland.zip copied from the Åland feed as-is')
log('PIPELINE DONE')
