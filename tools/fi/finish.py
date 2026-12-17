#!/usr/bin/env python3
"""Finish the FI dataset build after pipeline.py (repo copy for
the nightly GitHub Actions build):
1. Window-filter the fi-hsl subset to services active in
   [WIN_START, WIN_END] — the raw HSL planner file was 45.7 MB
   (422k trips across the feed's whole validity); the app only
   ever plans today/tomorrow. The window is computed from the
   RUN DATE (2 days back, 22 days ahead) so it can never expire
   the way the hand-built 2026-12-15..2027-01-06 window did.
2. Rebuild EVERY group with tools/build-index.mjs (the local
   original only rebuilt the groups that had changed by hand).
3. Rebuild dist/fi-stops.json from all groups' index files.
FI_HOME points at the scratch dir pipeline.py used.
"""
import csv, io, json, os, subprocess, sys, zipfile
from datetime import date, timedelta

BASE = os.environ.get('FI_HOME') or os.path.join(os.getcwd(), 'fi-work')
SUBSETS = os.path.join(BASE, 'subsets')
DIST = os.path.join(BASE, 'dist')
_TODAY = date.today()
WIN_START = _TODAY - timedelta(days=2)
WIN_END = _TODAY + timedelta(days=22)
BUILDER = os.environ.get('BUILD_INDEX') or os.path.normpath(os.path.join(
    os.path.dirname(os.path.abspath(__file__)), '..', '..', 'tools', 'build-index.mjs'))
GROUPS = ['fi-rail', 'fi-long', 'fi-hsl', 'fi-tre', 'fi-tku',
          'fi-north', 'fi-west', 'fi-east', 'fi-south', 'fi-aland']

def log(m):
    print(m, flush=True)

def read_csv(zf, name):
    if name not in zf.namelist():
        return [], []
    with zf.open(name) as f:
        rows = list(csv.DictReader(io.TextIOWrapper(f, encoding='utf-8-sig')))
    return rows, (list(rows[0].keys()) if rows else [])

def window_hsl():
    src = os.path.join(SUBSETS, 'fi-hsl.zip')
    zf = zipfile.ZipFile(src)
    days = [WIN_START + timedelta(days=i) for i in range((WIN_END - WIN_START).days + 1)]
    dayset = {d.strftime('%Y%m%d') for d in days}
    cal, cal_fields = read_csv(zf, 'calendar.txt')
    cd, cd_fields = read_csv(zf, 'calendar_dates.txt')
    active = set()
    wd = ['monday', 'tuesday', 'wednesday', 'thursday', 'friday', 'saturday', 'sunday']
    for row in cal:
        sid = row['service_id']
        start, end = row['start_date'], row['end_date']
        for d in days:
            ds = d.strftime('%Y%m%d')
            if start <= ds <= end and row[wd[d.weekday()]] == '1':
                active.add(sid)
                break
    added, removed = {}, {}
    for row in cd:
        if row['date'] not in dayset:
            continue
        (added if row['exception_type'] == '1' else removed).setdefault(row['service_id'], set()).add(row['date'])
    for sid, ds_ in added.items():
        if ds_ - removed.get(sid, set()):
            active.add(sid)
    for sid in list(active):
        # a calendar service whose every window day was removed is inactive
        base_days = set()
        for row in cal:
            if row['service_id'] == sid:
                for d in days:
                    ds = d.strftime('%Y%m%d')
                    if row['start_date'] <= ds <= row['end_date'] and row[wd[d.weekday()]] == '1':
                        base_days.add(ds)
        if not (base_days | added.get(sid, set())) - removed.get(sid, set()):
            active.discard(sid)
    trips, trip_fields = read_csv(zf, 'trips.txt')
    keep_trips = {t['trip_id'] for t in trips if t['service_id'] in active}
    keep_shapes = {t['shape_id'] for t in trips if t['trip_id'] in keep_trips and t.get('shape_id')}
    log(f'fi-hsl window: {len(active)} services, {len(keep_trips)}/{len(trips)} trips kept')
    # Shorten trip ids: the national feed's ids are 64-char hashes
    # and the planner format keys every trip by id — the keys alone
    # were ~17 MB of the file. Sequential ids (T1..Tn) are safe:
    # within GTFS, trip_id is referenced only by stop_times.txt.
    # kept_rows holds the surviving rows; keep_trips stays the OLD
    # id set for the stop_times pass below.
    kept_rows = [t for t in trips if t['trip_id'] in keep_trips]
    idmap = {}
    for t in kept_rows:
        idmap[t['trip_id']] = f"T{len(idmap) + 1}"
        t['trip_id'] = idmap[t['trip_id']]
    out = {}
    def dump(name, rows, fields):
        buf = io.StringIO()
        w = csv.DictWriter(buf, fieldnames=fields)
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, '') for k in fields})
        out[name] = buf.getvalue().encode('utf-8')
    dump('calendar.txt', [r for r in cal if r['service_id'] in active], cal_fields)
    dump('calendar_dates.txt', [r for r in cd if r['service_id'] in active and r['date'] in dayset], cd_fields)
    dump('trips.txt', kept_rows, trip_fields)
    # stop_times: stream
    st_buf = io.StringIO()
    keep_stops = set()
    with zf.open('stop_times.txt') as f:
        rdr = csv.reader(io.TextIOWrapper(f, encoding='utf-8-sig'))
        header = next(rdr)
        w = csv.writer(st_buf)
        w.writerow(header)
        ti, si = header.index('trip_id'), header.index('stop_id')
        for row in rdr:
            if row[ti] in keep_trips:
                row[ti] = idmap[row[ti]]
                w.writerow(row)
                keep_stops.add(row[si])
    out['stop_times.txt'] = st_buf.getvalue().encode('utf-8')
    stops, stop_fields = read_csv(zf, 'stops.txt')
    parents = {r['stop_id']: r.get('parent_station') for r in stops}
    for s in list(keep_stops):
        p = parents.get(s)
        if p:
            keep_stops.add(p)
    dump('stops.txt', [r for r in stops if r['stop_id'] in keep_stops], stop_fields)
    if 'shapes.txt' in zf.namelist():
        sh_buf = io.StringIO()
        with zf.open('shapes.txt') as f:
            rdr = csv.reader(io.TextIOWrapper(f, encoding='utf-8-sig'))
            header = next(rdr)
            w = csv.writer(sh_buf)
            w.writerow(header)
            shi = header.index('shape_id')
            for row in rdr:
                if row[shi] in keep_shapes:
                    w.writerow(row)
        out['shapes.txt'] = sh_buf.getvalue().encode('utf-8')
    for name in zf.namelist():
        if name not in out:
            out[name] = zf.read(name)
    zf.close()
    tmp = src + '.tmp'
    with zipfile.ZipFile(tmp, 'w', zipfile.ZIP_DEFLATED) as zo:
        for name, data in out.items():
            zo.writestr(name, data)
    os.replace(tmp, src)
    log(f'fi-hsl.zip windowed: {os.path.getsize(src):,} bytes')

def build(group, heap=None):
    env = dict(os.environ)
    cmd = ['node']
    if heap:
        cmd.append(f'--max-old-space-size={heap}')
    cmd += [BUILDER, group,
            '--zip', os.path.join(SUBSETS, group + '.zip'), '--out', DIST]
    log('building ' + group)
    r = subprocess.run(cmd, capture_output=True, text=True, env=env)
    if r.returncode != 0:
        log(r.stdout[-2000:])
        log(r.stderr[-2000:])
        raise SystemExit(f'builder failed for {group}')
    p = os.path.join(DIST, group + '-planner.json')
    log(f'{group}-planner.json: {os.path.getsize(p):,} bytes')

def stops_index():
    order = ['fi-rail', 'fi-long', 'fi-hsl', 'fi-tre', 'fi-tku', 'fi-north', 'fi-west', 'fi-east', 'fi-south', 'fi-aland']
    seen, rows = set(), []
    for g in order:
        d = json.load(open(os.path.join(DIST, g + '.json')))
        for s in d['stops']:
            if s['id'] in seen:
                continue
            seen.add(s['id'])
            rows.append([s['id'], s['name'], s['lat'], s['lon'], g])
    out = os.path.join(DIST, 'fi-stops.json')
    with open(out, 'w') as f:
        json.dump(rows, f, ensure_ascii=False, separators=(',', ':'))
    log(f'fi-stops.json: {len(rows)} stops, {os.path.getsize(out):,} bytes')

if __name__ == '__main__':
    log(f'HSL window: {WIN_START} .. {WIN_END}')
    window_hsl()
    for g in GROUPS:
        build(g, heap=5120 if g == 'fi-hsl' else None)
    stops_index()
    log('FINISH DONE')
