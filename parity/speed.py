"""The hudi-rs side of speed.mjs.  usage: python -I speed.py PATH ROWS TYPE"""
import json, sys, time
import pyarrow as pa
from hudi import HudiReadOptions, HudiTable

path, total, kind = sys.argv[1], int(sys.argv[2]), sys.argv[3]
START = 1735100000000
CITIES = ['amsterdam', 'berlin', 'chennai', 'dublin', 'edinburgh', 'fukuoka', 'geneva', 'hanoi', 'istanbul', 'jakarta']
SCHEMA = pa.schema([
    pa.field('id', pa.string(), False), pa.field('city', pa.string(), False), pa.field('rider', pa.string(), False), pa.field('driver', pa.string(), False),
    pa.field('fare', pa.float64(), False), pa.field('distance', pa.float64(), False), pa.field('passengers', pa.int32(), False), pa.field('ts', pa.int64(), False),
    pa.field('paid', pa.bool_(), False)])


def batch(numbers, later=0):
    numbers = list(numbers)
    return pa.record_batch([
        [f'trip-{n:09d}' for n in numbers], [CITIES[n % 10] for n in numbers], [f'rider-{n * 7919 % 100003}' for n in numbers],
        [f'driver-{n * 104729 % 10007}' for n in numbers], [n * 37 % 10000 / 100 + later for n in numbers], [n * 31 % 5000 / 10 for n in numbers],
        pa.array([n % 5 + 1 for n in numbers], pa.int32()), [START + n + later for n in numbers], [n % 3 > 0 for n in numbers]], schema=SCHEMA)


def read(**options):
    table = HudiTable(path)
    return table.read(HudiReadOptions(**options)) if options else table.read()


results = {}


def timed(name, run, times=3):
    best = float('inf')
    for _ in range(times):
        start = time.perf_counter()
        run()
        best = min(best, time.perf_counter() - start)
    results[name] = round(best * 1000)


rows = batch(range(total))
timed('append all rows', lambda: HudiTable(path).append([rows]), 1)
timed('read all rows as columns', read)
timed('read all rows as objects', lambda: [part.to_pylist() for part in read()], 2)
timed('read 2 of 9 columns', lambda: read(projection=['city', 'fare']))
timed('read 1 row in 1,000 by a filter', lambda: read(filters=[('ts', '>=', str(START + total // 2)), ('ts', '<', str(START + total // 2 + total // 1000))]))
changes = batch(range(3, total, 10), 5)
timed('upsert 10% of the rows', lambda: HudiTable(path).upsert([changes]), 1)
timed('read all rows as columns after it', read)
if kind == 'merge-on-read':
    timed('compact', lambda: HudiTable(path).compact(), 1)
timed('delete 1% of the rows by key', lambda: HudiTable(path).delete_records([changes.slice(0, total // 100)]), 1)
print(json.dumps(results))
