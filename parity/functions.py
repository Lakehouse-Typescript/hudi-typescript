"""Asks Spark what the functions of filters and expression indexes make of many values.  usage: python -I functions.py > ../test/fixtures/functions.json"""
import json, os, random, sys
os.environ['TZ'] = 'UTC'
from pyspark.sql import SparkSession

spark = SparkSession.builder.master('local[2]').config('spark.ui.enabled', 'false').config('spark.sql.shuffle.partitions', '1')\
    .config('spark.sql.legacy.timeParserPolicy', 'CORRECTED').getOrCreate()
spark.sparkContext.setLogLevel('OFF')
random.seed(7)

DAY = 86_400_000_000
WORDS = ['', ' ', 'a', 'Paris', '  Oslo  ', 'straße', 'ÉCOLE', 'İstanbul', 'x\ty', 'line\nbreak', 'line\r\n', 'a.b-c_d', '😀 smile 😀', 'abcabc', '2024', 'foo123bar45', '$1 \\ {x}', 'ΣΑΣ', '\u00a0nbsp\u00a0', 'a\u2028b', 'x\x0by']
TIMES = [
    '2024-02-29', '2023-02-29', '2024-1-5', ' 2024-01-05 ', '2024', '2024-06', '1969-12-31 23:59:59.999999', '2024-03-10 02:30:00', '2024-11-03 01:30:00', '2024-01-05T10:20:30',
    '2024-01-05 10:20:30.5', '2024-01-05 10:20:30.1234567', '2024-01-05 10:20', '2024-01-05 10', '2024-01-05 24:00:00', '2024-01-05 10:60:00', '2024-01-05 10:20:30Z', '2024-01-05 10:20:30+02:00',
    '2024-01-05 10:20:30 Europe/Paris', '2024-01-05 10:20:30 UTC', '2024-01-05x', '0001-01-01', '9999-12-31', '12024-01-05', '05/01/2024', '2024/01/05', '20240105', '2024-01-05 10:20:30.120', '', 'today-ish', '-0044-03-15', '+2024-01-05']
TIMES += [f'{random.randint(1950, 2050):04d}-{random.randint(1, 13):02d}-{random.randint(1, 31):02d} {random.randint(0, 24):02d}:{random.randint(0, 59):02d}:{random.randint(0, 60):02d}' for _ in range(20)]
DAYS = [0, -1, 1, 19782, 19783, 10957, -719162, 2932896, 59, -25567] + [random.randint(-20000, 30000) for _ in range(10)]
MICROS = [0, -1, 1, 999_999, 1_709_164_800_000_000, 1_710_054_000_000_000, 1_710_057_599_999_999, 1_730_610_000_000_000, 1_730_613_600_000_000, -62_135_596_800_000_000, 253_402_300_799_999_999]
MICROS += [random.randint(-30_000 * DAY, 30_000 * DAY) for _ in range(20)]
SECONDS = [0, -1, 1, 1_709_164_800, 1_710_054_000, 1_730_613_600, 253_402_300_799] + [random.randint(-2_000_000_000, 4_000_000_000) for _ in range(12)]


def text(value): return "'" + value.replace('\\', '\\\\').replace("'", "\\'") + "'"


TEXT = [
    ('lower', {}), ('upper', {}), ('length', {}), ('trim', {}), ('ltrim', {}), ('rtrim', {}), ('trim', {'trimString': 'ax '}), ('ltrim', {'trimString': '😀'}), ('rtrim', {'trimString': 'c5'}),
    *[('substring', {'pos': p, 'len': n}) for p, n in [(1, 3), (0, 2), (2, 1), (-3, 2), (-30, 28), (3, -1), (5, 100)]],
    *[('regexp_extract', {'pattern': p, 'idx': i}) for p, i in [
        ('(\\d+)', 1), ('([a-z]+)(\\d+)', 2), ('^\\s*(\\S+)', 1), ('[\\s_-]+', 0), ('[^\\s]+$', 0), ('b.', 0), ('.*$', 0), ('[a-c&]+', 0), ('(a)(x)?', 2), ('\\W', 0), ('[\\Sx]', 0), ('x\\x79?', 0)]],
    *[('regexp_replace', {'pattern': p, 'replacement': r}) for p, r in [
        ('\\d', '#'), ('([a-z])([a-z])', '$2$1'), ('\\s+', ''), ('$', '!'), ('b', '\\$'), ('\\.', '\\\\'), ('[\\s-]', '_'), ('^', '>')]],
]
TIME = [
    ('year', {}), ('month', {}), ('day', {}), ('hour', {}), ('date_add', {'days': 3}), ('date_sub', {'days': 40}), ('to_date', {}), ('to_timestamp', {}), ('unix_timestamp', {}),
    *[('date_format', {'format': f}) for f in ['yyyy-MM-dd', 'dd/MM/yy HH:mm:ss', "yyyy'T'DDD", 'EEE d MMM h a', 'EEEE MMMM', 'HH:mm:ss.SSSSSS', "''yyyy", 'yyyyMMddHH']],
]
PARSE = [('to_date', {'format': f}) for f in ['yyyy-MM-dd', 'dd/MM/yyyy', 'yyyyMMdd', 'yyyy/MM/dd', 'yyyy-MM-dd HH:mm:ss']]
PARSE += [(name, {'format': f}) for name in ['to_timestamp', 'unix_timestamp'] for f in ['yyyy-MM-dd HH:mm:ss', 'yyyy-MM-dd', "yyyy-MM-dd'T'HH:mm:ss", 'yyyy-MM-dd HH:mm:ss.SSS']]
SQL = {
    'trim': lambda c, o: f"trim(BOTH {text(o['trimString'])} FROM {c})" if o else f'trim({c})',
    'ltrim': lambda c, o: f"trim(LEADING {text(o['trimString'])} FROM {c})" if o else f'ltrim({c})',
    'rtrim': lambda c, o: f"trim(TRAILING {text(o['trimString'])} FROM {c})" if o else f'rtrim({c})',
}
# How the package holds these inside: days, microseconds, and texts.
READ = {'string': 'v', 'date': 'date_from_unix_date(v)', 'timestamp': 'timestamp_micros(v)', 'timestamp_ntz': "cast(to_timestamp_ntz('1970-01-01') as timestamp_ntz) + make_dt_interval(0, 0, 0, v / 1000000)", 'long': 'v'}
SHOW = {'date': 'unix_date(r)', 'timestamp': 'unix_micros(r)'}

cases = []


def ask(kind, values, calls, zones):
    source = 'string' if kind == 'string' else 'int' if kind == 'date' else 'long'
    for zone in zones:
        spark.conf.set('spark.sql.session.timeZone', zone)
        spark.createDataFrame([(i, v) for i, v in enumerate(values)], f'i int, v {source}').selectExpr('i', f'{READ[kind]} as c').createOrReplaceTempView('t')
        for name, options in calls:
            call = SQL.get(name, lambda c, o: f"{name}({', '.join([c, *[text(v) if isinstance(v, str) else str(v) for v in o.values()]])})")('c', options)
            try:
                made = spark.sql(f'select i, {call} as r from t')
                result = made.schema['r'].dataType.typeName()
                rows = made.selectExpr('i', f"{SHOW.get(result, 'r')} as r").orderBy('i').collect()
            except Exception as error:
                print(kind, zone, call, str(error).split('\n')[0][:150], file=sys.stderr)
                continue
            big = kind in ('timestamp', 'timestamp_ntz', 'long')
            cases.append({'function': name, 'options': {k: str(v) for k, v in options.items()}, 'type': kind, 'zone': zone, 'result': result,
                          'values': [[str(v) if big else v, str(r.r) if result in ('timestamp', 'long') and r.r is not None else r.r] for v, r in zip(values, rows)]})


ZONES = ['UTC', 'America/New_York']
ask('string', WORDS, TEXT, ['UTC'])
ask('string', TIMES, [call for call in TIME if call[0] != 'unix_timestamp'] + [('unix_timestamp', {})], ZONES)
ask('string', TIMES, PARSE, ZONES)
ask('date', DAYS, TIME, ZONES)
ask('timestamp', MICROS, TIME, ZONES)
ask('long', SECONDS, [('from_unixtime', {}), ('from_unixtime', {'format': 'yyyy-MM-dd'})], ZONES)
print('[\n' + ',\n'.join(json.dumps(case, ensure_ascii=False, separators=(',', ':')) for case in cases) + '\n]')
