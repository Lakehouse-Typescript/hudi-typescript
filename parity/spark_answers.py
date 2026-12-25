"""Record what Spark with Hudi reads from every unpacked table.

usage: python spark_answers.py CORPUS_DIR JARS SHARD SHARDS [ID_PART]
JARS is the Hudi Spark bundle, with the Lance Spark bundle behind a comma for tables with Lance files.
For each table: CORPUS_DIR/answers/<id>/{schema.json,snapshot.jsonl,read_optimized.jsonl,error.txt}, and for some of its
commits CORPUS_DIR/times/<id>/{asof_<instant>,inc_<from>_<to>}.jsonl, where 000 is the start of the timeline
"""
import json, os, re, sys, time
from pyspark.sql import SparkSession

corpus, jar, shard, shards = os.path.abspath(sys.argv[1]), sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
only = sys.argv[5] if len(sys.argv) > 5 else ''
spark = (SparkSession.builder.master('local[2]').config('spark.jars', jar).config('spark.driver.memory', '3g')
         .config('spark.serializer', 'org.apache.spark.serializer.KryoSerializer')
         .config('spark.kryo.registrator', 'org.apache.spark.HoodieSparkKryoRegistrar')
         .config('spark.sql.extensions', 'org.apache.spark.sql.hudi.HoodieSparkSessionExtension')
         .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.hudi.catalog.HoodieCatalog')
         .config('spark.sql.session.timeZone', 'UTC').config('spark.driver.extraJavaOptions', '-Duser.timezone=UTC -Dio.netty.tryReflectionSetAccessible=true --add-opens=java.base/java.nio=ALL-UNNAMED')
         .config('spark.sql.shuffle.partitions', '2').config('spark.ui.enabled', 'false').getOrCreate())
spark.sparkContext.setLogLevel('OFF')
OPTIONS = {'timestampFormat': "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'", 'timestampNTZFormat': "yyyy-MM-dd'T'HH:mm:ss.SSSSSS",
           'dateFormat': 'yyyy-MM-dd', 'ignoreNullFields': 'false'}


BEGIN, END = 'hoodie.datasource.read.begin.instanttime', 'hoodie.datasource.read.end.instanttime'


def record(table, file, options):
    from pyspark.sql.functions import struct, to_json, col
    path = os.path.join(corpus, table['path'])
    # Without this option Spark reads renamed columns as null.
    evolved = os.path.isdir(os.path.join(path, '.hoodie', '.schema'))
    frame = spark.read.format('hudi').options(**options).option('hoodie.schema.on.read.enable', str(evolved).lower()).load(path)
    if file.endswith('snapshot.jsonl'):
        open(os.path.join(os.path.dirname(file), 'schema.json'), 'w').write(json.dumps(json.loads(frame.schema.json()), indent=1))
    rows = [r[0] for r in frame.select(to_json(struct(*[col('`' + c.replace('`', '``') + '`') for c in frame.columns]), OPTIONS)).collect()]
    rows.sort()
    open(file, 'w', encoding='utf-8').write(''.join(r + '\n' for r in rows))
    return len(rows)


def times(table):
    """Earlier states and ranges of commits to read, by the name of their file."""
    home = os.path.join(corpus, table['path'], '.hoodie')
    folder = os.path.join(home, 'timeline') if table['version'] >= 8 else home
    names = os.listdir(folder) if os.path.isdir(folder) else []
    found = [re.fullmatch(r'(\d{14,17})(?:_(\d{14,17}))?\.(?:commit|deltacommit|replacecommit)', name) for name in names]
    done = sorted((one[1], one[2] or one[1]) for one in found if one)
    few = done[:-1] if len(done) <= 5 else [done[0], done[len(done) // 3], done[2 * len(done) // 3], done[-2]]
    reads = {f'asof_{instant}': {'as.of.instant': instant} for instant, _ in few}
    if done and 'hoodie.populate.meta.fields=false' not in open(os.path.join(home, 'hoodie.properties')).read():
        ends = sorted(end for _, end in done)
        ranges = [('000', '')] + ([(ends[0], ''), ('000', ends[0])] if len(ends) > 1 else [])
        ranges += [(ends[0], ends[-2]), (ends[-2], '')] if len(ends) > 2 else []
        for start, end in ranges:
            reads[f'inc_{start}_{end}'] = {'hoodie.datasource.query.type': 'incremental', BEGIN: start, **({END: end} if end else {})}
    return reads


for table in [t for t in json.load(open(os.path.join(corpus, 'index.json'))) if only in t['id']][shard::shards]:
    target = os.path.join(corpus, 'answers', table['id'])
    os.makedirs(target, exist_ok=True)
    started, notes, errors = time.time(), [], []
    for query in ['snapshot'] + (['read_optimized'] if table['type'] == 'MERGE_ON_READ' else []):
        try:
            notes.append(f"{query}={record(table, os.path.join(target, query + '.jsonl'), {'hoodie.datasource.query.type': query})}")
        except Exception as error:
            errors.append(query + ': ' + str(error)[:1500])
    if errors:
        open(os.path.join(target, 'error.txt'), 'w').write('\n'.join(errors))
    os.makedirs(os.path.join(corpus, 'times', table['id']), exist_ok=True)
    for name, options in times(table).items():
        try:
            record(table, os.path.join(corpus, 'times', table['id'], name + '.jsonl'), options)
        except Exception:
            notes.append(name + ' failed')
    print(table['id'], 'v%d' % table['version'], *notes, 'ERROR ' + errors[0].replace('\n', ' ')[:160] if errors else '', f'{time.time() - started:.1f}s', flush=True)
