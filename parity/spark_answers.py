"""Record what Spark with Hudi reads from every unpacked table.

usage: python spark_answers.py CORPUS_DIR JARS SHARD SHARDS [ID_PART]
JARS is the Hudi Spark bundle, with the Lance Spark bundle behind a comma for tables with Lance files.
For each table: CORPUS_DIR/answers/<id>/{schema.json,snapshot.jsonl,read_optimized.jsonl,error.txt}
"""
import json, os, sys, time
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


def record(table, query, target):
    from pyspark.sql.functions import struct, to_json, col
    path = os.path.join(corpus, table['path'])
    # Without this option Spark reads renamed columns as null.
    evolved = os.path.isdir(os.path.join(path, '.hoodie', '.schema'))
    frame = (spark.read.format('hudi').option('hoodie.datasource.query.type', query)
             .option('hoodie.schema.on.read.enable', str(evolved).lower()).load(path))
    if query == 'snapshot':
        open(os.path.join(target, 'schema.json'), 'w').write(json.dumps(json.loads(frame.schema.json()), indent=1))
    rows = [r[0] for r in frame.select(to_json(struct(*[col('`' + c.replace('`', '``') + '`') for c in frame.columns]), OPTIONS)).collect()]
    rows.sort()
    open(os.path.join(target, query + '.jsonl'), 'w', encoding='utf-8').write(''.join(r + '\n' for r in rows))
    return len(rows)


for table in [t for t in json.load(open(os.path.join(corpus, 'index.json'))) if only in t['id']][shard::shards]:
    target = os.path.join(corpus, 'answers', table['id'])
    os.makedirs(target, exist_ok=True)
    started, notes, errors = time.time(), [], []
    for query in ['snapshot'] + (['read_optimized'] if table['type'] == 'MERGE_ON_READ' else []):
        try:
            notes.append(f'{query}={record(table, query, target)}')
        except Exception as error:
            errors.append(query + ': ' + str(error)[:1500])
    if errors:
        open(os.path.join(target, 'error.txt'), 'w').write('\n'.join(errors))
    print(table['id'], 'v%d' % table['version'], *notes, 'ERROR ' + errors[0].replace('\n', ' ')[:160] if errors else '', f'{time.time() - started:.1f}s', flush=True)
