"""Runs Spark or hudi-rs for engines.mjs: one request per line in, one answer per line out.

usage: python -I engines.py spark|hudi-rs
"""
import datetime, decimal, json, math, os, sys


def plain(value):
    if isinstance(value, datetime.datetime):
        return value.isoformat(timespec='microseconds')
    if isinstance(value, datetime.date):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    return value


def with_hudi_rs():
    import pyarrow as pa
    from hudi import HudiTable

    types = {'string': pa.string(), 'long': pa.int64(), 'int': pa.int32(), 'double': pa.float64()}

    def handle(request):
        table = HudiTable(request['path'])
        if request['op'] == 'read':
            return [{name: plain(value) for name, value in row.items() if not name.startswith('_hoodie_')}
                    for batch in table.read() for row in batch.to_pylist()]
        schema = pa.schema([pa.field(name, types[kind], nullable=nullable) for name, kind, nullable in request['columns']])
        getattr(table, request['op'])([pa.RecordBatch.from_pylist(request['rows'], schema=schema)])
        return None
    return handle


def with_spark():
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import struct, to_json

    spark = (SparkSession.builder.master('local[2]').config('spark.jars', os.environ['HUDI_SPARK_JAR']).config('spark.driver.memory', '3g')
             .config('spark.serializer', 'org.apache.spark.serializer.KryoSerializer')
             .config('spark.kryo.registrator', 'org.apache.spark.HoodieSparkKryoRegistrar')
             .config('spark.sql.extensions', 'org.apache.spark.sql.hudi.HoodieSparkSessionExtension')
             .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.hudi.catalog.HoodieCatalog')
             .config('spark.sql.session.timeZone', 'UTC').config('spark.driver.extraJavaOptions', '-Duser.timezone=UTC')
             .config('spark.sql.shuffle.partitions', '2').config('spark.ui.enabled', 'false').getOrCreate())
    spark.sparkContext.setLogLevel('OFF')

    def handle(request):
        if request['op'] == 'read':
            frame = spark.read.format('hudi').options(**request.get('options', {})).load(request['path'])
            frame = frame.where(request['where']) if 'where' in request else frame
            names = [name for name in frame.columns if not name.startswith('_hoodie_')]
            return [json.loads(row[0]) for row in frame.select(to_json(struct(*names), {'ignoreNullFields': 'false'})).collect()]
        if request['op'] == 'sql':
            spark.sql(request['statement']).collect()
            return None
        if request['op'] == 'alter':
            name = 'changed_' + os.path.basename(request['path'])
            spark.sql(f'drop table if exists {name}')
            spark.sql(f"create table {name} using hudi location '{request['path']}'")
            for key, value in request['options'].items():
                spark.sql(f'set {key}={value}')
            spark.sql(f"alter table {name} {request['change']}")
            spark.sql(f'drop table {name}')
            return None
        ddl = ', '.join(f"{name} {kind}{'' if nullable else ' not null'}" for name, kind, nullable in request['columns'])
        rows = spark.sparkContext.parallelize([json.dumps(row) for row in request['rows']], 1)
        frame = spark.read.schema(ddl).json(rows).coalesce(1)
        frame.write.format('hudi').options(**request['options']).option('hoodie.datasource.write.operation', request['op']).mode('append').save(request['path'])
        return None
    return handle


handle = with_spark() if sys.argv[1] == 'spark' else with_hudi_rs()
for line in sys.stdin:
    try:
        answer = {'rows': handle(json.loads(line))}
    except BaseException as error:
        text = str(error)
        causes = [part.strip() for part in text.split('\n') if 'Caused' in part or 'xception' in part or 'Error' in part]
        answer = {'error': (' | '.join(causes) or text)[:2000]}
    print('answer ' + json.dumps(answer), flush=True)
