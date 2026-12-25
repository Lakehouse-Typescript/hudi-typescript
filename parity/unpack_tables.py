"""Unpack the Hudi tables that apache/hudi and apache/hudi-rs ship as test data.

usage: python -I unpack_tables.py OUT_DIR SOURCE_REPO...
Writes OUT_DIR/index.json with one entry per table found.
"""
import hashlib, json, os, sys, zipfile

out, sources = os.path.abspath(sys.argv[1]), sys.argv[2:]
tables, seen = [], {}
for source in sources:
    repo = os.path.basename(os.path.abspath(source))
    for folder, _, files in sorted(os.walk(source)):
        for name in sorted(files):
            if not name.endswith('.zip'):
                continue
            path = os.path.join(folder, name)
            digest = hashlib.sha256(open(path, 'rb').read()).hexdigest()
            if digest in seen:
                continue
            relative = os.path.relpath(path, source)
            identifier = f'{repo}__{name[:-4]}'
            if any(t['archive_id'] == identifier for t in tables) or identifier in seen.values():
                identifier += '_' + digest[:6]
            seen[digest] = identifier
            target = os.path.join(out, 'tables', identifier)
            if not os.path.isdir(target):
                with zipfile.ZipFile(path) as archive:
                    archive.extractall(target)
            for root, dirs, _ in sorted(os.walk(target)):
                if '.hoodie' in dirs and os.path.isfile(os.path.join(root, '.hoodie', 'hoodie.properties')):
                    if '/.hoodie' in root[len(target):]:
                        continue
                    properties = {}
                    with open(os.path.join(root, '.hoodie', 'hoodie.properties'), encoding='utf-8') as handle:
                        for line in handle:
                            if '=' in line and not line.startswith('#'):
                                key, value = line.rstrip('\n').split('=', 1)
                                properties[key] = value
                    suffix = os.path.relpath(root, target)
                    tables.append({
                        'id': identifier + ('' if suffix == '.' else '__' + suffix.replace('/', '__')),
                        'archive_id': identifier, 'archive': f'{repo}/{relative}',
                        'path': os.path.relpath(root, out),
                        'version': int(properties.get('hoodie.table.version', '0')),
                        'type': properties.get('hoodie.table.type', 'COPY_ON_WRITE'),
                    })
with open(os.path.join(out, 'index.json'), 'w') as handle:
    json.dump(tables, handle, indent=1)
versions = {}
for table in tables:
    versions[table['version'], table['type']] = versions.get((table['version'], table['type']), 0) + 1
print(len(tables), 'tables', sorted(versions.items()))
