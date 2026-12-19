"""Opt-in OS OpenData archive inspection; reads only GeoPackage metadata SQL."""
import hashlib, json, shutil, sqlite3, tempfile, urllib.request, zipfile, time
from datetime import datetime, timezone
from pathlib import Path
base = Path(__file__).resolve().parent
import argparse
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('product', choices=('OpenUSRN', 'OpenRoads'))
parser.add_argument('--output-dir', type=Path, required=True,
                    help='New directory for replay reports; existing paths are refused')
args = parser.parse_args()
# Reserve a fresh destination before any network request. Captures stay immutable.
args.output_dir.mkdir(parents=True, exist_ok=False)
for product in (args.product,):
    item = next((i for i in json.loads((base / (product + '-downloads.json')).read_text()) if i['area'] == 'GB' and i['format'] == 'GeoPackage'))
    if shutil.disk_usage('/tmp').free < 6000000000:
        raise RuntimeError('Insufficient temporary disk')
    with tempfile.TemporaryDirectory(prefix='postcodes-current-schema-') as d:
        archive = Path(d) / 'source.zip'
        sha = hashlib.sha256()
        md5 = hashlib.md5()
        count = 0
        t = time.monotonic()
        with urllib.request.urlopen(item['url'], timeout=60) as r, archive.open('wb') as out:
            while (block := r.read(8 * 1024 * 1024)):
                out.write(block)
                sha.update(block)
                md5.update(block)
                count += len(block)
        if count != item['size'] or md5.hexdigest() != item['md5']:
            raise ValueError('Publisher archive integrity mismatch')
        report = {'retrieved_date': datetime.now(timezone.utc).date().isoformat(), 'listing': item, 'archive_sha256': sha.hexdigest(), 'publisher_md5_verified': True, 'bytes_transferred': count, 'acquisition_seconds': round(time.monotonic() - t, 3), 'inspection': 'Full temporary OS OpenData ZIP required because SQLite schema pages were absent from first4MiB; only metadata SQL queried; original features not queried; temporary archive and GPKG deleted after inspection', 'members': []}
        with zipfile.ZipFile(archive) as z:
            for i in z.infolist():
                member = {'name': i.filename, 'size_bytes': i.file_size, 'crc32': f'{i.CRC:08x}'}
                if i.filename.endswith('.gpkg'):
                    p = Path(d) / 'source.gpkg'
                    h = hashlib.sha256()
                    with z.open(i) as src, p.open('wb') as out:
                        while (block := src.read(8 * 1024 * 1024)):
                            out.write(block)
                            h.update(block)
                    member['sha256'] = h.hexdigest()
                    c = sqlite3.connect(p.as_uri() + '?mode=ro&immutable=1', uri=True)
                    c.row_factory = sqlite3.Row
                    member['schema'] = {key: [dict(x) for x in c.execute('SELECT * FROM ' + key)] for key in ('gpkg_contents', 'gpkg_geometry_columns', 'gpkg_spatial_ref_sys')}
                    member['schema']['table_columns'] = {x['table_name']: [dict(y) for y in c.execute('PRAGMA table_info(' + json.dumps(x['table_name']) + ')')] for x in member['schema']['gpkg_contents']}
                    c.close()
                else:
                    body = z.read(i)
                    member['sha256'] = hashlib.sha256(body).hexdigest()
                    encoding = 'utf-8-sig'
                    try:
                        member['text'] = body.decode(encoding)
                    except UnicodeDecodeError:
                        encoding = 'cp1252'
                        member['text'] = body.decode(encoding)
                    member['metadata_decode'] = encoding
                report['members'].append(member)
        target = args.output_dir / (product + '-current-gpkg-schema.json')
        with target.open('x', encoding='utf-8') as out:
            out.write(json.dumps(report, indent=2) + '\n')
        print(product, 'archive verified', count, 'metadata captured; deleting own temporary copies', flush=True)
