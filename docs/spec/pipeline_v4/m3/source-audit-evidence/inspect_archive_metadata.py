"""One-off source audit helper; only run after the documented inspection decision."""
import argparse, csv, hashlib, io, json, sqlite3, tempfile, urllib.request, zipfile
from datetime import datetime, timezone
from pathlib import Path
BASE = Path(__file__).resolve().parent

class Remote(io.RawIOBase):

    def __init__(self, url, size):
        self.url = url
        self.size = size
        self.pos = 0
        self.reads = []
        with urllib.request.urlopen(urllib.request.Request(url, method='HEAD'), timeout=40) as r:
            self.direct = r.url

    def seekable(self):
        return True

    def readable(self):
        return True

    def seek(self, offset, whence=0):
        self.pos = offset if whence == 0 else self.pos + offset if whence == 1 else self.size + offset
        return self.pos

    def tell(self):
        return self.pos

    def read(self, n=-1):
        if n < 0:
            n = self.size - self.pos
        n = min(n, self.size - self.pos)
        if n <= 0:
            return b''
        a, b = (self.pos, self.pos + n - 1)
        req = urllib.request.Request(self.direct, headers={'Range': f'bytes={a}-{b}'})
        with urllib.request.urlopen(req, timeout=40) as r:
            if r.status != 206 or r.headers.get('Content-Range') != f'bytes {a}-{b}/{self.size}':
                raise ValueError('Range request not honored')
            body = r.read(n + 1)
        if len(body) != n:
            raise ValueError('Range length mismatch')
        self.reads.append({'start': a, 'end': b, 'sha256': hashlib.sha256(body).hexdigest()})
        self.pos += n
        return body

def schema(p):
    c = sqlite3.connect(p.as_uri() + '?mode=ro&immutable=1', uri=True)
    c.row_factory = sqlite3.Row
    out = {key: [dict(x) for x in c.execute('SELECT * FROM ' + key)] for key in ('gpkg_contents', 'gpkg_geometry_columns', 'gpkg_spatial_ref_sys')}
    out['table_columns'] = {x['table_name']: [dict(y) for y in c.execute('PRAGMA table_info(' + json.dumps(x['table_name']) + ')')] for x in out['gpkg_contents']}
    c.close()
    return out

def audit(product, item, output_dir):
    reader = Remote(item['url'], item['size'])
    report = {'retrieved_date': datetime.now(timezone.utc).date().isoformat(), 'listing': item, 'inspection': 'HTTP byte ranges of central directory and selected schema/metadata; not archive integrity verification'}
    with zipfile.ZipFile(reader) as z:
        report['members'] = [{'name': i.filename, 'size': i.file_size, 'compressed_size': i.compress_size, 'crc32': f'{i.CRC:08x}', 'compression': i.compress_type} for i in z.infolist()]
        report['inspected_members'] = []
        for i in z.infolist():
            name = i.filename.lower()
            r = {'name': i.filename}
            if name.endswith('.gpkg'):
                with z.open(i) as f:
                    prefix = f.read(4 * 1024 * 1024)
                with tempfile.TemporaryDirectory(prefix='postcode-schema-') as d:
                    p = Path(d) / 'metadata.gpkg'
                    with p.open('wb') as f:
                        f.write(prefix)
                        f.truncate(i.file_size)
                    try:
                        r['schema'] = schema(p)
                    except sqlite3.DatabaseError as e:
                        r['schema_error'] = str(e)
                r['uncompressed_prefix_size'] = len(prefix)
                r['uncompressed_prefix_sha256'] = hashlib.sha256(prefix).hexdigest()
            elif name.endswith(('versions.json', 'version.json', 'versions.txt', 'readme.txt', 'licence.txt')) or ('header' in name and name.endswith('.csv')):
                if i.file_size > 1048576:
                    continue
                body = z.read(i)
                encoding = 'utf-8-sig'
                try:
                    text = body.decode(encoding)
                except UnicodeDecodeError:
                    encoding = 'cp1252'
                    text = body.decode(encoding)
                r.update(size_bytes=len(body), sha256=hashlib.sha256(body).hexdigest(), text=text, metadata_decode=encoding)
                if name.endswith('.csv'):
                    r.update(bom=body.startswith(b'\xef\xbb\xbf'), line_ending='CRLF' if body.endswith(b'\r\n') else 'LF', column_count=len(next(csv.reader([text]))))
            elif name.endswith('.csv') and ('lids' == product.lower() or product == 'ONSPD' or product == 'NSUL'):
                with z.open(i) as f:
                    line = f.readline(65536)
                r.update(header_bytes_sha256=hashlib.sha256(line).hexdigest(), bom=line.startswith(b'\xef\xbb\xbf'), line_ending='CRLF' if line.endswith(b'\r\n') else 'LF', columns=next(csv.reader([line.decode('utf-8-sig')])))
            else:
                continue
            report['inspected_members'].append(r)
    report['range_reads'] = reader.reads
    target = output_dir / (product + '-' + Path(item['fileName']).stem + '-schema.json')
    with target.open('x', encoding='utf-8') as out:
        out.write(json.dumps(report, indent=2) + '\n')
    print(product, item['fileName'], 'members', len(report['members']), 'inspected', [(x['name'], x.get('schema_error', 'ok')) for x in report['inspected_members']], 'range_bytes', sum((x['end'] - x['start'] + 1 for x in reader.reads)), flush=True)
    return report
if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-dir', type=Path, required=True,
                        help='New directory for replay reports; existing paths are refused')
    args = parser.parse_args()
    # Reserve a fresh destination before any network request. Captures stay immutable.
    args.output_dir.mkdir(parents=True, exist_ok=False)
    for product in ('LIDS', 'OpenNames'):
        items = json.loads((BASE / (product + '-downloads.json')).read_text())
        selected = [i for i in items if i['area'] == 'GB' and (i['format'] == 'CSV' if product in ('LIDS', 'OpenNames') else i['format'] == 'GeoPackage')]
        if product == 'LIDS':
            selected = [i for i in selected if i['fileName'].endswith(('Street-USRN-10.zip', 'Street-USRN-11.zip'))]
        for item in selected:
            audit(product, item, args.output_dir)
