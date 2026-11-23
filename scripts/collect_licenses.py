#!/usr/bin/env python3
"""Regenerate the draft inventory from pinned, resolved public dependencies."""
import hashlib,json,re,subprocess
from pathlib import Path
from urllib.parse import urljoin,urlparse,unquote
import yaml
root=Path(__file__).resolve().parents[1]
out=root/'third_party/licenses'; out.mkdir(parents=True,exist_ok=True)

def license_files(folder,parents=False):
 result=[]
 for level in range(4 if parents else 1):
  if not folder.is_dir():break
  for p in sorted(folder.iterdir()):
   if re.match(r'^(licen[sc]e|copying|notice)([._-]|$)',p.name,re.I):
    if p.is_file():result.append(p)
    elif p.is_dir():result.extend(q for q in p.rglob('*') if q.is_file())
  if result:break
  folder=folder.parent
 return result

def store(paths):
 records=[]
 for path in paths:
  data=path.read_bytes();sha=hashlib.sha256(data).hexdigest()
  target=out/(sha+'.txt');target.write_bytes(data)
  records.append(dict(original_name=path.name,sha256=sha,path=target.relative_to(root).as_posix()))
 return records

packages={}
for config in [root/'.dart_tool/package_config.json',root/'packages/arx_signal_rust/example/.dart_tool/package_config.json']:
 for item in json.loads(config.read_text())['packages']:
  packages[item['name']]=Path(unquote(urlparse(urljoin(config.as_uri(),item['rootUri'])).path))
baseline=json.loads((root/'provenance/dependency-baseline.json').read_text())
example=json.loads((root/'provenance/device-example-dependency-baseline.json').read_text())
entries=[]
for name,lock in sorted((baseline|example).items()):
 folder=packages[name];pub=yaml.safe_load((folder/'pubspec.yaml').read_text())
 entries.append(dict(ecosystem='dart',name=name,version=lock['version'],source=lock['source'],description=lock['description'],repository=pub.get('repository',pub.get('homepage')),licenses=store(license_files(folder,parents=lock['source']=='sdk'))))
seen={}
for kind, relative in [('rust','rust'),('web','web'),('v0_106','compat/v0_106')]:
 manifest=root/'packages/arx_signal_rust'/relative/'Cargo.toml'
 meta=json.loads(subprocess.check_output(['cargo','metadata','--locked','--format-version','1','--manifest-path',str(manifest)]))
 for item in meta['packages']:
  if item['source'] is None:continue
  key=(item['name'],item['version'],item['source'])
  if key in seen:
   seen[key]['builds'].append(kind);continue
  folder=Path(item['manifest_path']).parent
  paths=[folder/item['license_file']] if item.get('license_file') else license_files(folder,parents=True)
  row=dict(ecosystem='rust',name=item['name'],version=item['version'],source=item['source'],repository=item.get('repository'),declared_license=item.get('license'),builds=[kind],licenses=store(paths))
  seen[key]=row;entries.append(row)
# Some crates omit workspace licenses from their registry archives. Retain the
# reviewed upstream texts for the exact registry versions on regeneration.
registry = 'registry+https://github.com/rust-lang/crates.io-index'
for evidence in json.loads((root/'provenance/registry-license-sources.json').read_text()):
  key = (evidence['name'], evidence['version'], registry)
  row = seen[key]
  for origin, sha in evidence['files'].items():
    path = out/(sha+'.txt')
    if hashlib.sha256(path.read_bytes()).hexdigest() != sha:
      raise SystemExit(f'Invalid supplemental notice for {key}: {path}')
    record = dict(original_name=origin.split('/')[-1], sha256=sha, path=path.relative_to(root).as_posix())
    if record not in row['licenses']:
      row['licenses'].append(record)

result={'status':'Third-party technical inventory. See LICENSE for first-party SDK terms and docs/publication.md for application source scope.','dart_scope':'Runtime, hooks, tests and optional Flutter device example; shared versions match frozen ARX lock.','rust_scope':'Native/web runtime 0.74.1; v0_106 is fixture-only, lock captured from isolated baseline on 2026-11-18.','packages':entries}
(root/'provenance/third-party-inventory.json').write_text(json.dumps(result,indent=2)+'\n')
print('Inventory packages',len(entries),'Dart',sum(x['ecosystem']=='dart' for x in entries),'Rust',sum(x['ecosystem']=='rust' for x in entries))
print('No license file found:',[(x['ecosystem'],x['name'],x['version'],x.get('declared_license')) for x in entries if not x['licenses']])
print('Unique license texts',len(list(out.iterdir())))
