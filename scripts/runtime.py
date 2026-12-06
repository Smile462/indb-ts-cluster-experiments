"""Experiment infrastructure; no database algorithm changes."""
from pathlib import Path
import csv, datetime, hashlib, json, os, re, socket, subprocess, time, uuid

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS = ROOT / 'scripts'
PROGRAMS = Path(os.environ.get('INDB_PROGRAMS', ROOT / 'programs')).resolve()
CLIENTS = PROGRAMS / 'clients'
RESULTS_ROOT = ROOT / 'results'
LOCAL_RESULTS = RESULTS_ROOT / 'local'
RESULTS = LOCAL_RESULTS if os.name == 'nt' or LOCAL_RESULTS.is_dir() else RESULTS_ROOT
NO_WINDOW = getattr(subprocess, 'CREATE_NO_WINDOW', 0)
BUILD_RESULTS = SCRIPTS / '.state' / 'checks'

def archive_layout(base):
    base = Path(base)
    categories = (LOCAL_RESULTS, RESULTS_ROOT / 'server', RESULTS_ROOT / 'combined')
    if base in categories:
        return base, '' if base.name == 'combined' else 'legacy'
    if base.name == 'sections86_87' and base.parent in categories[:2]:
        return base.parent, base.name
    return base, None

def round_phase(base, phase, name):
    category, family = archive_layout(base)
    if family is None:
        return category / phase / name
    return category / name / '_meta' / family / phase

def section_phase(base, phase, name, section):
    category, family = archive_layout(base)
    if family is None:
        return category / phase / name / section
    return category / name / section / phase

def allocation_file(base, name):
    category, family = archive_layout(base)
    if family is None:
        return category / '.allocations' / f'{name}.json'
    return category / name / '_meta' / family / 'allocation.json'

def archive_rounds(base):
    category, family = archive_layout(base)
    if family is None:
        folders = (path for phase in ('warmup', 'formal') for path in (category / phase).glob('run_*'))
    else:
        folders = (path for path in category.glob('run_*') if
                   any(round_phase(base, phase, path.name).is_dir() for phase in ('warmup', 'formal')))
    return sorted({path.name for path in folders if path.is_dir() and re.fullmatch(r'run_\d{3,}', path.name)})

def allocated_rounds(base):
    category, family = archive_layout(base)
    markers = ((p.stem for p in (category / '.allocations').glob('run_*.json')) if family is None
               else (p.name for p in category.glob('run_*') if allocation_file(base, p.name).is_file()))
    return set(archive_rounds(base)) | {name for name in markers if re.fullmatch(r'run_\d{3,}', name)}

def result_reference(base, reference):
    path = Path(reference)
    category, family = archive_layout(base)
    parts = path.parts
    if family is not None and len(parts) >= 2 and parts[0] in ('warmup', 'formal'):
        phase, name, *tail = parts
        if tail and re.fullmatch(r'8\.[2-7]', tail[0]):
            return section_phase(base, phase, name, tail[0]).joinpath(*tail[1:])
        return round_phase(base, phase, name).joinpath(*tail)
    return category / path

def legacy_result_reference(base, path):
    category, family = archive_layout(base)
    name, *tail = Path(path).relative_to(category).parts
    if family is None:
        return Path(path).relative_to(category)
    if tail[0] == '_meta':
        phase, *rest = tail[2:] if family else tail[1:]
        return Path(phase, name, *rest)
    section, phase, *rest = tail
    return Path(phase, name, section, *rest)

def transfer_manifest(base, name):
    category, family = archive_layout(base)
    if family is None:
        return category / 'transfer-manifest.json'
    return category / name / '_meta' / 'transfer' / family / 'transfer-manifest.json'

def relocated_result(path):
    path = Path(path)
    if not path.is_absolute() or not path.is_relative_to(ROOT):
        return path
    parts = path.relative_to(ROOT).parts
    if not parts:
        return path
    if parts[0] == 'server-results':
        return result_reference(RESULTS_ROOT / 'server', Path(*parts[1:]))
    if parts[:2] in (('results', 'formal'), ('results', 'warmup')):
        return result_reference(LOCAL_RESULTS, Path(*parts[1:]))
    if parts[:2] == ('results', 'server') and parts[2:3] == ('metadata',):
        name, *tail = parts[3:]
        return RESULTS_ROOT / 'server' / name / '_meta' / 'server' / Path(*tail)
    if parts[:2] in (('results', 'server'), ('results', 'local')):
        category = RESULTS_ROOT / parts[1]
        if parts[2:3] == ('sections86_87',):
            return result_reference(category / parts[2], Path(*parts[3:]))
        return result_reference(category, Path(*parts[2:]))
    return path

def read(path):
    return json.loads(Path(path).read_text(encoding='utf-8-sig'))

def write(path, obj):
    path = Path(path); path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + '.' + uuid.uuid4().hex + '.tmp')
    temp.write_text(json.dumps(obj, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    os.replace(temp, path)

def sha(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as f:
        for block in iter(lambda: f.read(1024 * 1024), b''): h.update(block)
    return h.hexdigest()

def fingerprint(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, ensure_ascii=True).encode()).hexdigest()

def now(): return datetime.datetime.now().astimezone().isoformat(timespec='seconds')

def rows(path):
    with Path(path).open(encoding='utf-8-sig', newline='') as f: return list(csv.DictReader(f))

def table(path, records):
    path = Path(path); path.parent.mkdir(parents=True, exist_ok=True)
    fields = list(dict.fromkeys(k for r in records for k in r))
    with path.open('w', encoding='utf-8-sig', newline='') as f:
        w = csv.DictWriter(f, fieldnames=fields); w.writeheader(); w.writerows(records)

def listening(port):
    try:
        with socket.create_connection(('127.0.0.1', int(port)), .3): return True
    except OSError: return False

def kill_tree(proc):
    if os.name != "nt":
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=30)
        return
    if proc.poll() is None:
        subprocess.run(['taskkill', '/PID', str(proc.pid), '/T', '/F'],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, creationflags=NO_WINDOW)
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=30)

_progress_last={}
_progress_context={}

def progress_context(**fields):
    _progress_context.update(fields)

def progress(activity, current=0, total=0, status='', completed=False, force=False, **details):
    timestamp=time.monotonic()
    if not (force or completed) and timestamp-_progress_last.get(activity,0)<.5:return
    _progress_last[activity]=timestamp
    event={**_progress_context,'activity':activity,'current':int(current),'total':int(total),
           'status':status,'completed':bool(completed),**details}
    print('EXPERIMENT_PROGRESS:'+json.dumps(event,ensure_ascii=True),flush=True)

def process(argv, folder, timeout=3600, stdin=None, cwd=None, env=None, heartbeat=0, external_pids=()):
    folder = Path(folder); folder.mkdir(parents=True, exist_ok=True)
    start = time.monotonic()
    source = folder / 'stdin.txt'
    if stdin is not None: source.write_text(stdin, encoding='utf-8')
    with (source.open('rb') if stdin is not None else open(os.devnull, 'rb')) as inp, \
         (folder/'stdout.log').open('wb') as out, (folder/'stderr.log').open('wb') as err:
        p = subprocess.Popen(list(map(str, argv)), stdin=inp, stdout=out, stderr=err,
                             cwd=cwd, env=env, creationflags=NO_WINDOW)
        progress_context(client_pid=p.pid)
        position=0;pending=b'';latest=None;stage_start=start;stage_key=None;last_pulse=0;previous={}
        def pulse(force=False):
            nonlocal last_pulse,previous
            timestamp=time.monotonic()
            if not force and timestamp-last_pulse<1:return
            last_pulse=timestamp
            event=latest or {'activity':'执行 '+folder.name,'current':0,'total':0,'status':'正在处理当前阶段','completed':False}
            if event.get('completed'):return
            observations=[]
            import psutil
            for pid,label in [(p.pid,'客户端'),*((int(pid),'数据库') for pid in external_pids)]:
                try:
                    proc=psutil.Process(pid);cpu=proc.cpu_times();seconds=cpu.user+cpu.system
                    old=previous.get(pid,seconds);previous[pid]=seconds
                    observations.append(f'{label} PID {pid} CPU累计{seconds:.1f}s (+{max(0.,seconds-old):.1f}s)')
                except (psutil.NoSuchProcess,psutil.AccessDenied):observations.append(f'{label} PID {pid} 已退出/不可读')
            payload={k:v for k,v in event.items() if k not in ('activity','current','total','status','completed')}
            payload.update(client_pid=p.pid,elapsed_seconds=timestamp-stage_start,monitor_status=' | '.join(observations))
            progress(event['activity'],event.get('current',0),event.get('total',0),event.get('status',''),
                     event.get('completed',False),force=True,**payload)
        def forward_progress():
            nonlocal position,pending,latest,stage_start,stage_key
            with (folder/'stdout.log').open('rb') as reader:
                reader.seek(position);chunk=reader.read();position=reader.tell()
            pending+=chunk;lines=pending.split(bytes([10]));pending=lines.pop()
            for line in lines:
                if line.startswith(b'EXPERIMENT_PROGRESS:'):
                    event=json.loads(line.split(b':',1)[1].decode('utf-8'))
                    key=event.get('stage',event['activity'])
                    if key!=stage_key:stage_key=key;stage_start=time.monotonic()
                    latest=event
                    if event.get('completed'):
                        progress(event['activity'],event.get('current',0),event.get('total',0),event.get('status',''),True,force=True)
                    else:pulse(force=True)
        try:
            while p.poll() is None:
                forward_progress();pulse()
                elapsed = time.monotonic() - start
                if elapsed > timeout: raise TimeoutError(f'Worker budget {timeout}s exceeded: {folder}')
                time.sleep(.2)
            forward_progress()
        except BaseException:
            kill_tree(p); raise
        finally:
            write(folder/'process.json', {'argv':list(map(str,argv)), 'pid':p.pid,
                  'exit_code':p.poll(), 'wall_seconds':time.monotonic()-start})
    stdout=(folder/'stdout.log').read_text('utf-8', errors='replace')
    stderr=(folder/'stderr.log').read_text('utf-8', errors='replace')
    if p.returncode: raise RuntimeError(f'Exit {p.returncode}: {folder}\n{stderr[-2500:]}')
    return stdout, stderr

def runtime_alias():
    return ROOT

def properties(text, values):
    import re
    for key, value in values.items():
        text = re.sub(r'(?m)^\s*'+re.escape(key)+r'\s*=.*$', '', text)
        value = str(value).replace('\\','/')
        value = ''.join(c if ord(c)<128 else '\\u%04x'%ord(c) for c in value)
        text += f'\n{key}={value}\n'
    return text
