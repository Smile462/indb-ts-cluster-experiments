"""Own private servers and import states; clients time full result acquisition."""
from runtime import *
from workers import Worker
import shutil, collections, re

class Engines:
    def __init__(self,cfg,work):
        self.cfg=cfg;self.work=Path(work);self.alias=runtime_alias()
        self.server=None;self.server_state=None;self.handles=[];self.pg=False
        self.pg_owned_pid=None
        self.pgdata=self.alias/'scripts/.state/postgresql'
        self.verified=set()
        suffix = ".exe" if os.name == "nt" else ""
        self.rocks = PROGRAMS / "rocksdb" / ("indb_cli" + suffix)
        self.rocks_worker = CLIENTS / ("rocks_worker" + suffix)
        assets = {
            "iotdb": [*sorted((PROGRAMS / "iotdb/lib").glob("*.jar")), *sorted((PROGRAMS / "iotdb/ext/udf").glob("*.jar")), CLIENTS / "engine-timing-agent.jar", CLIENTS / "java/ExperimentClient.class"],
            "rocksdb": [self.rocks, self.rocks_worker],
            "postgresql": [PROGRAMS / "postgresql/lib" / ("indb_tsc.dll" if suffix else "indb_tsc.so")],
        }
        self.producer = fingerprint([sha(f) for platform in cfg["platforms"] for f in assets[platform]])[:16]
    def java(self,klass,*args):
        cp=os.pathsep.join(str(p) for p in [CLIENTS/'java',PROGRAMS/'iotdb/lib/*',PROGRAMS/'iotdb/ext/udf/*'])
        return [PROGRAMS/'iotdb/java/bin'/('java.exe' if os.name=='nt' else 'java'),'-Dfile.encoding=UTF-8','-Duser.language=en','-Duser.country=US',
                '-Dsection85.seed='+str(self.cfg['seed']),'-XX:ActiveProcessorCount=1','-cp',cp,klass,*args]
    def client(self,action,request,folder,timeout=None):
        folder=Path(folder);write(folder/'request.json',request)
        return process(self.java('ExperimentClient',action,'127.0.0.1',self.cfg['iotdb_port'],folder/'request.json'),folder,
            timeout or self.cfg['import_timeout_seconds'],heartbeat=self.cfg['heartbeat_seconds'],
            external_pids=[self.server.pid] if action!='layout' and self.server and self.server.poll() is None else [])
    def stop_iotdb(self):
        if self.server:kill_tree(self.server)
        for f in self.handles:f.close()
        self.server=None;self.server_state=None;self.handles=[]
        progress_context(server_pid=None)
    def start_iotdb(self,st,home):
        if self.server_state==st['id'] and self.server and self.server.poll() is None:return
        self.stop_iotdb()
        if listening(self.cfg['iotdb_port']):raise RuntimeError('IoTDB experiment port occupied; refusing to adopt another instance')
        home=Path(home);conf=home/'conf';conf.mkdir(parents=True,exist_ok=True)
        for f in (PROGRAMS/'iotdb/conf').iterdir():
            if f.is_file():shutil.copy2(f,conf/f.name)
        values={'rpc_address':'127.0.0.1','rpc_port':self.cfg['iotdb_port'],'sync_server_port':self.cfg['iotdb_port']+1,
            'system_dir':'runtime/system','data_dirs':'runtime/data','wal_dir':'runtime/wal','query_dir':'runtime/query','tracing_dir':'runtime/tracing',
            'udf_root_dir':PROGRAMS/'iotdb/ext/udf','cluster_num':st['k'],'seq_length':st['l'],
            'max_number_of_points_in_page':st['page_points'],'page_size_in_byte':1073741824,
            'group_size_in_byte':1073741824,'memtable_size_threshold':1073741824,
            'enable_seq_space_compaction':'false','enable_unseq_space_compaction':'false','enable_cross_space_compaction':'false',
            'enable_metric':'false','enable_mqtt_service':'false','enable_influxdb_rpc_service':'false'}
        p=conf/'iotdb-engine.properties';p.write_text(properties(p.read_text('utf-8-sig'),values),encoding='utf-8')
        logs=self.work/'servers'/st['id']/uuid.uuid4().hex[:8];logs.mkdir(parents=True,exist_ok=True)
        out=logs/'stdout.log';self.server_log=out;self.handles=[out.open('wb'),(logs/'stderr.log').open('wb')]
        argv=self.java('org.apache.iotdb.db.service.IoTDB')
        argv[1:1]=['-Xms256m',f'-Xmx{self.cfg["iotdb_heap_gb"]}g','-XX:MaxDirectMemorySize=2g',
            '-javaagent:'+str(CLIENTS/'engine-timing-agent.jar'),
            '-Djournal.storage_state=SH','-Djournal.build_seed='+str(st['build_seed']),
            f'-DIOTDB_HOME={home}',f'-DTSFILE_HOME={home}',f'-DIOTDB_CONF={conf}',f'-DTSFILE_CONF={conf}',
            f'-DIOTDB_LOG_DIR={logs}',f'-Dlogback.configurationFile={conf/"logback.xml"}']
        self.server=subprocess.Popen(list(map(str,argv)),cwd=home,stdout=self.handles[0],stderr=self.handles[1],creationflags=NO_WINDOW)
        progress_context(server_pid=self.server.pid)
        self.server_state=st['id'];write(logs/'owner.json',{'pid':self.server.pid,'state':st['id'],'argv':list(map(str,argv))})
        end=time.monotonic()+self.cfg['startup_timeout_seconds']
        while time.monotonic()<end:
            if self.server.poll() is not None:raise RuntimeError('IoTDB startup failed: '+str(logs))
            if b'Congratulation, IoTDB is set up successfully.' in out.read_bytes() and listening(self.cfg['iotdb_port']):
                try:self.client('ping',{},logs/'ping',20);return
                except RuntimeError:pass
            time.sleep(.5)
        raise TimeoutError('IoTDB full recovery deadline: '+str(logs))
    def pgtool(self,tool,*args):
        return [PROGRAMS/'postgresql/bin'/(tool + ('.exe' if os.name=='nt' else '')),*args]
    def ensure_pg(self):
        if self.pg:
            progress_context(server_pid=self.pg_owned_pid)
            return
        port=self.cfg['postgresql_port']
        if listening(port):raise RuntimeError('PostgreSQL experiment port occupied; refusing to adopt another instance')
        self.pgdata.parent.mkdir(parents=True,exist_ok=True)
        if not (self.pgdata/'PG_VERSION').exists():
            process(self.pgtool('initdb','-D',self.pgdata,'-U','postgres','-A','trust','--encoding=UTF8','--locale=C'),self.work/'pg-init',180)
        log=self.work/'pg-server';log.mkdir(parents=True,exist_ok=True)
        # Server log/data paths also use ASCII aliases.
        logfile=self.alias/log.relative_to(ROOT)/'postgres.log'
        opts=f'-h 127.0.0.1 -p {port} -c max_connections=20 -c shared_buffers=256MB -c jit=off -c max_parallel_workers_per_gather=0 -c autovacuum=off'
        process(self.pgtool('pg_ctl','-D',self.pgdata,'-l',logfile,'-o',opts,'-w','start'),log/'start',90)
        self.pg=True
        self.pg_owned_pid=int((self.pgdata/'postmaster.pid').read_text().splitlines()[0])
        progress_context(server_pid=self.pg_owned_pid)
        write(log/'owner.json',{'pid':self.pg_owned_pid,'data':str(self.pgdata)})
    def psql(self,db,sql,folder,timeout=None):
        self.ensure_pg()
        return process(self.pgtool('psql','-X','-w','-h','127.0.0.1','-p',self.cfg['postgresql_port'],'-U','postgres','-d',db,
              '-v','ON_ERROR_STOP=1','-qAt','-f','-'),folder,timeout or self.cfg['import_timeout_seconds'],stdin=sql,
              env={**os.environ,'PGCLIENTENCODING':'UTF8'},heartbeat=self.cfg['heartbeat_seconds'])
    def close(self):
        self.stop_iotdb()
        if self.pg:
            pidfile=self.pgdata/'postmaster.pid'
            if pidfile.exists() and int(pidfile.read_text().splitlines()[0])!=self.pg_owned_pid:
                raise RuntimeError('Refusing to stop a PostgreSQL instance with changed ownership')
            folder=self.work/'pg-stop'/uuid.uuid4().hex[:8]
            try:process(self.pgtool('pg_ctl','-D',self.pgdata,'-m','fast','-w','stop'),folder/'fast',20)
            except TimeoutError:
                # Native solver code may not notice PostgreSQL's cancel flag.
                # Immediate stop is confined to this owned private instance.
                process(self.pgtool('pg_ctl','-D',self.pgdata,'-m','immediate','-w','stop'),folder/'immediate',30)
            self.pg=False
            self.pg_owned_pid=None
    def layout_chunks(self,st,folder):
        """Keep exact original pages; no overlapping timestamps inside a chunk.

        Interval colouring separates overlap versions into sorted lanes. Seal each
        original Page explicitly, and seal chunks after at most g Pages per lane.
        Tail chunks may contain fewer Pages. No memtable deduplication is involved.
        """
        pages=rows(Path(st['layout']).parent/'page-manifest.csv')
        pages.sort(key=lambda p:int(p['start_time']))
        if pages and 'chunk_id' in pages[0]:
            if read(st['layout']).get('target_pages_per_chunk')!=st['g']:raise ValueError('Rebuild explicit Page/Chunk assignments for the configured g')
            assigned=collections.defaultdict(list)
            for p in pages:assigned[int(p['chunk_id'])].append(p)
            chunks=[]
            for cid,group in sorted(assigned.items()):
                group.sort(key=lambda p:int(p['page_in_chunk']))
                if not 1<=len(group)<=st['g'] or [int(p['page_in_chunk']) for p in group]!=list(range(len(group))):raise ValueError('Invalid explicit Chunk assignment')
                if any(int(a['end_time'])>=int(b['start_time']) for a,b in zip(group,group[1:])):raise ValueError('Explicit Chunk contains overlapping Pages')
                chunks.append({'file':str(folder/f'{cid+1}-1-0-0.tsfile'),'pages':[p['file'] for p in group]})
            return chunks,pages
        lanes=[]
        for p in pages:
            lane=next((x for x in lanes if int(x[-1]['end_time'])<int(p['start_time'])),None)
            if lane is None:lane=[];lanes.append(lane)
            lane.append(p)
        chunks=[]
        for lane in lanes:
            for i in range(0,len(lane),st['g']):
                group=lane[i:i+st['g']]
                chunks.append({'file':str(folder/f'{len(chunks)+1}-1-0-0.tsfile'),'pages':[p['file'] for p in group]})
        return chunks,pages
    def inspect(self,st,home,folder,expected=None):
        dest=folder/'physical-layout.json'
        process(self.java('JournalInspect',Path(home)/'runtime',dest,st['k']),folder/'inspect',300,
                env={**os.environ,'JAVA_TOOL_OPTIONS':f'-DIOTDB_CONF={Path(home)/"conf"} -DTSFILE_CONF={Path(home)/"conf"}'})
        layout=read(dest);chunks=layout['chunks'];hist=collections.Counter(len(c['pages']) for c in chunks)
        if not chunks:raise ValueError('No physical chunks after import')
        if expected is not None:
            actual=sorted((p['a'],p['b'],p['points']) for c in chunks for p in c['pages'])
            wanted=sorted((int(p['start_time']),int(p['end_time']),int(p['physical_rows'])) for p in expected)
            if actual!=wanted:raise ValueError('8.3 physical Page boundaries changed during load')
            if expected and 'chunk_id' in expected[0]:
                groups=collections.defaultdict(list)
                for p in expected:groups[int(p['chunk_id'])].append((int(p['start_time']),int(p['end_time']),int(p['physical_rows'])))
                intended=sorted(tuple(sorted(group)) for group in groups.values())
                observed=sorted(tuple(sorted((p['a'],p['b'],p['points']) for p in c['pages'])) for c in chunks)
                if observed!=intended:raise ValueError('Physical Page-to-Chunk assignment differs from the explicit manifest')
        if max(hist)>st['g']:raise ValueError('Chunk exceeds configured Page target')
        if sum(hist.values())>1 and st['points']>st['page_points']*st['g'] and max(hist)==1:
            raise ValueError('8.3 multipage layout degenerated to one Page per Chunk')
        layout['actual_pages_per_chunk_histogram']=dict(hist);return layout
    def prepare(self,st):
        base=SCRIPTS/'.state/imports'/self.producer/st['id'];receipt=base/'accepted.json'
        if receipt.exists():
            item=read(receipt)
            if item['state']!=st:raise ValueError('Prepared state configuration changed')
            if st['id'] not in self.verified:
                # Validate frozen physical artifacts and the raw input identity.
                for f,h in {**item.get('frozen_files',{}),**item['input_sha256']}.items():
                    if sha(f)!=h:raise ValueError('Prepared database/input changed: '+f)
                if st['platform']=='postgresql':
                    out,_=self.psql(item['database'],"SELECT json_build_object('points',(SELECT count(*) FROM ts_point),'pages',(SELECT count(*) FROM ts_page),'chunks',(SELECT count(*) FROM ts_chunk));",self.work/'state-checks'/st['id'],60)
                    if json.loads(out.strip())!=item['catalog']:raise ValueError('Prepared PostgreSQL catalog changed')
                self.verified.add(st['id'])
            return item
        attempt=base/uuid.uuid4().hex[:12];attempt.mkdir(parents=True,exist_ok=True)
        log=self.work/'imports'/st['id']/attempt.name;log.mkdir(parents=True,exist_ok=True)
        print(f'[import] {st["id"]}; logical points={st["points"]:,}',flush=True)
        platform=st['platform'];item={'state':st,'attempt':str(attempt),'prepared_at':now()}
        if platform=='iotdb':
            req=dict(st);expected=None
            if st['layout']:
                chunks,expected=self.layout_chunks(st,attempt/'load')
                self.client('layout',{**st,'chunks':chunks},log/'write-tsfiles')
                req['load_files']=[x['file'] for x in chunks]
                write(log/'designed-layout.json',{'chunks':chunks,'original_layout':read(st['layout'])})
            self.start_iotdb(st,attempt)
            self.client('import',req,log/'import');self.stop_iotdb()
            layout=self.inspect(st,attempt,log,expected)
            item.update(home=str(attempt),layout=layout,frozen_files={str(f):sha(f) for f in (attempt/'runtime').rglob('*.tsfile')})
        else:
            csv=attempt/'input.csv';count=0
            progress(f'{platform}/{st["dataset"]} 准备导入文件',0,st['points'],'正在整理 CSV',force=True)
            with csv.open('w',encoding='ascii',newline='\n') as out:
                for source in st['input_files']:
                    with Path(source).open(encoding='utf-8-sig') as inp:
                        for line in inp:
                            try:ts=int(line.split(',')[0])
                            except ValueError:continue
                            if ts>=st['points']:break
                            if ts!=count:raise ValueError('Noncontiguous canonical input')
                            out.write(line if line.endswith('\n') else line+'\n');count+=1
                            if count%8192==0:progress(f'{platform}/{st["dataset"]} 准备导入文件',count,st['points'],f'{count:,}/{st["points"]:,} 点；{Path(source).name}')
            if count!=st['points']:raise ValueError('Input count differs')
            progress(f'{platform}/{st["dataset"]} 准备导入文件',count,st['points'],'CSV 已准备',completed=True)
            progress(f'{platform}/{st["dataset"]} 数据库导入',status='正在导入文件并构建元数据；等待数据库完成',force=True)
            if platform=='rocksdb':
                db=attempt/'db'
                imported,_=process([self.rocks,'import','--db',db,'--ds',1,'--csv',csv,'--k',st['k'],'--l',st['l'],
                    '--page-points',st['page_points'],'--chunk-pages',st['g'],'--iter-build',30,'--seed',st['build_seed'],'--meta-storage','props'],
                    log/'import',self.cfg['import_timeout_seconds'],heartbeat=self.cfg['heartbeat_seconds'])
                if f'imported {st["points"]} points' not in imported:raise ValueError('RocksDB import count differs')
                info,_=process([self.rocks,'info','--db',db],log/'inspect',60)
                item.update(database=str(db),info=info,frozen_files={str(f):sha(f) for f in db.glob('*.sst')})
            else:
                db='exp_'+fingerprint(st)[:16]+'_'+attempt.name[:8]
                self.psql('postgres',f'CREATE DATABASE "{db}";',log/'create',60)
                sqlroot=PROGRAMS/'postgresql/indb/sql'
                sql=(sqlroot/'schema.sql').read_text('utf-8-sig')+'\n'+(sqlroot/'install.sql').read_text('utf-8-sig')
                # Numeric CSV only; SQL stdin avoids filesystem encoding issues.
                sql+='\nALTER TABLE ts_point ALTER COLUMN ds SET DEFAULT 1;\nCOPY ts_point(ts,v) FROM STDIN WITH (FORMAT csv);\n'+csv.read_text('ascii')+'\\.\n'
                sql+=f"SET journal.storage_state='SH';SELECT indb_tsc_build(1,{st['k']},{st['l']},{st['page_points']},{st['g']},30,{st['build_seed']});\nANALYZE;CHECKPOINT;\n"
                self.psql(db,sql,log/'import')
                actual,_=self.psql(db,'SELECT json_build_object(\'points\',(SELECT count(*) FROM ts_point),\'pages\',(SELECT count(*) FROM ts_page),\'chunks\',(SELECT count(*) FROM ts_chunk));',log/'inspect')
                catalog=json.loads(actual.strip())
                if catalog['points']!=st['points']:raise ValueError('PG import count differs')
                item.update(database=db,catalog=catalog)
        if platform!='iotdb':progress(f'{platform}/{st["dataset"]} 数据库导入',1,1,'导入完成',completed=True)
        item['input_sha256']={str(f):sha(f) for f in st['input_files']}
        write(receipt,item);self.verified.add(st['id']);return item
    def worker(self,st,prepared,folder):
        if st['platform']=='iotdb':
            self.start_iotdb(st,prepared['home']);empty=Path(folder)/'request.json';write(empty,{})
            argv=self.java('ExperimentClient','serve','127.0.0.1',self.cfg['iotdb_port'],empty)
        elif st['platform']=='rocksdb':
            progress_context(server_pid=None)
            argv=[self.rocks_worker,prepared['database']]
        else:
            self.ensure_pg();argv=[self.cfg['python'],SCRIPTS/'pg_worker.py',self.alias,self.cfg['postgresql_port'],prepared['database']]
        return Worker(argv,folder,self.cfg['heartbeat_seconds'])
    def query(self,worker,st,request):
        if st['platform']=='rocksdb':
            center=Path(request['out'])/'centers.tsv';center.parent.mkdir(parents=True,exist_ok=True)
            # ASCII alias avoids CRT pathname ambiguity in the C++ worker.
            center=self.alias/center.relative_to(ROOT)
            command=f'{request["method"]} {request["a"]} {request["b"]} {request["theta_page"]} {request["theta_chunk"]} '+json.dumps(str(center))
        else:command=json.dumps(request,ensure_ascii=True)
        offset=self.server_log.stat().st_size if st['platform']=='iotdb' else None
        worker.send(command,request.get('timeout',self.cfg['query_timeout_seconds']))
        result=read(Path(request['out'])/'result.json')
        if st['platform']=='iotdb':
            with self.server_log.open('rb') as stream:
                stream.seek(offset);log=stream.read().decode('utf-8',errors='replace')
            entries=[json.loads(line) for line in re.findall(r'EXPERIMENT_ENGINE:(\{[^\r\n]*\})',log)]
            entries=[x for x in entries if x['query_id']==result['engine_query_id']]
            if sum(x['phase']=='initial' for x in entries)!=1:raise ValueError('Missing/duplicate server engine timer; no client-time fallback')
            engine=sum(x['nanoseconds'] for x in entries)/1e9
            result.update(engine_query_seconds=engine+result.get('algorithm_seconds',0),
                engine_fetch_seconds=engine,engine_timer_segments=entries,
                engine_timer_source='server executeQueryPlan + subsequent FetchResultsTask; monotonic nanoseconds',
                engine_timer_scope='database_read_plus_external_algorithm' if result.get('algorithm_seconds') is not None else 'database_query_execution')
            write(Path(request['out'])/'engine-timer.json',result)
        result.update(primary_metric='engine_query_seconds',primary_seconds=result['engine_query_seconds'])
        write(Path(request['out'])/'result.json',result)
        return result
