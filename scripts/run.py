"""One warmup, configurable formal calls, and an all-success arithmetic mean per method."""
from runtime import *
from engines import Engines
from workers import Worker
from make_plan import formal_repeats, query_budget
import argparse, math, traceback, collections, platform, sys

PHASES=('warmup','formal')
SECTIONS=('8.2','8.3','8.4','8.5')

def allocate(results=RESULTS):
    used={int(name[4:]) for name in allocated_rounds(results)}
    number=max(used,default=0)+1;name=f'run_{number:03d}'
    for phase in PHASES:
        for section in SECTIONS:section_phase(results,phase,name,section).mkdir(parents=True,exist_ok=False)
        round_phase(results,phase,name).mkdir(parents=True,exist_ok=True)
    return name,number

def metric(labels,truth):
    pred=[int(x) for x in Path(labels).read_text().split()]
    actual=[x.strip() for x in Path(truth).read_text().splitlines() if x.strip()]
    if len(pred)!=len(actual) or len(pred)<2:raise ValueError('RI label length mismatch')
    cells=collections.Counter(zip(actual,pred));a=collections.Counter(actual);b=collections.Counter(pred)
    pairs=lambda counts:sum(v*(v-1)//2 for v in counts)
    total=len(pred)*(len(pred)-1)//2
    return (total-pairs(a.values())-pairs(b.values())+2*pairs(cells.values()))/total

class Runner:
    def __init__(self,cfg,plan,name,number,results=RESULTS,signature=None,execution_signature=None,meta=None,operations=None):
        self.cfg=cfg;self.plan=plan;self.name=name;self.number=number;self.results=results
        self.signature=signature;self.meta=Path(meta) if meta is not None else round_phase(results,'formal',name)
        self.execution_signature=execution_signature or signature
        self.operations=Path(operations) if operations is not None else SCRIPTS/'.state/operations'/name
        self.eng=Engines(cfg,self.operations)
    def formal_count(self,p):
        return formal_repeats(self.cfg,p['section'])
    def budget(self,p):
        return query_budget(self.cfg,p['section'])
    def policy_measurement(self,r,p):
        """Interpret an old observation under the active budget without rewriting it."""
        if r['status']!='success':return r
        budget=self.budget(p)
        elapsed=max(r.get('query_wall_seconds',r.get('query_seconds',0)),r.get('engine_query_seconds',0))
        if elapsed<=budget:return r
        return {**r,'status':'timeout','primary_seconds':None,'observed_status':'success',
                'policy_timeout_inferred':True,
                'reason':f'Observed call took {elapsed:.6f}s, exceeding the current {budget}s budget; original measurement retained'}
    def warmup_under_policy(self,p,method):
        f=self.final_path('warmup',p,method)
        if not f.exists():return None
        r=read(f);self.validate_measurement(r)
        return self.policy_measurement(r,p)
    def final_path(self,phase,p,method,repeat=None):
        base=section_phase(self.results,phase,self.name,p['section'])/p['id']/method
        return (base/f'repeat_{repeat:03d}' if repeat is not None else base)/'accepted.json'
    def save(self,phase,p,method,result,repeat=None):
        record={**result,'phase':phase,'round':self.name,'point':p['id'],'method':method,
             'section':p['section'],'experiment':p['experiment'],'condition':p['tag'],
             'platform':self.plan['states'][p['state']]['platform'],'dataset':self.plan['states'][p['state']]['dataset'],
             'signature':self.signature,'execution_signature':self.execution_signature,'protocol_revision':self.cfg.get('protocol_revision'),'query_timeout_seconds':self.budget(p),'formal_repeats_expected':self.formal_count(p),'completed_at':now(),'query_a':p['a'],'query_b':p['b']}
        if repeat is not None:record['repeat']=repeat
        write(self.final_path(phase,p,method,repeat),record)
        return record
    def validate_measurement(self,r):
        if r.get('signature')!=self.signature:raise ValueError('Result signature mismatch')
        if r['status']!='success':return
        for key in ('query_seconds','engine_query_seconds'):
            if not isinstance(r.get(key),(int,float)) or not math.isfinite(r[key]) or r[key]<0:
                raise ValueError('Invalid accepted timer: '+key)
        if r.get('primary_metric')!='engine_query_seconds' or r.get('primary_seconds')!=r['engine_query_seconds']:
            raise ValueError('Invalid accepted primary timer')
        artifact=relocated_result(r['artifacts'])
        if r.get('centers_sha256') and sha(artifact/'centers.tsv')!=r['centers_sha256']:
            raise ValueError('Representative artifact changed')
        if r.get('labels_sha256'):
            labels=artifact/('compute/labels.csv' if r['method'] in ('MuSL','Time2Feat') else 'labels.csv')
            if sha(labels)!=r['labels_sha256']:raise ValueError('Label artifact changed')
    def formal_summary(self,p,method):
        paths=[self.final_path('formal',p,method,i) for i in range(1,self.formal_count(p)+1)]
        repeats=[read(f) for f in paths]
        for r in repeats:self.validate_measurement(r)
        repeats=[self.policy_measurement(r,p) for r in repeats]
        warmup=self.warmup_under_policy(p,method)
        warmup_failed=warmup is not None and warmup['status']=='timeout'
        success=not warmup_failed and all(r['status']=='success' for r in repeats)
        result={'status':'success' if success else 'timeout','aggregation':'arithmetic_mean',
            'warmup_status_under_current_protocol':warmup['status'] if warmup else None,'timeout_phase':'warmup' if warmup_failed else ('formal' if not success else None),'policy_reclassified':bool((warmup or {}).get('policy_timeout_inferred') or any(r.get('policy_timeout_inferred') for r in repeats)),'formal_repeats_expected':len(repeats),'formal_repeats_completed':sum(r['status']=='success' for r in repeats),
            'repeat_statuses':[r['status'] for r in repeats],
            'repeat_engine_query_seconds':[r.get('engine_query_seconds') for r in repeats],
            'repeat_record_paths':list(map(str,paths)),'artifacts':str(paths[0].parent.parent),
            'primary_metric':'engine_query_seconds','primary_seconds':None,
            'engine_query_seconds':None,'query_seconds':None,'rand_index':None,
            'engine_timer_scope':next((r.get('engine_timer_scope') for r in repeats if r.get('engine_timer_scope')),None)}
        for index,item in enumerate(repeats,1):
            result[f'formal_{index}_seconds']=item.get('engine_query_seconds')
            result[f'formal_{index}_status']=item['status']
        if success:
            for key in ('engine_query_seconds','query_seconds','engine_fetch_seconds','fetch_seconds','algorithm_seconds',
                        'query_wall_seconds','assignment_seconds','rand_index','ri_seconds'):
                values=[r.get(key) for r in repeats]
                if all(isinstance(v,(int,float)) and math.isfinite(v) for v in values):
                    result[key]=math.fsum(values)/len(values)
            result['primary_seconds']=result['engine_query_seconds']
        else:
            result['reason']=warmup.get('reason','Warmup timed out') if warmup_failed else next(
                (r.get('reason','') for r in repeats if r['status']=='timeout'),
                'Warmup timed out; formal calls were skipped')
        return self.save('formal',p,method,result)
    def report_result(self,p,method,st,r):
        prefix=(f"[结果] §{p['section']} {p['experiment']} | 数据库={st['platform']} | 数据集={st['dataset']} | "
                f"条件={p['tag']}; Q=[{p['a']},{p['b']}]; k={st['k']}; l={st['l']} | 方法={method} | ")
        if r['status']=='success':
            samples=', '.join(f'{v:.6f}' for v in r['repeat_engine_query_seconds'])
            print(prefix+f"{self.formal_count(p)}次正式平均={r['engine_query_seconds']:.6f} 秒 (engine_query_seconds) | 单次=[{samples}] 秒",flush=True)
        else:print(prefix+'结果=timeout | '+r.get('reason',''),flush=True)
    def external(self,method,folder):
        root=self.eng.alias/'scripts/baselines'
        inbox=None
        if method=='Time2Feat':argv=[self.cfg['external_python'],root/'external_worker.py']
        else:
            inbox=self.eng.alias/Path(folder).relative_to(ROOT)/'inbox.json'
            expr="addpath('"+root.as_posix().replace("'","''")+"');external_worker('"+inbox.as_posix().replace("'","''")+"');"
            argv=[self.cfg['octave'],'--no-gui','--quiet','--no-init-file','--no-site-file','--eval',expr]
        return Worker(argv,folder,self.cfg['heartbeat_seconds'],inbox=inbox)
    def measure(self,worker,ext,p,method,st,folder,attempt):
        folder.mkdir(parents=True,exist_ok=True)
        budget=self.budget(p);start=time.monotonic();deadline=start+budget
        request={**p,**{k:st[k] for k in ('k','l')},'method':'fetch' if ext else method,
            'out':str(folder/'fetch') if ext else str(folder),'theta_page':self.cfg['theta_page'],
            'theta_chunk':self.cfg['theta_chunk'],'timeout':budget}
        result=self.eng.query(worker,st,request)
        if ext:
            source=self.eng.alias/(folder/'fetch/fetched.tsv').relative_to(ROOT)
            out=self.eng.alias/(folder/'compute').relative_to(ROOT)
            remaining=deadline-time.monotonic()
            if remaining<=0:raise TimeoutError(f'Single-call budget {budget}s exhausted after database read')
            ext.send(json.dumps({'source':str(source),'out':str(out),'k':st['k'],'seed':self.cfg['seed']}),remaining)
            compute=read(folder/'compute/result.json');fetch=result['query_seconds'];engine_fetch=result['engine_query_seconds']
            result={**compute,'fetch_seconds':fetch,'algorithm_seconds':compute['query_seconds'],
                'query_seconds':fetch+compute['query_seconds'],'engine_query_seconds':engine_fetch+compute['query_seconds'],
                'engine_fetch_seconds':engine_fetch,'engine_timer_scope':'database_read_plus_external_algorithm',
                'engine_timer_source':'IoTDB server engine-read timer + original external algorithm timer'}
            labels=folder/'compute/labels.csv'
        else:labels=folder/'labels.csv'
        elapsed=time.monotonic()-start
        if elapsed>budget:raise TimeoutError(f'Single-call budget {budget}s exceeded: {folder}')
        for key in ('query_seconds','engine_query_seconds'):
            if not isinstance(result.get(key),(int,float)) or not math.isfinite(result[key]) or result[key]<0:
                raise ValueError('Missing/invalid timer: '+key)
        if result['engine_query_seconds']>budget:raise TimeoutError(f'Engine query exceeded {budget}s: {folder}')
        if method in self.cfg['methods']:
            values=[float(v) for v in (folder/'centers.tsv').read_text().split()]
            if len(values)!=st['k']*st['l'] or not all(map(math.isfinite,values)):raise ValueError('Invalid representative matrix')
            result['centers_sha256']=sha(folder/'centers.tsv')
        result.update(status='success',artifacts=str(folder),query_wall_seconds=elapsed,
            primary_metric='engine_query_seconds',primary_seconds=result['engine_query_seconds'],
            primary_timer_boundary=self.cfg['timing'],input_state=st['id'],attempt=attempt,
            theta_page=self.cfg['theta_page'],theta_chunk=self.cfg['theta_chunk'],target_chunk_pages=st['g'])
        if p.get('labels'):
            before=time.perf_counter();result['rand_index']=metric(labels,p['labels']);result['ri_seconds']=time.perf_counter()-before
            result['labels_sha256']=sha(labels)
        return result
    def pair(self,p,method,st,prepared):
        if self.final_path('formal',p,method).exists():return
        attempt=uuid.uuid4().hex[:10];worker=None;ext=None;phase='warmup';repeat=None
        completed=[]
        # Accept previously completed formal calls only with the same signature
        # and intact artifacts. A new process still receives a fresh warmup.
        saved_repeats={}
        for i in range(1,self.formal_count(p)+1):
            path=self.final_path('formal',p,method,i)
            if path.exists():
                r=read(path);self.validate_measurement(r);r=self.policy_measurement(r,p);saved_repeats[i]=r
                if r['status']=='success':completed.append(i)
        warmup_saved=self.warmup_under_policy(p,method)
        warmup_failed=warmup_saved is not None and warmup_saved['status']=='timeout'
        censored=warmup_failed or any(r['status']!='success' for r in saved_repeats.values())
        if censored:
            if not warmup_failed and not any(r['status'] in ('timeout','skipped_warmup_timeout') for r in saved_repeats.values()):
                raise ValueError('Censored group has no timeout evidence')
            for i in range(1,self.formal_count(p)+1):
                if i not in saved_repeats:
                    self.save('formal',p,method,{'status':'skipped_warmup_timeout' if warmup_failed else 'skipped_after_timeout','primary_metric':'engine_query_seconds',
                        'primary_seconds':None,'engine_query_seconds':None,'query_seconds':None,
                        'artifacts':str(self.final_path('formal',p,method,i).parent),'reason':'Warmup exceeds current budget' if warmup_failed else 'Earlier formal call timed out'},i)
        if censored or len(completed)==self.formal_count(p):
            self.report_result(p,method,st,self.formal_summary(p,method));return
        try:
            progress_context(phase='客户端启动')
            progress('启动客户端',status='正在建立当前方法的执行进程',force=True)
            worker=self.eng.worker(st,prepared,self.operations/'clients'/p['id']/method/attempt)
            if method in ('MuSL','Time2Feat'):ext=self.external(method,self.operations/'external'/p['id']/method/attempt)
            progress('启动客户端',completed=True)
            progress_context(phase='预热 1/1')
            progress('聚类查询',status='正在预热；结果尚未返回',force=True)
            folder=self.final_path('warmup',p,method).parent/attempt
            self.save('warmup',p,method,self.measure(worker,ext,p,method,st,folder,attempt))
            progress('聚类查询',completed=True)
            phase='formal'
            for repeat in range(1,self.formal_count(p)+1):
                if repeat in completed:continue
                progress_context(phase=f'正式 {repeat}/{self.formal_count(p)}')
                progress('聚类查询',status='正在正式测试；结果尚未返回',force=True)
                folder=self.final_path('formal',p,method,repeat).parent/attempt
                result=self.measure(worker,ext,p,method,st,folder,attempt)
                self.save('formal',p,method,result,repeat);completed.append(repeat)
                progress('聚类查询',completed=True)
        except TimeoutError as e:
            if worker is None or (method in ('MuSL','Time2Feat') and ext is None):raise
            failed={'status':'timeout','query_seconds':None,'engine_query_seconds':None,
                'primary_metric':'engine_query_seconds','primary_seconds':None,'rand_index':None,
                'reason':str(e),'artifacts':str(folder),'attempt':attempt,'timeout_phase':phase}
            if phase=='warmup':self.save('warmup',p,method,failed)
            else:self.save('formal',p,method,failed,repeat)
            for i in range(1,self.formal_count(p)+1):
                if not self.final_path('formal',p,method,i).exists():
                    self.save('formal',p,method,{**failed,
                        'status':'skipped_warmup_timeout' if phase=='warmup' else 'skipped_after_timeout',
                        'reason':'Warmup timed out' if phase=='warmup' else f'Formal repeat {repeat} timed out',
                        'artifacts':str(self.final_path('formal',p,method,i).parent)},i)
            if st['platform']=='iotdb':self.eng.stop_iotdb()
            if st['platform']=='postgresql':self.eng.close()
        except BaseException as e:
            write(self.operations/'failures'/p['id']/method/(attempt+'.json'),
                {'at':now(),'attempt':attempt,'error_type':type(e).__name__,'reason':str(e),
                 'completed_formal_repeats':completed,'action':'stop; preserve completed repeats; explicit resume required'})
            raise
        finally:
            if worker:worker.close()
            if ext:ext.close()
        result=self.formal_summary(p,method)
        self.report_result(p,method,st,result)
    def run(self):
        try:
            done=0;total=sum(len(p['methods']) for p in self.plan['points'])
            for point_index,p in enumerate(self.plan['points'],1):
                st=self.plan['states'][p['state']]
                progress_context(round=self.name,section=p['section'],platform=st['platform'],dataset=st['dataset'],
                    condition=p['tag'],point_index=point_index,point_total=len(self.plan['points']),
                    task_index=done+1,task_total=total,completed_tasks=done,method='数据准备',phase='导入/布局核验')
                if all(self.final_path('formal',p,m).exists() for m in p['methods']):
                    done+=len(p['methods']);continue
                progress('准备数据',status='准备当前测试点的数据和元数据',force=True)
                prepared=self.eng.prepare(st)
                progress('准备数据',completed=True)
                methods=p['methods'];shift=(self.number-1)%len(methods)
                for m in methods[shift:]+methods[:shift]:
                    progress_context(method=m,task_index=done+1,completed_tasks=done)
                    self.pair(p,m,st,prepared);done+=1
                    progress_context(completed_tasks=done)
                    progress('测试组完成',completed=True)
                    write(self.meta/'progress.json',{'completed_pairs':done,'total_pairs':total,'point':p['id'],'method':m,'updated_at':now()})
            progress_context(phase='汇总核验',completed_tasks=done)
            progress('汇总核验',status='核对结果并生成汇总文件',force=True)
            self.audit()
            progress('汇总核验',completed=True)
        finally:self.eng.close()
    def audit(self):
        missing=[];counts=collections.Counter()
        for phase in PHASES:
            for section in SECTIONS:
                if not any(p['section']==section for p in self.plan['points']):continue
                records=[]
                for p in self.plan['points']:
                    if p['section']!=section:continue
                    for method in p['methods']:
                        file=self.final_path(phase,p,method)
                        if not file.exists():missing.append(str(file));continue
                        r=read(file)
                        self.validate_measurement(r)
                        if phase=='warmup':r=self.policy_measurement(r,p)
                        if phase=='formal':
                            repeats=[read(self.final_path('formal',p,method,i)) for i in range(1,self.formal_count(p)+1)]
                            for item in repeats:self.validate_measurement(item)
                            repeats=[self.policy_measurement(item,p) for item in repeats]
                            warmup=self.warmup_under_policy(p,method)
                            if r['status']=='success':
                                if not all(item['status']=='success' for item in repeats):raise ValueError('Mean includes unsuccessful repeat')
                                mean=math.fsum(item['engine_query_seconds'] for item in repeats)/len(repeats)
                                if r['engine_query_seconds']!=mean:raise ValueError('Formal mean does not match individual records')
                            elif not ((warmup is not None and warmup['status']=='timeout') or any(item['status']=='timeout' or item['status']=='skipped_warmup_timeout' for item in repeats)):
                                raise ValueError('Timeout summary has no timeout evidence')
                        counts[phase+'/'+r['status']]+=1
                        records.append({k:r.get(k) for k in ['round','section','experiment','point','platform','dataset','condition','method','status','primary_metric','engine_query_seconds','query_seconds','aggregation','formal_repeats_expected','formal_repeats_completed','query_timeout_seconds','protocol_revision','policy_reclassified',*[f'formal_{i}_{field}' for field in ('seconds','status') for i in range(1,self.formal_count(p)+1)],'repeat_statuses','repeat_engine_query_seconds','engine_fetch_seconds','algorithm_seconds','engine_timer_scope','rand_index','query_a','query_b','artifacts','reason']})
                table(section_phase(self.results,phase,self.name,section)/'results.csv',records)
        report={'completed_at':now(),'selected_sections':sorted({p['section'] for p in self.plan['points']}),'complete':not missing,'primary_metric':'engine_query_seconds','counts':dict(counts),'missing':missing,
                'all_success':not missing and all(k.endswith('/success') for k in counts),
                'expected_method_groups_per_phase':sum(len(p['methods']) for p in self.plan['points']),
                'expected_warmup_calls':sum(len(p['methods']) for p in self.plan['points']),
                'expected_formal_calls':sum(len(p['methods'])*self.formal_count(p) for p in self.plan['points'])}
        write(self.meta/'audit.json',report)
        if missing:raise RuntimeError(f'Audit missing {len(missing)} records')
        print(json.dumps(report,ensure_ascii=False),flush=True)
