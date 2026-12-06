"""Keep one client alive for a method's warmup and formal calls."""
from runtime import *
import threading,queue,re

class Worker:
    def __init__(self,argv,folder,heartbeat=0,ready='@@READY',inbox=None):
        self.folder=Path(folder);self.folder.mkdir(parents=True,exist_ok=True)
        self.err=(self.folder/'stderr.log').open('wb');self.out=(self.folder/'stdout.log').open('w',encoding='utf-8')
        self.queue=queue.Queue()
        self.inbox=Path(inbox) if inbox else None
        self.proc=subprocess.Popen(list(map(str,argv)),stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=self.err,
            text=True,encoding='utf-8',errors='replace',bufsize=1,creationflags=NO_WINDOW)
        progress_context(client_pid=self.proc.pid)
        self.thread=threading.Thread(target=self._read,daemon=True);self.thread.start()
        write(self.folder/'owner.json',{'pid':self.proc.pid,'argv':list(map(str,argv)),'started_at':now()})
        try:self.wait(ready,120)
        except BaseException:self.close();raise
    def _read(self):
        for line in self.proc.stdout:
            self.out.write(line);self.out.flush();self.queue.put(line.strip())
        self.queue.put(None)
    def wait(self,marker,timeout):
        start=time.monotonic();last_ui=0
        while True:
            remaining=timeout-(time.monotonic()-start)
            if remaining<=0:raise TimeoutError(f'Query budget {timeout}s exceeded: {self.folder}')
            try:line=self.queue.get(timeout=min(1,remaining))
            except queue.Empty:line=''
            if line is None:
                error=(self.folder/'stderr.log').read_text('utf-8',errors='replace')[-2500:]
                iotdb=re.search(r'^@@IOTDB_QUERY_TIMEOUT@@ budget_ms=(\d+)\s*$',error,re.M)
                if iotdb and marker=='@@DONE':
                    requested=int(iotdb.group(1))/1000.0
                    tolerance=min(2.0,max(.05,timeout*.001))
                    elapsed=time.monotonic()-start
                    if abs(requested-timeout)<=.002 and elapsed>=timeout-tolerance:
                        raise TimeoutError(f'IoTDB query budget {requested}s exceeded: {self.folder}')
                    raise RuntimeError(f'IoTDB reported timeout before the requested budget or with a mismatched budget: requested={requested}s, expected={timeout}s, elapsed={elapsed:.3f}s; {self.folder}')
                if 'canceling statement due to statement timeout' in error:raise TimeoutError('PostgreSQL statement budget: '+str(self.folder))
                raise RuntimeError(f'Worker exited: {self.folder}\n'+error)
            if line==marker:return
            if time.monotonic()-last_ui>=1:
                progress('启动客户端' if marker=='@@READY' else '聚类查询',status='执行中；结果尚未返回',
                    client_pid=self.proc.pid,elapsed_seconds=time.monotonic()-start,force=True)
                last_ui=time.monotonic()
    def send(self,text,timeout):
        if self.inbox:write(self.inbox,json.loads(text))
        else:self.proc.stdin.write(text+'\n');self.proc.stdin.flush()
        self.wait('@@DONE',timeout)
    def close(self):
        if self.proc.poll() is None:
            try:
                if self.inbox:write(self.inbox,{'action':'quit'})
                else:self.proc.stdin.write('QUIT\n');self.proc.stdin.flush()
                self.proc.wait(timeout=3)
            except (OSError,subprocess.TimeoutExpired):kill_tree(self.proc)
        self.thread.join(timeout=3)
        try:
            self.proc.stdin.close()
        except OSError:
            pass  # The worker may already have exited and closed its pipe.
        self.proc.stdout.close();self.err.close();self.out.close()
