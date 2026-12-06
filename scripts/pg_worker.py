"""Persistent libpq client; connect and query setup stay outside primary timer."""
from runtime import *
import ctypes as C, sys, math

class Connection:
    def __init__(self, alias, port, database):
        bin=PROGRAMS/'postgresql/bin'
        if os.name == "nt": self.dll_directory=os.add_dll_directory(str(bin))
        self.p=C.CDLL(str(bin/'libpq.dll') if os.name=='nt' else str(PROGRAMS/'postgresql/lib/libpq.so.5'))
        signatures={
          'PQconnectdb':(C.c_void_p,[C.c_char_p]),'PQstatus':(C.c_int,[C.c_void_p]),
          'PQerrorMessage':(C.c_char_p,[C.c_void_p]),'PQfinish':(None,[C.c_void_p]),
          'PQexec':(C.c_void_p,[C.c_void_p,C.c_char_p]),'PQresultStatus':(C.c_int,[C.c_void_p]),
          'PQresultErrorMessage':(C.c_char_p,[C.c_void_p]),'PQntuples':(C.c_int,[C.c_void_p]),
          'PQgetisnull':(C.c_int,[C.c_void_p,C.c_int,C.c_int]),
          'PQgetvalue':(C.c_char_p,[C.c_void_p,C.c_int,C.c_int]),'PQclear':(None,[C.c_void_p])}
        for key,(restype,argtypes) in signatures.items():
            f=getattr(self.p,key);f.restype=restype;f.argtypes=argtypes
        self.conn=self.p.PQconnectdb(f'host=127.0.0.1 port={int(port)} dbname={database} user=postgres connect_timeout=30 client_encoding=UTF8'.encode())
        if self.p.PQstatus(self.conn)!=0:
            error=self.p.PQerrorMessage(self.conn).decode(errors='replace');self.close();raise RuntimeError(error)
    def close(self):
        if self.conn:self.p.PQfinish(self.conn);self.conn=None
    def execute(self, sql, numeric=False):
        result=self.p.PQexec(self.conn,sql if isinstance(sql,bytes) else sql.encode())
        try:
            if not result or self.p.PQresultStatus(result) not in (1,2):
                raise RuntimeError(self.p.PQresultErrorMessage(result).decode(errors='replace') if result else 'libpq returned null')
            values=[]
            for i in range(self.p.PQntuples(result)):
                if self.p.PQgetisnull(result,i,0):raise ValueError('null query result')
                v=self.p.PQgetvalue(result,i,0).decode()
                values.append(float(v) if numeric else v)
            return values
        finally:
            if result:self.p.PQclear(result)

def main():
    alias,port,db=sys.argv[1:];c=Connection(alias,port,db)
    try:
        print('@@READY',flush=True)
        for line in sys.stdin:
            if line.strip()=='QUIT':break
            r=json.loads(line);out=Path(r['out']);out.mkdir(parents=True,exist_ok=True)
            c.execute(f"SET statement_timeout={int(r['timeout'])*1000};SET journal.theta_page='{r['theta_page']}';SET journal.theta_chunk='{r['theta_chunk']}';SET journal.ablation='normal';")
            m=('kshape' if r['method'].endswith('K') else 'mshape')+('_raw' if r['method'].startswith('Raw') else '')
            args=f"1,{r['a']},{r['b']}"+('' if m.endswith('_raw') else ",'"+('chunk' if r['method'].startswith('Chunk') else 'page')+"'")
            sql=(f"DO $experiment$ DECLARE started timestamptz; elapsed double precision; centers double precision[]; "
                 f"BEGIN started:=clock_timestamp();centers:=indb_tsc_{m}({args});"
                 "elapsed:=extract(epoch FROM clock_timestamp()-started);"
                 "PERFORM set_config('experiment.engine_result',json_build_object('engine_query_seconds',elapsed,'centers',centers)::text,false);"
                 "END $experiment$;SELECT current_setting('experiment.engine_result');").encode()
            (out/'query.sql').write_bytes(sql)
            start=time.perf_counter_ns();payload=c.execute(sql)
            if len(payload)!=1:raise ValueError('Missing engine timing payload')
            data=json.loads(payload[0]);values=data['centers']
            if not all(math.isfinite(x) for x in values):raise ValueError('nonfinite center')
            elapsed=(time.perf_counter_ns()-start)/1e9
            if len(values)!=r['k']*r['l']:raise ValueError('incomplete centers')
            (out/'centers.tsv').write_text(''.join('\t'.join(map(str,values[i:i+r['l']]))+'\n' for i in range(0,len(values),r['l'])),encoding='ascii')
            write(out/'result.json',{'query_seconds':elapsed,'engine_query_seconds':data['engine_query_seconds'],
                'engine_timer_source':'server clock_timestamp around native indb_tsc function; before result JSON/transfer',
                'engine_timer_scope':'database_query_execution'})
            print('@@DONE',flush=True)
    finally:c.close()

if __name__=='__main__':main()
