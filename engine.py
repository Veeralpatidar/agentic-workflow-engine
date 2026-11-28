"""A bounded asynchronous DAG executor with SQLite checkpoints."""
import asyncio, hashlib, json, logging, sqlite3
from dataclasses import dataclass
from collections import deque
from typing import Callable, Awaitable, Any

log=logging.getLogger(__name__)
@dataclass(frozen=True)
class Task:
    name: str
    tool: str
    deps: tuple[str,...]=()
    retries: int=1
    timeout: float=10
    approval: bool=False

class Workflow:
    def __init__(self,tasks):
        tasks=list(tasks);self.tasks={t.name:t for t in tasks}
        if len(self.tasks)!=len(tasks) or any(not t.name or t.retries<0 or t.timeout<=0 or len(set(t.deps))!=len(t.deps) for t in tasks):raise ValueError('invalid tasks')
        self.children={t.name:[] for t in tasks}; degree={t.name:len(t.deps) for t in tasks}
        for t in tasks:
            for d in t.deps:
                if d not in self.tasks:raise ValueError(f'unknown dependency {d}')
                self.children[d].append(t.name)
        queue=deque(k for k,v in degree.items() if not v);order=[]
        while queue:
            n=queue.popleft();order.append(n)
            for c in self.children[n]:
                degree[c]-=1
                if degree[c]==0:queue.append(c)
        if len(order)!=len(tasks):raise ValueError('cycle detected')
        self.order=order
    def fingerprint(self,inputs,version):
        payload=json.dumps([version,inputs,[vars(self.tasks[n]) for n in sorted(self.tasks)]],sort_keys=True,allow_nan=False)
        return hashlib.sha256(payload.encode()).hexdigest()

class Store:
    def __init__(self,path):
        self.db=sqlite3.connect(path)
        self.db.executescript('CREATE TABLE IF NOT EXISTS runs(id TEXT PRIMARY KEY, fingerprint TEXT); CREATE TABLE IF NOT EXISTS results(run TEXT, task TEXT, value TEXT, PRIMARY KEY(run,task));')
    def start(self,run,fp):
        with self.db:
            self.db.execute('INSERT OR IGNORE INTO runs VALUES(?,?)',(run,fp))
            if self.db.execute('SELECT fingerprint FROM runs WHERE id=?',(run,)).fetchone()[0]!=fp:raise ValueError('run id reused with different inputs, workflow or tool version')
    def load(self,run):return {k:json.loads(v) for k,v in self.db.execute('SELECT task,value FROM results WHERE run=?',(run,))}
    def save(self,run,task,result):
        with self.db:self.db.execute('INSERT OR REPLACE INTO results VALUES(?,?,?)',(run,task,json.dumps(result,allow_nan=False)))
    def close(self):self.db.close()

class Executor:
    def __init__(self,workflow,tools,store,workers=4,version='1'):
        if workers<1:raise ValueError('workers must be positive')
        if any(t.tool not in tools for t in workflow.tasks.values()):raise ValueError('unregistered tool')
        self.workflow=workflow;self.tools=tools;self.store=store;self.workers=workers;self.version=version
    async def run(self,run_id,inputs,approved=()):
        """One executor per run id; tools must be idempotent and JSON serializable."""
        self.store.start(run_id,self.workflow.fingerprint(inputs,self.version)); results=self.store.load(run_id)
        statuses={n:'success' for n in results};approved=set(approved);active={};pending=set(self.workflow.tasks)-set(results)
        async def execute(t):
            context={'input':inputs,'dependencies':{d:results[d] for d in t.deps}}
            for i in range(t.retries+1):
                try:
                    value=await asyncio.wait_for(self.tools[t.tool](context),timeout=t.timeout)
                    self.store.save(run_id,t.name,value);return ('success',value)
                except Exception as exc:
                    log.warning('task %s attempt %d failed (%s)',t.name,i+1,type(exc).__name__)
                    if i<t.retries:await asyncio.sleep(min(.05*2**i,1))
            return ('failed',None)
        try:
            while pending or active:
                for n in self.workflow.order:
                    if n not in pending:continue
                    t=self.workflow.tasks[n]
                    if any(statuses.get(d) in ('failed','blocked','approval_required') for d in t.deps):statuses[n]='blocked';pending.remove(n);continue
                    if not all(d in results for d in t.deps):continue
                    if t.approval and n not in approved:statuses[n]='approval_required';pending.remove(n);continue
                    if len(active)>=self.workers:continue
                    pending.remove(n);active[asyncio.create_task(execute(t))]=n
                if active:
                    done,_=await asyncio.wait(active,return_when=asyncio.FIRST_COMPLETED)
                    for future in done:
                        n=active.pop(future);status,value=future.result();statuses[n]=status
                        if status=='success':results[n]=value
                elif pending:raise RuntimeError('unresolved dependency')
        finally:
            for f in active:f.cancel()
            if active:await asyncio.gather(*active,return_exceptions=True)
        return {'statuses':statuses,'results':results}
