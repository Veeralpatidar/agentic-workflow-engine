import asyncio
import pytest
from engine import Task,Workflow,Store,Executor

def test_cycle():
 with pytest.raises(ValueError):Workflow([Task('a','x',('b',)),Task('b','x',('a',))])
def test_checkpoint_approval_retry(tmp_path):
 async def run():
  calls=[]
  async def tool(ctx):
   calls.append(1)
   if len(calls)==1:raise RuntimeError('retry')
   return {'x':1}
  w=Workflow([Task('a','x'),Task('b','x',('a',),approval=True)]);s=Store(tmp_path/'state.db');e=Executor(w,{'x':tool},s)
  r=await e.run('run',{});assert r['statuses']=={'a':'success','b':'approval_required'};assert len(calls)==2;s.close()
  s=Store(tmp_path/'state.db');e=Executor(w,{'x':tool},s);r=await e.run('run',{},['b']);assert len(r['results'])==2 and len(calls)==3
  with pytest.raises(ValueError):await e.run('run',{'changed':1})
  s.close()
 asyncio.run(run())
def test_failure_blocks_descendant():
 async def run():
  async def fail(ctx):raise ValueError()
  s=Store(':memory:');r=await Executor(Workflow([Task('a','x',retries=0),Task('b','x',('a',))]),{'x':fail},s).run('r',{});assert r['statuses']=={'a':'failed','b':'blocked'};s.close()
 asyncio.run(run())
def test_concurrency_bound():
 async def run():
  active=peak=0
  async def tool(ctx):
   nonlocal active,peak
   active+=1;peak=max(peak,active);await asyncio.sleep(.01);active-=1;return True
  s=Store(':memory:');r=await Executor(Workflow([Task(str(i),'x') for i in range(8)]),{'x':tool},s,3).run('r',{});assert peak==3 and len(r['results'])==8;s.close()
 asyncio.run(run())
