import asyncio,json,time,tracemalloc,statistics
from engine import Task,Workflow,Store,Executor
async def tool(ctx):await asyncio.sleep(.015);return {'ok':True}
async def run():
 w=Workflow([Task(str(i),'work') for i in range(40)]+[Task('join','work',tuple(str(i) for i in range(40)))]);out={}
 for workers in [1,4,8]:
  times=[];peak=0
  for i in range(3):
   s=Store(':memory:');tracemalloc.start();t=time.perf_counter();r=await Executor(w,{'work':tool},s,workers).run('x',{});times.append(time.perf_counter()-t);_,p=tracemalloc.get_traced_memory();tracemalloc.stop();peak=max(peak,p);assert len(r['results'])==41;s.close()
  out[str(workers)]={'median_seconds':statistics.median(times),'python_peak_kib':peak/1024,'tasks':41}
 out['scope']='40 independent simulated I/O tasks (15 ms sleep) plus join, 3 trials; not LLM latency';return out
if __name__=='__main__':print(json.dumps(asyncio.run(run()),indent=2))
