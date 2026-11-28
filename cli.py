import argparse,asyncio,json
from pathlib import Path
from engine import Executor,Store
from agents import workflow
async def main():
 p=argparse.ArgumentParser();p.add_argument('file');p.add_argument('--run-id',default='demo');p.add_argument('--db',default='workflow.sqlite');p.add_argument('--workers',type=int,default=4);p.add_argument('--approve',action='store_true');p.add_argument('--model');a=p.parse_args()
 w,tools=workflow(a.model);s=Store(a.db)
 try:print(json.dumps(await Executor(w,tools,s,a.workers,version='1:'+str(a.model)).run(a.run_id,{'text':Path(a.file).read_text()},['review'] if a.approve else []),indent=2))
 finally:s.close()
if __name__=='__main__':asyncio.run(main())
