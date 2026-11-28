"""Loopback source daemon: durable jobs, owned Pi execution and explicit receipts."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import signal
import sqlite3
import threading
import time
from urllib.parse import urlsplit, parse_qs
import uuid
from .results import SCHEMA
from .event_catalog import catalog, validate_task
from .orchestration import Orchestrator


# Clues and radar share one serial queue. Starts within this window after claim
# retain the full timeout. Later starts receive a reduced budget, until the
# absolute ceiling claim + timeout + QUEUE_WAIT_LIMIT. The workbench waits for
# that same total wall clock ceiling (scheduled_tasks.SOURCE_QUEUE_WAIT).
QUEUE_WAIT_LIMIT=1800
# While this many radar messages are still pending, a queued radar job runs
# first and a clues job yields after CLUE_SHARE_SECONDS, so the radar backlog
# gets most of the shared model without starving clues.
RADAR_BACKLOG_VERSIONS=2000
CLUE_SHARE_SECONDS=900


def stamp():return datetime.now(timezone.utc).isoformat()
def identity(value):
    if not isinstance(value,str) or not re.fullmatch('[a-f0-9]{32}',value):raise ValueError('运行编号无效')
    return value


class Jobs:
    def __init__(self, runtime, model_config, *, autostart=True):
        self.runtime=runtime
        reader=getattr(getattr(runtime,'source',None),'reader',None)
        if reader:
            reader.clue_status_compute=runtime.source.clues.status
        self.orchestra=Orchestrator(runtime, getattr(runtime,'event_processors',None))
        self.config_path=Path(model_config)
        self.root=runtime.workspace/'wechat-source'
        self.root.mkdir(mode=0o700,exist_ok=True);self.root.chmod(0o700)
        self.path=self.root/'jobs.db'
        self.lock=threading.RLock();self.stop=threading.Event();self.cancel={}
        with self.db() as db:
            db.executescript('CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY,kind TEXT,task_id TEXT,task TEXT,status TEXT,created_at TEXT,started_at TEXT,finished_at TEXT,exit_code INTEGER,output TEXT);')
            db.execute("UPDATE jobs SET status='interrupted',finished_at=?,output=? WHERE status IN ('running','queued') AND kind!='source_events'",(stamp(),'来源服务重启；已完成检查点保留，下一次任务续跑'))
            self.recover_native(db)
        self.path.chmod(0o600)
        self.thread=None
        if autostart:
            self.thread=threading.Thread(target=self.loop,daemon=True);self.thread.start()

    def recover_native(self,db):
        from .event_catalog import NAMES
        for row in db.execute("SELECT * FROM jobs WHERE kind='source_events' AND status IN ('running','queued')").fetchall():
            task=validate_task(json.loads(row['task']))
            events=self.orchestra.ledger.result(row['id'])
            if row['status']=='queued' and not events and task.get('execution_deadline_at',datetime.fromisoformat(row['created_at']).timestamp()+task['timeout'])>time.time():continue
            with self.orchestra.ledger.db() as ledger:
                uncertain=bool(ledger.execute("SELECT 1 FROM steps WHERE run_id=? AND state='running'",(row['id'],)).fetchone())
            done={e['event'] for e in events}
            complete=not uncertain and done==set(task['events'])
            for number in task['events']:
                if number not in done:events.append({'event':number,'name':NAMES[number],'status':'skipped','reason':'来源重启前未开始，检查点未推进','duration_ms':0})
            status=('partial' if any(e['status'] not in ('succeeded','skipped') for e in events) else 'succeeded') if complete else 'interrupted'
            output=json.dumps({'source':'wechat','events':events,'receipt_pending':uncertain,'has_more':not complete},ensure_ascii=False)
            db.execute('UPDATE jobs SET status=?,finished_at=?,exit_code=?,output=? WHERE id=?',(status,stamp(),0 if status=='succeeded' else None,output,row['id']))

    @contextmanager
    def db(self, timeout=20):
        db=sqlite3.connect(self.path,timeout=timeout);db.row_factory=sqlite3.Row
        try:
            with db:yield db
        finally:db.close()

    def task(self, kind, run_id=None, task_id=None):
        path=self.runtime.workspace/'schedules/tasks.db'
        with sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=10) as db:
            db.row_factory=sqlite3.Row
            if run_id:
                row=db.execute('SELECT task_id,snapshot,started_at FROM runs WHERE id=?',(identity(run_id),)).fetchone()
                if not row or row['task_id']!=identity(task_id):raise ValueError('调度运行快照不存在或任务不一致')
                task=json.loads(row['snapshot']);tid=row['task_id']
                started=datetime.fromisoformat(row['started_at']).timestamp()
            else:
                rows=[r for r in db.execute('SELECT id,data FROM tasks') if json.loads(r['data']).get('kind')==('wechat_clues' if kind=='clues' else 'wechat_radar')]
                if task_id:rows=[r for r in rows if r['id']==identity(task_id)]
                if len(rows)!=1:raise ValueError('需要唯一已配置的微信来源任务')
                tid=rows[0]['id'];task=json.loads(rows[0]['data'])
                if not task.get('enabled'):raise ValueError('该微信来源任务已暂停，请在任务管理中启用')
                task['execution_trigger']='manual'
                started=time.time()
        if kind=='source_events':
            task=validate_task(task)
        elif task.get('kind')!=('wechat_clues' if kind=='clues' else 'wechat_radar'):raise ValueError('微信来源任务类型不一致')
        if type(task.get('timeout')) is not int or not 5<=task['timeout']<=1800 or task.get('allow_commands'):
            raise ValueError('微信任务执行配置无效')
        # Private server-derived expiry; never accept a caller's budget override.
        task['execution_deadline_at']=started+task['timeout']
        return tid,task

    def submit_backfill(self,payload):
        # Same trusted loopback endpoint, but an explicit immutable manifest is
        # allowed only for this background job. All execution settings come from
        # the existing enabled WeChat clues task, never from this request.
        if set(payload)!={'kind','run_id','task_id','backfill_id','sources'}:raise ValueError('回补须绑定任务、运行编号、回补编号和来源清单')
        rid=identity(payload['run_id']);tid=identity(payload['task_id'])
        sources=payload['sources'];job_id=payload['backfill_id']
        if not isinstance(sources,list) or not 1<=len(sources)<=200:raise ValueError('回补来源清单须为1至200个指定版本')
        if not isinstance(job_id,str) or not job_id or len(job_id)>120:raise ValueError('回补任务编号无效')
        frozen=json.loads(json.dumps(sources))
        with self.lock,self.db() as db:
            db.execute('BEGIN IMMEDIATE')
            previous=db.execute('SELECT * FROM jobs WHERE id=?',(rid,)).fetchone()
            if previous:
                before=json.loads(previous['task'])
                if previous['kind']!='backfill' or previous['task_id']!=tid or before.get('_backfill_id')!=job_id or before.get('_backfill_sources')!=frozen:raise ValueError('运行编号已绑定不同的回补清单或任务')
                return self.receipt(previous)
            configured,task=self.task('clues',task_id=tid)
            if configured!=tid:raise ValueError('回补未绑定已配置的微信线索任务')
            task={**task,'_backfill_id':job_id,'_backfill_sources':frozen,'_backfill_task_id':tid}
            active=db.execute("SELECT * FROM jobs WHERE kind='backfill' AND status IN ('queued','running') ORDER BY rowid LIMIT 1").fetchone()
            if active:
                before=json.loads(active['task'])
                if active['task_id']!=tid or any(before.get(k)!=task.get(k) for k in ('_backfill_id','_backfill_sources','profile_id','timeout','body')):raise ValueError('已有另一回补批次运行，请等待其回执')
                raise ValueError('回补已有批次运行，请读取其回执；下一批须等本批结束并使用新的运行编号')
            config=self.model(task)
            binding=self.runtime.source.clues.backfill_binding(tid,task,config)
            self.runtime.source.clues.queue_backfill(job_id,frozen,config,binding=binding)
            db.execute('INSERT INTO jobs VALUES(?,?,?,?,?,?,?,?,?,?)',(rid,'backfill',tid,json.dumps(task,ensure_ascii=False),'queued',stamp(),None,None,None,''))
        return self.get(rid)

    def submit(self, payload):
        if isinstance(payload,dict) and payload.get('kind')=='backfill':return self.submit_backfill(payload)
        if not isinstance(payload,dict) or set(payload)-{'kind','run_id','task_id'} or payload.get('kind') not in ('clues','radar','source_events'):
            raise ValueError('只能触发已配置的微信来源任务，不接受模型、命令或范围覆盖')
        if bool(payload.get('run_id'))!=bool(payload.get('task_id')):raise ValueError('调度编号与任务编号须同时提供')
        if payload['kind']=='source_events' and not payload.get('run_id'):raise ValueError('编排必须绑定已保存的调度运行快照')
        kind=payload['kind'];rid=payload.get('run_id') or uuid.uuid4().hex
        tid,task=self.task(kind,payload.get('run_id'),payload.get('task_id'))
        with self.lock,self.db() as db:
            db.execute('BEGIN IMMEDIATE')
            previous=db.execute('SELECT * FROM jobs WHERE id=?',(rid,)).fetchone()
            if previous:
                if previous['kind']!=kind or previous['task_id']!=tid:raise ValueError('运行编号已属于另一个任务')
                return self.receipt(previous)
            active=db.execute("SELECT * FROM jobs WHERE kind=? AND status IN ('queued','running')",(kind,)).fetchone()
            if active and kind!='source_events':
                # Reattach after a workbench restart. Never create a second source analysis.
                if active['task_id']!=tid or any(json.loads(active['task']).get(key)!=task.get(key) for key in ('profile_id','radar_since','wechat_mode','wechat_review','timeout','body')):
                    raise ValueError('微信来源已有另一配置的任务运行')
                return {**self.receipt(active),'reattached':True}
            db.execute('INSERT INTO jobs VALUES(?,?,?,?,?,?,?,?,?,?)',(rid,kind,tid,json.dumps(task,ensure_ascii=False),'queued',stamp(),None,None,None,''))
        return self.get(rid)

    def receipt(self,row, live_events=True):
        task=json.loads(row['task'])
        output=row['output']
        if live_events and row['kind']=='source_events' and row['status'] in ('queued','running'):
            from .event_catalog import NAMES
            saved={}
            with self.orchestra.ledger.db() as ledger:
                for step in ledger.execute('SELECT * FROM steps WHERE run_id=?',(row['id'],)):
                    saved[step['event']]=(json.loads(step['result']) if step['result'] else
                        {'event':step['event'],'name':NAMES[step['event']],'status':'running','reason':'执行中，最终回执尚未返回'})
            output=json.dumps({'source':'wechat','source_run_id':row['id'],'receipt_pending':True,
                'events':[saved.get(n,{'event':n,'name':NAMES[n],'status':'queued','reason':'尚未开始'}) for n in task['events']]},ensure_ascii=False)
        return {'schema':SCHEMA,'source':'wechat','owner':'wechat-assistant','executor':'wechat-source-daemon',
                'run_id':row['id'],'task_id':row['task_id'],'kind':row['kind'],'status':row['status'],
                'profile_id':task.get('profile_id'),'created_at':row['created_at'],'started_at':row['started_at'],
                'finished_at':row['finished_at'],'exit_code':row['exit_code'],'output':output}

    def get(self,rid):
        with self.db(timeout=.1) as db:row=db.execute('SELECT * FROM jobs WHERE id=?',(identity(rid),)).fetchone()
        if not row:raise ValueError('微信来源运行不存在')
        return self.receipt(row)

    def cancel_job(self,rid):
        identity(rid)
        with self.lock,self.db() as db:
            row=db.execute('SELECT * FROM jobs WHERE id=?',(rid,)).fetchone()
            if not row:raise ValueError('微信来源运行不存在')
            if row['status']=='queued':
                output='排队期间停止，未发送原文'
                if row['kind']=='source_events':
                    from .event_catalog import NAMES
                    output=json.dumps({'source':'wechat','events':[{'event':n,'name':NAMES[n],'status':'skipped','reason':'排队期间停止，未发送原文','duration_ms':0} for n in json.loads(row['task'])['events']]},ensure_ascii=False)
                db.execute("UPDATE jobs SET status='cancelled',finished_at=?,output=? WHERE id=?",(stamp(),output,rid))
            if rid in self.cancel:self.cancel[rid].set()
        return self.get(rid)

    def model(self,task):
        # Reference the existing private registry, never persist or return its secrets.
        from model_settings import find_profile,profile_document,public_config,DEFAULTS
        doc=profile_document(json.loads(self.config_path.read_text()))
        config={**DEFAULTS,**find_profile(doc,task['profile_id'])['config']}
        if not public_config(config)['configured']:raise ValueError('微信任务所选模型尚未配置')
        if task.get('kind')=='source_events':
            from .event_catalog import private_route_allowed
            with sqlite3.connect((self.runtime.workspace/'schedules/tasks.db').resolve().as_uri()+'?mode=ro',uri=True) as db:
                tasks=[json.loads(row[0]) for row in db.execute('SELECT data FROM tasks')]
            if not private_route_allowed(config,task['profile_id'],tasks):raise ValueError('微信私密资料模型须复用已登记的微信任务配置')
            config['_wechat_registered_route']=True
        return config

    def radar_backlog(self):
        try:
            pending=json.loads((self.runtime.workspace/'radar-analysis/analysis-status.json').read_text()).get('pending_versions')
        except (OSError,ValueError,AttributeError):return False
        return type(pending) is int and pending>=RADAR_BACKLOG_VERSIONS

    def fresh_clue_backlog(self,row,task,config):
        clues=getattr(getattr(self.runtime,'source',None),'clues',None)
        if not clues or not hasattr(clues,'_intake_query'):return False
        # Use the same source-owned eligibility as analysis, including parked
        # retries and claimed grants. This also works with the pre-R5 pipeline.
        with clues.db() as db:
            cte,params,_=clues._intake_query(db,ready_only=True,model=config['model'],run_id=row['id'],
                manual=task.get('execution_trigger')=='manual')
            return bool(db.execute(cte+'SELECT 1 FROM intake WHERE lane=0 LIMIT 1',params).fetchone())

    def loop(self):
        while not self.stop.wait(.2):
            with self.lock,self.db() as db:
                rows=db.execute("SELECT * FROM jobs WHERE status='queued' ORDER BY rowid").fetchall()
                if not rows:continue
                row=next((item for item in rows if item['kind']!='backfill'),rows[0])
                if row['kind']=='clues' and len(rows)>1 and self.radar_backlog():
                    row=next((r for r in rows if r['kind']=='radar'),row)
                cancel=threading.Event();self.cancel[row['id']]=cancel
                db.execute("UPDATE jobs SET status='running',started_at=? WHERE id=?",(stamp(),row['id']))
            try:
                status,code,output=self.run_job(row,cancel)
            except Exception as exc:
                status,code,output='failed',None,(str(exc) if isinstance(exc,ValueError) else '微信来源执行异常；检查点保留，请检查本机来源服务')
            with self.lock,self.db() as db:
                db.execute('UPDATE jobs SET status=?,finished_at=?,exit_code=?,output=? WHERE id=?',(status,stamp(),code,output,row['id']))
                self.cancel.pop(row['id'],None)
            reader = getattr(getattr(self.runtime,'source',None), 'reader', None)
            if reader: reader.invalidate_status()

    def run_job(self,row,cancel):
        task=json.loads(row['task'])
        # Legacy jobs use creation as the start of the same total wall clock ceiling.
        expires=task.get('execution_deadline_at',datetime.fromisoformat(row['created_at']).timestamp()+task['timeout'])
        if row['kind'] in ('clues','radar','backfill'):
            remaining=min(task['timeout'],expires+QUEUE_WAIT_LIMIT-time.time())
        else:
            remaining=min(task['timeout'],expires-time.time())
        if cancel.is_set():
            return 'cancelled',None,json.dumps({'state':'排队期间停止，本批未发送','error_kind':'cancelled','has_more':True,'format':{},'dropped_items':{}},ensure_ascii=False)
        if remaining<=0:
            return 'timeout',None,json.dumps({'state':'调度绝对期限已到；排队任务未发送，检查点保留，下轮继续','error_kind':'queue_expired','has_more':True,'format':{},'dropped_items':{}},ensure_ascii=False)
        started=time.monotonic()
        deadline=started+remaining
        config=self.model(task)
        if row['kind']=='clues' and self.radar_backlog() and not self.fresh_clue_backlog(row,task,config):
            deadline=min(deadline,started+CLUE_SHARE_SECONDS)
        if time.monotonic()>=deadline:
            return 'timeout',None,json.dumps({'state':'准备模型期间绝对期限已到，本批未发送','error_kind':'queue_expired','has_more':True,'format':{},'dropped_items':{}},ensure_ascii=False)
        if row['kind']=='backfill':
            self.runtime.source.clues.check_backfill_binding(task['_backfill_id'],self.runtime.source.clues.backfill_binding(row['task_id'],task,config))
            return self.runtime.source.clues.analyze_backfill(row['id'],task,cancel,config,deadline,task['_backfill_id'])
        if row['kind']=='source_events':return self.orchestra.execute(row['id'],task,cancel,config,deadline)
        processors=getattr(self.runtime,'orchestration_processors',None)
        native=False
        if processors is not None:
            with self.orchestra.ledger.db() as ledger:
                native=ledger.execute('SELECT 1 FROM steps LIMIT 1').fetchone()
        if processors is not None and native:
            return processors.legacy(row['kind'],row['id'],task,cancel,config,deadline,self.orchestra)
        fn=self.runtime.source.analyze_clues if row['kind']=='clues' else self.runtime.source.analyze_radar
        return fn(row['id'],task,cancel,config,deadline)

    def status(self):
        reader=getattr(self.runtime.source,'reader',None)
        data=reader.cached_status() if reader else self.runtime.source.status()
        for name in ('clues','radar'):
            processor=getattr(self.runtime.source,name,None)
            if processor is not None and hasattr(processor,'lock'):
                data['stages'][name]['running']=processor.lock.locked()
        # Bounded light ledger reads. A busy ledger cannot make the heartbeat
        # wait for a synchronous writer; unknown/old jobs are never called empty.
        errors=[]
        try:
            with self.db(timeout=.1) as db:
                rows=db.execute("SELECT * FROM jobs WHERE status IN ('running','queued') ORDER BY rowid").fetchall()
            jobs=[self.receipt(row,live_events=False) for row in rows]
            self._status_jobs=jobs
            jobs_stale=False
        except sqlite3.Error:
            jobs=getattr(self,'_status_jobs',None)
            jobs_stale=True
            errors.append('作业状态读取暂不可用，保留上次值')
        tasks=[]
        try:
            # This is display-only model metadata. Execution still goes through
            # model(), including the registered private-route validation.
            from model_settings import profile_document,find_profile,DEFAULTS
            try: model_doc=profile_document(json.loads(self.config_path.read_text()))
            except (ValueError,OSError): model_doc=None
            path=self.runtime.workspace/'schedules/tasks.db'
            with sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=.1) as db:
                task_rows=db.execute('SELECT id,data FROM tasks').fetchall()
            with self.db(timeout=.1) as ledger:
                for tid,raw in task_rows:
                    task=json.loads(raw)
                    if task.get('kind') not in ('wechat_clues','wechat_radar','source_events'):continue
                    try:model=({**DEFAULTS,**find_profile(model_doc,task['profile_id'])['config']})['model']
                    except (ValueError,TypeError,KeyError):model='模型配置不可用'
                    last=ledger.execute('SELECT * FROM jobs WHERE task_id=? ORDER BY rowid DESC LIMIT 1',(tid,)).fetchone()
                    running=bool(last and last['status'] in ('running','queued'))
                    tasks.append({k:task.get(k) for k in ('kind','name','enabled','frequency','minutes','radar_since')} | {
                        'id':tid,'model_name':model,'running':running,'waiting_for_model':bool(last and last['status']=='queued'),
                        'last_run':None if not last else {'status':last['status'],'started_at':last['started_at'] or last['created_at'],'finished_at':last['finished_at']}})
            self._status_tasks=tasks
            tasks_stale=False
        except (sqlite3.Error,ValueError,OSError,TypeError):
            tasks=getattr(self,'_status_tasks',None)
            tasks_stale=True
            errors.append('定时任务状态读取暂不可用，保留上次值')
        data.update(executor='wechat-source-daemon',pid=os.getpid(),jobs=jobs,tasks=tasks,
                    jobs_stale=jobs_stale,tasks_stale=tasks_stale)
        if errors:data.update(available=False,error='；'.join(errors),error_stage='source_light_status',error_kind='unavailable')
        return data

    def close(self):
        self.stop.set()
        with self.lock:
            for cancel in self.cancel.values():cancel.set()
        if self.thread:self.thread.join(8)
        reader = getattr(getattr(self.runtime,'source',None), 'reader', None)
        if reader: reader.close_status_cache()
        self.runtime.knowledge.capture.close()


class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args):pass
    def reply(self,status,data):
        payload=json.dumps(data,ensure_ascii=False).encode()
        self.send_response(status);self.send_header('Content-Type','application/json; charset=utf-8')
        self.send_header('Cache-Control','no-store');self.send_header('Content-Length',str(len(payload)))
        self.end_headers();self.wfile.write(payload)
    def trusted(self,write=False):
        base='http://127.0.0.1:'+str(self.server.server_port)
        return self.headers.get('Host')=='127.0.0.1:'+str(self.server.server_port) and (not write or (self.headers.get('Origin')==base and self.headers.get('X-Wechat-Source')=='1'))
    def do_GET(self):
        if not self.trusted():return self.reply(403,{'error':'仅允许本机来源服务访问'})
        parts=urlsplit(self.path);args=parse_qs(parts.query,keep_blank_values=True);jobs=self.server.jobs
        try:
            if parts.path=='/api/source/events':return self.reply(200,{'schema':SCHEMA,'owner':'wechat-assistant',**catalog()})
            if parts.path=='/api/source/status':return self.reply(200,jobs.status())
            if parts.path=='/api/source/clue-status':
                reader=getattr(jobs.runtime.source,'reader',None)
                if reader:
                    data=reader.cached_clue_status()
                    data['busy']=jobs.runtime.source.clues.lock.locked()
                    return self.reply(200,data)
                return self.reply(200,jobs.runtime.source.clue_status())
            if parts.path=='/api/source/results':
                if set(args)-{'kind','q','category','offset','limit'} or any(len(v)!=1 for v in args.values()):raise ValueError('查询参数无效')
                return self.reply(200,jobs.runtime.source.results(kind=args.get('kind',['clues'])[0],query=args.get('q',[''])[0],category=args.get('category',[''])[0],offset=args.get('offset',[0])[0],limit=args.get('limit',[30])[0]))
            if parts.path=='/api/source/event-outputs':
                if set(args)-{'run_id','event','offset'} or any(len(v)!=1 for v in args.values()):raise ValueError('事件输出查询参数无效')
                return self.reply(200,{'schema':SCHEMA,'owner':'wechat-assistant',**jobs.orchestra.ledger.outputs(args.get('run_id',[''])[0],int(args.get('event',['0'])[0]),int(args.get('offset',['0'])[0]))})
            if parts.path=='/api/source/capture':return self.reply(200,jobs.runtime.knowledge.capture.status())
            if parts.path=='/api/source/radar-quarantine':
                if set(args)-{'limit'} or any(len(v)!=1 for v in args.values()):raise ValueError('隔离列表参数无效')
                return self.reply(200,jobs.runtime.source.radar_quarantine(int(args['limit'][0]) if args.get('limit') else 50))
            if parts.path.startswith('/api/source/jobs/'):
                rid=parts.path.rsplit('/',1)[1]
                if args:
                    if set(args)-{'event','offset'} or any(len(v)!=1 for v in args.values()) or 'event' not in args:raise ValueError('事件输出查询参数无效')
                    return self.reply(200,{'schema':SCHEMA,'owner':'wechat-assistant',**jobs.orchestra.ledger.outputs(rid,int(args['event'][0]),int(args.get('offset',['0'])[0]))})
                return self.reply(200,jobs.get(rid))
            return self.reply(404,{'error':'来源接口不存在'})
        except (ValueError,OSError,sqlite3.Error):return self.reply(503,{'schema':SCHEMA,'owner':'wechat-assistant','available':False,'error_stage':'source_read','error_kind':'unavailable','error':'微信来源读取失败或参数无效；不能据此判断没有微信信息'})
    def do_POST(self):
        if not self.trusted(True):return self.reply(403,{'error':'来源写请求须来自本机并携带来源标识'})
        try:
            length=int(self.headers.get('Content-Length','0'))
            if not 0<length<=65536:raise ValueError('请求大小无效')
            payload=json.loads(self.rfile.read(length));path=urlsplit(self.path).path;jobs=self.server.jobs
            if length>4096 and (path!='/api/source/run' or not isinstance(payload,dict) or payload.get('kind')!='backfill'):raise ValueError('请求大小无效')
            if path=='/api/source/run':return self.reply(202,jobs.submit(payload))
            if path=='/api/source/capture' and payload=={}:
                jobs.runtime.knowledge.capture.start();return self.reply(202,jobs.runtime.knowledge.capture.status())
            if path=='/api/source/radar-quarantine/retry':
                # Manual retry is explicit and bounded: an empty request never clears the ledger.
                if set(payload)-{'document_ids'}:raise ValueError('重试参数无效')
                ids=payload.get('document_ids')
                if not isinstance(ids,list) or not 1<=len(ids)<=200 or not all(isinstance(x,str) and x and len(x)<=200 for x in ids):
                    raise ValueError('重试需给出 1–200 个隔离编号')
                result=jobs.runtime.source.retry_radar_quarantined(ids)
                reader=getattr(jobs.runtime.source,'reader',None)
                if reader:reader.invalidate_status()
                return self.reply(200,result)
            if path.startswith('/api/source/jobs/') and path.endswith('/cancel') and payload=={}:
                return self.reply(200,jobs.cancel_job(path.split('/')[-2]))
            raise ValueError('来源接口或参数无效')
        except (ValueError,OSError,sqlite3.Error) as exc:
            return self.reply(400,{'error':str(exc) if isinstance(exc,ValueError) else '来源任务未启动；检查点保留'})


def main():
    parser=argparse.ArgumentParser(description='独立微信来源处理服务，工作台与微信雷达通过 API 获取结果')
    for name in ('workspace','adapters','worker','model-config'):parser.add_argument('--'+name,required=True)
    parser.add_argument('--port',type=int,default=18766)
    args=parser.parse_args()
    root=Path(args.workspace)/'wechat-source';root.mkdir(mode=0o700,exist_ok=True)
    lock=os.open(root/'.daemon.lock',os.O_RDWR|os.O_CREAT|getattr(os,'O_NOFOLLOW',0),0o600)
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    from .runtime import Runtime
    runtime=Runtime(args.workspace,args.adapters,args.worker)
    jobs=Jobs(runtime,args.model_config)
    server=ThreadingHTTPServer(('127.0.0.1',args.port),Handler);server.jobs=jobs
    def intake():
        while not jobs.stop.wait(60):
            try:runtime.knowledge.capture.maybe_start()
            except (ValueError,OSError):pass
    threading.Thread(target=intake,daemon=True).start()
    def stop(*unused):threading.Thread(target=server.shutdown,daemon=True).start()
    signal.signal(signal.SIGTERM,stop);signal.signal(signal.SIGINT,stop)
    print('微信来源服务：http://127.0.0.1:'+str(server.server_port),flush=True)
    try:server.serve_forever()
    finally:jobs.close();server.server_close();os.close(lock)

if __name__=='__main__':main()
