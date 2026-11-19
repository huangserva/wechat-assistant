"""Durable source/event execution. Stored snapshots, not caller-supplied commands.

A step claimed before a crash is uncertain until reconciled. It is never silently
replayed; a caller reattaches to the same job and receives an honest partial run.
"""
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import time
from .event_catalog import validate_task, in_window, NAMES


def stamp():return datetime.now(timezone.utc).isoformat()
def encode(v):return json.dumps(v,ensure_ascii=False,sort_keys=True,separators=(',',':'))


def redact(text):
    text=re.sub(r'''(?i)(authorization\s*[:=]\s*)(?:bearer\s+)?[^\s"'<>\[\]{}]+''',r'\1[已脱敏]',str(text))
    text=re.sub(r'''(?i)\b(?:sk-[A-Za-z0-9_-]{8,}|(?:api[_-]?key|access[_-]?token|password|secret)\s*[:=]\s*["']?[^\s,"';<>\[\]{}]+)''', '[已脱敏]',text)
    text=re.sub(r'''(https?://[^\s?"'<>\[\]{}]+)\?[^\s"'<>\[\]{}]+''',r'\1?[查询已脱敏]',text)
    return text


def redact_value(value):
    if isinstance(value,str):return redact(value)
    if isinstance(value,list):return [redact_value(v) for v in value]
    if isinstance(value,dict):return {k:('[已脱敏]' if re.fullmatch(r'(?i)api[_-]?key|access[_-]?token|authorization|password|secret',k) else redact_value(v)) for k,v in value.items()}
    return value


def redact_response(value):
    raw=value.strip()
    if raw.startswith('```') and raw.endswith('```'):raw='\n'.join(raw.splitlines()[1:-1])
    try:return encode(redact_value(json.loads(raw)))
    except (ValueError,TypeError):return redact(value)


def redact_prompt(value):
    # Sanitize structured values before JSON encoding. Regex over JSON itself
    # can eat an escaped quote and corrupt the immutable evidence envelope.
    ranges=[]
    for marker in ('\n<existing_clues>','\n<source_material>','\n资料:'):
        at=value.rfind(marker)
        if at<0:continue
        start=at+len(marker)
        try:data,length=json.JSONDecoder().raw_decode(value[start:])
        except ValueError:continue
        ranges.append((start,start+length,encode(redact_value(data))))
    for match in re.finditer(r'(?m)^[\[{]',value):
        start=match.start()
        try:data,length=json.JSONDecoder().raw_decode(value[start:])
        except ValueError:continue
        ranges.append((start,start+length,encode(redact_value(data))))
    ranges.sort();parts=[];last=0
    for a,b,safe in ranges:
        if a<last:continue
        parts.extend((redact(value[last:a]),safe));last=b
    parts.append(redact(value[last:]));return ''.join(parts)


class EventLedger:
    def __init__(self, workspace):
        self.root=Path(workspace)/'source-events';self.root.mkdir(parents=True,mode=0o700,exist_ok=True)
        self.root.chmod(0o700);self.path=self.root/'events.db'
        with self.db() as db:
            db.executescript('''
            CREATE TABLE IF NOT EXISTS steps(run_id TEXT,event INTEGER,source TEXT,state TEXT,result TEXT,started_at TEXT,finished_at TEXT,PRIMARY KEY(run_id,event));
            CREATE TABLE IF NOT EXISTS progress(source TEXT,event INTEGER,item_id TEXT,hash TEXT,version TEXT,state TEXT,run_id TEXT,at TEXT,PRIMARY KEY(source,event,item_id,hash,version));
            CREATE TABLE IF NOT EXISTS information(source TEXT,item_id TEXT,hash TEXT,kind TEXT,author TEXT,thread TEXT,at TEXT,body TEXT,privacy TEXT,origin TEXT,PRIMARY KEY(source,item_id));
            CREATE TABLE IF NOT EXISTS links(source TEXT,item_id TEXT,hash TEXT,url TEXT,privacy TEXT,origin TEXT,PRIMARY KEY(source,item_id,hash,url));
            CREATE TABLE IF NOT EXISTS migrations(name TEXT PRIMARY KEY,at TEXT);
            CREATE TABLE IF NOT EXISTS event_outputs(id TEXT PRIMARY KEY,source TEXT,event INTEGER,data TEXT);
            CREATE TABLE IF NOT EXISTS run_outputs(run_id TEXT,event INTEGER,output_id TEXT,PRIMARY KEY(run_id,event,output_id));
            ''')
        self.path.chmod(0o600)

    @contextmanager
    def db(self):
        db=sqlite3.connect(self.path,timeout=10);db.row_factory=sqlite3.Row
        try:
            with db:yield db
        finally:db.close()

    def step(self, run_id, event):
        with self.db() as db:
            db.execute('BEGIN IMMEDIATE')
            row=db.execute('SELECT * FROM steps WHERE run_id=? AND event=?',(run_id,event)).fetchone()
            if row:return dict(row),False
            uncertain=db.execute("SELECT * FROM steps WHERE source='wechat' AND event=? AND state='running' LIMIT 1",(event,)).fetchone()
            if uncertain:return dict(uncertain),False
            db.execute('INSERT INTO steps VALUES(?,?,?,?,?,?,?)',(run_id,event,'wechat','running',None,stamp(),None))
            return {'run_id':run_id,'event':event,'state':'running'},True

    def finish(self, run_id, event, result):
        with self.db() as db:
            db.execute('UPDATE steps SET state=?,result=?,finished_at=? WHERE run_id=? AND event=?',
                       (result['status'],encode(result),stamp(),run_id,event))

    def claim_items(self, source, event, docs, version, run_id):
        claimed=[]
        with self.db() as db:
            db.execute('BEGIN IMMEDIATE')
            for doc in docs:
                changed=db.execute('INSERT OR IGNORE INTO progress VALUES(?,?,?,?,?,?,?,?)',
                    (source,event,doc['id'],doc['hash'],version,'running',run_id,stamp())).rowcount
                if changed:claimed.append(doc)
        return claimed

    def settle_items(self, event, docs, version, run_id, *, success):
        with self.db() as db:
            for doc in docs:
                if success:db.execute("UPDATE progress SET state='succeeded',at=? WHERE source='wechat' AND event=? AND item_id=? AND hash=? AND version=? AND run_id=?",(stamp(),event,doc['id'],doc['hash'],version,run_id))
                # A failed/uncertain sent turn remains reserved. Do not lose it
                # by marking success, or duplicate a provider call after restart.
                else:db.execute("UPDATE progress SET state='needs_review',at=? WHERE source='wechat' AND event=? AND item_id=? AND hash=? AND version=? AND run_id=?",(stamp(),event,doc['id'],doc['hash'],version,run_id))

    def result(self,run_id):
        with self.db() as db:
            return [json.loads(r['result']) if r['result'] else {'event':r['event'],'status':'partial','reason':'执行回执未完成，须重附或核对；不会自动重发'}
                    for r in db.execute('SELECT * FROM steps WHERE run_id=? ORDER BY event',(run_id,))]

    def save_outputs(self,run_id,event,records):
        required={'event_type','source','time','privacy','links','people','evidence','location'}
        with self.db() as db:
            for record in records:
                if not isinstance(record,dict) or not required<=set(record) or record['source']!='wechat' or record['privacy'] not in ('public','group','private','confidential'):
                    raise ValueError('统一事件输出字段无效')
                key=hashlib.sha256(encode(record).encode()).hexdigest()[:32]
                db.execute('INSERT OR IGNORE INTO event_outputs VALUES(?,?,?,?)',(key,'wechat',event,encode(record)))
                db.execute('INSERT OR IGNORE INTO run_outputs VALUES(?,?,?)',(run_id,event,key))
        return {'count':len(records),'source':'wechat','event':event,'run_id':run_id,'private_details':'来源侧受限事件输出'}

    def outputs(self,run_id,event,offset=0):
        if not re.fullmatch('[a-f0-9]{32}',run_id) or type(event) is not int or not 1<=event<=10 or type(offset) is not int or not 0<=offset<=1000000:
            raise ValueError('事件输出查询参数无效')
        with self.db() as db:
            rows=db.execute('SELECT o.id,o.data FROM event_outputs o JOIN run_outputs r ON r.output_id=o.id WHERE r.run_id=? AND r.event=? ORDER BY o.id LIMIT 101 OFFSET ?',(run_id,event,offset)).fetchall()
        return {'items':[{'id':r['id'],**json.loads(r['data'])} for r in rows[:100]],'has_more':len(rows)>100}


class Orchestrator:
    def __init__(self, runtime, processors=None):
        self.runtime=runtime;self.ledger=EventLedger(runtime.workspace)
        self.processors=processors or {}

    def execute(self,run_id,task,cancel,config,deadline):
        task=validate_task(task);events=task['events'];receipts=[]
        # The source validates again even if the scheduler already checked.
        if not in_window(task,time.time()):
            return 'succeeded',0,encode({'events':[{'event':n,'name':NAMES[n],'status':'skipped','reason':'不在时间段','duration_ms':0} for n in events]})
        for event in [n for n in (1,2,3,5,6,7,8,9,4,10) if n in events]:
            old,fresh=self.ledger.step(run_id,event)
            if not fresh:
                receipt=json.loads(old['result']) if old.get('result') else {'event':event,'name':NAMES[event],'status':'partial','reason':'执行回执未完成，须核对；不会自动重发','duration_ms':0}
                receipts.append(receipt);continue
            start=time.monotonic();remaining=max(0,deadline-start)
            receipt={'event':event,'name':NAMES[event],'status':'skipped','duration_ms':0}
            if cancel.is_set():receipt['reason']='已停止，未开始此步骤'
            elif remaining<=0:receipt['reason']='总预算已用完，未开始此步骤'
            elif event!=1 and any(r['event']==1 and r['status']!='succeeded' and not (r['status']=='partial' and r.get('capture',{}).get('index_status')=='ready') for r in receipts):receipt['reason']='同步未确认成功，前置条件未满足'
            elif event not in self.processors:receipt.update(status='failed',reason='事件执行器尚未接入')
            else:
                # Fair bounded budgets: an early failing event cannot consume
                # all remaining time and prevent every later independent step.
                left=len(events)-len(receipts)
                step_deadline=min(deadline,start+max(1,remaining/max(1,left)))
                try:
                    result=self.processors[event](run_id,task,cancel,config,step_deadline,self.ledger)
                    if not isinstance(result,dict) or result.get('status') not in ('succeeded','partial','failed','skipped','timeout','cancelled'):
                        raise ValueError('步骤回执格式无效')
                    records=result.pop('_output_records',[])
                    result['outputs']=self.ledger.save_outputs(run_id,event,records)
                    receipt.update(result)
                except Exception:
                    # Never echo a provider exception, source text, URL or key.
                    receipt.update(status='failed',reason='步骤执行失败；已提交结果与检查点保留')
            receipt.update(event=event,name=NAMES[event],duration_ms=int((time.monotonic()-start)*1000))
            self.ledger.finish(run_id,event,receipt);receipts.append(receipt)
        errors=[r for r in receipts if r['status'] not in ('succeeded','skipped')]
        status='cancelled' if cancel.is_set() else 'timeout' if time.monotonic()>=deadline else 'partial' if errors else 'succeeded'
        if errors and len(errors)==len(receipts):status='failed'
        return status,0 if status=='succeeded' else None,encode({'source':'wechat','events':receipts,'has_more':bool(errors)})
