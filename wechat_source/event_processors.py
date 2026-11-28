"""Individually selectable WeChat events using existing validated processors.

Each event has its own resumable ledger. Legacy successful checkpoints are
copied using SQLite backup/transactions; the original ledger is never cleared.
Only compatibility projections are merged, never another event's cursor.
"""
import copy
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import threading
import time
from urllib.parse import urlsplit, urlunsplit
import xml.etree.ElementTree as ET
from .clue_pipeline import CluePipeline
from .wechat_radar_pipeline import RadarPipeline, POLICY
from .orchestration import encode, redact, stamp, redact_prompt, redact_response


class SafeModelFailure(ValueError):
    def __init__(self,error):
        kind=getattr(error,'failure_kind','')
        self.failure_kind=kind if kind in ('model_timeout','network_connection','timeout','cancelled','deadline','not_sent','model_failed') else 'model_failed'
        super().__init__('事件模型未完成，未保存供应商原文；本批检查点保留')


def safe_model_call(function,*args,**kwargs):
    try:return redact_response(function(*args,**kwargs))
    except Exception as error:
        from .pi_executor import ModelDiagnosticError,ModelTimeoutError
        if isinstance(error,(ModelDiagnosticError,ModelTimeoutError)):raise
        raise SafeModelFailure(error) from None


def receipt_reason(status,data):
    if status=='cancelled':return '已停止；未提交部分检查点保留'
    if status=='timeout' or data.get('time_budget'):return '事件时间预算已用完；已完成部分保留，下轮续跑'
    if type(data.get('deferred')) is int and data['deferred']>0:return str(data['deferred'])+' 条消息待重试或核对，未推进失败批次'
    if data.get('errors'):return '部分分析未完成，已提交结果保留；具体原因请核对来源诊断'
    if data.get('error_kind') in ('validation','quarantined'):return '输出未通过原文或格式校验，待核对批次未推进'
    if status=='failed':return '未得到可用分析结果，失败批次检查点保留'
    if status=='partial':return '本轮尚未处理完，下轮从检查点继续'
    return ''


def require_private_local(config,has_private):
    if has_private:
        if config.get('_wechat_registered_route') is True:return
        try:host=urlsplit(config.get('endpoint','')).hostname
        except ValueError:host=None
        if host not in ('127.0.0.1','localhost','::1'):raise ValueError('私密资料模型路由未登记，未向该模型发送')


def output_record(event,at,privacy,links,people,evidence,location):
    from .event_catalog import KEYS
    return {'event_type':KEYS[event],'source':'wechat','time':at,'privacy':privacy,
            'links':links,'people':people,'evidence':evidence,'location':location}


def normalize_item(row):
    """WeChat-specific identity conversion is confined to this adapter."""
    return {'source':'wechat','source_id':row['id'],
            'author':{'id':row.get('sender',''),'is_self':row.get('is_self')},
            'time':row.get('message_time',row.get('time','')),'body':redact(row.get('body','') or '\n'.join(e.get('text','') for e in row.get('evidence',[]))),
            'links':[], 'conversation':row.get('chatroom_id',row.get('chat','')),
            'privacy':'group' if row.get('conversation_type')=='group' else 'private',
            'context':bool(row.get('context')), 'evidence':[{**e,'text':redact(e.get('text',''))} for e in row.get('evidence',[])]}


def event_path(runtime, number, suffix):
    root=Path(runtime.workspace)/'source-events'/'ledgers';root.mkdir(parents=True,mode=0o700,exist_ok=True)
    return root/('wechat-'+str(number)+'-'+suffix+'.db')


def seed_ledger(original, target, tables):
    """Crash-safe first backup, then append only committed legacy progress.

    SQLite backup reads a consistent snapshot including a WAL. A partial temp
    copy is never promoted; repeating after a crash leaves old rows intact.
    """
    if not target.exists():
        temp=target.with_name(target.name+'.pending')
        with sqlite3.connect(original.resolve().as_uri()+'?mode=ro',uri=True) as src, sqlite3.connect(temp) as dst:src.backup(dst)
        os.chmod(temp,0o600);os.replace(temp,target)
    with sqlite3.connect(target) as db:
        db.execute('ATTACH DATABASE ? AS legacy',(original.resolve().as_uri()+'?mode=ro',))
        db.execute('BEGIN IMMEDIATE')
        for table in tables:
            db.execute('INSERT OR IGNORE INTO main.'+table+' SELECT * FROM legacy.'+table)


class SelectiveClues(CluePipeline):
    def __init__(self, runtime, event, capture):
        self.__dict__.update(copy.copy(runtime.clue_pipeline.__dict__))
        for name in ('prepare_cache','pending','call_pi','parse_candidates','persist_candidate'):self.__dict__.pop(name,None)
        self.event=event;self.capture_receipt=capture;self.lock=threading.Lock();self.recorded_candidates=[]
        self.path=event_path(runtime,event,'clues')
        seed_ledger(runtime.clue_pipeline.path,self.path,('seen','review_seen'))
        ledger=Path(runtime.workspace)/'source-events/events.db'
        if ledger.exists():
            with self.db() as db:
                db.execute('ATTACH DATABASE ? AS shared',(ledger.resolve().as_uri()+'?mode=ro',))
                db.execute("INSERT OR IGNORE INTO seen SELECT item_id,hash,at,run_id FROM shared.progress WHERE event=? AND state='succeeded'",(event,))

    def prepare_cache(self,*args):return self.capture_receipt

    def pending(self,*args,**kwargs):
        # Review consumes already-seen full conversation days only. It must not
        # fall through into ordinary intake after its second pass.
        if self.event==9:return []
        return super().pending(*args,**kwargs)

    def scoped_pending(self,run_id,*args,**kwargs):
        if self.event==9:return run_id,[]
        return super().scoped_pending(run_id,*args,**kwargs)

    def call_pi(self,identity,prompt,cancel,config,deadline,system_prompt=None):
        scope={3:'仅识别business商单；保留上述全部商单归属规则、原文证据与recipient_refs要求。不得输出其他分类。',
               5:'仅识别topics具体热点话题。不得输出其他分类。',
               6:'仅识别technology新工具/新技术和projects具体技术项目。不得输出其他分类。',
               9:'只复核本批已分析的完整会话，不扩展资料范围，沿用上述全部判定规则。'}[self.event]
        marker='\n<source_material>'
        rows=json.JSONDecoder().raw_decode(prompt[prompt.rfind(marker)+len(marker):])[0]
        require_private_local(config,any(r.get('conversation_type')!='group' for r in rows))
        return safe_model_call(super().call_pi,identity+'-event-'+str(self.event),redact_prompt(prompt+'\n本次已授权事件：'+scope),cancel,config,deadline,system_prompt)

    def persist_candidate(self,candidate,snaps,key,existing):
        if self.event in (3,6):
            allowed={'business'} if self.event==3 else {'technology','projects'}
            # The same message can contain a commercial invitation AND a tool.
            # Reusing an unrelated event's clue would silently discard one of
            # those judgments. Existing artifacts of this category still dedup.
            existing=[c for c in existing if allowed.intersection(c.get('categories',[]))]
            key+=':event'+str(self.event)
        saved=super().persist_candidate(candidate,snaps,key,existing)
        self.recorded_candidates.append((candidate,snaps,saved))
        return saved

    def parse_candidates(self,*args,**kwargs):
        candidates,errors=super().parse_candidates(*args,**kwargs)
        allowed={3:{'business'},5:{'topics'},6:{'technology','projects'}}.get(self.event)
        if allowed is not None:
            candidates=[{**c,'categories':[v for v in c['categories'] if v in allowed]} for c in candidates if allowed.intersection(c['categories'])]
        return candidates,errors


class SelectiveRadar(RadarPipeline):
    LANES={5:'topics',7:'knowledge',8:'profile'}
    def __init__(self,runtime,event):
        self.__dict__.update(copy.copy(runtime.radar_pipeline.__dict__))
        self.event=event;self.canonical=runtime.radar_pipeline;self.lock=threading.Lock()
        self.path=event_path(runtime,event,'radar')
        seed_ledger(self.canonical.path,self.path,('analyzed','quarantined'))

    def validate(self,response,*args,**kwargs):
        findings=super().validate(response,*args,**kwargs)
        lane=self.LANES[self.event]
        return [f for f in findings if f['kind']==lane]

    def reuse_clues(self):pass  # A selected event cannot import unselected lanes.

    def prepare(self,*args,**kwargs):
        material,refs,catalog=super().prepare(*args,**kwargs)
        self.information_items=[normalize_item(row) for row in material]
        return material,refs,catalog

    def publish(self):
        # Share findings, not analyzed checkpoints. Publishing an event must
        # never replace other lanes with a stale per-event copy.
        with self.canonical.db() as db:
            db.execute('ATTACH DATABASE ? AS selected',(self.path.resolve().as_uri()+'?mode=ro',))
            rows=db.execute('SELECT * FROM selected.findings').fetchall()
            for row in rows:
                evidence=json.loads(row['evidence'])
                if any(e.get('conversation_type')!='group' for e in evidence):continue
                db.execute('INSERT OR IGNORE INTO findings VALUES('+','.join('?' for _ in row)+')',tuple(row))
        self.canonical.model=self.model;self.canonical.since=self.since
        return self.canonical.publish(include_links=False)


class Processors:
    def __init__(self,runtime):
        self.runtime=runtime;self.capture={}
        self.handlers={1:self.sync,2:self.links,3:self.clues,4:self.deals,5:self.radar,
                       6:self.tools,7:self.radar,8:self.radar,9:self.review,10:self.morning}

    def mapping(self):
        return {n:(lambda rid,task,cancel,config,deadline,ledger,n=n:
                   self.handlers[n](n,rid,task,cancel,config,deadline,ledger)) for n in self.handlers}

    def sync(self,event,rid,task,cancel,config,deadline,ledger):
        receipt=({'status':'existing_cache','fresh':False,'index_status':'ready'} if task.get('_legacy_cache_only') else self.runtime.clue_pipeline.prepare_cache(cancel,deadline))
        self.capture[rid]=receipt
        # Only original identifiers and redacted normalized information enter
        # the new index. Original stores retain the full immutable evidence.
        cutoff=(datetime.now(timezone.utc)-timedelta(days=7)).isoformat()
        count=0;records=[]
        with self.runtime.knowledge.db() as kb,ledger.db() as db:
            for r in kb.execute("SELECT * FROM documents WHERE source='wechat' AND kind='wechat' AND modified>=? ORDER BY modified,id",(cutoff,)):
                if cancel.is_set() or time.monotonic()>=deadline:return {'status':'partial','reason':'索引预算已用完，后续信息条保留待接入','indexed':count,'capture':receipt,'_output_records':records}
                p=json.loads(r['provenance']);privacy='group' if p.get('conversation_type')=='group' else 'private'
                prior=db.execute("SELECT hash FROM information WHERE source='wechat' AND item_id=?",(r['id'],)).fetchone()
                if not prior or prior['hash']!=r['hash']:records.append(output_record(1,r['modified'],privacy,[],[p.get('sender')] if p.get('sender') else [],[{'document_id':r['id'],'hash':r['hash']}],{'document_id':r['id'],'hash':r['hash']}))
                db.execute('INSERT OR REPLACE INTO information VALUES(?,?,?,?,?,?,?,?,?,?)',
                    ('wechat',r['id'],r['hash'],'message',p.get('sender',''),p.get('chatroom_id',''),r['modified'],redact(r['body']),privacy,encode({'document_id':r['id'],'hash':r['hash']})))
                count+=1
        return {'status':'succeeded','indexed':count,'capture':receipt,'_output_records':records}

    def links(self,event,rid,task,cancel,config,deadline,ledger):
        added=0;private=0;records=[];changed_versions=0
        with ledger.db() as db,self.runtime.knowledge.db() as kb:
            docs=db.execute("SELECT item_id,hash,body,privacy,origin,author,at FROM information WHERE source='wechat' ORDER BY item_id").fetchall()
            for row in docs:
                if cancel.is_set() or time.monotonic()>=deadline:
                    return {'status':'partial','reason':'链接抽取预算已用完或已停止，未完成部分下轮继续',
                            'added':added,'private':private,'has_more':True,'_output_records':records}
                original=kb.execute('SELECT body,hash FROM documents WHERE id=?',(row['item_id'],)).fetchone()
                if not original or original['hash']!=row['hash']:
                    changed_versions+=1;continue
                # Extract from the verified immutable original. Redacted body
                # text intentionally masks query values, which would otherwise
                # destroy ordinary article identifiers such as mid/idx.
                body=original['body'];urls=[]
                if '<msg' in body or '<?xml' in body:
                    try:urls=[n.text or '' for n in ET.fromstring(body[body.index('<'):]).iter() if n.tag in ('url','shareurl')]
                    except (ET.ParseError,ValueError):urls=[]
                else:urls=re.findall(r'https?://[^\s<>"\]]+',body)
                for raw in dict.fromkeys(urls):
                    raw=raw.rstrip('。！？，、,.)')
                    try:u=urlsplit(raw)
                    except ValueError:continue
                    if u.scheme not in ('http','https') or not u.hostname or u.username or u.password:continue
                    if re.search(r'(?i)token|credential|password|secret|authkey|encryptkey|signature|api.?key|access.?key',u.query):continue
                    url=urlunsplit((u.scheme,u.netloc,u.path,u.query,''))
                    changed=db.execute('INSERT OR IGNORE INTO links VALUES(?,?,?,?,?,?)',('wechat',row['item_id'],row['hash'],url,row['privacy'],row['origin'])).rowcount
                    added+=changed;private+=changed*(row['privacy']=='private')
                    record=output_record(2,row['at'],row['privacy'],[url],[row['author']] if row['author'] else [],[json.loads(row['origin'])],json.loads(row['origin']))
                    key=hashlib.sha256(encode(record).encode()).hexdigest()[:32]
                    # A link and its private output reference share this exact
                    # transaction. A crash before the caller saves its receipt
                    # cannot commit one without the other. Also repair links
                    # created by an older partial pass without an output.
                    emitted=db.execute('INSERT OR IGNORE INTO event_outputs VALUES(?,?,?,?)',
                                       (key,'wechat',2,encode(record))).rowcount
                    unbound=not db.execute('SELECT 1 FROM run_outputs WHERE output_id=? LIMIT 1',(key,)).fetchone()
                    if emitted or unbound:
                        db.execute('INSERT OR IGNORE INTO run_outputs VALUES(?,?,?)',(rid,2,key))
                        records.append(record)
                # Each event records versions independently of timer identity.
                db.execute('INSERT OR REPLACE INTO progress VALUES(?,?,?,?,?,?,?,?)',('wechat',2,row['item_id'],row['hash'],'links-v1','succeeded',rid,stamp()))
        # Private links stay in events.db only. There is deliberately no copy
        # into radar_links, items, public interest, a push queue, or a log.
        with ledger.db() as db:
            public={(r[0],r[1],r[2]) for r in db.execute("SELECT l.item_id,l.hash,l.url FROM links l JOIN information i ON i.source=l.source AND i.item_id=l.item_id AND i.hash=l.hash WHERE l.source='wechat' AND l.privacy='group' AND i.privacy='group'")}
        def public_filter(doc,url):
            u=urlsplit(url)
            return (doc['id'],doc['hash'],urlunsplit((u.scheme,u.netloc,u.path,u.query,''))) in public
        self.runtime.radar_pipeline.since=self._task(task)['radar_since']
        self.runtime.radar_pipeline.publish_links(public_filter=public_filter)
        return {'status':'partial' if changed_versions else 'succeeded','added':added,'private':private,'has_more':bool(changed_versions),
                'scope':'群聊和私聊；私聊仅本机私密索引','_output_records':records}

    def _task(self,task):
        return {**task,'body':task.get('body',''),'wechat_mode':'incremental',
                'radar_since':task.get('radar_since') or (datetime.now(timezone.utc)-timedelta(days=7)).isoformat()}

    def _record(self,event,pipeline,ledger,rid,model):
        table='analyzed' if isinstance(pipeline,SelectiveRadar) else 'review_seen' if event==9 else 'seen'
        with pipeline.db() as db,ledger.db() as out:
            for row in db.execute('SELECT * FROM '+table+' WHERE run_id=?',(rid,)):
                version=(row['model']+'|'+row['policy']) if table in ('analyzed','review_seen') else 'clue-v1'
                out.execute('INSERT OR REPLACE INTO progress VALUES(?,?,?,?,?,?,?,?)',('wechat',event,row['document_id'],row['hash'],version,'succeeded',rid,stamp()))

    def clues(self,event,rid,task,cancel,config,deadline,ledger):
        require_private_local(config,True)
        pipeline=SelectiveClues(self.runtime,event,self.capture.get(rid,{}))
        # A deterministic per-event id is shared by multiple timers' progress,
        # while job receipts remain bound to the immutable parent run.
        status,code,output=pipeline.analyze(rid,self._task(task),cancel,config,deadline)
        self._record(event,pipeline,ledger,rid,config['model'])
        data=json.loads(output)
        return {'status':status,'reason':receipt_reason(status,data),**{k:data[k] for k in ('processed','skipped','reviewed','clues','has_more','deferred','time_budget') if k in data},'_output_records':self.candidate_outputs(event,pipeline,ledger,data.get('clues',[]))}

    def review(self,event,rid,task,cancel,config,deadline,ledger):
        require_private_local(config,True)
        # Ordinary event versions already committed by new timers are eligible
        # for a second pass even if the legacy combined cursor never ran.
        pipeline=SelectiveClues(self.runtime,event,self.capture.get(rid,{}))
        with ledger.db() as db,pipeline.db() as dest:
            for row in db.execute("SELECT DISTINCT item_id,hash,at,run_id FROM progress WHERE source='wechat' AND event IN (3,5,6,7,8) AND state='succeeded'"):
                dest.execute('INSERT OR IGNORE INTO seen VALUES(?,?,?,?)',tuple(row))
        status,_,output=pipeline.analyze(rid,{**self._task(task),'wechat_review':True},cancel,config,deadline)
        self._record(event,pipeline,ledger,rid,config['model']);data=json.loads(output)
        return {'status':status,'reason':receipt_reason(status,data),'reviewed':data.get('reviewed',0),'clues':data.get('clues',[]),'has_more':bool((data.get('daily_review') or {}).get('pending_versions')),'_output_records':self.candidate_outputs(event,pipeline,ledger,data.get('clues',[]))}

    def radar(self,event,rid,task,cancel,config,deadline,ledger):
        require_private_local(config,True)
        pipeline=SelectiveRadar(self.runtime,event)
        if event==5:
            with self.runtime.clue_pipeline.db() as old,pipeline.db() as db:
                db.executemany('INSERT OR IGNORE INTO analyzed VALUES(?,?,?,?,?,?)',[(r['document_id'],r['hash'],config['model'],POLICY,r['run_id'],r['processed_at']) for r in old.execute('SELECT * FROM seen')])
        with ledger.db() as progress,pipeline.db() as db:
            rows=progress.execute("SELECT item_id,hash,run_id,at FROM progress WHERE event=? AND state='succeeded' AND (version=? OR version='clue-v1')",(event,config['model']+'|'+POLICY)).fetchall()
            db.executemany('INSERT OR IGNORE INTO analyzed VALUES(?,?,?,?,?,?)',[(r['item_id'],r['hash'],config['model'],POLICY,r['run_id'],r['at']) for r in rows])
        # The existing prompt/parser and exact quote/owner validation stay in
        # force; narrowing cannot authorize another lane's output.
        original=self.runtime.clue_pipeline.call_pi
        lane=SelectiveRadar.LANES[event]
        def call(identity,prompt,*args,**kwargs):
            require_private_local(config,any(item['privacy']=='private' for item in pipeline.information_items))
            return safe_model_call(original,identity+'-event-'+str(event),redact_prompt(prompt+'\n本次只授权 '+lane+'；其它顶层数组必须为空。'),*args,**kwargs)
        context=copy.copy(self.runtime);context.clue_pipeline=copy.copy(self.runtime.clue_pipeline)
        context.clue_pipeline.call_pi=call;pipeline.store=context
        status,_,output=pipeline.analyze(rid,self._task(task),cancel,config,deadline)
        self._record(event,pipeline,ledger,rid,config['model'])
        data=json.loads(output)
        with pipeline.db() as db:
            records=[{**self.evidence_output(event,json.loads(r['evidence']),ledger,{'finding_id':r['id']},r['created_at']),'title':r['title'],'summary':r['summary']} for r in db.execute('SELECT * FROM findings WHERE run_id=?',(rid,))]
        return {'status':status,'reason':receipt_reason(status,data),**{k:data[k] for k in ('processed','has_more','batches','time_budget','quarantined') if k in data},'_output_records':records}

    def tools(self,event,rid,task,cancel,config,deadline,ledger):
        result=self.clues(event,rid,task,cancel,config,deadline,ledger)
        if cancel.is_set() or time.monotonic()>=deadline:return {**result,'status':'partial','reason':'工具线索已提交；工具卡预算不足，下轮继续'}
        import wechat_tools
        # Fixed adapter parameters; models come from the source's validated
        # immutable task, never a caller-provided command or editable endpoint.
        from .event_catalog import ZONE
        days=[(datetime.now(ZONE)-timedelta(days=n)).date().isoformat() for n in range(3)]
        def infer(text,urls,topics):
            if cancel.is_set() or time.monotonic()>=deadline:raise ValueError('事件预算用完')
            settings={**config,'timeout_seconds':min(30,max(1,deadline-time.monotonic()))}
            return wechat_tools.infer_tool(redact(text),urls,topics,settings,workspace=self.runtime.workspace)
        cards=wechat_tools.run(self.runtime.workspace,days,rid+'-tools',allow_real=True,curated_only=True,after_sync=True,infer=infer)
        if not cards.get('skipped'):
            with self.runtime.clues.db() as db:
                rows=db.execute("SELECT DISTINCT r.clue_id,c.metadata_json FROM source_receipts r JOIN clue_channels c ON c.clue_id=r.clue_id AND c.channel=r.channel WHERE r.batch_id=? AND c.source='wechat_tools' AND r.import_status='imported'",(rid+'-tools',)).fetchall()
            for row in rows:
                meta=json.loads(row['metadata_json']);docid=meta.get('message_id')
                evidence=[]
                if docid:
                    doc=self.runtime.knowledge.document(docid);evidence=[{'document_id':docid,'hash':doc['hash']}]
                record=self.evidence_output(6,evidence,ledger,{'clue_object_id':row['clue_id']},meta.get('shared_at'))
                record.update(title=meta.get('name','工具候选'),summary=meta.get('purpose',''))
                if meta.get('url') and meta['url'] not in record['links']:record['links'].append(meta['url'])
                result.setdefault('_output_records',[]).append(record)
        if cards.get('skipped') and cards.get('reason')!='wechat_sync_unchanged':result.update(status='partial',reason='工具卡未完成，下轮继续')
        return {**result,'cards':{k:cards[k] for k in ('skipped','reason','stats') if k in cards}}

    def deals(self,event,rid,task,cancel,config,deadline,ledger):
        from deals_store import Deals
        from deals_review import DealsReview
        from publication_metrics import PublicationMetrics
        runtime=self.runtime
        if not hasattr(runtime,'deals'):runtime.deals=Deals(runtime)
        if not hasattr(runtime,'feedback'):runtime.feedback=PublicationMetrics(runtime)
        class SourceDeals(DealsReview):
            def call_model(self,identity,prompt,system,cancel,config,deadline):
                require_private_local(config,True)
                return safe_model_call(runtime.source_model_executor,self,identity,redact_prompt(prompt),cancel,config,deadline,system)
        reviewer=SourceDeals(runtime)
        status,_,output=reviewer.analyze(rid,self._task(task),cancel,config,deadline)
        data=json.loads(output)
        with reviewer.db() as db:findings=db.execute('SELECT id,deal_id FROM findings WHERE run_id=?',(rid,)).fetchall()
        records=[]
        for finding in findings:
            evidence=runtime.deals.evidence_candidates(finding['deal_id']) if re.fullmatch('[a-f0-9]{32}',finding['deal_id'] or '') else []
            record=self.evidence_output(4,evidence,ledger,{'deal_id':finding['deal_id'],'finding_id':finding['id']})
            record['privacy']='private';records.append(record)
        return {'status':status,'reason':receipt_reason(status,data),'_output_records':records,'has_more':data.get('has_more',False),
                'progress':data.get('progress',{}),'evidence':{k:v for k,v in data.get('evidence',{}).items() if isinstance(v,(int,bool))},
                'conflicts':{k:v for k,v in data.get('conflicts',{}).items() if isinstance(v,(int,bool))}}

    def morning(self,event,rid,task,cancel,config,deadline,ledger):
        from clue_morning import generate,collect,TZ
        now=datetime.now(TZ);day=now.date().isoformat();rows,_,_=collect(self.runtime.workspace,now)
        fingerprint=hashlib.sha256(json.dumps(rows,ensure_ascii=False,sort_keys=True).encode()).hexdigest()
        path=Path(self.runtime.workspace)/'clue-morning'/(day+'.md');metadata=None
        try:
            prior=json.loads(path.with_suffix('.json').read_text())
            if prior.get('date')==day and prior.get('input_sha256')==fingerprint and path.stat().st_size<=512*1024 and hashlib.sha256(path.read_bytes()).hexdigest()==prior.get('markdown_sha256'):metadata=prior
        except (OSError,ValueError):pass
        reused=metadata is not None
        if not reused:path,metadata=generate(self.runtime.workspace,now=now)
        inputs=self.clue_outputs(10,metadata.get('clue_ids',[]),ledger)
        record=output_record(10,metadata['generated_at'],'private',
            list(dict.fromkeys(link for r in inputs for link in r['links'])),
            list(dict.fromkeys(person for r in inputs for person in r['people'])),
            [ref for r in inputs for ref in r['evidence']],{'artifact':'clue-morning/'+metadata['date']+'.json'})
        return {'status':'skipped' if reused else 'succeeded','reason':'同日同一组线索已汇总，保留原判断' if reused else '已生成本机晨报','date':metadata['date'],'clue_count':metadata['clue_count'],
                'category_counts':metadata['category_counts'],'markdown_sha256':metadata['markdown_sha256'],
                'scope':'最近24小时微信线索；规则判断，不宣称未执行的上游已完成','_output_records':[record]}

    def evidence_output(self,event,evidence,ledger,location,at=None):
        references=[];people=[];links=[];privacy='group'
        for item in evidence:
            p=item.get('provenance') or {};docid=item.get('document_id') or item.get('id')
            if not docid:continue
            original=self.runtime.knowledge.document(docid)
            p={**original.get('provenance',{}),**p}
            if p.get('conversation_type')!='group':privacy='private'
            if p.get('sender') and p['sender'] not in people:people.append(p['sender'])
            ref={'document_id':docid,'hash':item.get('hash',original['hash'])}
            for key in ('start','end'):
                if type(item.get(key)) is int:ref[key]=item[key]
            references.append(ref)
            with ledger.db() as db:links.extend(r[0] for r in db.execute("SELECT url FROM links WHERE source='wechat' AND item_id=? AND hash=?",(docid,ref['hash'])))
        return output_record(event,at or stamp(),privacy,list(dict.fromkeys(links)),people,references,location)

    def candidate_outputs(self,event,pipeline,ledger,ids):
        records=[]
        for candidate,snaps,saved in pipeline.recorded_candidates:
            record=self.evidence_output(event,snaps,ledger,{'clue_id':saved['id']})
            original=self.runtime.clues.detail(saved['id'])
            record.update(title=candidate['title'],summary=candidate['summary'],categories=candidate['categories'],
                          review_required=not set(candidate['categories'])<=set(original['categories']))
            records.append(record)
        return records or self.clue_outputs(event,ids,ledger)

    def clue_outputs(self,event,ids,ledger):
        records=[]
        for cid in ids:
            clue=self.runtime.clues.detail(cid)
            evidence=[e for entry in clue.get('entries',[]) for e in entry.get('evidence',entry.get('data',{}).get('evidence',[]))]
            records.append(self.evidence_output(event,evidence,ledger,{'clue_id':cid},clue.get('created_at')))
        return records

    def legacy(self,kind,rid,task,cancel,config,deadline,orchestra):
        # Preserve once/incremental limits, all original categories (including
        # other), prompt, parser, and aggregate receipt. Progress hooks mask
        # already-completed event versions without converting the old task.
        processor=self.runtime.clue_pipeline if kind=='clues' else self.runtime.radar_pipeline
        return processor.analyze(rid,task,cancel,config,deadline)
