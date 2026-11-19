"""Synthetic regressions for context exclusion, coverage and nullable identities."""
import json
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from knowledge_store import Knowledge
from wechat_source.clue_pipeline import CluePipeline
from wechat_source.wechat_radar_pipeline import RadarPipeline, POLICY, LOW_SIGNAL_CHATS
from wechat_source.results import ResultReader
from wechat_source import daemon

class RadarReviewFixes(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory();self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name);self.store=SimpleNamespace(workspace=self.root)
        self.store.knowledge=Knowledge(self.store,sources=[])
        cp=CluePipeline.__new__(CluePipeline);cp.store=self.store;self.store.clue_pipeline=cp
        self.pipe=RadarPipeline(self.store)
        self.task={'radar_since':'2026-01-01T00:00:00+00:00','body':''}
        self.pipe.since=self.task['radar_since'];self.pipe.model='m'
    def add(self,key,body,**identity):
        prov={'chatroom_id':LOW_SIGNAL_CHATS[0],'sender':'peer','is_self':False,'conversation_type':'group',**identity}
        with self.store.knowledge.db() as db:
            db.execute('CREATE TEMP TABLE seen(id TEXT PRIMARY KEY)')
            self.store.knowledge._write(db,'wechat',key,'wechat','合成群聊',body,modified=(datetime.now(timezone.utc)-timedelta(hours=1)).isoformat(),provenance=prov)
        from knowledge_store import identifier
        return identifier('wechat',key)
    def test_context_keeps_all_signal_exceptions_and_filters_before_limit(self):
        anchor=self.add('anchor','合作预算');self.pipe.pending(self.task,'m')
        expected=[]
        for i,(body,identity) in enumerate([('吃饭了',{'is_self':True}),('吃饭了',{'sender':'__self__','is_self':None}),('https://example.invalid',{}),('报价多少',{}),('模型更新',{})]):
            expected.append(self.add('exception'+str(i),body,**identity))
        excluded=self.add('held','晚上吃饭',sender=None,is_self=None)
        with self.store.knowledge.db() as db:
            docs=[{**dict(d),'provenance':json.loads(d['provenance'])} for d in db.execute('SELECT * FROM documents WHERE id=?',(anchor,))]
        material,refs,catalog=self.pipe.prepare(docs)
        self.assertNotIn(excluded,catalog)
        self.assertTrue(set(expected)<=catalog.keys())
        for identity in expected:self.assertTrue(next(d for d in material if d['id']==identity)['context'])
        self.assertNotIn(excluded,{ref['id'] for ref in refs.values()})
    def test_material_entry_filters_direct_low_signal_docs_and_override_restores(self):
        self.add('held','今晚吃饭')
        docs=self.pipe.pending({**self.task,'radar_low_signal_chats':[]},'m')
        self.assertEqual(len(self.pipe.prepare(docs)[2]),1)
        self.pipe.low_signal=list(LOW_SIGNAL_CHATS)
        self.assertEqual(self.pipe.prepare(docs),([],{},{}))
    def test_status_matches_publish_across_models_quarantine_and_custom_scope(self):
        self.add('held','普通聊天');done=self.add('done','模型已分析');q=self.add('q','合同暂隔离');self.add('pending','有个合作')
        docs=self.pipe.pending(self.task,'m')
        byid={d['id']:d for d in docs}
        with self.pipe.db() as db:
            db.execute('INSERT INTO analyzed VALUES(?,?,?,?,?,?)',(done,byid[done]['hash'],'another-model',POLICY,'r',''))
            db.execute('INSERT INTO quarantined VALUES(?,?,?,?,?,?)',(q,byid[q]['hash'],'validation','','r',''))
        for low,expected in [(list(LOW_SIGNAL_CHATS),(1,1)),([],(2,0)),(['custom@chatroom'],(2,0))]:
            self.pipe.low_signal=low;self.pipe.publish(include_links=False)
            receipt=json.loads((self.pipe.root/'analysis-status.json').read_text())
            status=ResultReader(self.root).status()['stages']['radar']
            self.assertEqual((receipt['pending_versions'],receipt['low_signal_held']),expected)
            for key in ('pending_versions','low_signal_held'):self.assertEqual(status[key],receipt[key])
            self.assertEqual(status['quarantined_versions'],1)
            self.assertEqual(status['has_pending'],expected[0]>0)
    def test_only_held_is_not_pending_and_old_receipt_uses_default(self):
        self.add('held','普通聊天');self.pipe.publish(include_links=False)
        path=self.pipe.root/'analysis-status.json';receipt=json.loads(path.read_text());receipt.pop('low_signal_chat_ids');path.write_text(json.dumps(receipt))
        status=ResultReader(self.root).status()['stages']['radar']
        self.assertEqual((status['pending_versions'],status['low_signal_held'],status['has_pending']),(0,1,False))
    def test_nullable_sender_and_nullable_self_are_accounted_for(self):
        self.add('sender-null','普通聊天',sender=None,is_self=False)
        self.add('self-null','普通聊天',sender='peer',is_self=None)
        self.add('sender-null-signal','模型部署',sender=None,is_self=None)
        self.assertEqual(len(self.pipe.pending(self.task,'m')),1)
        self.pipe.publish(include_links=False)
        status=ResultReader(self.root).status()['stages']['radar']
        self.assertEqual((status['pending_versions'],status['low_signal_held']),(1,2))
    def test_small_timeout_keeps_total_wall_clock_semantics(self):
        jobs=daemon.Jobs.__new__(daemon.Jobs);deadlines=[]
        jobs.runtime=SimpleNamespace(source=SimpleNamespace(analyze_radar=lambda rid,task,cancel,config,deadline:(deadlines.append(deadline) or ('partial',None,'{}'))))
        jobs.model=lambda task:{'model':'fixture'}
        row={'id':'a'*32,'kind':'radar','created_at':'1970-01-01T00:00:00+00:00','task':json.dumps({'timeout':5,'execution_deadline_at':105})}
        for now,remaining in [(1900,5),(1901,4),(1904,1)]:
            with patch.object(daemon,'time',SimpleNamespace(time=lambda:now,monotonic=lambda:20)):
                self.assertEqual(jobs.run_job(row,threading.Event())[0],'partial');self.assertEqual(deadlines[-1],20+remaining)
        jobs.model=lambda task:self.fail('过期不应读取模型配置')
        with patch.object(daemon,'time',SimpleNamespace(time=lambda:1905,monotonic=lambda:20)):
            self.assertEqual(json.loads(jobs.run_job(row,threading.Event())[2])['error_kind'],'queue_expired')
