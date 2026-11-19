from contextlib import contextmanager
from datetime import datetime,timezone,timedelta
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from knowledge_store import Knowledge
from clues_store import Clues
from events_store import Events
from wechat_source.clue_pipeline import CluePipeline
from wechat_source.wechat_radar_pipeline import RadarPipeline, POLICY
from wechat_source.event_processors import Processors,SelectiveClues,SelectiveRadar,seed_ledger
from wechat_source.orchestration import Orchestrator,EventLedger


class EventProcessorsTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)/'workspace';self.root.mkdir()
        self.runtime=SimpleNamespace(workspace=self.root)
        self.runtime.knowledge=Knowledge(self.runtime,sources=[])
        with self.runtime.knowledge.db() as db:
            db.execute('INSERT INTO sources(id,config,status,synced_at) VALUES(?,?,?,?)',('wechat','{"id":"wechat","kind":"wechat"}','ready',datetime.now(timezone.utc).isoformat()))
        self.runtime.clues=Clues(self.runtime);self.runtime.events=Events(self.runtime)
        import clue_store_v2
        clue_store_v2.schema(self.runtime.clues.path,'synthetic-native-fixture',list(clue_store_v2.DIRECTION_KEYS))
        self.runtime.clue_pipeline=CluePipeline(self.runtime);self.runtime.radar_pipeline=RadarPipeline(self.runtime)
        self.processors=Processors(self.runtime);self.ledger=EventLedger(self.root)
        self.cancel=threading.Event();self.config={'model':'fixture','endpoint':'http://127.0.0.1:1/v1/chat/completions','context_tokens':8192,'timeout_seconds':30}
        self.task={'id':'a'*32,'kind':'source_events','source':'wechat','events':[3], 'timeout':1800,'allow_commands':False,'weekdays':list(range(7)),'body':''}
        self.calls=[]
        def model(owner,identity,prompt,cancel,config,deadline,system_prompt=None):
            self.calls.append(prompt)
            self.assertTrue('<source_material>' in prompt or '资料:' in prompt)
            if '"clues"' in prompt:return '{"clues":[]}'
            return json.dumps({'topics':[{'title':'引用校验讨论','summary':'讨论保留原文位置','refs':['e0']}],
                               'knowledge':[{'title':'引用方法','summary':'保留位置以便复核','tags':['引用'],'refs':['e0']}],
                               'profile':[{'title':'引用偏好','summary':'本人重视引用','dimension':'tech_preferences','refs':['e0']}]})
        self.runtime.source_model_executor=model
        self.addCleanup(self.runtime.knowledge.capture.close)
        self.add('group',True,'分享知识引用方法 https://example.invalid/group')
        self.add('private',False,'私聊合成保密正文 https://example.invalid/private?token=fixture-secret https://example.invalid/local')
        self.sync_patch=patch.object(self.runtime.clue_pipeline,'prepare_cache',return_value={'status':'done','fresh':True,'index_status':'ready'})
        self.sync=self.sync_patch.start();self.addCleanup(self.sync_patch.stop)
        self.slots=patch('wechat_source.wechat_radar_pipeline.backend_slots',return_value='idle');self.slots.start();self.addCleanup(self.slots.stop)

    def add(self,key,own,body):
        p={'chatroom_id':'fixture@chatroom' if key=='group' else 'wxid_fixture','sender':'__self__' if own else 'fixture-peer','conversation_type':'group' if key=='group' else 'private','is_self':own,'timestamp':time.time()}
        with self.runtime.knowledge.db() as db:
            db.execute('CREATE TEMP TABLE seen(id TEXT PRIMARY KEY)')
            self.runtime.knowledge._write(db,'wechat',key,'wechat','合成验收 · 作者 · 日期',body,modified=datetime.now(timezone.utc).isoformat(),provenance=p)

    def execute(self,events,rid='b'*32):
        return Orchestrator(self.runtime,self.processors.mapping()).execute(rid,{**self.task,'events':events},self.cancel,self.config,time.monotonic()+1700)

    def test_native_one_sync_independent_event_progress_and_two_timers_no_replay(self):
        first=self.execute([3,7])
        self.assertEqual(first[0],'succeeded',first[2]);count=len(self.calls);self.assertGreater(count,0)
        self.assertEqual(self.sync.call_count,1)
        second=self.execute([3,7],'c'*32)
        self.assertEqual(second[0],'succeeded',second[2]);self.assertEqual(len(self.calls),count)
        with self.ledger.db() as db:
            self.assertEqual({r[0] for r in db.execute('SELECT DISTINCT event FROM progress WHERE event IN (3,5,6,7,8,9)')},{3,7})
        with self.runtime.radar_pipeline.db() as db:
            self.assertEqual({r[0] for r in db.execute('SELECT DISTINCT kind FROM findings')},{'knowledge'})
        self.execute([8],'d'*32)
        self.assertGreater(len(self.calls),count)

    def test_group_and_private_links_are_separate_redacted_and_never_public(self):
        result=self.execute([1,2]);self.assertEqual(result[0],'succeeded',result[2])
        with self.ledger.db() as db:
            links=[dict(r) for r in db.execute('SELECT * FROM links')]
            text=''.join(r[0] for r in db.execute('SELECT body FROM information'))
        self.assertTrue(any(r['privacy']=='private' and r['url'].endswith('/local') for r in links))
        self.assertFalse(any('fixture-secret' in r['url'] for r in links));self.assertNotIn('fixture-secret',text)
        with self.runtime.radar_pipeline.db() as db:
            public=[dict(r) for r in db.execute('SELECT * FROM radar_links')]
        self.assertTrue(any(r['url'].endswith('/group') for r in public))
        self.assertTrue(all(r['chatroom_id'].endswith('@chatroom') for r in public))
        self.assertFalse(any('/local' in r['url'] or '/private' in r['url'] for r in public))
        self.assertNotIn('私聊合成保密正文',result[2]);self.assertNotIn('/local',result[2])

    def test_unselected_lanes_never_publish_and_private_findings_remain_private(self):
        result=self.execute([8]);self.assertEqual(result[0],'succeeded',result[2])
        with self.runtime.radar_pipeline.db() as db:
            rows=db.execute('SELECT kind,evidence FROM findings').fetchall()
        self.assertEqual({r['kind'] for r in rows},{'profile'})
        self.assertTrue(all(e['conversation_type']=='group' for row in rows for e in json.loads(row['evidence'])))
        self.assertFalse(any('仅识别商单' in p for p in self.calls))

    def test_old_successes_seed_events_without_clearing_any_legacy_rows(self):
        with self.runtime.knowledge.db() as db:docs=[dict(r) for r in db.execute('SELECT * FROM documents')]
        with self.runtime.clue_pipeline.db() as db:
            db.executemany('INSERT INTO seen VALUES(?,?,?,?)',[(d['id'],d['hash'],datetime.now(timezone.utc).isoformat(),'old') for d in docs])
        self.execute([3]);self.assertEqual(self.calls,[])
        with self.runtime.clue_pipeline.db() as db:self.assertEqual(db.execute('SELECT COUNT(*) FROM seen').fetchone()[0],len(docs))
        event=SelectiveClues(self.runtime,3,{})
        with event.db() as db:self.assertEqual(db.execute('SELECT COUNT(*) FROM seen').fetchone()[0],len(docs))

    def test_migration_interrupted_before_atomic_promote_is_safe_to_repeat(self):
        old=self.runtime.clue_pipeline.path;target=self.root/'migration-test.db'
        with patch('wechat_source.event_processors.os.replace',side_effect=OSError('synthetic interrupted')):
            with self.assertRaises(OSError):seed_ledger(old,target,('seen',))
        self.assertFalse(target.exists());self.assertTrue(old.exists())
        seed_ledger(old,target,('seen',));self.assertTrue(target.exists())
        with sqlite3.connect(target) as db:self.assertEqual(db.execute('PRAGMA integrity_check').fetchone()[0],'ok')

    def test_original_wechat_rules_and_identity_contract_are_preserved(self):
        self.execute([3])
        self.assertTrue(self.calls)
        for prompt in self.calls:
            self.assertIn(CluePipeline.BUSINESS_RULES,prompt)
            self.assertIn('recipient_refs',prompt)
            self.assertIn('conversation_type',prompt)
            self.assertIn('本次已授权事件',prompt)

    def test_new_event_then_old_tasks_do_not_resend_completed_event(self):
        self.execute([3]);before=len(self.calls)
        engine=Orchestrator(self.runtime,self.processors.mapping())
        legacy={**self.task,'kind':'wechat_clues','wechat_mode':'incremental','wechat_review':False}
        result=self.processors.legacy('clues','e'*32,legacy,self.cancel,self.config,time.monotonic()+1700,engine)
        self.assertEqual(result[0],'succeeded',result[2])
        # Missing events can read the message, but the completed business event
        # never gets another physical model call.
        self.assertEqual(sum('本次已授权事件：仅识别business' in p for p in self.calls),before)
        count=len(self.calls)
        self.processors.legacy('clues','f'*32,legacy,self.cancel,self.config,time.monotonic()+1700,engine)
        self.assertEqual(len(self.calls),count)

    def test_business_and_tools_clue_categories_are_restricted_after_validation(self):
        candidates=[{'categories':['business'],'title':'机会'}, {'categories':['technology','business'],'title':'工具'}, {'categories':['topics'],'title':'讨论'}]
        for event,expected in [(3,[['business'],['business']]),(6,[['technology']])]:
            pipeline=SelectiveClues(self.runtime,event,{})
            with patch.object(CluePipeline,'parse_candidates',return_value=(candidates,[])):
                parsed,errors=pipeline.parse_candidates('ignored',[],{})
            self.assertEqual([c['categories'] for c in parsed],expected)
            self.assertEqual(errors,[])

    def test_deal_event_reuses_existing_rule_review_without_model_when_empty(self):
        result=self.processors.deals(4,'b'*32,self.task,self.cancel,self.config,time.monotonic()+30,self.ledger)
        self.assertEqual(result['status'],'succeeded')
        self.assertEqual(result['progress']['checked'],0);self.assertEqual(self.calls,[])

    def test_unfinished_step_blocks_new_timer_instead_of_resending(self):
        engine=Orchestrator(self.runtime,self.processors.mapping())
        engine.ledger.step('b'*32,3)
        result=self.execute([3],'c'*32)
        self.assertEqual(result[0],'partial');self.assertEqual(self.calls,[])
        event=next(r for r in json.loads(result[2])['events'] if r['event']==3)
        self.assertIn('不会自动重发',event['reason'])

    def test_private_business_output_has_unified_fields_and_receipt_has_only_refs(self):
        self.add('private',False,'品牌甲：请为品牌甲写一条推文，合作报价请沟通。 https://example.invalid/local')
        def model(owner,identity,prompt,cancel,config,deadline,system_prompt=None):
            rows=json.JSONDecoder().raw_decode(prompt.split('<source_material>',1)[1])[0]
            doc=next((r for r in rows if '请为品牌甲写一条推文' in r['body'] and not r['context']),None)
            if not doc:return '{"clues":[]}'
            ref=doc['evidence'][0]['ref']
            return json.dumps({'clues':[{'title':'合成推文邀约','summary':'品牌甲提出推文合作，待确认','relevance':'具体合作邀约','categories':['business'],'kind':'information','priority':'important','quotes':[{'ref':ref}],
                'business_assessment':{'scope':'owner_invitation','counterparty':'品牌甲','request':'请为品牌甲写一条推文','refs':[ref]}}]})
        self.runtime.source_model_executor=model
        result=self.execute([3]);self.assertEqual(result[0],'succeeded',result[2])
        outputs=self.ledger.outputs('b'*32,3)['items'];self.assertEqual(len(outputs),1)
        record=outputs[0]
        self.assertEqual(record['event_type'],'opportunities');self.assertEqual(record['source'],'wechat')
        self.assertEqual(record['privacy'],'private');self.assertTrue(record['time']);self.assertTrue(record['people'])
        self.assertTrue(record['links']);self.assertTrue(record['evidence']);self.assertTrue(record['location']['clue_id'])
        for ref in record['evidence']:
            self.assertEqual(self.runtime.knowledge.document(ref['document_id'])['hash'],ref['hash'])
        self.assertNotIn('品牌甲',result[2]);self.assertNotIn('fixture-peer',result[2]);self.assertNotIn('/local',result[2])

    def test_private_material_never_reaches_a_remote_model(self):
        self.config['endpoint']='https://remote.invalid/v1/chat/completions'
        result=self.execute([3,7]);self.assertEqual(result[0],'partial',result[2])
        self.assertEqual(self.calls,[])
        with self.ledger.db() as db:self.assertEqual(db.execute('SELECT COUNT(*) FROM progress WHERE event IN (3,7)').fetchone()[0],0)

    def test_article_query_identifiers_survive_while_credential_links_are_excluded(self):
        self.add('private',False,'文章 https://example.invalid/article?mid=123&idx=1 密钥 https://example.invalid/?access_token=fixture-secret')
        self.add('group',True,'群分享 https://example.invalid/group?mid=123&idx=1 密钥 https://example.invalid/leak?api_key=fixture-secret')
        result=self.execute([2]);self.assertEqual(result[0],'succeeded',result[2])
        with self.ledger.db() as db:urls=[r[0] for r in db.execute('SELECT url FROM links')]
        self.assertIn('https://example.invalid/article?mid=123&idx=1',urls)
        self.assertFalse(any('fixture-secret' in url for url in urls))
        with self.runtime.radar_pipeline.db() as db:public_urls=[r[0] for r in db.execute('SELECT url FROM radar_links')]
        self.assertIn('https://example.invalid/group?mid=123&idx=1',public_urls)
        self.assertEqual(sum('fixture-secret' in url for url in public_urls),0)

    def test_review_has_its_own_cursor_and_never_falls_through_to_new_intake(self):
        old=datetime.now(timezone.utc)-timedelta(days=1)
        with self.runtime.knowledge.db() as db:
            db.execute('CREATE TEMP TABLE seen(id TEXT PRIMARY KEY)')
            self.runtime.knowledge._write(db,'wechat','review-yesterday','wechat','合成历史会话','昨日已分析的合成引用方法',modified=old.isoformat(),provenance={'chatroom_id':'old@chatroom','sender':'__self__','is_self':True,'conversation_type':'group','timestamp':old.timestamp()})
            docid=db.execute("SELECT id FROM documents WHERE body='昨日已分析的合成引用方法'").fetchone()[0]
        doc=self.runtime.knowledge.document(docid)
        self.runtime.clue_pipeline.checkpoint([doc],'legacy','fixture')
        with self.ledger.db() as db:baseline={tuple(r) for r in db.execute('SELECT * FROM progress WHERE event>2')}
        result=self.execute([9]);self.assertEqual(result[0],'succeeded',result[2])
        self.assertTrue(self.calls);self.assertTrue(all('analysis_mode=daily_review' in p for p in self.calls))
        count=len(self.calls);self.execute([9],'c'*32);self.assertEqual(len(self.calls),count)
        with self.ledger.db() as db:after={tuple(r) for r in db.execute('SELECT * FROM progress WHERE event>2')}
        self.assertTrue(baseline<=after)
        self.assertEqual({r[1] for r in after-baseline},{9})
        with self.runtime.clue_pipeline.db() as db:self.assertEqual(db.execute('SELECT COUNT(*) FROM seen').fetchone()[0],1)
        from wechat_source.wechat_daily_review import pending
        self.assertEqual(pending(self.runtime.clue_pipeline,'fixture')[1],[])

    def test_provider_secret_in_exception_is_not_in_receipt_or_diagnostics(self):
        secret='sk-fixture-not-a-real-credential-123456'
        def bad(*args,**kwargs):raise ValueError('Authorization: Bearer '+secret)
        self.runtime.source_model_executor=bad
        result=self.execute([3]);self.assertEqual(result[0],'partial')
        path=self.root/'source-events/ledgers/wechat-3-clues.db'
        with sqlite3.connect(path) as db:errors=[r[0] for r in db.execute('SELECT error FROM failed_batches')]
        self.assertTrue(errors)
        self.assertEqual(sum(secret in text for text in errors+[result[2]]),0)

    def test_morning_consumes_committed_event_clues_before_parent_run_finishes(self):
        with self.runtime.knowledge.db() as db:docid=db.execute("SELECT id FROM documents WHERE json_extract(provenance,'$.conversation_type')='private'").fetchone()[0]
        doc=self.runtime.knowledge.document(docid)
        clue=self.runtime.clues.save({'title':'合成待核实合作','summary':'待确认合作需求','categories':['business'],
            'picks':[{'id':doc['id'],'hash':doc['hash'],'start':0,'end':len(doc['body'])}]})
        self.ledger.step('a'*32,3);self.ledger.finish('a'*32,3,{'event':3,'status':'succeeded','clues':[clue['id']]})
        (self.root/'schedules').mkdir()
        with sqlite3.connect(self.root/'schedules/tasks.db') as db:db.execute('CREATE TABLE runs(id TEXT,status TEXT,started_at TEXT,snapshot TEXT,output TEXT)')
        result=self.execute([10]);self.assertEqual(result[0],'succeeded',result[2])
        receipt=next(e for e in json.loads(result[2])['events'] if e['event']==10)
        self.assertEqual(receipt['clue_count'],1)
        output=self.ledger.outputs('b'*32,10)['items'][0]
        self.assertEqual(output['privacy'],'private');self.assertTrue(output['evidence']);self.assertTrue(output['location']['artifact'])
        self.assertEqual(self.calls,[])
        metadata=self.root/output['location']['artifact'];before=metadata.read_bytes()
        second=self.execute([10],'c'*32)
        self.assertEqual(next(e for e in json.loads(second[2])['events'] if e['event']==10)['status'],'skipped')
        self.assertEqual(metadata.read_bytes(),before)

    def test_switchback_legacy_once_keeps_30_message_limit_and_other_category(self):
        for n in range(35):self.add('legacy-'+str(n),False,'合成渠道经验 '+str(n))
        self.execute([3])
        before=self.sync.call_count
        def model(owner,identity,prompt,cancel,config,deadline,system_prompt=None):
            self.calls.append(prompt)
            rows=json.JSONDecoder().raw_decode(prompt.split('<source_material>',1)[1])[0]
            row=next(r for r in rows if not r['context']);ref=row['evidence'][0]['ref']
            return json.dumps({'clues':[{'title':'合成渠道经验','summary':'渠道信息，未视为主人商单','relevance':'可核对的背景信息','categories':['other'],'kind':'information','priority':'normal','quotes':[{'ref':ref}]}]})
        self.runtime.source_model_executor=model
        task={**self.task,'kind':'wechat_clues','wechat_mode':'once','wechat_review':False}
        result=self.processors.legacy('clues','e'*32,task,self.cancel,self.config,time.monotonic()+1700,None)
        self.assertEqual(result[0],'succeeded',result[2]);data=json.loads(result[2])
        self.assertEqual(data['processed'],30);self.assertIn('最多30条',data['scope'])
        self.assertEqual(self.sync.call_count,before)
        self.assertTrue(data['clues']);self.assertTrue(all('other' in self.runtime.clues.detail(cid)['categories'] for cid in data['clues']))
        with self.runtime.clue_pipeline.db() as db:self.assertEqual(db.execute('SELECT COUNT(*) FROM seen').fetchone()[0],30)

    def test_legacy_radar_keeps_original_receipt_and_masks_completed_knowledge(self):
        self.execute([7]);original=self.runtime.source_model_executor
        def model(*args,**kwargs):
            value=json.loads(original(*args,**kwargs))
            value['knowledge'][0]['title']='已完成事件不应再次保存的新标题'
            return json.dumps(value)
        self.runtime.source_model_executor=model
        task={**self.task,'kind':'wechat_radar','radar_since':'2026-10-01T00:00:00+08:00'}
        result=self.processors.legacy('radar','e'*32,task,self.cancel,self.config,time.monotonic()+1700,None)
        self.assertEqual(result[0],'succeeded',result[2]);self.assertIn('topics',json.loads(result[2]))
        with self.runtime.radar_pipeline.db() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM findings WHERE title='已完成事件不应再次保存的新标题'").fetchone()[0],0)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM analyzed').fetchone()[0],2)

    def test_same_message_can_produce_business_and_tool_without_cross_event_suppression(self):
        request='请为品牌甲写一条介绍AgentKit核验引用工具的推文'
        self.add('private',False,'品牌甲：'+request+'，合作报价请沟通。')
        def model(owner,identity,prompt,cancel,config,deadline,system_prompt=None):
            rows=json.JSONDecoder().raw_decode(prompt.split('<source_material>',1)[1])[0]
            row=next((r for r in rows if request in r['body'] and not r['context']),None)
            if not row:return '{"clues":[]}'
            ref=row['evidence'][0]['ref'];business='本次已授权事件：仅识别business' in prompt
            candidate={'title':'合成品牌邀约' if business else 'AgentKit引用核验工具','summary':'品牌邀请合作，尚未接受' if business else '工具用于核验引用','relevance':'有具体原文依据','categories':['business' if business else 'technology'],'kind':'information','priority':'normal','quotes':[{'ref':ref}]}
            if business:candidate['business_assessment']={'scope':'owner_invitation','counterparty':'品牌甲','request':request,'refs':[ref]}
            return json.dumps({'clues':[candidate]})
        self.runtime.source_model_executor=model
        result=self.execute([3,6]);self.assertEqual(result[0],'succeeded',result[2])
        events={e['event']:e for e in json.loads(result[2])['events']}
        commercial=events[3]['clues'][0];technology=events[6]['clues'][0]
        self.assertNotEqual(commercial,technology)
        self.assertEqual(self.runtime.clues.detail(commercial)['categories'],['business'])
        self.assertEqual(self.runtime.clues.detail(technology)['categories'],['technology'])
        self.assertIn('AgentKit',self.ledger.outputs('b'*32,6)['items'][0]['title'])


    def test_deal_rule_summary_without_specific_deal_is_a_valid_receipt(self):
        from deals_store import Deals
        self.runtime.deals=Deals(self.runtime)
        self.runtime.deals.save({'title':'合成待核对台账','customer':'合成客户','stage':'writing','request_key':'e'*32})
        result=self.execute([4]);self.assertEqual(result[0],'succeeded',result[2])
        events={e['event']:e for e in json.loads(result[2])['events']}
        self.assertGreater(events[4]['outputs']['count'],0)


class RecoveryRegressionTests(unittest.TestCase):
    """Failures after local writes must preserve inspectable evidence."""
    def fixture(self):
        f=EventProcessorsTests();f.setUp();self.addCleanup(f.doCleanups)
        f.processors.sync(1,'a'*32,f.task,f.cancel,f.config,time.monotonic()+60,f.ledger)
        return f

    def assert_outputs(self,f):
        with f.ledger.db() as db:
            links=db.execute('SELECT COUNT(*) FROM links').fetchone()[0]
            outputs=db.execute('SELECT COUNT(*) FROM event_outputs WHERE event=2').fetchone()[0]
            bound=db.execute('SELECT COUNT(DISTINCT output_id) FROM run_outputs WHERE event=2').fetchone()[0]
        self.assertEqual(outputs,links);self.assertEqual(bound,links)

    def test_cancel_before_last_document_retains_outputs_then_new_parent_resumes(self):
        f=self.fixture()
        class CancelOnLast:
            count=0
            def is_set(self):
                self.count+=1;return self.count==2
        partial=f.processors.links(2,'a'*32,f.task,CancelOnLast(),f.config,time.monotonic()+60,f.ledger)
        self.assertEqual(partial['status'],'partial');self.assertEqual(partial['added'],1)
        self.assertEqual(len(partial.get('_output_records',[])),1)
        self.assert_outputs(f)
        f.processors.links(2,'b'*32,f.task,f.cancel,f.config,time.monotonic()+60,f.ledger)
        self.assert_outputs(f)

    def test_two_consecutive_timeout_passes_preserve_first_outputs(self):
        f=self.fixture()
        for rid in ('a'*32,'b'*32):
            with patch('wechat_source.event_processors.time.monotonic',side_effect=[0,200]):
                partial=f.processors.links(2,rid,f.task,f.cancel,f.config,100,f.ledger)
            self.assertEqual(partial['status'],'partial');self.assert_outputs(f)
        f.processors.links(2,'c'*32,f.task,f.cancel,f.config,time.monotonic()+60,f.ledger)
        self.assert_outputs(f)

    def test_link_output_reference_is_durable_before_outer_receipt_save(self):
        f=self.fixture()
        result=f.processors.links(2,'a'*32,f.task,f.cancel,f.config,time.monotonic()+60,f.ledger)
        self.assertEqual(result['status'],'succeeded')
        # Deliberately do not call EventLedger.save_outputs, simulating process
        # death after links() committed but before Orchestrator writes result.
        self.assert_outputs(f)
        self.assertEqual(len(f.ledger.outputs('a'*32,2)['items']),2)

    def test_orphan_from_previous_version_is_reconciled_without_readding_link(self):
        f=self.fixture()
        with f.ledger.db() as db:
            row=db.execute("SELECT * FROM information WHERE privacy='group'").fetchone()
            db.execute('INSERT INTO links VALUES(?,?,?,?,?,?)',('wechat',row['item_id'],row['hash'],'https://example.invalid/group',row['privacy'],row['origin']))
        result=f.processors.links(2,'b'*32,f.task,f.cancel,f.config,time.monotonic()+60,f.ledger)
        self.assertEqual(result['added'],1);self.assert_outputs(f)
        self.assertEqual(len(f.ledger.outputs('b'*32,2)['items']),2)

    def test_transaction_failure_between_link_and_output_rolls_back_both(self):
        f=self.fixture()
        with patch('wechat_source.event_processors.output_record',side_effect=ValueError('synthetic crash')):
            with self.assertRaises(ValueError):
                f.processors.links(2,'a'*32,f.task,f.cancel,f.config,time.monotonic()+60,f.ledger)
        with f.ledger.db() as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM links').fetchone()[0],0)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM event_outputs WHERE event=2').fetchone()[0],0)
        f.processors.links(2,'b'*32,f.task,f.cancel,f.config,time.monotonic()+60,f.ledger)
        self.assert_outputs(f)


class LegacyActivationTests(unittest.TestCase):
    def fixture(self):
        from wechat_source.daemon import Jobs
        f=EventProcessorsTests();f.setUp();self.addCleanup(f.doCleanups)
        jobs=Jobs(f.runtime,Path(f.tmp.name)/'unused',autostart=False)
        return f,jobs

    def test_old_radar_alone_leaves_empty_business_progress(self):
        f,jobs=self.fixture()
        f.runtime.source_model_executor=lambda *a,**kw: '{"topics":[],"knowledge":[],"profile":[]}'
        task={**f.task,'kind':'wechat_radar','radar_since':(datetime.now(timezone.utc)-timedelta(days=7)).isoformat()}
        status,_,output=f.runtime.radar_pipeline.analyze('a'*32,task,f.cancel,f.config,time.monotonic()+120)
        self.assertEqual(status,'succeeded',output)
        with jobs.orchestra.ledger.db() as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM steps').fetchone()[0],0)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM progress').fetchone()[0],0)
        with f.runtime.radar_pipeline.db() as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM analyzed').fetchone()[0],2)

    def test_old_clues_before_activation_seed_first_native_event_without_resend(self):
        f,jobs=self.fixture()
        task={**f.task,'kind':'wechat_clues','wechat_mode':'incremental','wechat_review':False}
        status,_,output=f.runtime.clue_pipeline.analyze('a'*32,task,f.cancel,f.config,time.monotonic()+120)
        self.assertEqual(status,'succeeded',output);calls=len(f.calls)
        with jobs.orchestra.ledger.db() as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM progress').fetchone()[0],0)
        result=f.execute([3]);self.assertEqual(result[0],'succeeded',result[2])
        self.assertEqual(len(f.calls),calls)
        event=SelectiveClues(f.runtime,3,{})
        with event.db() as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM seen').fetchone()[0],2)
