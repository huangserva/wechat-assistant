import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
import urllib.request
import urllib.error
from http.server import ThreadingHTTPServer
from unittest.mock import patch
from datetime import datetime, timezone
from wechat_source.event_catalog import validate_events, validate_window, in_window
from wechat_source.orchestration import EventLedger, Orchestrator, redact,redact_prompt,redact_response
from wechat_source.daemon import Jobs, Handler


class ProtocolTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name);self.runtime=SimpleNamespace(workspace=self.root)
        self.task={'id':'a'*32,'kind':'source_events','source':'wechat','events':[3,5],
                   'timeout':300,'allow_commands':False,'weekdays':list(range(7))}
        self.cancel=threading.Event()

    def test_validation_rejects_unknown_future_duplicate_and_always_adds_base(self):
        self.assertEqual(validate_events('wechat',[3]),[1,2,3])
        for value in ([],[3,3],[True],[11],[12],[13],[99],list(range(100))):
            with self.subTest(value=value), self.assertRaises(ValueError):validate_events('wechat',value)
        with self.assertRaises(ValueError):validate_events('github',[1])
        for value in ({'start':'08:00','end':'08:00'},{'start':'24:00','end':'02:00'}, {'start':'08:00','end':'24:01'}):
            with self.assertRaises(ValueError):validate_window(value)

    def test_overnight_sunday_and_daytime_half_open_boundaries(self):
        t={**self.task,'window':{'start':'22:00','end':'02:00'},'weekdays':[6]}
        for point,want in [('2026-11-01T21:59:00+08:00',False),('2026-11-01T22:00:00+08:00',True),('2026-11-02T01:59:00+08:00',True),('2026-11-02T02:00:00+08:00',False)]:
            self.assertEqual(in_window(t,datetime.fromisoformat(point).timestamp()),want)
        t.update(window={'start':'08:00','end':'24:00'},weekdays=list(range(7)))
        self.assertTrue(in_window(t,datetime.fromisoformat('2026-11-01T23:59:00+08:00').timestamp()))
        self.assertFalse(in_window(t,datetime.fromisoformat('2026-11-02T00:00:00+08:00').timestamp()))

    def test_one_sync_failure_isolation_and_reattach_never_repeat(self):
        calls=[]
        def ok(n):
            def run(*args):calls.append(n);return {'status':'succeeded','processed':1}
            return run
        def bad(*args):calls.append(3);raise ValueError('provider private text must not echo')
        engine=Orchestrator(self.runtime,{1:ok(1),2:ok(2),3:bad,5:ok(5)})
        first=engine.execute('b'*32,self.task,self.cancel,{},time.monotonic()+10)
        self.assertEqual(first[0],'partial');self.assertEqual(calls,[1,2,3,5]);self.assertNotIn('provider private',first[2])
        engine.execute('b'*32,self.task,self.cancel,{},time.monotonic()+10)
        self.assertEqual(calls,[1,2,3,5])

    def test_cancel_skips_every_unsent_step(self):
        self.cancel.set();processor=unittest.mock.Mock()
        engine=Orchestrator(self.runtime,{n:processor for n in (1,2,3,5)})
        result=engine.execute('b'*32,self.task,self.cancel,{},time.monotonic()+10)
        processor.assert_not_called();self.assertEqual(result[0],'cancelled')
        self.assertTrue(all(r['status']=='skipped' for r in json.loads(result[2])['events']))

    def test_claimed_before_crash_does_not_replay_or_advance(self):
        ledger=EventLedger(self.root);docs=[{'id':'x','hash':'h'}]
        self.assertEqual(len(ledger.claim_items('wechat',3,docs,'v1','a')),1)
        reopened=EventLedger(self.root)
        self.assertEqual(reopened.claim_items('wechat',3,docs,'v1','b'),[])
        self.assertEqual(len(reopened.claim_items('wechat',5,docs,'v1','b')),1)
        reopened.settle_items(3,docs,'v1','a',success=False)
        with reopened.db() as db:self.assertEqual(db.execute('SELECT state FROM progress WHERE event=3').fetchone()[0],'needs_review')

    def test_task_comes_from_immutable_snapshot_and_input_has_no_overrides(self):
        folder=self.root/'schedules';folder.mkdir()
        with sqlite3.connect(folder/'tasks.db') as db:
            db.executescript('CREATE TABLE tasks(id TEXT,data TEXT);CREATE TABLE runs(id TEXT,task_id TEXT,snapshot TEXT,started_at TEXT);')
            db.execute('INSERT INTO runs VALUES(?,?,?,?)',('b'*32,'a'*32,json.dumps(self.task),datetime.now(timezone.utc).isoformat()))
        jobs=Jobs.__new__(Jobs);jobs.runtime=self.runtime
        tid,t=jobs.task('source_events','b'*32,'a'*32)
        self.assertEqual(tid,'a'*32);self.assertEqual(t['events'],[1,2,3,5]);self.assertGreater(t['execution_deadline_at'],time.time())
        for payload in ({'kind':'source_events'}, {'kind':'source_events','run_id':'b'*32,'task_id':'a'*32,'events':[1,2]}, {'kind':'source_events','run_id':'b'*32,'task_id':'a'*32,'api_key':'fixture-only'}):
            with self.assertRaises(ValueError):jobs.submit(payload)
        with self.assertRaises(ValueError):jobs.task('source_events','b'*32,'c'*32)

    def test_redaction_masks_headers_keys_and_query_values(self):
        raw='Authorization: Bearer fixture-value sk-fixturesynthetic123 api_key=fixture-secret https://example.invalid/?access_token=fixture-token'
        result=redact(raw)
        for secret in ('fixture-value','fixturesynthetic123','fixture-secret','fixture-token'):self.assertNotIn(secret,result)

    def test_redaction_preserves_json_quotes_backslashes_and_evidence_ids(self):
        data=[{'id':'fixed','body':'api_key="fixture-value" Authorization: Bearer fixture-header','evidence':[{'ref':'e0','text':'sk-fixturesynthetic123'}]}]
        prompt='静态规则\n<source_material>'+json.dumps(data)+'</source_material>'
        safe=redact_prompt(prompt)
        decoded=json.JSONDecoder().raw_decode(safe.split('<source_material>',1)[1])[0]
        self.assertEqual(decoded[0]['id'],'fixed');self.assertEqual(decoded[0]['evidence'][0]['ref'],'e0')
        for secret in ('fixture-value','fixture-header','fixturesynthetic123'):self.assertNotIn(secret,safe)
        self.assertEqual(json.loads(redact_response(json.dumps({'text':'api_key="fixture-value"'})))['text'].count('fixture-value'),0)

    def test_real_http_queue_shared_with_legacy_and_duplicate_parent_is_idempotent(self):
        (self.root/'schedules').mkdir()
        now=datetime.now(timezone.utc).isoformat()
        with sqlite3.connect(self.root/'schedules/tasks.db') as db:
            db.executescript('CREATE TABLE tasks(id TEXT,data TEXT);CREATE TABLE runs(id TEXT,task_id TEXT,snapshot TEXT,started_at TEXT);')
            for rid in ('b'*32,'c'*32):db.execute('INSERT INTO runs VALUES(?,?,?,?)',(rid,'a'*32,json.dumps(self.task),now))
            old={**self.task,'kind':'wechat_clues'}
            db.execute('INSERT INTO runs VALUES(?,?,?,?)',('d'*32,'a'*32,json.dumps(old),now))
        self.runtime.knowledge=SimpleNamespace(capture=SimpleNamespace(close=lambda:None))
        calls=[]
        self.runtime.source=SimpleNamespace(analyze_clues=lambda *args:(calls.append('legacy') or ('succeeded',0,'{}')))
        jobs=Jobs(self.runtime,self.root/'not-used-private-config')
        self.addCleanup(jobs.close)
        jobs.model=lambda task:{'model':'fixture'}
        def processor(event):
            def run(*args):calls.append(event);return {'status':'succeeded'}
            return run
        jobs.orchestra.processors={n:processor(n) for n in (1,2,3,5)}
        server=ThreadingHTTPServer(('127.0.0.1',0),Handler);server.jobs=jobs
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        self.addCleanup(server.server_close);self.addCleanup(server.shutdown)
        base='http://127.0.0.1:'+str(server.server_port)
        def request(path,payload=None,origin=None):
            headers={'Content-Type':'application/json','Origin':origin or base,'X-Wechat-Source':'1'}
            req=urllib.request.Request(base+'/api/source/'+path,headers=headers,data=None if payload is None else json.dumps(payload).encode())
            with urllib.request.urlopen(req,timeout=3) as response:return json.load(response)
        self.assertEqual(len(request('events')['events']),13)
        with self.assertRaises(urllib.error.HTTPError) as bad:request('run',{'kind':'source_events','run_id':'b'*32,'task_id':'a'*32},origin='https://evil.invalid')
        self.assertEqual(bad.exception.code,403);bad.exception.close()
        for rid,kind in [('b'*32,'source_events'),('b'*32,'source_events'),('c'*32,'source_events'),('d'*32,'clues')]:
            response=request('run',{'kind':kind,'run_id':rid,'task_id':'a'*32})
            self.assertEqual(response['run_id'],rid)
        until=time.monotonic()+3
        while any(jobs.get(r)['status'] in ('queued','running') for r in ('b'*32,'c'*32,'d'*32)):
            if time.monotonic()>until:self.fail('queue did not finish')
            time.sleep(.02)
        self.assertEqual(calls,[1,2,3,5,1,2,3,5,'legacy'])
        with jobs.db() as db:self.assertEqual(db.execute('SELECT COUNT(*) FROM jobs').fetchone()[0],3)

    def test_source_restart_recovers_committed_receipts_and_marks_uncertain_unsent_separately(self):
        self.runtime.knowledge=SimpleNamespace(capture=SimpleNamespace(close=lambda:None))
        first=Jobs(self.runtime,self.root/'unused',autostart=False)
        self.addCleanup(first.close)
        rid='b'*32
        with first.db() as db:
            db.execute('INSERT INTO jobs VALUES(?,?,?,?,?,?,?,?,?,?)',(rid,'source_events','a'*32,json.dumps(self.task),'running',datetime.now(timezone.utc).isoformat(),None,None,None,''))
        for number in (1,2):
            first.orchestra.ledger.step(rid,number)
            first.orchestra.ledger.finish(rid,number,{'event':number,'status':'succeeded','duration_ms':1})
        first.orchestra.ledger.step(rid,3)
        second=Jobs(self.runtime,self.root/'unused',autostart=False);self.addCleanup(second.close)
        result=second.get(rid);self.assertEqual(result['status'],'interrupted')
        events={e['event']:e for e in json.loads(result['output'])['events']}
        self.assertEqual(events[1]['status'],'succeeded');self.assertEqual(events[3]['status'],'partial')
        self.assertEqual(events[5]['status'],'skipped')
        self.assertTrue(json.loads(result['output'])['receipt_pending'])
        self.assertFalse(second.orchestra.ledger.step('c'*32,3)[1])


    def test_pending_receipt_exposes_committed_steps_and_queued_cancel_is_structured(self):
        self.runtime.knowledge=SimpleNamespace(capture=SimpleNamespace(close=lambda:None))
        jobs=Jobs(self.runtime,self.root/'unused',autostart=False);self.addCleanup(jobs.close)
        rid='b'*32;task={**self.task,'events':[1,2,3]}
        with jobs.db() as db:db.execute('INSERT INTO jobs VALUES(?,?,?,?,?,?,?,?,?,?)',(rid,'source_events','a'*32,json.dumps(task),'running',datetime.now(timezone.utc).isoformat(),None,None,None,''))
        jobs.orchestra.ledger.step(rid,1);jobs.orchestra.ledger.finish(rid,1,{'event':1,'status':'succeeded','processed':7})
        jobs.orchestra.ledger.step(rid,2)
        events=json.loads(jobs.get(rid)['output'])['events']
        self.assertEqual([e['status'] for e in events],['succeeded','running','queued']);self.assertEqual(events[0]['processed'],7)
        with jobs.db() as db:db.execute("UPDATE jobs SET status='queued' WHERE id=?",(rid,))
        reply=jobs.cancel_job(rid);self.assertEqual(reply['status'],'cancelled')
        self.assertTrue(all(e['status']=='skipped' for e in json.loads(reply['output'])['events']))


    def test_source_derives_private_route_permission_from_registered_legacy_profile_only(self):
        from wechat_source.event_processors import require_private_local
        self.runtime.knowledge=SimpleNamespace(capture=SimpleNamespace(close=lambda:None))
        folder=self.root/'schedules';folder.mkdir()
        with sqlite3.connect(folder/'tasks.db') as db:db.execute('CREATE TABLE tasks(id TEXT,data TEXT)')
        config=self.root/'fixture-models.json'
        settings={'model':'fixture','endpoint':'https://model.example.invalid/v1/chat/completions','no_api_key':True}
        config.write_text(json.dumps({'schema_version':2,'profiles':[{'id':'fixture','config':settings},{'id':'other','config':settings}]}))
        jobs=Jobs(self.runtime,config,autostart=False);self.addCleanup(jobs.close)
        task={**self.task,'profile_id':'fixture'}
        with self.assertRaises(ValueError):jobs.model(task)
        with sqlite3.connect(folder/'tasks.db') as db:db.execute('INSERT INTO tasks VALUES(?,?)',('c'*32,json.dumps({'kind':'wechat_clues','profile_id':'fixture','enabled':False})))
        derived=jobs.model(task);self.assertTrue(derived['_wechat_registered_route']);require_private_local(derived,True)
        with self.assertRaises(ValueError):jobs.model({**task,'profile_id':'other','_wechat_registered_route':True})
        with self.assertRaises(ValueError):jobs.submit({'kind':'source_events','run_id':'b'*32,'task_id':'a'*32,'_wechat_registered_route':True})
