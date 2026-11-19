import json
from datetime import datetime, timezone
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
import urllib.request
import urllib.error

PACKAGE=Path(__file__).resolve().parents[1]
ADAPTERS=Path('/Users/huangzongning/Documents/Codex/2026-10-01/new-chat/outputs/article-studio')
sys.path.insert(0,str(PACKAGE));sys.path.insert(0,str(ADAPTERS))
from knowledge_store import Knowledge
from model_settings import save_private


class IndependentServiceTest(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        store=SimpleNamespace(workspace=self.root)
        k=Knowledge(store,sources=[])
        self.docid='a'*32;self.hash='b'*64;self.body='这是合成验收消息：知识需要可追溯引用。'
        with k.db() as db:
            db.execute('INSERT INTO documents VALUES(?,?,?,?,?,?,?,?,?,?)',(self.docid,'wechat','wechat','合成验收',self.body,'',time.strftime('%Y-%m-%dT%H:%M:%S+00:00',time.gmtime()),'[]',self.hash,json.dumps({'chatroom_id':'fixture@chatroom','sender':'__self__','is_self':True,'conversation_type':'group'})))
        (self.root/'schedules').mkdir()
        task={'kind':'wechat_radar','profile_id':'synthetic','timeout':20,'radar_since':'2026-10-06T00:00:00+00:00','allow_commands':False,'enabled':True,'body':'合成测试','frequency':'interval','minutes':60,'name':'合成雷达'}
        with sqlite3.connect(self.root/'schedules/tasks.db') as db:
            db.executescript('CREATE TABLE tasks(id TEXT PRIMARY KEY,data TEXT);CREATE TABLE runs(id TEXT PRIMARY KEY,task_id TEXT,snapshot TEXT,started_at TEXT);')
            db.execute('INSERT INTO tasks VALUES(?,?)',('c'*32,json.dumps(task)))
            # The daemon derives the absolute run limit from the scheduler's own start time.
            db.execute('INSERT INTO runs VALUES(?,?,?,?)',('d'*32,'c'*32,json.dumps(task),datetime.now(timezone.utc).isoformat()))
        registry=self.root/'models.json'
        save_private(registry,{'schema_version':2,'profiles':[{'id':'synthetic','config':{'model':'fixture','endpoint':'http://127.0.0.1:1/v1/chat/completions','no_api_key':True}}]})
        self.worker=self.root/'worker.mjs'
        answer={'topics':[],'knowledge':[{'title':'合成引用知识','summary':'验收可追溯引用','tags':['合成'],'refs':['e0']}],'profile':[]}
        self.worker.write_text("import readline from 'node:readline'; const rl=readline.createInterface({input:process.stdin}); rl.on('line',l=>{const p=JSON.parse(l);if(p.type==='run'){console.log(JSON.stringify({type:'ready',tools:[]}));console.log(JSON.stringify({type:'done',status:'done',answer:"+json.dumps(json.dumps(answer,ensure_ascii=False),ensure_ascii=False)+"}));}});")
        with socket.socket() as sock:sock.bind(('127.0.0.1',0));self.port=sock.getsockname()[1]
        self.base='http://127.0.0.1:'+str(self.port)
        self.child=subprocess.Popen([sys.executable,'-m','wechat_source.daemon','--workspace',str(self.root),'--adapters',str(ADAPTERS),'--worker',str(self.worker),'--model-config',str(registry),'--port',str(self.port)],cwd=PACKAGE,stdout=subprocess.DEVNULL,stderr=subprocess.PIPE,text=True)
        self.addCleanup(self.shutdown)
        until=time.monotonic()+10
        while True:
            if self.child.poll() is not None:self.fail(self.child.stderr.read())
            try:self.api('status');break
            except OSError:
                if time.monotonic()>until:raise
                time.sleep(.05)
    def shutdown(self):
        if self.child.poll() is None:self.child.terminate();self.child.wait(timeout=15)
        self.child.stderr.close()
    def api(self,path,payload=None,headers=None):
        h={'Origin':self.base,'X-Wechat-Source':'1','Content-Type':'application/json'}
        if headers:h.update(headers)
        req=urllib.request.Request(self.base+'/api/source/'+path,data=None if payload is None else json.dumps(payload).encode(),headers=h)
        op=urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with op.open(req,timeout=3) as r:return json.load(r)
    def wait(self,rid):
        until=time.monotonic()+10
        while True:
            r=self.api('jobs/'+rid)
            if r['status'] not in ('queued','running'):return r
            if time.monotonic()>until:self.fail(r)
            time.sleep(.05)
    def test_processing_and_cli_receipt_without_any_workbench_server(self):
        first=self.api('run',{'kind':'radar','run_id':'d'*32,'task_id':'c'*32})
        duplicate=self.api('run',{'kind':'radar','run_id':'d'*32,'task_id':'c'*32})
        self.assertEqual(first['run_id'],duplicate['run_id'])
        result=self.wait(first['run_id']);self.assertEqual(result['status'],'succeeded',result)
        rows=self.api('results?kind=knowledge')['items'];self.assertEqual(len(rows),1)
        evidence=rows[0]['evidence'][0];self.assertEqual(evidence['document_id'],self.docid);self.assertEqual(evidence['text'],self.body)
        with sqlite3.connect(self.root/'radar-analysis/assistant.db') as db:self.assertEqual(db.execute('SELECT COUNT(*) FROM analyzed').fetchone()[0],1)
        cli=subprocess.run([sys.executable,'-m','wechat_source','--workspace',str(self.root),'--base',self.base,'job',first['run_id']],cwd=PACKAGE,capture_output=True,text=True)
        self.assertEqual(cli.returncode,0,cli.stderr)
        # CLI calls the Radar API in production; the source daemon uses identical routes.
        self.assertEqual(json.loads(cli.stdout)['run_id'],first['run_id'])
    def test_rejects_unauthorized_requests_and_scope_overrides(self):
        for payload in ({'kind':'radar','radar_since':'2020-01-01'},{'kind':'radar','api_key':'bad'},{'kind':'radar','run_id':'d'*32}):
            with self.assertRaises(urllib.error.HTTPError):self.api('run',payload)
        with self.assertRaises(urllib.error.HTTPError):self.api('run',{'kind':'radar'}, {'Origin':'https://evil.invalid'})
        self.assertEqual(self.api('status')['jobs'],[])
    def test_quarantined_batch_is_viewable_and_manual_retry_only_requeues(self):
        # Two invalid answers quarantine the batch instead of replaying it every hour.
        self.worker.write_text("import readline from 'node:readline';const rl=readline.createInterface({input:process.stdin});rl.on('line',l=>{const p=JSON.parse(l);if(p.type==='run'){console.log(JSON.stringify({type:'ready',tools:[]}));console.log(JSON.stringify({type:'done',status:'done',answer:'invalid json'}));}});")
        first=self.api('run',{'kind':'radar','run_id':'d'*32,'task_id':'c'*32})
        result=self.wait(first['run_id']);self.assertEqual(result['status'],'partial',result)
        data=json.loads(result['output'])
        self.assertEqual((data['error_kind'],data['quarantined'],data['processed']),('quarantined',1,0))
        view=self.api('radar-quarantine')
        self.assertEqual(view['schema'],'wechat-source/v1');self.assertEqual(view['counts'],{'validation':1})
        self.assertEqual(view['items'][0]['document_id'],self.docid)
        self.assertIn('document='+self.docid,view['items'][0]['url'])
        # The held batch is reported separately, not as pending work to replay.
        stages=self.api('status')['stages']['radar']
        self.assertFalse(stages['has_pending']);self.assertEqual(stages['quarantined_versions'],1)
        # An empty or malformed retry request never clears the ledger.
        for payload in ({},{'document_ids':[]},{'document_ids':'x'},{'document_ids':['a'*201]},{'document_ids':['a'],'extra':1}):
            with self.assertRaises(urllib.error.HTTPError):self.api('radar-quarantine/retry',payload)
        self.assertEqual(self.api('radar-quarantine')['counts'],{'validation':1})
        # Manual retry only re-queues; the source text and existing results stay.
        self.assertEqual(self.api('radar-quarantine/retry',{'document_ids':[self.docid]})['requeued'],1)
        self.assertEqual(self.api('radar-quarantine')['items'],[])
        self.assertTrue(self.api('status')['stages']['radar']['has_pending'])
        with sqlite3.connect(self.root/'knowledge/knowledge.db') as kb:
            self.assertEqual(kb.execute('SELECT COUNT(*) FROM documents').fetchone()[0],1)
        with sqlite3.connect(self.root/'radar-analysis/assistant.db') as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM analyzed').fetchone()[0],0)

    def test_cancelled_pi_never_advances_checkpoint_and_can_resume(self):
        self.worker.write_text("import readline from 'node:readline';readline.createInterface({input:process.stdin}).on('line',l=>{const p=JSON.parse(l);if(p.type==='run')console.log(JSON.stringify({type:'ready',tools:[]}));if(p.type==='cancel'){console.log(JSON.stringify({type:'done',status:'cancelled',answer:''}));}});")
        first=self.api('run',{'kind':'radar'})
        until=time.monotonic()+5
        while self.api('jobs/'+first['run_id'])['status']=='queued' and time.monotonic()<until:time.sleep(.05)
        self.api('jobs/'+first['run_id']+'/cancel',{})
        result=self.wait(first['run_id']);self.assertNotEqual(result['status'],'succeeded')
        with sqlite3.connect(self.root/'radar-analysis/assistant.db') as db:self.assertEqual(db.execute('SELECT COUNT(*) FROM analyzed').fetchone()[0],0)
        self.assertTrue(self.api('status')['stages']['radar']['has_pending'])

if __name__=='__main__':unittest.main()
