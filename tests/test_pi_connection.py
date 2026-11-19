"""Connection diagnostics use only synthetic providers and temporary workspaces."""
import fcntl
import importlib
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from wechat_source import pi_executor as pe
FIELDS={'category','error_name','cause_code','http_status','elapsed_ms','attempt','retried','retry_skipped_reason'}
POISON='private-sentinel-not-a-key'


class ExecutorConnectionTests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory();self.addCleanup(tmp.cleanup);self.root=Path(tmp.name)
        self.owner=SimpleNamespace(root=self.root,store=SimpleNamespace(workspace=self.root))
        self.worker=self.root/'worker.cjs'
        self.worker.write_text('''require('readline').createInterface({input:process.stdin}).on('line',l=>{
const r=JSON.parse(l);if(r.type!=='run')return;
const cat=r.config.category;
if(r.config.counter_file)require('fs').appendFileSync(r.config.counter_file,'call\\n');
process.stdout.write(JSON.stringify({type:'ready',tools:[]})+'\\n');
process.stdout.write(JSON.stringify({type:'done',status:'error',stop_reason:r.config.stop_reason||'error',transport_diagnostic:{category:cat,error_name:'TypeError',cause_code:cat==='network_connection'?'ECONNRESET':null,http_status:cat==='authentication'?401:null,elapsed_ms:3,attempt:1,message:'private-sentinel-not-a-key',url:'https://private.invalid/?key=private-sentinel-not-a-key'}})+'\\n');
});''')
        self.engine=pe.PiExecutor(self.worker);self.cancel=threading.Event()
        self.config={'model':'synthetic','timeout_seconds':.2,'category':'network_connection'}
        self.slot_patch=patch.object(pe,'backend_slots',return_value='ready');self.slot_patch.start();self.addCleanup(self.slot_patch.stop)
    def call(self,budget=60,identity='batch'):
        return self.engine.execute(self.owner,identity,'unrelated synthetic',self.cancel,self.config,time.monotonic()+budget)
    def receipt(self,identity='batch'):
        return json.loads((self.root/'analysis-pi'/identity/'execution-receipt.json').read_text())
    def test_network_retries_once_and_is_compatible_parent(self):
        with patch.object(self.cancel,'wait',return_value=False) as wait:
            with self.assertRaises(pe.ModelConnectionError) as caught:self.call()
        wait.assert_called_once_with(1.0)
        self.assertEqual(caught.exception.failure_kind,'model_failed')
        r=self.receipt();self.assertEqual(len(r['attempts']),2);self.assertEqual(r['model_connection_retries'],1)
        self.assertEqual(r['model_diagnostic']['category'],'network_connection')
        self.assertEqual(r['model_diagnostic']['retry_skipped_reason'],'attempt_limit')
        self.assertTrue(r['model_diagnostic']['retried']);self.assertNotIn(POISON,json.dumps(r))
    def test_every_nonretryable_category_never_retries(self):
        for category in ['authentication','rate_limit','context_limit','local_config','unknown']:
            with self.subTest(category=category):
                self.config['category']=category
                with patch.object(self.cancel,'wait',return_value=False) as wait:
                    with self.assertRaises(pe.ModelDiagnosticError):self.call(identity=category)
                wait.assert_not_called();r=self.receipt(category)
                self.assertEqual(len(r['attempts']),1);self.assertEqual(r['model_diagnostic']['retry_skipped_reason'],'non_retryable')
    def test_repair_timeout_keeps_legacy_physical_second_call(self):
        for category,count in (('timeout',2),('network_connection',1)):
            counter=self.root/(category+'-calls');self.config.update(category=category,counter_file=str(counter))
            with self.subTest(category=category):
                with self.assertRaises(ValueError) as caught:self.call(identity=category+'-repair')
                self.assertEqual(len(counter.read_text().splitlines()),count)
                self.assertEqual(getattr(caught.exception,'failure_kind',None),'model_timeout' if category=='timeout' else 'model_failed')
                self.assertEqual(len(self.receipt(category+'-repair')['attempts']),count)
    def test_unknown_aborted_preserves_existing_unresponsive_parent(self):
        self.config.update(category='unknown',stop_reason='aborted')
        with self.assertRaisesRegex(ValueError,'模型无响应') as caught:self.call()
        self.assertIsNone(getattr(caught.exception,'failure_kind',None));self.assertEqual(len(self.receipt()['attempts']),1)
        self.assertEqual(self.receipt()['model_diagnostic']['category'],'unknown')
    def test_budget_and_repair_request_never_retry(self):
        for budget,identity,reason in [(2,'budget','insufficient_budget'),(60,'batch-repair','repair_request')]:
            with self.subTest(reason=reason),patch.object(self.cancel,'wait',return_value=False) as wait:
                with self.assertRaises(ValueError):self.call(budget,identity)
                wait.assert_not_called();self.assertEqual(self.receipt(identity)['model_diagnostic']['retry_skipped_reason'],reason)
    def test_cancellation_during_backoff(self):
        def stop(_):self.cancel.set();return True
        with patch.object(self.cancel,'wait',side_effect=stop):
            with self.assertRaises(ValueError):self.call()
        self.assertEqual(len(self.receipt()['attempts']),1)
        self.assertEqual(self.receipt()['model_diagnostic']['retry_skipped_reason'],'cancelled')
    def test_budget_rechecked_after_backoff(self):
        # The delay is cancellable and budget is checked again after it completes.
        def advance(_):self.config['timeout_seconds']=200;return False
        with patch.object(self.cancel,'wait',side_effect=advance):
            with self.assertRaises(ValueError):self.call()
        self.assertEqual(self.receipt()['model_diagnostic']['retry_skipped_reason'],'insufficient_budget')
    def test_lock_is_held_between_attempts_and_released_after_failure(self):
        def check(_):
            fd=os.open(pe.lease_path(self.root,self.config),os.O_RDWR)
            try:
                with self.assertRaises(BlockingIOError):fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
            finally:os.close(fd)
            return False
        with patch.object(self.cancel,'wait',side_effect=check):
            with self.assertRaises(ValueError):self.call()
        fd=os.open(pe.lease_path(self.root,self.config),os.O_RDWR)
        try:fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        finally:os.close(fd)
    def test_shared_attempt_limit_includes_empty_output(self):
        def fail(*args):
            fail.calls+=1
            if fail.calls==1:raise pe.EmptyModelOutput('empty')
            raise pe.ModelConnectionError({'category':'network_connection','cause_code':'ECONNRESET'})
        fail.calls=0
        with patch.object(self.engine,'run',side_effect=fail),patch.object(self.cancel,'wait',return_value=False) as wait:
            with self.assertRaises(ValueError):self.call()
        self.assertEqual(fail.calls,2);wait.assert_not_called()
    def test_closed_whitelist_rejects_injected_values(self):
        d=pe.clean_model_diagnostic(dict(category=POISON,error_name=POISON,cause_code=POISON,http_status=True,elapsed_ms=POISON,attempt=-1,message=POISON,retried=POISON,retry_skipped_reason=POISON))
        self.assertEqual(d,{'category':'unknown','error_name':None,'cause_code':None,'http_status':None,'elapsed_ms':0,'attempt':1})
        for value in [None,'bad',[],13]:self.assertIsNone(pe.clean_model_diagnostic(value))



if __name__=='__main__':unittest.main()
