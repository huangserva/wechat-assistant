import json
from datetime import datetime, timezone
from pathlib import Path
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from wechat_source import daemon
from wechat_source.daemon import Jobs


class QueueBudgetTest(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)
        self.seen=[]
        def analyzer(kind):
            def run(rid,task,cancel,config,deadline):
                self.seen.append((kind,deadline-time.monotonic()));return 'partial',None,'{}'
            return run
        self.runtime=SimpleNamespace(workspace=self.root,knowledge=SimpleNamespace(capture=SimpleNamespace(close=lambda:None)),
                                     source=SimpleNamespace(analyze_clues=analyzer('clues'),analyze_radar=analyzer('radar')))
        self.jobs=Jobs(self.runtime,self.root/'unused',autostart=False);self.addCleanup(self.jobs.close)
        self.jobs.model=lambda task:{'model':'fixture'}

    def backlog(self,pending):
        folder=self.root/'radar-analysis';folder.mkdir(exist_ok=True)
        (folder/'analysis-status.json').write_text(json.dumps({'pending_versions':pending}))

    def row(self,kind,claimed_ago,timeout=1800,rid=None):
        task={'kind':'wechat_'+kind,'timeout':timeout,'execution_deadline_at':time.time()-claimed_ago+timeout}
        rid=rid or (kind[0]*32)
        with self.jobs.db() as db:
            db.execute('INSERT INTO jobs VALUES(?,?,?,?,?,?,?,?,?,?)',(rid,kind,'a'*32,json.dumps(task),'queued',datetime.now(timezone.utc).isoformat(),None,None,None,''))
            return db.execute('SELECT * FROM jobs WHERE id=?',(rid,)).fetchone()

    def test_queue_wait_does_not_consume_radar_budget(self):
        # Claimed 25 minutes ago but only now started: the full 30 minutes remain.
        status,_,_=self.jobs.run_job(self.row('radar',1500),threading.Event())
        self.assertEqual(status,'partial')
        self.assertGreater(self.seen[0][1],1790)

    def test_queue_wait_is_bounded(self):
        left=self.jobs.run_job(self.row('radar',1800+1700),threading.Event())
        self.assertEqual(self.seen[0][0],'radar');self.assertLess(self.seen[0][1],101)
        self.seen.clear()
        status,_,output=self.jobs.run_job(self.row('radar',1800+1800+5,rid='e'*32),threading.Event())
        self.assertEqual(status,'timeout');self.assertEqual(json.loads(output)['error_kind'],'queue_expired')
        self.assertEqual(self.seen,[])

    def test_clues_yield_only_while_radar_backlog(self):
        self.jobs.run_job(self.row('clues',0),threading.Event())
        self.assertGreater(self.seen[-1][1],1790)
        self.backlog(daemon.RADAR_BACKLOG_VERSIONS-1)
        self.jobs.run_job(self.row('clues',0,rid='e'*32),threading.Event())
        self.assertGreater(self.seen[-1][1],1790)
        self.backlog(daemon.RADAR_BACKLOG_VERSIONS)
        self.jobs.run_job(self.row('clues',0,rid='f'*32),threading.Event())
        self.assertLessEqual(self.seen[-1][1],daemon.CLUE_SHARE_SECONDS)
        self.assertGreater(self.seen[-1][1],daemon.CLUE_SHARE_SECONDS-10)
        # Radar itself is never shortened by its own backlog.
        self.jobs.run_job(self.row('radar',0),threading.Event())
        self.assertGreater(self.seen[-1][1],1790)

    def test_unreadable_backlog_status_means_no_priority(self):
        folder=self.root/'radar-analysis';folder.mkdir()
        for raw in ('not json','[]','{"pending_versions":"9999"}','{"pending_versions":true}'):
            (folder/'analysis-status.json').write_text(raw)
            self.assertFalse(self.jobs.radar_backlog(),raw)

    def run_loop(self,expected):
        thread=threading.Thread(target=self.jobs.loop,daemon=True);self.jobs.thread=thread;thread.start()
        until=time.monotonic()+5
        while len(self.seen)<expected and time.monotonic()<until:time.sleep(.02)
        self.jobs.stop.set();thread.join(5)
        return [kind for kind,_ in self.seen]

    def test_queued_radar_goes_first_during_backlog(self):
        self.backlog(50000)
        self.row('clues',0);self.row('radar',0)
        self.assertEqual(self.run_loop(2),['radar','clues'])

    def test_queue_order_unchanged_without_backlog(self):
        self.backlog(10)
        self.row('clues',0);self.row('radar',0)
        self.assertEqual(self.run_loop(2),['clues','radar'])

    def test_source_events_keep_absolute_budget(self):
        seen=[]
        self.jobs.orchestra.execute=lambda rid,task,cancel,config,deadline:(seen.append(deadline-time.monotonic()) or ('succeeded',0,'{}'))
        task={'kind':'source_events','timeout':1800,'execution_deadline_at':time.time()-1500+1800}
        with self.jobs.db() as db:
            db.execute('INSERT INTO jobs VALUES(?,?,?,?,?,?,?,?,?,?)',('9'*32,'source_events','a'*32,json.dumps(task),'running',datetime.now(timezone.utc).isoformat(),None,None,None,''))
            row=db.execute('SELECT * FROM jobs WHERE id=?',('9'*32,)).fetchone()
        self.jobs.run_job(row,threading.Event())
        self.assertLess(seen[0],301)


if __name__=='__main__':unittest.main()
