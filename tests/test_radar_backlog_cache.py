from contextlib import contextmanager
from datetime import datetime,timezone,timedelta
import json
from pathlib import Path
import tempfile
import unittest
from types import SimpleNamespace
from knowledge_store import Knowledge
from wechat_source.wechat_radar_pipeline import RadarPipeline,POLICY,PRIORITY_SQL,CHAT_SQL,LOW_SIGNAL_CHATS,encoded

NOW=datetime.now(timezone.utc)
SINCE=(NOW-timedelta(days=15)).isoformat()


class Traced(RadarPipeline):
    statements=None
    @contextmanager
    def db(self):
        with super().db() as db:
            if self.statements is not None:db.set_trace_callback(self.statements.append)
            yield db


def reference(pipe,task):
    # Selection rule before ranking was cached: rank the whole window on every batch.
    low=list(LOW_SIGNAL_CHATS)
    recent=(datetime.now(timezone.utc)-timedelta(hours=72)).isoformat(timespec='seconds')
    with RadarPipeline.db(pipe) as db:
        db.execute('ATTACH DATABASE ? AS kb',(pipe.store.knowledge.path.as_uri()+'?mode=ro',))
        for start in (recent,task['radar_since']):
            base,params=RadarPipeline.queue(start,low)
            seed=db.execute('SELECT d.* '+base+' ORDER BY '+PRIORITY_SQL+',d.modified DESC,d.id DESC LIMIT 1',params).fetchone()
            if seed:break
        else:return []
        chat=json.loads(seed['provenance']).get('chatroom_id','')
        rows=db.execute('SELECT d.* '+base+' AND '+CHAT_SQL+'=? ORDER BY abs(julianday(d.modified)-julianday(?)),d.modified DESC,d.id DESC LIMIT 30',params+(chat,seed['modified'])).fetchall()
    return [r['id'] for r in sorted(rows,key=lambda r:(r['modified'],r['id']))]


class BacklogCacheTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        root=Path(self.tmp.name)/'workspace';root.mkdir()
        self.runtime=SimpleNamespace(workspace=root)
        self.runtime.knowledge=Knowledge(self.runtime,sources=[])
        self.addCleanup(lambda:getattr(self.runtime.knowledge,'capture',None) and self.runtime.knowledge.capture.close())
        self.n=0;docs=[]
        for chat,count,words in (('g1@chatroom',90,'闲聊'),('g2@chatroom',70,'讨论'),('wxid_peer',25,'私聊'),(LOW_SIGNAL_CHATS[0],15,'吃饭')):
            for i in range(count):
                body=words+str(i)+(' 报价多少' if chat=='g2@chatroom' and i%9==0 else '')
                # Several messages share one timestamp to exercise tie ordering.
                docs.append((chat,body,NOW-timedelta(days=4,minutes=(i//3)*7+len(chat))))
        self.write(docs)
        self.pipe=Traced(self.runtime);self.pipe.statements=[]
        self.task={'radar_since':SINCE,'body':''}

    def write(self,docs):
        with self.runtime.knowledge.db() as db:
            db.execute('CREATE TEMP TABLE IF NOT EXISTS seen(id TEXT PRIMARY KEY)')
            for chat,body,at in docs:
                self.n+=1
                p={'chatroom_id':chat,'sender':'peer','conversation_type':'group' if chat.endswith('@chatroom') else 'private','is_self':False}
                self.runtime.knowledge._write(db,'wechat','k'+str(self.n),'wechat','fixture',body,modified=at.isoformat(),provenance=p)

    def mark(self,ids,table='analyzed'):
        with self.runtime.knowledge.db() as kb:
            hashes={r['id']:r['hash'] for r in kb.execute('SELECT id,hash FROM documents')}
        with RadarPipeline.db(self.pipe) as db:
            for i in ids:
                if table=='analyzed':db.execute('INSERT INTO analyzed VALUES(?,?,?,?,?,?)',(i,hashes[i],'m',POLICY,'r',''))
                else:db.execute('INSERT INTO quarantined VALUES(?,?,?,?,?,?)',(i,hashes[i],'validation','','r',''))

    def full_scans(self):
        return [s for s in self.pipe.statements if SINCE in s and 'd.id IN' not in s]

    def test_batches_match_whole_window_ranking(self):
        steps=0
        while True:
            expected=reference(self.pipe,self.task)
            got=[d['id'] for d in self.pipe.pending(self.task,'m')]
            self.assertEqual(got,expected,'batch '+str(steps))
            if not got:break
            steps+=1
            self.mark(got,'quarantined' if steps==3 else 'analyzed')
            if steps==4:self.write([('g1@chatroom','刚到的新消息',NOW-timedelta(minutes=5))])
        self.assertGreater(steps,5)

    def test_whole_window_is_ranked_once_not_per_batch(self):
        for _ in range(6):
            docs=self.pipe.pending(self.task,'m');self.assertTrue(docs)
            self.mark([d['id'] for d in docs])
        self.assertEqual(len(self.full_scans()),1,len(self.full_scans()))

    def test_version_pending_after_ranking_is_still_found(self):
        while docs:=self.pipe.pending(self.task,'m'):self.mark([d['id'] for d in docs])
        with self.runtime.knowledge.db() as kb:
            row=kb.execute("SELECT id,provenance FROM documents WHERE body='闲聊0'").fetchone()
        with RadarPipeline.db(self.pipe) as db:db.execute('DELETE FROM analyzed WHERE document_id=?',(row['id'],))
        self.assertEqual([d['id'] for d in self.pipe.pending(self.task,'m')],[row['id']])

    def test_id_probe_uses_primary_key(self):
        base,params=RadarPipeline.queue(SINCE,list(LOW_SIGNAL_CHATS),by_id=True)
        with RadarPipeline.db(self.pipe) as db:
            db.execute('ATTACH DATABASE ? AS kb',(self.runtime.knowledge.path.as_uri()+'?mode=ro',))
            plan=' '.join(str(tuple(r)) for r in db.execute('EXPLAIN QUERY PLAN SELECT d.* '+base+' AND d.id IN (?,?)',params+('a','b')))
        self.assertNotIn('documents_source_date',plan);self.assertIn('sqlite_autoindex_documents_1',plan)


if __name__=='__main__':unittest.main()
