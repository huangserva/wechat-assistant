"""Durable second-pass review of acquired, already analyzed conversation days.

This ledger never clears ordinary seen checkpoints. Failed/unfinished reviews
remain eligible; a model call or a process start does not imply coverage.
"""
from datetime import datetime, timedelta, timezone
import json
import time
from zoneinfo import ZoneInfo
from .wechat_clue_context import WORKFLOW_VERSION

ZONE = ZoneInfo('Asia/Shanghai')


def initialize(pipeline):
    with pipeline.db() as db:
        db.executescript('''CREATE TABLE IF NOT EXISTS review_seen(document_id TEXT,hash TEXT,
            day TEXT,model TEXT,policy TEXT,run_id TEXT,reviewed_at TEXT,
            PRIMARY KEY(document_id,hash,model,policy));
            CREATE TABLE IF NOT EXISTS review_totals(run_id TEXT PRIMARY KEY,reviewed INTEGER NOT NULL);''')


def queue_model(model):
    return model + '#daily-review:' + WORKFLOW_VERSION


def _bounds():
    return ((datetime.now(timezone.utc) - timedelta(days=7)).isoformat(),
            datetime.now(ZONE).replace(hour=0, minute=0, second=0, microsecond=0).astimezone(timezone.utc).isoformat())


def _query(pipeline, model, ready=False, run_id='', manual=False):
    lower, upper = _bounds()
    sql = ''' FROM kb.documents d JOIN seen s ON s.document_id=d.id AND s.hash=d.hash
        LEFT JOIN review_seen a ON a.document_id=d.id AND a.hash=d.hash AND a.model=? AND a.policy=?'''
    parameters = [model, WORKFLOW_VERSION]
    if ready:
        sql += ' LEFT JOIN retry_documents r ON r.document_id=d.id AND r.hash=d.hash AND r.model=?'
        parameters.append(queue_model(model))
    sql += " WHERE d.source='wechat' AND d.kind='wechat' AND d.modified>=? AND d.modified<? AND a.document_id IS NULL"
    parameters += [lower, upper]
    if ready:
        sql += " AND (r.document_id IS NULL OR (r.run_id!=? AND (? OR (r.state='waiting' AND r.next_retry_at<=?))))"
        parameters += [run_id, int(manual), time.time()]
    return sql, parameters


def pending(pipeline, model, *, run_id='', manual=False, limit=30):
    from .event_progress import reconcile_review
    reconcile_review(pipeline)
    with pipeline.db() as db:
        db.execute('ATTACH DATABASE ? AS kb', (pipeline.store.knowledge.path.as_uri() + '?mode=ro',))
        sql, parameters = _query(pipeline, model, True, run_id, manual)
        priority = "CASE WHEN instr(d.body,'合作')>0 OR instr(d.body,'报价')>0 OR instr(d.body,'商单')>0 THEN 0 WHEN json_extract(d.provenance,'$.conversation_type')='private' THEN 1 ELSE 2 END"
        seed = db.execute('SELECT d.*' + sql + ' ORDER BY ' + priority + ',d.modified,d.id LIMIT 1', parameters).fetchone()
        if not seed:
            return '', []
        day = datetime.fromisoformat(seed['modified']).astimezone(ZONE).date()
        start = datetime.combine(day, datetime.min.time(), ZONE).astimezone(timezone.utc).isoformat()
        end = datetime.combine(day + timedelta(days=1), datetime.min.time(), ZONE).astimezone(timezone.utc).isoformat()
        chat = json.loads(seed['provenance']).get('chatroom_id')
        rows = db.execute('SELECT d.*' + sql + ' AND d.modified>=? AND d.modified<? AND '
                          + ("json_extract(d.provenance,'$.chatroom_id')=?" if chat else 'd.id=?')
                          + ' ORDER BY d.modified,d.id LIMIT ?', parameters + [start, end, chat or seed['id'], limit]).fetchall()
    return str(day), [{**dict(r), 'provenance': json.loads(r['provenance'])} for r in rows]


def checkpoint(db, docs, day, model, run_id):
    count = db.executemany('INSERT OR IGNORE INTO review_seen VALUES(?,?,?,?,?,?,?)',
                           [(d['id'], d['hash'], day, model, WORKFLOW_VERSION, run_id,
                             datetime.now(timezone.utc).isoformat()) for d in docs]).rowcount
    db.execute('INSERT INTO review_totals VALUES(?,?) ON CONFLICT(run_id) DO UPDATE SET reviewed=reviewed+excluded.reviewed', (run_id, count))


def status(pipeline, model):
    with pipeline.db() as db:
        db.execute('ATTACH DATABASE ? AS kb', (pipeline.store.knowledge.path.as_uri() + '?mode=ro',))
        sql, parameters = _query(pipeline, model)
        row = db.execute('SELECT COUNT(*) AS pending,MIN(d.modified) AS oldest' + sql, parameters).fetchone()
        reviewed = db.execute('SELECT COUNT(*) FROM review_seen WHERE model=? AND policy=?', (model, WORKFLOW_VERSION)).fetchone()[0]
    return {'pending_versions': row['pending'], 'reviewed_versions': reviewed,
            'oldest_day': str(datetime.fromisoformat(row['oldest']).astimezone(ZONE).date()) if row['oldest'] else None,
            'scope': '最近七天已分析缓存的完整会话日复查，今日仍做增量；不代表全微信覆盖'}


def retries(pipeline, model):
    with pipeline.db() as db:
        db.execute('ATTACH DATABASE ? AS kb', (pipeline.store.knowledge.path.as_uri() + '?mode=ro',))
        # The ordinary seen ledger already includes reviewed inputs. Review
        # retries must therefore consult review_seen, not ordinary seen.
        rows = db.execute(
            '''SELECT f.*,COUNT(*) AS documents FROM retry_documents r
               JOIN failed_batches f ON f.id=r.batch_id JOIN kb.documents d ON d.id=r.document_id AND d.hash=r.hash
               LEFT JOIN review_seen a ON a.document_id=d.id AND a.hash=d.hash AND a.model=? AND a.policy=?
               WHERE r.model=? AND a.document_id IS NULL AND d.modified>=? AND d.modified<? GROUP BY f.id''',
            [model, WORKFLOW_VERSION, queue_model(model), *_bounds()]).fetchall()
    return [{'batch_id': r['id'], 'message': r['error'], 'attempts': r['attempts'], 'state': r['state'],
             'documents': r['documents'], 'analysis_mode': 'daily_review',
             'next_retry_at': datetime.fromtimestamp(r['next_retry_at'], timezone.utc).isoformat() if r['next_retry_at'] is not None else None} for r in rows]
