"""Compatibility bridge: retain old processors, share only verified progress.

Legacy full passes still cover their original categories and limits. New partial
passes suppress only categories already committed for those exact versions.
"""
from datetime import datetime,timezone
from contextlib import closing
import json
from pathlib import Path
import sqlite3

CLUE_EVENTS={'business':3,'topics':5,'technology':6,'projects':6}
RADAR_EVENTS={'topics':5,'knowledge':7,'profile':8}


def path(pipeline):
    if getattr(pipeline,'event',None) is not None:return None
    original=getattr(pipeline,'path',None)
    if original is None or Path(original).name not in ('wechat-analysis.db','assistant.db'):return None
    workspace=getattr(getattr(pipeline,'store',None),'workspace',None)
    if workspace is None:return None
    result=Path(workspace)/'source-events/events.db'
    if not result.is_file():return None
    # Jobs initializes an empty ledger even while only legacy tasks are used.
    # Activate the bridge only after an actual native event step was claimed.
    # Initializing/opening the service must not opt legacy runs into A/B.
    with closing(sqlite3.connect(result.resolve().as_uri()+'?mode=ro',uri=True)) as db:
        active=db.execute("SELECT 1 FROM steps WHERE source='wechat' LIMIT 1").fetchone()
    return result if active else None


def completed(pipeline, docs, model=None, policy=None):
    target=path(pipeline)
    if not target or not docs:return {}
    ids=list({d['id'] for d in docs})
    with sqlite3.connect(target.resolve().as_uri()+'?mode=ro',uri=True) as db:
        rows=db.execute("SELECT event,item_id,hash,version FROM progress WHERE source='wechat' AND state='succeeded' AND item_id IN ("+','.join('?' for _ in ids)+')',ids).fetchall()
    versions={(d['id'],d['hash']) for d in docs}
    done={}
    for event,ident,digest,version in rows:
        if (ident,digest) not in versions:continue
        if model is not None and version not in ('clue-v1',model+'|'+policy):continue
        done.setdefault((ident,digest),set()).add(event)
    return done


def directive(pipeline,docs,events,model=None,policy=None):
    done=completed(pipeline,docs,model,policy)
    if not any(set(events.values()) & done.get((d['id'],d['hash']),set()) for d in docs):return ''
    mask={d['id']:[name for name,event in events.items() if event not in done.get((d['id'],d['hash']),set())] for d in docs}
    return '\n已提交的事件不能重复提取。每条新资料仅处理下列尚缺分类（原文仍可作上下文）；旧线索的other类别仍按原规则处理：\n<remaining_categories>'+json.dumps(mask,ensure_ascii=False,sort_keys=True)+'</remaining_categories>'


def filter_clues(pipeline,candidates,docs,new_ids):
    done=completed(pipeline,docs)
    if not done:return candidates
    versions={d['id']:d['hash'] for d in docs}
    result=[]
    for candidate in candidates:
        picked={p['id'] for p in candidate['picks'] if p['id'] in new_ids}
        categories=[c for c in candidate['categories'] if c not in CLUE_EVENTS or any(CLUE_EVENTS[c] not in done.get((ident,versions[ident]),set()) for ident in picked)]
        if categories:result.append({**candidate,'categories':categories})
    return result


def filter_radar(pipeline,findings,docs,new_ids):
    from .wechat_radar_pipeline import POLICY
    done=completed(pipeline,list(docs.values()),getattr(pipeline,'model',''),POLICY)
    if not done:return findings
    return [f for f in findings if any(RADAR_EVENTS[f['kind']] not in done.get((e['document_id'],e['hash']),set()) for e in f['evidence'] if e['document_id'] in new_ids)]


def record(pipeline,docs,events,run_id,version):
    target=path(pipeline)
    if not target:return
    now=datetime.now(timezone.utc).isoformat()
    with sqlite3.connect(target) as db:
        db.executemany('INSERT OR IGNORE INTO progress VALUES(?,?,?,?,?,?,?,?)',
            [('wechat',event,d['id'],d['hash'],version,'succeeded',run_id,now) for d in docs for event in set(events)])


def reconcile_review(pipeline):
    if not path(pipeline):return
    original=Path(pipeline.store.workspace)/'source-events/ledgers/wechat-9-clues.db'
    if not original.is_file():return
    with pipeline.db() as db:
        db.execute('ATTACH DATABASE ? AS event_review',(original.resolve().as_uri()+'?mode=ro',))
        db.execute('INSERT OR IGNORE INTO review_seen SELECT * FROM event_review.review_seen')
