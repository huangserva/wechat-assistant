"""Source-bound, read-only state for Pi and append-only clue continuations."""
import json
from pathlib import Path
from .contracts import digest

WORKFLOW_VERSION = 'wechat-conversation-state-v1'


def instructions():
    return (Path(__file__).parent / 'prompts' / 'wechat-clues.md').read_text()


def existing_clues(pipeline, batch):
    chats = {d['provenance'].get('chatroom_id') for d in batch} - {None, ''}
    if not chats:
        return [], []
    with pipeline.store.clues.db() as db:
        placeholders = ','.join('?' for _ in chats)
        rows = db.execute('''SELECT DISTINCT t.id FROM threads t JOIN entries x ON x.thread_id=t.id,
            json_each(x.data,'$.evidence') e WHERE json_extract(e.value,'$.source')='wechat'
            AND json_extract(e.value,'$.provenance.chatroom_id') IN ('''+placeholders+''')
            ORDER BY t.updated_at DESC LIMIT 20''', sorted(chats)).fetchall()
    state = []; anchors = {}
    for row in rows:
        detail = pipeline.store.clues.detail(row['id'], limit=3)
        # Initial demand can be older than the latest three follow-ups.
        with pipeline.store.clues.db() as db:
            initial = db.execute('SELECT data FROM entries WHERE thread_id=? ORDER BY rowid LIMIT 1', (row['id'],)).fetchone()
        entries = detail['entries'] + ([json.loads(initial['data'])] if initial else [])
        history = []; proofs = []; seen = set()
        for entry in entries:
            for evidence in entry.get('evidence', []):
                if evidence.get('source') != 'wechat' or evidence.get('provenance', {}).get('chatroom_id') not in chats:
                    continue
                signature = (evidence['document_id'], evidence['hash'], evidence['start'], evidence['end'])
                if signature in seen:
                    continue
                seen.add(signature)
                try:
                    doc = pipeline.store.knowledge.document(evidence['document_id'])
                    current = doc['hash'] == evidence['hash'] and doc['source'] == 'wechat' and doc['provenance'].get('chatroom_id') in chats
                except ValueError:
                    current = False
                history.append({'document_id': evidence['document_id'], 'hash': evidence['hash'],
                                'excerpt': pipeline.model_body({'body': evidence.get('excerpt', '')})[:800],
                                'message_time': evidence.get('modified'), 'current': current})
                if current:
                    anchors[doc['id']] = doc
                    proofs.append({k: evidence[k] for k in ('document_id', 'hash', 'start', 'end')})
                if len(history) >= 8:
                    break
            if len(history) >= 8:
                break
        if history:
            # Only WeChat excerpts enter this WeChat workflow. Mixed-source
            # summaries can contain unrelated Gmail data; do not forward them.
            mixed = any(e.get('source') != 'wechat' for entry in entries for e in entry.get('evidence', []))
            state.append({'id': detail['id'], 'revision': detail['revision'],
                          'title': '' if mixed else detail['title'],
                          'summary': '' if mixed else detail['summary'],
                          'categories': detail['categories'], 'status': detail['status'],
                          'frozen_history': history, '_proofs': proofs})
    return state, list(anchors.values())


def validate_continuation(value, picks, catalog, existing, new_ids):
    if not isinstance(value, dict) or set(value) != {'id', 'revision', 'refs'}:
        raise ValueError('续接线索必须提供已有编号、版本与前后关联证据编号')
    target = next((c for c in existing if c['id'] == value.get('id')), None)
    if not target or type(value.get('revision')) is not int or value['revision'] != target['revision']:
        raise ValueError('模型只能续接本次提供的已有线索及其当前版本')
    if not any(p['id'] in new_ids for p in picks):
        raise ValueError('续接线索必须引用本批新消息或复查消息')
    old = [p for p in picks if any(p['id'] == e['document_id'] and p['hash'] == e['hash']
           and e['start'] <= p['start'] < p['end'] <= e['end'] for e in target['_proofs'])]
    if not old:
        raise ValueError('续接线索缺少仍然有效的既有原文依据，不能按关键词猜测合并')
    chats = {catalog[p['id']]['provenance'].get('chatroom_id') for p in picks}
    if None in chats or len(chats) != 1:
        raise ValueError('微信自动续接仅限同一明确会话的事件；跨来源关联待核对')
    return {'id': target['id'], 'revision': target['revision']}


def bind_history_refs(pipeline, existing, material, refs):
    catalog = {d['id']: d for d in material}
    for clue in existing:
        for proof in clue['_proofs']:
            doc = catalog.get(proof['document_id'])
            if not doc or pipeline.model_body(doc) != doc['body']:
                continue
            for start in range(proof['start'], proof['end'], 1000):
                end = min(start + 1000, proof['end'])
                value = {'id': doc['id'], 'start': start, 'end': end, 'text': doc['body'][start:end]}
                if value not in refs.values():
                    refs['h' + str(len(refs))] = value


def reanalysis_conflicts(pipeline, snaps):
    matches={}
    with pipeline.store.clues.db() as db:
        for snap in snaps:
            rows=db.execute("""SELECT t.id AS thread_id,x.id AS entry_id,e.key AS evidence_index,
                json_extract(e.value,'$.document_id') AS document_id,json_extract(e.value,'$.hash') AS hash,
                json_extract(e.value,'$.start') AS start,json_extract(e.value,'$.end') AS end
                FROM threads t JOIN entries x ON x.thread_id=t.id,json_each(x.data,'$.evidence') e
                WHERE EXISTS (SELECT 1 FROM json_each(t.data,'$.categories') c WHERE c.value='other')
                AND NOT EXISTS (SELECT 1 FROM json_each(t.data,'$.categories') c WHERE c.value='business')
                AND json_extract(e.value,'$.document_id')=? AND json_extract(e.value,'$.hash')=?
                AND json_extract(e.value,'$.start')<=? AND json_extract(e.value,'$.end')>=?""",
                (snap['document_id'],snap['hash'],snap['start'],snap['end'])).fetchall()
            for row in rows:
                value=dict(row);matches[tuple(value.values())]=value
    return [matches[key] for key in sorted(matches)]


def reanalysis_other_ids(pipeline, snaps):
    return sorted({row['thread_id'] for row in reanalysis_conflicts(pipeline,snaps)})


def persist_candidate(pipeline, candidate, snaps, producer_key, existing, *, reanalysis=False):
    # An explicitly requested second pass must not inherit an old automatic
    # "other" verdict through containment deduplication. Keep both records and
    # require human review; the ordinary persistence path below stays unchanged.
    assessment = candidate.get('business_assessment', {})
    if reanalysis and assessment.get('eligible') is False:
        code=assessment.get('reason_code') or 'BF_BUSINESS_BASIS'
        reason=str(assessment.get('reason') or '未通过回补业务依据校验')
        if not reason.startswith(code):reason=code+'：'+reason
        assessment={**assessment,'reason_code':code,'reason':reason}
        candidate={**candidate,'business_assessment':assessment,'reason':reason}
        snaps=[{**s,'analysis':{**s.get('analysis',{}),'business_assessment':assessment}} for s in snaps]
    request_review=candidate.get('_backfill_request_review')
    if reanalysis and request_review:
        # A downgraded non-business request is not a classification conflict.
        # Do not discover its own pending other record as new frozen history
        # on replay; its exact source/range key below is already stable.
        conflicts=reanalysis_conflicts(pipeline,snaps) if 'business' in candidate['categories'] else []
        ids=sorted({row['thread_id'] for row in conflicts})
        code=assessment.get('reason_code') or request_review.get('reason_code') or 'BF_REQUEST_REVIEW'
        review={**request_review,'reason_code':code,'old_other_ids':ids,'old_other_urls':['/clues.html?clue='+ident for ident in ids],
                'frozen_conflicts':conflicts}
        frozen=[{**snap,'analysis':{**snap.get('analysis',{}),'business_assessment':assessment,'reanalysis':review}} for snap in snaps]
        payload={k:v for k,v in candidate.items() if k not in ('continuation','_backfill_request_review')}
        payload.update(status='candidate',reason='指定历史重析；'+code+'；当前邀约有效性须人工核对：'+assessment.get('reason',request_review['reason']))
        key='wechat-reanalysis-request:'+digest({'policy':pipeline.BUSINESS_POLICY,
            'sources':sorted({(snap['document_id'],snap['hash']) for snap in snaps}),
            'conflicts':conflicts or sorted((snap['document_id'],snap['hash'],snap['start'],snap['end']) for snap in snaps)})
        return pipeline.store.clues._save(payload,frozen,producer_key=key)

    if reanalysis and 'business' in candidate['categories'] and assessment.get('eligible') is True:
        conflicts = reanalysis_conflicts(pipeline, snaps)
        ids = sorted({row['thread_id'] for row in conflicts})
        if ids:
            urls = ['/clues.html?clue=' + ident for ident in ids]
            review = {'state': 'needs_review', 'old_other_ids': ids, 'old_other_urls': urls,
                      'validated_business_assessment': assessment, 'reason_code':'BF_HISTORY_OTHER_CONFLICT', 'reason':'历史other分类冲突须人工核对', 'frozen_conflicts': conflicts}
            blocked = {'eligible': False, 'reason_code':'BF_HISTORY_OTHER_CONFLICT', 'reason': 'BF_HISTORY_OTHER_CONFLICT：历史分类冲突须人工核对', 'policy': pipeline.BUSINESS_POLICY}
            frozen = [{**s, 'analysis': {**s.get('analysis', {}), 'business_assessment': blocked, 'reanalysis': review}} for s in snaps]
            payload = {k: v for k, v in candidate.items() if k != 'continuation'}
            payload.update(status='candidate', business_assessment=blocked,
                           reason='BF_HISTORY_OTHER_CONFLICT；指定历史重析；原规则通过但历史分类冲突须人工核对；旧线索：' + ' '.join(urls))
            # Identity is the matched frozen evidence and its original bounds,
            # never the transient subquote, job/run or model-generated title.
            key = 'wechat-reanalysis:' + digest({'policy': pipeline.BUSINESS_POLICY,
                'sources': sorted({(s['document_id'], s['hash']) for s in snaps}), 'frozen_conflicts': conflicts})
            return pipeline.store.clues._save(payload, frozen, producer_key=key)
    if reanalysis and 'business' in candidate['categories'] and assessment.get('eligible') is True:
        for target in existing:
            if 'business' in target['categories'] and all(any(s['document_id'] == e['document_id'] and s['hash'] == e['hash'] and e['start'] <= s['start'] < s['end'] <= e['end'] for e in target['_proofs']) for s in snaps):return {'id': target['id'], 'duplicate': True}
    continuation = candidate.get('continuation')
    if continuation:
        target = next(c for c in existing if c['id'] == continuation['id'])
        new = [s for s in snaps if not any(s['document_id'] == e['document_id'] and s['hash'] == e['hash']
               and e['start'] <= s['start'] < s['end'] <= e['end'] for e in target['_proofs'])]
        if not new:
            return {'id': target['id'], 'duplicate': True}
        before = pipeline.store.clues.detail(target['id'])
        # Preserve manual classification, verification, tracking and event links.
        # Pi's proposed latest state is visible in this appended evidence note.
        payload = {'id': target['id'], 'revision': target['revision'], 'note': candidate['summary'],
                   'reason': (candidate.get('reason') or assessment.get('reason')) if reanalysis and assessment.get('eligible') is False else 'Pi 对照已有线索识别的后续变化；保留既有分类与核对状态',
                   **{k: before[k] for k in ('title', 'summary', 'relevance', 'categories', 'priority', 'kind', 'status', 'tracking')}}
        key = 'wechat-pi-update:' + digest({'id': target['id'], 'evidence': sorted(
            [(s['document_id'], s['hash'], s['start'], s['end']) for s in new])})
        return pipeline.store.clues._save(payload, new, producer_key=key)
    # A replay can select already-frozen original evidence with a different
    # title. Exact containment is deduplication, not semantic event matching.
    for target in existing:
        if all(any(s['document_id'] == e['document_id'] and s['hash'] == e['hash']
               and e['start'] <= s['start'] < s['end'] <= e['end'] for e in target['_proofs']) for s in snaps):
            return {'id': target['id'], 'duplicate': True}
    return pipeline.store.clues._save(candidate, snaps, producer_key=producer_key)
