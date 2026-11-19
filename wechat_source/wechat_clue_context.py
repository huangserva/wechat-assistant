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


def persist_candidate(pipeline, candidate, snaps, producer_key, existing):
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
                   'reason': 'Pi 对照已有线索识别的后续变化；保留既有分类与核对状态',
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
