"""Read-only source result contract, usable without the workbench or its Python modules.

Storage paths remain unchanged during migration. Both clients read these exact
IDs and ledgers; no new database, checkpoint, credential or inference is created.
"""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
import copy
import os
import tempfile
import threading
import time
from pathlib import Path
import sqlite3
from urllib.parse import urlencode
from .contracts import CATEGORIES, text

SCHEMA = 'wechat-source/v1'


class Unavailable(ValueError):
    pass


class ResultReader:
    def __init__(self, workspace):
        self.workspace = Path(workspace).expanduser().resolve()
        self._coverage_lock = threading.Lock()
        self._coverage_stop = threading.Event()
        self._coverage_wake = threading.Event()
        self._coverage_thread = None
        self._coverage = None
        self.clue_status_compute = None
        self._coverage_refreshing = False
        self.coverage_refresh_seconds = 60
        self.coverage_max_age_seconds = 120
        self._coverage_path = self.workspace / 'wechat-source/coverage-status.json'
        try:
            if self._coverage_path.is_symlink():
                raise ValueError('cache_link')
            with self._coverage_path.open('rb') as stream:
                raw = stream.read(262145)
            if len(raw) > 262144:
                raise ValueError('cache_size')
            data = json.loads(raw)
            if (data.get('schema') != SCHEMA or not isinstance(data.get('stages'), dict)
                    or set(data['stages']) != {'clues', 'radar'}
                    or any(not isinstance(stage, dict) for stage in data['stages'].values())):
                raise ValueError('cache_schema')
            self._coverage = data
        except (OSError, ValueError, TypeError, AttributeError):
            pass

    def start_status_cache(self):
        with self._coverage_lock:
            if self._coverage_thread is None:
                self._coverage_thread = threading.Thread(target=self._coverage_loop, daemon=True)
                self._coverage_thread.start()

    def invalidate_status(self):
        # Request a refresh after source writes; never run COUNT in HTTP handlers.
        self.start_status_cache()
        self._coverage_wake.set()

    def close_status_cache(self):
        self._coverage_stop.set()
        self._coverage_wake.set()
        thread = self._coverage_thread
        if thread and thread is not threading.current_thread():
            thread.join(.2)

    def _coverage_loop(self):
        while not self._coverage_stop.is_set():
            self._coverage_wake.clear()
            self.refresh_coverage()
            self._coverage_wake.wait(self.coverage_refresh_seconds)

    def refresh_coverage(self):
        # One background writer only. Explicit offline readers may still call
        # status() for an exact, synchronous snapshot without changing its API.
        with self._coverage_lock:
            if self._coverage_refreshing:
                return
            self._coverage_refreshing = True
            previous = copy.deepcopy(self._coverage)
        now = datetime.now(timezone.utc).isoformat()
        try:
            computed = self.status()
            stages = {}
            for name in ('clues', 'radar'):
                current = computed['stages'][name]
                if current.get('available'):
                    stages[name] = dict(current, coverage_as_of=now, coverage_error=None)
                else:
                    old = (previous or {}).get('stages', {}).get(name, {})
                    stages[name] = dict(old or current, available=False,
                        coverage_error='覆盖统计计算失败，保留上次值；不能据此判断没有微信信息')
            clue_status = (previous or {}).get('clue_status')
            clue_error = None
            if self.clue_status_compute:
                try: clue_status = self.clue_status_compute()
                except Exception: clue_error = '线索详情统计计算失败，保留上次值'
            good = all(stage.get('available') for stage in stages.values()) and not clue_error
            value = dict(schema=SCHEMA, stages=stages,
                         as_of=now if good else (previous or {}).get('as_of'),
                         error=None if good else clue_error or '覆盖统计计算失败，保留上次值',
                         clue_status=clue_status)
        except Exception:
            value = previous or dict(schema=SCHEMA, stages={})
            value['error'] = '覆盖统计计算失败，保留上次值'
        try:
            self._coverage_path.parent.mkdir(parents=True, exist_ok=True)
            fd, name = tempfile.mkstemp(prefix='.coverage-', dir=self._coverage_path.parent)
            try:
                with os.fdopen(fd, 'w') as stream:
                    json.dump(value, stream, ensure_ascii=False)
                os.replace(name, self._coverage_path)
            finally:
                if os.path.exists(name):
                    os.unlink(name)
        except OSError:
            # Memory still holds the latest counts; persistence failure is visible.
            value['error'] = '覆盖统计缓存保存失败，当前值仅在内存；不能据此判断完整同步'
        finally:
            with self._coverage_lock:
                self._coverage = value
                self._coverage_refreshing = False

    def cached_status(self):
        self.start_status_cache()
        with self._coverage_lock:
            value = copy.deepcopy(self._coverage)
            refreshing = self._coverage_refreshing
        value = value or {}
        try:
            age = max(0, (datetime.now(timezone.utc) - datetime.fromisoformat(value['as_of'])).total_seconds())
        except (KeyError, ValueError, TypeError):
            age = None
        stale = age is None or age > self.coverage_max_age_seconds or bool(value.get('error'))
        stages = {}
        for name in ('clues', 'radar'):
            stage = copy.deepcopy(value.get('stages', {}).get(name)) or {
                'available': False, 'processed_versions': None, 'pending_versions': None,
                'has_pending': None, 'quarantined_versions': None, 'cache_latest_time': None,
                'coverage_as_of': None}
            stage_stale = stale or not stage.get('available') or bool(stage.get('coverage_error'))
            stage.update(coverage_stale=stage_stale)
            if stage_stale:
                stage.update(available=False, error=stage.get('coverage_error') or value.get('error') or
                    ('覆盖统计尚未生成，不能据此判断没有微信信息' if age is None else '覆盖统计已陈旧，显示上次值'))
            stages[name] = stage
        return self.envelope(available=all(v['available'] for v in stages.values()), stages=stages,
            heartbeat={'alive': True, 'at': datetime.now(timezone.utc).isoformat()},
            coverage={'as_of': value.get('as_of'), 'stale': stale, 'age_seconds': age,
                      'refreshing': refreshing, 'error': value.get('error') or
                      ('覆盖统计尚未生成' if age is None else '覆盖统计已陈旧' if stale else None),
                      'phase': 'source_coverage'},
            scope='覆盖统计由后台计算；截至时间和陈旧标记必须与计数一起读取')

    def cached_clue_status(self):
        snapshot = self.cached_status()
        with self._coverage_lock:
            detail = copy.deepcopy((self._coverage or {}).get('clue_status')) or {}
        stage = snapshot['stages']['clues']
        # Both the expensive clue detail and coverage are background snapshots.
        # Never invoke processor.status()/pending()/COUNT from an HTTP handler.
        return self.envelope(**{**detail, 'available': stage['available'],
            'processed_versions': stage.get('processed_versions'),
            'pending_versions': stage.get('pending_versions'), 'has_pending': stage.get('has_pending'),
            'cache_latest_time': stage.get('cache_latest_time'),
            'progress': stage.get('progress'), 'coverage': snapshot['coverage'],
            'coverage_as_of': stage.get('coverage_as_of'), 'coverage_stale': stage['coverage_stale'],
            'error': stage.get('error')})

    @contextmanager
    def db(self, relative):
        path = self.workspace / relative
        if not path.is_file():
            raise Unavailable('微信来源资料尚不可用：' + relative)
        db = None
        try:
            db = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=10)
            db.row_factory = sqlite3.Row
            db.execute('PRAGMA query_only=ON')
            db.create_function('fold', 1, lambda v: str(v or '').casefold())
            db.execute('BEGIN')
            yield db
        except sqlite3.Error:
            raise Unavailable('微信来源资料读取失败：' + relative) from None
        finally:
            if db is not None:
                db.close()

    def envelope(self, **values):
        return {'schema': SCHEMA, 'source': 'wechat', 'owner': 'wechat-assistant',
                'captured_at': datetime.now(timezone.utc).isoformat(), **values}

    def status(self):
        stages = {}
        for name, ledger, table in [('clues', 'clues/wechat-analysis.db', 'seen'),
                                     ('radar', 'radar-analysis/assistant.db', 'analyzed')]:
            try:
                with self.db(ledger) as db, self.db('knowledge/knowledge.db') as kb:
                    processed = db.execute('SELECT COUNT(*) FROM ' + table).fetchone()[0]
                    quarantined = None  # only the radar stage can hold batches out of replay
                    if name == 'clues':
                        progress = db.execute('SELECT data FROM progress WHERE id=1').fetchone()
                        progress = json.loads(progress[0]) if progress else None
                        since = (datetime.now(timezone.utc) - timedelta(days=7)).isoformat()
                        model = None
                        db.execute('ATTACH DATABASE ? AS kb', ((self.workspace / 'knowledge/knowledge.db').as_uri() + '?mode=ro',))
                        pending = db.execute("SELECT COUNT(*) FROM kb.documents d LEFT JOIN seen a ON a.document_id=d.id AND a.hash=d.hash WHERE d.source='wechat' AND d.kind='wechat' AND d.modified>=? AND trim(d.body)!='' AND a.document_id IS NULL", (since,)).fetchone()[0]
                        receipt = None
                    else:
                        receipt_path = self.workspace / 'radar-analysis/analysis-status.json'
                        receipt = json.loads(receipt_path.read_text()) if receipt_path.is_file() else None
                        since = receipt.get('since') if receipt else None
                        model = receipt.get('model') if receipt else None
                        pending = None
                        progress = None
                        if since and model:
                            db.execute('ATTACH DATABASE ? AS kb', ((self.workspace / 'knowledge/knowledge.db').as_uri() + '?mode=ro',))
                            # A quarantined batch is held out of the replay, so it is not
                            # counted as pending; it is reported separately instead.
                            held = ('LEFT JOIN quarantined q ON q.document_id=d.id AND q.hash=d.hash '
                                    if db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='quarantined'").fetchone() else '')
                            pending = db.execute("SELECT COUNT(*) FROM kb.documents d LEFT JOIN analyzed a ON a.document_id=d.id AND a.hash=d.hash AND a.model=? AND a.policy=? "
                                + held + "WHERE d.source='wechat' AND d.kind='wechat' AND d.modified>=? AND a.document_id IS NULL"
                                + (' AND q.document_id IS NULL' if held else ''), (model, receipt['policy'], since)).fetchone()[0]
                            quarantined = db.execute('SELECT COUNT(*) FROM quarantined').fetchone()[0] if held else 0
                    latest = kb.execute("SELECT MAX(modified) FROM documents WHERE source='wechat' AND kind='wechat'").fetchone()[0]
                stages[name] = {'available': True, 'processed_versions': processed,
                                'pending_versions': pending, 'has_pending': None if pending is None else pending > 0,
                                'quarantined_versions': quarantined,
                                'since': since, 'model': model, 'cache_latest_time': latest,
                                'progress': progress, 'receipt': receipt}
            except (Unavailable, OSError, ValueError, KeyError):
                stages[name] = {'available': False, 'pending_versions': None,
                                'has_pending': None, 'error': '本阶段覆盖状态暂不可用，不能据此判断没有线索'}
        return self.envelope(available=all(v['available'] for v in stages.values()), stages=stages,
                             scope='两个处理阶段各有检查点：会话线索与雷达知识；处理数量不能相加作为微信覆盖率')

    def radar_quarantine(self, limit=50):
        """Read-only view of radar batches held out of the hourly replay."""
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 200:
            raise ValueError('隔离列表数量为 1–200')
        try:
            with self.db('radar-analysis/assistant.db') as db, self.db('knowledge/knowledge.db') as kb:
                if not db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='quarantined'").fetchone():
                    return self.envelope(available=True, items=[], counts={},
                                         scope='雷达还没有隔离记录；二次修复仍无效的资料才会被隔离')
                db.execute('ATTACH DATABASE ? AS kb', ((self.workspace / 'knowledge/knowledge.db').as_uri() + '?mode=ro',))
                items = [dict(r) for r in db.execute(
                    '''SELECT q.document_id,q.hash,q.error_kind,q.at,q.run_id,q.detail,
                        coalesce(d.title,'') title,coalesce(d.modified,'') modified,
                        coalesce(json_extract(d.provenance,'$.chatroom_id'),'') chatroom_id
                        FROM quarantined q LEFT JOIN kb.documents d ON d.id=q.document_id AND d.hash=q.hash
                        ORDER BY q.at DESC LIMIT ?''', (limit,)).fetchall()]
                for item in items:
                    # The workbench links straight to the original message behind a batch.
                    item['url'] = 'http://127.0.0.1:8766/knowledge.html?' + urlencode(
                        {'document': item['document_id'], 'hash': item['hash']})
                counts = {r['error_kind']: r['n'] for r in db.execute(
                    'SELECT error_kind,COUNT(*) n FROM quarantined GROUP BY error_kind')}
        except Unavailable as exc:
            raise ValueError(str(exc)) from None
        return self.envelope(available=True, items=items, counts=counts,
                             scope='隔离只停止每小时重放；原文与已有结果保留，人工重试只重新排队')

    def results(self, kind='clues', query='', category='', offset=0, limit=30):
        query = text(query, '检索词', 200).casefold()
        if category and category not in CATEGORIES:
            raise ValueError('线索分类无效')
        if kind not in ('clues', 'topics', 'knowledge', 'profile'):
            raise ValueError('来源结果类型无效')
        try:
            offset, limit = int(offset), int(limit)
        except (TypeError, ValueError):
            raise ValueError('分页无效') from None
        if not 0 <= offset <= 1000000 or not 1 <= limit <= 100:
            raise ValueError('分页范围无效')
        if kind != 'clues' and category:
            raise ValueError('该结果类型不支持线索分类')
        try:
            result = self.clues(query, category, offset, limit) if kind == 'clues' else self.findings(kind, query, offset, limit)
            return self.envelope(available=True, kind=kind, **result)
        except Unavailable as exc:
            return self.envelope(available=False, kind=kind, error=str(exc), items=[],
                                 total=None, next_offset=None, counts=None)

    def clues(self, query, category, offset, limit):
        with self.db('clues/clues.db') as db:
            where = ["EXISTS(SELECT 1 FROM entries x,json_each(x.data,'$.evidence') e WHERE x.thread_id=t.id AND json_extract(e.value,'$.source')='wechat')"]
            args = []
            if query:
                where.append("(instr(fold(t.data),?)>0 OR EXISTS(SELECT 1 FROM entries x WHERE x.thread_id=t.id AND instr(fold(x.data),?)>0))")
                args += [query, query]
            common = ' AND '.join(where)
            counts = {c: db.execute('SELECT COUNT(*) FROM threads t WHERE ' + common + " AND EXISTS(SELECT 1 FROM json_each(t.data,'$.categories') WHERE value=?)", args + [c]).fetchone()[0] for c in CATEGORIES}
            if category:
                where.append("EXISTS(SELECT 1 FROM json_each(t.data,'$.categories') WHERE value=?)")
                args.append(category)
            clause = ' AND '.join(where)
            total = db.execute('SELECT COUNT(*) FROM threads t WHERE ' + clause, args).fetchone()[0]
            rows = db.execute('SELECT t.* FROM threads t WHERE ' + clause + ' ORDER BY t.updated_at DESC,t.id LIMIT ? OFFSET ?', args + [limit, offset]).fetchall()
            items = []
            for row in rows:
                item = {**json.loads(row['data']), **{k: row[k] for k in ('id', 'revision', 'seen_revision', 'created_at', 'updated_at')}, 'unread': row['revision'] > row['seen_revision']}
                entry = db.execute("SELECT data,clock FROM entries WHERE thread_id=? AND entry_type='evidence' ORDER BY rowid DESC LIMIT 1", (row['id'],)).fetchone()
                item['source_time'] = entry['clock'] if entry else ''
                item['latest_note'] = json.loads(entry['data'])['note'] if entry else ''
                source_where = " FROM entries x,json_each(x.data,'$.evidence') e WHERE x.thread_id=? AND json_extract(e.value,'$.source')='wechat'"
                evidence = [json.loads(e[0]) for e in db.execute('SELECT e.value' + source_where + ' ORDER BY x.rowid DESC LIMIT 20', (row['id'],))]
                item['evidence'] = evidence
                item['evidence_total'] = db.execute('SELECT COUNT(*)' + source_where, (row['id'],)).fetchone()[0]
                item['evidence_has_more'] = item['evidence_total'] > len(evidence)
                item['sources'] = [e[0] for e in db.execute("SELECT DISTINCT json_extract(e.value,'$.source') FROM entries x,json_each(x.data,'$.evidence') e WHERE x.thread_id=?", (row['id'],))]
                items.append(item)
        return {'total': total, 'counts': counts, 'items': items, 'next_offset': offset + limit if offset + limit < total else None}

    def findings(self, kind, query, offset, limit):
        with self.db('radar-analysis/assistant.db') as db:
            clause = 'kind=?'; args = [kind]
            if query:
                clause += ' AND (instr(fold(title),?)>0 OR instr(fold(summary),?)>0)'
                args += [query, query]
            total = db.execute('SELECT COUNT(*) FROM findings WHERE ' + clause, args).fetchone()[0]
            rows = db.execute('SELECT * FROM findings WHERE ' + clause + ' ORDER BY created_at DESC,id LIMIT ? OFFSET ?', args + [limit, offset]).fetchall()
            items = [{**dict(r), 'tags': json.loads(r['tags']), 'evidence': json.loads(r['evidence'])} for r in rows]
        return {'total': total, 'items': items, 'next_offset': offset + limit if offset + limit < total else None}
