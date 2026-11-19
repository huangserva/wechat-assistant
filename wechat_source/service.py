"""Host adapter for the source-owned processors and their public contract."""
from .results import ResultReader


class WechatSource:
    def __init__(self, ports, clue_processor, radar_processor):
        self.ports = ports
        self.clues = clue_processor
        self.radar = radar_processor
        self.reader = ResultReader(ports.workspace)

    def analyze_clues(self, *args):
        return self.clues.analyze(*args)

    def analyze_radar(self, *args):
        return self.radar.analyze(*args)

    def status(self):
        data = self.reader.status()
        data['stages']['clues']['running'] = self.clues.lock.locked()
        data['stages']['radar']['running'] = self.radar.lock.locked()
        return data

    def clue_status(self):
        return {**self.clues.status(), 'schema': 'wechat-source/v1',
                'owner': 'wechat-assistant', 'pending_versions': self.reader.status()['stages']['clues'].get('pending_versions')}

    def results(self, **kwargs):
        return self.reader.results(**kwargs)

    def radar_quarantine(self, limit=50):
        # Read-only: which radar batches are held out of the hourly replay.
        return self.reader.radar_quarantine(limit)

    def retry_radar_quarantined(self, document_ids=None):
        # Re-queue only. Source text, findings and checkpoints stay untouched.
        return self.reader.envelope(available=True, requeued=self.radar.retry_quarantined(document_ids),
                                    scope='人工重试只把隔离资料重新排队，不删除原文或已有结果')
