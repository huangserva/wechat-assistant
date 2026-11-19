"""Independent source runtime. Shared storage adapters never start a workbench server."""
import sys
import threading
from pathlib import Path
from .clue_pipeline import CluePipeline
from .wechat_radar_pipeline import RadarPipeline
from .service import WechatSource
from .pi_executor import PiExecutor


class Runtime:
    def __init__(self, workspace, adapters, worker):
        self.workspace = Path(workspace).resolve()
        self.lock = threading.RLock()
        adapters = Path(adapters).resolve()
        if not all((adapters / name).is_file() for name in ('knowledge_store.py','events_store.py','clues_store.py')):
            raise ValueError('共享原文与引用存储适配器缺失')
        sys.path.insert(0, str(adapters))
        # Attach existing stores without running Knowledge.__init__ migrations
        # or resetting the workbench's unrelated in-flight source statuses.
        from knowledge_store import Knowledge
        from wechat_capture import WechatCapture
        from clues_store import Clues
        from events_store import Events
        self.knowledge = Knowledge.attach_existing(self)
        self.knowledge.capture = WechatCapture(self.knowledge)
        self.clues = Clues(self)
        self.events = Events(self)
        self.source_model_executor = PiExecutor(worker).execute
        self.clue_pipeline = CluePipeline(self)
        self.radar_pipeline = RadarPipeline(self)
        self.source = WechatSource(self, self.clue_pipeline, self.radar_pipeline)
        from .event_processors import Processors
        self.orchestration_processors=Processors(self)
        self.event_processors=self.orchestration_processors.mapping()
