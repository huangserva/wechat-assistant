import sqlite3
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from wechat_source.wechat_radar_pipeline import RadarPipeline


class WalModeTest(unittest.TestCase):
    def mode(self, root):
        db=sqlite3.connect(root/'radar-analysis'/'assistant.db')
        try:return db.execute('PRAGMA journal_mode').fetchone()[0]
        finally:db.close()

    def test_fresh_ledger_uses_wal(self):
        with tempfile.TemporaryDirectory() as tmp:
            RadarPipeline(SimpleNamespace(workspace=Path(tmp)))
            self.assertEqual(self.mode(Path(tmp)),'wal')

    def test_existing_rollback_ledger_is_upgraded(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/'radar-analysis';root.mkdir()
            db=sqlite3.connect(root/'assistant.db');db.execute('CREATE TABLE fixture(x)');db.commit()
            self.assertEqual(db.execute('PRAGMA journal_mode').fetchone()[0],'delete');db.close()
            RadarPipeline(SimpleNamespace(workspace=Path(tmp)))
            self.assertEqual(self.mode(Path(tmp)),'wal')
            db=sqlite3.connect(root/'assistant.db');self.assertEqual(db.execute('SELECT COUNT(*) FROM fixture').fetchone()[0],0);db.close()


if __name__=='__main__':unittest.main()
