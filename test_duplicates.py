import pathlib
import tempfile
import unittest
from unittest import mock

import sqlalchemy as sa

import duplicates


class TestBuildDb(unittest.TestCase):

    def test_retry_after_failed_scan(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            (root / 'empty.txt').touch()
            for name in ['a.txt', 'b.txt']:
                (root / name).write_bytes(b'same content')

            database = root / 'duplicates.sqlite3'
            engine = sa.create_engine(f'sqlite:///{database}', paramstyle='named')
            try:
                with mock.patch.object(duplicates, 'make_hash',
                                       side_effect=PermissionError):
                    with self.assertRaises(PermissionError):
                        duplicates.build_db(engine, start=root)

                duplicates.build_db(engine, start=root)
                with engine.connect() as conn:
                    rows = conn.execute(duplicates.get_duplicates_query())
                    self.assertEqual([row.location for row in rows], ['a.txt', 'b.txt'])
                with mock.patch.object(duplicates, 'insert_fileinfos') as scan:
                    duplicates.build_db(engine, start=root)
                    scan.assert_not_called()
            finally:
                engine.dispose()
