import os
import uuid
from urllib.parse import quote
import pytest
from social_confluence.storage import Database,RawArchive,Store


@pytest.fixture(params=['sqlite']+(['postgres'] if os.getenv('TEST_POSTGRES_DSN') else []))
def store(request,tmp_path):
    if request.param=='sqlite':
        db=Database(tmp_path/'test.db')
        yield Store(db,RawArchive(tmp_path/'raw'))
        db.close()
    else:
        import psycopg
        from psycopg import sql
        dsn=os.environ['TEST_POSTGRES_DSN']
        schema='test_'+uuid.uuid4().hex
        with psycopg.connect(dsn,autocommit=True) as admin:
            admin.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
            url=dsn+('&' if '?' in dsn else '?')+'options='+quote('-csearch_path='+schema)
            db=Database(url)
            try:yield Store(db,RawArchive(tmp_path/'raw'))
            finally:
                db.close()
                admin.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(schema)))
