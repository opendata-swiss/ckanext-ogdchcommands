import pytest

import ckanext.datastore.tests.helpers as datastore_helpers


@pytest.fixture
def clean_db(reset_db, migrate_db_for, with_plugins):
    reset_db()
    migrate_db_for("harvest")
    migrate_db_for("activity")


@pytest.fixture
def clean_datastore(clean_db, clean_index):
    engine = datastore_helpers.db.get_write_engine()
    datastore_helpers.rebuild_all_dbs(
        datastore_helpers.orm.scoped_session(
            datastore_helpers.orm.sessionmaker(bind=engine)
        )
    )
