import uuid
from datetime import datetime, timedelta

import ckan.model as model
import pytest
from ckan.tests import factories, helpers
from click.testing import CliRunner
from sqlalchemy import text

from ckanext.datastore.backend import DatastoreBackend
from ckanext.ogdchcommands import cli
from ckanext.ogdchcommands.cli import _is_dataset_due_to_be_published, ogdch


@pytest.mark.ckan_config(
    "ckan.plugins", "activity harvest datastore ogdch_cmd ogdch_admin"
)
@pytest.mark.usefixtures("with_plugins", "clean_db", "clean_index")
class TestCli:
    def test_help_lists_maintenance_commands(self):
        result = CliRunner().invoke(ogdch, ["--help"])
        assert result.exit_code == 0
        for command in (
            "add_users_to_groups",
            "cleanup_datastore",
            "cleanup_filestore",
            "cleanup_filestore_orphans",
            "cleanup_harvestjobs",
            "cleanup_resources",
            "clear_stale_harvestsources",
            "publish_scheduled_datasets",
        ):
            assert command in result.output

    def test_add_users_to_groups_requires_switzerland_action(self):
        result = CliRunner().invoke(ogdch, ["add_users_to_groups"])
        assert result.exit_code == 1
        assert "ckanext-switzerland-ng" in result.output

    def test_publish_scheduled_datasets_dryrun_lists_due_private_dataset(self):
        org = factories.Organization()
        factories.Dataset(
            private=True,
            owner_org=org["id"],
            extras=[
                {
                    "key": "scheduled",
                    "value": (datetime.today() - timedelta(days=1)).date().isoformat(),
                }
            ],
        )
        result = CliRunner().invoke(ogdch, ["publish_scheduled_datasets", "--dryrun"])
        assert result.exit_code == 0
        assert "is due to be published" in result.output
        assert "dry run" in result.output

    def test_dataset_due_helper_accepts_iso_and_swiss_dates(self):
        dataset = factories.Dataset()
        context = {"ignore_auth": True}
        due_iso = {
            "id": dataset["id"],
            "scheduled": (datetime.today() - timedelta(days=1)).date().isoformat(),
        }
        due_swiss = {
            "id": dataset["id"],
            "scheduled": (datetime.today() - timedelta(days=1)).strftime("%d.%m.%Y"),
        }
        future = {
            "id": dataset["id"],
            "scheduled": (datetime.today() + timedelta(days=2)).date().isoformat(),
        }

        assert _is_dataset_due_to_be_published(context, due_iso)["id"] == dataset["id"]
        assert (
            _is_dataset_due_to_be_published(context, due_swiss)["id"] == dataset["id"]
        )
        assert _is_dataset_due_to_be_published(context, future) is None

    def test_cleanup_resources_command_dryrun(self):
        dataset = factories.Dataset()
        resource = factories.Resource(package_id=dataset["id"])
        sysadmin = factories.Sysadmin()
        helpers.call_action(
            "resource_delete",
            context={"user": sysadmin["name"]},
            id=resource["id"],
        )

        result = CliRunner().invoke(ogdch, ["cleanup_resources", "--dryrun"])
        assert result.exit_code == 0
        assert "There are 1 resources in status 'deleted'" in result.output

    @pytest.mark.usefixtures("clean_datastore")
    def test_cleanup_datastore_empties_tables_without_a_resource(self):
        kept = factories.Resource(package_id=factories.Dataset()["id"])
        orphan = factories.Resource(package_id=factories.Dataset()["id"])
        sysadmin = factories.Sysadmin()
        for resource in (kept, orphan):
            helpers.call_action(
                "datastore_create",
                context={"user": sysadmin["name"]},
                resource_id=resource["id"],
                force=True,
                fields=[{"id": "value", "type": "text"}],
                records=[{"value": "a"}, {"value": "b"}],
            )
        for table in ("resource_view", "resource"):
            column = "resource_id" if table == "resource_view" else "id"
            model.Session.execute(
                text("DELETE FROM {} WHERE {} = :id".format(table, column)),
                {"id": orphan["id"]},
            )
        model.Session.commit()
        model.Session.remove()

        result = CliRunner().invoke(ogdch, ["cleanup_datastore"])

        assert result.exit_code == 0, result.output
        assert "Resource '{}' *not* found".format(orphan["id"]) in result.output
        assert "Dropped 1 tables" in result.output
        table_names = DatastoreBackend.get_active_backend().get_all_ids()
        assert kept["id"] in table_names
        assert orphan["id"] not in table_names

    def test_cleanup_datastore_exits_with_an_error_when_gathering_fails(
        self, monkeypatch
    ):
        def fail(context):
            raise RuntimeError("datastore unavailable")

        monkeypatch.setattr(cli, "_get_orphaned_datastore_tables", fail)

        result = CliRunner().invoke(ogdch, ["cleanup_datastore"])

        assert result.exit_code == 1
        assert "Error while gathering resources: datastore unavailable" in (
            result.output
        )

    def test_cleanup_datastore_continues_after_a_failed_delete(self, monkeypatch):
        monkeypatch.setattr(
            cli,
            "_get_orphaned_datastore_tables",
            lambda context: ["missing-1", "missing-2"],
        )

        result = CliRunner().invoke(ogdch, ["cleanup_datastore"])

        assert result.exit_code == 0, result.output
        assert "Error while deleting datastore resource missing-1" in result.output
        assert "Error while deleting datastore resource missing-2" in result.output
        assert "Dropped 0 tables" in result.output

    def test_cleanup_filestore_orphans_only_deletes_orphaned_resource_files(
        self, tmp_path, ckan_config, monkeypatch
    ):
        monkeypatch.setitem(ckan_config, "ckan.storage_path", str(tmp_path))
        resource = factories.Resource(package_id=factories.Dataset()["id"])
        orphan_id = str(uuid.uuid4())

        def resource_file(resource_id):
            path = tmp_path / "resources" / resource_id[:3] / resource_id[3:6]
            path.mkdir(parents=True, exist_ok=True)
            return path / resource_id[6:]

        kept = resource_file(resource["id"])
        kept.write_text("kept")
        orphan = resource_file(orphan_id)
        orphan.write_text("orphan")
        upload = tmp_path / "storage" / "uploads" / "group" / "logo.png"
        upload.parent.mkdir(parents=True)
        upload.write_text("logo")

        result = CliRunner().invoke(ogdch, ["cleanup_filestore_orphans", "--dryrun"])

        assert result.exit_code == 0, result.output
        assert orphan.exists()
        assert "- would delete: {}".format(orphan) in result.output
        assert (
            "- would delete {}".format(tmp_path / "resources" / orphan_id[:3])
            in result.output
        )
        assert "dry run" in result.output

        result = CliRunner().invoke(ogdch, ["cleanup_filestore_orphans"])

        assert result.exit_code == 0, result.output
        assert kept.exists()
        assert upload.exists()
        assert not orphan.exists()
        assert not (tmp_path / "resources" / orphan_id[:3]).exists()
        assert "1 Files are remaining in storage" in result.output
