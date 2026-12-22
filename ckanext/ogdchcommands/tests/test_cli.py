from datetime import datetime, timedelta

import pytest
from ckan.tests import factories, helpers
from click.testing import CliRunner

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
