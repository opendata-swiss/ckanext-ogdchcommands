import pytest
from ckan.plugins import plugin_loaded

import ckanext.ogdchcommands.plugin as plugin


@pytest.mark.ckan_config(
    "ckan.plugins", "activity harvest datastore ogdch_cmd ogdch_admin"
)
@pytest.mark.usefixtures("with_plugins", "clean_db")
class TestPlugin:
    def test_plugins_are_loaded(self):
        assert plugin_loaded("ogdch_cmd")
        assert plugin_loaded("ogdch_admin")

    def test_command_plugin_registers_actions(self):
        actions = plugin.OgdchCommandsPlugin().get_actions()
        assert set(actions) == {
            "ogdch_cleanup_harvestjobs",
            "ogdch_cleanup_resources",
            "ogdch_cleanup_filestore",
            "ogdch_cleanup_harvestsource",
        }

    def test_admin_plugin_registers_actions(self):
        actions = plugin.OgdchAdminPlugin().get_actions()
        assert set(actions) == {
            "ogdch_reindex",
            "ogdch_check_indexing",
            "ogdch_check_field",
            "ogdch_latest_dataset_activities",
        }

    def test_command_plugin_registers_cli_group(self):
        commands = plugin.OgdchCommandsPlugin().get_commands()
        assert len(commands) == 1
        assert commands[0].name == "ogdch"
