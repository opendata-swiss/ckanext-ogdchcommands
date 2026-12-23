import pytest
from ckan.logic import NotFound
from ckan.tests import factories, helpers


@pytest.mark.ckan_config(
    "ckan.plugins", "activity harvest datastore ogdch_cmd ogdch_admin"
)
@pytest.mark.usefixtures("with_plugins", "clean_db", "clean_index")
class TestAdminActions:
    def test_check_indexing_rejects_non_sysadmin(self):
        user = factories.User()
        result = helpers.call_action(
            "ogdch_check_indexing",
            context={"user": user["name"]},
        )
        assert result == "not authorized"

    def test_check_indexing_reports_for_sysadmin(self):
        factories.Dataset()
        sysadmin = factories.Sysadmin()
        result = helpers.call_action(
            "ogdch_check_indexing",
            context={"user": sysadmin["name"]},
        )
        assert result.startswith("there are ")
        assert result.endswith(" packages not indexed")

    def test_check_field_returns_dataset_values(self):
        dataset = factories.Dataset(title="Field coverage")
        sysadmin = factories.Sysadmin()
        result = helpers.call_action(
            "ogdch_check_field",
            context={"user": sysadmin["name"]},
            field="title",
        )
        assert result["count"] >= 1
        names = [item["name"] for item in result["pkgs"]]
        assert dataset["name"] in names

    def test_latest_dataset_activities_returns_recent_package_activity(self):
        user = factories.User()
        dataset = factories.Dataset(user=user)
        result = helpers.call_action("ogdch_latest_dataset_activities")
        packages = [item.get("package") for item in result]
        assert dataset["name"] in packages

    def test_latest_dataset_activities_raises_when_empty(self):
        with pytest.raises(NotFound):
            helpers.call_action("ogdch_latest_dataset_activities")
