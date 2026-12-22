from datetime import datetime, timedelta

import pytest
from ckan import model
from ckan.tests import factories, helpers

import ckanext.ogdchcommands.logic as logic
from ckanext.harvest.model import HarvestJob, HarvestObject, HarvestSource


@pytest.mark.ckan_config(
    "ckan.plugins", "activity harvest datastore ogdch_cmd ogdch_admin"
)
@pytest.mark.usefixtures("with_plugins", "clean_db", "clean_index")
class TestLogicHelpers:
    def test_get_resource_id_strips_path_separators(self):
        assert (
            logic.get_resource_id("bfb/f4c/75-1efd-474c-a347-6b2690e6344b")
            == "bfbf4c75-1efd-474c-a347-6b2690e6344b"
        )

    def test_delete_where_in_ignores_empty_id_list(self):
        logic._delete_where_in("resource", "id", [])


@pytest.mark.ckan_config(
    "ckan.plugins", "activity harvest datastore ogdch_cmd ogdch_admin"
)
@pytest.mark.usefixtures("with_plugins", "clean_db", "clean_index")
class TestCleanupResources:
    def test_dryrun_counts_deleted_resources_without_removing_them(self):
        dataset = factories.Dataset()
        resource = factories.Resource(package_id=dataset["id"])
        sysadmin = factories.Sysadmin()
        helpers.call_action(
            "resource_delete",
            context={"user": sysadmin["name"]},
            id=resource["id"],
        )

        result = helpers.call_action(
            "ogdch_cleanup_resources",
            context={"ignore_auth": True},
            dryrun=True,
        )

        assert result["count_deleted"] == 1
        assert result["dryrun"] is True
        assert model.Session.query(model.Resource).get(resource["id"]) is not None

    def test_cleanup_removes_deleted_resources(self):
        dataset = factories.Dataset()
        resource = factories.Resource(package_id=dataset["id"])
        sysadmin = factories.Sysadmin()
        helpers.call_action(
            "resource_delete",
            context={"user": sysadmin["name"]},
            id=resource["id"],
        )

        result = helpers.call_action(
            "ogdch_cleanup_resources",
            context={"ignore_auth": True},
            dryrun=False,
        )

        assert result["count_deleted"] == 1
        model.Session.expire_all()
        assert model.Session.query(model.Resource).get(resource["id"]) is None


@pytest.mark.ckan_config(
    "ckan.plugins", "activity harvest datastore ogdch_cmd ogdch_admin"
)
@pytest.mark.usefixtures("with_plugins", "clean_db", "clean_index")
class TestCleanupFilestore:
    def test_dryrun_reports_orphaned_files(self, tmp_path, monkeypatch):
        resource_id = "bfbf4c75-1efd-474c-a347-6b2690e6344b"
        orphan = tmp_path / resource_id[:3] / resource_id[3:6] / resource_id[6:]
        orphan.parent.mkdir(parents=True)
        orphan.write_text("orphaned")
        monkeypatch.setattr(logic, "storage_path", str(tmp_path))

        result = helpers.call_action(
            "ogdch_cleanup_filestore",
            context={"ignore_auth": True},
            dryrun=True,
        )

        assert result["file_count"] == 1
        assert str(orphan) in result["filepaths"]
        assert orphan.exists()

    def test_cleanup_deletes_orphaned_files(self, tmp_path, monkeypatch):
        resource_id = "bfbf4c75-1efd-474c-a347-6b2690e6344b"
        orphan = tmp_path / resource_id[:3] / resource_id[3:6] / resource_id[6:]
        orphan.parent.mkdir(parents=True)
        orphan.write_text("orphaned")
        monkeypatch.setattr(logic, "storage_path", str(tmp_path))

        result = helpers.call_action(
            "ogdch_cleanup_filestore",
            context={"ignore_auth": True},
            dryrun=False,
        )

        assert result["file_count"] == 1
        assert not orphan.exists()

    def test_cleanup_keeps_files_for_existing_resources(self, tmp_path, monkeypatch):
        dataset = factories.Dataset()
        resource = factories.Resource(package_id=dataset["id"])
        resource_id = resource["id"]
        stored = tmp_path / resource_id[:3] / resource_id[3:6] / resource_id[6:]
        stored.parent.mkdir(parents=True)
        stored.write_text("kept")
        monkeypatch.setattr(logic, "storage_path", str(tmp_path))

        result = helpers.call_action(
            "ogdch_cleanup_filestore",
            context={"ignore_auth": True},
            dryrun=False,
        )

        assert result["file_count"] == 0
        assert stored.exists()


@pytest.mark.ckan_config(
    "ckan.plugins", "activity harvest datastore ogdch_cmd ogdch_admin"
)
@pytest.mark.usefixtures("with_plugins", "clean_db", "clean_index")
class TestCleanupHarvestJobs:
    def _create_source_with_finished_jobs(self, job_count):
        source = HarvestSource()
        source.url = "http://example.com/harvest"
        source.type = "test"
        source.title = "ogdch-test-source"
        source.save()
        package = model.Package(
            id=source.id,
            name="ogdch-test-source",
            title=source.title,
            type="harvest",
        )
        package.save()
        jobs = []
        for index in range(job_count):
            job = HarvestJob()
            job.source_id = source.id
            job.status = "Finished"
            job.created = datetime.utcnow() - timedelta(days=job_count - index)
            job.save()
            harvest_object = HarvestObject(
                job=job,
                source=source,
                guid="guid-%s" % index,
            )
            harvest_object.save()
            jobs.append(job)
        return {"id": source.id}, jobs

    def test_dryrun_reports_jobs_beyond_keep_limit(self):
        source, jobs = self._create_source_with_finished_jobs(3)

        result = helpers.call_action(
            "ogdch_cleanup_harvestjobs",
            context={"ignore_auth": True},
            harvest_source_id=source["id"],
            number_of_jobs_to_keep=1,
            dryrun=True,
        )

        cleanup = result["cleanup"][source["id"]]
        assert cleanup["deleted_nr_objects"] == 2
        assert len(cleanup["deleted_jobs"]) == 2
        assert (
            model.Session.query(HarvestJob).filter_by(source_id=source["id"]).count()
            == 3
        )

    def test_cleanup_keeps_the_most_recent_jobs(self):
        source, jobs = self._create_source_with_finished_jobs(3)
        newest_job_id = jobs[-1].id

        helpers.call_action(
            "ogdch_cleanup_harvestjobs",
            context={"ignore_auth": True},
            harvest_source_id=source["id"],
            number_of_jobs_to_keep=1,
            dryrun=False,
        )

        remaining = (
            model.Session.query(HarvestJob).filter_by(source_id=source["id"]).all()
        )
        assert [job.id for job in remaining] == [newest_job_id]
        assert model.Session.query(HarvestObject).count() == 1
