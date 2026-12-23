import itertools
import os
import sys
import traceback
from datetime import datetime

import ckan.logic as logic
import ckan.model as model
import click
from ckan.lib.uploader import get_storage_path

msg_resource_cleanup_dryrun = """Resources cleanup:
==================
There are {0} resources in status 'deleted'.
There are {1} filestore-entries associated with those resources that can be deleted.
{2}
If you want to delete them, run this command
again without the option --dryrun!"""

msg_resource_cleanup = """Resources cleanup:
==================
{} resources in status 'deleted' have been deleted."""

msg_filestore_cleanup_dryrun = """Filestore cleanup:
==================
There are {0} filestore-entries that are not associated to any resource in the database which can probably be deleted.
{1}
Following errors occured, please check those cases manually:
{2}
If you want to delete them, run this command
again without the option --dryrun!"""

msg_filestore_cleanup = """Filestore cleanup:
==================
{0} filestore-entries that were not associated with any resource in the database have been deleted.
{1}
Following errors occured, please check those cases manually:
{2}
"""


def get_commands():
    return [ogdch]


@click.group()
def ogdch():
    pass


@ogdch.command("add_users_to_groups")
def add_users_to_groups():
    """Add all non-admin users as members of all groups.

    If groups are used as categories, every user needs to be a member of
    every group. Meant to be run regularly by a cronjob.
    """
    user = logic.get_action("get_site_user")({"ignore_auth": True}, {})
    context = {"model": model, "session": model.Session, "user": user["name"]}
    try:
        add_users_to_groups_action = logic.get_action("ogdch_add_users_to_groups")
    except KeyError:
        click.echo(
            "Action 'ogdch_add_users_to_groups' was not found. "
            "This command requires ckanext-switzerland-ng."
        )
        sys.exit(1)
    try:
        result = add_users_to_groups_action(context, {})
    except logic.NotAuthorized:
        click.echo("User is not authorized to perform this action.")
        sys.exit(1)
    click.echo(result)


@ogdch.command("publish_scheduled_datasets")
@click.option(
    "--dryrun",
    is_flag=True,
    required=False,
    help="See what would happen on running this command without making any real changes",
)
def publish_scheduled_datasets(dryrun):
    """Publish scheduled datasets.

    Checks for private datasets that have a scheduled date that is either today
    or in the past, and sets them to public
    """

    user = logic.get_action("get_site_user")({"ignore_auth": True}, {})
    context = {"model": model, "session": model.Session, "user": user["name"]}
    try:
        logic.check_access("package_patch", context)
    except logic.NotAuthorized:
        click.echo("User is not authorized to perform this action.")
        sys.exit(1)

    query = logic.get_action("package_search")(
        context,
        {
            "q": "*:*",
            "fq": "+capacity:private +scheduled:[* TO *]",
            "include_private": True,
        },
    )
    private_datasets = query["results"]
    log_output = """Private datasets that are due to be published: \n\n"""
    for dataset in private_datasets:
        data_dict = _is_dataset_due_to_be_published(context, dataset)
        if data_dict:
            log_output += 'Private dataset: "%s" (%s) ... ' % (
                data_dict.get("name"),
                _scheduled_value(data_dict) or _scheduled_value(dataset),
            )
            if not dryrun:
                data_dict["private"] = False
                logic.get_action("package_patch")(context, data_dict)
                log_output += "has been published.\n"
            else:
                log_output += "is due to be published.\n"

    click.echo(log_output)

    if dryrun:
        click.echo(
            "\nThis has been a dry run: if you want to perfom these changes, "
            "run this again without the option --dryrun!"
        )
    else:
        click.echo(
            "\nPrivate datasets that are due have been published. See output "
            "above about what has been done."
        )


@ogdch.command("cleanup_datastore")
def cleanup_datastore():
    """Clean up datastore."""
    user = logic.get_action("get_site_user")({"ignore_auth": True}, {})
    context = {"model": model, "session": model.Session, "user": user["name"]}
    try:
        logic.check_access("datastore_delete", context)
        logic.check_access("resource_show", context)
    except logic.NotAuthorized:
        click.echo("User is not authorized to perform this action.")
        sys.exit(1)

    # query datastore to get all resources from the _table_metadata
    resource_id_list = []
    try:
        for offset in itertools.count(start=0, step=100):
            click.echo("Load metadata records from datastore (offset: %s)" % offset)
            record_list, has_next_page = _get_datastore_table_page(context, offset)
            resource_id_list.extend(record_list)
            if not has_next_page:
                break
    except Exception as e:
        click.echo(
            "Error while gathering resources: %s / %s"
            % (str(e), traceback.format_exc())
        )

    # delete the rows of the orphaned datastore tables
    delete_count = 0
    for resource_id in resource_id_list:
        try:
            logic.check_access("datastore_delete", context)
            logic.get_action("datastore_delete")(
                context, {"resource_id": resource_id, "force": True}
            )
            click.echo("Table '%s' deleted (not dropped)" % resource_id)
            delete_count += 1
        except Exception as e:
            click.echo(
                "Error while deleting datastore resource %s: %s / %s"
                % (resource_id, str(e), traceback.format_exc())
            )
            continue

    click.echo("Deleted content of %s tables" % delete_count)


@ogdch.command("cleanup_filestore")
@click.option(
    "--dryrun",
    is_flag=True,
    required=False,
    help="See what would happen on running this command without making any real changes",
)
def cleanup_filestore(dryrun):
    """Deprecated: use cleanup_filestore_orphans instead.

    Delete filestore files that are no longer associated with a resource.
    """
    click.echo(
        "Warning: cleanup_filestore is deprecated, "
        "use cleanup_filestore_orphans instead.\n"
    )
    user = logic.get_action("get_site_user")({"ignore_auth": True}, {})
    context = {"model": model, "session": model.Session, "user": user["name"]}
    result = logic.get_action("ogdch_cleanup_filestore")(
        context,
        {
            "dryrun": dryrun,
        },
    )
    if dryrun:
        click.echo(
            msg_filestore_cleanup_dryrun.format(
                result.get("file_count"), result.get("filepaths"), result.get("errors")
            )
        )
    else:
        click.echo(
            msg_filestore_cleanup.format(
                result.get("file_count"), result.get("filepaths"), result.get("errors")
            )
        )


@ogdch.command("cleanup_filestore_orphans")
@click.option(
    "--dryrun",
    is_flag=True,
    required=False,
    help="See what would happen on running this command without making any real changes",
)
def cleanup_filestore_orphans(dryrun):
    """Delete resource files whose resource no longer exists.

    Only looks at the resources folder of the storage path, and also removes
    directories left empty by the deletion.
    """
    resource_path = _get_resource_storage_path()

    click.echo("\nClean up file storage at {}:\n".format(resource_path))

    user = logic.get_action("get_site_user")({"ignore_auth": True}, {})
    context = {"model": model, "session": model.Session, "user": user["name"]}
    try:
        logic.check_access("datastore_delete", context)
        logic.check_access("resource_show", context)
    except logic.NotAuthorized:
        click.echo("User is not authorized to perform this action.")
        sys.exit(1)

    files_to_keep, files_to_delete = _cleanup_storage_files(
        context, resource_path, dryrun
    )
    _delete_orphaned_storage_directories(resource_path, files_to_delete, dryrun)
    click.echo("{} Files are remaining in storage".format(len(files_to_keep)))
    if dryrun:
        click.echo(
            "\nThis has been a dry run: if you want to perform these changes, "
            "run this again without the option --dryrun!"
        )


@ogdch.command("cleanup_resources")
@click.option(
    "--dryrun",
    is_flag=True,
    required=False,
    help="See what would happen on running this command without making any real changes",
)
def cleanup_resources(dryrun):
    """Clean up resources in the db.

    Remove resources that have the state 'deleted' from the database.
    Also cleans their dependencies in resource_view.
    """
    user = logic.get_action("get_site_user")({"ignore_auth": True}, {})
    context = {"model": model, "session": model.Session, "user": user["name"]}
    try:
        logic.check_access("resource_delete", context)
    except logic.NotAuthorized:
        click.echo("User is not authorized to perform this action.")
        sys.exit(1)
    result = logic.get_action("ogdch_cleanup_resources")(
        context,
        {
            "dryrun": dryrun,
        },
    )
    if dryrun:
        click.echo(
            msg_resource_cleanup_dryrun.format(
                result.get("count_deleted"),
                result.get("count_filestores"),
                result.get("filepaths"),
            )
        )
    else:
        click.echo(
            msg_resource_cleanup.format(
                result.get("count_deleted"),
                result.get("count_filestores"),
                result.get("filepaths"),
            )
        )


@ogdch.command("cleanup_harvestjobs")
@click.argument("source_id", metavar="SOURCE_ID", required=False)
@click.option(
    "--keep",
    "nr_of_jobs_to_keep",
    default=10,
    required=False,
    help="The number of most recent harvest jobs to keep",
)
@click.option(
    "--dryrun",
    is_flag=True,
    required=False,
    help="See what would happen on running this command without making any real changes",
)
def cleanup_harvestjobs(nr_of_jobs_to_keep, dryrun, source_id=None):
    """Clean up harvester jobs and objects.

    Deletes all the harvest jobs and objects except the latest n.
    The default number of jobs to keep is 10.
    """
    data_dict = {
        "number_of_jobs_to_keep": nr_of_jobs_to_keep,
        "dryrun": dryrun,
    }
    if source_id:
        data_dict["harvest_source_id"] = source_id
        click.echo("Cleaning up jobs for harvest source {}".format(source_id))
    else:
        click.echo("Cleaning up jobs for all harvest sources")

    # set context
    context = {"model": model, "session": model.Session, "ignore_auth": True}
    admin_user = logic.get_action("get_site_user")(context, {})
    context["user"] = admin_user["name"]

    # test authorization
    try:
        logic.check_access("harvest_sources_clear", context, data_dict)
    except logic.NotAuthorized:
        click.echo("User is not authorized to perform this action.")
        sys.exit(1)

    # perform the harvest job cleanup
    result = logic.get_action("ogdch_cleanup_harvestjobs")(context, data_dict)

    # print the result of the harvest job cleanup
    _print_clean_harvestjobs_result(result, data_dict)


@ogdch.command("clear_stale_harvestsources")
@click.option(
    "--keep_harvestsource_days",
    "timeframe_to_keep_harvested_datasets",
    type=int,
    default=30,
    required=False,
    help="The number of days back to keep harvested datasets, jobs and objects",
)
def clear_stale_harvestsources(timeframe_to_keep_harvested_datasets):
    """Clean up harvest sources.

    Harvesters whose last jobs were finished more than n days ago will be
    cleared: all datasets, jobs and objects will be deleted, but the source
    itself will be kept.

    The default time to keep harvested datasets is 30 days.
    """
    data_dict = {
        "timeframe_to_keep_harvested_datasets": timeframe_to_keep_harvested_datasets,
    }

    # set context
    context = {"model": model, "session": model.Session, "ignore_auth": True}
    admin_user = logic.get_action("get_site_user")(context, {})
    context["user"] = admin_user["name"]

    # test authorization
    try:
        logic.check_access("harvest_sources_clear", context, data_dict)
        click.echo("User is authorized to perform this action")
    except logic.NotAuthorized:
        click.echo("User is not authorized to perform this action")
        sys.exit(1)

    # cleanup harvest source
    nr_cleanup_harvesters = logic.get_action("ogdch_cleanup_harvestsource")(
        context,
        {"timeframe_to_keep_harvested_datasets": timeframe_to_keep_harvested_datasets},
    )
    click.echo(
        "{} harvest sources were cleared".format(
            nr_cleanup_harvesters["count_cleared_harvestsource"]
        )
    )


def _scheduled_value(dataset):
    scheduled = dataset.get("scheduled")
    if scheduled:
        return scheduled
    for extra in dataset.get("extras") or []:
        if extra.get("key") == "scheduled":
            return extra.get("value")
    return None


def _is_dataset_due_to_be_published(context, dataset):
    scheduled = _scheduled_value(dataset)
    try:
        issued_datetime = datetime.fromisoformat(scheduled)
    except Exception:
        issued_datetime = datetime.strptime(scheduled, "%d.%m.%Y")
    if issued_datetime.date() <= datetime.today().date():
        return logic.get_action("package_show")(context, {"id": dataset.get("id")})
    else:
        return None


def _get_datastore_table_page(context, offset=0):
    # query datastore to get all resources from the _table_metadata
    result = logic.get_action("datastore_search")(
        context, {"resource_id": "_table_metadata", "offset": offset}
    )

    resource_id_list = []
    for record in result["records"]:
        try:
            # ignore 'alias' records
            if record["alias_of"]:
                continue

            logic.check_access("resource_show", context)
            logic.get_action("resource_show")(context, {"id": record["name"]})
            click.echo("Resource '%s' found" % record["name"])
        except logic.NotFound:
            resource_id_list.append(record["name"])
            click.echo("Resource '%s' *not* found" % record["name"])
        except logic.NotAuthorized:
            click.echo("User is not authorized to perform this action.")
        # Temporary workaround to enable cleaning up the datastore despite
        # a dataset that causes a validation error on serialising to dict
        except Exception as e:
            click.echo("Error while handling record %s: %s" % (record, str(e)))
            continue

    # are there more records?
    has_next_page = len(result["records"]) > 0

    return resource_id_list, has_next_page


def _cleanup_storage_files(context, resource_path, dryrun=False):
    files_to_delete = []
    files_to_keep = []
    for root, dirs, files in os.walk(resource_path, topdown=True):
        if files:
            for file in files:
                resource_id = "".join(root.split("/")[-2:]) + file
                file_path = os.path.join(root, file)
                try:
                    logic.check_access("resource_show", context)
                    logic.get_action("resource_show")(context, {"id": resource_id})
                    files_to_keep.append(file_path)
                except logic.NotFound:
                    files_to_delete.append(file_path)
                except logic.NotAuthorized:
                    click.echo("User is not authorized to perform this action.")
                    sys.exit(1)
                except (KeyError, AttributeError) as e:
                    raise RuntimeError(
                        "Error while handling record {}: {}".format(resource_id, str(e))
                    )
    click.echo("{} files will be deleted:".format(len(files_to_delete)))
    for file_path in files_to_delete:
        if dryrun:
            click.echo("- would delete: {}".format(file_path))
        else:
            os.remove(file_path)
            click.echo("- deleted: {}".format(file_path))
    return files_to_keep, files_to_delete


def _get_resource_storage_path():
    """get resource storage path"""
    try:
        storage_path = get_storage_path()
    except Exception as e:
        click.echo(
            "Error occurred while getting storage path configuration: {}".format(e)
        )
        sys.exit(1)
    else:
        return os.path.join(storage_path, "resources")


def _delete_orphaned_storage_directories(resource_path, deleted_files, dryrun=False):
    """delete orphaned storage directories"""
    # On a dry run the orphaned files still exist, so count them as removed.
    deleted_files = set(deleted_files)
    dirs_to_delete = []
    for dir in os.listdir(resource_path):
        dir_path = os.path.join(resource_path, dir)
        subdirs = os.listdir(dir_path)
        dir_empty = True
        for subdir in subdirs:
            subdir_path = os.path.join(dir_path, subdir)
            remaining = [
                f
                for f in os.listdir(subdir_path)
                if os.path.join(subdir_path, f) not in deleted_files
            ]
            if not remaining:
                dirs_to_delete.append(subdir_path)
            else:
                dir_empty = False
        if dir_empty:
            dirs_to_delete.append(dir_path)
    click.echo("{} directories will be deleted:".format(len(dirs_to_delete)))
    for dir_path in dirs_to_delete:
        if dryrun:
            click.echo("- would delete {}".format(dir_path))
        else:
            os.rmdir(dir_path)
            click.echo("- deleted {}".format(dir_path))


def _print_clean_harvestjobs_result(result, data_dict):
    click.echo(
        "\nCleaning up jobs for harvest sources:\n{}\nConfiguration:".format(37 * "-")
    )
    _print_configuration(data_dict)
    click.echo("\nResults per source:\n{}".format(19 * "-"))
    for source in result["sources"]:
        if source.id in result["cleanup"].keys():
            _print_harvest_source(source)
            _print_cleanup_result_per_source(result["cleanup"][source.id])
        else:
            _print_harvest_source(source)
            click.echo("Nothing needs to be done for this source")

    if data_dict["dryrun"]:
        click.echo(
            "This has been a dry run: if you want to perfom these changes, run "
            "this again without the option --dryrun!"
        )
    else:
        click.echo(
            "\nThe database has been cleaned from harvester jobs and harvester "
            "objects. See above about what has been done."
        )


def _print_harvest_source(source):
    click.echo("\n           Source id: {0}".format(source.id))
    click.echo("                 url: {0}".format(source.url))
    click.echo("                type: {0}".format(source.type))


def _print_cleanup_result_per_source(cleanup_result):
    click.echo("   nr jobs to delete: {0}".format(len(cleanup_result["deleted_jobs"])))
    click.echo("nr objects to delete: {0}".format(cleanup_result["deleted_nr_objects"]))
    click.echo("      jobs to delete:")
    _print_harvest_jobs(cleanup_result["deleted_jobs"])


def _print_configuration(data_dict):
    for k, v in data_dict.items():
        click.echo("- {}: {}".format(k, v))


def _print_harvest_jobs(jobs):
    header_list = ["id", "created", "status"]
    row_format = "{:<20}|{:<40}|{:<20}|{:<20}"
    click.echo(row_format.format("", *header_list))
    click.echo("{:<20}+{:<40}+{:<20}+{:<20}".format("", "-" * 40, "-" * 20, "-" * 20))
    for job in jobs:
        click.echo(
            row_format.format(
                "", job.id, job.created.strftime("%Y-%m-%d %H:%M:%S"), job.status
            )
        )
