ckanext-ogdchcommands
=====================

CKAN extension for DCAT-AP Switzerland. This extension provides two CKAN plugins:

- `ogdch_cmd`: providing commands to run in the background
- `ogdch_admin`: admin tools mainly for handling of solr

## Requirements

- CKAN 2.12+
- ckanext-switzerland-ng
- ckanext-harvest
- the CKAN `activity` plugin, for `ogdch_latest_dataset_activities`

## `ogdch_cmd` Commands

To see the help text for any command:

```bash
ckan ogdch [command] --help
```

### Command to clean up the datastore database
[Datastore currently does not delete tables](https://github.com/ckan/ckan/issues/3422) when the corresponding resource
is deleted. This command finds these orphaned tables and drops them to free the space in the database.
It is meant to be run regularly by a cronjob. It exits with an error if it cannot list the DataStore tables; a table
that cannot be dropped is reported and skipped.

```bash
ckan ogdch cleanup_datastore
```

### Command to clean up the resources
When datasets are harvested, we try to reuse the existing resources, but not all of them are reused. Some old resources
remain with the state 'deleted'. These orphaned resources can be deleted with this command. It is meant to be run
regularly by a cronjob.

It will also delete all files from the filestore that are associated with the orphaned resources. It also comes with a
dryrun option.

```bash
ckan ogdch cleanup_resources
```

### Command to cleanup resource-files from the filestore
**Deprecated:** use [`cleanup_filestore_orphans`](#command-to-clean-up-orphaned-files-in-the-resource-storage) instead.
This command walks the whole of `ckan.storage_path` rather than only its `resources` folder, so it treats other uploads
and every resource file as orphaned. It also reads the storage path when the module is imported, so it misses a storage
path that is set later (e.g. by ckanext-envvars).

When a resource gets deleted will be marked as deleted in the database and also its associated file in the CKAN
FileStore won't be deleted. This command finds these orphaned files by checking whether their corresponding resource
still exists.

It is meant to be run regularly by a cronjob. It also comes with a dryrun option.

```bash
ckan ogdch cleanup_filestore
```

### Command to clean up orphaned files in the resource storage
Replaces `cleanup_filestore`. It only looks at the `resources` folder of `ckan.storage_path`, which is where CKAN stores
uploaded resource files. It deletes files whose resource no longer exists, then removes directories left empty. Other
uploads, such as group images, are not touched. It is meant to be run regularly by a cronjob. It also comes with a
dryrun option.

```bash
ckan ogdch cleanup_filestore_orphans [--dryrun]
```

### Command to clean up the harvest jobs
This commands deletes the harvest jobs and objects per source and overall leaving only the latest n, where n and the
source are optional arguments. The command is supposed to be used in a cron job to provide for a regular cleanup of
harvest jobs, so that the database is not overloaded with unneeded data of past job runs.

It has a dryrun option so that it can be tested what will get be deleted in the database before the actual database
changes are performed.

```bash
ckan ogdch cleanup_harvestjobs [{source_id}] [--keep={n}}] [--dryrun]
```

### Command to add all users to all groups
If a CKAN installation uses groups in the sense of categories, every non-admin
user needs to be a member of every group. This command does that for all users
and groups. It is meant to be run regularly by a cronjob. It requires
ckanext-switzerland-ng; without that extension the command reports that the
action is missing and exits.

```bash
ckan ogdch add_users_to_groups
```

### Command to publish private datasets that have a scheduled date
This command will look for private datasets that have the `scheduled` field set and will publish them if they are due.
The value can be a dataset field or an extra with the key `scheduled`. Dates can be ISO (`YYYY-MM-DD`) or Swiss (`DD.MM.YYYY`).

```bash
ckan ogdch publish_scheduled_datasets [--dryrun]
```

### Command to clear stale harvest sources
This commands clears all datasets, jobs and objects related to a harvest source that was not active for a given amount
of days (default 30 days).

The command is supposed to be used in a cron job and to check all harvest sources.

```bash
ckan ogdch clear_stale_harvestsources [--keep_harvestsource_days={n}}]
```

## `ogdch_admin` Admin Tools

The following API calls can be used if this plugin is installed:

- `/api/3/action/ogdch_check_indexing`
  Checks whether there are any unindexed packages in CKAN

- `/api/3/action/ogdch_reindex`
  Reindexes Solr. You can use it with these arguments: `package_id=<name of the dataset>` and `only_missing=true`.
  In the later case only datasets missing in the index will get reindexed.

- `/api/3/action/ogdch_check_field?field=<name of the field>`
  This checks the database and looks for the given fields in there: the field values will be reported back together
  with the dataset name.

- `/api/3/action/ogdch_latest_dataset_activities`
  Shows the latests activities on datasets with username, dataset name and a message if available.
  (The user `harvest-notification` adds during harvesting messages about the change that occured on a 
  dataset to the activity that it creates in case of a change on the dataset.)

## Installation

To install ckanext-ogdchcommands:

1. Activate your CKAN virtual environment, for example:

     . /usr/lib/ckan/default/bin/activate

2. Install the ckanext-ogdchcommands Python package into your virtual environment:

     git clone https://github.com/opendata-swiss/ckanext-ogdchcommands.git
     cd ckanext-ogdchcommands
     pip install .

3. Add ``ogdch_cmd`` to the ``ckan.plugins`` setting in your CKAN
   config file (by default the config file is located at
   ``/etc/ckan/default/production.ini``) if you want to use the paster commands
4. Add ``ogdch_admin`` to the ``ckan.plugins`` setting in your CKAN
   config file (by default the config file is located at
   ``/etc/ckan/default/production.ini``) if you want to use the solr admin tools

5. Restart CKAN. For example if you've deployed CKAN with Apache on Ubuntu:

     sudo service apache2 reload

## Development Installation

To install ckanext-ogdchcommands for development, activate your CKAN virtualenv and
do:

    git clone https://github.com/opendata-swiss/ckanext-ogdchcommands.git
    cd ckanext-ogdchcommands
    pip install .[dev]

## Running the Tests

Install `ckanext-harvest`, then initialize the test database and run pytest:

```bash
pip install -e git+https://github.com/ckan/ckanext-harvest.git#egg=ckanext-harvest
ckan -c test.ini db init
ckan -c test.ini db upgrade -p harvest
ckan -c test.ini db upgrade -p activity
pytest --ckan-ini=test.ini --disable-warnings ckanext/ogdchcommands/tests
```
