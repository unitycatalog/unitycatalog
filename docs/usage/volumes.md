# Unity Catalog Volumes

Unity Catalog volumes are good for registering datasets that are non-tabular or not supported as Unity Catalog tables.

Unity Catalog volumes are a great option for JSON files, text files, or Lance datasets.

> **See also:** [Managed vs External Volumes](volumes-managed-vs-external.md) — which volume
> type to choose and what happens to your files on delete.

Here's an example of a schema that contains three volumes:

![UC Volume list](../assets/images/uc_volume_example.png)

## Basic Unity Catalog volume operations

Let's list the volumes.

```sh
bin/uc volume list --catalog unity --schema default
```

![UC Volume list](../assets/images/uc_volume_list.png)

You should see a few volumes. Let's get the metadata of one of those volumes.

```sh
bin/uc volume get --full_name unity.default.json_files
```

![UC Volume get](../assets/images/uc_volume_get.png)

Now let's list the directories/files in this volume.

```sh
bin/uc volume read --full_name unity.default.json_files
```

![UC Volume read](../assets/images/uc_volume_read.png)

You should see two JSON files listed and one directory. Let's view the contents of one file.

```sh
bin/uc volume read --full_name unity.default.json_files --path c.json
```

![UC Volume read file](../assets/images/uc_volume_read_file.png)

Voilà! You have read the content of a file stored in a volume. We can also list the contents of any subdirectory.
For example:

```sh
bin/uc volume read --full_name unity.default.json_files --path dir1
```

Now let's try creating a new external volume. First physically create a directory with some files in it.

For example, create a directory `/tmp/my_volume` and put some files in it.  Then create the volume in UC.

```sh
bin/uc volume create --full_name unity.default.my_volume \
--storage_location /tmp/my_volume
```

The storage location of an external volume must not be the same as, inside, or above the storage location of
another table, volume, or registered model. With authorization disabled, UC returns `INVALID_ARGUMENT`.
With authorization enabled, the authorization check can reject it first with `PERMISSION_DENIED`.

Add a file to the volume:

```sh
mkdir /tmp/my_volume
touch /tmp/my_volume/whatever.txt
```

Now you can see the contents of this volume.

```sh
bin/uc volume read --full_name unity.default.my_volume
```

![UC Volume read external](../assets/images/uc_volume_read_external.png)

## Deleting volumes

Deleting an external volume removes its catalog entry but leaves its files unchanged.
Deleting a managed volume removes its catalog entry and queues its files for background cleanup.
The worker waits for `server.storage-cleanup.initial-delay` before deleting the files. Failed attempts
are retried. Forced schema and catalog deletion use the same cleanup process for managed volumes.
The delay does not provide an undelete operation.
