
//
// amelie.
//
// Real-Time SQL OLTP Database.
//
// Copyright (c) 2024 Dmitry Simonenko.
// Copyright (c) 2024 Amelie Labs.
//
// AGPL-3.0 Licensed.
//

#include <amelie_runtime>
#include <amelie_type.h>
#include <amelie_page.h>
#include <amelie_archive.h>

void
archive_init(Archive* self, Uuid* id)
{
	self->checkpoint = NULL;
	self->archive    = NULL;
	self->id         = *id;
	self->list_count = 0;
	list_init(&self->list);
}

void
archive_free(Archive* self)
{
	list_foreach_safe(&self->list)
	{
		auto ref = list_at(Volume, link);
		volume_free(ref);
	}
}

void
archive_open(Archive* self)
{
	// create directory
	char uuid[UUID_SZ];
	char path[PATH_MAX];
	uuid_get(&self->id, uuid, sizeof(uuid));
	format(path, sizeof(path), "{s}/storage/{s}",
	       state_directory(), uuid);

	// ensure directory exists
	if (! fs_exists("{s}", path))
		return;

	// read directory
	auto dir = opendir(path);
	if (unlikely(dir == NULL))
		error("db: directory '{s}' open error", path);
	defer(fs_closedir_defer, dir);
	for (;;)
	{
		auto entry = readdir(dir);
		if (entry == NULL)
			break;
		if (entry->d_name[0] == '.')
			continue;

		// <id>.incomplete
		// <id>
		// <id>.checkpoint
		// <id>.diff
		// <id>.archive
		uint64_t id;
		auto type = volume_id_of(entry->d_name, &id);
		if (type == VOLUME_UNDEF || type == VOLUME_SCHEMA)
			continue;

		// remove incomplete checkpoint
		if (type == VOLUME_SCHEMA_INCOMPLETE)
		{
			info("db: removing incomplete checkpoint: '{s}/{s}'",
			     path, entry->d_name);
			fs_unlink_if_exists("{s}/{u64}.incomplete", path, id);
			fs_unlink_if_exists("{s}/{u64}", path, id);
			continue;
		}

		// add checkpoint
		auto volume = volume_allocate(type, id, &self->id);
		archive_add(self, volume);

		// open file
		volume_open(volume);
	}
}

void
archive_close(Archive* self)
{
	list_foreach(&self->list)
	{
		auto ref = list_at(Volume, link);
		volume_close(ref);
	}
}

void
archive_gc(Archive* self)
{
	// find last full checkpoint
	Volume* full = NULL;
	list_foreach(&self->list)
	{
		auto ref = list_at(Volume, link);
		if (ref->type == VOLUME_CHECKPOINT)
		{
			if (! full)
				full = ref;
			else
				if (ref->id > full->id)
					full = ref;
		}
	}
	if (! full)
		return;

	// remove all checkpoints before last full
	list_foreach_safe(&self->list)
	{
		auto ref = list_at(Volume, link);
		if (ref->type == VOLUME_ARCHIVE)
			continue;

		if (ref->id >= full->id)
			continue;

		assert(ref != self->checkpoint);
		list_unlink(&ref->link);
		self->list_count--;

		error_catch
		(
			volume_drop(ref);
			volume_drop_schema(ref);
		);
		volume_free(ref);
	}
}

void
archive_backup(Archive* self, char* path_backup)
{
	if (! self->checkpoint)
		return;

	// create backup directory
	char uuid[UUID_SZ];
	uuid_get(&self->id, uuid, sizeof(uuid));

	char path_to[PATH_MAX];
	format(path_to, sizeof(path_to), "{s}/storage/{s}", path_backup, uuid);
	fs_mkdir(0755, "{s}", path_to);

	// create hardlinks to the files
	char path[PATH_MAX];
	format(path, sizeof(path), "{s}/storage/{s}",
	       state_directory(), uuid);

	auto dir = opendir(path);
	if (unlikely(dir == NULL))
		error_system();
	defer(fs_closedir_defer, dir);
	for (;;)
	{
		auto entry = readdir(dir);
		if (entry == NULL)
			break;
		if (! strcmp(entry->d_name, "."))
			continue;
		if (! strcmp(entry->d_name, ".."))
			continue;

		format(path, sizeof(path), "{s}/storage/{s}/{s}",
		       state_directory(), uuid, entry->d_name);

		format(path_to, sizeof(path_to), "{s}/storage/{s}/{s}",
		       path_backup, uuid, entry->d_name);

		auto rc = link(path, path_to);
		if (rc == -1)
			error_system();
	}

	// sync
	if (config()->storage_sync)
		fs_syncdir("{s}/storage/{s}", path_backup, uuid);
}

void
archive_drop(Uuid* id)
{
	char uuid[UUID_SZ];
	uuid_get(id, uuid, sizeof(uuid));

	char path[PATH_MAX];
	char path_drop[PATH_MAX];
	format(path, sizeof(path), "{s}/storage/{s}",
	       state_directory(), uuid);
	format(path_drop, sizeof(path_drop), "{s}.drop", path);

	// ensure directory exists
	if (! fs_exists("{s}", path))
		return;

	// rename and drop
	fs_rename(path, "{s}", path_drop);
	fs_rmdir("{s}", path_drop);

	// sync
	if (config()->storage_sync)
		fs_syncdir("{s}/storage", state_directory());
}

void
archive_add(Archive* self, Volume* volume)
{
	list_append(&self->list, &volume->link);
	self->list_count++;

	// track last checkpoint
	if (!self->checkpoint || volume->id > self->checkpoint->id)
		self->checkpoint = volume;

	// track last archive
	if (volume->type != VOLUME_CHECKPOINT)
		return;
	if (!self->archive || volume->id > self->archive->id)
		self->archive = volume;
}

Volume*
archive_find(Archive* self, uint64_t id)
{
	list_foreach(&self->list)
	{
		auto ref = list_at(Volume, link);
		if (ref->id == id)
			return ref;
	}
	return NULL;
}
