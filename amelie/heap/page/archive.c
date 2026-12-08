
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

static inline Volume*
volume_allocate(uint64_t id, bool full)
{
	auto self = (Volume*)am_malloc(sizeof(Volume));
	self->id   = id;
	self->full = full;
	file_init(&self->file);
	list_init(&self->link);
	return self;
}

static inline void
volume_free(Volume* self)
{
	file_close(&self->file);
	am_free(self);
}

void
archive_init(Archive* self, Uuid* id)
{
	self->current    = NULL;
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

static inline int
id_of(const char* name, uint64_t* lsn,
      bool* incomplete,
      bool* full)
{
	// <lsn>[.incomplete]
	// <lsn>[.full]
	*incomplete = false;
	*full       = false;
	*lsn        = 0;
	while (*name && *name != '.')
	{
		if (unlikely(! isdigit(*name)))
			return -1;
		if (unlikely(uint64_mul_add_overflow(lsn, *lsn, 10, *name - '0')))
			return -1;
		name++;
	}
	if (! *name)
		return 0;
	*incomplete = !strcmp(name, ".incomplete");
	if (*incomplete)
		return 0;
	*full = !strcmp(name, ".full");
	if (*full)
		return 0;
	return -1;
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
		bool incomplete = false;
		bool full = false;
		uint64_t lsn;
		if (id_of(entry->d_name, &lsn, &incomplete, &full) == -1)
			continue;

		// remove incomplete checkpoint
		if (incomplete)
		{
			info("db: removing incomplete checkpoint: '{s}/{s}'",
			     path, entry->d_name);
			fs_unlink_if_exists("{s}/{u64}.incomplete", path, lsn);
			fs_unlink_if_exists("{s}/{u64}.sql", path, lsn);
			continue;
		}

		// add checkpoint
		auto ref = archive_add(self, lsn, full);

		// open
		char path_file[PATH_MAX];
		format(path_file, sizeof(path_file), "{s}/{u64}{s}",
		       path, lsn, ref->full ? ".full" : "");
		file_open_as(&ref->file, path_file, O_RDONLY, 0);
	}
}

void
archive_close(Archive* self)
{
	list_foreach(&self->list)
	{
		auto ref = list_at(Volume, link);
		file_close(&ref->file);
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
		if (ref->full)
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
	char uuid[UUID_SZ];
	char path[PATH_MAX];
	uuid_get(&self->id, uuid, sizeof(uuid));
	format(path, sizeof(path), "{s}/storage/{s}",
	       state_directory(), uuid);

	list_foreach_safe(&self->list)
	{
		auto ref = list_at(Volume, link);
		if (ref->id >= full->id)
			continue;

		assert(ref != self->current);
		error_catch
		(
			fs_unlink("{s}/{u64}{s}", path, ref->id, ref->full ? ".full" : "");
			fs_unlink("{s}/{u64}.sql", path, ref->id);
		);
		list_unlink(&ref->link);
		self->list_count--;
		volume_free(ref);
	}
}

void
archive_backup(Archive* self, char* path_base)
{
	if (! self->current)
		return;

	// create backup directory
	char uuid[UUID_SZ];
	uuid_get(&self->id, uuid, sizeof(uuid));

	char path_to[PATH_MAX];
	format(path_to, sizeof(path_to), "{s}/storage/{s}", path_base, uuid);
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
		       path_base, uuid, entry->d_name);

		auto rc = link(path, path_to);
		if (rc == -1)
			error_system();
	}

	// sync
	if (config()->storage_sync)
		fs_syncdir("{s}/storage/{s}", path_base, uuid);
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

Volume*
archive_add(Archive* self, uint64_t lsn, bool full)
{
	auto ref = volume_allocate(lsn, full);

	list_append(&self->list, &ref->link);
	self->list_count++;

	// track last checkpoint
	if (!self->current || ref->id > self->current->id)
		self->current = ref;

	return ref;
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
