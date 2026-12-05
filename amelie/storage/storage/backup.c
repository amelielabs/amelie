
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
#include <amelie_server>
#include <amelie_heap>
#include <amelie_transaction.h>
#include <amelie_part.h>
#include <amelie_catalog.h>
#include <amelie_service.h>
#include <amelie_wal.h>
#include <amelie_storage.h>

typedef struct Backup Backup;

struct Backup
{
	Uuid*    id;
	Buf      config;
	Buf      state;
	Buf      catalog;
	Buf      wal_files;
	WalSlot  wal_snapshot;
	Storage* storage;
};

static void
backup_init(Backup* self, Storage* storage, Uuid* id)
{
	self->id      = id;
	self->storage = storage;
	buf_init(&self->config);
	buf_init(&self->state);
	buf_init(&self->catalog);
	buf_init(&self->wal_files);
	wal_slot_init(&self->wal_snapshot);
}

static void
backup_free(Backup* self)
{
	auto storage = self->storage;

	// detach wal slot
	wal_detach(&storage->wal, &self->wal_snapshot);

	buf_free(&self->config);
	buf_free(&self->state);
	buf_free(&self->catalog);
	buf_free(&self->wal_files);
}

static void
backup_prepare(Backup* self)
{
	// config
	auto buf = opts_list_persistent(&runtime()->config.opts);
	defer_buf(buf);
	buf_write_buf(&self->config, buf);

	// state
	control_state_read(&self->state);

	// get wal snapshot and the file list
	wal_snapshot(&self->storage->wal, &self->wal_snapshot, &self->wal_files);

	// read catalog (checkpoint file)
	file_import_stream(&self->catalog, "{s}/storage/{u64}", state_directory(),
	                   self->storage->catalog_lsn);
}

static void
backup_file(char* path_base, char* path_relative, Buf* data)
{
	// <base>/backup/id.incomplete/<path_relative>
	char path[PATH_MAX];
	format(path, sizeof(path), "{s}/{s}", path_base, path_relative);

	File file;
	file_init(&file);
	defer(file_close, &file);
	file_open_as(&file, path, O_CREAT|O_RDWR, 0644);
	if (! buf_empty(data))
		file_write_buf(&file, data);
	if (config()->storage_sync)
		file_sync(&file);
}

static void
backup_file_json(char* path_base, char* path_relative, Buf* data)
{
	// <base>/backup/id.incomplete/<path_relative>
	char path[PATH_MAX];
	format(path, sizeof(path), "{s}/{s}", path_base, path_relative);

	// convert to json
	auto buf = buf_create();
	defer_buf(buf);
	auto pos = data->start;
	json_export_pretty(buf, NULL, &pos);

	File file;
	file_init(&file);
	defer(file_close, &file);
	file_open_as(&file, path, O_CREAT|O_RDWR, 0644);
	if (! buf_empty(buf))
		file_write_buf(&file, buf);
	if (config()->storage_sync)
		file_sync(&file);
}

static void
backup_main(Backup* self)
{
	char id[UUID_SZ];
	uuid_get(self->id, id, sizeof(id));

	// backup already exists 
	if (fs_exists("{s}/backup/{s}", state_directory(), id))
	{
		info("backup: already exists");
		return;
	}

	char path[PATH_MAX];
	format(path, sizeof(path), "{s}/backup/{s}.incomplete",
	       state_directory(), id);

	info("backup: {s}", id);

	// create directories
	fs_mkdir(0755, "{s}", path);
	fs_mkdir(0755, "{s}/security", path);
	fs_mkdir(0755, "{s}/backup", path);
	fs_mkdir(0755, "{s}/storage", path);
	fs_mkdir(0755, "{s}/wal", path);

	// amelie.config
	backup_file_json(path, "amelie.config", &self->config);

	// amelie.state
	backup_file(path, "amelie.state", &self->state);

	// storage/<lsn> (catalog)
	char name[64];
	format(name, sizeof(name), "storage/{u64}", self->storage->catalog_lsn);
	backup_file(path, name, &self->catalog);

	// storage/ (hardlink checkpoint files)
	list_foreach(&self->storage->catalog.rels.list)
	{
		auto rel = list_at(Rel, link);
		if (rel->type != REL_DB)
			continue;
		auto db = db_of(rel);
		checkpoints_backup(&db->checkpoints, path);
	}

	// create wal files (hardlinks and copy)
	wal_backup(&self->wal_files, path);

	// sync all directories
	if (config()->storage_sync)
	{
		fs_syncdir("{s}/storage", path);
		fs_syncdir("{s}/wal", path);
		fs_syncdir("{s}", path);
		fs_syncdir("{s}/backup", state_directory());
	}

	// rename as complete
	fs_rename(path,  "{s}/backup/{s}", state_directory(), id);

	// post rename sync
	if (config()->storage_sync)
		fs_syncdir("{s}/backup", state_directory());
}

static void
backup_job(intptr_t* argv)
{
	auto self = (Backup*)argv[0];
	backup_main(self);
}

void
backup(Storage* self, Uuid* id)
{
	Backup backup;
	backup_init(&backup, self, id);
	defer(backup_free, &backup);
	backup_prepare(&backup);
	run(backup_job, 1, &backup);
}
