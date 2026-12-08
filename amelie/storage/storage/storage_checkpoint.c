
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
#include <amelie_heap>
#include <amelie_transaction.h>
#include <amelie_part.h>
#include <amelie_catalog.h>
#include <amelie_wal.h>
#include <amelie_storage.h>

void
storage_checkpoint(Storage* self)
{
	uint64_t min = UINT64_MAX;
	list_foreach(&self->catalog.rels.list)
	{
		auto rel = list_at(Rel, link);
		if (rel->type != REL_DB)
			continue;

		uint64_t checkpoint = UINT64_MAX;
		bus_checkpoint(&runtime()->bus, rel->id, &checkpoint);

		if (checkpoint < min)
			min = checkpoint;
	}

	// remove database directories
	int removed = 0;
	for (;;)
	{
		auto gc = self->catalog.gc;
		if (! gc)
			break;
		self->catalog.gc = gc->next;
		Uuid id = gc->config->id;
		db_cleanup(gc);
		error_catch (
			archive_drop(&id);
		);
		removed++;
	}

	// create new system catalog file
	storage_checkpoint_catalog(self);

	// report
	auto count = rels_count(&self->catalog.rels, REL_DB);
	if (removed > 0)
		info("checkpoint: {d} databases {d} removed", count, removed);
	else
		info("checkpoint: {d} databases", count);

	// remove older wal files
	wal_gc(&self->wal, min);
}

uint64_t
storage_checkpoint_db(Storage* self, Db* db)
{
	unused(self);
	if (! db->dirty)
		return UINT64_MAX;

	// take exclusive db lock to serialize client access
	Lock l;
	lock_init(&l);
	lock(&l, &db->ddl, LOCK_EXCLUSIVE);
	defer(unlock, &l);

	assert(! db->commit);

	// prepare schema
	auto schema = buf_create();
	defer_buf(schema);
	describe_catalog(&db->catalog, schema);

	// incremental or full checkpoint
	auto full = false;
	if (! db->archive.current)
		full = true;
	if (db->archive.list_count >= (int)config()->checkpoint_full)
		full = true;

	// create new checkpoint (kept dirty on error)
	Checkpoint cp;
	checkpoint_init(&cp);
	defer(checkpoint_free, &cp);
	checkpoint_prepare(&cp, &db->page_mgr, &db->config->id, schema, full);
	if (checkpoint(&cp))
	{
		auto type = VOLUME_CHECKPOINT_DIFF;
		if (full)
			type = VOLUME_CHECKPOINT;
		auto volume = volume_allocate(type, cp.lsn, &db->archive.id, NULL);
		archive_add(&db->archive, volume);
	}
	archive_gc(&db->archive);

	db_dirty(db, false);
	return db->archive.current->id;
}

void
storage_checkpoint_catalog(Storage* self)
{
	auto lsn = state_lsn();
	if (lsn == self->catalog_lsn)
		return;

	// prepare databases schema
	auto schema = buf_create();
	defer_buf(schema);
	describe_catalog_global(&self->catalog, schema);

	// write catalog file
	char path[PATH_MAX];
	format(path, sizeof(path), "{s}/storage/{u64}.incomplete",
	       state_directory(), lsn);

	File file;
	file_init(&file);
	defer(file_close, &file);
	file_open_as(&file, path, O_CREAT|O_WRONLY, 0644);
	if (! buf_empty(schema))
		file_write_buf(&file, schema);
	if (config()->storage_sync)
		file_sync(&file);

	// rename as completed
	fs_rename(path, "{s}/storage/{u64}", state_directory(), lsn);

	// sync storage directory
	if (config()->storage_sync)
		fs_syncdir("{s}/storage", state_directory());

	auto catalog_lsn_prev = self->catalog_lsn;
	self->catalog_lsn = lsn;

	// remove previous catalog file
	if (catalog_lsn_prev > 0)
		fs_unlink("{s}/storage/{u64}", state_directory(),
		          catalog_lsn_prev);
}
