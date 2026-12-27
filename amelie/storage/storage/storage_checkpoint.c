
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

static uint64_t
storage_checkpoint_main(Storage* self, Checkpoint* cp)
{
	// incremental or full checkpoint
	auto full = false;
	if (! self->archive.checkpoint)
		full = true;
	if (self->archive.list_count >= (int)config()->checkpoint_full)
		full = true;

	// create <id>.incomplete
	// create <id>.checkpoint
	// create <id>.diff
	auto lsn = state_lsn();
	if (! checkpoint_begin(cp, lsn, full))
		return UINT64_MAX;

	// request checkpoint on each database (one at a time)
	uint64_t min = UINT64_MAX;
	list_foreach(&self->catalog.rels.list)
	{
		auto rel = list_at(Rel, link);
		if (rel->type != REL_DB)
			continue;

		cp->lsn_step = UINT64_MAX;
		bus_checkpoint(&runtime()->bus, rel->id, cp);

		uint64_t checkpoint = cp->lsn_step;
		if (checkpoint < min)
			min = checkpoint;
	}

	// sync and rename
	checkpoint_end(cp);
	return min;
}

void
storage_checkpoint(Storage* self)
{
	// begin checkpoint
	Checkpoint cp;
	checkpoint_init(&cp, &self->archive);
	defer(checkpoint_free, &cp);

	// iterate over databases
	uint64_t min;
	auto on_error = error_catch
	(
		min = storage_checkpoint_main(self, &cp);
	);
	if (on_error)
	{
		checkpoint_abort(&cp);
		rethrow();
	}

	// report
	auto count = rels_count(&self->catalog.rels, REL_DB);
	info("checkpoint: {d} databases", count);

	// remove older wal files
	wal_gc(&self->wal, min);
}

void
storage_checkpoint_db(Storage* self, Db* db, Checkpoint* cp)
{
	assert(! db->commit);
	if (! db->dirty)
		return;

	// take exclusive db lock to serialize client access
	Lock l;
	lock_init(&l);
	lock(&l, &db->ddl, LOCK_EXCLUSIVE);
	defer(unlock, &l);

	// write schema
	auto lsn = state_lsn();
	storage_schema_write(self, db, lsn, &cp->schema_buf);

	// save pages to checkpoint or archive
	auto arena = db->page_mgr.list;
	for (; arena; arena = arena->next)
	{
		for (auto i = 0; i < arena->count; i++)
		{
			auto page = &arena->list[i];
			if (page->free)
				continue;
			checkpoint_add(cp, page);
		}
	}

	// done
	db_dirty(db, false);
	db->checkpoint = lsn;

	// pass db lsn to checkpoint
	cp->lsn_step   = lsn;
}
