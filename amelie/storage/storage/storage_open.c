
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

static void
storage_open_checkpoint(Storage* self, Track* track)
{
	// read last checkpoint
	auto archive = &self->archive;
	auto current = archive->checkpoint;
	auto file    = &current->file;

	// read pages
	uint64_t offset = 0;
	while (offset < file->size)
	{
		// read page header
		PageHeader header;
		offset = page_read_header(&header, file, offset);

		// find pages by id
		auto pages = track_find(track, &header.page.uuid, true);

		// prepare page
		auto page = page_mgr_pop(pages->mgr);

		// page is a reference to other page
		if (header.page.reference)
		{
			auto ref = archive_find(archive, header.page.file);
			if (! ref)
				error("recover: checkpoint file for {u64} is missing",
				      header.page.file);

			auto at = header.page.file_offset;
			at = page_read_header(&header, &ref->file, at);
			page_read(&header, page, &ref->file, at);
		} else
		{
			offset = page_read(&header, page, file, offset);
		}

		// add page
		pages_import(pages, page);
	}

	// complete
	list_foreach(&self->catalog.rels.list)
	{
		auto db = db_of(list_at(Rel, link));

		list_foreach(&db->catalog.rels.list)
		{
			auto rel = list_at(Rel, link);
			if (rel->type != REL_TABLE)
				continue;

			// finilize import
			auto table = table_of(rel);
			auto part  = table->part;
			pages_import_done(&part->heap->pages);
			list_foreach(&table->config->columns.list)
			{
				auto column = list_at(Column, link);
				if (! column->size_flat)
					continue;
				auto flat = flats_at(&part->flats, column);
				pages_import_done(&flat->pages);
			}

			// build indexes
			part_open(part);
		}
	}

	// close files
	archive_close(archive);
}

void
storage_open(Storage* self)
{
	// read storage/ (checkpoints)
	archive_open(&self->archive);
	if (! self->archive.checkpoint)
		return;

	Track track;
	track_init(&track);
	defer(track_free, &track);

	// read catalog and recreate databases and relations
	storage_schema_open(self, &track);

	// read pages
	storage_open_checkpoint(self, &track);

	// todo: build indexes
#if 0
	self->catalog.iface->open(&self->catalog);
#endif

	info("recover: storage ({d} databases)",
	     rels_count(&self->catalog.rels, REL_DB));
}
