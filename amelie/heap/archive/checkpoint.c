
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
checkpoint_init(Checkpoint* self, Archive* archive)
{
	self->volume        = NULL;
	self->volume_offset = 0;
	self->lsn           = 0;
	self->lsn_step      = 0;
	self->archive = archive;
	buf_init(&self->schema_buf);
	file_init(&self->schema);
}

void
checkpoint_free(Checkpoint* self)
{
	buf_free(&self->schema_buf);
	file_close(&self->schema);
}

bool
checkpoint_begin(Checkpoint* self, uint64_t lsn, bool full)
{
	self->lsn = lsn;

	// checkpoint already exists
	if (fs_exists("{s}/storage/{u64}", state_directory(), self->lsn))
		return false;

	// create <id>.incomplete
	char path[PATH_MAX];
	format(path, sizeof(path), "{s}/storage/{u64}.incomplete",
	       state_directory(), self->lsn);
	file_create(&self->schema, path);

	// begin schema encoding
	encode_array(&self->schema_buf);

	// create storage/<id>.checkpoint
	auto type = VOLUME_CHECKPOINT;
	if (! full)
		type = VOLUME_CHECKPOINT_DIFF;
	self->volume = volume_allocate(type, lsn);
	volume_create(self->volume);
	return true;
}

void
checkpoint_end(Checkpoint* self)
{
	// end schema encoding
	encode_array_end(&self->schema_buf);

	// write and sync schema
	file_write_buf(&self->schema, &self->schema_buf);
	if (config()->storage_sync)
		file_sync(&self->schema);
	file_close(&self->schema);

	// sync volume
	if (config()->storage_sync)
		file_sync(&self->volume->file);

	// rename schema as completed
	char path[PATH_MAX];
	format(path, sizeof(path), "{s}/storage/{u64}.incomplete",
	       state_directory(), self->lsn);
	fs_rename(path, "{s}/storage/{u64}", state_directory(), self->lsn);

	// register checkpoint
	archive_add(self->archive, self->volume);
	self->volume = NULL;

	// sync directory
	if (config()->storage_sync)
		fs_syncdir("{s}/storage", state_directory());

	// cleanup files
	archive_gc(self->archive);
}

#if 0
static void
checkpoint_set_dirty(Checkpoint* self)
{
	auto arena = self->page_mgr->list;
	for (; arena; arena = arena->next)
	{
		for (auto i = 0; i < arena->count; i++)
		{
			auto page = &arena->list[i];
			if (page->free)
				continue;
			page->dirty = true;
		}
	}
}
#endif

void
checkpoint_abort(Checkpoint* self)
{
	// todo: invalidate all pages on checkpoint error
		// checkpoint_set_dirty(self);

	// checkpoint
	auto volume = self->volume;
	if (volume)
	{
		volume_drop_schema(volume);
		volume_drop(volume);
		volume_free(volume);
		self->volume = NULL;
	}

	// schema
	fs_unlink_if_exists("{s}/storage/{u64}.incomplete",
	                    state_directory(),
	                    self->lsn);
}

void
checkpoint_add(Checkpoint* self, Page* page)
{
	// mark page as dirty on full checkpoint
	if (self->volume->type == VOLUME_CHECKPOINT)
		page->dirty = true;

	self->volume_offset =
		page_save(page, &self->volume->file, self->lsn,
		          self->volume_offset);
}
