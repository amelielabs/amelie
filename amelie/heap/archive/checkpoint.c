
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
	self->volume         = NULL;
	self->volume_archive = NULL;
	self->offset         = 0;
	self->offset_archive = 0;
	self->lsn            = 0;
	self->path           = NULL;
	self->schema         = NULL;
	self->full           = false;
	self->page_mgr       = NULL;
	self->archive        = archive;
}

void
checkpoint_free(Checkpoint* self)
{
	unused(self);
}

void
checkpoint_prepare(Checkpoint* self, PageMgr* page_mgr, Buf* schema, bool full)
{
	self->lsn      = state_lsn();
	self->path     = NULL;
	self->schema   = schema;
	self->full     = full;
	self->page_mgr = page_mgr;
}

static void
checkpoint_create_schema(Checkpoint* self)
{
	if (! self->schema)
		return;

	// create /storage/<id_archive>/<lsn>.incomplete
	char path[PATH_MAX];
	format(path, sizeof(path), "{s}/{u64}.incomplete",
	       self->path, self->lsn);

	File file;
	file_init(&file);
	defer(file_close, &file);
	file_open_as(&file, path, O_CREAT|O_WRONLY, 0644);
	if (buf_empty(self->schema))
		return;
	file_write_buf(&file, self->schema);
	if (config()->storage_sync)
		file_sync(&file);
}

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

static void
checkpoint_page(Checkpoint* self, Page* page)
{
	// page (full or incremental)
	auto volume = self->volume;
	if (! page->archive)
	{
		// mark page as dirty on full checkpoint
		if (self->full)
			page->dirty = true;

		self->offset = page_save(page, &volume->file, self->lsn, self->offset);
		return;
	}

	// archive page
	if (! page->reference)
	{
		auto archive = self->volume_archive;
		if (! archive)
		{
			// create archive file
			self->volume_archive = volume_allocate(VOLUME_ARCHIVE, self->lsn, &self->archive->id);
			archive = self->volume_archive;
			volume_create(archive);
		}
		self->offset_archive =
			page_save(page, &archive->file, self->lsn, self->offset_archive);
	}

	// save reference to checkpoint
	self->offset = page_save(page, &volume->file, self->lsn, self->offset);
}

static void
checkpoint_create(Checkpoint* self)
{
	// create /storage/<id_archive>/<id>.type
	auto type = VOLUME_CHECKPOINT;
	if (! self->full)
		type = VOLUME_CHECKPOINT_DIFF;

	// create checkpoint file
	self->volume = volume_allocate(type, self->lsn, &self->archive->id);
	volume_create(self->volume);

	// save pages to checkpoint or archive
	auto arena = self->page_mgr->list;
	for (; arena; arena = arena->next)
	{
		for (auto i = 0; i < arena->count; i++)
		{
			auto page = &arena->list[i];
			if (! page->free)
				checkpoint_page(self, page);
		}
	}

	// sync
	if (config()->storage_sync)
	{
		file_sync(&self->volume->file);

		if (self->volume_archive)
			file_sync(&self->volume_archive->file);
	}
}

static void
checkpoint_rename(Checkpoint* self)
{
	// rename schema as completed
	char path[PATH_MAX];
	format(path, sizeof(path), "{s}/{u64}.incomplete",
	       self->path, self->lsn);
	fs_rename(path, "{s}/{u64}", self->path, self->lsn);
}

static void
checkpoint_abort(Checkpoint* self)
{
	// invalidate all pages on checkpoint error
	checkpoint_set_dirty(self);

	// checkpoint
	auto volume = self->volume;
	if (volume)
	{
		volume_drop_schema(volume);
		volume_drop(volume);
		volume_free(volume);
		self->volume = NULL;
	}

	// archive
	volume = self->volume_archive;
	if (volume)
	{
		volume_drop(volume);
		volume_free(volume);
		self->volume_archive = NULL;
	}

	// schema
	fs_unlink_if_exists("{s}/{u64}.incomplete", self->path, self->lsn);
}

void
checkpoint(Checkpoint* self)
{
	// set directory
	char uuid[UUID_SZ];
	char path[PATH_MAX];
	uuid_get(&self->archive->id, uuid, sizeof(uuid));
	format(path, sizeof(path), "{s}/storage/{s}",
	       state_directory(), uuid);
	self->path = path;

	// create /storage/<id_archive>, if not exists
	if (! fs_exists("{s}", path))
	{
		fs_mkdir(0755, "{s}", path);
		if (config()->storage_sync)
			fs_syncdir("{s}/storage", state_directory());
	}

	// checkpoint already exists
	if (fs_exists("{s}/{u64}", path, self->lsn))
		return;

	auto on_error = error_catch
	(
		// create lsn.incomplete
		checkpoint_create_schema(self);

		// create lsn.checkpoint
		// create lsn.diff
		checkpoint_create(self);

		// rename lsn
		checkpoint_rename(self);

		// sync directory
		if (config()->storage_sync)
			fs_syncdir("{s}", path);
	);
	if (on_error)
	{
		checkpoint_abort(self);
		return;
	}

	// todo: complete

	// register checkpoint
	archive_add(self->archive, self->volume);
	self->volume = NULL;

	// register archive
	if (self->volume_archive)
	{
		archive_add(self->archive, self->volume_archive);
		self->volume_archive = NULL;
	}

	// cleanup files
	archive_gc(self->archive);
}
