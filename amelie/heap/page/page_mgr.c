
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

void
page_mgr_init(PageMgr* self)
{
	self->current     = NULL;
	self->list        = NULL;
	self->count       = 0;
	self->count_free  = 0;
	self->count_arena = 0;
	self->usage       = 0;
	buf_init(&self->list_free);
}

void
page_mgr_free(PageMgr* self)
{
	auto arena = self->list;
	while (arena)
	{
		auto next = arena->next;
		page_arena_free(arena);
		arena = next;
	}
	self->current = NULL;
	self->list = NULL;
	buf_free(&self->list_free);
}

static void
page_mgr_allocate(PageMgr* self)
{
	auto current = self->current;
	if (!current || current->count == current->capacity)
	{
		auto arena = page_arena_allocate(1024);
		if (current)
			current->next = arena;
		else
			self->list = arena;
		self->current = arena;
		current = arena;
		self->count_arena++;
	}

	auto page = &current->list[current->count++];
	memset(page, 0, sizeof(Page));
	page->free = true;
	self->count++;

	buf_write(&self->list_free, &page, sizeof(Page**));
	self->count_free++;
}

Page*
page_mgr_pop(PageMgr* self)
{
	if (unlikely(! self->count_free))
		page_mgr_allocate(self);

	auto page = *(Page**)(self->list_free.position - sizeof(Page**));
	buf_truncate(&self->list_free, sizeof(Page**));
	self->count_free--;

	page->free  = false;
	page->dirty = true;
	return page;
}

Page*
page_mgr_create(PageMgr* self, int size)
{
	auto page = page_mgr_pop(self);

	page_allocate(page, size);
	self->usage += size;
	return page;
}

void
page_mgr_push(PageMgr* self, Page* page)
{
	page->type          = PAGE_UNDEF;
	page->free          = true;
	page->dirty         = false;
	page->id            = 0;
	page->id_column     = UINT32_MAX;
	page->position      = 0;
	page->position_last = 0;

	self->usage -= page->size;
	page_free(page);

	uuid_init(&page->id_rel);
	buf_write(&self->list_free, &page, sizeof(Page**));
	self->count_free++;
}

void
page_mgr_status(PageMgr* self, Buf* buf)
{
	// {}
	encode_obj(buf);

	// usage
	encode_raw(buf, "usage_mb", 8);
	encode_int(buf, self->usage / 1024 / 1024);

	// usage
	encode_raw(buf, "usage_kb", 8);
	encode_int(buf, self->usage / 1024);

	// pages
	encode_raw(buf, "pages", 5);
	encode_int(buf, self->count);

	// pages_free
	encode_raw(buf, "pages_free", 10);
	encode_int(buf, self->count_free);

	// arenas
	encode_raw(buf, "arenas", 6);
	encode_int(buf, self->count_arena);

	encode_obj_end(buf);
}
