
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
#include <amelie_flat.h>

Flat*
flat_allocate(PageMgr* page_mgr, Uuid* id, Column* column)
{
	auto self = (Flat*)am_malloc(sizeof(Flat));
	self->dim = column->size_flat / sizeof(float);

	//
	// calculate how many vectors can fit the page, we use 64 vectors
	// buckets (64bit bitmap)
	//
	// [page_header][bitmap][vectors_sq8][rows][vectors]
	//
	auto size_page   = page_mgr->size_page;
	auto size_bucket =
		sizeof(uint64_t) +         // 64 vectors bitmap
		(64 * self->dim) +         // 64 vectors in SQ8 encoding (i8)
		(64 * sizeof(FlatRow)) +   // 64 vectors rows refs
		(64 * column->size_flat);  // 64 vectors

	auto buckets = (size_page - sizeof(Page)) / size_bucket;
	self->page_rows   = buckets * 64;
	self->page_bitmap = buckets * sizeof(uint64_t);

	// set page offsets

	// align SQ8 at 64 bytes (for AVX/NEON)
	self->page_offset_i8      = (self->page_bitmap + 64 - 1) & ~(64 - 1);
	self->page_offset_rows    = self->page_offset_i8 + (self->page_rows * self->dim);
	self->page_offset_vectors = self->page_offset_rows + (self->page_rows * sizeof(FlatRow));

	auto pages = &self->pages;
	pages_init(pages, page_mgr, NULL, id, column->order,
	           PAGE_FLAT_META, PAGE_FLAT);
	pages_add_meta(pages);

	self->header = (FlatHeader*)pages->meta->data;
	self->header->list_free = UINT32_MAX;
	pages->meta->position += sizeof(FlatHeader);

	self->column = column;
	return self;
}

void
flat_free(Flat* self)
{
	pages_free(&self->pages);
	am_free(self);
}

void
flat_open(Flat* self)
{
	// set header
	auto pages = &self->pages;
	assert(pages->meta && pages->meta->position == sizeof(Page) + sizeof(FlatHeader));
	self->header = (FlatHeader*)pages->meta->data;
}

uint32_t
flat_add(Flat* self, int row_page, int row_offset)
{
	auto id = self->header->list_free;
	if (likely(id != UINT32_MAX))
	{
		auto page_id  = id / self->page_rows;
		auto page_row = id % self->page_rows;
		auto row = flat_row(self, page_id, page_row);

		// mark row as being used and update free list
		self->header->list_free = row->row_next;
		self->pages.meta->dirty = true;

		row->row_page   = row_page;
		row->row_offset = row_offset;
		row->padding    = 0;
		flat_set(self, page_id, page_row, true);
		return id;
	}

	// maybe create a new page
	auto pages = &self->pages;
	if (unlikely(!pages->current || pages->current->position_last == self->page_rows))
	{
		pages_add(pages);

		// prepare the page bitmap
		auto current = pages->current;
		current->position = pages->mgr->size_page;
		memset(current->data, 0, self->page_bitmap);
	}
	auto page     = pages->current;
	auto page_row = page->position_last;
	auto page_id  = page->id;

	// mark as used
	flat_set(self, page_id, page_row, true);
	page->position_last++;

	// set row meta
	auto row = flat_row(self, page_id, page_row);
	row->row_page   = row_page;
	row->row_offset = row_offset;
	row->padding    = 0;

	// set id
	id = page_id * self->page_rows + page_row;
	return id;
}

void
flat_remove(Flat* self, uint32_t id)
{
	auto page_id  = id / self->page_rows;
	auto page_row = id % self->page_rows;
	auto row = flat_row(self, page_id, page_row);

	// mark row as free
	flat_set(self, page_id, page_row, false);

	// update free list
	row->row_next = self->header->list_free;
	self->header->list_free = id;
	self->pages.meta->dirty = true;
}

hot void
flat_retention(Flat* self, uint32_t page_wm)
{
	// free all vectors/rows which has row page < page_wm as
	auto pages  = &self->pages;
	auto header = self->header;
	auto dirty  = false;
	const auto page_chunks = self->page_rows / 64;
	for (auto i = 0; i < pages->count; i++)
	{
		auto page = pages_at(pages, i);

		uint32_t chunks = (page->position_last + 63) >> 6;
		if (chunks > page_chunks)
			chunks = page_chunks;

		auto bitmap = (uint64_t*)(page->data);
		for (uint32_t chunk_id = 0; chunk_id < chunks; chunk_id++)
		{
			// iterate over the block of 64 vectors
			uint64_t mask = bitmap[chunk_id];
			if (! mask)
				continue;

			uint32_t row_base = chunk_id << 6;
			while (mask > 0)
			{
				uint32_t bit = __builtin_ctzll(mask);
				uint32_t page_row = row_base + bit;
				if (unlikely(page_row >= page->position_last))
					break;

				// mark row as free
				auto row = flat_row(self, i, page_row);
				if (row->row_page < page_wm)
				{
					flat_set(self, i, page_row, false);

					// update free list
					row->row_next = header->list_free;
					header->list_free = i * self->page_rows + page_row;
					dirty = true;
				}

				mask &= mask - 1;
			}
		}
	}
	pages->meta->dirty = dirty;
}
