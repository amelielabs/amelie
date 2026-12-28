#pragma once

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

hot static inline Row*
row_allocate(Heap*    heap,
             int      columns,
             int      data_size,
             int64_t* delta,
             bool     use_free)
{
	bool byte;
	auto size    = row_measure(columns, data_size, &byte);
	if (unlikely(size > 64 * 1024))
		error("row limit reached");

	auto current = heap->pages.current;
	auto self    = heap_add(heap, use_free, size);
	row_prepare(self, columns, byte, size);

	*delta += pages_delta(&heap->pages, current);
	return self;
}

hot static inline Row*
row_allocate_buf(Buf* buf, int columns, int data_size)
{
	bool byte;
	auto size = row_measure(columns, data_size, &byte);
	if (unlikely(size > 64 * 1024))
		error("row limit reached");

	auto self = (Row*)buf_emplace(buf, size);
	row_init(self);
	row_prepare(self, columns, byte, size);
	return self;
}

hot static inline void
row_free(Heap* heap, Flats* flats, Row* row)
{
	heap_remove(heap, row);

	if (flats_empty(flats))
		return;

	auto pos = (Flat**)flats->list.start;
	auto end = (Flat**)flats->list.position;
	for (; pos < end; pos++)
	{
		auto flat = *pos;
		auto ref  = row_at(row, flat->column->order);
		if (ref)
			flat_remove(flat, *(uint32_t*)ref);
	}
}

hot static inline void
row_filter(Flats* flats, Row* row, bool filter)
{
	if (flats_empty(flats))
		return;

	auto pos = (Flat**)flats->list.start;
	auto end = (Flat**)flats->list.position;
	for (; pos < end; pos++)
	{
		auto flat = *pos;
		auto ref  = row_at(row, flat->column->order);
		if (ref)
			flat_set_at(flat, *(uint32_t*)ref, !filter);
	}
}
