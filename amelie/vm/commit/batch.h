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

typedef struct Batch Batch;

struct Batch
{
	Buf list;
	int list_count;
	Buf execute;
	int execute_count;
	Iov iov;
};

static inline Gtr*
batch_at(Batch* self, int order)
{
	return ((Gtr**)self->list.start)[order];
}

static inline Gtr*
batch_at_execute(Batch* self, int order)
{
	return ((Gtr**)self->execute.start)[order];
}

static inline void
batch_init(Batch* self)
{
	self->list_count = 0;
	self->execute_count = 0;
	buf_init(&self->list);
	buf_init(&self->execute);
	iov_init(&self->iov);
}

static inline void
batch_free(Batch* self)
{
	buf_free(&self->list);
	buf_free(&self->execute);
	iov_free(&self->iov);
}

static inline void
batch_reset(Batch* self)
{
	self->list_count = 0;
	self->execute_count = 0;
	buf_reset(&self->list);
	buf_reset(&self->execute);
	iov_reset(&self->iov);
}

static inline bool
batch_empty(Batch* self)
{
	return !self->list_count;
}

static inline void
batch_add(Batch* self, Gtr* gtr)
{
	buf_write(&self->list, &gtr, sizeof(Gtr**));
	self->list_count++;

	if (! access_ro(gtr->access))
		iov_add_buf(&self->iov, &gtr->commit_write);

	if (! buf_empty(&gtr->execute))
	{
		buf_write(&self->execute, &gtr, sizeof(Gtr**));
		self->execute_count++;
	}
}

hot static inline void
batch_execute(Batch* self, Service* service)
{
	for (auto it = 0; it < self->execute_count; it++)
	{
		auto gtr = batch_at_execute(self, it);
		auto pos = gtr->execute.start;
		auto end = gtr->execute.position;
		while (pos < end)
		{
			auto record = (Record*)pos;
			service_add(service, ACTION_EXECUTE, &record->id, NULL,
			            record->size,
			            record);
			pos += record->size;
		}
	}
}

hot static inline void
batch_complete(Batch* self, Service* service)
{
	// execute
	if (self->execute_count > 0)
		batch_execute(self, service);

	// wakeup transactions
	for (auto it = 0; it < self->list_count; it++)
	{
		auto gtr = batch_at(self, it);
		event_signal(&gtr->commit);
	}
}
