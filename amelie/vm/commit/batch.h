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
	Buf notify;
	int notify_count;
	Iov iov;
};

static inline Gtr*
batch_at(Batch* self, int order)
{
	return ((Gtr**)self->list.start)[order];
}

static inline Gtr*
batch_at_notify(Batch* self, int order)
{
	return ((Gtr**)self->notify.start)[order];
}

static inline void
batch_init(Batch* self)
{
	self->list_count = 0;
	self->notify_count = 0;
	buf_init(&self->list);
	buf_init(&self->notify);
	iov_init(&self->iov);
}

static inline void
batch_free(Batch* self)
{
	buf_free(&self->list);
	buf_free(&self->notify);
	iov_free(&self->iov);
}

static inline void
batch_reset(Batch* self)
{
	self->list_count = 0;
	self->notify_count = 0;
	buf_reset(&self->list);
	buf_reset(&self->notify);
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
		iov_add_buf(&self->iov, &gtr->write);

	if (! buf_empty(&gtr->notify))
	{
		buf_write(&self->notify, &gtr, sizeof(Gtr**));
		self->notify_count++;
	}
}

hot static inline void
batch_notify(Batch* self, Service* service)
{
	for (auto it = 0; it < self->notify_count; it++)
	{
		auto gtr = batch_at_notify(self, it);
		auto pos = gtr->notify.start;
		auto end = gtr->notify.position;
		while (pos < end)
		{
			auto record = (Record*)pos;
			service_add(service, ACTION_NOTIFY, &record->id, NULL,
			            record->size,
			            record);
			pos += record->size;
		}
	}
}

hot static inline void
batch_complete(Batch* self, Service* service)
{
	// notify
	if (self->notify_count > 0)
		batch_notify(self, service);

	// wakeup transactions
	for (auto it = 0; it < self->list_count; it++)
	{
		auto gtr = batch_at(self, it);
		event_signal(&gtr->on_commit);
	}
}
