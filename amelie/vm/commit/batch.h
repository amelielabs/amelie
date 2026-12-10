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
	Buf send;
	int send_count;
	Iov iov;
};

static inline Gtr*
batch_at(Batch* self, int order)
{
	return ((Gtr**)self->list.start)[order];
}

static inline Gtr*
batch_at_send(Batch* self, int order)
{
	return ((Gtr**)self->send.start)[order];
}

static inline void
batch_init(Batch* self)
{
	self->list_count = 0;
	self->send_count = 0;
	buf_init(&self->list);
	buf_init(&self->send);
	iov_init(&self->iov);
}

static inline void
batch_free(Batch* self)
{
	buf_free(&self->list);
	buf_free(&self->send);
	iov_free(&self->iov);
}

static inline void
batch_reset(Batch* self)
{
	self->list_count = 0;
	self->send_count = 0;
	buf_reset(&self->list);
	buf_reset(&self->send);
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

	if (! buf_empty(&gtr->send))
	{
		buf_write(&self->send, &gtr, sizeof(Gtr**));
		self->send_count++;
	}
}

hot static inline void
batch_send(Batch* self)
{
	auto bus = &runtime()->bus;
	for (auto it = 0; it < self->send_count; it++)
	{
		auto gtr = batch_at_send(self, it);
		auto pos = gtr->send.start;
		auto end = gtr->send.position;
		while (pos < end)
		{
			auto record = (Record*)pos;
			bus_add(bus, ACTION_SEND, &record->id, NULL,
			        record->size,
			        record);
			pos += record->size;
		}
	}
}

hot static inline void
batch_complete(Batch* self)
{
	// send
	if (self->send_count > 0)
		batch_send(self);

	// wakeup transactions
	for (auto it = 0; it < self->list_count; it++)
	{
		auto gtr = batch_at(self, it);
		event_signal(&gtr->commit);
	}
}
