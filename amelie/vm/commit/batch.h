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
	Buf publish;
	int publish_count;
	Iov iov;
};

static inline Gtr*
batch_at(Batch* self, int order)
{
	return ((Gtr**)self->list.start)[order];
}

static inline Gtr*
batch_at_publish(Batch* self, int order)
{
	return ((Gtr**)self->publish.start)[order];
}

static inline void
batch_init(Batch* self)
{
	self->list_count = 0;
	self->publish_count = 0;
	buf_init(&self->list);
	buf_init(&self->publish);
	iov_init(&self->iov);
}

static inline void
batch_free(Batch* self)
{
	buf_free(&self->list);
	buf_free(&self->publish);
	iov_free(&self->iov);
}

static inline void
batch_reset(Batch* self)
{
	self->list_count = 0;
	self->publish_count = 0;
	buf_reset(&self->list);
	buf_reset(&self->publish);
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

	if (! buf_empty(&gtr->publish))
	{
		buf_write(&self->publish, &gtr, sizeof(Gtr**));
		self->publish_count++;
	}
}

hot static inline void
batch_publish(Batch* self, Service* service)
{
	for (auto it = 0; it < self->publish_count; it++)
	{
		auto gtr = batch_at_publish(self, it);
		auto pos = gtr->publish.start;
		auto end = gtr->publish.position;
		while (pos < end)
		{
			auto record = (Record*)pos;
			service_add(service, ACTION_PUBLISH, &record->id, NULL,
			            record->size,
			            record);
			pos += record->size;
		}
	}
}

hot static inline void
batch_complete(Batch* self, Service* service)
{
	// publish
	if (self->publish_count > 0)
		batch_publish(self, service);

	// wakeup transactions
	for (auto it = 0; it < self->list_count; it++)
	{
		auto gtr = batch_at(self, it);
		event_signal(&gtr->on_commit);
	}
}
