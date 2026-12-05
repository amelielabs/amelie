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

typedef struct Service Service;
typedef struct Storage Storage;

struct Service
{
	atomic_u32 flags;
	int        interval_us;
	int64_t    coroutine_id;
	Msg        checkpoint;
	Storage*   storage;
};

void service_init(Service*, Storage*);
void service_start(Service*);
void service_stop(Service*);
void service_checkpoint(Service*);

static inline uint32_t
service_set(Service* self, uint32_t flags)
{
	return atomic_u32_or(&self->flags, flags);
}

static inline void
service_unset(Service* self, uint32_t flags)
{
	atomic_u32_and(&self->flags, ~flags);
}

static inline void
service_request(Service* self, uint32_t flags)
{
	if (flags)
	{
		auto prev = service_set(self, flags);
		if ((flags & WAL_CHECKPOINT) && !(prev & WAL_CHECKPOINT))
			task_send(&runtime()->task, &self->checkpoint);
	}
}
