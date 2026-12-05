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

typedef struct Bus Bus;

struct Bus
{
	Spinlock    lock;
	BusPage*    current;
	BusPage*    list;
	int         list_count;
	uint64_t    id;
	List        subs;
	int         subs_count;
	Subscriber* waiters;
	atomic_u64  errors;
};

void bus_init(Bus*);
void bus_free(Bus*);
void bus_attach(Bus*, Subscriber*);
void bus_detach(Bus*, Subscriber*);
void bus_add(Bus*, ActionType, Uuid*, Complete*, uint32_t, void*);
Action*
bus_next(Bus*, Subscriber*);

static inline void
bus_error(Bus* self)
{
	atomic_u64_inc(&self->errors);
}

static inline void
bus_sync(Bus* self)
{
	Complete co;
	complete_init(&co, self->subs_count, NULL);
	bus_add(self, ACTION_SYNC, NULL, &co, 0, NULL);
	complete_wait(&co);
}

static inline void
bus_checkpoint(Bus* self, Uuid* id, uint64_t* lsn)
{
	bus_add(self, ACTION_CHECKPOINT, id, NULL, sizeof(uint64_t**), &lsn);
	bus_sync(self);
}
