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

typedef struct Lock Lock;

struct Lock
{
	Resource* res;
	LockId    id;
	bool      waiting;
	Event     event;
	List      link;
};

static inline void
lock_init(Lock* self)
{
	self->res     = NULL;
	self->id      = LOCK_NONE;
	self->waiting = false;
	event_init(&self->event);
	list_init(&self->link);
}

always_inline static inline bool
lock_active(Lock* self)
{
	return self->id != LOCK_NONE;
}

hot static inline bool
lock_resolve(Lock* self)
{
	// validate lock against currently active locks
	auto set = self->res->lock_set;
	if (set[LOCK_EXCLUSIVE])
		return false;

	if (self->id == LOCK_EXCLUSIVE)
		return !set[LOCK_SHARED];

	// shared
	return true;
}

hot static inline void
lock(Lock* self, Resource* res, LockId id)
{
	assert(self->id == LOCK_NONE);
	if (unlikely(id == LOCK_NONE))
		return;

	auto event = &self->event;
	self->id  = id;
	self->res = res;

	// lock
	spinlock_lock(&res->lock);

	// always wait if there are waiters
	auto pass = !res->lock_wait_count && lock_resolve(self);
	if (likely(pass))
	{
		// success
		res->lock_set[id]++;
	} else
	{
		// add lock to the wait list
		self->waiting = true;
		list_append(&res->lock_wait, &self->link);
		res->lock_wait_count++;

		// set channel
		event_attach(event);
	}

	spinlock_unlock(&res->lock);

	// wait for the lock
	if (unlikely(! pass))
		event_wait(event, -1);
}

hot static inline void
unlock(Lock* self)
{
	if (!self || self->id == LOCK_NONE)
		return;

	auto res = self->res;
	spinlock_lock(&res->lock);

	// detach from the lock set
	res->lock_set[self->id]--;

	// batch wakeup non-conflicting waiters
	while (res->lock_wait_count > 0)
	{
		auto lock = container_of(list_first(&res->lock_wait), Lock, link);
		if (lock_resolve(lock))
		{
			res->lock_set[lock->id]++;
			res->lock_wait_count--;
			lock->waiting = false;
			list_unlink(&lock->link);
			event_signal(&lock->event);
			continue;
		}
		break;
	}

	spinlock_unlock(&res->lock);

	self->res = NULL;
	self->id  = LOCK_NONE;
}

hot static inline void
relock(Lock* self, LockId id)
{
	if (!lock_active(self) || self->id == id)
		return;
	auto res = self->res;
	unlock(self);
	lock(self, res, id);
}
