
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
#include <amelie_heap>
#include <amelie_transaction.h>
#include <amelie_part.h>
#include <amelie_catalog.h>
#include <amelie_wal.h>
#include <amelie_storage.h>

static void
service_sync_job(intptr_t* argv)
{
	auto service = (Service*)argv[0];
	auto id      = (uint64_t)argv[1];
	auto close   = (bool)argv[2];
	auto file = wal_find(&service->storage->wal, id, false);
	if (! file)
		return;
	defer(wal_file_unpin_defer, file);
	wal_file_sync(file);
	if (close)
		wal_file_close(file);
}

static void
service_sync(Service* self, uint64_t id, bool close)
{
	run(service_sync_job, 3, self, id, close);
}

static void
service_main(void* arg)
{
	Service* self = arg;
	coroutine_set_name(am_self(), "service");
	coroutine_set_cancel_log(am_self(), false);
	uint64_t lsn_last = 0;
	for (;;)
	{
		coroutine_sleep(self->interval_us);

		auto flags = atomic_u32_of(&self->flags);
		if (flags)
		{
			// sync previous wal file
			if (flags & WAL_SYNC_CLOSE)
				service_sync(self, UINT64_MAX - 1, true);

			// sync new wal file
			if (flags & WAL_SYNC)
			{
				lsn_last = state_lsn();
				service_sync(self, UINT64_MAX, false);
			}

			service_unset(self, flags);
			if (flags & WAL_SYNC)
				continue;
		}

		// sync current file (periodic)
		auto lsn = state_lsn();
		if (lsn != lsn_last)
		{
			service_sync(self, UINT64_MAX, false);
			lsn_last = lsn;
		}
	}
}

void
service_init(Service* self, Storage* storage)
{
	self->flags        =  0;
	self->interval_us  =  0;
	self->coroutine_id = -1;
	self->storage      = storage;
	msg_init(&self->checkpoint, MSG_CHECKPOINT);
}

void
service_start(Service* self)
{
	if (! config()->wal_sync_bg)
		return;

	// prepare periodic interval
	Interval interval;
	interval_init(&interval);
	interval_set(&interval, &config()->wal_sync_interval);
	if (interval_empty(&interval))
		return;
	if (interval.m > 0 || interval.d > 0)
		error("wal: sync interval cannot include day or month");

	// start periodic fsync notification
	self->interval_us = interval.us / 1000;
	if (self->interval_us != 0)
		self->coroutine_id = coroutine_create(service_main, self);
}

void
service_stop(Service* self)
{
	if (self->coroutine_id != -1)
	{
		coroutine_kill(self->coroutine_id);
		self->coroutine_id = -1;
		coroutine_sleep(0);
	}
}

void
service_checkpoint(Service* self)
{
	// take system exclusive lock
	Lock lock_system;
	lock_init(&lock_system);
	lock(&lock_system, &runtime()->system, LOCK_EXCLUSIVE);

	// take storage shared lock
	Lock lock_storage;
	lock_init(&lock_storage);
	lock(&lock_storage, &runtime()->storage, LOCK_SHARED);

	error_catch (
		storage_checkpoint(self->storage)
	);

	unlock(&lock_system);
	unlock(&lock_storage);

	// done
	service_unset(self, WAL_CHECKPOINT);
}
