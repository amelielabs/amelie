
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
service_main(void* arg)
{
	Service* self = arg;
	coroutine_set_name(am_self(), "service");
	coroutine_set_cancel_log(am_self(), false);
	uint64_t lsn_last = 0;
	for (;;)
	{
		coroutine_sleep(self->interval_us);
		auto lsn = state_lsn();
		if (lsn == lsn_last)
			continue;
		storage_sync(self->storage, UINT64_MAX, false);
		lsn_last = lsn;
	}
}

void
service_init(Service* self, Storage* storage)
{
	self->interval_us  =  0;
	self->coroutine_id = -1;
	self->storage      = storage;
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
