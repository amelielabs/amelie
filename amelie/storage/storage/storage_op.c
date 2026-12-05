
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
#include <amelie_server>
#include <amelie_heap>
#include <amelie_transaction.h>
#include <amelie_part.h>
#include <amelie_catalog.h>
#include <amelie_service.h>
#include <amelie_wal.h>
#include <amelie_storage.h>

static void
storage_sync_job(intptr_t* argv)
{
	auto storage = (Storage*)argv[0];
	auto id      = argv[1];
	auto close   = argv[2];
	auto file = wal_find(&storage->wal, id, false);
	if (! file)
		return;
	defer(wal_file_unpin_defer, file);
	wal_file_sync(file);
	if (close)
		wal_file_close(file);
}

void
storage_sync(Storage* self, uint64_t id, bool close)
{
	run(storage_sync_job, 3, self, id, close);
}

hot void
storage_write(Storage* self, struct iovec* iov, int iov_count)
{
	WalContext context =
	{
		.recover    = false,
		.iov        = iov,
		.iov_count  = iov_count,
		.lsn        = 0,
		.sync_close = 0,
		.sync       = 0,
		.checkpoint = false
	};
	wal_write(&self->wal, &context);

	// todo:
#if 0
	// schedule sync and checkpoint service
	auto service = &self->service;
	if (unlikely(context.sync_close))
		service_schedule(service, ACTION_SYNC_CLOSE, context.sync_close);

	if (unlikely(context.sync))
		service_schedule(service, ACTION_SYNC, context.sync);

	if (unlikely(context.checkpoint))
		service_schedule(service, ACTION_CHECKPOINT, 0);
#endif
}

void
storage_write_recover(Storage* self, struct iovec* iov, int iov_count, uint64_t lsn)
{
	WalContext context =
	{
		.recover    = true,
		.iov        = iov,
		.iov_count  = iov_count,
		.lsn        = lsn,
		.sync_close = 0,
		.sync       = 0,
		.checkpoint = false
	};
	wal_write(&self->wal, &context);

	// todo:
		// schedule sync and checkpoint service
}
