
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

void
storage_init(Storage*   self,
             CatalogIf* iface,
             void*      iface_arg)
{
	catalog_init(&self->catalog, iface, iface_arg, NULL);
	wal_init(&self->wal);
	service_init(&self->service, self);
	archive_init(&self->archive);
	columns_init(&self->publish);
}

void
storage_free(Storage* self)
{
	catalog_free(&self->catalog);
	archive_free(&self->archive);
	columns_free(&self->publish);
	wal_free(&self->wal);
}

static Db*
storage_bootstrap(Storage* self)
{
	Tr tr;
	tr_init(&tr);
	defer(tr_free, &tr);

	// create db
	auto config = db_config_allocate();
	defer(db_config_free, config);

	Str name;
	str_init(&name);
	str_set_cstr(&name, "amelie");
	db_config_set_name(config, &name);
	db_create(&self->catalog, &tr, config, false);

	// commit
	tr_commit(&tr);
	return catalog_find_db(&self->catalog, &name, true);
}

void
storage_start(Storage* self, bool bootstrap)
{
	state_lsn_set(1);

	// prepare columns for publish command
	auto columns = &self->publish;
	columns_init(columns);

	// data
	auto column = column_allocate();
	Str name;
	str_set(&name, "data", 4);
	column_set_name(column, &name);
	column_set_type(column, TYPE_JSON, 0);
	columns_add(columns, column);

	// open wal files and maybe truncate wal files according
	// to the wal_truncate option
	wal_open(&self->wal);

	if (bootstrap)
	{
		// create system db
		storage_bootstrap(self);

		// create initial checkpoint
		storage_checkpoint(self);
		return;
	}

	// read and restore databases
	storage_open(self);
}

void
storage_stop(Storage* self)
{
	// stop service
	service_stop(&self->service);

	// stop wal
	wal_close(&self->wal);
}

void
storage_state(Storage* self, Buf* buf)
{
	unused(self);

	// {}
	encode_obj(buf);

	// version
	encode_raw(buf, "version", 7);
	encode_str(buf, &config()->version);

	// directory
	encode_raw(buf, "directory", 9);
	encode_str(buf, &state()->directory);

	// uuid
	encode_raw(buf, "uuid", 4);
	encode_uuid(buf, &config()->uuid);

	// compute
	encode_raw(buf, "compute", 7);
	encode_int(buf, config()->compute);

	// lsn
	encode_raw(buf, "lsn", 3);
	encode_int(buf, state_lsn());

	encode_obj_end(buf);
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
		.flags      = 0
	};
	wal_write(&self->wal, &context);

	// schedule sync and checkpoint
	service_request(&self->service, context.flags);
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
		.flags      = 0
	};
	wal_write(&self->wal, &context);

	// schedule sync and checkpoint
	service_request(&self->service, context.flags);
}
