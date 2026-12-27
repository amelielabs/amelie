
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

enum
{
	SCHEMA_DB,
	SCHEMA_TABLE,
	SCHEMA_UDF
};

static Rel*
storage_ddl_execute(Catalog* self, Tr* tr, int type, uint8_t** pos)
{
	Rel* rel;
	switch (type) {
	case SCHEMA_DB:
	{
		auto config = db_config_read(pos);
		defer(db_config_free, config);

		db_create(self, tr, config, false);
		rel = catalog_find(self, REL_DB, &config->name, true);
		break;
	}
	case SCHEMA_TABLE:
	{
		auto config = table_config_read(pos);
		defer(table_config_free, config);

		table_create(self, tr, config, false);
		rel = catalog_find(self, REL_TABLE, &config->name, true);
		break;
	}
	case SCHEMA_UDF:
	{
		auto config = udf_config_read(pos);
		defer(udf_config_free, config);

		udf_create(self, tr, config, false);
		rel = catalog_find(self, REL_UDF, &config->name, true);
		break;
	}
	}
	return rel;
}

static Rel*
storage_ddl(Catalog* self, int type, Db* db, uint8_t** pos)
{
	Tr tr;
	tr_init(&tr);
	defer(tr_free, &tr);
	tr_set_db(&tr, &db->rel);

	Rel* rel;
	auto on_error = error_catch (
		rel = storage_ddl_execute(self, &tr, type, pos)
	);
	if (on_error)
	{
		tr_abort(&tr);
		rethrow();
	}

	tr_commit(&tr);
	return rel;
}

void
storage_schema_read(Storage* self, Track* track, uint8_t** pos)
{
	// {lsn, db, tables, functions}
	int64_t  lsn;
	uint8_t* pos_db        = NULL;
	uint8_t* pos_tables    = NULL;
	uint8_t* pos_functions = NULL;
	Decode obj[] =
	{
		{ DECODE_INT,   "lsn",       &lsn           },
		{ DECODE_OBJ,   "db",        &pos_db        },
		{ DECODE_ARRAY, "tables",    &pos_tables    },
		{ DECODE_ARRAY, "functions", &pos_functions },
		{ 0,             NULL,        NULL          },
	};
	decode_obj(obj, "schema", pos);

	// amelie
	Str str;
	str_set(&str, "amelie", 6);
	auto amelie = catalog_find_db(&self->catalog, &str, true);

	// create database
	auto rel = storage_ddl(&self->catalog, SCHEMA_DB, amelie, &pos_db);
	auto db  = db_of(rel);

	// set database checkpoint
	db->checkpoint = lsn;

	// create tables
	auto at = pos_tables;
	unpack_array(&at);
	while (! unpack_array_end(&at))
	{
		rel = storage_ddl(&db->catalog, SCHEMA_TABLE, amelie, &at);

		// track heap pages
		auto table = table_of(rel);
		auto part  = table->part;
		track_add(track, &part->heap->pages);

		// track each flat pages
		auto pos = (Flat**)part->flats.list.start;
		auto end = (Flat**)part->flats.list.position;
		for (; pos < end; pos++)
			track_add(track, &(*pos)->pages);
	}

	// create functions
	at = pos_functions;
	unpack_array(&at);
	while (! unpack_array_end(&at))
		storage_ddl(&db->catalog, SCHEMA_UDF, amelie, &at);
}

void
storage_schema_open(Storage* self, Track* track)
{
	// read file
	auto buf = file_import("{s}/storage/{u64}", state_directory(),
	                       self->archive.checkpoint->id);
	defer_buf(buf);

	// [{}, ...]
	auto pos = buf->start;
	unpack_array(&pos);
	while (! unpack_array_end(&pos))
		storage_schema_read(self, track, &pos);
}

void
storage_schema_write(Storage* self, Db* db, uint64_t lsn, Buf* buf)
{
	unused(self);

	// {lsn, db, tables, functions}
	encode_obj(buf);

	// lsn
	encode_raw(buf, "lsn", 3);
	encode_int(buf, lsn);

	// db
	encode_raw(buf, "db", 2);
	db_config_write(db->config, buf, 0);

	// tables
	encode_raw(buf, "tables", 6);
	list_foreach(&db->catalog.rels.list)
	{
		auto rel = list_at(Rel, link);
		if (rel->type != REL_TABLE)
			continue;
		auto table = table_of(rel);
		table_config_write(table->config, buf, 0);
	}

	// functions
	encode_raw(buf, "functions", 9);
	list_foreach(&db->catalog.rels.list)
	{
		auto rel = list_at(Rel, link);
		if (rel->type != REL_UDF)
			continue;
		auto udf = udf_of(rel);
		udf_config_write(udf->config, buf, 0);
	}

	encode_obj_end(buf);
}
