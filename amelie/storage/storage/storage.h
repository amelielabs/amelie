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

typedef struct Storage Storage;

struct Storage
{
	Catalog  catalog;
	Wal      wal;
	Service  service;
	Archive  archive;
	Columns  publish;
};

void storage_init(Storage*, CatalogIf*, void*);
void storage_free(Storage*);
void storage_start(Storage*, bool);
void storage_stop(Storage*);
void storage_state(Storage*, Buf*);
void storage_write(Storage*, struct iovec*, int);
void storage_write_recover(Storage*, struct iovec*, int, uint64_t);
