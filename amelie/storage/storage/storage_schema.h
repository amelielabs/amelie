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

void storage_schema_open(Storage*, Track*);
void storage_schema_write(Storage*, Db*, uint64_t, Buf*);
