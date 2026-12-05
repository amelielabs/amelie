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

void     storage_checkpoint(Storage*);
uint64_t storage_checkpoint_db(Storage*, Db*);
void     storage_checkpoint_catalog(Storage*);
