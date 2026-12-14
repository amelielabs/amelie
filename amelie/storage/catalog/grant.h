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

void db_grant_of(Catalog*, Tr*, Db*, Str*, bool, uint32_t);
void db_grant_rename_of(Catalog*, Tr*, Db*, Str*, Str*);
bool db_grant(Catalog*, Tr*, Str*, Str*, bool, uint32_t, bool);
void db_grant_validate(Catalog*, Tr*, Str*, Grants*);
