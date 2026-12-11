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

enum
{
	PERM_NONE     = 0,
	PERM_SYSTEM   = 1ul << 0,
	PERM_TOKEN    = 1ul << 1,
	PERM_DATABASE = 1ul << 2,
	PERM_TAG      = 1ul << 3,
	PERM_API      = 1ul << 4,
	PERM_SQL      = 1ul << 5,
	PERM_ALL      = PERM_SQL + PERM_API
};

int      permission_of(Str*, uint32_t*);
char*    permission_name_of(uint32_t);
uint32_t permission_next(uint32_t*);
uint32_t permission_validate(Str*, Str*, uint32_t, uint32_t);
