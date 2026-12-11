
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

typedef struct Permission Permission;

struct Permission
{
	uint32_t id;
	char*    name;
	int      name_size;
};

static Permission perms[] =
{
	{ PERM_NONE,     "none",     4 },
	{ PERM_SYSTEM,   "system",   6 },
	{ PERM_TOKEN,    "token",    5 },
	{ PERM_DATABASE, "database", 8 },
	{ PERM_TAG,      "tag"     , 3 },
	{ PERM_API,      "api",      3 },
	{ PERM_SQL,      "sql",      3 },
	{ PERM_ALL,      "all",      3 }
};

int
permission_of(Str* name, uint32_t* id)
{
	*id = PERM_NONE;
	auto perm = &perms[0];
	for (;; perm++)
	{
		if (str_is_case(name, perm->name, perm->name_size))
		{
			*id = perm->id;
			return 0;
		}
		if (perm->id == PERM_ALL)
			break;
	}
	return -1;
}

char*
permission_name_of(uint32_t id)
{
	if (! id)
		return perms[0].name;
	auto at = __builtin_ffsl(id);
	return perms[at].name;
}

uint32_t
permission_next(uint32_t* permissions)
{
	if (! *permissions)
		return PERM_NONE;
	if (*permissions == PERM_ALL)
	{
		*permissions = 0;
		return PERM_ALL;
	}
	auto next_bit = __builtin_ffsl(*permissions) - 1;
	auto next = 1u << next_bit;
	*permissions &= ~next;
	return next;
}
