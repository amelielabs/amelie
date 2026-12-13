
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
#include <amelie_storage>
#include <amelie_repl>
#include <amelie_vm>
#include <amelie_parser.h>

void
parse_token_create(Stmt* self)
{
	// CREATE TOKEN [ADMIN] GRANT perm, ... ON name
	// [EXPIRE interval]
	auto stmt = ast_token_create_allocate();
	self->ast = &stmt->ast;
	self->ret = &stmt->ret;

	// [ADMIN]
	if (stmt_if(self, KADMIN))
		grants_set_admin(&stmt->grants, true);

	// set options
	for (;;)
	{
		// name value
		auto name = stmt_next_shadow(self);
		if (name->id != KNAME)
		{
			stmt_push(self, name);
			break;
		}

		// GRANT perm, ...
		if (str_is_case(&name->string, "grant", 5))
		{
			// permissions
			uint32_t perms = 0;
			for (;;)
			{
				// name
				auto name = stmt_next_shadow(self);
				if (name->id != KNAME)
					stmt_error(self, name, "name expected");

				uint32_t id = 0;
				if (permission_of(&name->string, &id) == -1)
					stmt_error(self, name, "unknown permission name");
				perms |= id;

				// ,
				if (! stmt_if(self, ','))
					break;
			}

			// ON
			stmt_expect(self, KON);

			// name
			name = stmt_expect(self, KNAME);
			auto db = catalog_find_db(&share()->storage->catalog, &name->string, false);
			if (! db)
				stmt_error(self, name, "database not exists");

			grants_add(&stmt->grants, &db->config->id, perms);
			continue;
		}

		// EXPIRE interval
		if (str_is_case(&name->string, "expire", 6))
		{
			// value
			stmt->expire = stmt_expect(self, KSTRING);
			continue;
		}
	}

	// set returning column
	auto column = column_allocate();
	Str str;
	str_set(&str, "token", 5);
	column_set_name(column, &str);
	column_set_type(column, TYPE_JSON, -1);
	columns_add(&stmt->ret.columns, column);
}
