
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
parse_grant(Stmt* self, bool grant)
{
	// GRANT  perm, ... [ON name] TO name
	// REVOKE perm, ... [ON name] FROM name
	auto stmt = ast_grant_allocate();
	self->ast = &stmt->ast;

	// grant or revoke
	stmt->grant = grant;

	// permissions
	for (;;)
	{
		// name
		auto name = stmt_next_shadow(self);
		if (name->id != KNAME)
			stmt_error(self, name, "name expected");

		uint32_t id = 0;
		if (permission_of(&name->string, &id) == -1)
			stmt_error(self, name, "unknown permission name");
		stmt->perms |= id;

		// ,
		if (! stmt_if(self, ','))
			break;
	}

	// [ON]
	if (stmt_if(self, KON))
	{
		// relation
		auto name = stmt_expect(self, KNAME);			
		stmt->on = name->string;
	}

	// TO | FROM
	if (grant)
		stmt_expect(self, KTO);
	else
		stmt_expect(self, KFROM);

	// name
	auto name = stmt_expect(self, KNAME);
	stmt->to = name->string;
}

void
parse_grant_inline(Stmt* self, Grants* grants)
{
	// GRANT perm, ... TO name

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

	// [TO name]
	if (stmt_if(self, KTO))
	{
		// name
		auto name = stmt_expect(self, KNAME);
		grants_add(grants, &name->string, perms);
		return;
	}

	// self
	auto first = grants_first(grants);
	first->permissions |= perms;
}
