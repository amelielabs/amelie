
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
parse_watch(Stmt* self)
{
	// WATCH SYNC | expr
	auto stmt = ast_watch_allocate();
	self->ast = &stmt->ast;

	// [SYNC]
	auto name = stmt_if(self, KNAME);
	if (name)
	{
		if (str_is_case(&name->string, "sync",  4))
			return;
		stmt_push(self, name);
	}

	stmt->expr = parse_expr(self, NULL);
}
