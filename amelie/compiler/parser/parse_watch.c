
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
	// WATCH EXECUTE | expr
	auto stmt = ast_watch_allocate();
	self->ast = &stmt->ast;

	if (stmt_if(self, KEXECUTE))
		return;

	stmt->expr = parse_expr(self, NULL);
}
