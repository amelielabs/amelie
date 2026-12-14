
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
#include <amelie_copy.h>
#include <amelie_plan.h>
#include <amelie_compiler.h>

void
emit_log(Compiler* self, Ast* ast)
{
	AstLog* log = ast_log_of(ast);

	// expr
	int r = emit_expr(self, NULL, log->expr);
	op1(self, CREPORT, r);
	runpin(self, r);
}
