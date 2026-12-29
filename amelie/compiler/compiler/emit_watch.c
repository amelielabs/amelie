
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
emit_watch(Compiler* self, Ast* ast)
{
	AstWatch* watch = ast_watch_of(ast);

	// WATCH PUBLISH
	if (! watch->expr)
	{
		op0(self, CSYNC);
		return;
	}

	// WATCH expr

	// _start
	int _start = op_pos(self);

	// expr
	int rexpr = emit_expr(self, NULL, watch->expr);

	// jtr _end
	int true_jmp = op_pos(self);
	op2(self, CJTR, 0 /* _end */, rexpr);
	runpin(self, rexpr);

#if 0
	// find sleep()
	Str name;
	str_set(&name, "sleep", 5);
	auto func = functions_find(share()->functions, &name);
	assert(func);

	// call sleep()
	int r = op2pin(self, CINT, TYPE_INT, 333);
	op1(self, CPUSH, r);
	runpin(self, r);

	// CALL
	r = op4pin(self, CCALL, func->type, (intptr_t)func, 1, -1);
#endif

	// quota
	op0(self, CQUOTA);

	// jmp _start
	op1(self, CJMP, _start);

	// _end
	int _end = op_pos(self);
	op_at(self, true_jmp)->a = _end;

	// nop
	op0(self, CNOP);
}
