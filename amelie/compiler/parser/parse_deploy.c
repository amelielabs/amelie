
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
parse_deploy(Stmt* self)
{
	// DEPLOY [ON db] stmt
	auto stmt = ast_deploy_allocate(self->block);
	self->ast = &stmt->ast;

	// mark for rw
	access_set_deploy(&self->parser->program->access);

	// [ON]
	if (stmt_if(self, KON))
	{
		auto name = stmt_expect(self, KNAME);
		stmt->db = name->string;
	}

	// stmt [;]
	auto first = stmt_next(self);
	stmt_push(self, first);

	Ast* end = NULL;
	for (;;)
	{
		auto ast = stmt_next(self);
		if (ast->id == ';' || ast->id == KEOF)
		{
			end = ast;
			break;
		}
	}

	auto lex = self->lex;
	if (end->id == KEOF)
		end->pos_start = (lex->end - lex->start);

	str_set(&stmt->stmt, lex->start + first->pos_start,
			end->pos_start - first->pos_start);
	str_shrink(&stmt->stmt);
	if (str_empty(&stmt->stmt))
		stmt_error(self, NULL, "invalid statement");
}
