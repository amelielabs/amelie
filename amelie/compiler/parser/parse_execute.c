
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
parse_execute(Stmt* self, bool at)
{
	// EXECUTE [ON] db.relation (expr, ...)
	// EXECUTE [ON] db.relation expr
	// EXECUTE [ON] db stmt
	//
	// @db.relation (expr, ...)
	// @db.relation expr
	// @db stmt
	//
	auto stmt = ast_execute_allocate(self->block);
	self->ast = &stmt->ast;

	// mark for rw
	access_set_execute(&self->parser->program->access);

	// [ON]
	if (! at)
	{
		stmt_if(self, KON);
		stmt_if(self, '@');
	}

	auto path = stmt_next(self);
	if (path->id == KNAME)
	{
		stmt->db = path->string;

		// stmt [;]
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

		str_set(&stmt->sql, lex->start + path->pos_end,
		        end->pos_start - path->pos_end);
		str_shrink(&stmt->sql);
		if (str_empty(&stmt->sql))
			stmt_error(self, NULL, "invalid statement");
		return;
	}

	if (path->id != KNAME_COMPOUND)
		stmt_error(self, path, "invalid target");

	// db.name
	Str name_db;
	Str name = path->string;
	str_init(&name_db);
	str_split(&path->string, &name_db, '.');
	str_advance(&name, str_size(&name_db) + 1);
	if (str_chr(&name, '.'))
		stmt_error(self, path, "invalid target");

	stmt->db  = name_db;
	stmt->rel = name;

	// (args)
	if (stmt_if(self, '('))
	{
		stmt->values_with = true;
		for (;;)
		{
			auto ast = parse_expr(self, NULL);
			ast_list_add(&stmt->values,  ast);

			// ,
			if (! stmt_if(self, ','))
				break;
		}

		stmt_expect(self, ')');

	} else
	{
		auto ast = parse_expr(self, NULL);
		ast_list_add(&stmt->values,  ast);
	}
}
