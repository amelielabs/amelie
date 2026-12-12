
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
parse_publish(Stmt* self)
{
	// PUBLISH channel.relation (expr, ...)
	// PUBLISH channel.relation expr
	// PUBLISH channel stmt
	//
	auto stmt = ast_publish_allocate(self->block);
	self->ast = &stmt->ast;

	// mark for rw
	access_set_publish(&self->parser->program->access);

	auto path = stmt_next(self);
	if (path->id == KNAME)
	{
		stmt->channel = path->string;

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

	// channel.rel
	Str channel;
	Str rel = path->string;
	str_init(&channel);
	str_split(&path->string, &channel, '.');

	str_advance(&rel, str_size(&channel) + 1);
	if (str_chr(&rel, '.'))
		stmt_error(self, path, "invalid target");

	stmt->channel = channel;
	stmt->rel     = rel;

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
