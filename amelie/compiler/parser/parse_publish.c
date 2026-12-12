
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
	// PUBLISH [CHILDREN] [db.]relation (expr, ...)
	// PUBLISH [CHILDREN] [db.]relation expr
	//
	auto stmt = ast_publish_allocate(self->block);
	self->ast = &stmt->ast;

	// mark for rw
	access_set_publish(&self->parser->program->access);

	// [CHILDREN]
	stmt->children = stmt_if(self, KCHILDREN) != NULL;

	// [db.]rel
	auto path = stmt_next(self);
	if (path->id == KNAME)
	{
		// rel
		stmt->rel = path->string;
	} else
	if (path->id == KNAME_COMPOUND)
	{
		if (stmt->children)
			stmt_error(self, path, "CHILDREN cannot be used like this");

		// db.rel
		Str db;
		Str rel = path->string;
		str_init(&db);
		str_split(&path->string, &db, '.');
		str_advance(&rel, str_size(&db) + 1);
		if (str_chr(&rel, '.'))
			stmt_error(self, path, "invalid target");
		stmt->db  = db;
		stmt->rel = rel;
	} else {
		stmt_error(self, path, "invalid target");
	}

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
