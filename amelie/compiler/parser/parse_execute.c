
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
	//
	// @db.relation (expr, ...)
	// @db.relation expr
	//
	auto stmt = ast_execute_allocate(self->block);
	self->ast = &stmt->ast;

	// [ON]
	if (! at)
		stmt_if(self, KON);

	// db.name
	auto path = stmt_expect(self, KNAME_COMPOUND);
	Str name_db;
	Str name = path->string;
	str_init(&name_db);
	str_split(&path->string, &name_db, '.');
	str_advance(&name, str_size(&name_db) + 1);
	if (str_chr(&name, '.'))
		stmt_error(self, path, "invalid target");

	stmt->db  = name_db;
	stmt->rel = name;

	// mark for rw
	access_set_execute(&self->parser->program->access);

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
