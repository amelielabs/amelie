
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

hot int
emit_execute(Compiler* self, Ast* ast)
{
	auto execute = ast_execute_of(ast);

	// push values
	auto ref = execute->values.list;
	while (ref)
	{
		emit_push(self, &execute->from, ref->ast);
		ref = ref->next;
	}

	// data
	auto data = &self->code_data->data;
	auto offset = buf_size(data);
	encode_str(data, &execute->db);
	encode_str(data, &execute->rel);
	encode_str(data, &execute->sql);

	// CEXECUTE
	op3(self, CEXECUTE, offset, execute->values.count, execute->values_with);
	return -1;
}
