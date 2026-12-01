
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

	// push references (expressions used by the values)
	auto refs_count = emit_refs(self, &self->current->refs);

	intptr_t values = -1;
	if (execute->values)
		values = (intptr_t)execute->values;

	// rel
	auto data = &self->code_data->data;
	auto offset = buf_size(data);
	encode_str(data, &execute->db);
	encode_str(data, &execute->rel);

	// CEXECUTE
	op3(self, CEXECUTE, offset, values, refs_count);
	return -1;
}
