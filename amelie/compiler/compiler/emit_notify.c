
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
emit_notify(Compiler* self, Ast* ast)
{
	auto notify = ast_notify_of(ast);

	// push references (expressions used by the notify values)
	auto refs_count = emit_refs(self, &self->current->refs);

	intptr_t values = -1;
	if (notify->values)
		values = (intptr_t)notify->values;

	// rel
	auto data = &self->code_data->data;
	auto offset = buf_size(data);
	encode_str(data, &notify->db);
	encode_str(data, &notify->rel);

	// CNOTIFY
	op3(self, CNOTIFY, offset, values, refs_count);
	return -1;
}
