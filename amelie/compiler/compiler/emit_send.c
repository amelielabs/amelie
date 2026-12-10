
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
emit_send(Compiler* self, Ast* ast)
{
	auto send = ast_send_of(ast);

	// push values
	auto ref = send->values.list;
	while (ref)
	{
		emit_push(self, &send->from, ref->ast);
		ref = ref->next;
	}

	// data
	auto data = &self->code_data->data;
	auto offset = buf_size(data);
	encode_str(data, &send->db);
	encode_str(data, &send->rel);
	encode_str(data, &send->sql);

	// CSEND
	op3(self, CSEND, offset, send->values.count, send->values_with);
	return -1;
}
