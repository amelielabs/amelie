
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
emit_deploy(Compiler* self, Ast* ast)
{
	auto deploy = ast_deploy_of(ast);

	// data
	auto data = &self->code_data->data;
	auto offset = buf_size(data);
	encode_str(data, &deploy->db);
	encode_str(data, &deploy->stmt);

	// CDEPLOY
	op1(self, CDEPLOY, offset);
	return -1;
}
