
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

static void
explain_access(Access* self, Buf* buf)
{
	for (auto i = 0; i < self->count; i++)
	{
		auto record = access_at(self, i);

		// target
		buf_format(buf, "  •   {str} [", record->rel->name);

		// access
		auto     first = true;
		uint32_t mask  = record->access;
		while (mask > 0)
		{
			if (! first)
				buf_write(buf, ", ", 2);
			else
				first = false;
			if (mask & ACCESS_INSERT)
			{
				buf_write(buf, "insert", 6);
				mask &= ~ACCESS_INSERT;
				continue;
			}
			if (mask & ACCESS_UPDATE)
			{
				buf_write(buf, "update", 6);
				mask &= ~ACCESS_UPDATE;
				continue;
			}
			if (mask & ACCESS_DELETE)
			{
				buf_write(buf, "delete", 6);
				mask &= ~ACCESS_DELETE;
				continue;
			}
			if (mask & ACCESS_SELECT)
			{
				buf_write(buf, "select", 6);
				mask &= ~ACCESS_SELECT;
				continue;
			}
			if (mask & ACCESS_CALL)
			{
				buf_write(buf, "call", 4);
				mask &= ~ACCESS_CALL;
				continue;
			}
		}
		buf_write(buf, "]\n", 2);
	}
}

void
explain(Compiler* self, Program* program, Udf* udf, bool calls)
{
	auto buf = &self->explain;
	buf_write(buf, "\n", 1);

	// [function name]
	if (udf)
		buf_format(buf, "FUNCTION {str}\n\n", udf->rel.name);

	// main
	auto access = &program->access;
	buf_format(buf, "main\n");

	op_dump(program, &program->code, buf);

	// access
	if (! access_empty(access))
	{
		buf_format(buf, "\naccess\n");
		explain_access(access, buf);
	}

	// calls
	if (calls)
	{
		for (auto i = 0; i < access->count; i++)
		{
			auto record = access_at(access, i);
			if (record->rel->type == REL_UDF)
			{
				auto ref = udf_of(record->rel);
				auto ref_program = (Program*)ref->data;
				if (ref == udf)
					continue;
				explain(self, ref_program, ref, false);
			}
		}
	}
}
