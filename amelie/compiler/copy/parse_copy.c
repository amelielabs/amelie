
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

static void
copy_array(Parser* self, Columns* columns, Set* values, uint8_t** pos)
{
	auto row = set_reserve(values);

	// []
	auto column = columns_first(columns);

	// parse column values
	unpack_array(pos);
	while (! unpack_array_end(pos))
	{
		if (! column)
			error("columns count msimatch");

		auto column_value = &row[column->order];
		parse_value_data(self->local, column, column_value, pos);
		parse_value_validate(NULL, column, column_value, NULL);

		if (column_value->type == TYPE_NULL)
			parse_value_default(column, column_value);

		column = columns_next(columns, column);
	}
	if (column)
		error("columns count msimatch");
}

static void
copy_object(Parser* self, Columns* columns, Set* values, uint8_t** pos)
{
	auto row = set_reserve(values);

	auto buf = buf_create();
	defer_buf(buf);
	buf_reserve(buf, sizeof(bool) * columns->count);
	memset(buf->start, 0, sizeof(bool) * columns->count);

	auto match = (bool*)buf->start;
	auto match_count = 0;

	// {}
	unpack_obj(pos);
	while (! unpack_obj_end(pos))
	{
		Str name;
		unpack_str(pos, &name);

		// match column
		auto column = columns_find(columns, &name);
		if (! column)
			error("column '{str}': does not exists", &name);

		// ensure column is not redefined
		if (unlikely(match[column->order]))
			error("column '{str}': value is redefined", &name);
		match[column->order] = true;
		match_count++;

		// parse column value
		auto column_value = &row[column->order];
		parse_value_data(self->local, column, column_value, pos);
		parse_value_validate(NULL, column, column_value, NULL);

	}
	if (match_count == columns->count)
		return;

	// default value, write IDENTITY, DEFAULT
	list_foreach(&columns->list)
	{
		auto column = list_at(Column, link);
		if (match[column->order])
			continue;
		auto column_value = &row[column->order];
		parse_value_default(column, column_value);
		parse_value_validate(NULL, column, column_value, NULL);
	}
}

static void
copy_args(Parser* self, Columns* columns, Set* values, uint8_t* args)
{
	// {}
	auto pos = args;
	if (data_is_obj(pos))
		return copy_object(self, columns, values, &pos);

	// [{}, ...]
	// [[], ...]
	if (data_is_array(pos))
	{
		unpack_array(&pos);
		while (! unpack_array_end(&pos))
		{
			if (data_is_obj(pos))
				copy_object(self, columns, values, &pos);
			else
			if (data_is_array(pos))
				copy_array(self, columns, values, &pos);
			else
				error("copy: [{{}}, ...] or [[], ...] expected");
		}
		return;
	}

	// error
	error("copy: [{{}}, ...] or [[], ...] expected");
}

static void
copy_insert(Parser* self, Table* table, uint8_t* args)
{
	// create main namespace and the main block
	auto ns    = namespaces_add(&self->nss, NULL, NULL);
	auto block = blocks_add(&ns->blocks, NULL, NULL);

	// prepare insert stmt
	auto stmt = stmt_allocate(self, &self->lex, block);
	stmts_add(&block->stmts, stmt);
	stmt->id  = STMT_INSERT;
	stmt->ast = &ast_insert_allocate(block)->ast;
	stmt->is_return = true;

	// create insert target
	auto insert  = ast_insert_of(stmt->ast);
	stmt->ret = &insert->ret;

	auto columns = table_columns(table);
	auto target  = target_allocate();
	target->type       = TARGET_TABLE;
	target->ast        = stmt->ast;
	target->from_table = table;
	target->columns    = columns;
	str_set_str(&target->name, &table->config->name);
	from_add(&insert->from, target);

	// add table to the access list
	access_add(&self->program->access, &table->rel, ACCESS_INSERT);

	// prepare result set
	insert->values = set_cache_create(self->set_cache, &self->program->sets);
	set_prepare(insert->values, columns->count, 0, NULL);

	// parse and set values
	copy_args(self, columns, insert->values, args);
}

static void
copy_call(Parser* self, Udf* udf, uint8_t* args)
{
	// create main namespace and the main block
	auto ns    = namespaces_add(&self->nss, NULL, NULL);
	auto block = blocks_add(&ns->blocks, NULL, NULL);

	// prepare call stmt
	auto stmt = stmt_allocate(self, &self->lex, block);
	stmts_add(&block->stmts, stmt);
	stmt->id  = STMT_CALL;
	stmt->ast = &ast_call_allocate()->ast;
	stmt->is_return = true;

	auto call = ast_call_of(stmt->ast);
	stmt->ret = &call->ret;

	// prepare arguments
	call->udf  = udf;
	call->args = set_cache_create(self->set_cache, &self->program->sets);
	set_prepare(call->args, udf->config->args.count, 0, NULL);

	// {} by default
	uint8_t args_empty[2] = {DATA_OBJ, DATA_OBJ_END};
	if (! args)
		args = args_empty;

	// parse arguments
	copy_args(self, &udf->config->args, call->args, args);

	// ensure not a batch execution
	if (call->args->count_rows > 1)
		error("batch function execution is not support");

	// set returning column
	if (udf->config->type != TYPE_NULL)
	{
		auto column = column_allocate();
		column_set_name(column, &udf->config->name);
		column_set_type(column, udf->config->type, -1);
		columns_add(&call->ret.columns, column);
	}
}

void
parse_copy(Parser* self, Program* program,
           Str*    rel,
           Str*    content_type,
           Str*    content)
{
	// csv
	if (str_is(content_type, "text/csv", 8))
		return parse_copy_csv(self, program, rel, content);

	// application/json
	assert(str_empty(content_type));

	self->program = program;

	// find relation
	auto ref = catalog_find(&self->db->catalog, REL_UNDEF, rel, true);

	// only function call have empty content
	if (str_empty(content) && ref->type != REL_UDF)
		error("relation {str} is not a function", ref->name);

	auto args = str_u8(content);
	switch (ref->type) {
	case REL_TABLE:
	{
		auto table = table_of(ref);
		copy_insert(self, table, args);
		break;
	}
	case REL_UDF:
	{
		auto udf = udf_of(ref);
		copy_call(self, udf, args);
		break;
	}
	default:
	{
		error("relation '{str}': unsupported relation", rel);
		break;
	}
	}
}
