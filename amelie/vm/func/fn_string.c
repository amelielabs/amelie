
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
#include <amelie_value.h>
#include <amelie_set.h>
#include <amelie_output.h>
#include <amelie_commit.h>
#include <amelie_func.h>

hot static void
fn_length(Call* self)
{
	auto arg = &self->argv[0];
	call_expect(self, 1);
	if (unlikely(arg->type == TYPE_NULL))
	{
		value_set_null(self->result);
		return;
	}
	int64_t rc = 0;
	switch (arg->type) {
	case TYPE_STRING:
		rc = utf8_strlen(&arg->string);
		break;
	case TYPE_JSON:
		if (data_is_array(arg->json))
			rc = data_array_size(arg->json);
		else
		if (data_is_obj(arg->json))
			rc = data_obj_size(arg->json);
		else
		if (data_is_str(arg->json))
		{
			uint8_t* pos = arg->json;
			Str str;
			unpack_str(&pos, &str);
			rc = utf8_strlen(&str);
		} else
			call_error_at(self, 0, "unsupported json value");
		break;
	case TYPE_VECTOR:
		rc = arg->vector_dim;
		break;
	default:
		call_unsupported(self, 0);
		break;
	}
	value_set_int(self->result, rc);
}

hot static void
fn_octet_length(Call* self)
{
	auto arg = &self->argv[0];
	call_expect(self, 1);
	if (unlikely(arg->type == TYPE_NULL))
	{
		value_set_null(self->result);
		return;
	}
	int64_t rc = 0;
	switch (arg->type) {
	case TYPE_STRING:
		rc = str_size(&arg->string);
		break;
	case TYPE_JSON:
		rc = arg->json_size;
		break;
	case TYPE_VECTOR:
		rc = vector_size(arg->vector_dim);
		break;
	default:
		call_unsupported(self, 0);
		break;
	}
	value_set_int(self->result, rc);
}

static void
fn_concat(Call* self)
{
	auto buf = buf_create();
	errdefer_buf(buf);

	auto argv = self->argv;
	for (int i = 0; i < self->argc; i++)
	{
		if (argv[i].type == TYPE_NULL)
			continue;
		if (argv[i].type != TYPE_STRING)
			call_error_at(self, i, "string expected");
		buf_write_str(buf, &argv[i].string);
	}

	Str string;
	buf_str(buf, &string);
	value_set_string(self->result, &string, buf);
}

static void
fn_lower(Call* self)
{
	auto arg = &self->argv[0];
	call_expect(self, 1);
	if (unlikely(arg->type == TYPE_NULL))
	{
		value_set_null(self->result);
		return;
	}
	call_arg(self, 0, TYPE_STRING);

	auto buf = buf_create();
	buf_reserve(buf, str_size(&arg->string));

	auto pos = arg->string.pos;
	auto end = arg->string.end;
	while (pos < end)
	{
		auto pos_size = utf8_sizeof(*pos);
		if (unlikely(pos_size == -1))
			call_error_at(self, 0, "invlid string");

		if (pos_size == 1)
		{
			uint8_t chr = tolower(*pos);
			buf_append_u8(buf, chr);
		} else {
			buf_append(buf, pos, pos_size);
		}
		pos += pos_size;
	}

	Str string;
	buf_str(buf, &string);
	value_set_string(self->result, &string, buf);
}

static void
fn_upper(Call* self)
{
	auto arg = &self->argv[0];
	call_expect(self, 1);
	if (unlikely(arg->type == TYPE_NULL))
	{
		value_set_null(self->result);
		return;
	}
	call_arg(self, 0, TYPE_STRING);

	auto buf = buf_create();
	buf_reserve(buf, str_size(&arg->string));

	auto pos = arg->string.pos;
	auto end = arg->string.end;
	while (pos < end)
	{
		auto pos_size = utf8_sizeof(*pos);
		if (unlikely(pos_size == -1))
			call_error_at(self, 0, "invalid string");

		if (pos_size == 1)
		{
			uint8_t chr = toupper(*pos);
			buf_append_u8(buf, chr);
		} else {
			buf_append(buf, pos, pos_size);
		}
		pos += pos_size;
	}

	Str string;
	buf_str(buf, &string);
	value_set_string(self->result, &string, buf);
}

static void
fn_substr(Call* self)
{
	auto argv = self->argv;
	if (self->argc < 2 || self->argc > 3)
		call_error(self, "unexpected number of arguments");

	if (unlikely(argv[0].type == TYPE_NULL))
	{
		value_set_null(self->result);
		return;
	}

	// (string, pos)
	call_arg(self, 0, TYPE_STRING);
	call_arg(self, 1, TYPE_INT);
	auto src = &argv[0].string;
	auto pos = argv[1].integer;

	// position starts from 1
	if (pos <= 0)
		call_error_at(self, 1, "position is out of bounds");
	pos--;

	int size = utf8_strlen(src);
	if (pos >= size)
		call_error_at(self, 1, "position is out of bounds");

	// (string, pos, count)
	int count = size - pos;
	if (self->argc == 3)
	{
		call_arg(self, 2, TYPE_INT);
		count = argv[2].integer;
		if ((pos + count) > size)
			call_error_at(self, 2, "position is out of bounds");
	}

	Str result;
	result.allocated = false;
	result.pos = utf8_at(src->pos, pos);
	result.end = result.pos;
	while (count-- > 0)
		utf8_forward(&result.end);

	auto buf = buf_create();
	buf_write_str(buf, &result);
	buf_str(buf, &result);
	value_set_string(self->result, &result, buf);
}

static void
fn_strpos(Call* self)
{
	// (string, substring)
	auto argv = self->argv;
	call_expect(self, 2);
	if (unlikely(argv[0].type == TYPE_NULL))
	{
		value_set_null(self->result);
		return;
	}
	call_arg(self, 0, TYPE_STRING);
	call_arg(self, 1, TYPE_STRING);

	auto src = &argv[0].string;
	auto substr = &argv[1].string;
	if (str_size(substr) == 0)
	{
		value_set_int(self->result, 0);
		return;
	}

	auto pos = src->pos;
	auto end = src->end;
	auto n   = 1;
	while (pos < end)
	{
		if ((end - pos) < str_size(substr))
			break;
		if (*pos == *str_of(substr))
		{
			if (str_is(substr, pos, str_size(substr)))
			{
				value_set_int(self->result, n);
				return;
			}
		}
		utf8_forward(&pos);
		n++;
	}

	value_set_int(self->result, 0);
}

static void
fn_replace(Call* self)
{
	// (string, from, to)
	auto argv = self->argv;
	call_expect(self, 3);
	if (unlikely(argv[0].type == TYPE_NULL))
	{
		value_set_null(self->result);
		return;
	}
	call_arg(self, 0, TYPE_STRING);
	call_arg(self, 1, TYPE_STRING);
	call_arg(self, 2, TYPE_STRING);

	auto src  = &argv[0].string;
	auto from = &argv[1].string;
	auto to   = &argv[2].string;
	if (str_size(from) == 0)
	{
		call_error_at(self, 1, "invalid argument");
		return;
	}

	auto buf = buf_create();
	auto pos = src->pos;
	auto end = src->end;
	while (pos < end)
	{
		if ((end - pos) < str_size(from))
		{
			buf_write(buf, pos, end - pos);
			break;
		}

		if (*pos == *str_of(from))
		{
			if (str_is(from, pos, str_size(from)))
			{
				if (str_size(to) > 0)
					buf_write_str(buf, to);
				pos += str_size(from);
				continue;
			}
		}

		auto pos_size = utf8_sizeof(*pos);
		if (unlikely(pos_size == -1))
			call_error_at(self, 0, "invalid string");

		buf_write(buf, pos, pos_size);
		pos += pos_size;
	}

	Str string;
	buf_str(buf, &string);
	value_set_string(self->result, &string, buf);
}

static inline void
str_ltrim(Call* call, Str* self, char* filter, char* filter_end)
{
	auto pos = self->pos;
	auto end = self->end;
	while (pos < end)
	{
		auto pos_size = utf8_sizeof(*pos);
		if (unlikely(pos_size == -1))
			call_error_at(call, 0, "invalid string");

		auto match = false;
		for (auto at = filter; at < filter_end; )
		{
			auto at_size = utf8_sizeof(*at);
			if (unlikely(at_size == -1))
				call_error_at(call, 1, "invalid string");

			if (pos_size == at_size && !memcmp(pos, at, at_size))
			{
				match = true;
				break;
			}
			at += at_size;
		}
		if (! match)
			break;
		self->pos += pos_size;
		pos += pos_size;
	}
}

static inline void
str_rtrim(Call* call, Str* self, char* filter, char* filter_end)
{
	if (str_size(self) == 0)
		return;
	auto pos   = self->end - 1;
	auto start = self->pos;
	while (pos >= start)
	{
		utf8_backward(&pos);
		auto pos_size = utf8_sizeof(*pos);
		if (unlikely(pos_size == -1))
			call_error_at(call, 0, "invalid string");

		auto match = false;
		for (auto at = filter; at < filter_end; )
		{
			auto at_size = utf8_sizeof(*at);
			if (unlikely(at_size == -1))
				call_error_at(call, 1, "invalid string");

			if (pos_size == at_size && !memcmp(pos, at, at_size))
			{
				match = true;
				break;
			}
			at += at_size;
		}
		if (! match)
			break;
		self->end -= pos_size;
		pos--;
	}
}

static void
trim(Call* self, bool left, bool right)
{
	auto argv = self->argv;
	if (self->argc < 1 || self->argc > 2)
		call_error(self, "unexpected number of arguments");
	if (unlikely(argv[0].type == TYPE_NULL))
	{
		value_set_null(self->result);
		return;
	}
	call_arg(self, 0, TYPE_STRING);

	// (string [, filter])
	char* filter = " \t\v\n\f";
	char* filter_end;
	if (self->argc == 2)
	{
		call_arg(self, 1, TYPE_STRING);
		filter = str_of(&argv[1].string);
		filter_end = filter + str_size(&argv[1].string);
	} else {
		filter_end = filter + strlen(filter);
	}

	auto src = &argv[0].string;
	Str string;
	str_set_str(&string, src);
	if (left)
		str_ltrim(self, &string, filter, filter_end);
	if (right)
		str_rtrim(self, &string, filter, filter_end);

	auto buf = buf_create();
	buf_write_str(buf, &string);
	buf_str(buf, &string);
	value_set_string(self->result, &string, buf);
}

static void
fn_ltrim(Call* self)
{
	trim(self, true, false);
}

static void
fn_rtrim(Call* self)
{
	trim(self, false, true);
}

static void
fn_trim(Call* self)
{
	trim(self, true, true);
}

static void
fn_like(Call* self)
{
	auto argv = self->argv;
	call_expect(self, 2);
	if (unlikely(argv[0].type == TYPE_NULL))
	{
		value_set_null(self->result);
		return;
	}
	call_arg(self, 0, TYPE_STRING);
	call_arg(self, 1, TYPE_STRING);
	value_like(self->result, &argv[0], &argv[1]);
}

void
fn_string_register(Functions* self)
{
	// size()
	Function* func;
	func = function_allocate(TYPE_INT, "size", fn_length);
	functions_add(self, func);

	// length()
	func = function_allocate(TYPE_INT, "length", fn_length);
	functions_add(self, func);

	// octet_length()
	func = function_allocate(TYPE_INT, "octet_length", fn_octet_length);
	functions_add(self, func);

	// concat()
	func = function_allocate(TYPE_STRING, "concat", fn_concat);
	functions_add(self, func);

	// lower()
	func = function_allocate(TYPE_STRING, "lower", fn_lower);
	functions_add(self, func);

	// upper()
	func = function_allocate(TYPE_STRING, "upper", fn_upper);
	functions_add(self, func);

	// substr()
	func = function_allocate(TYPE_STRING, "substr", fn_substr);
	functions_add(self, func);

	// strpos()
	func = function_allocate(TYPE_INT, "strpos", fn_strpos);
	functions_add(self, func);

	// replace()
	func = function_allocate(TYPE_STRING, "replace", fn_replace);
	functions_add(self, func);

	// ltrim()
	func = function_allocate(TYPE_STRING, "ltrim", fn_ltrim);
	functions_add(self, func);

	// rtrim()
	func = function_allocate(TYPE_STRING, "rtrim", fn_rtrim);
	functions_add(self, func);

	// trim()
	func = function_allocate(TYPE_STRING, "trim", fn_trim);
	functions_add(self, func);

	// like()
	func = function_allocate(TYPE_BOOL, "like", fn_like);
	functions_add(self, func);
}
