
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

static void
fn_type(Call* self)
{
	auto arg = &self->argv[0];
	call_expect(self, 1);
	Str string;
	str_set_cstr(&string, type_of(arg->type));
	value_set_string(self->result, &string, NULL);
}

hot static void
fn_int(Call* self)
{
	call_expect(self, 1);
	auto arg = &self->argv[0];
	if (arg->type == TYPE_JSON)
	{
		value_decode(self->result, arg->json, NULL);
		arg = self->result;
	}

	int64_t value = 0;
	switch (arg->type) {
	case TYPE_NULL:
		value_set_null(self->result);
		return;
	case TYPE_BOOL:
	case TYPE_INT:
	case TYPE_TIMESTAMP:
	case TYPE_DATE:
		value = arg->integer;
		break;
	case TYPE_DOUBLE:
		value = arg->dbl;
		break;
	case TYPE_DECIMAL:
		value = decimal_get_int(arg->decimal);
		break;
	case TYPE_STRING:
		if (str_i64(&arg->string, &value) == -1)
			call_error_at(self, 0, "failed to cast string");
		break;
	default:
		call_unsupported(self, 0);
		break;
	}
	value_set_int(self->result, value);
}

hot static void
fn_bool(Call* self)
{
	call_expect(self, 1);
	auto arg = &self->argv[0];
	if (arg->type == TYPE_JSON)
	{
		value_decode(self->result, arg->json, NULL);
		arg = self->result;
	}

	bool value = false;
	switch (arg->type) {
	case TYPE_NULL:
		value_set_null(self->result);
		return;
	case TYPE_BOOL:
	case TYPE_INT:
		value = arg->integer > 0;
		break;
	case TYPE_DOUBLE:
		value = arg->dbl > 0.0;
		break;
	case TYPE_DECIMAL:
		value = decimal_value(arg->decimal) > 0;
		break;
	case TYPE_INTERVAL:
		value = (arg->interval.us + arg->interval.d + arg->interval.m) > 0;
		break;
	case TYPE_STRING:
		if (str_is_case(&arg->string, "true", 4))
			value = true;
		else
		if (str_is_case(&arg->string, "false", 5))
			value = false;
		else
			call_error_at(self, 0, "failed to cast string to bool");
		break;
	default:
		call_unsupported(self, 0);
		break;
	}
	value_set_bool(self->result, value);
}

hot static void
fn_double(Call* self)
{
	call_expect(self, 1);
	auto arg = &self->argv[0];
	if (arg->type == TYPE_JSON)
	{
		value_decode(self->result, arg->json, NULL);
		arg = self->result;
	}

	double value = 0;
	switch (arg->type) {
	case TYPE_NULL:
		value_set_null(self->result);
		return;
	case TYPE_BOOL:
	case TYPE_INT:
	case TYPE_TIMESTAMP:
	case TYPE_DATE:
		value = arg->integer;
		break;
	case TYPE_DOUBLE:
		value = arg->dbl;
		break;
	case TYPE_DECIMAL:
		value = decimal_get_double(arg->decimal);
		break;
	default:
		call_unsupported(self, 0);
		break;
	}
	value_set_double(self->result, value);
}

hot static void
fn_decimal(Call* self)
{
	call_expect(self, 1);
	auto arg = &self->argv[0];
	if (arg->type == TYPE_JSON)
	{
		value_decode(self->result, arg->json, NULL);
		arg = self->result;
	}

	uint64_t value = 0;
	switch (arg->type) {
	case TYPE_NULL:
		value_set_null(self->result);
		return;
	case TYPE_BOOL:
	case TYPE_INT:
	case TYPE_TIMESTAMP:
	case TYPE_DATE:
		value = decimal_set(arg->integer, 0);
		break;
	case TYPE_DOUBLE:
		value = decimal_set_double(arg->dbl);
		break;
	case TYPE_DECIMAL:
		value = arg->decimal;
		break;
	case TYPE_STRING:
		value = decimal_set_str(&arg->string);
		break;
	default:
		call_unsupported(self, 0);
		break;
	}
	value_set_decimal(self->result, value);
}

hot static void
fn_string(Call* self)
{
	call_expect(self, 1);
	auto arg = &self->argv[0];
	if (unlikely(arg->type == TYPE_NULL))
	{
		value_set_null(self->result);
		return;
	}
	auto data = buf_create();
	switch (arg->type) {
	case TYPE_DATE:
	{
		buf_reserve(data, 512);
		int size = date_get(arg->integer, (char*)data->position, 512);
		buf_advance(data, size);
		break;
	}
	case TYPE_TIMESTAMP:
	{
		buf_reserve(data, 128);
		int size = timestamp_get(arg->integer, self->local->timezone, (char*)data->position, 128);
		buf_advance(data, size);
		break;
	}
	case TYPE_INTERVAL:
	{
		buf_reserve(data, 512);
		int size = interval_get(&arg->interval, (char*)data->position, 512);
		buf_advance(data, size);
		break;
	}
	case TYPE_UUID:
	{
		buf_reserve(data, UUID_SZ);
		uuid_get(&arg->uuid, (char*)data->position, UUID_SZ);
		int size = UUID_SZ - 1;
		buf_advance(data, size);
		break;
	}
	case TYPE_STRING:
		buf_format(data, "{str}", &arg->string);
		break;
	default:
		// json string without quotes
		if (arg->type == TYPE_JSON && data_is_str(arg->json))
		{
			auto pos = arg->json;
			Str str;
			unpack_str(&pos, &str);
			buf_write_str(data, &str);
			break;
		}
		value_export(arg, self->local->timezone, false, data);
		break;
	}
	Str string;
	str_init(&string);
	str_set(&string, (char*)data->start, buf_size(data));
	value_set_string(self->result, &string, data);
}

hot static void
fn_json(Call* self)
{
	call_expect(self, 1);
	auto arg = &self->argv[0];
	if (unlikely(arg->type == TYPE_JSON))
	{
		value_copy(self->result, arg);
		return;
	}
	auto buf = buf_create();
	value_encode(arg, self->local->timezone, buf);
	value_set_json_buf(self->result, buf);
}

hot static void
fn_json_decode(Call* self)
{
	call_expect(self, 1);
	auto arg = &self->argv[0];
	if (unlikely(arg->type == TYPE_NULL))
	{
		value_set_null(self->result);
		return;
	}
	if (unlikely(arg->type == TYPE_JSON))
	{
		value_copy(self->result, arg);
		return;
	}
	if (unlikely(arg->type != TYPE_STRING))
		call_unsupported(self, 0);

	auto buf = buf_create();
	errdefer_buf(buf);

	Json json;
	json_init(&json);
	defer(json_free, &json);
	json_parse(&json, &arg->string, buf);

	value_set_json_buf(self->result, buf);
}

hot static void
fn_interval(Call* self)
{
	call_expect(self, 1);
	auto arg = &self->argv[0];
	if (arg->type == TYPE_JSON)
	{
		value_decode(self->result, arg->json, NULL);
		arg = self->result;
	}

	if (unlikely(arg->type == TYPE_NULL))
	{
		value_set_null(self->result);
		return;
	}
	if (unlikely(arg->type == TYPE_INTERVAL))
	{
		value_copy(self->result, arg);
		return;
	}
	if (unlikely(arg->type != TYPE_STRING))
		call_unsupported(self, 0);
	Interval iv;
	interval_init(&iv);
	interval_set(&iv, &arg->string);
	value_set_interval(self->result, &iv);
}

hot static void
fn_timestamp(Call* self)
{
	if (self->argc < 1 || self->argc > 2)
		call_error(self, "unexpected number of arguments");
	auto arg = &self->argv[0];
	if (arg->type == TYPE_JSON)
	{
		value_decode(self->result, arg->json, NULL);
		arg = self->result;
	}
	// timestamp(string, timezone)
	// timestamp(string)
	// timestamp(int)
	// timestamp(date)
	switch (arg->type) {
	case TYPE_NULL:
	{
		value_set_null(self->result);
		break;
	}
	case TYPE_INT:
	{
		if (self->argc == 2)
			call_error_at(self, 1, "unexpected argument");
		Timestamp ts;
		timestamp_init(&ts);
		timestamp_set_unixtime(&ts, arg->integer);
		value_set_timestamp(self->result, timestamp_get_unixtime(&ts, NULL));
		break;
	}
	case TYPE_DATE:
	{
		Timestamp ts;
		timestamp_init(&ts);
		timestamp_set_date(&ts, arg->integer);
		value_set_timestamp(self->result, timestamp_get_unixtime(&ts, NULL));
		break;
	}
	case TYPE_TIMESTAMP:
	{
		value_set_timestamp(self->result, arg->integer);
		break;
	}
	case TYPE_STRING:
	{
		Timezone* timezone = self->local->timezone;
		if (self->argc == 2)
		{
			if (unlikely(self->argv[1].type == TYPE_NULL))
			{
				value_set_null(self->result);
				return;
			}
			call_arg(self, 1, TYPE_STRING);
			auto name = &self->argv[1].string;
			timezone = timezones_find(&runtime()->timezones, name);
			if (! timezone)
				call_error_at(self, 1, "failed to find timezone '{str}'", name);
		}
		Timestamp ts;
		timestamp_init(&ts);
		timestamp_set(&ts, &arg->string);
		auto time = timestamp_get_unixtime(&ts, timezone);
		value_set_timestamp(self->result, time);
		break;
	}
	default:
		call_unsupported(self, 0);
	}
}

hot static void
fn_date(Call* self)
{
	call_expect(self, 1);
	auto arg = &self->argv[0];
	if (arg->type == TYPE_JSON)
	{
		value_decode(self->result, arg->json, NULL);
		arg = self->result;
	}

	// date(int)
	// date(timestamp)
	// date(string)
	switch (arg->type) {
	case TYPE_NULL:
	{
		value_set_null(self->result);
		break;
	}
	case TYPE_INT:
	{
		auto julian = date_set_julian(arg->integer);
		value_set_date(self->result, julian);
		break;
	}
	case TYPE_DATE:
	{
		value_set_date(self->result, arg->integer);
		break;
	}
	case TYPE_TIMESTAMP:
	{
		value_set_date(self->result, timestamp_date(arg->integer, self->local->timezone));
		break;
	}
	case TYPE_STRING:
	{
		auto julian = date_set(&arg->string);
		value_set_date(self->result, julian);
		break;
	}
	default:
		call_unsupported(self, 0);
	}
}

hot static void
fn_vector(Call* self)
{
	call_expect(self, 1);
	auto arg = &self->argv[0];
	if (unlikely(arg->type == TYPE_NULL))
	{
		value_set_null(self->result);
		return;
	}
	if (unlikely(arg->type == TYPE_VECTOR))
	{
		value_copy(self->result, arg);
		return;
	}
	if (unlikely(arg->type != TYPE_JSON))
		call_unsupported(self, 0);

	uint8_t* pos = arg->json;
	if (! data_is_array(pos))
		call_error_at(self, 0, "json array expected");

	auto buf = buf_create();
	errdefer_buf(buf);

	unpack_array(&pos);
	int count = 0;
	while (! unpack_array_end(&pos))
	{
		float value_flt;
		if (data_is_real(pos))
		{
			double value;
			unpack_real(&pos, &value);
			value_flt = value;
		} else
		if (data_is_decimal(pos))
		{
			uint64_t value;
			unpack_decimal(&pos, &value);
			value_flt = (float)decimal_get_double(value);
		} else
		if (data_is_int(pos))
		{
			int64_t value;
			unpack_int(&pos, &value);
			value_flt = value;
		} else {
			call_error_at(self, 0, "json array values must be int or float");
		}
		buf_write_float(buf, value_flt);
		count++;
	}
	value_set_vector_buf(self->result, count, buf);
}

hot static void
fn_uuid(Call* self)
{
	call_expect(self, 1);
	auto arg = &self->argv[0];
	if (arg->type == TYPE_JSON)
	{
		value_decode(self->result, arg->json, NULL);
		arg = self->result;
	}

	if (unlikely(arg->type == TYPE_NULL))
	{
		value_set_null(self->result);
		return;
	}
	if (unlikely(arg->type == TYPE_UUID))
	{
		value_copy(self->result, arg);
		return;
	}
	if (unlikely(arg->type != TYPE_STRING))
		call_unsupported(self, 0);
	Uuid uuid;
	uuid_init(&uuid);
	uuid_set(&uuid, &arg->string);
	value_set_uuid(self->result, &uuid);
}

void
fn_cast_register(Functions* self)
{
	// type()
	Function* func;
	func = function_allocate(TYPE_STRING, "type", fn_type);
	functions_add(self, func);

	// int()
	func = function_allocate(TYPE_INT, "int", fn_int);
	functions_add(self, func);

	// bool()
	func = function_allocate(TYPE_BOOL, "bool", fn_bool);
	functions_add(self, func);

	// double()
	func = function_allocate(TYPE_DOUBLE, "double", fn_double);
	functions_add(self, func);

	// decimal()
	func = function_allocate(TYPE_DECIMAL, "decimal", fn_decimal);
	functions_add(self, func);

	// string()
	func = function_allocate(TYPE_STRING, "string", fn_string);
	functions_add(self, func);

	// json()
	func = function_allocate(TYPE_JSON, "json", fn_json);
	functions_add(self, func);

	// json_decode()
	func = function_allocate(TYPE_JSON, "json_decode", fn_json_decode);
	functions_add(self, func);

	// interval()
	func = function_allocate(TYPE_INTERVAL, "interval", fn_interval);
	functions_add(self, func);

	// timestamp()
	func = function_allocate(TYPE_TIMESTAMP, "timestamp", fn_timestamp);
	functions_add(self, func);

	// date()
	func = function_allocate(TYPE_DATE, "date", fn_date);
	functions_add(self, func);

	// vector()
	func = function_allocate(TYPE_VECTOR, "vector", fn_vector);
	functions_add(self, func);

	// uuid()
	func = function_allocate(TYPE_UUID, "uuid", fn_uuid);
	functions_add(self, func);
}
