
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

#define PCRE2_CODE_UNIT_WIDTH 8
#include <pcre2.h>

typedef struct Regexp Regexp;

struct Regexp
{
	pcre2_code* code;
	Str         pattern;
};

static inline Regexp*
regexp_allocate(Str* pattern, pcre2_code* code)
{
	auto self = (Regexp*)am_malloc(sizeof(Regexp));
	self->code = code;
	str_init(&self->pattern);
	str_set_copy(&self->pattern, pattern);
	return self;
}

static inline void
regexp_free(Regexp* self)
{
	pcre2_code_free(self->code);
	str_free(&self->pattern);
	am_free(self);
}

static inline pcre2_code*
fn_regexp_init(Call* self, Str* pattern)
{
	Regexp* re = *self->context;
	if (likely(re))
	{
		if (str_compare(&re->pattern, pattern))
			return re->code;
		regexp_free(re);
		*self->context = NULL;
	}

	int        error_number = 0;
	PCRE2_SIZE error_offset = 0;
	auto code = pcre2_compile((PCRE2_SPTR)str_of(pattern), str_size(pattern), PCRE2_UTF,
	                          &error_number, &error_offset, NULL);
	if (! code)
	{
		PCRE2_UCHAR msg[256];
		pcre2_get_error_message(error_number, msg, sizeof(msg));
		call_error(self, "regexp: {s}", msg);
	}

	re = regexp_allocate(pattern, code);
	*self->context = re;
	return re->code;
}

static inline bool
fn_regexp_cleanup(Call* self)
{
	if (self->type != CALL_CLEANUP)
		return false;
	Regexp* re = *self->context;
	if (re)
		regexp_free(re);
	*self->context = NULL;
	return true;
}

hot static void
fn_regexp_like(Call* self)
{
	if (fn_regexp_cleanup(self))
		return;

	// (string, pattern)
	auto argv = self->argv;
	call_expect(self, 2);
	if (unlikely(argv[0].type == TYPE_NULL))
	{
		value_set_null(self->result);
		return;
	}
	call_arg(self, 0, TYPE_STRING);
	call_arg(self, 1, TYPE_STRING);

	// first call, compile pattern
	auto pattern = &argv[1].string;
	pcre2_code* re = fn_regexp_init(self, pattern);

	auto match_data = pcre2_match_data_create_from_pattern(re, NULL);
	if (! match_data)
		call_error(self, "failed to allocate match data");
	auto string = &argv[0].string;
	auto rc = pcre2_match(re, (PCRE2_SPTR)str_of(string), str_size(string),
	                      0, 0, match_data, NULL);
	pcre2_match_data_free(match_data);
	value_set_bool(self->result, rc > 0);
}

hot static void
fn_regexp_substr(Call* self)
{
	if (fn_regexp_cleanup(self))
		return;

	// (string, pattern)
	auto argv = self->argv;
	call_expect(self, 2);
	if (unlikely(argv[0].type == TYPE_NULL))
	{
		value_set_null(self->result);
		return;
	}
	call_arg(self, 0, TYPE_STRING);
	call_arg(self, 1, TYPE_STRING);

	// first call, compile pattern
	auto pattern = &argv[1].string;
	pcre2_code* re = fn_regexp_init(self, pattern);

	auto match_data = pcre2_match_data_create_from_pattern(re, NULL);
	if (! match_data)
		call_error(self, "failed to allocate match data");
	defer(pcre2_match_data_free, match_data);

	auto string = &argv[0].string;
	auto rc = pcre2_match(re, (PCRE2_SPTR)str_of(string), str_size(string),
	                      0, 0, match_data, NULL);
	if (rc <= 0)
	{
		value_set_null(self->result);
		return;
	}
	auto ovector = pcre2_get_ovector_pointer(match_data);

	Str first;
	str_set(&first, str_of(string) + ovector[0], ovector[1] - ovector[0]);

	auto buf = buf_create();
	buf_write_str(buf, &first);
	buf_str(buf, &first);
	value_set_string(self->result, &first, buf);
}

hot static void
fn_regexp_match(Call* self)
{
	if (fn_regexp_cleanup(self))
		return;

	// (string, pattern)
	auto argv = self->argv;
	call_expect(self, 2);
	if (unlikely(argv[0].type == TYPE_NULL))
	{
		value_set_null(self->result);
		return;
	}
	call_arg(self, 0, TYPE_STRING);
	call_arg(self, 1, TYPE_STRING);

	// first call, compile pattern
	auto pattern = &argv[1].string;
	pcre2_code* re = fn_regexp_init(self, pattern);

	auto match_data = pcre2_match_data_create_from_pattern(re, NULL);
	if (! match_data)
		call_error(self, "failed to allocate match data");
	defer(pcre2_match_data_free, match_data);

	auto string = &argv[0].string;
	auto rc = pcre2_match(re, (PCRE2_SPTR)str_of(string), str_size(string),
	                      0, 0, match_data, NULL);
	if (rc <= 0)
	{
		value_set_null(self->result);
		return;
	}
	auto ovector = pcre2_get_ovector_pointer(match_data);

	auto buf = buf_create();
	encode_array(buf);
	for (int i = 0; i < rc; i++)
	{
		Str ref;
		str_set(&ref, str_of(string) + ovector[2 * i],
		        ovector[2 * i + 1] - ovector[2*i]);
		encode_str(buf, &ref);
	}
	encode_array_end(buf);
	value_set_json_buf(self->result, buf);
}

hot static void
fn_regexp_replace(Call* self)
{
	if (fn_regexp_cleanup(self))
		return;

	// (string, pattern, string)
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

	// first call, compile pattern
	auto pattern = &argv[1].string;
	pcre2_code* re = fn_regexp_init(self, pattern);

	auto match_data = pcre2_match_data_create_from_pattern(re, NULL);
	if (! match_data)
		call_error(self, "failed to allocate match data");
	defer(pcre2_match_data_free, match_data);

	auto string  = &argv[0].string;
	auto replace = &argv[2].string;

	auto buf = buf_create();
	buf_reserve(buf, str_size(string) + str_size(string) / 3);
	errdefer_buf(buf);

	for (;;)
	{
		const uint32_t options = PCRE2_SUBSTITUTE_OVERFLOW_LENGTH |
		                         PCRE2_SUBSTITUTE_EXTENDED |
		                         PCRE2_SUBSTITUTE_GLOBAL;
		PCRE2_SIZE outlen = buf_size_unused(buf);
		auto rc = pcre2_substitute(re, (PCRE2_SPTR)str_of(string), str_size(string),
		                           0, options,
		                           match_data,
		                           NULL,
		                           (PCRE2_SPTR)str_of(replace), str_size(replace),
		                           (PCRE2_UCHAR*)buf->position, &outlen);
		if (rc == PCRE2_ERROR_NOMEMORY)
		{
			buf_reserve(buf, outlen);
			continue;
		}
		if (rc < 0)
			call_error(self, "operation failed");

		buf_advance(buf, outlen);
		break;
	}

	Str result;
	buf_str(buf, &result);
	value_set_string(self->result, &result, buf);
}

void
fn_regexp_register(Functions* self)
{
	// regexp_like()
	Function* func;
	func = function_allocate(TYPE_BOOL, "regexp_like", fn_regexp_like);
	function_unset(func, FN_CONST);
	function_set(func, FN_CONTEXT);
	functions_add(self, func);

	// regexp_substr()
	func = function_allocate(TYPE_STRING, "regexp_substr", fn_regexp_substr);
	function_unset(func, FN_CONST);
	function_set(func, FN_CONTEXT);
	functions_add(self, func);

	// regexp_match()
	func = function_allocate(TYPE_JSON, "regexp_match", fn_regexp_match);
	function_unset(func, FN_CONST);
	function_set(func, FN_CONTEXT);
	functions_add(self, func);

	// regexp_replace()
	func = function_allocate(TYPE_STRING, "regexp_replace", fn_regexp_replace);
	function_unset(func, FN_CONST);
	function_set(func, FN_CONTEXT);
	functions_add(self, func);
}
