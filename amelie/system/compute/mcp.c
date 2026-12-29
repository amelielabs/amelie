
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
#include <amelie_compute.h>

void
mcp_init(Mcp* self, Request* req)
{
	self->type      = MCP_UNDEF;
	self->args      = NULL;
	self->args_size = 0;
	self->req       = req;
	str_init(&self->rel);
	jsonrpc_init(&self->jsonrpc);
}

void
mcp_free(Mcp* self)
{
	jsonrpc_free(&self->jsonrpc);
}

void
mcp_reset(Mcp* self)
{
	self->type      = MCP_UNDEF;
	self->args      = NULL;
	self->args_size = 0;
	str_init(&self->rel);
	jsonrpc_reset(&self->jsonrpc);
}

static void
mcp_parse_initialize(Mcp* self)
{
	// (params are not validated)
	self->type = MCP_INITIALIZE;
}

static void
mcp_parse_initialized(Mcp* self)
{
	// (params are not validated)
	self->type = MCP_INITIALIZED;
}

static void
mcp_parse_tools_list(Mcp* self)
{
	// (params are not validated)
	self->type = MCP_TOOLS_LIST;
}

static void
mcp_parse_tools_call(Mcp* self)
{
	// { name, aruments }
	auto cmd = jsonrpc_first(&self->jsonrpc);
	auto pos = cmd->params;
	if (unlikely(! pos))
		error("'params' are missing");
	if (! data_is_obj(pos))
		error("'params' is not an object");

	// parse params
	unpack_obj(&pos);
	while (! unpack_obj_end(&pos))
	{
		Str name;
		unpack_str(&pos, &name);
		if (str_is(&name, "name", 4))
		{
			if (unlikely(! data_is_str(pos)))
				error("'name' is not a string");
			unpack_str(&pos, &self->rel);
		} else
		if (str_is(&name, "arguments", 9))
		{
			if (unlikely(!data_is_array(pos) && !data_is_obj(pos)))
				error("'arguments' is not an array or object");
			self->args      = pos;
			data_skip(&pos);
			self->args_size = pos - self->args;
		} else {
			// skipping unknown field
			data_skip(&pos);
		}
	}

	// validate options
	if (str_empty(&self->rel))
		error("'name' is not defined");

	self->type = MCP_TOOLS_CALL;
}

static void
mcp_parse_content(Mcp* self)
{
	auto jsonrpc = &self->jsonrpc;
	auto content = &self->req->endpoint.content;

	// parse jsonrpc request
	jsonrpc_parse(jsonrpc, content);
	if (unlikely(jsonrpc->reqs_count > 1))
		error("jsonrpc batching is not supported");

	// read command
	auto cmd = jsonrpc_first(jsonrpc);

	// set endpoint id
	str_set_u8(&self->req->endpoint.jsonrpc, cmd->id, cmd->id_size);

	// process
	if (str_is(&cmd->method, "initialize", 10))
		mcp_parse_initialize(self);
	else
	if (str_is(&cmd->method, "notifications/initialized", 25))
		mcp_parse_initialized(self);
	else
	if (str_is(&cmd->method, "tools/list", 10))
		mcp_parse_tools_list(self);
	else
	if (str_is(&cmd->method, "tools/call", 10))
		mcp_parse_tools_call(self);
	else
		error("unknown jsonrpc method: {str}", &cmd->method);

	// validate jsonrpc request
	if (!cmd->id && self->type != MCP_INITIALIZED)
		error("jsonrpc id is missing");
}

bool
mcp_parse(Mcp* self)
{
	// parser jsonrpc request
	auto on_error = error_catch
	(
		mcp_parse_content(self)
	);
	if (on_error)
	{
		output_error(&self->req->output, &am_self()->error);
		return false;
	}

	// execute or prepare mcp request
	mcp_execute(self);
	return true;
}
