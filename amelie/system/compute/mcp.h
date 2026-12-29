#pragma once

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

typedef struct Mcp Mcp;

typedef enum
{
	MCP_UNDEF,
	MCP_INITIALIZE,
	MCP_INITIALIZED,
	MCP_TOOLS_LIST,
	MCP_TOOLS_CALL
} McpType;

struct Mcp
{
	McpType  type;
	Str      rel;
	uint8_t* args;
	int      args_size;
	Request* req;
	Jsonrpc  jsonrpc;
};

void mcp_init(Mcp*, Request*);
void mcp_free(Mcp*);
void mcp_reset(Mcp*);
bool mcp_parse(Mcp*);
