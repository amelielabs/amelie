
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

static void
link_init(Link* self, Compute* compute, Client* client)
{
	self->client  = client;
	self->compute = compute;

	request_init(&self->req);
	mcp_init(&self->mcp, &self->req);
	json_init(&self->json);
}

static void
link_free(Link* self)
{
	mcp_free(&self->mcp);
	json_free(&self->json);
	request_free(&self->req);
}

static void
link_reset(Link* self)
{
	// release lock
	request_reset(&self->req, true);
}

hot static inline bool
link_endpoint(Link* self)
{
	auto req      = &self->req;
	auto endpoint = &req->endpoint;
	auto http     = &self->client->request;

	// content type
	auto content_type = http_find(http, "Content-Type", 12);
	if (likely(content_type))
		endpoint->content_type = content_type->value;

	// accept
	auto accept = http_find(http, "Accept", 6);
	if (likely(accept))
		endpoint->accept = accept->value;

	// token
	auto auth = http_find(http, "Authorization", 13);
	if (auth)
		endpoint->token = auth->value;

	// trusted
	endpoint->trusted = self->client->trusted;

	// update time and random seed
	request_prepare(req);

	// parse path and arguments
	return !error_catch
	(
		uri_parse_request(endpoint, &http->options[HTTP_URL]);

		// set default db
		if (str_empty(&endpoint->db))
			str_set(&endpoint->db, "amelie", 6);
	);
}

hot static inline bool
link_auth(Link* self)
{
	// authenticate token (and take users lock)
	return !error_catch
	(
		request_auth(&self->req, &self->compute->auth, &self->client->token)
	);
}

hot static Task*
link_main(Link* self)
{
	auto client    = self->client;
	auto readahead = &client->readahead;
	auto http      = &client->request;
	auto req       = &self->req;
	client_set_endpoint(client, &req->endpoint);

	// create sesssion
	auto ctl = self->compute->iface;
	auto session = ctl->session_create(self->compute, self->compute->iface_arg);
	defer(ctl->session_free, session);

	for (;;)
	{
		if (likely(http_empty(http)))
		{
			// read header
			auto eof = http_read(http, readahead, true);
			if (unlikely(eof))
				break;

			// transfer encoding request
			if (http_find(http, "Transfer-Encoding", 17))
			{
				// 501 Not Implemented (disconnect)
				client_501(client, true);
				break;
			}

			// read content
			auto limit = config()->recv;
			auto limit_reached =
				http_read_content_limit(http, readahead, &http->content, limit);
			if (unlikely(limit_reached))
			{
				// 413 Payload Too Large (disconnect)
				client_413(client, true);
				break;
			}
		}

		// set endpoint
		if (! link_endpoint(self))
		{
			// 400 Bad Request
			client_400(client, req->output.buf, false);

			link_reset(self);
			http_reset(http);
			continue;
		}

		// authenticate
		if (! link_auth(self))
		{
			// 401 Unauthorized (disconnect)
			client_401(client, true);
			break;
		}

		// migrate client to other compute
		auto task = req->db->compute;
		if (unlikely(task != am_task))
		{
			token_reset(&client->token);
			return task;
		}

		// read request
		switch (link_request(self)) {
		case LINK_ERROR:
		{
			// 400 Bad Request
			client_400(client, req->output.buf, false);
			break;
		}
		case LINK_EXECUTE:
		{
			auto done = ctl->session_execute(session, req);
			if (done)
			{
				// 204 No Content
				// 200 OK
				if (buf_empty(req->output.buf))
					client_204(client);
				else
					client_200(client, req->output.buf);
				break;
			}

			// 400 Bad Request
			client_400(client, req->output.buf, false);
			break;
		}
		case LINK_STREAM:
		{
			// sse
			streaming(self);
			return NULL;
		}
		}

		link_reset(self);
		http_reset(http);
	}

	return NULL;
}

Task*
compute_link(Compute* self, Client* client)
{
	Link link;
	link_init(&link, self, client);
	defer(link_free, &link);
	return link_main(&link);
}
