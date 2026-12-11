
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

#include <amelie>
#include <amelie_main.h>
#include <amelie_main_bench.h>

static void
bench_publish_deploy(BenchClient* self)
{
	unused(self);
	Str str;
	str_set_cstr(&str, "create table test (id int) retention 100mb");
	client_execute(self->client, &str, NULL);

	Buf buf;
	buf_init(&buf);
	defer_buf(&buf);
	buf_format(&buf,
	           "create function publish_func() "
	           "begin\n");
	buf_format(&buf, "  publish {str}.test (1);\n", &self->endpoint.db);
	buf_format(&buf, "end");

	Str cmd;
	buf_str(&buf, &cmd);
	client_execute(self->client, &cmd, NULL);
}

hot static void
bench_publish_main(BenchClient* self)
{
	auto bench  = self->bench;
	auto client = self->client;

	Str cmd;
	str_set_cstr(&cmd,  "call publish_func();");
	while (! bench->shutdown)
	{
		client_execute(client, &cmd, NULL);

		bench->transactions += 1;
		bench->writes += 1;
	}
}

BenchIf bench_publish =
{
	.deploy = bench_publish_deploy,
	.main   = bench_publish_main
};
