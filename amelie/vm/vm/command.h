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

Op*  ctable_open(Vm*, Op*);

void cinsert(Vm*, Op*);
void cupsert_open(Vm*, Op*);
Op*  cupsert(Vm*, Op*);
void cdelete(Vm*, Op*);
void cupdate(Vm*, Op*);
void cpublish(Vm*, Op*);
void cdeploy(Vm*, Op*);
void csync(Vm*, Op*);

void cunion_limit(Vm*, Op*);
void cunion_offset(Vm*, Op*);
void cmatching(Vm*, Op*);

void cvar_set(Vm*, Op*);
void cfirst(Vm*, Op*);

void ccall_udf(Vm*, Op*);
