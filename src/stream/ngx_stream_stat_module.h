
/*
 * Copyright (C) Liu Lantao
 */


#ifndef _NGX_STREAM_STAT_MODULE_H_INCLUDED_
#define _NGX_STREAM_STAT_MODULE_H_INCLUDED_


#include <ngx_core.h>
#include <ngx_stream.h>
#include "../ngx_stat_module.h"


typedef ngx_stat_main_conf_t    ngx_stream_stat_main_conf_t;
typedef ngx_stat_loc_conf_t     ngx_stream_stat_loc_conf_t;

extern ngx_module_t ngx_stream_stat_module;


/* Status Code. Default 0 */
#define NGX_STREAM_STATUS_UNSET    0
#define NGX_STREAM_MAX_STATUS      NGX_STREAM_SERVICE_UNAVAILABLE

extern ngx_uint_t ngx_stream_statuses[];
extern ngx_uint_t ngx_stream_statuses_len;


#endif /* _NGX_STREAM_STAT_MODULE_H_INCLUDED_ */
