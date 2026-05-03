
/*
 * Copyright (C) Liu Lantao
 */


#ifndef _NGX_STAT_H_INCLUDED_
#define _NGX_STAT_H_INCLUDED_

#include <ngx_core.h>


/*
 * Status Code
 */

ngx_uint_t ngx_status_bsearch(ngx_uint_t status, ngx_uint_t statuses[],
    ngx_uint_t size);

/*
 * Period / Metrics
 */

typedef struct {
    ngx_rbtree_node_t   rbnode;

    ngx_str_t           name;

    ngx_uint_t          nr_entries;
    ngx_uint_t          bytes_in;
    ngx_uint_t          bytes_out;
    ngx_uint_t          total_latency_ms;
    ngx_uint_t          total_upstream_latency_ms;
    ngx_uint_t         *nr_status;
    ngx_uint_t         *nr_upstream_status;
} ngx_stat_metrics_t;

typedef struct {
    ngx_rbtree_t       rbtree;
    ngx_rbtree_node_t  sentinel;

    ngx_time_t        *created_at;
    ngx_time_t        *updated_at;
} ngx_stat_period_t;

ngx_int_t ngx_stat_metrics_init(ngx_stat_metrics_t *metrics, size_t len,
    ngx_log_t *log);

ngx_int_t ngx_stat_period_init(ngx_stat_period_t *period);
void ngx_stat_period_insert(ngx_stat_period_t *period, ngx_str_t *name,
    ngx_log_t *log);
void ngx_stat_period_insert_metrics(ngx_stat_period_t *period,
    ngx_stat_metrics_t *metrics);
void ngx_stat_period_delete(ngx_stat_period_t *period, ngx_str_t *name);
void ngx_stat_period_delete_metrics(ngx_stat_period_t *period,
    ngx_stat_metrics_t *metrics);
ngx_stat_metrics_t *ngx_stat_period_lookup_metrics(ngx_stat_period_t *period,
    ngx_str_t *name);
ngx_stat_metrics_t *ngx_stat_period_fetch_metrics(ngx_stat_period_t *period,
    ngx_str_t *name, ngx_log_t *log);

typedef ngx_int_t (*ngx_stat_period_iterate_func)(void *val, void *para1,
    void *para2);

ngx_int_t ngx_stat_period_rbtree_iterate(ngx_stat_period_t *period,
    ngx_stat_period_iterate_func func, void *para1, void *para2);


/*
 * Log
 */

#define NGXTA_LOG_LEVEL    NGX_LOG_NOTICE

ngx_int_t ngx_stat_log_metrics(void *val, void *para1, void *para2,
    ngx_log_t *log, char entry_n[], ngx_uint_t statuses[],
    ngx_uint_t statuses_len);


#endif /* _NGX_STAT_H_INCLUDED_ */
