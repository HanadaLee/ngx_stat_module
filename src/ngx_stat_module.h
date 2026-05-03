
/*
 * Copyright (C) Liu Lantao
 */


#ifndef _NGX_STAT_MODULE_H_INCLUDED_
#define _NGX_STAT_MODULE_H_INCLUDED_

#include <ngx_core.h>
#include "ngx_stat.h"


#define NGX_CONF_INDEX_UNSET -128

typedef struct {
    ngx_flag_t      enable;
    ngx_log_t      *log;
    time_t          interval;
    ngx_flag_t      perturb;

    ngx_stat_period_t   *current;
    ngx_stat_period_t   *previous;
} ngx_stat_main_conf_t;

typedef struct {
    ngx_str_t       stat_id;
    ngx_int_t       index;
} ngx_stat_loc_conf_t;

void *ngx_stat_create_main_conf(ngx_conf_t *cf);
char *ngx_stat_init_main_conf(ngx_conf_t *cf, void *conf);
void *ngx_stat_create_loc_conf(ngx_conf_t *cf);
char *ngx_stat_merge_loc_conf(ngx_conf_t *cf, void *parent, void *child);

char *ngx_stat_set_log(ngx_conf_t *cf, ngx_command_t *cmd, void *conf);

typedef ngx_int_t (*ngx_get_variable_index_pt) (ngx_conf_t *cf,
    ngx_str_t *name);
char *ngx_stat_set_stat_id(ngx_conf_t *cf, ngx_command_t *cmd, void *conf,
    ngx_get_variable_index_pt get_variable_index);


typedef ngx_stat_loc_conf_t *(*ngx_get_loc_conf_pt) (void *entry);
typedef ngx_variable_value_t *(*ngx_get_indexed_variable_pt) (void *entry,
    ngx_uint_t index);
ngx_str_t *ngx_stat_get_stat_id(void *entry, ngx_get_loc_conf_pt get_loc_conf,
    ngx_get_indexed_variable_pt get_indexed_variable);


ngx_int_t ngx_stat_period_create(ngx_stat_main_conf_t *amcf);
ngx_int_t ngx_stat_period_rotate(ngx_stat_main_conf_t *amcf);


#endif /* _NGX_STAT_MODULE_H_INCLUDED_ */
