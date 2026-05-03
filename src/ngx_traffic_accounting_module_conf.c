
/*
 * Copyright (C) Liu Lantao
 */


#include "ngx_stat.h"
#include "ngx_stat_module.h"


void *
ngx_stat_create_main_conf(ngx_conf_t *cf)
{
    ngx_stat_main_conf_t   *amcf;

    amcf = ngx_pcalloc(cf->pool, sizeof(ngx_stat_main_conf_t));
    if (amcf == NULL)
        return NULL;

    amcf->enable   = NGX_CONF_UNSET;
    amcf->interval = NGX_CONF_UNSET;
    amcf->perturb  = NGX_CONF_UNSET;

    return amcf;
}

char *
ngx_stat_init_main_conf(ngx_conf_t *cf, void *conf)
{
    ngx_stat_main_conf_t   *amcf = conf;

    if (amcf->enable   == NGX_CONF_UNSET) { amcf->enable   = 0;  }
    if (amcf->interval == NGX_CONF_UNSET) { amcf->interval = 60; }
    if (amcf->perturb  == NGX_CONF_UNSET) { amcf->perturb  = 0;  }

    return NGX_CONF_OK;
}

void *
ngx_stat_create_loc_conf(ngx_conf_t *cf)
{
    ngx_stat_loc_conf_t   *conf;

    conf = ngx_pcalloc(cf->pool, sizeof(ngx_stat_loc_conf_t));
    if(conf == NULL) { return NULL; }

    conf->index = NGX_CONF_UNSET;

    return conf;
}

char *
ngx_stat_merge_loc_conf(ngx_conf_t *cf, void *parent, void *child)
{
    ngx_stat_loc_conf_t   *prev = parent;
    ngx_stat_loc_conf_t   *conf = child;

    if (conf->index == NGX_CONF_UNSET) { // stat_id is not set in current location
        ngx_conf_merge_str_value(conf->stat_id, prev->stat_id, "default");
        conf->index = prev->index;
    }

    return NGX_CONF_OK;
}


char *
ngx_stat_set_log(ngx_conf_t *cf, ngx_command_t *cmd, void *conf)
{
    ngx_stat_main_conf_t   *amcf = conf;
    char                *rc;
    ngx_log_t           *log;

    rc = ngx_log_set_log(cf, &amcf->log);
    if (rc != NGX_CONF_OK) { return rc; }

    log = amcf->log;
    while (log) {
        if (log->log_level < NGXTA_LOG_LEVEL) {
            log->log_level = NGXTA_LOG_LEVEL;
        }

        log = log->next;
    }

    return NGX_CONF_OK;
}

char *
ngx_stat_set_stat_id(ngx_conf_t *cf, ngx_command_t *cmd, void *conf,
    ngx_get_variable_index_pt get_variable_index)
{
    ngx_stat_loc_conf_t   *alcf = conf;
    ngx_str_t                           *value;

    value = cf->args->elts;

    if (value[1].data[0] == '$') {
        value[1].len--;
        value[1].data++;

        alcf->index = get_variable_index(cf, &value[1]);
        if (alcf->index == NGX_ERROR) {
            return NGX_CONF_ERROR;
        }

        alcf->stat_id = value[1];

        return NGX_CONF_OK;
    }

    alcf->stat_id = value[1];
    alcf->index = NGX_CONF_INDEX_UNSET;

    return NGX_CONF_OK;
}



ngx_str_t *
ngx_stat_get_stat_id(void *entry, ngx_get_loc_conf_pt get_loc_conf,
    ngx_get_indexed_variable_pt get_indexed_variable)
{
    ngx_stat_loc_conf_t   *alcf;
    ngx_variable_value_t                *vv;
    static ngx_str_t                     stat_id;

    alcf = get_loc_conf(entry);
    if (alcf == NULL)
        return NULL;

    if (alcf->index != NGX_CONF_UNSET && alcf->index != NGX_CONF_INDEX_UNSET) {
        vv = get_indexed_variable(entry, alcf->index);

        if (vv != NULL) {
            if (vv->not_found) {
                vv->no_cacheable = 1;
                return NULL;
            }

            if (!vv->not_found) {
                // vv->data[vv->len] = '\0';

                stat_id.len = vv->len;
                stat_id.data = vv->data;

                return &stat_id;
            }
        }
    }

    return &alcf->stat_id;
}
