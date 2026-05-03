
/*
 * Copyright (C) Liu Lantao
 */


#include "ngx_stat.h"
#include "ngx_stat_module.h"


ngx_int_t
ngx_stat_period_create(ngx_stat_main_conf_t *amcf)
{
    ngx_stat_period_t   *period;

    period = ngx_calloc(sizeof(ngx_stat_period_t), amcf->log);
    if (period == NULL) {
        return NGX_ERROR;
    }

    ngx_stat_period_init(period);

    period->created_at = ngx_timeofday();

    amcf->current = period;

    return NGX_OK;
}


ngx_int_t
ngx_stat_period_rotate(ngx_stat_main_conf_t *amcf)
{
    ngx_free(amcf->previous);

    amcf->previous = amcf->current;

    return ngx_stat_period_create(amcf);
}
