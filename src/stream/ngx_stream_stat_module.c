
/*
 * Copyright (C) Hanada
 */


#include <ngx_config.h>
#include <ngx_core.h>
#include <ngx_stream.h>

#if (NGX_EXPR)
#include <ngx_stream_expr_module.h>
#endif


#define NGX_STREAM_STAT_FORMAT_DEFAULT  0
#define NGX_STREAM_STAT_FORMAT_JSON     1

#define NGX_STREAM_STAT_TIME_START      0
#define NGX_STREAM_STAT_TIME_END        1
#define NGX_STREAM_STAT_TIME_INTERVAL   2

#define NGX_STREAM_STAT_TZ_LOCAL        0
#define NGX_STREAM_STAT_TZ_GMT          1
#define NGX_STREAM_STAT_TZ_OFFSET       2

#define NGX_STREAM_STAT_BATCH_SIZE      16384


typedef struct ngx_stream_stat_bucket_s  ngx_stream_stat_bucket_t;


typedef struct {
    ngx_str_t                          name;
    ngx_str_t                          format;
    ngx_uint_t                         type;
    ngx_uint_t                         timezone;
    ngx_int_t                          timezone_offset;
    ngx_flag_t                         quote;
} ngx_stream_stat_time_field_t;


typedef struct {
    ngx_str_t                          name;
    ngx_stream_complex_value_t         value;
    ngx_flag_t                         quote;
} ngx_stream_stat_group_field_t;


typedef struct {
    ngx_str_t                          name;
    ngx_stream_complex_value_t         value;
} ngx_stream_stat_metric_field_t;


typedef struct {
    ngx_str_t                          name;
    ngx_array_t                       *time_fields;
    ngx_array_t                       *group_fields;
    ngx_array_t                       *metric_fields;
} ngx_stream_stat_definition_t;


typedef struct {
    ngx_str_t                          path;
    ngx_str_t                          stat_name;
    ngx_stream_stat_definition_t      *stat;
    ngx_uint_t                         format;
    ngx_flag_t                         off;
#if (NGX_EXPR)
    ngx_expr_when_id_t                 expr_id;
#endif
} ngx_stream_stat_sink_t;


struct ngx_stream_stat_bucket_s {
    ngx_rbtree_node_t                  node;
    ngx_stream_stat_bucket_t          *next;
    ngx_str_t                          key;
    ngx_array_t                       *group_values;
    int64_t                           *metrics;
};


typedef struct {
    ngx_stream_stat_definition_t      *definition;
    ngx_uint_t                         active;
    time_t                             window_start;
    time_t                             window_end;
    time_t                             interval;
    ngx_int_t                          max_buckets;
    ngx_rbtree_t                       buckets;
    ngx_rbtree_node_t                  sentinel;
    ngx_stream_stat_bucket_t          *bucket_list;
    ngx_uint_t                         bucket_count;
    ngx_flag_t                         limit_warned;
    ngx_event_t                        timer;
    ngx_pool_t                        *pool;
    ngx_array_t                       *active_sinks;
    ngx_log_t                         *log;
} ngx_stream_stat_runtime_t;


typedef struct {
    ngx_log_t                         *log;
    time_t                             interval;
    ngx_int_t                          max_buckets;
    ngx_array_t                       *definitions;
    ngx_array_t                       *all_sinks;
    ngx_array_t                       *runtimes;
} ngx_stream_stat_main_conf_t;


typedef struct ngx_stream_stat_srv_conf_s {
    ngx_array_t                       *sinks;
#if (NGX_EXPR)
    struct ngx_stream_stat_srv_conf_s *parent;
#endif
} ngx_stream_stat_srv_conf_t;


static ngx_int_t ngx_stream_stat_init(ngx_conf_t *cf);
static ngx_int_t ngx_stream_stat_init_process(ngx_cycle_t *cycle);
static void ngx_stream_stat_exit_process(ngx_cycle_t *cycle);
static ngx_int_t ngx_stream_stat_session_handler(ngx_stream_session_t *s);

static char *ngx_stream_stat_time_field(ngx_conf_t *cf, ngx_command_t *cmd,
    void *conf);
static char *ngx_stream_stat_group_field(ngx_conf_t *cf, ngx_command_t *cmd,
    void *conf);
static char *ngx_stream_stat_metric_field(ngx_conf_t *cf, ngx_command_t *cmd,
    void *conf);
static char *ngx_stream_stat_log(ngx_conf_t *cf, ngx_command_t *cmd,
    void *conf);
static void *ngx_stream_stat_create_main_conf(ngx_conf_t *cf);
static char *ngx_stream_stat_init_main_conf(ngx_conf_t *cf, void *conf);
static void *ngx_stream_stat_create_srv_conf(ngx_conf_t *cf);
static char *ngx_stream_stat_merge_srv_conf(ngx_conf_t *cf, void *parent,
    void *child);

static ngx_stream_stat_definition_t *ngx_stream_stat_get_definition(
    ngx_stream_stat_main_conf_t *smcf, ngx_str_t *name);
static ngx_stream_stat_definition_t *ngx_stream_stat_create_definition(
    ngx_conf_t *cf, ngx_stream_stat_main_conf_t *smcf, ngx_str_t *name);
static ngx_int_t ngx_stream_stat_duplicate_field(ngx_conf_t *cf,
    ngx_stream_stat_definition_t *def, ngx_str_t *name);
static ngx_int_t ngx_stream_stat_compile_value(ngx_conf_t *cf,
    ngx_str_t *value, ngx_stream_complex_value_t *complex);
static ngx_int_t ngx_stream_stat_parse_timezone(ngx_conf_t *cf,
    ngx_str_t *value, ngx_uint_t *timezone, ngx_int_t *offset);
static ngx_int_t ngx_stream_stat_parse_int64(ngx_str_t *value,
    int64_t *number);
static int64_t ngx_stream_stat_add_int64(int64_t left, int64_t right);

static ngx_stream_stat_runtime_t *ngx_stream_stat_get_runtime(
    ngx_stream_stat_main_conf_t *smcf, ngx_stream_stat_definition_t *def,
    time_t now);
static void ngx_stream_stat_timer_handler(ngx_event_t *ev);
static void ngx_stream_stat_next_window(ngx_stream_stat_runtime_t *runtime,
    time_t now);
static void ngx_stream_stat_flush_runtime(ngx_stream_stat_runtime_t *runtime);
static ngx_int_t ngx_stream_stat_reset_runtime(
    ngx_stream_stat_runtime_t *runtime);
static ngx_int_t ngx_stream_stat_update(ngx_stream_session_t *s,
    ngx_stream_stat_runtime_t *runtime);
static ngx_int_t ngx_stream_stat_get_bucket(
    ngx_stream_stat_runtime_t *runtime, ngx_array_t *values, ngx_pool_t *pool,
    ngx_stream_stat_bucket_t **result);
static void ngx_stream_stat_rbtree_insert_value(ngx_rbtree_node_t *temp,
    ngx_rbtree_node_t *node, ngx_rbtree_node_t *sentinel);
static ngx_int_t ngx_stream_stat_mark_sink(ngx_stream_stat_runtime_t *runtime,
    ngx_stream_stat_sink_t *sink);
static ngx_int_t ngx_stream_stat_write_sink(
    ngx_stream_stat_runtime_t *runtime, ngx_stream_stat_sink_t *sink);
static ngx_int_t ngx_stream_stat_format_time(time_t value,
    ngx_stream_stat_time_field_t *field, u_char *buf, size_t size,
    ngx_str_t *output);
static u_char *ngx_stream_stat_escape_default(u_char *p, u_char *last,
    ngx_str_t *value, ngx_flag_t quote);
static ngx_int_t ngx_stream_stat_key_equal(ngx_str_t *a, ngx_str_t *b);


static ngx_command_t  ngx_stream_stat_commands[] = {

    { ngx_string("stat_time_field"),
      NGX_STREAM_MAIN_CONF|NGX_CONF_2MORE,
      ngx_stream_stat_time_field,
      NGX_STREAM_MAIN_CONF_OFFSET,
      0,
      NULL },

    { ngx_string("stat_group_field"),
      NGX_STREAM_MAIN_CONF|NGX_CONF_2MORE,
      ngx_stream_stat_group_field,
      NGX_STREAM_MAIN_CONF_OFFSET,
      0,
      NULL },

    { ngx_string("stat_metric_field"),
      NGX_STREAM_MAIN_CONF|NGX_CONF_TAKE3,
      ngx_stream_stat_metric_field,
      NGX_STREAM_MAIN_CONF_OFFSET,
      0,
      NULL },

    { ngx_string("stat_log"),
      NGX_STREAM_MAIN_CONF|NGX_STREAM_SRV_CONF
#if (NGX_EXPR)
                        |NGX_STREAM_MAIN_WHEN_CONF|NGX_STREAM_SRV_WHEN_CONF
#endif
                        |NGX_CONF_1MORE,
      ngx_stream_stat_log,
      NGX_STREAM_SRV_CONF_OFFSET,
      0,
      NULL },

    { ngx_string("stat_interval"),
      NGX_STREAM_MAIN_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_sec_slot,
      NGX_STREAM_MAIN_CONF_OFFSET,
      offsetof(ngx_stream_stat_main_conf_t, interval),
      NULL },

    { ngx_string("stat_max_buckets"),
      NGX_STREAM_MAIN_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_num_slot,
      NGX_STREAM_MAIN_CONF_OFFSET,
      offsetof(ngx_stream_stat_main_conf_t, max_buckets),
      NULL },

      ngx_null_command
};


static ngx_stream_module_t  ngx_stream_stat_module_ctx = {
    NULL,                                  /* preconfiguration */
    ngx_stream_stat_init,                  /* postconfiguration */

    ngx_stream_stat_create_main_conf,      /* create main configuration */
    ngx_stream_stat_init_main_conf,        /* init main configuration */

    ngx_stream_stat_create_srv_conf,       /* create server configuration */
    ngx_stream_stat_merge_srv_conf         /* merge server configuration */
};


ngx_module_t  ngx_stream_stat_module = {
    NGX_MODULE_V1,
    &ngx_stream_stat_module_ctx,           /* module context */
    ngx_stream_stat_commands,              /* module directives */
    NGX_STREAM_MODULE,                     /* module type */
    NULL,                                  /* init master */
    NULL,                                  /* init module */
    ngx_stream_stat_init_process,          /* init process */
    NULL,                                  /* init thread */
    NULL,                                  /* exit thread */
    ngx_stream_stat_exit_process,          /* exit process */
    NULL,                                  /* exit master */
    NGX_MODULE_V1_PADDING
};


static ngx_int_t
ngx_stream_stat_init(ngx_conf_t *cf)
{
    ngx_stream_handler_pt       *handler;
    ngx_stream_core_main_conf_t *cmcf;

    cmcf = ngx_stream_conf_get_module_main_conf(cf, ngx_stream_core_module);
    handler = ngx_array_push(&cmcf->phases[NGX_STREAM_LOG_PHASE].handlers);
    if (handler == NULL) {
        return NGX_ERROR;
    }

    *handler = ngx_stream_stat_session_handler;
    return NGX_OK;
}


static void *
ngx_stream_stat_create_main_conf(ngx_conf_t *cf)
{
    ngx_stream_stat_main_conf_t  *smcf;

    smcf = ngx_pcalloc(cf->pool, sizeof(ngx_stream_stat_main_conf_t));
    if (smcf == NULL) {
        return NULL;
    }

    smcf->log = &cf->cycle->new_log;
    smcf->interval = NGX_CONF_UNSET;
    smcf->max_buckets = NGX_CONF_UNSET;

    return smcf;
}


static void *
ngx_stream_stat_create_srv_conf(ngx_conf_t *cf)
{
    ngx_stream_stat_srv_conf_t  *sscf;

    sscf = ngx_pcalloc(cf->pool, sizeof(ngx_stream_stat_srv_conf_t));
    if (sscf == NULL) {
        return NULL;
    }

    return sscf;
}


static char *
ngx_stream_stat_merge_srv_conf(ngx_conf_t *cf, void *parent, void *child)
{
    ngx_stream_stat_srv_conf_t  *prev = parent;
    ngx_stream_stat_srv_conf_t  *sscf = child;

#if (NGX_EXPR)
    sscf->parent = prev;
#else
    if (sscf->sinks == NULL) {
        sscf->sinks = prev->sinks;
    }
#endif

    return NGX_CONF_OK;
}


static ngx_stream_stat_definition_t *
ngx_stream_stat_get_definition(ngx_stream_stat_main_conf_t *smcf,
    ngx_str_t *name)
{
    ngx_stream_stat_definition_t  *definitions;
    ngx_uint_t                     i;

    if (smcf->definitions == NULL) {
        return NULL;
    }

    definitions = smcf->definitions->elts;
    for (i = 0; i < smcf->definitions->nelts; i++) {
        if (ngx_stream_stat_key_equal(&definitions[i].name, name)) {
            return &definitions[i];
        }
    }

    return NULL;
}


static ngx_stream_stat_definition_t *
ngx_stream_stat_create_definition(ngx_conf_t *cf,
    ngx_stream_stat_main_conf_t *smcf, ngx_str_t *name)
{
    ngx_stream_stat_definition_t  *def;

    if (smcf->definitions == NULL) {
        smcf->definitions = ngx_array_create(
            cf->pool, 2, sizeof(ngx_stream_stat_definition_t));
        if (smcf->definitions == NULL) {
            return NULL;
        }
    }

    def = ngx_array_push(smcf->definitions);
    if (def == NULL) {
        return NULL;
    }

    ngx_memzero(def, sizeof(ngx_stream_stat_definition_t));
    def->name = *name;
    def->time_fields = ngx_array_create(cf->pool, 2,
                                        sizeof(ngx_stream_stat_time_field_t));
    def->group_fields = ngx_array_create(cf->pool, 2,
                                         sizeof(ngx_stream_stat_group_field_t));
    def->metric_fields = ngx_array_create(
        cf->pool, 2, sizeof(ngx_stream_stat_metric_field_t));
    if (def->time_fields == NULL || def->group_fields == NULL
        || def->metric_fields == NULL)
    {
        return NULL;
    }

    return def;
}


static ngx_int_t
ngx_stream_stat_duplicate_field(ngx_conf_t *cf,
    ngx_stream_stat_definition_t *def, ngx_str_t *name)
{
    ngx_stream_stat_time_field_t    *time;
    ngx_stream_stat_group_field_t   *group;
    ngx_stream_stat_metric_field_t  *metric;
    ngx_uint_t                       i;

    time = def->time_fields->elts;
    for (i = 0; i < def->time_fields->nelts; i++) {
        if (ngx_stream_stat_key_equal(&time[i].name, name)) {
            goto duplicate;
        }
    }

    group = def->group_fields->elts;
    for (i = 0; i < def->group_fields->nelts; i++) {
        if (ngx_stream_stat_key_equal(&group[i].name, name)) {
            goto duplicate;
        }
    }

    metric = def->metric_fields->elts;
    for (i = 0; i < def->metric_fields->nelts; i++) {
        if (ngx_stream_stat_key_equal(&metric[i].name, name)) {
            goto duplicate;
        }
    }

    return NGX_OK;

duplicate:

    ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                       "duplicate stat field \"%V\" in stat \"%V\"",
                       name, &def->name);
    return NGX_ERROR;
}


static ngx_int_t
ngx_stream_stat_compile_value(ngx_conf_t *cf, ngx_str_t *value,
    ngx_stream_complex_value_t *complex)
{
    ngx_stream_compile_complex_value_t  ccv;

    ngx_memzero(&ccv, sizeof(ngx_stream_compile_complex_value_t));
    ccv.cf = cf;
    ccv.value = value;
    ccv.complex_value = complex;
    return ngx_stream_compile_complex_value(&ccv);
}


static char *
ngx_stream_stat_time_field(ngx_conf_t *cf, ngx_command_t *cmd, void *conf)
{
    ngx_stream_stat_main_conf_t *smcf = conf;

    ngx_int_t                     offset;
    ngx_str_t                    *value;
    ngx_str_t                     option;
    ngx_str_t                     default_format, format;
    ngx_uint_t                    i, j, type, type_seen, format_seen;
    ngx_uint_t                    timezone, timezone_seen, quote_seen;
    ngx_stream_stat_definition_t *def;
    ngx_stream_stat_time_field_t *field, *fields;

    value = cf->args->elts;
    if (cf->args->nelts < 4) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "stat_time_field requires field parameters");
        return NGX_CONF_ERROR;
    }

    ngx_str_set(&default_format, "%d/%b/%Y:%H:%M:%S %z");
    format = default_format;
    type_seen = 0;
    format_seen = 0;
    timezone_seen = 0;
    quote_seen = 0;
    type = NGX_STREAM_STAT_TIME_START;
    timezone = NGX_STREAM_STAT_TZ_LOCAL;
    offset = 0;

    def = ngx_stream_stat_get_definition(smcf, &value[1]);
    if (def == NULL) {
        def = ngx_stream_stat_create_definition(cf, smcf, &value[1]);
        if (def == NULL) {
            return NGX_CONF_ERROR;
        }
    }

    if (ngx_stream_stat_duplicate_field(cf, def, &value[2]) != NGX_OK) {
        return NGX_CONF_ERROR;
    }

    for (i = 3; i < cf->args->nelts; i++) {
        if (value[i].len > 7
            && ngx_strncmp(value[i].data, "format=", 7) == 0)
        {
            if (format_seen) {
                goto duplicate_parameter;
            }

            format_seen = 1;
            option.len = value[i].len - 7;
            option.data = value[i].data + 7;
            if (option.len >= 2 && option.data[0] == '"'
                && option.data[option.len - 1] == '"')
            {
                option.data++;
                option.len -= 2;
            }

            if (option.len == 0) {
                goto invalid_parameter;
            }

            if (option.len >= 2048) {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "stat_time_field format is too long");
                return NGX_CONF_ERROR;
            }

            format = option;

        } else if (value[i].len > 9
                   && ngx_strncmp(value[i].data, "timezone=", 9) == 0)
        {
            if (timezone_seen) {
                goto duplicate_parameter;
            }

            timezone_seen = 1;
            option.len = value[i].len - 9;
            option.data = value[i].data + 9;
            if (ngx_stream_stat_parse_timezone(cf, &option, &timezone,
                                                &offset) != NGX_OK)
            {
                return NGX_CONF_ERROR;
            }

        } else if (value[i].len > 6
                   && ngx_strncmp(value[i].data, "quote=", 6) == 0)
        {
            if (quote_seen) {
                goto duplicate_parameter;
            }

            option.len = value[i].len - 6;
            option.data = value[i].data + 6;
            if (ngx_strcmp(option.data, "on") == 0) {
                quote_seen = 2;

            } else if (ngx_strcmp(option.data, "off") == 0) {
                quote_seen = 1;

            } else {
                goto invalid_parameter;
            }

        } else if (value[i].len > 5
                   && ngx_strncmp(value[i].data, "type=", 5) == 0)
        {
            if (type_seen) {
                goto duplicate_parameter;
            }

            type_seen = 1;
            option.len = value[i].len - 5;
            option.data = value[i].data + 5;
            if (ngx_strcmp(option.data, "start") == 0) {
                type = NGX_STREAM_STAT_TIME_START;

            } else if (ngx_strcmp(option.data, "end") == 0) {
                type = NGX_STREAM_STAT_TIME_END;

            } else if (ngx_strcmp(option.data, "interval") == 0) {
                type = NGX_STREAM_STAT_TIME_INTERVAL;

            } else {
                goto invalid_parameter;
            }

        } else {
            goto invalid_parameter;
        }
    }

    if (!type_seen) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "stat_time_field requires type");
        return NGX_CONF_ERROR;
    }

    if (type == NGX_STREAM_STAT_TIME_INTERVAL
        && (format_seen || timezone_seen || quote_seen))
    {
        ngx_conf_log_error(
            NGX_LOG_EMERG, cf, 0,
            "format, timezone and quote are not allowed for "
            "interval time fields");
        return NGX_CONF_ERROR;
    }

    fields = def->time_fields->elts;
    for (j = 0; j < def->time_fields->nelts; j++) {
        if (fields[j].type == type) {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "duplicate stat time type in stat \"%V\"",
                               &def->name);
            return NGX_CONF_ERROR;
        }
    }

    field = ngx_array_push(def->time_fields);
    if (field == NULL) {
        return NGX_CONF_ERROR;
    }

    ngx_memzero(field, sizeof(ngx_stream_stat_time_field_t));
    field->name = value[2];
    field->format = format;
    field->type = type;
    field->timezone = timezone;
    field->timezone_offset = offset;
    field->quote = (quote_seen == 2);

    return NGX_CONF_OK;

duplicate_parameter:

    ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                       "duplicate parameter in \"stat_time_field\" directive");
    return NGX_CONF_ERROR;

invalid_parameter:

    ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                       "invalid parameter \"%V\"", &value[i]);
    return NGX_CONF_ERROR;
}


static char *
ngx_stream_stat_group_field(ngx_conf_t *cf, ngx_command_t *cmd, void *conf)
{
    ngx_stream_stat_main_conf_t   *smcf = conf;
    ngx_stream_stat_definition_t  *def;
    ngx_stream_stat_group_field_t *field;
    ngx_str_t                     *value;
    ngx_str_t                      option;
    ngx_uint_t                     i, quote_seen;

    value = cf->args->elts;
    if (cf->args->nelts < 4) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "stat_group_field requires a value");
        return NGX_CONF_ERROR;
    }

    quote_seen = 0;
    def = ngx_stream_stat_get_definition(smcf, &value[1]);
    if (def == NULL) {
        def = ngx_stream_stat_create_definition(cf, smcf, &value[1]);
        if (def == NULL) {
            return NGX_CONF_ERROR;
        }
    }

    if (ngx_stream_stat_duplicate_field(cf, def, &value[2]) != NGX_OK) {
        return NGX_CONF_ERROR;
    }

    for (i = 4; i < cf->args->nelts; i++) {
        if (value[i].len <= 6
            || ngx_strncmp(value[i].data, "quote=", 6) != 0
            || quote_seen)
        {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "invalid parameter \"%V\"", &value[i]);
            return NGX_CONF_ERROR;
        }

        option.len = value[i].len - 6;
        option.data = value[i].data + 6;
        if (ngx_strcmp(option.data, "on") == 0) {
            quote_seen = 2;

        } else if (ngx_strcmp(option.data, "off") == 0) {
            quote_seen = 1;

        } else {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "invalid parameter \"%V\"", &value[i]);
            return NGX_CONF_ERROR;
        }
    }

    field = ngx_array_push(def->group_fields);
    if (field == NULL) {
        return NGX_CONF_ERROR;
    }

    ngx_memzero(field, sizeof(ngx_stream_stat_group_field_t));
    field->name = value[2];
    field->quote = (quote_seen == 2);
    if (ngx_stream_stat_compile_value(cf, &value[3], &field->value) != NGX_OK) {
        return NGX_CONF_ERROR;
    }

    return NGX_CONF_OK;
}


static char *
ngx_stream_stat_metric_field(ngx_conf_t *cf, ngx_command_t *cmd, void *conf)
{
    ngx_stream_stat_main_conf_t    *smcf = conf;
    ngx_stream_stat_definition_t   *def;
    ngx_stream_stat_metric_field_t *field;
    ngx_str_t                      *value;

    value = cf->args->elts;
    def = ngx_stream_stat_get_definition(smcf, &value[1]);
    if (def == NULL) {
        def = ngx_stream_stat_create_definition(cf, smcf, &value[1]);
        if (def == NULL) {
            return NGX_CONF_ERROR;
        }
    }

    if (ngx_stream_stat_duplicate_field(cf, def, &value[2]) != NGX_OK) {
        return NGX_CONF_ERROR;
    }

    field = ngx_array_push(def->metric_fields);
    if (field == NULL) {
        return NGX_CONF_ERROR;
    }

    ngx_memzero(field, sizeof(ngx_stream_stat_metric_field_t));
    field->name = value[2];
    if (ngx_stream_stat_compile_value(cf, &value[3], &field->value) != NGX_OK) {
        return NGX_CONF_ERROR;
    }

    return NGX_CONF_OK;
}


static char *
ngx_stream_stat_log(ngx_conf_t *cf, ngx_command_t *cmd, void *conf)
{
    ngx_stream_stat_srv_conf_t   *sscf = conf;

    ngx_stream_stat_main_conf_t  *smcf;
    ngx_stream_stat_sink_t       *sink;
    ngx_stream_stat_sink_t      **entry;
    ngx_array_t                 **sinks;
    ngx_str_t                    *value;
    ngx_uint_t                    i, format_seen;

    value = cf->args->elts;
    smcf = ngx_stream_conf_get_module_main_conf(cf, ngx_stream_stat_module);

    if (value[1].len == 3 && ngx_strncmp(value[1].data, "off", 3) == 0) {
        if (cf->args->nelts != 2) {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "invalid parameter \"%V\"", &value[2]);
            return NGX_CONF_ERROR;
        }

    } else if (cf->args->nelts < 3) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "stat_log requires path and stat name");
        return NGX_CONF_ERROR;
    }

    sinks = &sscf->sinks;

    if (*sinks == NULL) {
        *sinks = ngx_array_create(cf->pool, 2,
                                  sizeof(ngx_stream_stat_sink_t *));
        if (*sinks == NULL) {
            return NGX_CONF_ERROR;
        }
    }

    sink = ngx_pcalloc(cf->pool, sizeof(ngx_stream_stat_sink_t));
    if (sink == NULL) {
        return NGX_CONF_ERROR;
    }

    entry = ngx_array_push(*sinks);
    if (entry == NULL) {
        return NGX_CONF_ERROR;
    }

    *entry = sink;

#if (NGX_EXPR)
    sink->expr_id = ngx_expr_get_associated_when_id(cf);
#endif

    if (value[1].len == 3 && ngx_strncmp(value[1].data, "off", 3) == 0) {
        sink->off = 1;

    } else {
        sink->path = value[1];
        if (ngx_conf_full_name(cf->cycle, &sink->path, 0) != NGX_OK) {
            return NGX_CONF_ERROR;
        }

        sink->stat_name = value[2];
        sink->format = NGX_STREAM_STAT_FORMAT_DEFAULT;
        format_seen = 0;
        for (i = 3; i < cf->args->nelts; i++) {
            if (value[i].len <= 7
                || ngx_strncmp(value[i].data, "format=", 7) != 0
                || format_seen)
            {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "invalid parameter \"%V\"", &value[i]);
                return NGX_CONF_ERROR;
            }

            format_seen = 1;
            if (ngx_strcmp(value[i].data + 7, "json") == 0) {
                sink->format = NGX_STREAM_STAT_FORMAT_JSON;

            } else if (ngx_strcmp(value[i].data + 7, "default") != 0) {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "invalid stat_log format \"%s\"",
                                   value[i].data + 7);
                return NGX_CONF_ERROR;
            }
        }
    }

    if (smcf->all_sinks == NULL) {
        smcf->all_sinks = ngx_array_create(cf->pool, 4,
                                           sizeof(ngx_stream_stat_sink_t *));
        if (smcf->all_sinks == NULL) {
            return NGX_CONF_ERROR;
        }
    }

    entry = ngx_array_push(smcf->all_sinks);
    if (entry == NULL) {
        return NGX_CONF_ERROR;
    }

    *entry = sink;
    return NGX_CONF_OK;
}


static char *
ngx_stream_stat_init_main_conf(ngx_conf_t *cf, void *conf)
{
    ngx_stream_stat_main_conf_t *smcf = conf;

    ngx_uint_t                i;
    ngx_stream_stat_sink_t  **sinks;
    ngx_stream_stat_sink_t   *sink;

    ngx_conf_init_value(smcf->max_buckets, 0);

    ngx_conf_init_value(smcf->interval, 60);
    if (smcf->interval <= 0) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "stat_interval must be greater than zero");
        return NGX_CONF_ERROR;
    }

    /* Timer differences must fit in signed ngx_int_t milliseconds. */
    if (smcf->interval > (time_t) (NGX_MAX_INT_T_VALUE / 1000)) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "stat_interval is too large");
        return NGX_CONF_ERROR;
    }

    sinks = smcf->all_sinks ? smcf->all_sinks->elts : NULL;
    for (i = 0; sinks && i < smcf->all_sinks->nelts; i++) {
        sink = sinks[i];
        if (sink->off) {
            continue;
        }

        sink->stat = ngx_stream_stat_get_definition(smcf, &sink->stat_name);
        if (sink->stat == NULL) {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "unknown stat \"%V\" in stat_log",
                               &sink->stat_name);
            return NGX_CONF_ERROR;
        }
    }

    return NGX_CONF_OK;
}


static ngx_int_t
ngx_stream_stat_parse_timezone(ngx_conf_t *cf, ngx_str_t *value,
    ngx_uint_t *timezone, ngx_int_t *offset)
{
    ngx_int_t  hours, minutes;

    if (ngx_strcmp(value->data, "local") == 0) {
        *timezone = NGX_STREAM_STAT_TZ_LOCAL;
        *offset = 0;
        return NGX_OK;
    }

    if (ngx_strcmp(value->data, "gmt") == 0) {
        *timezone = NGX_STREAM_STAT_TZ_GMT;
        *offset = 0;
        return NGX_OK;
    }

    if (value->len != 8 || ngx_strncmp(value->data, "gmt", 3) != 0
        || (value->data[3] != '+' && value->data[3] != '-'))
    {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "invalid timezone \"%V\"", value);
        return NGX_ERROR;
    }

    if (value->data[4] < '0' || value->data[4] > '9'
        || value->data[5] < '0' || value->data[5] > '9'
        || value->data[6] < '0' || value->data[6] > '9'
        || value->data[7] < '0' || value->data[7] > '9')
    {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "invalid timezone \"%V\"", value);
        return NGX_ERROR;
    }

    hours = (value->data[4] - '0') * 10 + value->data[5] - '0';
    minutes = (value->data[6] - '0') * 10 + value->data[7] - '0';
    if (hours > 23 || minutes > 59) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "invalid timezone \"%V\"", value);
        return NGX_ERROR;
    }

    *timezone = NGX_STREAM_STAT_TZ_OFFSET;
    *offset = (hours * 60 + minutes) * 60;
    if (value->data[3] == '-') {
        *offset = -*offset;
    }

    return NGX_OK;
}


static ngx_int_t
ngx_stream_stat_key_equal(ngx_str_t *a, ngx_str_t *b)
{
    return a->len == b->len
           && (a->len == 0 || ngx_memcmp(a->data, b->data, a->len) == 0);
}


static ngx_int_t
ngx_stream_stat_parse_int64(ngx_str_t *value, int64_t *number)
{
    uint64_t    limit, n;
    ngx_uint_t  i, negative;
    u_char      ch;

    if (value->len == 0) {
        return NGX_ERROR;
    }

    i = 0;
    negative = 0;
    if (value->data[0] == '-' || value->data[0] == '+') {
        negative = value->data[0] == '-';
        i++;
    }

    if (i == value->len) {
        return NGX_ERROR;
    }

    limit = negative ? ((uint64_t) INT64_MAX + 1) : (uint64_t) INT64_MAX;
    n = 0;
    for (/* void */; i < value->len; i++) {
        ch = value->data[i];
        if (ch < '0' || ch > '9') {
            return NGX_ERROR;
        }

        if (n > (limit - (ch - '0')) / 10) {
            return NGX_ERROR;
        }

        n = n * 10 + (ch - '0');
    }

    if (negative) {
        if (n == (uint64_t) INT64_MAX + 1) {
            *number = INT64_MIN;

        } else {
            *number = -(int64_t) n;
        }

    } else {
        *number = (int64_t) n;
    }

    return NGX_OK;
}


static int64_t
ngx_stream_stat_add_int64(int64_t left, int64_t right)
{
    if (right > 0 && left > INT64_MAX - right) {
        return INT64_MAX;
    }

    if (right < 0 && left < INT64_MIN - right) {
        return INT64_MIN;
    }

    return left + right;
}


static ngx_int_t
ngx_stream_stat_init_process(ngx_cycle_t *cycle)
{
    ngx_stream_stat_main_conf_t  *smcf;

    smcf = ngx_stream_cycle_get_module_main_conf(cycle,
                                                 ngx_stream_stat_module);
    if (smcf == NULL) {
        return NGX_OK;
    }

    smcf->log = cycle->log;

    smcf->runtimes = ngx_array_create(cycle->pool, 2,
                                      sizeof(ngx_stream_stat_runtime_t *));
    if (smcf->runtimes == NULL) {
        return NGX_ERROR;
    }

    return NGX_OK;
}


static void
ngx_stream_stat_exit_process(ngx_cycle_t *cycle)
{
    ngx_stream_stat_main_conf_t  *smcf;
    ngx_stream_stat_runtime_t   **runtimes;
    ngx_uint_t                    i;
    time_t                        now;

    smcf = ngx_stream_cycle_get_module_main_conf(cycle,
                                                 ngx_stream_stat_module);
    if (smcf == NULL || smcf->runtimes == NULL) {
        return;
    }

    now = ngx_time();
    runtimes = smcf->runtimes->elts;
    for (i = 0; i < smcf->runtimes->nelts; i++) {
        if (runtimes[i] == NULL) {
            continue;
        }

        if (runtimes[i]->timer.timer_set) {
            ngx_del_timer(&runtimes[i]->timer);
        }

        if (!runtimes[i]->active) {
            goto free_runtime;
        }

        if (now >= runtimes[i]->window_end) {
            ngx_stream_stat_flush_runtime(runtimes[i]);
            if (ngx_stream_stat_reset_runtime(runtimes[i]) != NGX_OK) {
                goto free_runtime;
            }

            while (runtimes[i]->window_end <= now) {
                runtimes[i]->window_start = runtimes[i]->window_end;
                runtimes[i]->window_end += runtimes[i]->interval;
            }
        }

        if (runtimes[i]->bucket_count != 0
            && now < runtimes[i]->window_end)
        {
            runtimes[i]->window_end = now;
        }

        ngx_stream_stat_flush_runtime(runtimes[i]);

free_runtime:

        if (runtimes[i]->pool != NULL) {
            ngx_destroy_pool(runtimes[i]->pool);
        }

        ngx_free(runtimes[i]);
    }
}


static ngx_stream_stat_runtime_t *
ngx_stream_stat_get_runtime(ngx_stream_stat_main_conf_t *smcf,
    ngx_stream_stat_definition_t *def, time_t now)
{
    ngx_uint_t                   i;
    ngx_msec_t                   delay;
    ngx_stream_stat_runtime_t  **runtimes;
    ngx_stream_stat_runtime_t   *runtime;

    runtimes = smcf->runtimes ? smcf->runtimes->elts : NULL;
    for (i = 0; runtimes && i < smcf->runtimes->nelts; i++) {
        if (runtimes[i]->definition == def) {
            if (!runtimes[i]->active) {
                runtimes[i]->pool = ngx_create_pool(4096, smcf->log);
                if (runtimes[i]->pool == NULL) {
                    return NULL;
                }

                runtimes[i]->active_sinks = ngx_array_create(
                    runtimes[i]->pool, 2, sizeof(ngx_stream_stat_sink_t *));
                if (runtimes[i]->active_sinks == NULL) {
                    ngx_destroy_pool(runtimes[i]->pool);
                    runtimes[i]->pool = NULL;
                    return NULL;
                }

                ngx_rbtree_init(&runtimes[i]->buckets,
                                &runtimes[i]->sentinel,
                                ngx_stream_stat_rbtree_insert_value);
                runtimes[i]->bucket_list = NULL;
                runtimes[i]->bucket_count = 0;
                runtimes[i]->window_start = now;
                runtimes[i]->window_end = now + runtimes[i]->interval;
                runtimes[i]->active = 1;
                ngx_add_timer(&runtimes[i]->timer,
                              (ngx_msec_t) (runtimes[i]->interval * 1000));
            }

            if (now >= runtimes[i]->window_end) {
                ngx_stream_stat_next_window(runtimes[i], now);
            }

            return runtimes[i];
        }
    }

    runtime = ngx_calloc(sizeof(ngx_stream_stat_runtime_t), smcf->log);
    if (runtime == NULL) {
        return NULL;
    }

    runtime->definition = def;
    runtime->active = 1;
    runtime->window_start = now;
    runtime->interval = smcf->interval;
    runtime->max_buckets = smcf->max_buckets;
    runtime->window_end = now + runtime->interval;
    runtime->log = smcf->log;
    runtime->pool = ngx_create_pool(4096, smcf->log);
    if (runtime->pool == NULL) {
        ngx_free(runtime);
        return NULL;
    }

    runtime->active_sinks = ngx_array_create(runtime->pool, 2,
                                             sizeof(ngx_stream_stat_sink_t *));
    if (runtime->active_sinks == NULL) {
        ngx_destroy_pool(runtime->pool);
        ngx_free(runtime);
        return NULL;
    }

    ngx_rbtree_init(&runtime->buckets, &runtime->sentinel,
                    ngx_stream_stat_rbtree_insert_value);
    runtime->timer.data = runtime;
    runtime->timer.handler = ngx_stream_stat_timer_handler;
    runtime->timer.log = smcf->log;
    runtime->timer.cancelable = 1;
    if (smcf->runtimes == NULL) {
        smcf->runtimes = ngx_array_create(ngx_cycle->pool, 2,
                                          sizeof(ngx_stream_stat_runtime_t *));
        if (smcf->runtimes == NULL) {
            ngx_destroy_pool(runtime->pool);
            ngx_free(runtime);
            return NULL;
        }
    }

    runtimes = ngx_array_push(smcf->runtimes);
    if (runtimes == NULL) {
        ngx_destroy_pool(runtime->pool);
        ngx_free(runtime);
        return NULL;
    }

    *runtimes = runtime;
    delay = (ngx_msec_t) (runtime->interval * 1000);
    ngx_add_timer(&runtime->timer, delay ? delay : 1);
    return runtime;
}


static void
ngx_stream_stat_timer_handler(ngx_event_t *ev)
{
    ngx_stream_stat_runtime_t  *runtime;
    time_t                      now;

    runtime = ev->data;
    if (runtime == NULL || !runtime->active) {
        return;
    }

    now = ngx_time();
    if (now < runtime->window_end) {
        ngx_add_timer(ev,
                      (ngx_msec_t) ((runtime->window_end - now) * 1000));
        return;
    }

    ngx_stream_stat_next_window(runtime, now);
}


static void
ngx_stream_stat_next_window(ngx_stream_stat_runtime_t *runtime, time_t now)
{
    ngx_msec_t  delay;

    if (runtime->timer.timer_set) {
        ngx_del_timer(&runtime->timer);
    }

    ngx_stream_stat_flush_runtime(runtime);
    if (ngx_stream_stat_reset_runtime(runtime) != NGX_OK) {
        return;
    }

    while (runtime->window_end <= now) {
        runtime->window_start = runtime->window_end;
        runtime->window_end += runtime->interval;
    }

    if (!ngx_exiting) {
        delay = (ngx_msec_t) ((runtime->window_end - now) * 1000);
        ngx_add_timer(&runtime->timer, delay ? delay : 1);
    }
}


static ngx_int_t
ngx_stream_stat_reset_runtime(ngx_stream_stat_runtime_t *runtime)
{
    ngx_destroy_pool(runtime->pool);
    runtime->pool = ngx_create_pool(4096, runtime->log);
    runtime->bucket_list = NULL;
    runtime->bucket_count = 0;
    runtime->limit_warned = 0;
    if (runtime->pool == NULL) {
        runtime->active = 0;
        runtime->active_sinks = NULL;
        return NGX_ERROR;
    }

    runtime->active_sinks = ngx_array_create(runtime->pool, 2,
                                             sizeof(ngx_stream_stat_sink_t *));
    if (runtime->active_sinks == NULL) {
        ngx_destroy_pool(runtime->pool);
        runtime->pool = NULL;
        runtime->active = 0;
        return NGX_ERROR;
    }

    ngx_rbtree_init(&runtime->buckets, &runtime->sentinel,
                    ngx_stream_stat_rbtree_insert_value);

    return NGX_OK;
}


static ngx_int_t
ngx_stream_stat_mark_sink(ngx_stream_stat_runtime_t *runtime,
    ngx_stream_stat_sink_t *sink)
{
    ngx_stream_stat_sink_t  **sinks;
    ngx_stream_stat_sink_t  **entry;
    ngx_uint_t                i;

    if (runtime->active_sinks == NULL) {
        return NGX_ERROR;
    }

    sinks = runtime->active_sinks->elts;
    for (i = 0; i < runtime->active_sinks->nelts; i++) {
        if (sinks[i] == sink
            || (sinks[i]->format == sink->format
                && sinks[i]->path.len == sink->path.len
                && ngx_memcmp(sinks[i]->path.data, sink->path.data,
                              sink->path.len)
                   == 0))
        {
            return NGX_OK;
        }
    }

    entry = ngx_array_push(runtime->active_sinks);
    if (entry == NULL) {
        return NGX_ERROR;
    }

    *entry = sink;
    return NGX_OK;
}


static ngx_int_t
ngx_stream_stat_update(ngx_stream_session_t *s,
    ngx_stream_stat_runtime_t *runtime)
{
    int64_t                         number;
    ngx_str_t                       *values, value;
    ngx_uint_t                       i;
    ngx_array_t                      values_array;
    ngx_stream_stat_bucket_t        *bucket;
    ngx_stream_stat_definition_t    *def;
    ngx_stream_stat_group_field_t   *groups;
    ngx_stream_stat_metric_field_t  *metrics;

    def = runtime->definition;
    if (ngx_array_init(&values_array, s->connection->pool,
                       def->group_fields->nelts, sizeof(ngx_str_t))
        != NGX_OK)
    {
        return NGX_ERROR;
    }

    groups = def->group_fields->elts;
    for (i = 0; i < def->group_fields->nelts; i++) {
        values = ngx_array_push(&values_array);
        if (values == NULL
            || ngx_stream_complex_value(s, &groups[i].value, values)
               != NGX_OK)
        {
            return NGX_ERROR;
        }
    }

    if (ngx_stream_stat_get_bucket(runtime, &values_array,
                                   s->connection->pool, &bucket)
        != NGX_OK)
    {
        return NGX_ERROR;
    }

    if (bucket == NULL) {
        return NGX_OK;
    }

    metrics = def->metric_fields->elts;
    for (i = 0; i < def->metric_fields->nelts; i++) {
        if (ngx_stream_complex_value(s, &metrics[i].value, &value) != NGX_OK) {
            continue;
        }

        if (ngx_stream_stat_parse_int64(&value, &number) == NGX_OK) {
            bucket->metrics[i] = ngx_stream_stat_add_int64(bucket->metrics[i],
                                                           number);
        }
    }

    return NGX_OK;
}


static ngx_int_t
ngx_stream_stat_get_bucket(ngx_stream_stat_runtime_t *runtime,
    ngx_array_t *values, ngx_pool_t *pool,
    ngx_stream_stat_bucket_t **result)
{
    u_char                        *key, *p;
    size_t                         key_len;
    ngx_str_t                     *group_values, *stored;
    ngx_int_t                      rc;
    ngx_uint_t                     hash, i;
    ngx_rbtree_node_t             *node, *sentinel;
    ngx_stream_stat_bucket_t      *bucket;
    ngx_stream_stat_definition_t  *def;

    def = runtime->definition;
    group_values = values->elts;
    key_len = 0;
    for (i = 0; i < values->nelts; i++) {
        if (key_len > NGX_MAX_SIZE_T_VALUE - NGX_INT_T_LEN - 1) {
            return NGX_ERROR;
        }

        key_len += NGX_INT_T_LEN + 1;
        if (group_values[i].len > NGX_MAX_SIZE_T_VALUE - key_len) {
            return NGX_ERROR;
        }

        key_len += group_values[i].len;
    }

    key = ngx_pnalloc(pool, key_len + 1);
    if (key == NULL) {
        return NGX_ERROR;
    }

    p = key;
    for (i = 0; i < values->nelts; i++) {
        p = ngx_sprintf(p, "%uz:", group_values[i].len);
        ngx_memcpy(p, group_values[i].data, group_values[i].len);
        group_values[i].data = p;
        p += group_values[i].len;
    }

    *p = '\0';
    key_len = p - key;
    hash = ngx_crc32_short(key, key_len);
    node = runtime->buckets.root;
    sentinel = runtime->buckets.sentinel;
    while (node != sentinel) {
        if (hash < node->key) {
            node = node->left;
            continue;
        }

        if (hash > node->key) {
            node = node->right;
            continue;
        }

        bucket = (ngx_stream_stat_bucket_t *) node;
        rc = ngx_memn2cmp(key, bucket->key.data, key_len, bucket->key.len);
        if (rc == 0) {
            *result = bucket;
            return NGX_OK;
        }

        node = (rc < 0) ? node->left : node->right;
    }

    if (runtime->max_buckets
        && runtime->bucket_count >= (ngx_uint_t) runtime->max_buckets)
    {
        if (!runtime->limit_warned) {
            runtime->limit_warned = 1;
            ngx_log_error(NGX_LOG_WARN, runtime->log, 0,
                          "stat_max_buckets reached for \"%V\", "
                          "ignoring new groups in this window", &def->name);
        }

        *result = NULL;
        return NGX_OK;
    }

    bucket = ngx_pcalloc(runtime->pool, sizeof(ngx_stream_stat_bucket_t));
    if (bucket == NULL) {
        return NGX_ERROR;
    }

    bucket->key.data = ngx_pnalloc(runtime->pool, key_len + 1);
    if (bucket->key.data == NULL) {
        return NGX_ERROR;
    }

    ngx_memcpy(bucket->key.data, key, key_len + 1);
    bucket->key.len = key_len;
    bucket->node.key = hash;
    bucket->group_values = ngx_array_create(runtime->pool, values->nelts,
                                            sizeof(ngx_str_t));
    if (bucket->group_values == NULL) {
        return NGX_ERROR;
    }

    for (i = 0; i < values->nelts; i++) {
        stored = ngx_array_push(bucket->group_values);
        if (stored == NULL) {
            return NGX_ERROR;
        }

        /* Keep the window's copy, not the request buffer. */
        stored->data = bucket->key.data + (group_values[i].data - key);
        stored->len = group_values[i].len;
    }

    if (def->metric_fields->nelts) {
        bucket->metrics = ngx_pcalloc(runtime->pool,
                                      sizeof(int64_t)
                                      * def->metric_fields->nelts);
        if (bucket->metrics == NULL) {
            return NGX_ERROR;
        }
    }

    ngx_rbtree_insert(&runtime->buckets, &bucket->node);
    bucket->next = runtime->bucket_list;
    runtime->bucket_list = bucket;
    runtime->bucket_count++;

    *result = bucket;
    return NGX_OK;
}


static void
ngx_stream_stat_rbtree_insert_value(ngx_rbtree_node_t *temp,
    ngx_rbtree_node_t *node, ngx_rbtree_node_t *sentinel)
{
    ngx_rbtree_node_t          **p;
    ngx_stream_stat_bucket_t    *bucket, *bucket_temp;

    for ( ;; ) {
        if (node->key < temp->key) {
            p = &temp->left;

        } else if (node->key > temp->key) {
            p = &temp->right;

        } else {
            bucket = (ngx_stream_stat_bucket_t *) node;
            bucket_temp = (ngx_stream_stat_bucket_t *) temp;
            p = ngx_memn2cmp(bucket->key.data, bucket_temp->key.data,
                             bucket->key.len, bucket_temp->key.len)
                < 0 ? &temp->left : &temp->right;
        }

        if (*p == sentinel) {
            break;
        }

        temp = *p;
    }

    *p = node;
    node->parent = temp;
    node->left = sentinel;
    node->right = sentinel;
    ngx_rbt_red(node);
}


static void
ngx_stream_stat_flush_runtime(ngx_stream_stat_runtime_t *runtime)
{
    ngx_stream_stat_sink_t  **sinks;
    ngx_uint_t                i;

    if (runtime == NULL || runtime->bucket_count == 0
        || runtime->active_sinks == NULL)
    {
        return;
    }

    sinks = runtime->active_sinks->elts;
    for (i = 0; i < runtime->active_sinks->nelts; i++) {
        ngx_stream_stat_write_sink(runtime, sinks[i]);
    }
}


static ngx_int_t
ngx_stream_stat_format_time(time_t value, ngx_stream_stat_time_field_t *field,
    u_char *buf, size_t size, ngx_str_t *output)
{
    char       format[2048];
    time_t     adjusted;
    u_char     *p, *last;
    size_t     i, n;
    ngx_int_t  offset;
    struct tm  tm;

    adjusted = value;
    p = (u_char *) format;
    last = (u_char *) format + sizeof(format) - 1;
    if (field->timezone == NGX_STREAM_STAT_TZ_OFFSET) {
        adjusted += field->timezone_offset;
        ngx_libc_gmtime(adjusted, &tm);
        for (i = 0; i < field->format.len; i++) {
            if (field->format.data[i] == '%' && i + 1 < field->format.len
                && field->format.data[i + 1] == '%')
            {
                if (p + 2 > last) {
                    return NGX_ERROR;
                }

                *p++ = '%';
                *p++ = '%';
                i++;
                continue;
            }

            if (field->format.data[i] == '%' && i + 1 < field->format.len
                && field->format.data[i + 1] == 'z')
            {
                if (p + 5 > last) {
                    return NGX_ERROR;
                }

                offset = field->timezone_offset;
                *p++ = offset < 0 ? '-' : '+';
                offset = offset < 0 ? -offset : offset;
                *p++ = (u_char) ('0' + offset / 36000);
                *p++ = (u_char) ('0' + (offset / 3600) % 10);
                *p++ = (u_char) ('0' + (offset % 3600) / 600);
                *p++ = (u_char) ('0' + (offset / 60) % 10);
                i++;
                continue;
            }

            if (p == last) {
                return NGX_ERROR;
            }

            *p++ = field->format.data[i];
        }

        *p = '\0';

    } else {
        if (field->format.len >= sizeof(format)) {
            return NGX_ERROR;
        }

        ngx_memcpy(format, field->format.data, field->format.len);
        format[field->format.len] = '\0';
        if (field->timezone == NGX_STREAM_STAT_TZ_GMT) {
            ngx_libc_gmtime(adjusted, &tm);

        } else {
            ngx_libc_localtime(adjusted, &tm);
        }
    }

    n = strftime((char *) buf, size, format, &tm);
    if (n == 0) {
        return NGX_ERROR;
    }

    output->data = buf;
    output->len = n;
    return NGX_OK;
}


static u_char *
ngx_stream_stat_escape_default(u_char *p, u_char *last, ngx_str_t *value,
    ngx_flag_t quote)
{
    static u_char  hex[] = "0123456789ABCDEF";
    u_char         ch;
    ngx_uint_t     i;

    if (quote) {
        if (p >= last) {
            return NULL;
        }

        *p++ = '"';
    }

    for (i = 0; i < value->len; i++) {
        ch = value->data[i];
        if (ch == '"' || ch == '\\' || ch < 0x20 || ch >= 0x7f) {
            if (p + 4 > last) {
                return NULL;
            }

            *p++ = '\\';
            *p++ = 'x';
            *p++ = hex[ch >> 4];
            *p++ = hex[ch & 0xf];

        } else {
            if (p >= last) {
                return NULL;
            }

            *p++ = ch;
        }
    }

    if (quote) {
        if (p >= last) {
            return NULL;
        }

        *p++ = '"';
    }

    return p;
}


static ngx_int_t
ngx_stream_stat_write_batch(ngx_fd_t fd, u_char *buf, size_t len,
    ngx_log_t *log, ngx_str_t *path)
{
    ssize_t  n;

    n = ngx_write_fd(fd, buf, len);
    if (n == NGX_ERROR) {
        ngx_log_error(NGX_LOG_ERR, log, ngx_errno,
                      "stat_log: write to %V failed", path);
        return NGX_ERROR;
    }

    if ((size_t) n != len) {
        ngx_log_error(NGX_LOG_ERR, log, 0,
                      "stat_log: incomplete write to %V", path);
        return NGX_ERROR;
    }

    return NGX_OK;
}


static ngx_int_t
ngx_stream_stat_write_sink(ngx_stream_stat_runtime_t *runtime,
    ngx_stream_stat_sink_t *sink)
{
    ngx_fd_t                         fd;
    ngx_stream_stat_definition_t    *def;
    ngx_stream_stat_bucket_t        *bucket;
    ngx_stream_stat_time_field_t    *times;
    ngx_stream_stat_group_field_t   *groups;
    ngx_stream_stat_metric_field_t  *metrics;
    ngx_str_t                       *group_values;
    ngx_str_t                        time_values[3];
    u_char                          *time_data[3];
    u_char                          *buf, *p, *last;
    size_t                           size, raw_size, time_size;
    size_t                           used, capacity;
    ngx_uint_t                       i, first, fields;
    time_t                           time_value;
    ngx_int_t                        rc;

    fd = NGX_INVALID_FILE;
    buf = NULL;
    used = 0;
    capacity = 0;
    rc = NGX_ERROR;
    ngx_memzero(time_values, sizeof(time_values));
    ngx_memzero(time_data, sizeof(time_data));

    def = runtime->definition;
    times = def->time_fields->elts;
    groups = def->group_fields->elts;
    metrics = def->metric_fields->elts;

    for (i = 0; i < def->time_fields->nelts; i++) {
        if (times[i].type == NGX_STREAM_STAT_TIME_INTERVAL) {
            continue;
        }

        time_value = times[i].type == NGX_STREAM_STAT_TIME_START
                     ? runtime->window_start : runtime->window_end;
        time_size = (times[i].format.len + 1) * 64;
        if (time_size < 128) {
            time_size = 128;
        }

        time_data[i] = ngx_alloc(time_size, runtime->log);
        if (time_data[i] == NULL) {
            goto done;
        }

        if (ngx_stream_stat_format_time(time_value, &times[i], time_data[i],
                                        time_size, &time_values[i])
            != NGX_OK)
        {
            ngx_log_error(NGX_LOG_ERR, runtime->log, 0,
                          "stat_log: failed to format time field \"%V\"",
                          &times[i].name);
            goto done;
        }
    }

    fd = ngx_open_file(sink->path.data, NGX_FILE_APPEND,
                       NGX_FILE_CREATE_OR_OPEN, NGX_FILE_DEFAULT_ACCESS);
    if (fd == NGX_INVALID_FILE) {
        ngx_log_error(NGX_LOG_ERR, runtime->log, ngx_errno,
                      "stat_log: open %V failed", &sink->path);
        goto done;
    }

    fields = def->time_fields->nelts + def->group_fields->nelts
             + def->metric_fields->nelts;

    for (bucket = runtime->bucket_list; bucket; bucket = bucket->next) {
        raw_size = 0;
        for (i = 0; i < def->time_fields->nelts; i++) {
            raw_size += times[i].name.len;
            if (times[i].type != NGX_STREAM_STAT_TIME_INTERVAL) {
                raw_size += time_values[i].len;
            }
        }

        group_values = bucket->group_values->elts;
        for (i = 0; i < def->group_fields->nelts; i++) {
            raw_size += groups[i].name.len + group_values[i].len;
        }

        for (i = 0; i < def->metric_fields->nelts; i++) {
            raw_size += metrics[i].name.len;
        }

        if (raw_size > (NGX_MAX_SIZE_T_VALUE - 3
                        - fields * (NGX_INT64_LEN + 8)) / 6)
        {
            ngx_log_error(NGX_LOG_ERR, runtime->log, 0,
                          "stat_log: record is too large");
            goto done;
        }

        size = 3 + fields * (NGX_INT64_LEN + 8) + raw_size * 6;

        /* Keep oversized records in a write of their own. */
        if (used && (used >= NGX_STREAM_STAT_BATCH_SIZE
                     || size > NGX_STREAM_STAT_BATCH_SIZE - used))
        {
            if (ngx_stream_stat_write_batch(fd, buf, used, runtime->log,
                                            &sink->path) != NGX_OK)
            {
                goto done;
            }

            used = 0;
        }

        if (size > capacity) {
            if (buf) {
                ngx_free(buf);
            }

            capacity = ngx_max(size, NGX_STREAM_STAT_BATCH_SIZE);
            buf = ngx_alloc(capacity, runtime->log);
            if (buf == NULL) {
                goto done;
            }
        }

        p = buf + used;
        last = p + size;
        first = 1;
        if (sink->format == NGX_STREAM_STAT_FORMAT_JSON) {
            *p++ = '{';
        }

        for (i = 0; i < def->time_fields->nelts; i++) {
            if (!first) {
                *p++ = sink->format == NGX_STREAM_STAT_FORMAT_JSON ? ',' : ' ';
            }

            first = 0;

            if (sink->format == NGX_STREAM_STAT_FORMAT_JSON) {
                *p++ = '"';
                p = (u_char *) ngx_escape_json(p, times[i].name.data,
                                               times[i].name.len);
                *p++ = '"';
                *p++ = ':';
            }

            if (times[i].type == NGX_STREAM_STAT_TIME_INTERVAL) {
                time_value = runtime->window_end - runtime->window_start;
                p = ngx_sprintf(p, "%T", time_value);
                continue;
            }

            if (sink->format == NGX_STREAM_STAT_FORMAT_JSON) {
                *p++ = '"';
                p = (u_char *) ngx_escape_json(p, time_values[i].data,
                                               time_values[i].len);
                *p++ = '"';

            } else {
                p = ngx_stream_stat_escape_default(p, last, &time_values[i],
                                                   times[i].quote);
                if (p == NULL) {
                    goto done;
                }
            }
        }

        for (i = 0; i < def->group_fields->nelts; i++) {
            if (!first) {
                *p++ = sink->format == NGX_STREAM_STAT_FORMAT_JSON ? ',' : ' ';
            }

            first = 0;

            if (sink->format == NGX_STREAM_STAT_FORMAT_JSON) {
                *p++ = '"';
                p = (u_char *) ngx_escape_json(p, groups[i].name.data,
                                               groups[i].name.len);
                *p++ = '"';
                *p++ = ':';
                *p++ = '"';
                p = (u_char *) ngx_escape_json(p, group_values[i].data,
                                               group_values[i].len);
                *p++ = '"';

            } else {
                p = ngx_stream_stat_escape_default(p, last, &group_values[i],
                                                   groups[i].quote);
                if (p == NULL) {
                    goto done;
                }
            }
        }

        for (i = 0; i < def->metric_fields->nelts; i++) {
            if (!first) {
                *p++ = sink->format == NGX_STREAM_STAT_FORMAT_JSON ? ',' : ' ';
            }

            first = 0;

            if (sink->format == NGX_STREAM_STAT_FORMAT_JSON) {
                *p++ = '"';
                p = (u_char *) ngx_escape_json(p, metrics[i].name.data,
                                               metrics[i].name.len);
                *p++ = '"';
                *p++ = ':';
            }

            p = ngx_sprintf(p, "%L", bucket->metrics[i]);
        }

        if (sink->format == NGX_STREAM_STAT_FORMAT_JSON) {
            *p++ = '}';
        }

        *p++ = '\n';

        used = p - buf;
    }

    if (used && ngx_stream_stat_write_batch(fd, buf, used, runtime->log,
                                            &sink->path) != NGX_OK)
    {
        goto done;
    }

    rc = NGX_OK;

done:

    if (buf != NULL) {
        ngx_free(buf);
    }

    if (fd != NGX_INVALID_FILE) {
        ngx_close_file(fd);
    }

    for (i = 0; i < def->time_fields->nelts; i++) {
        if (time_data[i] != NULL) {
            ngx_free(time_data[i]);
        }
    }

    return rc;
}


static ngx_int_t
ngx_stream_stat_session_handler(ngx_stream_session_t *s)
{
    ngx_stream_stat_main_conf_t    *smcf;
    ngx_stream_stat_srv_conf_t     *sscf;
    ngx_stream_stat_sink_t        **sinks;
    ngx_stream_stat_sink_t         *sink;
    ngx_stream_stat_runtime_t     **stats, *runtime, *local[8];
    ngx_array_t                     matched_sinks;
    ngx_stream_stat_sink_t        **sink_entry;
    ngx_uint_t                      i, j, n;
    time_t                          now;

    smcf = ngx_stream_get_module_main_conf(s, ngx_stream_stat_module);
    sscf = ngx_stream_get_module_srv_conf(s, ngx_stream_stat_module);
    if (smcf == NULL) {
        return NGX_OK;
    }

#if (NGX_EXPR)
    while (sscf && sscf->sinks == NULL) {
        sscf = sscf->parent;
    }
#endif

    if (sscf == NULL || sscf->sinks == NULL) {
        return NGX_OK;
    }

    n = sscf->sinks->nelts;

    if (ngx_array_init(&matched_sinks, s->connection->pool, n,
                       sizeof(ngx_stream_stat_sink_t *)) != NGX_OK)
    {
        goto failed;
    }

#if (NGX_EXPR)
next_level:
#endif

    sinks = sscf->sinks->elts;
    for (i = 0; i < sscf->sinks->nelts; i++) {
        sink = sinks[i];
#if (NGX_EXPR)
        if (sink->expr_id != NGX_EXPR_NO_WHEN_ID
            && ngx_stream_expr_get_result(s, sink->expr_id)
               != NGX_EXPR_WHEN_HIT)
        {
            continue;
        }
#endif
        if (sink->off) {
            goto process;
        }

        sink_entry = ngx_array_push(&matched_sinks);
        if (sink_entry == NULL) {
            goto failed;
        }

        *sink_entry = sink;
    }

#if (NGX_EXPR)
    if (matched_sinks.nelts == 0) {
        do {
            sscf = sscf->parent;
        } while (sscf && sscf->sinks == NULL);

        if (sscf) {
            goto next_level;
        }
    }
#endif

process:

    stats = local;
    if (matched_sinks.nelts > sizeof(local) / sizeof(local[0])) {
        stats = ngx_palloc(s->connection->pool,
                           matched_sinks.nelts * sizeof(*stats));
        if (stats == NULL) {
            goto failed;
        }
    }

    n = 0;
    now = ngx_time();
    sinks = matched_sinks.elts;

    for (i = 0; i < matched_sinks.nelts; i++) {
        sink = sinks[i];
        for (j = 0; j < n; j++) {
            if (stats[j]->definition == sink->stat) {
                break;
            }
        }

        if (j == n) {
            runtime = ngx_stream_stat_get_runtime(smcf, sink->stat, now);
            if (runtime == NULL) {
                goto failed;
            }

            stats[n++] = runtime;
        }

        if (ngx_stream_stat_mark_sink(stats[j], sink) != NGX_OK) {
            goto failed;
        }
    }

    for (i = 0; i < n; i++) {
        if (ngx_stream_stat_update(s, stats[i]) != NGX_OK) {
            goto failed;
        }
    }

    return NGX_OK;

failed:

    return NGX_ERROR;
}
