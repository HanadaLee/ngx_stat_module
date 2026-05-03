
/*
 * Copyright (C) Liu Lantao
 */


#include "ngx_stat.h"


static void ngx_stat_period_insert_value(ngx_rbtree_node_t *temp,
    ngx_rbtree_node_t *node, ngx_rbtree_node_t *sentinel);


ngx_int_t
ngx_stat_metrics_init(ngx_stat_metrics_t *metrics, size_t len, ngx_log_t *log)
{
    if (metrics->nr_status == NULL) {
        metrics->nr_status = ngx_calloc(sizeof(ngx_uint_t) * len, log);

        if (metrics->nr_status == NULL) {
            return NGX_ERROR;
        }
    }

    if (metrics->nr_upstream_status == NULL) {
        metrics->nr_upstream_status =
            ngx_calloc(sizeof(ngx_uint_t) * len, log);

        if (metrics->nr_upstream_status == NULL) {
            return NGX_ERROR;
        }
    }

    return NGX_OK;
}


ngx_int_t
ngx_stat_period_init(ngx_stat_period_t *period)
{
    ngx_rbtree_init(&period->rbtree, &period->sentinel,
                    ngx_stat_period_insert_value);

    return NGX_OK;
}


void
ngx_stat_period_insert(ngx_stat_period_t *period, ngx_str_t *name,
    ngx_log_t *log)
{
    ngx_stat_metrics_t   *metrics;
    void                  *data;

    metrics = ngx_calloc(sizeof(ngx_stat_metrics_t), log);

    data = ngx_calloc(name->len + 1, log);
    ngx_memcpy(data, name->data, name->len);

    metrics->name.data = data;
    metrics->name.len = name->len;

    ngx_stat_period_insert_metrics(period, metrics);
}


void
ngx_stat_period_insert_metrics(ngx_stat_period_t *period,
    ngx_stat_metrics_t *metrics)
{
    ngx_rbtree_t *rbtree = &period->rbtree;
    ngx_rbtree_node_t *node = &metrics->rbnode;

    node->key = ngx_hash_key_lc(metrics->name.data, metrics->name.len);

    ngx_rbtree_insert(rbtree, node);
}


void
ngx_stat_period_delete(ngx_stat_period_t *period, ngx_str_t *name)
{
    ngx_stat_metrics_t   *metrics;

    metrics = ngx_stat_period_lookup_metrics(period, name);
    if (metrics == NULL) {
        return;
    }

    ngx_stat_period_delete_metrics(period, metrics);
}


void
ngx_stat_period_delete_metrics(ngx_stat_period_t *period,
    ngx_stat_metrics_t *metrics)
{
    ngx_rbtree_delete(&period->rbtree, &metrics->rbnode);
    ngx_free(metrics);
}


ngx_stat_metrics_t *
ngx_stat_period_lookup_metrics(ngx_stat_period_t *period, ngx_str_t *name)
{
    ngx_int_t            rc;
    ngx_stat_metrics_t   *n;
    ngx_rbtree_node_t    *node, *sentinel;
    ngx_rbtree_key_t      hash;
    ngx_rbtree_t         *rbtree;

    hash = ngx_hash_key_lc(name->data, name->len);

    rbtree = &period->rbtree;
    node = rbtree->root;
    sentinel = rbtree->sentinel;

    while (node != sentinel) {
        if (hash != node->key) {
            node = (hash < node->key) ? node->left : node->right;
            continue;
        }

        n = (ngx_stat_metrics_t *) node;
        rc = ngx_rstrncmp(name->data, n->name.data, name->len);

        if (rc < 0) {
            node = node->left;
            continue;
        }

        if (rc > 0) {
            node = node->right;
            continue;
        }

        return n;
    }

    return NULL;
}


ngx_stat_metrics_t *
ngx_stat_period_fetch_metrics(ngx_stat_period_t *period, ngx_str_t *name,
    ngx_log_t *log)
{
    ngx_stat_metrics_t   *n;

    n = ngx_stat_period_lookup_metrics(period, name);
    if (n != NULL) {
        return n;
    }

    ngx_stat_period_insert(period, name, log);

    return ngx_stat_period_lookup_metrics(period, name);
}


ngx_int_t
ngx_stat_period_rbtree_iterate(ngx_stat_period_t *period,
    ngx_stat_period_iterate_func func, void *para1, void *para2)
{
    ngx_rbtree_t          *rbtree;
    ngx_rbtree_node_t     *node, *sentinel;
    ngx_stat_metrics_t    *n;
    ngx_int_t              rc;

    rbtree = &period->rbtree;
    node = rbtree->root;
    sentinel = rbtree->sentinel;

    while (node != sentinel) {
        n = (ngx_stat_metrics_t *) node;

        rc = func(n, para1, para2);

        if (rc == NGX_DONE) {
            /* NGX_DONE -> destroy node */
            ngx_rbtree_delete(rbtree, node);
            ngx_free(n->nr_status);
            ngx_free(n->nr_upstream_status);
            ngx_free(n->name.data);
            ngx_free(n);

            goto done;
        }

        if (rc != NGX_OK) { return rc; }

done:
        node = rbtree->root;
    }

    return NGX_OK;
}


static void
ngx_stat_period_insert_value(ngx_rbtree_node_t *temp,
    ngx_rbtree_node_t *node, ngx_rbtree_node_t *sentinel)
{
    ngx_stat_metrics_t   *n, *t; /* node */
    ngx_rbtree_node_t  **p;

    for ( ;; ) {
        n = (ngx_stat_metrics_t *) node;
        t = (ngx_stat_metrics_t *) temp;

        if (node->key != temp->key) {
            p = (node->key < temp->key) ? &temp->left : &temp->right;
        } else if (n->name.len != t->name.len) {
            p = (n->name.len < t->name.len) ? &temp->left : &temp->right;
        } else {
            p = (ngx_memcmp(n->name.data, t->name.data, n->name.len) < 0)
                ? &temp->left : &temp->right;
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
